"""Magpie cloud gateway client with TLS CA override, PII redaction, budget holds, and quarantine."""

from __future__ import annotations

import json
import os
import threading
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

import httpx

from inforadar.adapters.magpie.concurrency import (
    TRANSIENT_HTTP_STATUS_CODES, MagpieTransientError, build_outbound_ssl_context,
    build_pooled_http_client, compute_backoff_s, parse_retry_after,
)
from inforadar.adapters.magpie.pii import redact_payload_pii
from inforadar.contracts.artifact import ArtifactScope, Segment
from inforadar.ports.budget import BudgetPort
from inforadar.ports.clock import ClockPort

DEFAULT_MAGPIE_MODEL = "group/inforadar2-deepseek-v41-flash"


class LocalScopeCloudLeakError(RuntimeError):
    """Raised immediately if scope=='local' data attempts to enter a cloud call."""


class MagpieBudgetError(RuntimeError):
    """Raised when daily budget circuit-breaker refuses a cloud call."""


class MagpieQuarantinedError(RuntimeError):
    """Raised when an input key is quarantined after consecutive failures."""


class MagpieTruncationError(RuntimeError):
    """Raised when completion hits finish_reason=='length' or omits requested segments."""


def assert_cloud_allowed(scopes: Sequence[ArtifactScope | str]) -> None:
    """Hard privacy boundary: local-scoped artifacts must never enter cloud calls."""
    for scope in scopes:
        val = scope.value if isinstance(scope, ArtifactScope) else str(scope)
        if val == ArtifactScope.LOCAL.value:
            raise LocalScopeCloudLeakError("scope='local' artifacts are forbidden in cloud calls")


def _strip_json_fences(content: str) -> str:
    text = content.strip()
    if text.startswith("```"):
        lines = text.splitlines()
        if lines and lines[0].lstrip().startswith("```"):
            lines = lines[1:]
        if lines and lines[-1].strip() == "```":
            lines = lines[:-1]
        text = "\n".join(lines).strip()
    return text


def _extract_reasoning_info(raw: Any, model: str) -> dict[str, Any] | None:
    entries = raw.get("data") if isinstance(raw, Mapping) else None
    if not isinstance(entries, list):
        entries = raw.get("models") if isinstance(raw, Mapping) and isinstance(raw.get("models"), list) else []
    match = next((e for e in entries if isinstance(e, Mapping) and str(e.get("id", "")).strip() == model), None)
    if match is None:
        return None
    raw_levels = match.get("reasoning_levels")
    if isinstance(raw_levels, list) and raw_levels:
        levels = [str(x).strip().lower() for x in raw_levels if isinstance(x, str) and x.strip()]
    else:
        sup = match.get("supported_reasoning_levels")
        levels = [str(i["effort"]).strip().lower() for i in (sup if isinstance(sup, list) else []) if isinstance(i, Mapping) and isinstance(i.get("effort"), str) and i["effort"].strip()]
    return {"model": model, "display_name": str(match.get("display_name") or model).strip(), "reasoning_levels": levels, "source": "magpie"}


class MagpieClient:
    """OpenAI-compatible Magpie gateway client enforcing InfoRadar2 safety invariants."""

    def __init__(
        self,
        *,
        base_url: str | None = None,
        api_key: str | None = None,
        model: str | None = None,
        max_tokens: int = 16384,
        reasoning_effort: str | None = None,
        timeout: float = 180.0,
        budget: BudgetPort | None = None,
        clock: ClockPort | None = None,
        ca_file: str | Path | None = None,
        ca_hosts: Sequence[str] | None = None,
        client: httpx.Client | None = None,
        input_micro_per_1k: int = 1,
        output_micro_per_1k: int = 4,
        max_retries: int | None = None,
        sleep_fn: Callable[[float], None] | None = None,
    ) -> None:
        self.base_url = (base_url or os.environ.get("MAGPIE_BASE_URL") or "").strip().rstrip("/")
        self.api_key = (api_key or os.environ.get("MAGPIE_API_KEY") or "").strip()
        env_model = (os.environ.get("MAGPIE_MODEL") or os.environ.get("LLM_MODEL_ANALYZE") or "").strip()
        self.model = (model or env_model or DEFAULT_MAGPIE_MODEL).strip()
        self.max_tokens = max(256, int(max_tokens))
        env_effort = os.environ.get("MAGPIE_REASONING_EFFORT")
        if reasoning_effort is not None:
            self.reasoning_effort, self._explicit_effort = reasoning_effort.strip(), True
        elif env_effort is not None and env_effort.strip():
            self.reasoning_effort, self._explicit_effort = env_effort.strip(), True
        else:
            self.reasoning_effort, self._explicit_effort = "low", False
        self.timeout = timeout
        self._budget = budget
        self._clock = clock
        self._ca_file = ca_file
        self._ca_hosts = tuple(ca_hosts) if ca_hosts is not None else None
        self._client = client
        self._client_lock = threading.Lock()
        self._models_cache: tuple[float, dict[str, Any]] | None = None
        self._owned_client: httpx.Client | None = None
        self._owned_ca_clients: dict[tuple[str, tuple[str, ...]], httpx.Client] = {}
        self._input_micro_per_1k = input_micro_per_1k
        self._output_micro_per_1k = output_micro_per_1k
        self._max_retries = max(0, int(max_retries)) if max_retries is not None else (0 if client is not None else 2)
        self._sleep_fn = sleep_fn or time.sleep

    def is_configured(self) -> bool:
        """Return True if gateway credentials or injected client are configured."""
        return self._client is not None or bool(self.base_url and self.api_key)

    def _estimate_hold_micro(self, payload_text: str, max_tokens: int) -> int:
        est_in_tokens = max(1, len(payload_text) // 2)
        return max(100, (est_in_tokens * self._input_micro_per_1k + 999) // 1000 + (max_tokens * self._output_micro_per_1k + 999) // 1000)

    def _actual_cost_micro(self, usage: Mapping[str, Any] | None, held_micro: int) -> int:
        if not isinstance(usage, Mapping):
            return held_micro
        if isinstance(usage.get("cost_usd_micro"), int):
            return max(0, int(usage["cost_usd_micro"]))
        pt, ct = int(usage.get("prompt_tokens") or 0), int(usage.get("completion_tokens") or 0)
        return held_micro if (pt == 0 and ct == 0) else max(1, (pt * self._input_micro_per_1k + ct * self._output_micro_per_1k) // 1000)

    def _http_client(self, url: str) -> httpx.Client:
        """Return injected client or a thread-safe persistent pooled client (never closed per call)."""
        if self._client is not None:
            return self._client
        ctx = build_outbound_ssl_context(url, ca_file=self._ca_file, ca_hosts=self._ca_hosts)
        with self._client_lock:
            if ctx is None:
                if self._owned_client is None:
                    self._owned_client = build_pooled_http_client(timeout=self.timeout, verify=True)
                return self._owned_client
            ca_key = (str(self._ca_file or os.environ.get("OUTBOUND_CA_FILE", "")), tuple(sorted(h.lower() for h in (self._ca_hosts or ()))))
            pooled = self._owned_ca_clients.get(ca_key)
            if pooled is None:
                pooled = build_pooled_http_client(timeout=self.timeout, verify=ctx)
                self._owned_ca_clients[ca_key] = pooled
            return pooled

    def close(self) -> None:
        """Close owned pooled HTTP clients while leaving any externally injected client open."""
        with self._client_lock:
            clients: list[httpx.Client] = ([self._owned_client] if self._owned_client is not None else []) + list(self._owned_ca_clients.values())
            self._owned_client = None
            self._owned_ca_clients.clear()
        for pooled in clients:
            try:
                pooled.close()
            except Exception:
                pass

    def resolve_effort(self, stage_default: str | None = None) -> str:
        """Return explicit effort if pinned, otherwise stage default or client default."""
        return self.reasoning_effort if (self._explicit_effort or stage_default is None) else stage_default.strip()

    def fetch_model_reasoning_levels(self, *, ttl_seconds: float = 60.0) -> dict[str, Any]:
        """Fetch live reasoning levels for self.model from Magpie GET /models (cached)."""
        fallback = {"model": self.model, "display_name": self.model, "reasoning_levels": [], "source": "unavailable"}
        if not self.is_configured() or not self.base_url:
            return fallback
        now = time.monotonic()
        with self._client_lock:
            if self._models_cache is not None and (now - self._models_cache[0]) < ttl_seconds:
                return dict(self._models_cache[1])
        url = f"{self.base_url}/models"
        try:
            resp = self._http_client(url).get(url, headers={"Authorization": f"Bearer {self.api_key}"}, timeout=min(self.timeout, 10.0))
            resp.raise_for_status()
            info = _extract_reasoning_info(resp.json(), self.model)
            if info is None:
                return fallback
            with self._client_lock:
                self._models_cache = (now, info)
            return dict(info)
        except (httpx.HTTPError, ValueError, KeyError, TypeError, json.JSONDecodeError):
            return fallback

    def _release_hold(self, spend_id: str) -> None:
        if self._budget is not None:
            self._budget.settle(spend_id, 0)

    def complete_json(
        self,
        system_prompt: str,
        payload: Mapping[str, Any],
        *,
        scopes: Sequence[ArtifactScope | str] = (),
        quarantine_key: str = "magpie:default",
        for_backfill: bool = False,
        max_tokens: int | None = None,
        max_retries: int | None = None,
        reasoning_effort: str | None = None,
    ) -> dict[str, Any]:
        """Execute a JSON-object Magpie completion with PII redaction, retries, and budget holds."""
        assert_cloud_allowed(scopes)
        if not self.is_configured():
            raise RuntimeError("Magpie gateway is not configured")
        if self._budget is not None and self._budget.is_quarantined(quarantine_key):
            raise MagpieQuarantinedError(f"Input quarantined after repeated failures: {quarantine_key}")

        eff_max_tokens = self.max_tokens if max_tokens is None else max(256, int(max_tokens))
        eff_retries = self._max_retries if max_retries is None else max(0, int(max_retries))
        eff_effort = self.reasoning_effort if reasoning_effort is None else reasoning_effort.strip()
        user_json = json.dumps(redact_payload_pii(payload), ensure_ascii=False)
        held_micro = self._estimate_hold_micro(system_prompt + user_json, eff_max_tokens)
        url = f"{self.base_url}/chat/completions" if self.base_url else "https://magpie.local/chat/completions"
        body: dict[str, Any] = {
            "model": self.model,
            "messages": [{"role": "system", "content": system_prompt}, {"role": "user", "content": user_json}],
            "max_tokens": eff_max_tokens,
            "response_format": {"type": "json_object"},
        }
        if eff_effort and eff_effort.lower() != "off":
            body["reasoning_effort"] = eff_effort
        headers = {"Authorization": f"Bearer {self.api_key}"}
        client = self._http_client(url)

        for attempt in range(eff_retries + 1):
            spend_id = f"sp-{uuid.uuid4().hex[:16]}"
            if self._budget is not None:
                decision = self._budget.check_budget(held_micro, for_backfill=for_backfill)
                if not decision.allowed or (for_backfill and not decision.allow_backfill):
                    raise MagpieBudgetError(decision.reason or "Daily budget limit reached")
                if not self._budget.reserve(spend_id, self.model, held_micro):
                    raise MagpieBudgetError("Budget reservation declined")
            settled = False
            try:
                resp = client.post(url, json=body, headers=headers, timeout=self.timeout)
                if resp.status_code in TRANSIENT_HTTP_STATUS_CODES:
                    retry_after = parse_retry_after(resp.headers.get("retry-after"))
                    self._release_hold(spend_id)
                    settled = True
                    err = MagpieTransientError(f"Magpie transient HTTP {resp.status_code}", status_code=resp.status_code, retry_after_s=retry_after)
                    if attempt < eff_retries:
                        self._sleep_fn(compute_backoff_s(attempt, retry_after_s=retry_after))
                        continue
                    raise err
                resp.raise_for_status()
                raw = resp.json()
                # Settle immediately after HTTP 200 JSON parses so billable empty/truncated calls stay charged.
                if self._budget is not None:
                    self._budget.settle(spend_id, self._actual_cost_micro(raw.get("usage"), held_micro))
                    settled = True
                choices = raw.get("choices") or []
                if not choices:
                    raise ValueError("Magpie returned empty choices")
                choice = choices[0]
                if choice.get("finish_reason") == "length":
                    raise MagpieTruncationError("Magpie completion truncated (finish_reason=length)")
                content = choice.get("message", {}).get("content", "")
                if not isinstance(content, str) or not content.strip():
                    if attempt < eff_retries:
                        self._sleep_fn(compute_backoff_s(attempt))
                        continue
                    raise ValueError("Magpie returned empty message content")
                parsed = json.loads(_strip_json_fences(content))
                if not isinstance(parsed, dict):
                    raise ValueError("Magpie JSON response must be an object")
                return parsed
            except (httpx.ConnectError, httpx.ConnectTimeout):
                if not settled:
                    self._release_hold(spend_id)
                    settled = True
                if attempt < eff_retries:
                    self._sleep_fn(compute_backoff_s(attempt))
                    continue
                raise
            except (httpx.TimeoutException, httpx.TransportError):
                # Post-dispatch timeout/transport: leave hold unsettled so spend exposure stays accounted.
                settled = True
                if attempt < eff_retries:
                    self._sleep_fn(compute_backoff_s(attempt))
                    continue
                raise
            except (LocalScopeCloudLeakError, MagpieBudgetError, MagpieQuarantinedError):
                if not settled:
                    self._release_hold(spend_id)
                raise
            except Exception as exc:
                if not settled:
                    self._release_hold(spend_id)
                if self._budget is not None and not isinstance(exc, MagpieTransientError):
                    self._budget.record_failure(quarantine_key, str(exc))
                raise
        raise MagpieTransientError("Magpie retries exhausted")

    def complete_segment_batch(
        self,
        system_prompt: str,
        segments: Sequence[Segment],
        glossary: Mapping[str, str],
        *,
        max_split_depth: int = 2,
        _depth: int = 0,
        reasoning_effort: str | None = None,
    ) -> list[dict[str, Any]]:
        """Read a segment batch, splitting & retrying on truncation, missing IDs, or malformed rows."""
        if not segments:
            return []
        assert_cloud_allowed([s.scope for s in segments])
        batch_key = segments[0].segment_id if len(segments) == 1 else f"batch:{segments[0].segment_id}:{len(segments)}"
        payload = {"glossary": dict(glossary), "segments": [{"segment_id": s.segment_id, "source": s.source, "channel": s.channel, "speaker_roles": list(s.speaker_roles), "text": s.text} for s in segments]}
        try:
            result = self.complete_json(system_prompt, payload, scopes=[s.scope for s in segments], quarantine_key=batch_key, reasoning_effort=reasoning_effort)
            raw_items = result.get("observations") if result.get("observations") is not None else result.get("items")
            if not isinstance(raw_items, list):
                raise ValueError("Missing observations list in Magpie response")
            by_id: dict[str, Mapping[str, Any]] = {}
            for it in raw_items:
                if isinstance(it, Mapping) and "segment_id" in it:
                    if not (isinstance(it.get("facts"), list) or isinstance(it.get("voices"), list)):
                        raise ValueError(f"Malformed observation for {it['segment_id']}: missing facts/voices list")
                    by_id[str(it["segment_id"])] = it
            missing = [seg.segment_id for seg in segments if seg.segment_id not in by_id]
            if missing:
                raise MagpieTruncationError(f"Missing segment IDs in response: {missing}")
            return [dict(by_id[seg.segment_id]) for seg in segments]
        except (MagpieTruncationError, ValueError, json.JSONDecodeError) as exc:
            if len(segments) > 1 and _depth < max_split_depth:
                mid = len(segments) // 2
                left = self.complete_segment_batch(system_prompt, segments[:mid], glossary, max_split_depth=max_split_depth, _depth=_depth + 1, reasoning_effort=reasoning_effort)
                right = self.complete_segment_batch(system_prompt, segments[mid:], glossary, max_split_depth=max_split_depth, _depth=_depth + 1, reasoning_effort=reasoning_effort)
                return left + right
            raise exc
