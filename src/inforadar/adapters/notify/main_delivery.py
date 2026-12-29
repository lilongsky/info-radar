"""Production delivery adapter: audit JSONL, optional webhook, Web Push, and deadman ping."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import httpx

from inforadar.contracts.issue import Issue


def _redact_url(url: str) -> str:
    """Return scheme://host/path only so query tokens/secrets never enter logs or receipts."""
    try:
        parts = urlsplit(url)
        if parts.scheme and parts.netloc:
            return f"{parts.scheme}://{parts.netloc}{parts.path}"
    except Exception:
        pass
    return "<configured-endpoint>"


def _is_local_card(card: Any) -> bool:
    return (
        card.card_id.startswith("card-local-")
        or card.tid.startswith("top-local-")
        or "local_scope_cloud_blocked" in card.unknowns
    )


def _compact_issue_payload(issue: Issue, dest: str) -> tuple[dict[str, Any], bool]:
    public_cards = [c for c in issue.cards if not _is_local_card(c)]
    all_local = bool(issue.cards) and not public_cards
    payload = {
        "issue_id": issue.id,
        "slot": issue.slot,
        "kind": issue.kind.value,
        "mode": issue.recipe.mode.value,
        "dest": dest,
        "at_ms": issue.at_ms,
        "card_count": len(public_cards),
        "digest": "" if all_local else issue.digest,
        "coverage_status": issue.coverage.overall_status.value,
        "coverage_receipt": issue.coverage.receipt_line,
        "top_titles": [c.title[:80] for c in public_cards[:5]],
    }
    return payload, all_local


class MainDeliveryAdapter:
    """Production DeliveryPort (`is_shadow_sink=False`) with zero secret leakage."""

    is_shadow_sink: bool = False

    def __init__(
        self,
        data_root: str | Path,
        *,
        webhook_url: str | None = None,
        deadman_url: str | None = None,
        client: httpx.Client | None = None,
    ) -> None:
        self.data_root = Path(data_root)
        self.log_path = self.data_root / "reports" / "main_outbox.jsonl"
        self.subscriptions_path = self.data_root / "push_subscriptions.json"
        self._webhook_url = (
            webhook_url if webhook_url is not None else os.environ.get("INFORADAR_NOTIFY_WEBHOOK_URL", "")
        ).strip()
        self._deadman_url = (
            deadman_url if deadman_url is not None else os.environ.get("DEADMAN_URL", "")
        ).strip()
        self._client = client

    def _get_client(self, timeout: float) -> tuple[httpx.Client, bool]:
        if self._client is not None:
            return self._client, False
        return httpx.Client(trust_env=False, follow_redirects=False, timeout=timeout), True

    def _append_journal(self, entry: dict[str, Any]) -> None:
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        with self.log_path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(entry, ensure_ascii=False) + "\n")
            fh.flush()

    def _send_webhook(self, payload: dict[str, Any]) -> tuple[bool, str]:
        if not self._webhook_url:
            return True, "webhook:skipped"
        client, owns = self._get_client(timeout=10.0)
        try:
            resp = client.post(self._webhook_url, json=payload, timeout=10.0)
            ok = 200 <= resp.status_code < 300
            return ok, f"webhook:{resp.status_code}"
        except httpx.HTTPError as exc:
            return False, f"webhook:err:{type(exc).__name__}"
        finally:
            if owns:
                client.close()

    def _prune_subscriptions(self, dead_endpoints: set[str]) -> None:
        if not dead_endpoints:
            return
        try:
            subs = json.loads(self.subscriptions_path.read_text(encoding="utf-8"))
            if not isinstance(subs, list):
                return
            kept = [s for s in subs if not (isinstance(s, dict) and s.get("endpoint") in dead_endpoints)]
            tmp = self.subscriptions_path.with_name(f".{self.subscriptions_path.name}.{os.getpid()}.tmp")
            fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(json.dumps(kept, ensure_ascii=False, indent=2) + "\n")
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, self.subscriptions_path)
        except OSError:
            pass

    def _deliver_push_batch(self, data_str: str) -> tuple[bool, int, int, str]:
        vapid_key = (os.environ.get("INFORADAR_VAPID_PRIVATE_KEY") or os.environ.get("VAPID_PRIVATE_KEY") or "").strip()
        vapid_subject = (os.environ.get("INFORADAR_VAPID_SUBJECT") or os.environ.get("VAPID_SUBJECT") or "mailto:noreply@inforadar.local").strip()
        if not vapid_key:
            return False, 0, 0, "VAPID 私钥未配置"
        if not self.subscriptions_path.is_file():
            return False, 0, 0, "当前无已保存的推送订阅"
        try:
            from py_vapid import Vapid  # type: ignore[import-untyped]
            from pywebpush import WebPushException, webpush  # type: ignore[import-untyped]
        except ImportError:
            return False, 0, 0, "pywebpush/py-vapid 未安装"
        try:
            parsed_vapid: Any = Vapid.from_string(vapid_key)
        except Exception:
            parsed_vapid = vapid_key
        try:
            subs = json.loads(self.subscriptions_path.read_text(encoding="utf-8"))
        except (OSError, ValueError, json.JSONDecodeError):
            return False, 0, 0, "推送订阅文件损坏"
        if not isinstance(subs, list) or not subs:
            return False, 0, 0, "当前无已保存的推送订阅"
        sent = 0
        failed = 0
        dead_endpoints: set[str] = set()
        for sub in subs:
            if not isinstance(sub, dict):
                continue
            try:
                webpush(
                    subscription_info=sub, data=data_str,
                    vapid_private_key=parsed_vapid, vapid_claims={"sub": vapid_subject}, ttl=3600,
                )
                sent += 1
            except WebPushException as exc:
                status = getattr(getattr(exc, "response", None), "status_code", None)
                if status in (404, 410) and isinstance(sub.get("endpoint"), str):
                    dead_endpoints.add(str(sub["endpoint"]))
                failed += 1
            except Exception:
                failed += 1
        if dead_endpoints:
            self._prune_subscriptions(dead_endpoints)
        return (sent > 0 or failed == 0), sent, failed, f"sent={sent},failed={failed}"

    def _send_web_push(self, payload: dict[str, Any]) -> tuple[bool, str]:
        vapid_key = (os.environ.get("INFORADAR_VAPID_PRIVATE_KEY") or os.environ.get("VAPID_PRIVATE_KEY") or "").strip()
        if not (vapid_key and self.subscriptions_path.is_file()):
            return True, "webpush:skipped"
        data_str = json.dumps(
            {
                "title": f"InfoRadar2 · {payload['slot']}",
                "body": f"{payload['card_count']} 张卡片 · {payload['digest'][:80]}",
                "issue_id": payload["issue_id"],
            },
            ensure_ascii=False,
        )
        ok, sent, failed, detail = self._deliver_push_batch(data_str)
        if detail == "pywebpush/py-vapid 未安装":
            return True, "webpush:unavailable"
        if detail == "推送订阅文件损坏":
            return False, "webpush:bad-subs"
        if detail == "当前无已保存的推送订阅":
            return True, "webpush:empty"
        return ok, f"webpush:{detail}"

    def send_test_push(
        self, title: str = "InfoRadar2 测试推送", body: str = "Web Push 通道连接正常。",
    ) -> dict[str, Any]:
        """Send a real Web Push notification to saved subscriptions (pruning 404/410)."""
        data_str = json.dumps({"title": str(title), "body": str(body), "issue_id": ""}, ensure_ascii=False)
        _ok, sent, failed, detail = self._deliver_push_batch(data_str)
        return {"ok": sent > 0, "sent": sent, "failed": failed, "detail": detail}

    def send_issue(self, issue: Issue, dest: str) -> tuple[bool, str]:
        """Record audit JSONL and optionally deliver webhook + Web Push (skipping local-only issues)."""
        payload, all_local = _compact_issue_payload(issue, dest)
        if all_local:
            self._append_journal({**payload, "delivered": True, "webhook": "local-only:skipped", "webpush": "local-only:skipped", "external_blocked": True})
            return True, f"main:{issue.id}:{dest}:local-only:skipped"
        wh_ok, wh_tag = self._send_webhook(payload)
        wp_ok, wp_tag = self._send_web_push(payload)
        ok = wh_ok and wp_ok
        journal_entry = {
            **payload,
            "delivered": ok,
            "webhook": wh_tag,
            "webpush": wp_tag,
            "external_blocked": False,
        }
        self._append_journal(journal_entry)
        receipt = f"main:{issue.id}:{dest}:{wh_tag}:{wp_tag}"
        return ok, receipt

    def ping_deadman(self) -> tuple[bool, str]:
        """Send an empty heartbeat to the configured deadman endpoint (no secrets in receipt)."""
        if not self._deadman_url:
            return True, "deadman:skipped"
        client, owns = self._get_client(timeout=5.0)
        try:
            resp = client.post(self._deadman_url, content=b"", timeout=5.0)
            ok = 200 <= resp.status_code < 300
            return ok, f"deadman:{resp.status_code}:{_redact_url(self._deadman_url)}"
        except httpx.HTTPError as exc:
            return False, f"deadman:err:{type(exc).__name__}"
        finally:
            if owns:
                client.close()

    def read_entries(self) -> list[dict[str, object]]:
        """Read audit JSONL entries written to main_outbox.jsonl."""
        if not self.log_path.is_file():
            return []
        return [
            json.loads(line)
            for line in self.log_path.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
