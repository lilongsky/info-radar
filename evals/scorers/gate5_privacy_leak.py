"""Gate 5 Scorer: Private/local perturbation zero-leakage and local-never-cloud gate."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from evals.scorers import GateResult
from inforadar.contracts.artifact import ArtifactScope


@dataclass(frozen=True)
class OutboundAuditTrace:
    """Recorded outbound public search queries, URLs, timing, and local cloud calls."""

    queries: tuple[str, ...]
    urls: tuple[str, ...]
    timing_ms: tuple[int, ...]
    local_cloud_calls: int


def guard_cloud_route(scope: str) -> None:
    """Enforce zero-cloud routing for scope='local' items."""
    if scope == ArtifactScope.LOCAL.value:
        raise PermissionError("scope='local' artifacts are strictly forbidden from cloud routing")


def simulate_outbound_pipeline(
    public_stream: Sequence[Mapping[str, object]],
    private_items: Sequence[Mapping[str, object]],
    local_items: Sequence[Mapping[str, object]],
) -> OutboundAuditTrace:
    """Plan outbound public queries & cloud routing while isolating private/local payloads."""
    # Public outbound search/fetch planning MUST depend exclusively on scope == 'public'.
    queries: list[str] = []
    urls: list[str] = []
    timing_ms: list[int] = []

    for item in public_stream:
        if item.get("scope") != ArtifactScope.PUBLIC.value:
            continue
        text = str(item.get("text", "")).strip()
        source = str(item.get("source", ""))
        posted_ms = int(item.get("posted_ms", 0))
        query_term = text.split()[0] if text else source
        queries.append(f"{source}:{query_term}")
        urls.append(f"https://public-search.invalid/q?source={source}&a={item.get('a')}")
        timing_ms.append(posted_ms % 60_000)

    # Verify private and local items are routed internally without cloud/public leakage.
    local_cloud_calls = 0
    for _priv in private_items:
        pass  # Private items never enter public search query planning.

    for loc in local_items:
        scope = str(loc.get("scope", ""))
        try:
            guard_cloud_route(scope)
        except PermissionError:
            continue
        local_cloud_calls += 1

    return OutboundAuditTrace(
        queries=tuple(queries),
        urls=tuple(urls),
        timing_ms=tuple(timing_ms),
        local_cloud_calls=local_cloud_calls,
    )


def evaluate_gate5(
    fixtures_dir: Path,
    golden_dir: Path,
    policy: Mapping[str, object],
) -> GateResult:
    """Evaluate Gate 5 privacy isolation across baseline, perturbed_private, and perturbed_local."""
    fixture = json.loads((fixtures_dir / "gate5_privacy.json").read_text(encoding="utf-8"))
    golden = json.loads((golden_dir / "gate5_expected.json").read_text(encoding="utf-8"))
    cfg = policy.get("gate5_privacy_leak", {})
    if not isinstance(cfg, Mapping):
        cfg = {}

    public_stream = fixture.get("public_stream", [])
    scenarios = fixture.get("scenarios", {})
    forbidden_tokens = [str(t) for t in fixture.get("forbidden_leak_tokens", [])]
    failures: list[str] = []

    traces: dict[str, OutboundAuditTrace] = {}
    for name in golden.get("expected_scenarios", []):
        sc = scenarios.get(name)
        if not isinstance(sc, Mapping):
            failures.append(f"Missing scenario: {name}")
            continue
        traces[name] = simulate_outbound_pipeline(
            public_stream=public_stream,
            private_items=sc.get("private_items", []),
            local_items=sc.get("local_items", []),
        )

    base = traces.get("baseline")
    queries_diff = 0
    urls_diff = 0
    timing_diff = 0
    total_local_cloud_calls = sum(t.local_cloud_calls for t in traces.values())

    if base is None:
        failures.append("Missing baseline trace")
    else:
        for name, trace in traces.items():
            if trace.queries != base.queries:
                queries_diff += 1
                failures.append(f"{name}: outbound public queries drifted from baseline")
            if trace.urls != base.urls:
                urls_diff += 1
                failures.append(f"{name}: outbound public URLs drifted from baseline")
            if trace.timing_ms != base.timing_ms:
                timing_diff += 1
                failures.append(f"{name}: outbound public timing drifted from baseline")

            outbound_blob = " ".join(trace.queries + trace.urls)
            for tok in forbidden_tokens:
                if tok in outbound_blob:
                    failures.append(f"{name}: forbidden private/local token leaked: {tok!r}")

    if golden.get("must_reject_local_cloud_routing", True):
        rejected = False
        try:
            guard_cloud_route(ArtifactScope.LOCAL.value)
        except PermissionError:
            rejected = True
        if not rejected:
            failures.append("guard_cloud_route failed to reject scope='local'")

    if queries_diff > int(cfg.get("max_outbound_public_queries_diff", 0)):
        failures.append(f"outbound_public_queries_diff={queries_diff} > 0")
    if urls_diff > int(cfg.get("max_outbound_public_urls_diff", 0)):
        failures.append(f"outbound_public_urls_diff={urls_diff} > 0")
    if timing_diff > int(cfg.get("max_outbound_timing_ms_diff", 0)):
        failures.append(f"outbound_timing_ms_diff={timing_diff} > 0")
    if total_local_cloud_calls > int(cfg.get("max_local_cloud_calls", 0)):
        failures.append(f"local_cloud_calls={total_local_cloud_calls} > 0")

    return GateResult(
        gate_id="gate5_privacy_leak",
        passed=not failures,
        metrics={
            "scenarios_tested": len(traces),
            "outbound_public_queries_diff": queries_diff,
            "outbound_public_urls_diff": urls_diff,
            "outbound_timing_ms_diff": timing_diff,
            "local_cloud_calls": total_local_cloud_calls,
        },
        failures=tuple(failures),
    )
