"""Production operational job helpers: constitution import, vector backfill, sync-and-cycle, CLI ask."""

from __future__ import annotations

import inspect
from pathlib import Path
from typing import Any

from inforadar.usecases.ask import AskAnswer, ask_radar
from inforadar.usecases.compose import import_constitution_intents
from inforadar.usecases.maintain import archive_cold_artifacts


def import_v1_intents(
    rt: Any,
    constitution_path: str | Path,
    *,
    owner: str = "user",
) -> dict[str, Any]:
    """Idempotently import V1 constitution.md rules into Intent ledger (never triggers BlindRead)."""
    text = Path(constitution_path).read_text(encoding="utf-8")
    return import_constitution_intents(rt.radar_store, rt.clock, text, owner=owner)


def run_index_vectors(rt: Any, *, limit: int = 5000) -> dict[str, Any]:
    """Backfill missing Observation embeddings into daily vector shards via injected callback."""
    fn = getattr(rt, "index_vectors_fn", None)
    if callable(fn):
        return dict(fn(limit))
    indexer = getattr(rt, "vector_indexer", None)
    if indexer is not None and callable(getattr(indexer, "backfill_missing", None)):
        indexed = int(indexer.backfill_missing(limit=limit, compact=True, unload_after=True))
        return {"status": "ok", "indexed": indexed, "limit": limit}
    return {"status": "unavailable", "indexed": 0, "limit": limit}


def run_ask_query(
    rt: Any,
    query: str,
    limit: int = 8,
    effort_mode: str = "auto",
) -> AskAnswer:
    """Execute read-only bounded Ask Radar query with dynamic or explicit effort."""
    params = inspect.signature(ask_radar).parameters
    kwargs: dict[str, Any] = {
        "query": query,
        "radar_store": rt.radar_store,
        "derived_store": rt.derived_store,
        "hybrid_search": rt.hybrid_search,
        "synthesizer": rt.synthesizer,
        "limit": limit,
        "now_ms": rt.clock.now_ms(),
    }
    if "effort_mode" in params:
        kwargs["effort_mode"] = effort_mode
    return ask_radar(**kwargs)


def run_ask_command(
    rt: Any,
    *,
    query: str,
    limit: int = 8,
    effort: str = "auto",
) -> dict[str, Any]:
    """Execute Ask Radar from CLI and return JSON-serializable response payload."""
    ans = run_ask_query(rt, query=query, limit=limit, effort_mode=effort)
    return {
        "query": ans.query,
        "answer": ans.answer,
        "degraded": ans.degraded,
        "used_llm": bool(getattr(ans, "used_llm", False)),
        "effort_used": str(getattr(ans, "effort_used", "")),
        "vector_enabled": bool(getattr(ans, "vector_enabled", False)),
        "local_evidence_protected": bool(getattr(ans, "local_evidence_protected", False)),
        "suggested_watch_query": str(getattr(ans, "suggested_watch_query", "")),
        "hits": [
            {
                "kind": h.kind,
                "ref_id": h.ref_id,
                "source": h.source,
                "snippet": h.snippet,
                "score": h.score,
                "artifact_a": getattr(h, "artifact_a", None),
                "issue_id": getattr(h, "issue_id", None),
                "card_id": getattr(h, "card_id", None),
                "channel": getattr(h, "channel", ""),
                "scope": getattr(h, "scope", "public"),
            }
            for h in ans.hits
        ],
    }


def sync_and_cycle(
    rt: Any,
    *,
    v1_db: str,
    since_days: int = 2,
    limit: int = 5000,
    day_label: str | None = None,
    constitution_path: str | None = None,
    backup: bool = False,
    deterministic_only: bool = False,
    run_cycle_fn: Any = None,
) -> dict[str, Any]:
    """Run optional constitution import -> V1 read-only bridge -> cycle -> WAL checkpoint -> optional backup."""
    result: dict[str, Any] = {}
    if constitution_path:
        result["constitution"] = import_v1_intents(rt, constitution_path)

    result["bridge"] = rt.bridge_v1_fn(v1_db, since_days, limit)
    if run_cycle_fn is None:
        from inforadar.entrypoints.jobs import run_cycle
        run_cycle_fn = run_cycle
    result["cycle"] = run_cycle_fn(
        rt, day_label=day_label, deterministic_only=deterministic_only,
        respect_schedule=(day_label is None),
    )

    vec_store = getattr(rt, "vector_store", None)
    if vec_store is not None and callable(getattr(vec_store, "compact_all_deltas", None)):
        result["vectors_compacted"] = int(vec_store.compact_all_deltas())

    if rt.wal_checkpoint_fn is not None:
        result["wal_checkpoint"] = list(rt.wal_checkpoint_fn())

    if backup:
        backup_fn = getattr(rt, "backup_fn", None)
        result["backup"] = backup_fn() if callable(backup_fn) else {"status": "unavailable"}

    ping_fn = getattr(rt.delivery, "ping_deadman", None)
    if callable(ping_fn) and not result["cycle"].get("budget_halted", False):
        dm_ok, dm_tag = ping_fn()
        result["deadman"] = {"ok": dm_ok, "receipt": dm_tag}

    return result


def run_maintain(rt: Any) -> dict[str, Any]:
    """Run cold gzip archival, vector compaction, 3-DB WAL truncate checkpoint, and backup pruning."""
    fn = getattr(rt, "maintain_fn", None)
    if callable(fn):
        return dict(fn())
    rep = archive_cold_artifacts(rt.radar_store, rt.clock, rt.config, archive_dir=rt.data_root / "archive")
    vec_store = getattr(rt, "vector_store", None)
    compacted = int(vec_store.compact_all_deltas()) if (vec_store is not None and callable(getattr(vec_store, "compact_all_deltas", None))) else 0
    ckpt = list(rt.wal_checkpoint_fn()) if rt.wal_checkpoint_fn is not None else [0, 0, 0]
    return {"archived_cold": rep.archived_cold, "pruned_stub": rep.pruned_stub, "vectors_compacted": compacted, "wal_checkpoint": ckpt, "pruned_backups": 0}
