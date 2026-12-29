"""Helper: record truthful per-artifact-source health rows and alias fallbacks."""

from __future__ import annotations

from collections import Counter
from collections.abc import Sequence
from typing import Any

from inforadar.contracts.coverage import CoverageStatus, SourceCoverage
from inforadar.ports.store import OpsStorePort

SOURCE_HEALTH_ALIASES: dict[str, tuple[str, ...]] = {
    "tg_group": ("telegram",),
    "qq_group": ("dropzone",),
    "wechat_group": ("dropzone",),
    "wechat_mp": ("rss", "dropzone"),
    "coolapk": ("rss",),
    "email": ("mail",),
}

_COLLECTOR_DEFAULT_SOURCES: dict[str, tuple[str, ...]] = {
    "telegram": ("tg_group",),
    "mail": ("email",),
    "dropzone": ("qq_group", "wechat_group", "wechat_mp"),
    "rss": ("rss", "wechat_mp", "coolapk"),
}


def _enabled_rss_sources(source_config_store: Any) -> set[str]:
    list_feeds = getattr(source_config_store, "list_source_feeds", None)
    if not callable(list_feeds):
        return set()
    out: set[str] = set()
    try:
        for feed in list_feeds(enabled_only=True) or ():
            src = str(getattr(feed, "source", "") or "").strip().lower()
            if src in {"rss", "wechat_mp", "coolapk"}:
                out.add(src)
    except Exception:
        return set()
    return out


def record_artifact_source_health(
    collector_name: str,
    items: Sequence[Any],
    status: CoverageStatus,
    note: str,
    ops_store: OpsStorePort,
    recorded_ms: int,
    *,
    source_config_store: Any = None,
) -> None:
    """Emit per-artifact-source `SourceCoverage` rows mapped from collector output."""
    counts: Counter[str] = Counter()
    for item in items:
        src = str(getattr(item, "source", "") or "").strip().lower()
        if src:
            counts[src] += 1

    cname = collector_name.strip().lower()
    targets: set[str] = set(_COLLECTOR_DEFAULT_SOURCES.get(cname, ()))
    targets.update(counts.keys())
    if cname == "rss":
        targets.update(_enabled_rss_sources(source_config_store))

    for art_src in sorted(targets):
        if art_src == cname:
            continue
        cnt = int(counts.get(art_src, 0))
        eff_note = note or ("采样正常（本窗口无新增）" if cnt == 0 and status == CoverageStatus.COMPLETE else "")
        ops_store.record_source_health(
            SourceCoverage(
                source=art_src, channel="*", status=status,
                collected_count=cnt, note=eff_note, recorded_ms=recorded_ms,
            ),
            recorded_ms,
        )
