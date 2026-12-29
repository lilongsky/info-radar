"""Sole composition root wiring adapters into usecases and entrypoints."""

from __future__ import annotations

import dataclasses
import inspect
import json
import os
import sys
import threading
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from inforadar.contracts.config import BudgetDecision, RuntimeConfig
from inforadar.contracts.coverage import QuarantineState
from inforadar.domain.admission import compute_read_cache_key
from inforadar.domain.budget import evaluate_budget
from inforadar.domain.tokenizer import tokenize_for_fts
from inforadar.entrypoints.cli import build_cli_parser, dispatch_cli
from inforadar.entrypoints.jobs import AppRuntime, MutableReplayClock
from inforadar.usecases.ingest import ingest_from_source
from inforadar.usecases.maintain_ops import run_full_maintenance

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from evals.hindsight.report import build_hindsight_report, write_hindsight_report  # noqa: E402
from inforadar.adapters.magpie import MagpieClient, MagpieReaderAdapter  # noqa: E402
from inforadar.adapters.notify import MainDeliveryAdapter, ShadowSink  # noqa: E402
from inforadar.adapters.search import DailyVectorStore, FtsIndexAdapter, HybridSearchAdapter, OllamaEmbedder  # noqa: E402
from inforadar.adapters.search.vector_indexer import ObservationVectorIndexer  # noqa: E402
from inforadar.adapters.search.web_probe import PublicWebSearchAdapter  # noqa: E402
from inforadar.adapters.sources import build_native_collectors, check_we_mp_rss_health  # noqa: E402
from inforadar.adapters.sources.bilibili_auth import BilibiliAuthManager  # noqa: E402
from inforadar.adapters.sources.telegram_auth import TelegramAuthManager  # noqa: E402
from inforadar.adapters.sqlite import (  # noqa: E402
    SqliteDerivedStore, SqliteOpsStore, SqliteRadarStore, SqliteSourceConfigStore, apply_ops_migrations,
    erase_artifact, init_databases, open_sqlite, rebuild_derived_database, wal_truncate_checkpoint,
)
from inforadar.adapters.v1_bridge import V1BridgeSource, V1HindsightInspectionAdapter  # noqa: E402
from inforadar.adapters.v1_bridge.channel_names import load_v1_channel_names  # noqa: E402
from inforadar.adapters.v1_bridge.config_import import import_v1_source_config  # noqa: E402
from inforadar.adapters.vision import ContentAddressedObjectStore  # noqa: E402
from ops.backup import _shell_encrypt_hook, prune_old_backups, run_backup, sync_snapshot_to_nas  # noqa: E402
from ops.restore_drill import run_restore_drill  # noqa: E402

DEFAULT_DATA_PARENT = Path(
    os.environ.get("INFORADAR_DATA_PARENT", str(Path.home() / "Library/Application Support/InfoRadar2/data"))
)
DEFAULT_V1_DB = Path(os.environ.get("INFORADAR_V1_DB", str(Path.home() / "info-radar/data/radar.db")))
_USER_SETTINGS_ALLOWLIST = frozenset({
    "cadence_modes", "primary_cadence_mode", "digest_am_hour", "digest_pm_hour",
    "tz_offset_hours", "daily_budget_usd_micro", "max_cards_per_issue",
    "max_alert_cards_per_issue", "dynamic_effort_enabled", "enable_daytime_alerts", "read_only_when_due",
})


def _apply_user_settings_overlay(base: RuntimeConfig, data_root: Path) -> RuntimeConfig:
    path = data_root / "user_settings.json"
    if not path.is_file():
        return base
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            return base
        overlay = {k: v for k, v in raw.items() if k in _USER_SETTINGS_ALLOWLIST}
        if not overlay:
            return base
        if "cadence_modes" in overlay and isinstance(overlay["cadence_modes"], list):
            overlay["cadence_modes"] = tuple(overlay["cadence_modes"])
        return RuntimeConfig.model_validate({**base.model_dump(), **overlay})
    except Exception:
        return base


class SystemClock:
    """Real wall-clock ClockPort implementation."""

    def now_ms(self) -> int:
        return int(time.time() * 1000)


class OpsBudgetAdapter:
    """BudgetPort implementation backed by OpsStorePort and domain.budget."""

    def __init__(self, ops_store: SqliteOpsStore, clock: Any, config: RuntimeConfig) -> None:
        self._ops, self._clock, self._config = ops_store, clock, config
        self._lock = threading.Lock()

    def current_day(self) -> str:
        t = time.gmtime(self._clock.now_ms() / 1000.0)
        return f"{t.tm_year:04d}-{t.tm_mon:02d}-{t.tm_mday:02d}"

    def update_config(self, config: RuntimeConfig) -> None:
        with self._lock:
            self._config = config

    def check_budget(self, estimated_usd_micro: int, for_backfill: bool = False) -> BudgetDecision:
        with self._lock:
            spent = self._ops.get_daily_spend_usd_micro(self.current_day())
            return evaluate_budget(spent, estimated_usd_micro, self._config, for_backfill=for_backfill)

    def reserve(self, spend_id: str, model: str, held_usd_micro: int) -> bool:
        with self._lock:
            day, now_ms = self.current_day(), self._clock.now_ms()
            atomic_fn = getattr(self._ops, "reserve_spend_if_allowed", None)
            if callable(atomic_fn):
                limit = self._config.daily_budget_usd_micro
                return bool(atomic_fn(
                    spend_id=spend_id, day=day, env=self._config.env, model=model,
                    held_usd_micro=held_usd_micro, daily_limit_usd_micro=(10**15 if limit is None else limit),
                    created_ms=now_ms,
                ))
            spent = self._ops.get_daily_spend_usd_micro(day)
            if not evaluate_budget(spent, held_usd_micro, self._config, for_backfill=False).allowed:
                return False
            self._ops.hold_spend(spend_id=spend_id, day=day, env=self._config.env, model=model, held_usd_micro=held_usd_micro, created_ms=now_ms)
            return True

    def settle(self, spend_id: str, paid_usd_micro: int) -> None:
        with self._lock:
            self._ops.settle_spend(spend_id, paid_usd_micro, self._clock.now_ms())

    def record_failure(self, key: str, error: str) -> QuarantineState:
        with self._lock:
            return self._ops.record_quarantine_strike(key, error, self._clock.now_ms(), max_strikes=self._config.quarantine_max_strikes)

    def is_quarantined(self, key: str) -> bool:
        with self._lock:
            return self._ops.is_quarantined(key)


def _env_int(name: str, default: int, lo: int, hi: int) -> int:
    try:
        return max(lo, min(hi, int(os.environ.get(name, "").strip() or default)))
    except ValueError:
        return default


def _sqlite_open_opts(db_path: Path, role: str, for_server: bool) -> dict[str, Any]:
    """Per-role SQLite memory sizing with mmap_size=0 on /Volumes/ to prevent USB-C SIGBUS."""
    mmap_bytes = 0 if str(db_path.resolve()).startswith("/Volumes/") else 33554432
    cache_kib = 2000 if role == "ops" else ((8000 if role == "radar" else 4000) if for_server else 16000)
    return {"cache_kib": cache_kib, "mmap_bytes": mmap_bytes, "temp_store": "FILE"}


def build_runtime(
    *,
    env: str = "shadow",
    data_root: Path | None = None,
    open_existing_dbs: bool = True,
    offline: bool = False,
    replay_clock: bool = False,
    for_server: bool = False,
) -> AppRuntime:
    """Wire concrete adapters into AppRuntime without exposing them to entrypoints."""
    env_root = os.environ.get("INFORADAR_DATA_ROOT", "").strip()
    resolved_root = Path(data_root) if data_root is not None else (Path(env_root) if env_root else (DEFAULT_DATA_PARENT / env))
    derived_override = os.environ.get("INFORADAR_DERIVED_DIR", "").strip()
    derived_root = Path(derived_override) if derived_override else resolved_root
    is_main = env == "main"
    default_cfg = RuntimeConfig()
    modes = (default_cfg.primary_cadence_mode,) if is_main else default_cfg.cadence_modes
    config = _apply_user_settings_overlay(
        RuntimeConfig(
            env="main" if is_main else "shadow",
            tz_offset_hours=_env_int("INFORADAR_TZ_OFFSET_HOURS", 0, -12, 14),
            cadence_modes=modes,
            batch_segments=_env_int("INFORADAR_BATCH_SEGMENTS", default_cfg.batch_segments, 1, 32),
            batch_max_chars=_env_int("INFORADAR_BATCH_MAX_CHARS", default_cfg.batch_max_chars, 400, 16000),
            cloud_gateway_concurrency=_env_int("INFORADAR_CLOUD_CONCURRENCY", default_cfg.cloud_gateway_concurrency, 1, 16),
        ),
        resolved_root,
    )
    clock: Any = MutableReplayClock() if replay_clock else SystemClock()
    conns: dict[str, Any] = {}
    radar_store: SqliteRadarStore | None = None
    derived_store: SqliteDerivedStore | None = None
    ops_store: SqliteOpsStore | None = None

    if open_existing_dbs:
        conns["radar"] = open_sqlite(resolved_root / "radar.sqlite", allow_create=False, **_sqlite_open_opts(resolved_root / "radar.sqlite", "radar", for_server))
        conns["derived"] = open_sqlite(derived_root / "derived.sqlite", allow_create=False, **_sqlite_open_opts(derived_root / "derived.sqlite", "derived", for_server))
        conns["ops"] = open_sqlite(resolved_root / "ops.sqlite", allow_create=False, **_sqlite_open_opts(resolved_root / "ops.sqlite", "ops", for_server))
        apply_ops_migrations(conns["ops"])
        radar_store, derived_store, ops_store = SqliteRadarStore(conns["radar"]), SqliteDerivedStore(conns["derived"]), SqliteOpsStore(conns["ops"])

    object_store = ContentAddressedObjectStore(resolved_root / "objects")
    budget = OpsBudgetAdapter(ops_store, clock, config) if ops_store is not None else None
    magpie_client = None if offline else MagpieClient(max_tokens=config.max_tokens, budget=budget, clock=clock)
    web_search = None if offline else PublicWebSearchAdapter()
    reader_adapter = MagpieReaderAdapter(client=magpie_client, clock=clock, offline=offline, cache_key_fn=compute_read_cache_key)
    delivery: Any = MainDeliveryAdapter(resolved_root, deadman_url=config.deadman_url) if config.env == "main" else ShadowSink(resolved_root / "reports" / "shadow_outbox.jsonl")

    vector_store: DailyVectorStore | None = None
    vector_indexer: ObservationVectorIndexer | None = None
    embedder: OllamaEmbedder | None = None
    hybrid_search = None
    if radar_store is not None and derived_store is not None:
        fts = FtsIndexAdapter(derived_store, tokenize_for_fts)
        vs_kwargs: dict[str, Any] = {"hot_window_days": config.vector_hot_window_days, "precision": config.vector_precision}
        if "max_cached_mb" in inspect.signature(DailyVectorStore.__init__).parameters:
            vs_kwargs["max_cached_mb"] = config.vector_hot_cache_max_mb
        vector_store = DailyVectorStore(resolved_root / "vectors", **vs_kwargs)
        embedder = None if offline else OllamaEmbedder()
        hybrid_search = HybridSearchAdapter(radar_store, derived_store, fts, vector_store=vector_store, embedder=embedder)
        if embedder is not None:
            vector_indexer = ObservationVectorIndexer(radar_store, derived_store, vector_store, embedder)

    def _init_fn() -> dict[str, Any]:
        return init_databases(resolved_root, derived_dir=derived_root)

    def _bridge_v1_fn(v1_db: str, since_days: int, limit: int) -> dict[str, Any]:
        assert radar_store is not None and ops_store is not None
        since_ms = max(0, clock.now_ms() - since_days * 86_400_000) if since_days > 0 else 0
        src = V1BridgeSource(v1_db, clock=clock, radar_store=radar_store, initial_since_ms=since_ms, tg_burst_window_ms=config.tg_burst_window_seconds * 1000, tg_burst_max_chars=config.tg_burst_max_chars, tg_burst_max_item_chars=config.tg_burst_max_item_chars, max_subtitle_chars=config.max_subtitle_chars)
        rep = ingest_from_source(source_port=src, radar_store=radar_store, ops_store=ops_store, clock=clock, config=config, stream="v1_bridge", source_name="v1_bridge", max_items=limit, sweep_revisions_since_ms=since_ms if since_ms > 0 else None)
        return {"stream": rep.stream, "ingested_count": rep.ingested_count, "revision_count": rep.revision_count, "cursor": rep.cursor}

    def _rebuild_derived_fn() -> int:
        if "derived" in conns:
            conns["derived"].close()
        rebuild_derived_database(resolved_root, derived_dir=derived_root)
        new_conn = open_sqlite(derived_root / "derived.sqlite", allow_create=False, **_sqlite_open_opts(derived_root / "derived.sqlite", "derived", for_server))
        conns["derived"] = new_conn
        if derived_store is not None:
            derived_store._conn = new_conn
        return 0

    def _backup_fn() -> dict[str, Any]:
        backup_root = resolved_root / "backups"
        enc_cmd = os.environ.get("INFORADAR_BACKUP_ENCRYPT_CMD", "").strip()
        manifest = run_backup(resolved_root, backup_root, encrypt_fn=_shell_encrypt_hook(enc_cmd) if enc_cmd else None)
        pruned = prune_old_backups(backup_root, keep=config.backup_keep_snapshots)
        nas_res = sync_snapshot_to_nas(Path(manifest.snapshot_dir), os.environ.get("INFORADAR_NAS_BACKUP_DIR", "").strip() or None)
        return {**dataclasses.asdict(manifest), "pruned_backups": pruned, "nas_sync": nas_res}

    def _restore_drill_fn(snapshot_dir: str | None) -> dict[str, Any]:
        snap = Path(snapshot_dir) if snapshot_dir else Path(run_backup(resolved_root, resolved_root / "backups").snapshot_dir)
        return dataclasses.asdict(run_restore_drill(snap))

    def _erase_fn(artifact_a: int, confirm: str, actor: str, reason: str) -> dict[str, Any]:
        assert "radar" in conns and "ops" in conns and derived_store is not None
        is_ref = (lambda sha: any(radar_store.is_artifact_cited(a) for a in derived_store.find_artifacts_by_media(sha256=sha))) if radar_store is not None else False
        return dataclasses.asdict(erase_artifact(conns["radar"], conns["ops"], artifact_a=artifact_a, confirmation=confirm, actor=actor, reason=reason, now_ms=clock.now_ms(), data_root=resolved_root, object_store=object_store, is_media_referenced=is_ref))

    def _hindsight_fn(v1_db: str | None, since_days: int, limit: int, output: str | None) -> dict[str, Any]:
        assert radar_store is not None and derived_store is not None
        db_path = Path(v1_db) if v1_db else DEFAULT_V1_DB
        if not db_path.is_file():
            return {"summary": f"V1 数据库未找到: {db_path}", "stages": [], "hot_topics_traceback": []}
        since_ms = max(0, clock.now_ms() - since_days * 86_400_000) if since_days > 0 else 0
        report = build_hindsight_report(v1_port=V1HindsightInspectionAdapter(db_path), radar_store=radar_store, derived_store=derived_store, since_ms=since_ms, limit=limit, now_ms=clock.now_ms())
        if output:
            write_hindsight_report(report, output)
        return report

    def _ask_options_fn() -> dict[str, Any]:
        if magpie_client is None:
            model_name = "offline"
            return {"model": model_name, "display_name": model_name, "reasoning_levels": [], "source": "unavailable"}
        return magpie_client.fetch_model_reasoning_levels()

    def _index_vectors_fn(limit: int) -> dict[str, Any]:
        if vector_indexer is None:
            return {"status": "unavailable", "indexed": 0, "limit": limit}
        indexed = vector_indexer.backfill_missing(limit=limit, compact=True, unload_after=True)
        return {"status": "ok", "indexed": indexed, "limit": limit}

    def _wal_checkpoint_fn() -> tuple[int, int, int]:
        busy = log_frames = ckpt_frames = 0
        for name in ("radar", "derived", "ops"):
            if name in conns:
                b, lg, ck = wal_truncate_checkpoint(conns[name])
                busy, log_frames, ckpt_frames = max(busy, b), log_frames + lg, ckpt_frames + ck
        return (busy, log_frames, ckpt_frames)

    def _maintain_fn() -> dict[str, Any]:
        assert radar_store is not None and derived_store is not None and ops_store is not None
        return run_full_maintenance(radar_store, derived_store, ops_store, object_store, clock, config, data_root=resolved_root, vector_store=vector_store, wal_checkpoint_fn=_wal_checkpoint_fn, prune_backups_fn=lambda: prune_old_backups(resolved_root / "backups", keep=config.backup_keep_snapshots))

    def _v1_config_importer(*, dry_run: bool = True, v1_db_path: str | None = None, v1_config_dir: str | None = None, constitution_path: str | None = None) -> Any:
        assert source_config_store is not None
        db = Path(v1_db_path) if v1_db_path else DEFAULT_V1_DB
        c_src = Path(constitution_path) if constitution_path else (db.parent / "constitution.md")
        return import_v1_source_config(source_config_store, db, v1_config_dir=(Path(v1_config_dir) if v1_config_dir else None), constitution_src=c_src, constitution_dst=resolved_root / "constitution.md", dry_run=dry_run)

    def _wechat_mp_health_fn() -> dict[str, Any]:
        res = check_we_mp_rss_health(env=os.environ)
        return {**res, "ok": bool(res.get("reachable")), "status": "ok" if res.get("reachable") else "unavailable"}

    def _close_fn() -> None:
        for obj in (embedder, magpie_client, web_search):
            if obj is not None and callable(getattr(obj, "close", None)):
                try:
                    obj.close()
                except Exception:
                    pass
        for conn in conns.values():
            try:
                conn.close()
            except Exception:
                pass

    source_config_store = SqliteSourceConfigStore(conns["ops"]) if "ops" in conns else None
    if source_config_store is not None and not source_config_store.get_collector_kv("channel_names_cache") and DEFAULT_V1_DB.is_file():
        if (cached_names := load_v1_channel_names(DEFAULT_V1_DB)):
            source_config_store.set_collector_kv("channel_names_cache", json.dumps(cached_names, ensure_ascii=False))
    native_collectors = build_native_collectors(source_config_store, data_dir=resolved_root, env=os.environ) if source_config_store is not None else {}
    bilibili_auth = BilibiliAuthManager(resolved_root)
    telegram_auth = TelegramAuthManager(source_config_store, data_dir=resolved_root) if source_config_store is not None else None
    return AppRuntime(
        env=env, data_root=resolved_root, web_root=REPO_ROOT / "web", config=config,
        radar_store=radar_store, derived_store=derived_store, ops_store=ops_store,
        object_store=object_store, clock=clock, reader=reader_adapter, synthesizer=reader_adapter,
        delivery=delivery, hybrid_search=hybrid_search, budget=budget,
        init_fn=_init_fn, bridge_v1_fn=_bridge_v1_fn, rebuild_derived_fn=_rebuild_derived_fn,
        restore_drill_fn=_restore_drill_fn, erase_fn=_erase_fn, hindsight_fn=_hindsight_fn,
        wal_checkpoint_fn=_wal_checkpoint_fn, close_fn=_close_fn,
        vector_store=vector_store, vector_indexer=vector_indexer, write_lock=threading.RLock(),
        ask_options_fn=_ask_options_fn, backup_fn=_backup_fn, index_vectors_fn=_index_vectors_fn,
        maintain_fn=_maintain_fn, web_search=web_search,
        source_config_store=source_config_store, native_collectors=native_collectors,
        v1_config_importer=_v1_config_importer, bilibili_auth=bilibili_auth,
        telegram_auth=telegram_auth, wechat_mp_health_fn=_wechat_mp_health_fn,
    )


def cli_main(argv: Sequence[str] | None = None) -> int:
    """Console entry point registered in pyproject.toml (`radar`)."""
    parser = build_cli_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    is_init = args.command == "init"
    is_replay = args.command == "replay"
    rt = build_runtime(
        env=args.env,
        data_root=Path(args.data_root) if args.data_root else None,
        open_existing_dbs=not is_init,
        offline=is_replay,
        replay_clock=is_replay,
        for_server=(args.command == "serve"),
    )
    try:
        return dispatch_cli(args, rt)
    finally:
        if rt.close_fn is not None:
            rt.close_fn()
