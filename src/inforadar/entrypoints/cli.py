"""CLI parser and command dispatcher (strictly depends only on contracts & usecases)."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
from typing import Any

from inforadar.entrypoints.http.server import serve_http
from inforadar.entrypoints.jobs import AppRuntime, run_cycle, run_offline_replay, run_rebuild_derived
from inforadar.entrypoints.jobs_ops import (
    import_v1_intents,
    run_ask_command,
    run_dream,
    run_index_vectors,
    run_maintain,
    sync_and_cycle,
)
from inforadar.entrypoints.sync_progress import clear_sync_progress, should_run_cycle_backup, write_sync_progress
from inforadar.usecases.collect_native import run_native_collectors, run_v1_config_import
from inforadar.usecases.plan import BudgetExceededError, estimate_plan, require_plan_within_budget
from inforadar.usecases.publish import dispatch_outbox


def build_cli_parser() -> argparse.ArgumentParser:
    """Build argument parser for all InfoRadar2 CLI subcommands."""
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--env", choices=("shadow", "main"), default=argparse.SUPPRESS)
    common.add_argument("--data-root", default=argparse.SUPPRESS)

    env_default = os.environ.get("INFORADAR_ENV", "shadow").strip().lower()
    if env_default not in ("shadow", "main"):
        env_default = "shadow"
    parser = argparse.ArgumentParser(prog="radar", description="InfoRadar2 V2 CLI")
    parser.add_argument("--env", choices=("shadow", "main"), default=env_default)
    parser.add_argument("--data-root", default=None)

    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("init", parents=[common], help="Explicitly initialize databases (sole mode=rwc path)")

    p_plan = sub.add_parser("plan", parents=[common], help="Dry-run cost estimator and hard budget check")
    p_plan.add_argument("--since-days", type=int, default=7)
    p_plan.add_argument("--enforce", action="store_true", help="Exit non-zero if over budget")

    p_bridge = sub.add_parser("bridge-v1", parents=[common], help="Read-only bridge ingest from V1 radar.db")
    p_bridge.add_argument("--v1-db", required=True)
    p_bridge.add_argument("--since-days", type=int, default=3)
    p_bridge.add_argument("--limit", type=int, default=600)

    p_cycle = sub.add_parser("run-cycle", parents=[common], help="Run Read -> Match -> Discover -> Compose -> Publish")
    p_cycle.add_argument("--day", default=None)
    p_cycle.add_argument("--deterministic", action="store_true")
    p_cycle.add_argument("--force-publish", action="store_true")

    p_replay = sub.add_parser("replay", parents=[common], help="Run deterministic offline replay")
    p_replay.add_argument("--offline", action="store_true", default=True)
    p_replay.add_argument("--fixture", default=None)

    sub.add_parser("publish", parents=[common], help="Dispatch pending outbox items idempotently")
    sub.add_parser("rebuild-derived", parents=[common], help="Delete and rebuild derived.sqlite from radar.sqlite")

    p_drill = sub.add_parser("restore-drill", parents=[common], help="Backup and verify isolated restore drill")
    p_drill.add_argument("--snapshot-dir", default=None)

    p_erase = sub.add_parser("erase", parents=[common], help="Explicit owner erasure for an uncited artifact")
    p_erase.add_argument("--artifact-a", type=int, required=True)
    p_erase.add_argument("--confirm", required=True)
    p_erase.add_argument("--actor", default="owner")
    p_erase.add_argument("--reason", required=True)

    p_serve = sub.add_parser("serve", parents=[common], help="Start HTTP server for Web UI and API")
    p_serve.add_argument("--host", default="127.0.0.1")
    p_serve.add_argument("--port", type=int, default=18421)

    p_hind = sub.add_parser("hindsight", parents=[common], help="Run read-only V1 vs V2 7-stage hindsight evaluator")
    p_hind.add_argument("--v1-db", required=True)
    p_hind.add_argument("--since-days", type=int, default=7)
    p_hind.add_argument("--limit", type=int, default=1000)
    p_hind.add_argument("--output", default=None)

    p_imp = sub.add_parser("import-v1-intents", parents=[common], help="Idempotently import V1 constitution.md rules")
    p_imp.add_argument("--constitution", required=True)

    p_ask = sub.add_parser("ask", parents=[common], help="Ask Radar read-only Q&A over verified evidence")
    p_ask.add_argument("query")
    p_ask.add_argument("--limit", type=int, default=8)
    p_ask.add_argument("--effort", default="auto", help="auto or any live Magpie reasoning level (e.g. none/low/medium/high/max)")
    p_ask.add_argument("--json", action="store_true", dest="as_json")

    p_idx = sub.add_parser("index-vectors", parents=[common], help="Backfill bge-m3 vector shards for Observations")
    p_idx.add_argument("--limit", type=int, default=5000)

    p_sync = sub.add_parser("sync-and-cycle", parents=[common], help="Bridge V1 or run native collectors, run cycle, checkpoint, optional backup")
    p_sync.add_argument("--v1-db", default=None)
    p_sync.add_argument("--native", action="store_true", help="Run native collectors before/instead of V1 bridge")
    p_sync.add_argument("--native-limit", type=int, default=500)
    p_sync.add_argument("--since-days", type=int, default=2)
    p_sync.add_argument("--limit", type=int, default=5000)
    p_sync.add_argument("--day", default=None)
    p_sync.add_argument("--constitution", default=None)
    p_sync.add_argument("--backup", action="store_true")
    p_sync.add_argument("--deterministic", action="store_true")
    p_sync.add_argument("--force-publish", action="store_true")

    p_col = sub.add_parser("collect", parents=[common], help="Run one or all native collectors")
    p_col.add_argument("--source", default=None, help="Specific collector name (omit to run all enabled)")
    p_col.add_argument("--limit", type=int, default=500)

    p_imp_src = sub.add_parser("import-v1-sources", parents=[common], help="Import V1 source configs (dry-run by default)")
    p_imp_src.add_argument("--v1-db", default=None)
    p_imp_src.add_argument("--v1-config-dir", default=None)
    p_imp_src.add_argument("--constitution", default=None)
    p_imp_src.add_argument("--apply", action="store_true", help="Apply changes instead of dry-run")

    p_maint = sub.add_parser("maintain", parents=[common], help="Archive cold artifacts (gzip), compact vectors, checkpoint WALs, prune backups")
    p_maint.add_argument("--with-dream", action="store_true", help="Generate bounded dreaming proposals after maintenance")

    p_dream = sub.add_parser("dream", parents=[common], help="Generate bounded dreaming proposals (never auto-applies)")
    p_dream.add_argument("--lookback-days", type=int, default=14)
    p_dream.add_argument("--ttl-days", type=int, default=7)
    p_dream.add_argument("--deterministic", action="store_true")

    return parser


def _print_json(data: Any) -> None:
    print(json.dumps(data, ensure_ascii=False, indent=2))


def _run_native_sync_and_cycle(rt: AppRuntime, args: argparse.Namespace) -> dict[str, Any]:
    result: dict[str, Any] = {}
    started_ms = rt.clock.now_ms()
    force_publish = bool(getattr(args, "force_publish", False))
    respect_schedule = args.day is None and not force_publish
    try:
        write_sync_progress(rt.data_root, active=True, stage="collecting", label="采集信源中", detail="准备原生信源采集", started_ms=started_ms, now_ms=started_ms)
        if args.constitution:
            result["constitution"] = import_v1_intents(rt, args.constitution)
        def _on_src_done(src_name: str, done_idx: int, total: int) -> None:
            write_sync_progress(rt.data_root, active=True, stage="collecting", label="采集信源中", detail=f"已完成 {src_name}（{done_idx}/{total}）", done=done_idx, total=total, started_ms=started_ms, now_ms=rt.clock.now_ms())
        result["native_collect"] = run_native_collectors(
            rt.native_collectors or {}, radar_store=rt.radar_store, ops_store=rt.ops_store,
            clock=rt.clock, config=rt.config, limit=int(getattr(args, "native_limit", 500)),
            on_source_done=_on_src_done, source_config_store=getattr(rt, "source_config_store", None),
        )
        result["cycle"] = run_cycle(rt, day_label=args.day, deterministic_only=bool(args.deterministic), respect_schedule=respect_schedule, force_publish=force_publish, progress_root=rt.data_root, started_ms=started_ms)
        skipped_read = bool(result["cycle"].get("skipped_before_read"))
        write_sync_progress(rt.data_root, active=True, stage="finalizing", label="收尾与备份中", detail="WAL 检查点" if skipped_read else "压缩向量 / WAL 检查点", started_ms=started_ms, now_ms=rt.clock.now_ms())
        vec_store = getattr(rt, "vector_store", None)
        if not skipped_read and vec_store is not None and callable(getattr(vec_store, "compact_all_deltas", None)):
            result["vectors_compacted"] = int(vec_store.compact_all_deltas())
        if rt.wal_checkpoint_fn is not None:
            result["wal_checkpoint"] = list(rt.wal_checkpoint_fn())
        if args.backup:
            if not should_run_cycle_backup(rt.data_root, result["cycle"], now_ms=rt.clock.now_ms(), interval_hours=int(getattr(rt.config, "collect_only_backup_interval_hours", 12))):
                result["backup"] = {"status": "skipped_collect_only"}
            else:
                backup_fn = getattr(rt, "backup_fn", None)
                result["backup"] = backup_fn() if callable(backup_fn) else {"status": "unavailable"}
        ping_fn = getattr(rt.delivery, "ping_deadman", None)
        if callable(ping_fn) and not result["cycle"].get("budget_halted", False):
            dm_ok, dm_tag = ping_fn()
            result["deadman"] = {"ok": dm_ok, "receipt": dm_tag}
        return result
    finally:
        clear_sync_progress(rt.data_root, now_ms=rt.clock.now_ms())


def dispatch_cli(args: argparse.Namespace, rt: AppRuntime) -> int:
    """Execute parsed CLI command against injected AppRuntime."""
    cmd = args.command
    if cmd == "init":
        _print_json({"status": "initialized", "env": rt.env, "data_root": str(rt.data_root), "migrations": rt.init_fn()})
        return 0
    if cmd == "plan":
        since_ms = max(0, rt.clock.now_ms() - args.since_days * 86_400_000)
        est = estimate_plan(rt.radar_store, rt.derived_store, rt.ops_store, rt.clock, rt.config, since_known_ms=since_ms)
        _print_json(json.loads(est.model_dump_json()))
        if args.enforce:
            try:
                require_plan_within_budget(est)
            except BudgetExceededError:
                return 2
        return 0 if est.within_budget else 2
    if cmd == "bridge-v1":
        _print_json(rt.bridge_v1_fn(args.v1_db, args.since_days, args.limit))
        return 0
    if cmd == "run-cycle":
        started_ms = rt.clock.now_ms()
        try:
            _print_json(run_cycle(
                rt, day_label=args.day, deterministic_only=bool(args.deterministic),
                force_publish=bool(getattr(args, "force_publish", False)),
                progress_root=rt.data_root, started_ms=started_ms,
            ))
        finally:
            clear_sync_progress(rt.data_root, now_ms=rt.clock.now_ms())
        return 0
    if cmd == "replay":
        default_fixture = Path(rt.web_root).parent / "tests" / "replay" / "fixtures" / "multi_day_replay.json"
        _print_json(run_offline_replay(rt, Path(args.fixture) if args.fixture else default_fixture, deterministic_only=True))
        return 0
    if cmd == "publish":
        rep = dispatch_outbox(rt.radar_store, rt.delivery, rt.clock, env=rt.config.env)
        _print_json({"attempted": rep.attempted, "sent": rep.sent, "uncertain": rep.uncertain})
        return 0
    if cmd == "rebuild-derived":
        _print_json({"status": "rebuilt", "segments_rebuilt": run_rebuild_derived(rt)})
        return 0
    if cmd == "restore-drill":
        _print_json(rt.restore_drill_fn(args.snapshot_dir))
        return 0
    if cmd == "erase":
        _print_json(rt.erase_fn(args.artifact_a, args.confirm, args.actor, args.reason))
        return 0
    if cmd == "serve":
        serve_http(rt, host=args.host, port=args.port)
        return 0
    if cmd == "hindsight":
        _print_json(rt.hindsight_fn(args.v1_db, args.since_days, args.limit, args.output))
        return 0
    if cmd == "import-v1-intents":
        _print_json(import_v1_intents(rt, args.constitution))
        return 0
    if cmd == "ask":
        res = run_ask_command(rt, query=args.query, limit=args.limit, effort=args.effort)
        if args.as_json:
            _print_json(res)
        else:
            mode_tag = "云端综合问答" if res["used_llm"] else "离线词法模式"
            eff = f" · 推理档位: {res['effort_used']}" if res["effort_used"] else ""
            vec = " · bge-m3" if res["vector_enabled"] else ""
            print(f"[{mode_tag}{eff}{vec} · 命中 {len(res['hits'])} 条]\n")
            print(res["answer"])
        return 0
    if cmd == "index-vectors":
        _print_json(run_index_vectors(rt, limit=args.limit))
        return 0
    if cmd == "collect":
        _print_json(run_native_collectors(
            rt.native_collectors or {}, radar_store=rt.radar_store, ops_store=rt.ops_store,
            clock=rt.clock, config=rt.config, source=args.source, limit=args.limit,
            source_config_store=getattr(rt, "source_config_store", None),
        ))
        return 0
    if cmd == "import-v1-sources":
        _print_json(run_v1_config_import(
            rt.v1_config_importer, dry_run=(not bool(args.apply)),
            v1_db_path=args.v1_db, v1_config_dir=args.v1_config_dir, constitution_path=args.constitution,
        ))
        return 0
    if cmd == "sync-and-cycle":
        use_native = bool(args.native) or os.environ.get("INFORADAR_NATIVE_COLLECT", "").strip() == "1"
        if use_native:
            _print_json(_run_native_sync_and_cycle(rt, args))
            return 0
        if not args.v1_db:
            _print_json({"error": "--v1-db is required unless --native or INFORADAR_NATIVE_COLLECT=1 is set"})
            return 2
        started_ms = rt.clock.now_ms()
        force_publish = bool(getattr(args, "force_publish", False))
        try:
            _print_json(sync_and_cycle(
                rt, v1_db=args.v1_db, since_days=args.since_days, limit=args.limit,
                day_label=args.day, constitution_path=args.constitution,
                backup=bool(args.backup), deterministic_only=bool(args.deterministic),
                force_publish=force_publish, started_ms=started_ms, emit_progress=True,
                run_cycle_fn=run_cycle,
            ))
        finally:
            clear_sync_progress(rt.data_root, now_ms=rt.clock.now_ms())
        return 0
    if cmd == "maintain":
        _print_json(run_maintain(rt, with_dream=bool(getattr(args, "with_dream", False))))
        return 0
    if cmd == "dream":
        _print_json(run_dream(rt, lookback_days=int(args.lookback_days), proposal_ttl_days=int(args.ttl_days), deterministic_only=bool(args.deterministic)))
        return 0
    raise ValueError(f"unsupported command: {cmd}")
