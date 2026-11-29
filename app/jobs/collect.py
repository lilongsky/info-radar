from __future__ import annotations

import argparse
import fcntl
import json
import logging
import os
from datetime import date
from subprocess import DEVNULL, SubprocessError, run as run_command

import httpx
import yaml

from ..collectors import apple_mail, dropzone, email_imap, icloud_inbox, rss
from ..config import Settings
from ..db import Database
from ..memory.markdown_store import MarkdownStore
from ..pipeline.image_reader import image_run_budget
from ..pipeline.pricing import allow_scheduled_llm
from ..push.fallback_alert import warn_if_overdue
from ..push.webpush import notify
from ..vector_store import VectorStore

log = logging.getLogger(__name__)


def run(settings: Settings, rebuild_vectors: bool = False, *, allow_vision: bool | None = None) -> dict:
    if allow_vision is None:
        allow_vision = True
    db = Database(settings.data / "radar.db")
    db.initialize()
    with (settings.data / ".collect.lock").open("ab") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return {"busy": True}
        return _collect(settings, db, rebuild_vectors, allow_vision=allow_vision)


def _source_config(settings: Settings, filename: str) -> dict:
    try:
        config = settings.yaml(filename)
        if isinstance(config, dict):
            return config
        log.warning("Skipping %s: expected a mapping", filename)
    except (OSError, UnicodeError, yaml.YAMLError) as error:
        log.warning("Skipping %s (%s)", filename, type(error).__name__)
    return {}


def _source_entries(config: dict, section: str, label: str, *required: str):
    entries = config.get(section, [])
    if not isinstance(entries, list):
        log.warning("Skipping %s: expected a list", section)
        return
    for position, spec in enumerate(entries, 1):
        if isinstance(spec, dict) and all(isinstance(spec.get(key), str) and spec[key].strip() for key in required):
            yield spec
        else:
            log.warning("Skipping %s %d: required fields are %s", label, position, ", ".join(required))


def _source_error(error: Exception) -> str:
    name = type(error).__name__
    if isinstance(error, httpx.HTTPStatusError):
        return f"{name} ({error.response.status_code})"
    return name


def _collect(settings: Settings, db: Database, rebuild_vectors: bool, *, allow_vision: bool = True) -> dict:
    if not allow_vision:
        log.info("Collection is deferring DeepSeek Vision requests during peak hours.")
    results = {}
    channels = _source_config(settings, "channels.yaml")
    rss_specs = list(_source_entries(channels, "rss_sources", "RSS source", "source", "id", "name"))
    remaining_run_budget = image_run_budget(settings)
    for spec in rss_specs:
        try:
            results[spec["id"]] = rss.collect_source(
                settings, db, spec, remaining_run_budget=remaining_run_budget, allow_vision=allow_vision,
            )
        except Exception as error:
            results[spec["id"]] = 0
            db.mark_source(spec["source"], spec["id"], spec["name"], spec.get("expected_interval_hours"),
                           error=_source_error(error))
    mail = _source_config(settings, "email_accounts.yaml")
    sources = {
        "icloud": lambda: icloud_inbox.collect(settings, db, allow_vision=allow_vision),
        "dropzone": lambda: dropzone.collect(settings, db, allow_vision=allow_vision),
    }
    for spec in _source_entries(mail, "accounts", "mail account", "id"):
        sources[spec["id"]] = lambda spec=spec: email_imap.collect_account(
            settings, db, spec, mail.get("filters", {}), allow_vision=allow_vision,
        )
    apple_mail_cfg = mail.get("apple_mail") if isinstance(mail.get("apple_mail"), dict) else None
    if apple_mail.is_enabled(settings, apple_mail_cfg):
        sources["apple_mail"] = lambda: apple_mail.collect(
            settings, db, apple_mail_cfg, mail.get("filters", {}), allow_vision=allow_vision,
        )
    for name, action in sources.items():
        try:
            results[name] = action()
        except Exception as error:
            status = _source_error(error)
            log.warning("%s collection failed (%s)", name, status)
            results[name] = {"error": status}
    if results.get("dropzone", {}).get("failed", 0):
        try:
            notify(settings, db, "信息雷达投喂失败", "有文件移动到投喂失败目录。")
        except Exception as error:
            log.warning("Dropzone alert failed (%s)", type(error).__name__)
    try:
        warn_if_overdue(settings, db)
    except Exception as error:
        log.warning("Overdue alert check failed (%s)", type(error).__name__)

    if settings.flag("MEMORY_VECTOR_ENABLED", True):
        field = "indexed"
        try:
            vectors = VectorStore(settings)
            if rebuild_vectors:
                results["indexed"] = vectors.rebuild_from_truth(db, MarkdownStore(settings.memory, db))
            else:
                vectors.ensure()
                results["indexed"] = vectors.index_new_items(db)
                field = "indexed_events"
                results["indexed_events"] = vectors.index_new_events(db)
                field = "indexed_memory"
                results[field] = vectors.index_changed_memory(db, MarkdownStore(settings.memory, db))
        except Exception as error:
            log.warning("Vector indexing deferred (%s)", type(error).__name__)
            results[field] = {"error": type(error).__name__}
    return results


def _backup_dependency_ready(name: str) -> bool:
    if name == "qdrant":
        return httpx.get("http://127.0.0.1:6333/readyz", timeout=2, trust_env=False).status_code == 200
    probe = run_command(["ssh", "-oBatchMode=yes", "-oConnectTimeout=3", "nas-backup",
                         "mountpoint -q /mnt/backup"], timeout=5, stdout=DEVNULL, stderr=DEVNULL)
    return probe.returncode == 0


def retry_pending_backup(settings: Settings, today: date) -> None:
    """After a scheduled collection, retry today's backup once its missing dependency is online."""
    if os.environ.get("XPC_SERVICE_NAME") != "com.inforadar.collect":
        return
    marker = settings.data / ".backup-retry"
    try:
        day, _, dependency = marker.read_text(encoding="ascii").strip().partition(" ")
    except FileNotFoundError:
        return
    except (OSError, UnicodeError) as error:
        log.warning("Cannot read backup retry marker (%s)", type(error).__name__)
        return
    if day != today.strftime("%Y%m%d") or dependency not in {"qdrant", "nas"}:
        return
    try:
        if _backup_dependency_ready(dependency) and marker.exists():
            # launchd handles a running job without replacing it. The backup holds its own lock.
            run_command(["launchctl", "kickstart", f"gui/{os.getuid()}/com.inforadar.backup"],
                        check=True, timeout=5, stdout=DEVNULL, stderr=DEVNULL)
            log.warning("已请求当天冷备补跑（%s 已恢复）", dependency)
    except (OSError, httpx.HTTPError, SubprocessError) as error:
        log.warning("Backup retry deferred (%s)", type(error).__name__)


def main() -> None:
    cli = argparse.ArgumentParser(description="Collect configured read-only sources")
    cli.add_argument("--dry-run", action="store_true")
    cli.add_argument("--rebuild-vectors", action="store_true")
    cli.add_argument("--allow-peak", action="store_true", help="Allow DeepSeek Vision during Beijing peak hours")
    args = cli.parse_args()
    settings = Settings.load()
    allow_vision = allow_scheduled_llm(settings, allow_peak=args.allow_peak)
    if args.dry_run:
        channels = _source_config(settings, "channels.yaml")
        mail = _source_config(settings, "email_accounts.yaml")
        print(json.dumps({"dry_run": True,
                          "rss": [spec["id"] for spec in _source_entries(channels, "rss_sources", "RSS source", "source", "id", "name")],
                          "mailboxes": sum(1 for _ in _source_entries(mail, "accounts", "mail account", "id")),
                          "apple_mail": apple_mail.is_enabled(settings, mail.get("apple_mail") if isinstance(mail.get("apple_mail"), dict) else None),
                          "allow_vision": allow_vision,
                          "vector_enabled": settings.flag("MEMORY_VECTOR_ENABLED", True)}))
        return
    result = run(settings, args.rebuild_vectors, allow_vision=allow_vision)
    print(json.dumps(result, ensure_ascii=False))
    if not result.get("busy"):
        retry_pending_backup(settings, date.today())


if __name__ == "__main__":
    main()
