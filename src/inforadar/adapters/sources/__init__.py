"""Native and bridged artifact source registry and collector factory."""

from __future__ import annotations

import importlib
import inspect
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from inforadar.adapters.sources.common import (
    CollectResult,
    NativeCollectorProtocol,
    check_we_mp_rss_health,
)
from inforadar.adapters.sources.dropzone_collector import DropzoneCollector
from inforadar.adapters.sources.mail_collector import MailCollector, extract_email_actions
from inforadar.adapters.sources.registry import DuplicateSourceOwnerError, SourceRegistry
from inforadar.adapters.sources.rss_collector import RssCollector
from inforadar.adapters.sources.xiaoheihe_collector import XiaoheiheCollector
from inforadar.ports.source_config import SourceConfigStorePort


def _try_build_platform(
    module_name: str,
    class_name: str,
    store: SourceConfigStorePort,
    data_dir: Path,
    env: Mapping[str, str] | None,
) -> Any | None:
    try:
        mod = importlib.import_module(f"inforadar.adapters.sources.{module_name}")
    except ImportError:
        return None
    cls = getattr(mod, class_name, None)
    if cls is None:
        return None
    sig = inspect.signature(cls)
    kwargs: dict[str, Any] = {}
    if "store" in sig.parameters:
        kwargs["store"] = store
    if "data_dir" in sig.parameters:
        kwargs["data_dir"] = data_dir
    if "env" in sig.parameters:
        kwargs["env"] = env
    if env is not None:
        env_map = {
            "api_id": "TG_API_ID",
            "api_hash": "TG_API_HASH",
            "proxy_url": "TG_PROXY_URL",
            "base_url": "XHS_MCP_BASE_URL",
            "token": "XHS_MCP_TOKEN",
        }
        for param, env_key in env_map.items():
            if param in sig.parameters and env.get(env_key):
                kwargs[param] = env[env_key]
    return cls(**kwargs)


def build_native_collectors(
    store: SourceConfigStorePort,
    *,
    data_dir: Path,
    env: Mapping[str, str] | None = None,
) -> dict[str, NativeCollectorProtocol]:
    """Instantiate light native collectors plus optional platform collectors when present."""
    collectors: dict[str, NativeCollectorProtocol] = {
        "rss": RssCollector(store, env=env),
        "xiaoheihe": XiaoheiheCollector(store, env=env),
        "mail": MailCollector(store, env=env),
        "dropzone": DropzoneCollector(data_dir, store=store, env=env),
    }
    optional_specs = (
        ("bilibili", "bilibili_collector", "BilibiliCollector"),
        ("telegram", "telegram_collector", "TelegramCollector"),
        ("xiaohongshu", "xhs_collector", "XhsCollector"),
    )
    for key, mod_name, cls_name in optional_specs:
        instance = _try_build_platform(mod_name, cls_name, store, data_dir, env)
        if instance is not None:
            collectors[key] = instance
    return collectors


__all__ = [
    "CollectResult",
    "DropzoneCollector",
    "DuplicateSourceOwnerError",
    "MailCollector",
    "NativeCollectorProtocol",
    "RssCollector",
    "SourceRegistry",
    "XiaoheiheCollector",
    "build_native_collectors",
    "check_we_mp_rss_health",
    "extract_email_actions",
]
