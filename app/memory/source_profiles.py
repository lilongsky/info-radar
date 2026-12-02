from __future__ import annotations

import json
from collections.abc import Iterable

from ..db import Database, now
from ..pipeline.sanitize import json_value

_ECOSYSTEM_PROFILES = {
    "bilibili": ("视频社区", ("长视频", "弹幕热评")),
    "coolapk": ("数码极客社区", ("数码评测", "性价比讨论")),
    "xiaoheihe": ("玩家社区", ("游戏资讯", "玩家热评")),
    "xiaohongshu": ("生活体验社区", ("图文种草", "主观体感")),
    "wechat_mp": ("公众号长文", ("深度报道", "行业资讯")),
    "qq_group": ("QQ 群聊", ("圈内实时讨论", "一手体感")),
    "wechat_group": ("微信群聊", ("圈内实时讨论", "实务交流")),
    "tg_group": ("Telegram 频道/群", ("快讯", "前沿讨论")),
    "email": ("邮件订阅", ("Newsletter", "官方通知")),
    "manual": ("手动投喂", ("高优关注",)),
}


def default_ecosystem_profile(source: str, channel_id: str = "", channel_name: str = "") -> dict:
    role, tags = _ECOSYSTEM_PROFILES.get(source, ("其他来源", ()))
    return {"source": source, "channel_id": channel_id, "channel_name": channel_name, "role": role, "tags": list(tags)}


def ensure_source_profiles(db: Database, sources: Iterable[dict]) -> dict[tuple[str, str], dict]:
    """Refresh automatic profiles and return the stored profiles for the requested channels."""
    channels: dict[tuple[str, str], str] = {}
    for entry in sources:
        source, channel_id = entry.get("source"), entry.get("channel_id")
        if not (isinstance(source, str) and source and isinstance(channel_id, str) and channel_id):
            continue
        channel_name = entry.get("channel_name")
        if isinstance(channel_name, str) and channel_name:
            channels[source, channel_id] = channel_name
        else:
            channels.setdefault((source, channel_id), "")
    if not channels:
        return {}

    stamp = now()
    profiles = (
        default_ecosystem_profile(source, channel_id, channel_name)
        for (source, channel_id), channel_name in channels.items()
    )
    with db.connect() as conn:
        conn.executemany("""
            INSERT INTO source_profiles(source, channel_id, channel_name, tags_json, spectrum_json,
                                        confidence, source_kind, notes, updated_at)
            VALUES (?, ?, ?, ?, ?, 0.6, 'auto', '', ?)
            ON CONFLICT(source, channel_id) DO UPDATE SET
                channel_name=CASE WHEN excluded.channel_name<>'' THEN excluded.channel_name
                                  ELSE source_profiles.channel_name END,
                tags_json=excluded.tags_json,
                spectrum_json=excluded.spectrum_json,
                updated_at=excluded.updated_at
            WHERE source_profiles.source_kind != 'manual'
            """, (
            (profile["source"], profile["channel_id"], profile["channel_name"],
             json.dumps(profile["tags"], ensure_ascii=False),
             json.dumps({"role": profile["role"]}, ensure_ascii=False), stamp)
            for profile in profiles
        ))
        rows = conn.execute("""
            SELECT source, channel_id, channel_name, tags_json, spectrum_json, source_kind, notes
            FROM source_profiles
            WHERE (source, channel_id) IN (
                SELECT json_extract(value, '$[0]'), json_extract(value, '$[1]') FROM json_each(?)
            )
            """, (json.dumps(list(channels)),)).fetchall()

    return {
        (row["source"], row["channel_id"]): {
            "role": json_value(row["spectrum_json"], {}).get("role", ""),
            "tags": json_value(row["tags_json"], []),
            "source_kind": row["source_kind"],
            "channel_name": row["channel_name"],
            "notes": row["notes"],
        }
        for row in rows
    }
