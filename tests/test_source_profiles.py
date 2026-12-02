import json

import pytest

from app.memory.source_profiles import default_ecosystem_profile, ensure_source_profiles


@pytest.mark.parametrize(("source", "role", "tags"), [
    ("bilibili", "视频社区", ["长视频", "弹幕热评"]),
    ("coolapk", "数码极客社区", ["数码评测", "性价比讨论"]),
    ("xiaoheihe", "玩家社区", ["游戏资讯", "玩家热评"]),
    ("xiaohongshu", "生活体验社区", ["图文种草", "主观体感"]),
    ("wechat_mp", "公众号长文", ["深度报道", "行业资讯"]),
    ("qq_group", "QQ 群聊", ["圈内实时讨论", "一手体感"]),
    ("wechat_group", "微信群聊", ["圈内实时讨论", "实务交流"]),
    ("tg_group", "Telegram 频道/群", ["快讯", "前沿讨论"]),
    ("email", "邮件订阅", ["Newsletter", "官方通知"]),
    ("manual", "手动投喂", ["高优关注"]),
    ("unknown", "其他来源", []),
])
def test_default_ecosystem_profile(source, role, tags):
    assert default_ecosystem_profile(source, "001", "频道") == {
        "source": source, "channel_id": "001", "channel_name": "频道", "role": role, "tags": tags,
    }


def test_ensure_source_profiles_upserts_requested_channels(db):
    key = ("tg_group", "42")
    profiles = ensure_source_profiles(db, iter([
        {"source": "tg_group", "channel_id": "42", "channel_name": "维护组"},
        {"source": "tg_group", "channel_id": "42"},
        {"source": "email", "channel_id": "42", "channel_name": "更新邮件"},
        {"source": "tg_group", "channel_id": ""},
        {"source": "", "channel_id": "42"},
    ]))
    assert profiles == {
        key: {"role": "Telegram 频道/群", "tags": ["快讯", "前沿讨论"],
              "source_kind": "auto", "channel_name": "维护组", "notes": ""},
        ("email", "42"): {"role": "邮件订阅", "tags": ["Newsletter", "官方通知"],
                          "source_kind": "auto", "channel_name": "更新邮件", "notes": ""},
    }
    [stored] = db.rows("SELECT * FROM source_profiles WHERE source=? AND channel_id=?", key)
    assert stored["confidence"] == 0.6
    assert json.loads(stored["spectrum_json"]) == {"role": "Telegram 频道/群"}
    assert json.loads(stored["tags_json"]) == ["快讯", "前沿讨论"]
    assert len(db.rows("SELECT source FROM source_profiles")) == 2

    db.execute("""
        UPDATE source_profiles SET tags_json='[]', spectrum_json='{}', notes='保留备注',
            confidence=0.8, updated_at='old'
        WHERE source=? AND channel_id=?
        """, key)
    refreshed = ensure_source_profiles(db, [{"source": "tg_group", "channel_id": "42"}])
    assert refreshed == {key: {**profiles[key], "notes": "保留备注"}}
    [stored] = db.rows("SELECT * FROM source_profiles WHERE source=? AND channel_id=?", key)
    assert stored["confidence"] == 0.8 and stored["updated_at"] != "old"

    renamed = ensure_source_profiles(db, [{"source": "tg_group", "channel_id": "42", "channel_name": "新名称"}])
    assert renamed[key]["channel_name"] == "新名称"
    assert ensure_source_profiles(db, []) == {}


def test_ensure_source_profiles_preserves_manual_rows(db):
    key = ("coolapk", "curated")
    db.execute("""
        INSERT INTO source_profiles(source, channel_id, channel_name, tags_json, spectrum_json,
                                    confidence, source_kind, notes, updated_at)
        VALUES (?, ?, ?, ?, ?, 0.95, 'manual', ?, ?)
        """, (*key, "手工名称", '["固件实测"]', '{"role":"维护者公告","extra":true}', "人工备注", "original"))
    before = db.rows("SELECT * FROM source_profiles")

    profiles = ensure_source_profiles(db, [{"source": "coolapk", "channel_id": "curated", "channel_name": "自动名称"}])

    assert profiles == {key: {
        "role": "维护者公告", "tags": ["固件实测"], "source_kind": "manual", "channel_name": "手工名称", "notes": "人工备注",
    }}
    assert db.rows("SELECT * FROM source_profiles") == before
