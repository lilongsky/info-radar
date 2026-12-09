"""Seed data for browser tests: a small, realistic Info Radar instance.

Everything goes through the real ingest → digest pipeline so that events,
feedback and memory notes behave exactly like production data.
"""
from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from app.config import Settings
from app.db import Database
from app.jobs import digest
from app.memory.markdown_store import MarkdownStore
from app.memory.reflect import replace_constitution
from app.pipeline.ingest import ingest
from app.schemas import CollectedItem, IngestItem

SETTINGS_VALUES = {
    "ALLOWED_TS_USERS": "owner@example.test",
    "PWA_ACCESS_TOKEN": "browser-token",
    "INGEST_BEARER_TOKEN": "ingest-token",
    "MEMORY_VECTOR_ENABLED": "false",
}
USER = "owner@example.test"
TOKEN = SETTINGS_VALUES["PWA_ACCESS_TOKEN"]


def _note_id(slug: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"info-radar-browser-tests/{slug}"))


NOTE_A = _note_id("preferences-a")
NOTE_B = _note_id("preferences-b")
CONSTITUTION_TEXT = "宪法原文"
NOTE_TEXT = {NOTE_A: "笔记甲原文", NOTE_B: "笔记乙原文"}
NOTE_TITLE = {NOTE_A: "偏好：端侧 AI 与 Apple 生态", NOTE_B: "降低：手游与娱乐八卦"}
QQ_CHANNELS = [("qq-1", "Mac 玩家俱乐部"), ("qq-2", "摄影交流群")]
# A 类事务邮件：主线 Apple Mail 分诊后写入 events.meta_json.email，独立于日报展示。
MAIL_ACTIONS = [
    ("mail-bill", "云主机账单扣费失败", "本月云主机账单自动扣费失败，请在 12 月 10 日前更新付款方式。",
     {"category": "A", "action_required": True, "urgency": "urgent", "deadline": "2026-12-10",
      "action_hint": "登录控制台更新付款方式"}),
    ("mail-domain", "域名即将到期提醒", "域名 example.org 将于下月到期，可在注册商后台续费。",
     {"category": "A", "action_required": False, "urgency": "normal"}),
]


def settings_for(root: Path) -> Settings:
    return Settings(root, dict(SETTINGS_VALUES))


def build(root: Path) -> None:
    settings = settings_for(root)
    db = Database(settings.data / "radar.db")
    db.initialize()
    local = timezone(timedelta(hours=8))
    now = datetime.now(local)
    articles = [
        ("bilibili", "bili-ai", "极客湾", "苹果发布 Apple Intelligence 中文版时间表",
         "苹果宣布 Apple Intelligence 将于明年春季在中国大陆上线，首批支持 iPhone 16 系列与 M 系列 Mac。"),
        ("xiaoheihe", "hey-36kr", "数字尾巴", "本地推理引擎 2.0 发布：内存占用下降 30%",
         "开源本地推理引擎发布 2.0 版本，针对 Apple Silicon 做了深度优化，新增 MLX 后端支持。"),
        ("coolapk", "hot", "数码热榜", "iOS 18.2 正式版推送，新增相机控制自定义",
         "相机控制按钮支持自定义 App，新增 Genmoji 与图乐园，修复部分机型待机耗电问题。"),
        ("qq_group", "qq-2", "开发者交流群", "新一代推理模型面向开发者开放",
         "新一代推理模型面向开发者开放，价格较上一代下调一半，上下文窗口扩展至百万 tokens。"),
        ("qq_group", "qq-1", "Mac 玩家俱乐部", "macOS 窗口平铺能否替代第三方工具",
         "群友讨论 macOS 的窗口平铺功能，多数人认为基础功能足够，但快捷键自定义仍不如第三方工具。"),
        ("email", "inbox", "Newsletter", "本周 Swift 社区周报",
         "Swift 6.1 引入更严格的并发检查默认值；SwiftUI 新增 MeshGradient 动画 API。"),
    ]
    items = [
        IngestItem.model_validate({
            "source": source, "channel_id": channel_id, "channel_name": channel_name,
            "message_id": f"m{index}", "author": channel_name,
            "timestamp": (now - timedelta(hours=index + 1)).isoformat(),
            "content": f"{title}\n{body}", "url": f"https://example.com/{index}",
        })
        for index, (source, channel_id, channel_name, title, body) in enumerate(articles)
    ]
    ingest(items, settings, db, allow_vision=False, strict_media=False)
    digest.run(settings, "pm")

    utc_now = datetime.now(timezone.utc)
    for index, (message_id, title, body, email_meta) in enumerate(MAIL_ACTIONS):
        [item_id] = db.ingest([(CollectedItem(
            source="email", channel_id="icloud/INBOX", channel_name="iCloud", message_id=message_id,
            author="billing@example.test", timestamp=utc_now - timedelta(hours=index + 1),
            content=f"{title}\n{body}",
        ), "")])
        [item] = db.rows("SELECT * FROM raw_items WHERE memory_id=?", (item_id,))
        db.add_event(title, body, 0.8 - index * 0.1, [item], key_points=(body,), meta={"email": email_meta})

    store = MarkdownStore(settings.memory, db)
    store.write(NOTE_A, "preferences", NOTE_TITLE[NOTE_A], "高优先级", NOTE_TEXT[NOTE_A], ())
    store.write(NOTE_B, "preferences", NOTE_TITLE[NOTE_B], "低优先级", NOTE_TEXT[NOTE_B], ())
    store.write(_note_id("entity"), "entities", "Tailscale", "实体", "内网组网工具。", ())
    store.write(_note_id("topic"), "topics", "前端改版", "进行中", "参考 HIG 重做 PWA 前端。", ())
    replace_constitution(settings, CONSTITUTION_TEXT)

    utc = datetime.now(timezone.utc)
    for channel_id, name in QQ_CHANNELS:
        db.execute("INSERT OR REPLACE INTO channel_watermarks VALUES (?,?,?,?,?,?,?,?)",
                   ("qq_group", channel_id, name, (utc - timedelta(hours=2)).isoformat(), None, None, None, None))
    db.execute("INSERT OR REPLACE INTO channel_watermarks VALUES (?,?,?,?,?,?,?,?)",
               ("coolapk", "hot", "数码热榜", (utc - timedelta(hours=1)).isoformat(), 6, None, None, None))
