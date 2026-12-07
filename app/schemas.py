from __future__ import annotations

from datetime import datetime
from typing import Literal, get_args

from pydantic import BaseModel, ConfigDict, Field, field_validator

Source = Literal[
    "qq_group", "wechat_group", "tg_group", "bilibili", "xiaoheihe",
    "coolapk", "wechat_mp", "email", "xiaohongshu", "manual",
]
ChannelTierSource = Literal["wechat_group", "qq_group", "tg_group"]
CHANNEL_TIER_SOURCES = get_args(ChannelTierSource)

OFFLINE_SYNC_CHANNEL_ID = "__offline_sync__"
OFFLINE_SYNC_LABELS = {
    "qq_group": "QQ 群离线同步（MacBook）",
    "wechat_group": "微信群离线同步（MacBook）",
    "wechat_mp": "公众号离线同步（MacBook）",
}
WECHAT_MP_ACTIVE_FEED_ID = "wechat_mp_all"


def is_offline_channel_watermark(source: str, channel_id: str) -> bool:
    return channel_id != OFFLINE_SYNC_CHANNEL_ID and (
        source in {"qq_group", "wechat_group"} or (source == "wechat_mp" and channel_id != WECHAT_MP_ACTIVE_FEED_ID)
    )


class SyncSourceStatus(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: bool
    ok: bool
    exported_items: int = Field(ge=0)
    active_channels: int = Field(ge=0)
    error: str | None = Field(default=None, max_length=500)


class SyncHeartbeat(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: Literal["sync_heartbeat_v1"] = Field(alias="schema")
    batch_id: str = Field(pattern=r"^batch_[0-9]{8}T[0-9]{6}Z_[0-9a-f]{8}$")
    producer: str = Field(min_length=1, max_length=100)
    scanned_at: datetime
    expected_interval_hours: float = Field(default=26.0, gt=0, le=720)
    sources: dict[Literal["qq_group", "wechat_group", "wechat_mp"], SyncSourceStatus] = Field(min_length=1)

    @field_validator("scanned_at")
    @classmethod
    def require_timezone(cls, value: datetime) -> datetime:
        if value.utcoffset() is None:
            raise ValueError("scanned_at must include a timezone")
        return value


class ImageRef(BaseModel):
    model_config = ConfigDict(extra="forbid")

    # Allow 20 MB of base64 plus the longest supported data-URL prefix.
    ref: str = Field(min_length=1, max_length=20_000_023)
    is_sticker: bool = False
    ocr_text: str = Field(default="", max_length=30_000)


class BatchMeta(BaseModel):
    model_config = ConfigDict(extra="forbid")

    is_manual_highlight: bool = False
    expected_interval_hours: float | None = Field(default=None, gt=0, le=720)


class ChatSyncMeta(BaseModel):
    model_config = ConfigDict(extra="forbid")

    forward_hashes: list[str] = Field(default_factory=list, max_length=20)
    forward_parse: Literal["ok", "recovered", "regex", "failed"] | None = None
    uncached_image_md5s: list[str] = Field(default_factory=list, max_length=32)


class IngestItem(BaseModel):
    model_config = ConfigDict(extra="forbid")

    source: Source
    channel_id: str = Field(min_length=1, max_length=250)
    channel_name: str = Field(min_length=1, max_length=250)
    message_id: str = Field(min_length=1, max_length=500)
    author: str = Field(default="", max_length=250)
    timestamp: datetime
    content: str = Field(default="", max_length=120_000)
    url: str | None = Field(default=None, max_length=4000)
    images: list[ImageRef] = Field(default_factory=list, max_length=12)
    batch_meta: BatchMeta = Field(default_factory=BatchMeta)
    chat_meta: ChatSyncMeta | None = None

    @field_validator("timestamp")
    @classmethod
    def require_timezone(cls, value: datetime) -> datetime:
        if value.utcoffset() is None:
            raise ValueError("timestamp must include a timezone")
        return value

    @field_validator("url")
    @classmethod
    def validate_url(cls, value: str | None) -> str | None:
        if value and not value.lower().startswith(("https://", "http://")):
            raise ValueError("url must use HTTP or HTTPS")
        return value


class CollectedItem(IngestItem):
    """An internal item with registered media and other enrichment."""

    media: list[dict[str, str | int]] = Field(default_factory=list)
    extra: dict = Field(default_factory=dict)
    ocr_text: str = ""


class FeedbackInput(BaseModel):
    event_id: str = Field(min_length=1, max_length=100)
    vote: Literal[-1, 1]
    note: str = Field(default="", max_length=4000)
