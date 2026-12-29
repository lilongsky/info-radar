"""Immutable contracts for native V2 source configuration, platform auth, and email actions."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

STRICT_FROZEN = ConfigDict(strict=True, frozen=True, extra="forbid")

FeedTier = Literal["high", "normal", "muted"]
ChannelRuleKind = Literal["tier", "blacklist"]
BilibiliTier = Literal["core", "normal", "muted"]
PlatformName = Literal["telegram", "bilibili", "xiaohongshu"]
TelegramMediaMode = Literal["off", "on_demand", "always"]
EmailActionStatus = Literal["pending", "done", "ignored"]


class SourceFeedRecord(BaseModel):
    """Configured RSS / wechat_mp / xiaoheihe / email / custom source feed."""

    model_config = STRICT_FROZEN

    id: str = Field(min_length=1)
    source: str = Field(min_length=1)
    feed_key: str = Field(min_length=1)
    name: str = ""
    url: str = ""
    enabled: bool = True
    tier: FeedTier = "normal"
    config_json: dict[str, Any] = Field(default_factory=dict)
    updated_at: str = ""


class ChannelRuleRecord(BaseModel):
    """Unified channel tier or blacklist rule (replaces V1 channel_tiers + channel_blacklist)."""

    model_config = STRICT_FROZEN

    source: str = Field(min_length=1)
    channel_id: str = Field(min_length=1)
    channel_name: str = ""
    rule_kind: ChannelRuleKind
    tier: FeedTier = "normal"
    reason: str = ""
    updated_at: str = ""


class PlatformAccountRecord(BaseModel):
    """Configured Telegram / Bilibili / Xiaohongshu account metadata (no secrets)."""

    model_config = STRICT_FROZEN

    account_id: str = Field(min_length=1)
    platform: PlatformName
    label: str = ""
    session_name: str = ""
    external_user_id: str = ""
    display_name: str = ""
    username: str = ""
    enabled: bool = True
    meta_json: dict[str, Any] = Field(default_factory=dict)
    created_at: str = ""
    updated_at: str = ""


class TelegramChannelRecord(BaseModel):
    """Per-account Telegram channel or group subscription settings."""

    model_config = STRICT_FROZEN

    account_id: str = Field(min_length=1)
    channel_id: str = Field(min_length=1)
    title: str = ""
    username: str = ""
    kind: str = "channel"
    enabled: bool = False
    expected_interval_hours: float | None = Field(default=12.0, ge=0.0)
    sync_media: bool = True
    media_mode: TelegramMediaMode = "on_demand"
    updated_at: str = ""


class BilibiliFollowRecord(BaseModel):
    """Tracked Bilibili uploader and tier assignment."""

    model_config = STRICT_FROZEN

    mid: int = Field(gt=0)
    uname: str = Field(min_length=1)
    sign: str = ""
    group_names: tuple[str, ...] = ()
    special: bool = False
    tier: BilibiliTier = "normal"
    synced_to_alt: bool = False
    last_polled_at: str | None = None
    last_featured_at: str | None = None
    imported_at: str = ""
    updated_at: str = ""


class XhsScreenLogRecord(BaseModel):
    """One Xiaohongshu discovery screening log row."""

    model_config = STRICT_FROZEN

    id: int | None = None
    run_at: str = ""
    run_kind: str = "scheduled"
    channel_id: str = Field(min_length=1)
    channel_name: str = ""
    lane: str = "regular"
    feed_id: str = Field(min_length=1)
    title: str = ""
    author: str = ""
    cover_text: str = ""
    bucket: str = Field(min_length=1)
    quality: float | None = None
    relevance: float | None = None
    score: float | None = None
    content_kind: str = ""
    topic: str = ""
    reason: str = ""
    clicked: bool = False


class CollectorKvRecord(BaseModel):
    """Key-value collector cursor or job state entry."""

    model_config = STRICT_FROZEN

    key: str = Field(min_length=1)
    value: str
    updated_at: str = ""


class EmailActionItem(BaseModel):
    """Extracted actionable email item (bill, deadline, verification, or notice)."""

    model_config = STRICT_FROZEN

    action_id: str = Field(min_length=1)
    message_id: str = ""
    account_id: str = ""
    subject: str = ""
    sender: str = ""
    received_at: str = ""
    kind: str = "notice"
    deadline: str | None = None
    amount: str | None = None
    status: EmailActionStatus = "pending"
    source_snippet: str = ""
    created_at: str = ""
    updated_at: str = ""


class V1SourceImportReport(BaseModel):
    """Summary returned by the read-only V1 source configuration importer."""

    model_config = STRICT_FROZEN

    dry_run: bool
    v1_db_path: str
    channels_yaml_path: str = ""
    email_yaml_path: str = ""
    constitution_src_path: str = ""
    constitution_dst_path: str = ""
    constitution_copied: bool = False
    constitution_bytes: int = Field(default=0, ge=0)
    counts: dict[str, int] = Field(default_factory=dict)
    skipped: dict[str, int] = Field(default_factory=dict)
    warnings: tuple[str, ...] = ()
