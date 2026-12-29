"""Port protocol for native V2 source configuration, cursors, and email actions."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Protocol, runtime_checkable

from inforadar.contracts.sources import (
    BilibiliFollowRecord,
    BilibiliTier,
    ChannelRuleKind,
    ChannelRuleRecord,
    CollectorKvRecord,
    EmailActionItem,
    EmailActionStatus,
    PlatformAccountRecord,
    PlatformName,
    SourceFeedRecord,
    TelegramChannelRecord,
    XhsScreenLogRecord,
)


@runtime_checkable
class SourceConfigStorePort(Protocol):
    """Persistent store covering the 8 native source tables in `ops.sqlite`."""

    # --- source_feed ---
    def upsert_source_feed(self, feed: SourceFeedRecord) -> SourceFeedRecord: ...

    def list_source_feeds(
        self,
        *,
        source: str | None = None,
        enabled_only: bool = False,
    ) -> Sequence[SourceFeedRecord]: ...

    def get_source_feed(self, feed_id: str) -> SourceFeedRecord | None: ...

    def delete_source_feed(self, feed_id: str) -> bool: ...

    # --- channel_rule ---
    def upsert_channel_rule(self, rule: ChannelRuleRecord) -> ChannelRuleRecord: ...

    def list_channel_rules(
        self,
        *,
        source: str | None = None,
        rule_kind: ChannelRuleKind | None = None,
        query: str | None = None,
    ) -> Sequence[ChannelRuleRecord]: ...

    def delete_channel_rule(
        self,
        source: str,
        channel_id: str,
        rule_kind: ChannelRuleKind,
    ) -> bool: ...

    def is_channel_blacklisted(self, source: str, channel_id: str) -> bool: ...

    # --- platform_account ---
    def upsert_platform_account(
        self,
        account: PlatformAccountRecord,
    ) -> PlatformAccountRecord: ...

    def list_platform_accounts(
        self,
        *,
        platform: PlatformName | None = None,
        enabled_only: bool = False,
    ) -> Sequence[PlatformAccountRecord]: ...

    def get_platform_account(self, account_id: str) -> PlatformAccountRecord | None: ...

    def delete_platform_account(self, account_id: str) -> bool: ...

    # --- telegram_channel ---
    def upsert_telegram_channel(
        self,
        channel: TelegramChannelRecord,
    ) -> TelegramChannelRecord: ...

    def list_telegram_channels(
        self,
        *,
        account_id: str | None = None,
        enabled_only: bool = False,
    ) -> Sequence[TelegramChannelRecord]: ...

    def delete_telegram_channel(self, account_id: str, channel_id: str) -> bool: ...

    # --- bilibili_follow ---
    def upsert_bilibili_follow(
        self,
        follow: BilibiliFollowRecord,
    ) -> BilibiliFollowRecord: ...

    def list_bilibili_follows(
        self,
        *,
        tier: BilibiliTier | None = None,
        query: str | None = None,
        limit: int = 500,
    ) -> Sequence[BilibiliFollowRecord]: ...

    def delete_bilibili_follow(self, mid: int) -> bool: ...

    # --- xhs_screen_log ---
    def append_xhs_screen_log(self, log: XhsScreenLogRecord) -> int: ...

    def list_xhs_screen_logs(
        self,
        *,
        limit: int = 100,
        channel_id: str | None = None,
        bucket: str | None = None,
    ) -> Sequence[XhsScreenLogRecord]: ...

    # --- collector_kv ---
    def get_collector_kv(self, key: str) -> str | None: ...

    def set_collector_kv(
        self,
        key: str,
        value: str,
        *,
        updated_at: str | None = None,
    ) -> None: ...

    def list_collector_kv(
        self,
        *,
        prefix: str | None = None,
    ) -> Sequence[CollectorKvRecord]: ...

    def delete_collector_kv(self, key: str) -> bool: ...

    # --- email_action ---
    def upsert_email_action(self, item: EmailActionItem) -> EmailActionItem: ...

    def list_email_actions(
        self,
        *,
        status: EmailActionStatus | None = None,
        limit: int = 200,
    ) -> Sequence[EmailActionItem]: ...

    def update_email_action_status(
        self,
        action_id: str,
        status: EmailActionStatus,
        *,
        updated_at: str | None = None,
    ) -> EmailActionItem | None: ...
