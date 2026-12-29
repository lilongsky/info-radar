"""Semantic persistence ports for radar, derived, ops, and object stores."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
from typing import Protocol

from inforadar.contracts.artifact import ArtifactEnvelope, ArtifactScope, Segment, StorageTier
from inforadar.contracts.coverage import QuarantineState, SentinelSnapshot, SourceCoverage
from inforadar.contracts.evidence import EvidenceCitation
from inforadar.contracts.intent import IntentMatch, IntentRecord
from inforadar.contracts.issue import Card, Issue, IssueSummary
from inforadar.contracts.observation import Observation
from inforadar.contracts.topic import Topic


class RadarStorePort(Protocol):
    """Semantic interface to the authoritative radar.sqlite ledger."""

    def ingest_batch_with_checkpoint(
        self,
        artifacts: Sequence[ArtifactEnvelope],
        stream: str,
        cursor: str,
        ok_ms: int,
    ) -> Sequence[ArtifactEnvelope]: ...

    def get_checkpoint(self, stream: str) -> tuple[str, int] | None: ...

    def get_artifact(self, a: int) -> ArtifactEnvelope | None: ...

    def get_artifact_by_uid(self, uid: str) -> ArtifactEnvelope | None: ...

    def get_latest_artifact(
        self,
        source: str,
        channel: str,
        native_id: str,
    ) -> ArtifactEnvelope | None: ...

    def list_artifacts(
        self,
        since_known_ms: int = 0,
        limit: int = 500,
        scope: ArtifactScope | None = None,
    ) -> Sequence[ArtifactEnvelope]: ...

    def list_artifacts_page(
        self,
        since_known_ms: int = 0,
        after_a: int = 0,
        limit: int = 1000,
        scope: ArtifactScope | None = None,
    ) -> Sequence[ArtifactEnvelope]: ...

    def transition_artifact_storage(
        self,
        a: int,
        new_storage: StorageTier,
        archive_ref: str | None = None,
    ) -> None: ...

    def is_artifact_cited(self, a: int) -> bool: ...

    def append_intent(self, record: IntentRecord) -> IntentRecord: ...

    def load_active_intents(self, owner: str, now_ms: int) -> Sequence[IntentRecord]: ...

    def list_topics(self, limit: int = 500) -> Sequence[Topic]: ...

    def upsert_topics(self, topics: Sequence[Topic]) -> None: ...

    def publish_issue_bundle(
        self,
        topics: Sequence[Topic],
        issue: Issue,
        citations: Sequence[EvidenceCitation],
        outbox_dests: Sequence[str],
    ) -> Issue: ...

    def get_issue(self, issue_id: str) -> Issue | None: ...

    def count_issues(self) -> int: ...

    def list_issue_summaries(
        self,
        limit: int = 100,
        mode: str | None = None,
    ) -> Sequence[IssueSummary]: ...

    def list_distinct_sources(self) -> Sequence[str]: ...

    def list_hot_artifact_headers_page(
        self,
        since_known_ms: int = 0,
        after_a: int = 0,
        max_known_ms: int | None = None,
        limit: int = 1000,
    ) -> Sequence[tuple[int, int, str]]: ...

    def iter_matching_issue_cards(
        self,
        q_lower: str,
        tokens: Sequence[str],
        issue_limit: int = 40,
    ) -> Iterator[tuple[str, str, Card]]: ...

    def list_issues(self, limit: int = 50) -> Sequence[Issue]: ...

    def list_citations(
        self,
        issue_id: str,
        card_id: str | None = None,
    ) -> Sequence[EvidenceCitation]: ...

    def list_outbox_pending(self, limit: int = 100) -> Sequence[tuple[str, str, str]]: ...

    def update_outbox_status(
        self,
        issue_id: str,
        dest: str,
        status: str,
        receipt: str | None = None,
    ) -> None: ...

    def max_watermarks(self) -> tuple[int, int]: ...


class DerivedStorePort(Protocol):
    """Semantic interface to the rebuildable derived.sqlite cache and FTS5 index."""

    def save_segments(self, segments: Sequence[Segment]) -> None: ...

    def get_segments_for_artifact(self, artifact_a: int) -> Sequence[Segment]: ...

    def has_any_observation(self, segment_id: str) -> bool: ...

    def list_existing_observation_segment_ids(
        self,
        segment_ids: Sequence[str],
    ) -> set[str]: ...

    def save_observation(self, obs: Observation) -> None: ...

    def save_observations(self, observations: Sequence[Observation]) -> None: ...

    def get_observation_by_cache_key(self, cache_key: str) -> Observation | None: ...

    def list_observations_for_segments(
        self,
        segment_ids: Sequence[str],
    ) -> Sequence[Observation]: ...

    def list_recent_observations(
        self,
        since_ms: int,
        limit: int = 2000,
    ) -> Sequence[Observation]: ...

    def list_recent_observations_page(
        self,
        since_ms: int,
        before_ms: int | None = None,
        before_obs_id: str = "",
        limit: int = 500,
    ) -> Sequence[Observation]: ...

    def get_segment_artifact_map(
        self,
        segment_ids: Sequence[str],
    ) -> dict[str, int]: ...

    def list_topic_observations_only(
        self,
        tids: Sequence[str],
    ) -> dict[str, tuple[Observation, ...]]: ...

    def iter_matching_recent_observations(
        self,
        q_lower: str,
        tokens: Sequence[str],
        limit: int = 1500,
    ) -> Iterator[Observation]: ...

    def save_intent_matches(self, matches: Sequence[IntentMatch]) -> None: ...

    def list_matches_for_observations(self, obs_ids: Sequence[str]) -> Sequence[IntentMatch]: ...

    def list_matches_for_target(self, target: str, limit: int = 20) -> Sequence[IntentMatch]: ...

    def link_topic_member(
        self,
        tid: str,
        segment_id: str,
        obs_id: str,
        assigned_ms: int,
    ) -> None: ...

    def link_topic_members(
        self,
        links: Sequence[tuple[str, str, str, int]],
    ) -> None: ...

    def replace_topic_members(
        self,
        links: Sequence[tuple[str, str, str, int]],
    ) -> None: ...

    def get_topic_observations(
        self,
        tid: str,
    ) -> Sequence[tuple[Segment, Observation]]: ...

    def index_fts(
        self,
        doc_id: str,
        artifact_a: int,
        tokenized_text: str,
        created_ms: int,
    ) -> None: ...

    def index_fts_batch(
        self,
        entries: Sequence[tuple[str, int, str, int]],
    ) -> None: ...

    def search_fts(
        self,
        tokenized_query: str,
        limit: int = 50,
    ) -> Sequence[tuple[str, int, float]]: ...

    def save_reply_edge(
        self,
        src_native_id: str,
        dst_native_id: str,
        kind: str,
    ) -> None: ...

    def get_reply_neighbors(self, native_id: str, depth: int = 2) -> Sequence[str]: ...

    def save_media_index(
        self,
        sha256: str,
        phash: str | None,
        artifact_a: int,
    ) -> None: ...

    def find_artifacts_by_media(
        self,
        sha256: str | None = None,
        phash: str | None = None,
    ) -> Sequence[int]: ...


class OpsStorePort(Protocol):
    """Semantic interface to ops.sqlite for spend reservations, health, and quarantine."""

    def hold_spend(self, spend_id: str, day: str, env: str, model: str, held_usd_micro: int, created_ms: int) -> None: ...

    def reserve_spend_if_allowed(self, spend_id: str, day: str, env: str, model: str, held_usd_micro: int, daily_limit_usd_micro: int, created_ms: int) -> bool: ...

    def settle_spend(self, spend_id: str, paid_usd_micro: int, settled_ms: int) -> None: ...

    def get_daily_spend_usd_micro(self, day: str) -> int: ...

    def record_source_health(self, snapshot: SourceCoverage, recorded_ms: int) -> None: ...

    def list_source_health(self, source: str, since_ms: int) -> Sequence[SourceCoverage]: ...

    def record_quarantine_strike(self, key: str, error: str, now_ms: int, max_strikes: int = 3) -> QuarantineState: ...

    def is_quarantined(self, key: str) -> bool: ...

    def record_sentinel_metric(self, snapshot: SentinelSnapshot) -> None: ...

    def list_sentinel_metrics(self, source_type: str | None = None, limit: int = 30) -> Sequence[SentinelSnapshot]: ...

    def get_alert_state(self, alert_key: str) -> tuple[str, int] | None: ...

    def list_alert_states(self) -> Sequence[tuple[str, str, int]]: ...

    def set_alert_state(self, alert_key: str, state: str, updated_ms: int) -> None: ...

    def release_stale_held_spends(self, older_than_ms: int, settled_ms: int) -> int: ...

    def count_quarantined(self) -> int: ...

    def clear_stale_quarantine(self, prefix: str | None = None, older_than_ms: int | None = None) -> int: ...


class ObjectStorePort(Protocol):
    """Content-addressed media/object storage under objects/sha256/."""

    def put_bytes(self, data: bytes) -> str: ...

    def get_bytes(self, sha256: str) -> bytes | None: ...

    def exists(self, sha256: str) -> bool: ...

    def delete_unreferenced(
        self,
        sha256: str,
        is_referenced: Callable[[str], bool],
    ) -> bool: ...
