"""Tests for the cross-generation read-only 7-stage hindsight evaluator."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from pathlib import Path

from evals.hindsight import (
    STAGES_7,
    attribute_v1_record,
    build_hindsight_report,
    normalize_v1_record,
    render_hindsight_markdown,
    write_hindsight_report,
)
from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, ArtifactScope, Segment, StorageTier
from inforadar.contracts.coverage import CoverageSnapshot, CoverageStatus
from inforadar.contracts.evidence import EvidenceCitation, Statement
from inforadar.contracts.issue import CadenceMode, Card, CardTier, Issue, IssueKind, IssueRecipe
from inforadar.contracts.observation import Observation
from inforadar.contracts.topic import Topic, TopicIdentity

DAY_MS = 86_400_000


class FakeV1Port:
    def __init__(self, rows: Sequence[Mapping[str, object]]) -> None:
        self._rows = list(rows)

    def fetch_v1_hindsight_records(self, since_ms: int, limit: int = 1000) -> Sequence[Mapping[str, object]]:
        return tuple(self._rows[:limit])


class FakeRadarStore:
    def __init__(self, artifacts: list[ArtifactEnvelope], topics: list[Topic], issues: list[Issue], citations: list[EvidenceCitation]) -> None:
        self._artifacts = artifacts
        self._topics = topics
        self._issues = issues
        self._citations = citations

    def list_artifacts(self, since_known_ms: int = 0, limit: int = 500, scope: ArtifactScope | None = None) -> Sequence[ArtifactEnvelope]:
        return tuple(a for a in self._artifacts if a.known_ms >= since_known_ms)[:limit]

    def list_topics(self, limit: int = 500) -> Sequence[Topic]:
        return tuple(self._topics[:limit])

    def list_issues(self, limit: int = 50) -> Sequence[Issue]:
        return tuple(self._issues[:limit])

    def list_citations(self, issue_id: str, card_id: str | None = None) -> Sequence[EvidenceCitation]:
        return tuple(self._citations)


class FakeDerivedStore:
    def __init__(self, segs_by_a: dict[int, list[Segment]], obs_by_seg: dict[str, Observation], topic_members: dict[str, list[tuple[Segment, Observation]]]) -> None:
        self._segs_by_a = segs_by_a
        self._obs_by_seg = obs_by_seg
        self._topic_members = topic_members

    def get_segments_for_artifact(self, artifact_a: int) -> Sequence[Segment]:
        return tuple(self._segs_by_a.get(artifact_a, ()))

    def has_any_observation(self, segment_id: str) -> bool:
        return segment_id in self._obs_by_seg

    def list_observations_for_segments(self, segment_ids: Sequence[str]) -> Sequence[Observation]:
        return tuple(self._obs_by_seg[sid] for sid in segment_ids if sid in self._obs_by_seg)

    def get_topic_observations(self, tid: str) -> Sequence[tuple[Segment, Observation]]:
        return tuple(self._topic_members.get(tid, ()))


def test_v1_record_normalization_and_7_stage_attribution() -> None:
    # 1) Dropped before segmented (empty content & ocr)
    r1 = normalize_v1_record({"memory_id": "m1", "source": "qq_group", "timestamp": "2026-12-10T01:00:00+00:00", "content_len": 0, "ocr_len": 0})
    f1 = attribute_v1_record(r1)
    assert f1["raw_present"] is True and f1["segmented"] is False

    # 2) Dropped before topic_assigned (reviewed=True, no event_ids)
    r2 = normalize_v1_record({"memory_id": "m2", "source": "coolapk", "timestamp_ms": 1765800000000, "content_len": 120, "reviewed": True})
    f2 = attribute_v1_record(r2)
    assert f2["observed"] is True and f2["topic_assigned"] is False

    # 3) Full publish survival
    r3 = normalize_v1_record({
        "memory_id": "m3",
        "source": "bilibili",
        "timestamp": "2026-12-10T02:00:00+00:00",
        "content_len": 500,
        "reviewed": True,
        "event_ids": ["ev1"],
        "active_event_ids": ["ev1"],
        "report_ids": ["rep1"],
        "topic_hint": "USB4 扩展坞断连",
    })
    f3 = attribute_v1_record(r3)
    assert all(f3[s] for s in STAGES_7)


def test_build_and_write_hindsight_report_end_to_end(tmp_path: Path) -> None:
    t0 = 1_765_500_000_000
    v1_rows = [
        {"memory_id": "v1-1", "source": "qq_group", "channel_id": "g1", "timestamp_ms": t0, "content_len": 80, "reviewed": True, "event_ids": [], "report_ids": [], "topic_hint": "USB4 扩展坞断连"},
        {"memory_id": "v1-2", "source": "bilibili", "channel_id": "up1", "timestamp_ms": t0 + 3600_000, "content_len": 400, "reviewed": True, "event_ids": ["ev-usb4"], "active_event_ids": ["ev-usb4"], "report_ids": ["rep-1"], "topic_hint": "USB4 扩展坞断连"},
        {"memory_id": "v1-3", "source": "coolapk", "channel_id": "feed", "timestamp_ms": t0 + 3 * DAY_MS, "content_len": 200, "reviewed": True, "event_ids": ["ev-usb4"], "active_event_ids": ["ev-usb4"], "report_ids": [], "topic_hint": "USB4 扩展坞断连"},
    ]

    art1 = ArtifactEnvelope(
        a=1, uid="u1", source="qq_group", channel="g1", native_id="n1", rev=1,
        posted_ms=t0, received_ms=t0, known_ms=t0, scope=ArtifactScope.PRIVATE,
        storage=StorageTier.HOT, fmt=1, body=ArtifactBody(text="合成样本：USB4 实测断连日志"),
    )
    art2 = ArtifactEnvelope(
        a=2, uid="u2", source="bilibili", channel="up1", native_id="n2", rev=1,
        posted_ms=t0 + 1000, received_ms=t0 + 1000, known_ms=t0 + 1000, scope=ArtifactScope.PUBLIC,
        storage=StorageTier.HOT, fmt=1, body=ArtifactBody(text="合成样本：USB4 正常"),
    )
    seg1 = Segment(segment_id="seg1", artifact_a=1, artifact_uid="u1", source="qq_group", channel="g1", scope=ArtifactScope.PRIVATE, posted_ms=t0, text="合成样本：USB4 实测断连日志", span_start=0, span_end=19, digest="d1")
    seg2 = Segment(segment_id="seg2", artifact_a=2, artifact_uid="u2", source="bilibili", channel="up1", scope=ArtifactScope.PUBLIC, posted_ms=t0 + 1000, text="合成样本：USB4 正常", span_start=0, span_end=12, digest="d2")
    obs1 = Observation(obs_id="obs1", segment_id="seg1", segment_digest="d1", cache_key="ck1", reader_model="m1", prompt_ver="v1", glossary_ver="g1", created_ms=t0)
    obs2 = Observation(obs_id="obs2", segment_id="seg2", segment_digest="d2", cache_key="ck2", reader_model="m1", prompt_ver="v1", glossary_ver="g1", created_ms=t0 + 1000)

    topic = Topic(
        tid="t-usb4", subject="USB4 扩展坞断连", episode="ep1", opened_ms=t0,
        identity=TopicIdentity(subject="USB4 扩展坞断连", event="100W PD 断连", version="v1", phase="初始评测", central_question="是否普遍触发断连？"),
    )
    cit1 = EvidenceCitation(sid="s1", tid="t-usb4", a=1, span="0:12", quote="USB4 实测断连日志")
    cit2 = EvidenceCitation(sid="s2", tid="t-usb4", a=2, span="0:10", quote="USB4 正常")
    card = Card(
        card_id="c1", tid="t-usb4", tier=CardTier.PANORAMA, title="USB4 扩展坞断连全景", summary="1 人 vs 1 人",
        statements=(Statement(sid="s1", text="私域群实测断连", citations=(cit1,)), Statement(sid="s2", text="B站反馈正常", citations=(cit2,))),
    )
    issue = Issue(
        id="2026-12-16-pm", slot="2026-12-16-pm", kind=IssueKind.DIGEST, at_ms=t0 + 2000, a_max=2, i_max=0,
        recipe=IssueRecipe(mode=CadenceMode.MODE_A),
        coverage=CoverageSnapshot(captured_ms=t0 + 2000, overall_status=CoverageStatus.COMPLETE, receipt_line="ok"),
        cards=(card,), digest="digest-1",
    )

    report = build_hindsight_report(
        v1_port=FakeV1Port(v1_rows),
        radar_store=FakeRadarStore([art1, art2], [topic], [issue], [cit1, cit2]),
        derived_store=FakeDerivedStore({1: [seg1], 2: [seg2]}, {"seg1": obs1, "seg2": obs2}, {"t-usb4": [(seg1, obs1), (seg2, obs2)]}),
        now_ms=t0 + 5000,
    )

    stages = {row["stage"]: row for row in report["stages"]}
    assert list(stages.keys()) == list(STAGES_7)
    assert stages["raw_present"]["v1_count"] == 3
    assert stages["published"]["v1_count"] == 1
    assert stages["raw_present"]["v2_count"] == 2
    assert stages["published"]["v2_count"] == 2
    assert len(report["hot_topics_traceback"]) == 1
    assert report["hot_topics_traceback"][0]["v1_t0_missed"] == 1
    assert report["hot_topics_traceback"][0]["v2_published"] is True

    json_path, md_path = write_hindsight_report(report, tmp_path / "hindsight.json")
    assert json_path.exists() and md_path.exists()
    loaded = json.loads(json_path.read_text(encoding="utf-8"))
    assert len(loaded["stages"]) == 7
    md_text = render_hindsight_markdown(report)
    assert "USB4 扩展坞断连" in md_text
