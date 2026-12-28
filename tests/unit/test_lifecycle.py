"""Unit tests for topic boundary 5-tuple gate, DF>2% demotion, and lifecycle."""

from __future__ import annotations

import pytest

from inforadar.contracts.config import RuntimeConfig
from inforadar.contracts.observation import EvidenceKind, Fact, Observation, Provenance, SpeakerRole, Voice
from inforadar.contracts.topic import Topic, TopicIdentity, TopicState
from inforadar.domain import lifecycle
from inforadar.domain.boundary import (
    build_topic_tid,
    demote_high_df_terms,
    evaluate_topic_merge,
    is_alias_allowed_standalone,
    matches_with_df_guard,
)
from inforadar.domain.lifecycle import (
    evaluate_topic_lifecycle,
    is_substantive_observation,
    rollover_topic_phase,
    split_topic,
)

_DAY_MS = 86_400_000


def _make_topic() -> Topic:
    ident = TopicIdentity(
        subject="Mac mini M4",
        event="国补降价与现货库存",
        version="2026-Q4",
        phase="initial",
        central_question="各渠道国补后实际到手价与散热表现如何？",
    )
    return Topic(
        tid=build_topic_tid(ident, 0),
        subject=ident.subject,
        episode="initial",
        opened_ms=0,
        identity=ident,
    )


def test_merge_gate_forbids_entity_only_and_transitive_accretion() -> None:
    topic = _make_topic()
    same_entity_other_event = TopicIdentity(
        subject="Mac mini M4",
        event="雷电5扩展坞兼容性故障",
        version="2026-Q4",
        phase="initial",
        central_question="第三方扩展坞为何出现断连？",
    )
    dec_entity = evaluate_topic_merge(
        same_entity_other_event,
        topic,
        central_question_delta="新增扩展坞兼容性",
    )
    assert dec_entity.allowed is False
    assert dec_entity.rejected_for_entity_only is True

    valid_cand = topic.identity
    assert valid_cand is not None
    dec_transitive = evaluate_topic_merge(
        valid_cand,
        topic,
        central_question_delta="补充京东自营现货价",
        via_member_link=True,
    )
    assert dec_transitive.allowed is False
    assert dec_transitive.rejected_for_transitive_accretion is True

    dec_ok = evaluate_topic_merge(
        valid_cand,
        topic,
        central_question_delta="补充京东自营国补后 3199 元实测",
    )
    assert dec_ok.allowed is True


def test_df_gt_2_percent_demotion() -> None:
    df_ratios = {"ai": 0.14, "降价": 0.03, "m4pro": 0.004}
    assert is_alias_allowed_standalone("AI", df_ratios) is False
    assert is_alias_allowed_standalone("M4Pro", df_ratios) is True
    kept, demoted = demote_high_df_terms(["AI", "降价", "M4Pro"], df_ratios)
    assert kept == ("M4Pro",)
    assert demoted == ("AI", "降价")
    assert matches_with_df_guard(["AI"], df_ratios) is False
    assert matches_with_df_guard(["AI", "M4Pro"], df_ratios) is True


def test_7_day_quiet_close_and_no_reopen_api() -> None:
    assert not hasattr(lifecycle, "reopen_topic")
    topic = _make_topic()
    # Reposts and pure emotion do NOT reset quiet timer
    repost_obs = Observation(
        obs_id="o-repost",
        segment_id="s-r",
        segment_digest="dr",
        cache_key="kr",
        reader_model="m",
        prompt_ver="p",
        glossary_ver="g",
        facts=(Fact(claim="转发降价海报", provenance=Provenance.REPOST),),
        voices=(
            Voice(
                speaker_id="u1",
                speaker_role=SpeakerRole.REPLY,
                position="hype",
                rationale="太冲动了",
                evidence_kind=EvidenceKind.OPINION,
                provenance=Provenance.FIRSTHAND,
            ),
        ),
        created_ms=6 * _DAY_MS,
    )
    assert is_substantive_observation(repost_obs) is False

    status = evaluate_topic_lifecycle(
        topic=topic,
        observations=[repost_obs],
        now_ms=7 * _DAY_MS + 1000,
        speaker_count=5,
        dispute_count=1,
        daily_topic_observations=1,
        daily_total_observations=10,
    )
    assert status.state == TopicState.QUIET_CLOSED
    assert status.last_substantive_ms == 0


def test_28_day_phase_rollover_and_adsorption_split() -> None:
    topic = _make_topic()
    sub_obs = Observation(
        obs_id="o-sub",
        segment_id="s-sub",
        segment_digest="ds",
        cache_key="ks",
        reader_model="m",
        prompt_ver="p",
        glossary_ver="g",
        facts=(Fact(claim="国补持续到月底", provenance=Provenance.FIRSTHAND),),
        created_ms=26 * _DAY_MS,
    )
    status = evaluate_topic_lifecycle(
        topic=topic,
        observations=[sub_obs],
        now_ms=28 * _DAY_MS + 1000,
        speaker_count=42,
        dispute_count=7,
        daily_topic_observations=8,
        daily_total_observations=25,
        config=RuntimeConfig(),
    )
    assert status.state == TopicState.OPEN
    assert status.needs_phase_reeval is True
    assert status.needs_split_review is True

    rollover = rollover_topic_phase(topic, new_phase="patch_review", new_episode="2026-W52", now_ms=28 * _DAY_MS)
    assert rollover.new_topic.continues == topic.tid
    assert rollover.new_speaker_count == 0

    children = split_topic(
        topic,
        [
            TopicIdentity(subject="Mac mini M4", event="国补价格", phase="a", central_question="到手价?"),
            TopicIdentity(subject="Mac mini M4", event="散热噪音", phase="b", central_question="满载分贝?"),
        ],
        now_ms=29 * _DAY_MS,
    )
    assert len(children) == 2
    assert all(c.supersedes == topic.tid for c in children)
    with pytest.raises(ValueError):
        split_topic(topic, [topic.identity], now_ms=29 * _DAY_MS)  # type: ignore[list-item]
