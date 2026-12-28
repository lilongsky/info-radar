"""Unit tests for intent resolution, negative-rule boundaries, B0~B3 watches, Dreaming."""

from __future__ import annotations

from inforadar.contracts.intent import IntentKind, IntentMatch, IntentRecord, WatchSpec
from inforadar.contracts.observation import AlertSignal, Observation
from inforadar.domain.preference import (
    build_dreaming_proposal,
    evaluate_watch_b0_b3,
    resolve_active_intents,
    should_deliver_with_negative_rules,
    validate_dreaming_proposal,
)


def _obs(obs_id: str = "obs-1") -> Observation:
    return Observation(
        obs_id=obs_id,
        segment_id="seg-1",
        segment_digest="d1",
        cache_key="ck1",
        reader_model="m1",
        prompt_ver="p1",
        glossary_ver="g1",
        created_ms=1000,
    )


def test_active_intent_resolution_prevents_superseded_watch_resurrection() -> None:
    now_ms = 2000
    records = [
        IntentRecord(
            i=1,
            target="watch_m4",
            kind=IntentKind.WATCH,
            at_ms=100,
            expires_ms=9999,
            value='{"chip":"M4"}',
        ),
        # Superseded by i=2 which already expired at 1500 -> i=1 MUST NOT resurrect!
        IntentRecord(
            i=2,
            target="watch_m4",
            kind=IntentKind.WATCH,
            at_ms=200,
            expires_ms=1500,
            supersedes=1,
            value='{"chip":"M4","min_ram_gb":16}',
        ),
        IntentRecord(
            i=3,
            target="rule_ai",
            kind=IntentKind.RULE,
            at_ms=300,
            value='{"topic":"AI"}',
        ),
    ]
    active = resolve_active_intents(records, now_ms=now_ms)
    assert [r.target for r in active] == ["rule_ai"]


def test_negative_rules_never_suppress_alert_or_watch() -> None:
    alert = AlertSignal(triggered=True, category="outage", severity="high", reason="严重漏洞", subject="OpenSSL")
    watch_match = IntentMatch(
        match_id="wm-1",
        segment_id="s1",
        obs_id="o1",
        target="watch_m4",
        kind=IntentKind.WATCH,
        matched=True,
        score=1.0,
        created_ms=1000,
    )
    assert should_deliver_with_negative_rules(True, alert, ()) is True
    assert should_deliver_with_negative_rules(True, None, (watch_match,)) is True
    assert should_deliver_with_negative_rules(True, None, ()) is False


def test_b0_b3_watch_evaluator_zero_hallucination() -> None:
    now_ms = 1_765_843_200_000
    watch = WatchSpec(
        target="watch_mac_mini_m4",
        query="Mac mini M4 16G <= 3200",
        expires_ms=2_000_000_000_000,
        created_ms=1_700_000_000_000,
    )
    # Missing RAM & chip -> MUST stay unknown, NEVER assumed
    incomplete = evaluate_watch_b0_b3(
        watch=watch,
        observation=_obs("o-unk"),
        text="出闲置迷你主机一台，成色95新，2800自提",
        now_ms=now_ms,
        extracted_specs={"chip": "unknown", "ram_gb": "unknown", "price_cny": 2800},
        required_chip="M4",
        min_ram_gb=16,
        max_price_cny=3200,
    )
    assert incomplete.matched is False
    assert set(incomplete.unknown_specs) == {"chip", "ram_gb"}

    # Qualified positive -> 100% hit
    positive = evaluate_watch_b0_b3(
        watch=watch,
        observation=_obs("o-pos"),
        text="全新未拆 Mac mini M4 16G+256G 国行 3100 包邮出",
        now_ms=now_ms,
        extracted_specs={"chip": "M4", "ram_gb": 16, "price_cny": 3100},
        required_chip="M4",
        min_ram_gb=16,
        max_price_cny=3200,
    )
    assert positive.matched is True
    assert positive.unknown_specs == ()

    # Expired watch -> never matches
    expired_watch = watch.model_copy(update={"expires_ms": now_ms - 1})
    expired_res = evaluate_watch_b0_b3(
        watch=expired_watch,
        observation=_obs("o-exp"),
        text="Mac mini M4 16G 3100",
        now_ms=now_ms,
        extracted_specs={"chip": "M4", "ram_gb": 16, "price_cny": 3100},
        required_chip="M4",
        min_ram_gb=16,
        max_price_cny=3200,
    )
    assert expired_res.matched is False


def test_dreaming_proposal_requires_confirmation_and_counterfactual() -> None:
    prop = build_dreaming_proposal(
        proposal_id="dp-1",
        target="quiet_ads",
        kind=IntentKind.RULE,
        proposed_value='{"mute":"promo"}',
        counterfactual_summary="过去7天本规则若生效将过滤 12 条纯促销，0 条实测漏报。",
        created_ms=1000,
        expires_ms=5000,
    )
    assert prop.confirmed is False
    ok_unconfirmed, _ = validate_dreaming_proposal(prop, now_ms=2000, require_confirmed_to_apply=True)
    assert ok_unconfirmed is False
    ok_preview, _ = validate_dreaming_proposal(prop, now_ms=2000, require_confirmed_to_apply=False)
    assert ok_preview is True
    confirmed = prop.model_copy(update={"confirmed": True})
    ok_confirmed, _ = validate_dreaming_proposal(confirmed, now_ms=2000, require_confirmed_to_apply=True)
    assert ok_confirmed is True
