"""Usecase: Full-Voice Sweep, Dispute x Community synthesis, Grounding Gate, Mode A/B."""

from __future__ import annotations

import hashlib
import inspect
import time
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor

from inforadar.contracts.artifact import ArtifactScope
from inforadar.contracts.config import RuntimeConfig
from inforadar.contracts.coverage import CoverageSnapshot
from inforadar.contracts.evidence import EvidenceCitation, Statement
from inforadar.contracts.issue import CadenceMode, Card, CardTier, Issue, IssueKind, IssueRecipe
from inforadar.contracts.observation import Fact, Observation, Voice
from inforadar.contracts.topic import Topic
from inforadar.domain.delta import build_correction_card, compute_cross_day_delta
from inforadar.domain.effort import choose_synthesize_effort
from inforadar.domain.grounding import inject_missing_counterclaims, verify_card_grounding
from inforadar.domain.selection import parse_v1_constitution_to_intents
from inforadar.domain.synthesis import compress_card_deterministic, needs_compression, select_card_tier, validate_single_pass_compression
from inforadar.ports.clock import ClockPort
from inforadar.ports.reader import CardSynthesizerPort
from inforadar.ports.store import DerivedStorePort, RadarStorePort
from inforadar.usecases.compose_citations import build_seg_meta_by_id, hydrate_card_citations
from inforadar.usecases.compose_overview import build_issue_digest_text, resolve_pm_digest_slot
from inforadar.usecases.compose_sweep import TopicBundle, select_and_sweep_topics, sweep_topic_full_voices  # noqa: F401
from inforadar.usecases.publish import build_one_line_receipt_issue

_CRITICAL_SEVERITIES, _TERMINAL_PUNCT = frozenset({"high", "critical"}), "。！？；…）)」\"'"


def _ensure_terminal_punct(text: str) -> str:
    s = text.strip()
    return s if (not s or s[-1] in _TERMINAL_PUNCT) else f"{s}。"


def is_critical_alert_obs(obs: Observation) -> bool:
    """Return True if an observation carries a triggered high/critical alert."""
    return bool(obs.alert and obs.alert.triggered and (obs.alert.severity or "").strip().lower() in _CRITICAL_SEVERITIES)


def _local_day_str(ts_ms: int, tz_offset_hours: int) -> str:
    t = time.gmtime((ts_ms + tz_offset_hours * 3_600_000) / 1000.0)
    return f"{t.tm_year:04d}-{t.tm_mon:02d}-{t.tm_mday:02d}"


def extract_alert_history(
    prior_issues: Sequence[Issue], day_label: str, tz_offset_hours: int = 0,
) -> tuple[set[str], dict[str, int], dict[int, int]]:
    """Return (alerted_today_tids, latest_alert_ms_by_tid, latest_alert_ms_by_artifact_a)."""
    today_prefix = f"{day_label}-mode_a-alert"
    today_tids: set[str] = set()
    by_tid: dict[str, int] = {}
    by_art: dict[int, int] = {}
    for iss in prior_issues:
        if iss.kind != IssueKind.ALERT:
            continue
        is_today = iss.id.startswith(today_prefix) or _local_day_str(iss.at_ms, tz_offset_hours) == day_label
        for card in iss.cards:
            if is_today:
                today_tids.add(card.tid)
            if iss.at_ms > by_tid.get(card.tid, -1):
                by_tid[card.tid] = iss.at_ms
            for st in card.statements:
                for cit in st.citations:
                    if cit.a > 0 and iss.at_ms > by_art.get(cit.a, -1):
                        by_art[cit.a] = iss.at_ms
    return today_tids, by_tid, by_art


def topic_needs_alert(
    tid: str, observations: Sequence[Observation], alerted_today_tids: set[str],
    prior_alert_at_by_tid: Mapping[str, int], *, min_created_ms: int = 0,
    prior_alert_at_by_art: Mapping[int, int] | None = None,
    seg_to_art: Mapping[str, int] | None = None,
) -> bool:
    """Return True if topic has an un-alerted recent critical observation."""
    if tid in alerted_today_tids:
        return False
    tid_cutoff = prior_alert_at_by_tid.get(tid, -1)
    for o in observations:
        if not is_critical_alert_obs(o) or o.created_ms < min_created_ms or o.created_ms <= tid_cutoff:
            continue
        art_a = seg_to_art.get(o.segment_id, 0) if seg_to_art else 0
        if prior_alert_at_by_art and art_a > 0 and o.created_ms <= prior_alert_at_by_art.get(art_a, -1):
            continue
        return True
    return False


def _build_deterministic_card(
    bundle: TopicBundle, tier: CardTier, coverage: CoverageSnapshot, is_cross_day: bool,
    *, is_local: bool = False,
) -> Card:
    tid, seg_by_id = bundle.topic.tid, {s.segment_id: s for s in bundle.segments}
    statements: list[Statement] = []
    facts_text: list[str] = []
    for obs in bundle.observations:
        seg = seg_by_id.get(obs.segment_id)
        art_a = seg.artifact_a if seg and seg.artifact_a else 0
        for idx, fact in enumerate(obs.facts):
            if len(statements) < 8:
                cit = EvidenceCitation(sid=f"s-{obs.obs_id}-f{idx}", tid=tid, a=art_a, span=fact.span or (f"{seg.span_start}:{seg.span_end}" if seg else "0:1"), quote=fact.quote or fact.claim, speaker_role=fact.speaker_role.value, source=seg.source if seg else "", channel=seg.channel if seg else "", provenance=fact.provenance.value) if art_a > 0 else None
                statements.append(Statement(sid=f"s-{obs.obs_id}-f{idx}", text=f"{fact.claim}" + (f"（条件：{fact.setting}）" if fact.setting else ""), citations=(cit,) if cit is not None else ()))
            facts_text.append(fact.claim)
    for cc in bundle.required_counterclaims:
        contrast = f"{cc.majority_count} 人 vs {cc.supporter_count} 人"
        quote = cc.citations[0].quote if cc.citations else cc.rationale
        statements.append(Statement(sid=f"s-{cc.id}", text=f"少数主张（{contrast}）：{cc.rationale}；原话：「{quote}」", represents_counterclaim_id=cc.id, citations=cc.citations))
    prefix = "跨日追踪 · 各社区最新进展：" if is_cross_day else ""
    cc0 = bundle.required_counterclaims[0] if bundle.required_counterclaims else None
    headcount = f"{cc0.majority_count} 人 vs {cc0.supporter_count} 人" if cc0 else ""
    parts = [prefix + bundle.topic.subject]
    if (cleaned_facts := [t.strip().rstrip("。； ") for t in facts_text[:3] if t and t.strip().rstrip("。； ")]):
        parts.append("；".join(cleaned_facts))
    if headcount and cc0 is not None:
        parts.append(f"少数反方（{headcount}）：{cc0.rationale}")
    cleaned_parts = [p.strip().rstrip("。； ") for p in parts if p and p.strip().rstrip("。； ")]
    summary = _ensure_terminal_punct("。".join(cleaned_parts))
    dedup_unk = [u for u in dict.fromkeys(u for o in bundle.observations for u in o.unknowns) if u != "local_scope_cloud_blocked"][:5]
    unknowns = tuple([*dedup_unk, *(["local_scope_cloud_blocked"] if is_local else [])])
    card_id = f"card-local-{tid}-{tier.value}" if is_local else f"card-{tid}-{tier.value}"
    return Card(
        card_id=card_id, tid=tid, tier=tier, title=bundle.topic.subject,
        summary=summary, statements=tuple(statements), disputes=bundle.disputes,
        required_counterclaims=bundle.required_counterclaims, headcount_contrast=headcount,
        community_perspectives=bundle.communities, unknowns=unknowns,
        coverage_note=coverage.receipt_line, char_count=len(summary),
    )


def _sanitize_card_citations(card: Card, valid_as: set[int]) -> tuple[Card, bool]:
    dropped, new_stmts = False, []
    for st in card.statements:
        kept = tuple(c for c in st.citations if c.a in valid_as)
        dropped = dropped or (len(kept) != len(st.citations))
        new_stmts.append(st.model_copy(update={"citations": kept}))
    return (card.model_copy(update={"statements": tuple(new_stmts)}) if dropped else card), dropped


def _synthesize_and_gate_card(
    bundle: TopicBundle, tier: CardTier, coverage: CoverageSnapshot,
    config: RuntimeConfig, synthesizer: CardSynthesizerPort | None,
    is_cross_day: bool, deterministic_only: bool,
) -> Card:
    target_chars = config.card_target_chars.get(tier.value, 280)
    facts: list[Fact] = [f for o in bundle.observations for f in o.facts]
    voices: list[Voice] = [v for o in bundle.observations for v in o.voices]
    valid_as = set(bundle.artifacts_by_a.keys())
    bundle_local = bundle.topic.tid.startswith("top-local-") or any(s.scope == ArtifactScope.LOCAL for s in bundle.segments) or any(o.reader_model.startswith("local-") or "local_scope_cloud_blocked" in o.unknowns for o in bundle.observations)
    det_only = deterministic_only or bundle_local

    seg_meta_by_id = build_seg_meta_by_id(bundle)

    def _synth() -> Card:
        if synthesizer is not None and not det_only:
            try:
                params = inspect.signature(synthesizer.synthesize).parameters
                kwargs: dict[str, object] = {}
                if "valid_artifact_as" in params:
                    kwargs["valid_artifact_as"] = valid_as
                if "seg_meta_by_id" in params:
                    kwargs["seg_meta_by_id"] = seg_meta_by_id
                if "canonical_texts_by_a" in params:
                    kwargs["canonical_texts_by_a"] = bundle.canonical_texts_by_a
                if "effort" in params and bool(getattr(config, "dynamic_effort_enabled", True)):
                    kwargs["effort"] = choose_synthesize_effort(tier.value, len(bundle.disputes), bool(bundle.required_counterclaims), len(bundle.communities))
                return synthesizer.synthesize(bundle.topic, bundle.observations, bundle.disputes, bundle.required_counterclaims, coverage, tier, target_chars, **kwargs)
            except Exception:
                pass
        return _build_deterministic_card(bundle, tier, coverage, is_cross_day, is_local=bundle_local)

    card = _synth()
    eff_target = max(target_chars, config.card_target_chars.get(card.tier.value, target_chars))
    if needs_compression(len(card.summary), eff_target, config.compression_trigger_ratio):
        if synthesizer is not None and not det_only:
            try:
                comp = synthesizer.compress(card, eff_target)
                card = comp if validate_single_pass_compression(card, comp, 1, eff_target)[0] else card
            except Exception:
                card = compress_card_deterministic(card, eff_target, config.compression_trigger_ratio)
        else:
            card = compress_card_deterministic(card, eff_target, config.compression_trigger_ratio)
    det_fb = lambda: _sanitize_card_citations(_build_deterministic_card(bundle, tier, coverage, is_cross_day, is_local=bundle_local), valid_as)[0]  # noqa: E731
    card, _ = _sanitize_card_citations(card, valid_as)
    card = hydrate_card_citations(card, bundle, coverage, facts, voices, build_deterministic_fn=det_fb)
    gate = verify_card_grounding(card, coverage, bundle.artifacts_by_a, bundle.canonical_texts_by_a, facts, voices)
    if not gate.passed and synthesizer is not None and not det_only:
        card, _ = _sanitize_card_citations(_synth(), valid_as)
        card = hydrate_card_citations(card, bundle, coverage, facts, voices, build_deterministic_fn=det_fb)
        gate = verify_card_grounding(card, coverage, bundle.artifacts_by_a, bundle.canonical_texts_by_a, facts, voices)
    if not gate.passed and not det_only:
        card = det_fb()
    return inject_missing_counterclaims(card) if (not gate.passed and bundle.required_counterclaims) else card


def _check_prior_overturns(bundle: TopicBundle, prior_issues: Sequence[Issue], coverage: CoverageSnapshot) -> Card | None:
    prior_matches = [(iss.at_ms, c) for iss in prior_issues for c in iss.cards if c.tid == bundle.topic.tid]
    if not prior_matches:
        return None
    latest_prior_ms = max(ts for ts, _ in prior_matches)
    prior_comms = {comm for _, c in prior_matches for comm in c.community_perspectives}
    newer_obs = [o for o in bundle.observations if o.created_ms > latest_prior_ms]
    if not newer_obs:
        return None
    published_facts = [f for o in bundle.observations if o.created_ms <= latest_prior_ms for f in o.facts]
    if not published_facts:
        published_facts = [Fact(claim=st.text, subject=bundle.topic.subject, value=st.text[:24]) for _, pc in prior_matches for st in pc.statements]
    delta = compute_cross_day_delta(published_facts, newer_obs, list(prior_comms), bundle.communities)
    if not delta.correction_required:
        return None
    latest_art = max(bundle.artifacts_by_a.values(), key=lambda a: a.known_ms, default=None)
    art_a = latest_art.a if latest_art and latest_art.a else 0
    overturn = delta.overturned_claims[0]
    cit = EvidenceCitation(sid=f"s-corr-{bundle.topic.tid}", tid=bundle.topic.tid, a=art_a, span="0:20", quote=overturn.new_claim[:80]) if art_a > 0 else None
    stmt = Statement(sid=f"s-corr-{bundle.topic.tid}", text=f"{overturn.reason}：{overturn.new_claim}", citations=(cit,) if cit else ())
    return build_correction_card(
        card_id=f"card-{bundle.topic.tid}-correction", tid=bundle.topic.tid, title=f"更正：{bundle.topic.subject}",
        old_claim=overturn.old_claim[:80], correcting_statement=stmt,
        original_posted_ms=latest_art.posted_ms if latest_art else None, coverage_note=coverage.receipt_line,
    )


def _make_issue(
    slot: str, kind: IssueKind, mode: CadenceMode, degradation: str, now_ms: int,
    a_max: int, i_max: int, coverage: CoverageSnapshot, cards: Sequence[Card], digest: str,
) -> Issue:
    return Issue(
        id=slot, slot=slot, kind=kind, at_ms=now_ms, a_max=a_max, i_max=i_max, fmt=1,
        recipe=IssueRecipe(mode=mode, degradation=degradation, window_start_ms=0, window_end_ms=now_ms),
        coverage=coverage, cards=tuple(cards), digest=digest,
    )


def import_constitution_intents(
    radar_store: RadarStorePort, clock: ClockPort, markdown_text: str, owner: str = "user",
) -> dict[str, int | bool]:
    """Idempotently parse and append V1 constitution rules (never triggers BlindRead)."""
    now_ms = clock.now_ms()
    parsed = parse_v1_constitution_to_intents(markdown_text, now_ms=now_ms, owner=owner)
    existing = {(r.owner, r.kind, r.target, r.value) for r in radar_store.load_active_intents(owner=owner, now_ms=now_ms)}
    imported = skipped = 0
    for rec in parsed:
        key = (rec.owner, rec.kind, rec.target, rec.value)
        if key in existing:
            skipped += 1
        else:
            radar_store.append_intent(rec)
            existing.add(key)
            imported += 1
    return {"imported": imported, "skipped": skipped, "total_parsed": len(parsed), "triggered_reread": False}


def _next_alert_slot(day_label: str, existing_ids: set[str], new_alert_cards: Sequence[Card]) -> str:
    base = f"{day_label}-mode_a-alert"
    if base not in existing_ids:
        return base
    sig = "|".join(sorted(c.tid for c in new_alert_cards))
    return f"{base}-{hashlib.sha256(sig.encode('utf-8')).hexdigest()[:6]}"


def compose_issues_for_modes(
    topics: Sequence[Topic], radar_store: RadarStorePort, derived_store: DerivedStorePort,
    clock: ClockPort, config: RuntimeConfig, coverage: CoverageSnapshot, day_label: str,
    synthesizer: CardSynthesizerPort | None = None, deterministic_only: bool = False,
    force_receipt_reason: str | None = None,
    allowed_digest_slots: set[str] | None = None,
    existing_issue_ids: set[str] | None = None,
    force_publish: bool = False,
) -> list[tuple[list[Topic], Issue]]:
    """Compose Mode A / Mode B issues over the Observation cache, skipping already-issued slots."""
    now_ms = clock.now_ms()
    a_max, i_max = radar_store.max_watermarks()
    if force_receipt_reason:
        return [build_one_line_receipt_issue(f"{day_label}-{m}-receipt", now_ms, a_max, i_max, coverage, force_receipt_reason, CadenceMode(m)) for m in config.cadence_modes]
    prior_issues = list(radar_store.list_issues(limit=50))
    loaded_by_id = {iss.id: iss for iss in prior_issues}
    summaries_fn = getattr(radar_store, "list_issue_summaries", None)
    all_summaries = list(summaries_fn(limit=500)) if callable(summaries_fn) else prior_issues
    existing_ids = (set(existing_issue_ids) if existing_issue_ids is not None else set()) | {s.id for s in all_summaries}
    alert_issues = [full for s in all_summaries if s.kind == IssueKind.ALERT and (full := (loaded_by_id.get(s.id) or radar_store.get_issue(s.id))) is not None] if (alerts_on := bool(getattr(config, "enable_daytime_alerts", False))) else []
    bundles = select_and_sweep_topics(topics, radar_store, derived_store, config, now_ms)
    if not bundles:
        return [build_one_line_receipt_issue(f"{day_label}-{m}-receipt", now_ms, a_max, i_max, coverage, "本周期无有效新增观察，输出安心回执", CadenceMode(m)) for m in config.cadence_modes]
    degradation = "deterministic_light" if (deterministic_only or synthesizer is None) else "full"
    tz_off, pm_hour = int(getattr(config, "tz_offset_hours", 0)), int(getattr(config, "digest_pm_hour", 22))
    alerted_today_tids, prior_alert_at_by_tid, prior_alert_at_by_art = extract_alert_history(alert_issues, day_label, tz_off)
    alert_cap = max(0, int(getattr(config, "max_alert_cards_per_issue", 12)) - len(alerted_today_tids))
    min_alert_ms = max(0, now_ms - 86_400_000)
    modes = set(config.cadence_modes)
    a_pm_slot = resolve_pm_digest_slot(day_label, CadenceMode.MODE_A.value, now_ms, tz_off, pm_hour, existing_ids, force_publish=force_publish, allowed_digest_slots=allowed_digest_slots) if CadenceMode.MODE_A.value in modes else None
    b_pm_slot = resolve_pm_digest_slot(day_label, CadenceMode.MODE_B.value, now_ms, tz_off, pm_hour, existing_ids, force_publish=force_publish, allowed_digest_slots=allowed_digest_slots) if CadenceMode.MODE_B.value in modes else None
    b_am_slot = f"{day_label}-mode_b-am"
    want_a_pm, want_b_pm = (a_pm_slot is not None), (b_pm_slot is not None)
    want_b_am = CadenceMode.MODE_B.value in modes and b_am_slot not in existing_ids and (allowed_digest_slots is None or b_am_slot in allowed_digest_slots)
    want_any_pm = want_a_pm or want_b_pm
    alert_cards, flash_cards, panorama_cards, used_topics, prepared = [], [], [], [], []
    for b in bundles:
        used_topics.append(b.topic)
        seg_to_art = {s.segment_id: s.artifact_a for s in b.segments if s.artifact_a}
        needs_alert = alerts_on and CadenceMode.MODE_A.value in modes and topic_needs_alert(b.topic.tid, b.observations, alerted_today_tids, prior_alert_at_by_tid, min_created_ms=min_alert_ms, prior_alert_at_by_art=prior_alert_at_by_art, seg_to_art=seg_to_art)
        appeared_earlier_day = any(not iss.id.startswith(day_label) and any(c.tid == b.topic.tid for c in iss.cards) for iss in prior_issues)
        is_cross_day = len(b.communities) >= 2 or appeared_earlier_day
        if want_any_pm and (corr_card := _check_prior_overturns(b, prior_issues, coverage)) is not None:
            panorama_cards.append(corr_card)
        prepared.append((b, select_card_tier(b.disputes, b.required_counterclaims, b.observations, is_cross_day, False), appeared_earlier_day, needs_alert))
    alert_idx_set = set([i for i, (_b, _t, _cd, na) in enumerate(prepared) if na][:alert_cap])
    pm_idx_set = set(range(min(len(prepared), max(1, int(config.max_cards_per_issue))))) if want_any_pm else set()
    workers = max(1, int(config.cloud_gateway_concurrency))
    need_synth_idx = sorted(pm_idx_set | alert_idx_set)
    full_cards_map: dict[int, Card] = {}
    if need_synth_idx:
        if not deterministic_only and synthesizer is not None and workers > 1 and len(need_synth_idx) > 1:
            def _synth(i: int) -> Card:
                it = prepared[i]
                return _synthesize_and_gate_card(it[0], it[1], coverage, config, synthesizer, it[2], False)
            with ThreadPoolExecutor(max_workers=min(workers, len(need_synth_idx))) as pool:
                for i, card in zip(need_synth_idx, pool.map(_synth, need_synth_idx)):
                    full_cards_map[i] = card
        else:
            for i in need_synth_idx:
                b, t, cd, _ = prepared[i]
                full_cards_map[i] = _synthesize_and_gate_card(b, t, coverage, config, synthesizer, cd, deterministic_only)
    for i, (b, _tier, _cd, _na) in enumerate(prepared):
        if i in pm_idx_set and i in full_cards_map:
            panorama_cards.append(full_cards_map[i])
        if want_b_am:
            flash_cards.append(_synthesize_and_gate_card(b, CardTier.INTEGRATED if b.required_counterclaims else CardTier.FLASH, coverage, config, synthesizer, False, True))
        if i in alert_idx_set and i in full_cards_map:
            alert_cards.append(full_cards_map[i])
    issues: list[tuple[list[Topic], Issue]] = []
    if CadenceMode.MODE_A.value in modes and alert_cards:
        alert_slot = _next_alert_slot(day_label, existing_ids, alert_cards)
        alert_digest = build_issue_digest_text(alert_cards, f"Mode A 日间高优即时提醒（{len(alert_cards)} 张）", alert_slot, coverage, synthesizer=synthesizer, deterministic_only=deterministic_only)
        issues.append((used_topics, _make_issue(alert_slot, IssueKind.ALERT, CadenceMode.MODE_A, degradation, now_ms, a_max, i_max, coverage, alert_cards, alert_digest)))
    pm_digest = build_issue_digest_text(panorama_cards, f"跨社区全景主报（{len(panorama_cards)} 张）", a_pm_slot or b_pm_slot or f"{day_label}-pm", coverage, synthesizer=synthesizer, deterministic_only=deterministic_only) if want_any_pm else ""
    if a_pm_slot is not None:
        issues.append((used_topics, _make_issue(a_pm_slot, IssueKind.DIGEST, CadenceMode.MODE_A, degradation, now_ms, a_max, i_max, coverage, panorama_cards, pm_digest)))
    if want_b_am:
        b_am_digest = build_issue_digest_text(flash_cards, f"Mode B 早间快讯（{len(flash_cards)} 张）", b_am_slot, coverage, synthesizer=None, deterministic_only=True)
        issues.append((used_topics, _make_issue(b_am_slot, IssueKind.DIGEST, CadenceMode.MODE_B, degradation, now_ms, a_max, i_max, coverage, flash_cards, b_am_digest)))
    if b_pm_slot is not None:
        issues.append((used_topics, _make_issue(b_pm_slot, IssueKind.DIGEST, CadenceMode.MODE_B, degradation, now_ms, a_max, i_max, coverage, panorama_cards, pm_digest)))
    return issues
