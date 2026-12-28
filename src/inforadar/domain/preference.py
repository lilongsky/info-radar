"""Active intent resolution, negative-rule boundaries, B0~B3 watch evaluator, Dreaming."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence

from inforadar.contracts.intent import (
    DreamingProposal,
    IntentKind,
    IntentMatch,
    IntentRecord,
    WatchSpec,
)
from inforadar.contracts.observation import AlertSignal, Observation


def resolve_active_intents(
    records: Sequence[IntentRecord],
    now_ms: int,
) -> tuple[IntentRecord, ...]:
    """Resolve currently active intents using append-only latest-i wins semantics.

    Prevents superseded or expired watch tasks from ever resurrecting:
    - Any record referenced by ``supersedes`` is permanently retired.
    - For each ``(owner, kind, target)``, only the latest record (highest ``i``,
      breaking ties by latest ``at_ms`` then input order) is considered.
    - If that latest record has ``value is None`` or ``expires_ms <= now_ms``,
      the target is inactive and older records do not resurrect.
    """
    superseded_ids = {r.supersedes for r in records if r.supersedes is not None}
    latest_by_key: dict[tuple[str, IntentKind, str], tuple[int, int, int, IntentRecord]] = {}

    for idx, rec in enumerate(records):
        if rec.i is not None and rec.i in superseded_ids:
            continue
        key = (rec.owner, rec.kind, rec.target)
        rank = (rec.i if rec.i is not None else -1, rec.at_ms, idx)
        prev = latest_by_key.get(key)
        if prev is None or rank > prev[:3]:
            latest_by_key[key] = (*rank, rec)

    active: list[IntentRecord] = []
    for _, _, _, rec in sorted(latest_by_key.values(), key=lambda x: (x[0], x[1], x[2])):
        if rec.value is None:
            continue
        if rec.expires_ms is not None and rec.expires_ms <= now_ms:
            continue
        active.append(rec)
    return tuple(active)


def should_deliver_with_negative_rules(
    matched_negative_rule: bool,
    alert: AlertSignal | None,
    watch_matches: Sequence[IntentMatch],
) -> bool:
    """Enforce Constitution #5: negative rules NEVER suppress AlertSignal or WatchSpec."""
    if alert is not None and alert.triggered:
        return True
    if any(m.matched and m.kind == IntentKind.WATCH for m in watch_matches):
        return True
    return not matched_negative_rule


def _parse_int_spec(val: object) -> int | None:
    if isinstance(val, bool) or val is None:
        return None
    if isinstance(val, int):
        return val
    if isinstance(val, float):
        return int(val)
    if isinstance(val, str):
        cleaned = val.strip().lower()
        if not cleaned or cleaned == "unknown":
            return None
        match = re.search(r"\d+", cleaned)
        return int(match.group(0)) if match else None
    return None


def _is_unknown_spec(val: object) -> bool:
    if val is None:
        return True
    if isinstance(val, str) and val.strip().lower() in {"", "unknown", "未知", "待定", "看图"}:
        return True
    return False


def evaluate_watch_b0_b3(
    watch: WatchSpec,
    observation: Observation,
    text: str,
    now_ms: int,
    extracted_specs: Mapping[str, object] | None = None,
    required_chip: str | None = None,
    min_ram_gb: int | None = None,
    max_price_cny: int | None = None,
) -> IntentMatch:
    """Zero-hallucination Watch Task evaluator across B0~B3 counterfactual batches.

    Missing or ambiguous hardware specs stay explicitly in ``unknown_specs`` with
    ``matched=False`` (0% fabrication). Expired watches always return ``matched=False``.
    """
    match_id = f"wm-{watch.target}-{observation.obs_id}"
    if watch.expires_ms <= now_ms:
        return IntentMatch(
            match_id=match_id,
            segment_id=observation.segment_id,
            obs_id=observation.obs_id,
            target=watch.target,
            kind=IntentKind.WATCH,
            matched=False,
            score=0.0,
            rationale="watch expired",
            created_ms=now_ms,
        )

    lowered_text = text.lower()
    for term in watch.forbidden_terms:
        if term.lower() in lowered_text:
            return IntentMatch(
                match_id=match_id,
                segment_id=observation.segment_id,
                obs_id=observation.obs_id,
                target=watch.target,
                kind=IntentKind.WATCH,
                matched=False,
                score=0.0,
                rationale=f"forbidden term present: {term}",
                created_ms=now_ms,
            )

    specs = extracted_specs or {}
    unknown_specs: list[str] = []
    matched_terms: list[str] = []

    for req_spec in watch.required_specs:
        val = specs.get(req_spec)
        if _is_unknown_spec(val):
            unknown_specs.append(req_spec)

    if required_chip is not None:
        chip_val = specs.get("chip")
        if _is_unknown_spec(chip_val):
            if "chip" not in unknown_specs:
                unknown_specs.append("chip")
        elif str(chip_val).strip().lower() != required_chip.strip().lower():
            return IntentMatch(
                match_id=match_id,
                segment_id=observation.segment_id,
                obs_id=observation.obs_id,
                target=watch.target,
                kind=IntentKind.WATCH,
                matched=False,
                score=0.0,
                rationale=f"chip mismatch: {chip_val!r} != {required_chip!r}",
                created_ms=now_ms,
            )
        else:
            matched_terms.append(required_chip)

    if min_ram_gb is not None:
        ram_val = specs.get("ram_gb")
        parsed_ram = _parse_int_spec(ram_val)
        if parsed_ram is None:
            if "ram_gb" not in unknown_specs:
                unknown_specs.append("ram_gb")
        elif parsed_ram < min_ram_gb:
            return IntentMatch(
                match_id=match_id,
                segment_id=observation.segment_id,
                obs_id=observation.obs_id,
                target=watch.target,
                kind=IntentKind.WATCH,
                matched=False,
                score=0.0,
                rationale=f"ram_gb {parsed_ram} < {min_ram_gb}",
                created_ms=now_ms,
            )
        else:
            matched_terms.append(f"{parsed_ram}GB")

    if max_price_cny is not None:
        price_val = specs.get("price_cny")
        parsed_price = _parse_int_spec(price_val)
        if parsed_price is None:
            if "price_cny" not in unknown_specs:
                unknown_specs.append("price_cny")
        elif parsed_price > max_price_cny:
            return IntentMatch(
                match_id=match_id,
                segment_id=observation.segment_id,
                obs_id=observation.obs_id,
                target=watch.target,
                kind=IntentKind.WATCH,
                matched=False,
                score=0.0,
                rationale=f"price_cny {parsed_price} > {max_price_cny}",
                created_ms=now_ms,
            )
        else:
            matched_terms.append(f"{parsed_price}CNY")

    effective_terms = list(watch.required_terms)
    has_explicit_req = bool(
        effective_terms
        or watch.required_specs
        or required_chip is not None
        or min_ram_gb is not None
        or max_price_cny is not None
    )
    if not has_explicit_req:
        effective_terms = [t for t in re.split(r"[\s,，;；、]+", watch.query.strip()) if t]
        if not effective_terms:
            return IntentMatch(
                match_id=match_id,
                segment_id=observation.segment_id,
                obs_id=observation.obs_id,
                target=watch.target,
                kind=IntentKind.WATCH,
                matched=False,
                score=0.0,
                rationale="empty watch query/requirements",
                created_ms=now_ms,
            )

    for term in effective_terms:
        if term.lower() in lowered_text:
            matched_terms.append(term)
        else:
            unknown_specs.append(f"term:{term}")

    if unknown_specs:
        return IntentMatch(
            match_id=match_id,
            segment_id=observation.segment_id,
            obs_id=observation.obs_id,
            target=watch.target,
            kind=IntentKind.WATCH,
            matched=False,
            score=0.0,
            matched_terms=tuple(matched_terms),
            unknown_specs=tuple(unknown_specs),
            rationale=f"insufficient explicit specs (zero-hallucination): {unknown_specs}",
            created_ms=now_ms,
        )

    return IntentMatch(
        match_id=match_id,
        segment_id=observation.segment_id,
        obs_id=observation.obs_id,
        target=watch.target,
        kind=IntentKind.WATCH,
        matched=True,
        score=1.0,
        matched_terms=tuple(matched_terms),
        unknown_specs=(),
        rationale="all required watch specs explicitly confirmed",
        created_ms=now_ms,
    )


def build_dreaming_proposal(
    proposal_id: str,
    target: str,
    kind: IntentKind,
    proposed_value: str,
    counterfactual_summary: str,
    created_ms: int,
    expires_ms: int,
) -> DreamingProposal:
    """Construct an unconfirmed DreamingProposal with counterfactual preview."""
    if not counterfactual_summary.strip():
        raise ValueError("DreamingProposal requires a non-empty counterfactual_summary")
    if expires_ms <= created_ms:
        raise ValueError("DreamingProposal expires_ms must be > created_ms")
    return DreamingProposal(
        proposal_id=proposal_id,
        target=target,
        kind=kind,
        proposed_value=proposed_value,
        counterfactual_summary=counterfactual_summary.strip(),
        expires_ms=expires_ms,
        created_ms=created_ms,
        confirmed=False,
    )


def validate_dreaming_proposal(
    proposal: DreamingProposal,
    now_ms: int,
    require_confirmed_to_apply: bool = True,
) -> tuple[bool, str]:
    """Validate that a Dreaming proposal stays non-binding until explicitly confirmed."""
    if not proposal.counterfactual_summary.strip():
        return False, "missing counterfactual_summary"
    if proposal.expires_ms <= proposal.created_ms:
        return False, "expires_ms must exceed created_ms"
    if proposal.expires_ms <= now_ms:
        return False, "proposal expired"
    if require_confirmed_to_apply and not proposal.confirmed:
        return False, "proposal is unconfirmed; cannot auto-write to intent"
    return True, "ok"
