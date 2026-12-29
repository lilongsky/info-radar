"""Usecase: constrained Dreaming proposal pipeline with counterfactual previews and explicit confirm."""

from __future__ import annotations

import hashlib
import json
import os
import re
import threading
from pathlib import Path
from typing import Any

from inforadar.contracts.intent import DreamingProposal, IntentKind, IntentRecord
from inforadar.domain.preference import build_dreaming_proposal, resolve_active_intents, validate_dreaming_proposal
from inforadar.usecases.match import match_observations

_MS_PER_DAY = 86_400_000
_PROPOSALS_FILENAME = "dream_proposals.json"
_MIN_SPAN_FOR_BROAD_NEGATIVE_DAYS = 14
_BROAD_NEGATIVE_SHARE = 0.25
_TOKEN_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9+._-]{1,}|[\u4e00-\u9fff]{2,}")
_PHRASE_SPLIT_RE = re.compile(r"[；;、,，/：:（）()]+")
_STOP_TERMS = frozenset({"相关", "内容", "讨论", "问题", "卡片", "日报", "信息", "规则", "文章", "帖子", "消息", "话题", "更新"})
_BROAD_OR_PLATFORM_TERMS = frozenset({
    "qq", "qq_group", "wechat", "wechat_group", "wechat_mp", "微信", "公众号",
    "tg", "tg_group", "telegram", "bilibili", "b站", "xiaohongshu", "小红书",
    "xiaoheihe", "小黑盒", "coolapk", "酷安", "rss", "rsshub", "mail", "email", "邮件",
    "游戏", "科技", "数码", "财经", "金融", "医疗", "健康", "新闻", "娱乐", "ai", "视频", "群聊", "科技资讯",
})
_FILE_LOCK = threading.Lock()


def _proposals_path(data_root: Path | str) -> Path:
    return Path(data_root) / _PROPOSALS_FILENAME


def _atomic_write_json_0600(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    encoded = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "wb") as fh:
            fh.write(encoded); fh.flush(); os.fsync(fh.fileno())
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def _load_state(data_root: Path | str) -> dict[str, Any]:
    path, empty = _proposals_path(data_root), {"version": 1, "last_run_ms": None, "proposals": []}
    if not path.is_file():
        return empty
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return empty
    raw = data.get("proposals") if isinstance(data, dict) else None
    return {"version": 1, "last_run_ms": data.get("last_run_ms") if isinstance(data, dict) else None, "proposals": [dict(x) for x in raw if isinstance(x, dict)] if isinstance(raw, list) else []}


def _expire_stale(proposals: list[dict[str, Any]], now_ms: int) -> None:
    for item in proposals:
        if item.get("status") == "pending" and int(item.get("expires_ms") or 0) <= now_ms:
            item["status"] = "expired"


def _counts(proposals: list[dict[str, Any]]) -> dict[str, int]:
    out = {"pending": 0, "confirmed": 0, "rejected": 0, "expired": 0}
    for item in proposals:
        if (st := str(item.get("status") or "pending")) in out:
            out[st] += 1
    return out


def _is_local_card(card: Any) -> bool:
    cid = str(getattr(card, "card_id", "") or "")
    return cid.startswith("card-local-") or "local_scope_cloud_blocked" in (getattr(card, "unknowns", ()) or ())


def _obs_text(obs: Any) -> str:
    parts = [f"{f.subject} {f.claim}" for f in getattr(obs, "facts", ())]
    parts.extend(f"{v.dispute} {v.position} {v.rationale}" for v in getattr(obs, "voices", ()))
    if (alert := getattr(obs, "alert", None)) is not None:
        parts.append(f"{alert.subject} {alert.reason}")
    return " ".join(parts)


def _extract_terms(raw_texts: list[str]) -> list[str]:
    terms: dict[str, None] = {}
    for raw in raw_texts:
        for chunk in _PHRASE_SPLIT_RE.split(raw):
            c = chunk.strip()
            if 2 <= len(c) <= 16 and c.lower() not in _STOP_TERMS:
                terms.setdefault(c, None)
            for tok in _TOKEN_RE.findall(c):
                if len(tok) >= 2 and tok.lower() not in _STOP_TERMS:
                    terms.setdefault(tok, None)
    return list(terms)


def _parse_feedback_signals(active: tuple[IntentRecord, ...]) -> list[dict[str, Any]]:
    signals: list[dict[str, Any]] = []
    for rec in active:
        if rec.kind == IntentKind.WATCH or not rec.value:
            continue
        try:
            payload = json.loads(rec.value)
        except json.JSONDecodeError:
            payload = {"keywords": [rec.value]}
        if not isinstance(payload, dict):
            continue
        sig, note = str(payload.get("signal") or "").strip().lower(), str(payload.get("note") or "").strip().lower()
        if not (sig in {"useful", "not_interested", "mute"} or note.startswith("card_feedback:") or rec.kind in {IntentKind.VOTE, IntentKind.SAVE, IntentKind.NOTE}):
            continue
        t_low = rec.target.lower()
        polarity = "exclude" if (sig == "mute" or rec.kind == IntentKind.BOUNDARY or t_low.startswith("exclude:")) else ("demote" if (sig == "not_interested" or t_low.startswith("demote:")) else "positive")
        raw_kws = [str(k).strip() for k in (payload.get("keywords") or ()) if str(k).strip()]
        if not raw_kws and (stripped := re.sub(r"^(?:positive|demote|exclude|card):", "", rec.target).strip()):
            raw_kws = [stripped]
        if terms := _extract_terms(raw_kws):
            signals.append({"at_ms": rec.at_ms, "polarity": polarity, "terms": terms, "blob": " ".join(raw_kws).lower()})
    return signals


def _aggregate_polarity_counts(feedback: list[dict[str, Any]]) -> tuple[dict[str, dict[str, int]], dict[str, str]]:
    """Count distinct feedback signals supporting each term (exact or CJK/ASCII substring)."""
    by_pol: dict[str, list[dict[str, Any]]] = {"positive": [], "demote": [], "exclude": []}
    display_case: dict[str, str] = {}
    for fb in feedback:
        by_pol[fb["polarity"]].append(fb)
        for term in fb["terms"]:
            display_case.setdefault(term.lower(), term)
    term_counts: dict[str, dict[str, int]] = {"positive": {}, "demote": {}, "exclude": {}}
    for pol, rows in by_pol.items():
        if len(rows) < 2:
            continue
        candidates = {t.lower() for fb in rows for t in fb["terms"]}
        for t_low in candidates:
            cnt = sum(1 for fb in rows if t_low in fb["blob"])
            if cnt >= 2:
                term_counts[pol][t_low] = cnt
    return term_counts, display_case


def _is_broad_or_platform(term: str) -> bool:
    t_low = term.strip().lower()
    return t_low in _BROAD_OR_PLATFORM_TERMS or (len(t_low) <= 2 and t_low.isascii())


def _counterfactual_preview(
    kws: list[str], card_rows: list[tuple[bool, str, str]], obs_blobs: list[str],
    *, lookback_days: int, sample_span_days: float, synthesizer: Any = None,
) -> tuple[int, int, list[str], str]:
    kws_low = [k.lower() for k in kws if k]
    affected_cards = 0
    sample_titles: list[str] = []
    for is_local, title, blob in card_rows:
        if any(k in blob for k in kws_low):
            affected_cards += 1
            if not is_local and title and title not in sample_titles and len(sample_titles) < 3:
                sample_titles.append(title)
    affected_obs = sum(1 for blob in obs_blobs if any(k in blob for k in kws_low))
    sample_txt = f" 示例：{'；'.join(sample_titles)}。" if sample_titles else ""
    summary = (
        f"基于近 {lookback_days} 天真实记录（跨度 {sample_span_days:.1f} 天）："
        f"预计影响 {affected_cards} 张历史卡片、{affected_obs} 条观察。{sample_txt}"
        "不影响高后果预警与短期盯梢。"
    )
    polish_fn = getattr(synthesizer, "polish_proposal_summary", None)
    if callable(polish_fn):
        try:
            polished = polish_fn(keywords=kws, affected_cards=affected_cards, affected_observations=affected_obs, sample_titles=sample_titles)
            if isinstance(polished, str) and polished.strip():
                summary = polished.strip()
                if "不影响高后果预警与短期盯梢" not in summary:
                    summary = f"{summary} 不影响高后果预警与短期盯梢。"
        except Exception:
            pass
    return affected_cards, affected_obs, sample_titles, summary


def run_dreaming(
    radar_store: Any, derived_store: Any, clock: Any, config: Any, *,
    data_root: Path, lookback_days: int = 14, proposal_ttl_days: int = 7,
    synthesizer: Any = None, owner: str = "user",
) -> dict[str, Any]:
    """Generate non-binding Dreaming proposals from real feedback signals (never writes intent)."""
    _ = config
    now_ms = int(clock.now_ms())
    since_ms = max(0, now_ms - max(1, int(lookback_days)) * _MS_PER_DAY)
    expires_ms = now_ms + max(1, int(proposal_ttl_days)) * _MS_PER_DAY
    active = resolve_active_intents(radar_store.load_active_intents(owner, now_ms), now_ms)
    feedback = _parse_feedback_signals(active)

    list_issues = getattr(radar_store, "list_issues", None)
    issues = [i for i in (list_issues(limit=60) if callable(list_issues) else ()) if getattr(i, "at_ms", 0) >= since_ms]
    card_rows = [
        (_is_local_card(c), str(getattr(c, "title", "")), f"{getattr(c, 'title', '')}\n{getattr(c, 'summary', '')}".lower())
        for iss in issues for c in getattr(iss, "cards", ())
    ]
    list_obs = getattr(derived_store, "list_recent_observations", None)
    observations = list(list_obs(since_ms=since_ms, limit=3000)) if callable(list_obs) else []
    obs_blobs = [_obs_text(o).lower() for o in observations]

    timestamps = [t for t in ([int(f["at_ms"]) for f in feedback] + [int(getattr(i, "at_ms", 0)) for i in issues] + [int(getattr(o, "created_ms", 0)) for o in observations]) if t > 0]
    sample_span_days = round((max(timestamps) - min(timestamps)) / _MS_PER_DAY, 2) if len(timestamps) >= 2 else 0.0

    term_counts, display_case = _aggregate_polarity_counts(feedback)

    with _FILE_LOCK:
        state = _load_state(data_root)
        proposals: list[dict[str, Any]] = state["proposals"]
        _expire_stale(proposals, now_ms)
        pending_keys = {(str(p.get("target")), str(p.get("kind"))) for p in proposals if p.get("status") == "pending"}
        existing_dream_targets = {r.target for r in active if ":dream_" in r.target}
        generated: list[dict[str, Any]] = []
        skipped_short_neg = 0

        for polarity, counts_map in term_counts.items():
            kind = IntentKind.BOUNDARY if polarity == "exclude" else IntentKind.RULE
            prefix = f"{polarity}:dream_"
            for term_low, evidence_cnt in sorted(counts_map.items(), key=lambda x: (-x[1], -len(x[0]), x[0])):
                term = display_case[term_low]
                affected_cards, affected_obs, sample_titles, summary = _counterfactual_preview(
                    [term], card_rows, obs_blobs, lookback_days=lookback_days, sample_span_days=sample_span_days, synthesizer=synthesizer,
                )
                if polarity in {"demote", "exclude"} and sample_span_days < _MIN_SPAN_FOR_BROAD_NEGATIVE_DAYS:
                    share = (affected_cards / len(card_rows)) if card_rows else 0.0
                    if _is_broad_or_platform(term) or share >= _BROAD_NEGATIVE_SHARE:
                        skipped_short_neg += 1
                        continue
                digest = hashlib.sha256(f"{kind.value}:{polarity}:{term_low}".encode("utf-8")).hexdigest()[:8]
                target = f"{prefix}{digest}"
                if (target, kind.value) in pending_keys or target in existing_dream_targets:
                    continue
                val = json.dumps({"keywords": [term], "source": "dreaming", "polarity": polarity, "evidence_count": evidence_cnt}, ensure_ascii=False, separators=(",", ":"))
                prop = build_dreaming_proposal(f"dream-{digest}", target, kind, val, summary, now_ms, expires_ms)
                if not validate_dreaming_proposal(prop, now_ms=now_ms, require_confirmed_to_apply=False)[0]:
                    continue
                entry = {
                    **prop.model_dump(mode="json"), "status": "pending", "evidence_count": evidence_cnt,
                    "sample_span_days": sample_span_days, "affected_cards": affected_cards,
                    "affected_observations": affected_obs, "sample_titles": sample_titles,
                    "confirmed_ms": None, "rejected_ms": None, "reject_reason": "", "applied_intent_i": None,
                }
                proposals.append(entry)
                pending_keys.add((target, kind.value))
                generated.append(entry)

        state["last_run_ms"] = now_ms
        _atomic_write_json_0600(_proposals_path(data_root), state)
        return {
            "last_run_ms": now_ms, "lookback_days": lookback_days, "sample_span_days": sample_span_days,
            "feedback_signals": len(feedback), "generated": generated,
            "skipped_short_span_negatives": skipped_short_neg, "counts": _counts(proposals), "total": len(proposals),
        }


def list_dream_proposals(data_root: Path, now_ms: int) -> dict[str, Any]:
    """List persisted Dreaming proposals with live expiry evaluation."""
    with _FILE_LOCK:
        state = _load_state(data_root)
        _expire_stale(state["proposals"], int(now_ms))
        return {"proposals": state["proposals"], "counts": _counts(state["proposals"]), "last_run_ms": state["last_run_ms"]}


def confirm_dream_proposal(
    radar_store: Any, derived_store: Any, clock: Any, data_root: Path, proposal_id: str, *, owner: str = "user",
) -> dict[str, Any]:
    """Explicitly confirm one pending Dreaming proposal, append intent, and re-match (no reread)."""
    now_ms = int(clock.now_ms())
    with _FILE_LOCK:
        state = _load_state(data_root)
        _expire_stale(state["proposals"], now_ms)
        entry = next((p for p in state["proposals"] if p.get("proposal_id") == proposal_id), None)
        if entry is None:
            raise KeyError(f"proposal not found: {proposal_id}")
        if entry.get("status") != "pending":
            raise ValueError(f"proposal is not pending (status={entry.get('status')})")
        prop = DreamingProposal(
            proposal_id=str(entry["proposal_id"]), target=str(entry["target"]), kind=IntentKind(str(entry["kind"])),
            proposed_value=str(entry["proposed_value"]), counterfactual_summary=str(entry["counterfactual_summary"]),
            expires_ms=int(entry["expires_ms"]), created_ms=int(entry["created_ms"]), confirmed=True,
        )
        ok, reason = validate_dreaming_proposal(prop, now_ms=now_ms, require_confirmed_to_apply=True)
        if not ok:
            if reason == "proposal expired":
                entry["status"] = "expired"
                _atomic_write_json_0600(_proposals_path(data_root), state)
            raise ValueError(reason)
        saved = radar_store.append_intent(IntentRecord(owner=owner, target=prop.target, kind=prop.kind, at_ms=now_ms, expires_ms=None, value=prop.proposed_value))
        mrep = match_observations(radar_store, derived_store, clock, owner=owner) if derived_store is not None else None
        matches_recorded = int(mrep.matches_recorded) if mrep is not None else 0
        entry.update({"status": "confirmed", "confirmed": True, "confirmed_ms": now_ms, "applied_intent_i": saved.i})
        _atomic_write_json_0600(_proposals_path(data_root), state)
        return {"confirmed": True, "proposal_id": proposal_id, "intent_i": saved.i, "matches_recorded": matches_recorded, "triggered_reread": False}


def reject_dream_proposal(data_root: Path, clock: Any, proposal_id: str, *, reason: str = "") -> dict[str, Any]:
    """Reject one pending Dreaming proposal without writing any intent."""
    now_ms = int(clock.now_ms())
    with _FILE_LOCK:
        state = _load_state(data_root)
        _expire_stale(state["proposals"], now_ms)
        entry = next((p for p in state["proposals"] if p.get("proposal_id") == proposal_id), None)
        if entry is None:
            raise KeyError(f"proposal not found: {proposal_id}")
        if entry.get("status") != "pending":
            raise ValueError(f"proposal is not pending (status={entry.get('status')})")
        entry.update({"status": "rejected", "rejected_ms": now_ms, "reject_reason": (reason or "").strip()})
        _atomic_write_json_0600(_proposals_path(data_root), state)
        return {"rejected": True, "proposal_id": proposal_id, "status": "rejected", "reason": entry["reject_reason"]}
