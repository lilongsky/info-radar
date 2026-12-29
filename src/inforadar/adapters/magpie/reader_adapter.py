"""Magpie adapters implementing BlindReader, IntentMatcher, TopicDiscovery, and CardSynthesizer ports."""

from __future__ import annotations

import hashlib
import json
import re
import threading
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from inforadar.adapters.magpie.client import MagpieClient
from inforadar.adapters.magpie.llm_ask import llm_answer_question
from inforadar.adapters.magpie.llm_digest import llm_synthesize_issue_digest
from inforadar.adapters.magpie.llm_discover import llm_discover_topics
from inforadar.adapters.magpie.llm_tasks import llm_compress_card, llm_synthesize_card
from inforadar.adapters.magpie.prompts import load_prompt
from inforadar.adapters.magpie.recorder import MagpieRecorder
from inforadar.contracts.artifact import ArtifactScope, Segment
from inforadar.contracts.coverage import CoverageSnapshot, CoverageStatus
from inforadar.contracts.evidence import Counterclaim, DisputeEntry, Statement
from inforadar.contracts.intent import IntentKind, IntentMatch, IntentRecord, WatchSpec
from inforadar.contracts.issue import Card, CardTier
from inforadar.contracts.observation import (
    AlertSignal,
    EvidenceKind,
    Fact,
    Observation,
    Provenance,
    RumorSignal,
    SpeakerRole,
    Voice,
)
from inforadar.contracts.topic import Topic, TopicIdentity
from inforadar.ports.clock import ClockPort

_NUM_UNIT_RE = re.compile(r"(\d+(?:\.\d+)?)\s*(%|GB|TB|ms|s|W|元|块|x|万x|fps|Hz|nm)?", re.I)
_SPAN_RE = re.compile(r"^(\d+):(\d+)$")
_ALERT_KWS = ("召回", "CVE", "漏洞", "停服", "跑路", "断供", "崩溃", "涨价", "下架", "bug", "recall")
_RUMOR_KWS = ("传闻", "网传", "小道", "听说", "据爆料", "未证实", "rumor", "leak")


def _as_bool(val: Any) -> bool:
    if isinstance(val, bool):
        return val
    return val.strip().lower() not in {"", "false", "0", "no", "off", "none", "null"} if isinstance(val, str) else bool(val)


def _normalize_span(raw_span: Any, seg: Segment) -> str:
    m = _SPAN_RE.match(raw_span.strip()) if isinstance(raw_span, str) else None
    if m and 0 <= (a := int(m.group(1))) <= (b := int(m.group(2))) <= len(seg.text):
        return f"{seg.span_start + a}:{seg.span_start + b}"
    return f"{seg.span_start}:{seg.span_end}"


def _default_cache_key(segment_digest: str, reader_model: str, prompt_ver: str, glossary_ver: str) -> str:
    return hashlib.sha256(f"{segment_digest}|{reader_model}|{prompt_ver}|{glossary_ver}".encode("utf-8")).hexdigest()[:32]


def _glossary_ver(glossary: Mapping[str, str]) -> str:
    return hashlib.sha256(json.dumps(dict(glossary), sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()[:12]


def _truncate_clean_sentence(text: str, limit: int) -> str:
    s = text.strip()
    if limit <= 0 or len(s) <= limit:
        return s
    window, min_pos = s[: int(limit * 1.25)], limit // 2
    for sep in ("。", "！", "？", "；"):
        if (idx := window.rfind(sep)) >= min_pos:
            return window[: idx + 1].strip()
    if (comma := window.rfind("，")) >= min_pos:
        return window[:comma].rstrip("，；。 ") + "。"
    return s[:limit].rstrip("，；、 ") + "。"


def _enum_or(enum_cls, value: Any, default):
    try:
        return enum_cls(str(value).strip().lower())
    except ValueError:
        return default

def _deterministic_observation(
    seg: Segment, glossary: Mapping[str, str], *, model: str, prompt_ver: str, g_ver: str, cache_key: str, now_ms: int
) -> Observation:
    text = seg.text.strip()
    role = _enum_or(SpeakerRole, seg.speaker_roles[0] if seg.speaker_roles else "author", SpeakerRole.AUTHOR)
    prov = Provenance.FIRSTHAND if role == SpeakerRole.AUTHOR else Provenance.SECONDHAND
    span, first = f"{seg.span_start}:{seg.span_end}", (text.splitlines()[0][:120] if text else "")
    m = _NUM_UNIT_RE.search(text)
    facts = (Fact(claim=first, subject=seg.channel or seg.source, value=m.group(1) if m else None, unit=(m.group(2) or None) if m else None, provenance=prov, speaker_role=role, span=span, quote=first),) if first else ()
    voices = (Voice(speaker_id=f"{seg.source}:{seg.channel}", speaker_role=role, position=first, rationale=text[:180], dispute="", evidence_kind=EvidenceKind.MEASUREMENT if m else EvidenceKind.ANECDOTE, provenance=prov, span=span, quote=first),) if first else ()
    lowered = text.lower()
    unknowns = [f"{t}: {d}" for t, d in glossary.items() if t in text and d and "未" in text]
    if "未写" in text or "未知" in text:
        unknowns.append("关键规格参数未在原文中写明")
    obs_id = hashlib.sha256(f"{seg.segment_id}:{cache_key}".encode("utf-8")).hexdigest()[:24]
    alert = AlertSignal(triggered=True, category="consequence", severity="high", reason=first, subject=seg.channel) if any(k.lower() in lowered for k in _ALERT_KWS) else None
    rumor = RumorSignal(is_rumor=True, claim=first, single_source=True, verification_needed="待多源实测核验") if any(k.lower() in lowered for k in _RUMOR_KWS) else None
    return Observation(obs_id=obs_id, segment_id=seg.segment_id, segment_digest=seg.digest, cache_key=cache_key, reader_model=model, prompt_ver=prompt_ver, glossary_ver=g_ver, facts=facts, voices=voices, unknowns=tuple(dict.fromkeys(unknowns)), alert=alert, rumor=rumor, created_ms=now_ms)

def _parse_cloud_observation(
    seg: Segment, item: Mapping[str, Any], *, model: str, prompt_ver: str, g_ver: str, cache_key: str, now_ms: int
) -> Observation:
    raw_facts, raw_voices = item.get("facts"), item.get("voices")
    if not (isinstance(raw_facts, list) or isinstance(raw_voices, list)):
        raise ValueError(f"Malformed cloud observation for {seg.segment_id}: missing facts/voices list")
    fact_list: list[Fact] = []
    for f in (raw_facts if isinstance(raw_facts, list) else ()):
        if not isinstance(f, Mapping):
            continue
        claim = str(f.get("claim") or f.get("statement") or f.get("text") or f.get("fact") or f.get("content") or "").strip()
        if not claim:
            continue
        subject = str(f.get("subject") or f.get("entity") or f.get("topic") or "").strip()
        fact_list.append(Fact(claim=claim, subject=subject, value=str(f["value"]) if f.get("value") is not None else None, unit=str(f["unit"]) if f.get("unit") is not None else None, setting=str(f["setting"]) if f.get("setting") is not None else None, provenance=_enum_or(Provenance, f.get("provenance"), Provenance.SECONDHAND), speaker_role=_enum_or(SpeakerRole, f.get("speaker_role"), SpeakerRole.AUTHOR), span=_normalize_span(f.get("span"), seg), quote=str(f.get("quote") or "").strip()))
    voice_list: list[Voice] = []
    for v in (raw_voices if isinstance(raw_voices, list) else ()):
        if not isinstance(v, Mapping):
            continue
        pos = str(v.get("position") or v.get("stance") or v.get("opinion") or v.get("view") or v.get("claim") or v.get("summary") or "").strip()
        if not pos:
            continue
        rat = str(v.get("rationale") or v.get("reason") or v.get("evidence") or v.get("quote") or "").strip()
        voice_list.append(Voice(speaker_id=str(v.get("speaker_id") or f"{seg.source}:{seg.channel}"), speaker_role=_enum_or(SpeakerRole, v.get("speaker_role"), SpeakerRole.AUTHOR), position=pos, rationale=rat, dispute=str(v.get("dispute") or ""), evidence_kind=_enum_or(EvidenceKind, v.get("evidence_kind"), EvidenceKind.OPINION), provenance=_enum_or(Provenance, v.get("provenance"), Provenance.SECONDHAND), setting=str(v["setting"]) if v.get("setting") is not None else None, span=_normalize_span(v.get("span"), seg), quote=str(v.get("quote") or "").strip(), canonical_origin=str(v["canonical_origin"]) if v.get("canonical_origin") is not None else None))
    ar, rr = item.get("alert"), item.get("rumor")
    alert = AlertSignal(triggered=True, category=str(ar.get("category") or ""), severity=str(ar.get("severity") or "medium"), reason=str(ar.get("reason") or ar.get("claim") or ""), subject=str(ar.get("subject") or "")) if isinstance(ar, Mapping) and _as_bool(ar.get("triggered")) else None
    ss_val = rr.get("single_source") if isinstance(rr, Mapping) else None
    rumor = RumorSignal(is_rumor=True, claim=str(rr.get("claim") or rr.get("reason") or ""), single_source=True if ss_val is None else _as_bool(ss_val), verification_needed=str(rr.get("verification_needed") or "")) if isinstance(rr, Mapping) and _as_bool(rr.get("is_rumor")) else None
    unknowns = tuple(str(u) for u in (item.get("unknowns") or ()) if str(u).strip())
    obs_id = hashlib.sha256(f"{seg.segment_id}:{cache_key}".encode("utf-8")).hexdigest()[:24]
    return Observation(obs_id=obs_id, segment_id=seg.segment_id, segment_digest=seg.digest, cache_key=cache_key, reader_model=model, prompt_ver=prompt_ver, glossary_ver=g_ver, facts=tuple(fact_list), voices=tuple(voice_list), unknowns=unknowns, alert=alert, rumor=rumor, created_ms=now_ms)


class MagpieReaderAdapter:
    """Implements BlindReaderPort, IntentMatcherPort, TopicDiscoveryPort, CardSynthesizerPort."""

    def __init__(
        self, *, client: MagpieClient | None = None, recorder: MagpieRecorder | None = None,
        clock: ClockPort | None = None, offline: bool = False, prompt_ver: str = "blind_read_v1",
        blind_read_prompt: str | None = None, cache_key_fn: Callable[[str, str, str, str], str] | None = None,
        discover_workers: int = 6,
    ) -> None:
        self._client, self._recorder, self._clock, self._offline = client, recorder, clock, offline
        self._prompt_ver = prompt_ver
        self._blind_read_prompt = blind_read_prompt or load_prompt("blind_read_v1", "Extract objective facts, voices, unknowns, alert, rumor as JSON.")
        self._cache_key_fn = cache_key_fn or _default_cache_key
        self.discover_workers = max(1, int(discover_workers))
        self.last_assignments: dict[str, str] = {}
        self._ask_state = threading.local()

    @property
    def last_ask_used_llm(self) -> bool:
        return bool(getattr(self._ask_state, "last_ask_used_llm", False))

    @last_ask_used_llm.setter
    def last_ask_used_llm(self, value: bool) -> None:
        self._ask_state.last_ask_used_llm = bool(value)

    @property
    def last_ask_effort(self) -> str:
        return str(getattr(self._ask_state, "last_ask_effort", ""))

    @last_ask_effort.setter
    def last_ask_effort(self, value: str) -> None:
        self._ask_state.last_ask_effort = str(value)

    @property
    def owns_budget(self) -> bool:
        """True when MagpieClient itself owns budget reserve/settle for cloud calls."""
        return not self._offline and self._client is not None and self._client.is_configured() and self._client._budget is not None

    def _now_ms(self) -> int:
        return self._clock.now_ms() if self._clock is not None else 0

    def read_with_effort(self, segments: Sequence[Segment], glossary: Mapping[str, str], effort: str) -> Sequence[Observation]:
        """Preference-blind read with caller-supplied objective reasoning effort."""
        return self._read_impl(segments, glossary, effort_override=effort)

    def read(self, segments: Sequence[Segment], glossary: Mapping[str, str]) -> Sequence[Observation]:
        """Preference-blind read (zero user intents/preferences; local scope never hits cloud)."""
        return self._read_impl(segments, glossary, effort_override=None)

    def _read_impl(self, segments: Sequence[Segment], glossary: Mapping[str, str], *, effort_override: str | None) -> Sequence[Observation]:
        if not segments:
            return ()
        now_ms = self._now_ms()
        model_name = self._client.model if self._client is not None else "deterministic-fallback"
        cloud_segs = [s for s in segments if s.scope != ArtifactScope.LOCAL]
        batch_effort = effort_override if effort_override is not None else ("low" if cloud_segs and (sum(len(s.text) for s in cloud_segs) >= 8000 or max(len(s.text) for s in cloud_segs) >= 2400) else "none")
        eff_effort = self._client.resolve_effort(batch_effort) if self._client is not None else "none"
        prompt_hash = hashlib.sha256(f"{self._blind_read_prompt}|{eff_effort}".encode("utf-8")).hexdigest()[:8]
        cache_prompt_ver = f"{self._prompt_ver}:{prompt_hash}"
        g_ver = _glossary_ver(glossary)
        cloud_results: dict[str, Mapping[str, Any]] = {}

        if cloud_segs and not self._offline:
            req = {"segment_ids": [s.segment_id for s in cloud_segs], "glossary": dict(glossary)}
            if self._recorder is not None and self._recorder.mode == "replay":
                resp = self._recorder.get_or_record(stage="blind_read", model=model_name, payload=req)
                for item in resp.get("observations") or []:
                    if isinstance(item, Mapping) and "segment_id" in item:
                        cloud_results[str(item["segment_id"])] = item
            elif self._client is not None and self._client.is_configured():
                if self._recorder is not None and self._recorder.mode == "record":
                    resp = self._recorder.get_or_record(
                        stage="blind_read", model=model_name, payload=req,
                        live_fn=lambda: {"observations": self._client.complete_segment_batch(self._blind_read_prompt, cloud_segs, glossary, reasoning_effort=eff_effort)},
                    )
                    raw_items = resp.get("observations") or []
                else:
                    raw_items = self._client.complete_segment_batch(self._blind_read_prompt, cloud_segs, glossary, reasoning_effort=eff_effort)
                for item in raw_items:
                    if isinstance(item, Mapping) and "segment_id" in item:
                        cloud_results[str(item["segment_id"])] = item

        out: list[Observation] = []
        for seg in segments:
            in_cloud = seg.scope != ArtifactScope.LOCAL and seg.segment_id in cloud_results
            eff_model = model_name if in_cloud else ("local-deterministic" if seg.scope == ArtifactScope.LOCAL else "deterministic-fallback")
            ckey = self._cache_key_fn(seg.digest, eff_model, cache_prompt_ver, g_ver)
            if in_cloud:
                out.append(_parse_cloud_observation(seg, cloud_results[seg.segment_id], model=eff_model, prompt_ver=self._prompt_ver, g_ver=g_ver, cache_key=ckey, now_ms=now_ms))
            else:
                out.append(_deterministic_observation(seg, glossary, model=eff_model, prompt_ver=self._prompt_ver, g_ver=g_ver, cache_key=ckey, now_ms=now_ms))
        return tuple(out)

    def match(self, observation: Observation, intents: Sequence[IntentRecord], watches: Sequence[WatchSpec]) -> Sequence[IntentMatch]:
        """Match an Observation against active user intents and watches without hallucination."""
        now_ms = self._now_ms()
        corpus = " ".join([f.claim + " " + f.quote for f in observation.facts] + [v.position + " " + v.rationale for v in observation.voices]).lower()
        matches: list[IntentMatch] = []
        for intent in intents:
            if not intent.value:
                continue
            terms = [t.strip().lower() for t in re.split(r"[\s,;|]+", intent.value) if t.strip()]
            hit = tuple(t for t in terms if t in corpus)
            matches.append(IntentMatch(match_id=hashlib.sha256(f"{observation.obs_id}:{intent.target}".encode()).hexdigest()[:20], segment_id=observation.segment_id, obs_id=observation.obs_id, intent_i=intent.i, target=intent.target, kind=intent.kind, matched=bool(hit), score=min(1.0, len(hit) / max(1, len(terms))), matched_terms=hit, rationale="term match" if hit else "no match", created_ms=now_ms))
        for watch in watches:
            if watch.expires_ms <= now_ms or any(b.lower() in corpus for b in watch.forbidden_terms):
                continue
            hit_req = tuple(t for t in watch.required_terms if t.lower() in corpus)
            unk = tuple(sp for sp in watch.required_specs if sp.lower() not in corpus)
            matched = len(hit_req) == len(watch.required_terms) and not unk
            matches.append(IntentMatch(match_id=hashlib.sha256(f"{observation.obs_id}:w:{watch.target}".encode()).hexdigest()[:20], segment_id=observation.segment_id, obs_id=observation.obs_id, intent_i=None, target=watch.target, kind=IntentKind.WATCH, matched=matched, score=1.0 if matched else (0.4 if hit_req else 0.0), matched_terms=hit_req, unknown_specs=unk, rationale="qualified" if matched else f"missing specs: {','.join(unk) or 'terms'}", created_ms=now_ms))
        return tuple(matches)

    def discover(self, observations: Sequence[Observation], existing_topics: Sequence[Topic]) -> Sequence[Topic]:
        """Propose 5-tuple open-world Topics via Magpie LLM or deterministic fallback."""
        now_ms = self._now_ms()
        self.last_assignments = {}
        if self._client is not None and self._client.is_configured() and not self._offline and observations:
            llm_topics, assignments = llm_discover_topics(self._client, observations, existing_topics, now_ms, max_workers=self.discover_workers)
            if llm_topics or assignments:
                self.last_assignments = assignments
                return llm_topics
        known = {t.subject.lower() for t in existing_topics}
        created: dict[str, Topic] = {}
        for obs in observations:
            subject = obs.facts[0].subject.strip() if obs.facts and obs.facts[0].subject.strip() else "general"
            key = subject.lower()
            if key in known or key in created:
                continue
            claim = obs.facts[0].claim[:60] if obs.facts else (obs.voices[0].position[:60] if obs.voices else subject)
            tid = "t-" + hashlib.sha256(f"{subject}:{claim}".encode("utf-8")).hexdigest()[:12]
            created[key] = Topic(
                tid=tid, subject=subject, episode="initial", opened_ms=now_ms,
                identity=TopicIdentity(subject=subject, event=claim, version="", phase="initial", central_question=f"关于 {subject} 的核心事实与多方依据为何？"),
            )
        return tuple(created.values())

    def synthesize(
        self, topic: Topic, observations: Sequence[Observation], disputes: Sequence[DisputeEntry],
        required_counterclaims: Sequence[Counterclaim], coverage: CoverageSnapshot,
        target_tier: CardTier, target_chars: int, *,
        valid_artifact_as: set[int] | None = None, effort: str | None = None,
        seg_meta_by_id: Mapping[str, Mapping[str, Any]] | None = None,
        canonical_texts_by_a: Mapping[int, str] | None = None,
    ) -> Card:
        """Synthesize a Card via Magpie LLM (or deterministic fallback) preserving counterclaims."""
        if self._client is not None and self._client.is_configured() and not self._offline:
            card = llm_synthesize_card(
                self._client, topic, observations, disputes, required_counterclaims,
                coverage, target_tier, target_chars, effort=effort, valid_artifact_as=valid_artifact_as,
                seg_meta_by_id=seg_meta_by_id, canonical_texts_by_a=canonical_texts_by_a,
            )
            if card is not None:
                return card
        statements: list[Statement] = []
        parts: list[str] = []
        for idx, obs in enumerate(observations[:4]):
            if obs.facts:
                parts.append(obs.facts[0].claim)
                statements.append(Statement(sid=f"s-{idx + 1}", text=obs.facts[0].claim))
        for idx, cc in enumerate(required_counterclaims):
            txt = f"少数派依据（{cc.supporter_count} 人 vs {cc.majority_count} 人）：{cc.position}（{cc.rationale}）"
            parts.append(txt)
            statements.append(Statement(sid=f"s-cc-{idx + 1}", text=txt, represents_counterclaim_id=cc.id, citations=cc.citations))
        headcount = f"{required_counterclaims[0].majority_count} 人 vs {required_counterclaims[0].supporter_count} 人" if required_counterclaims else ""
        cov_note = coverage.receipt_line or ("部分来源本期数据采集不全" if coverage.overall_status != CoverageStatus.COMPLETE else "")
        summary = _truncate_clean_sentence("；".join(p for p in parts if p), max(target_chars, 120))
        if cov_note and cov_note not in summary:
            summary = f"{summary}（{cov_note}）" if summary else cov_note
        unknowns = tuple(dict.fromkeys(u for obs in observations for u in obs.unknowns))
        return Card(card_id=f"card-{topic.tid}", tid=topic.tid, tier=target_tier, title=topic.subject, summary=summary, statements=tuple(statements), disputes=tuple(disputes), required_counterclaims=tuple(required_counterclaims), headcount_contrast=headcount, community_perspectives=tuple(d.dispute for d in disputes), unknowns=unknowns, coverage_note=cov_note, char_count=len(summary))

    def compress(self, card: Card, target_chars: int) -> Card:
        """Compress summary once while preserving counterclaims, headcounts, and numbers."""
        if len(card.summary) <= target_chars:
            return card
        if self._client is not None and self._client.is_configured() and not self._offline and (compressed := llm_compress_card(self._client, card, target_chars)) is not None:
            return compressed
        trimmed = _truncate_clean_sentence(card.summary, target_chars)
        return card.model_copy(update={"summary": trimmed, "char_count": len(trimmed)})

    def answer_question_with_effort(self, question: str, evidence_cards: Sequence[Card], evidence_observations: Sequence[Observation], *, effort: str = "low", evidence_snippets: Sequence[Mapping[str, Any]] = ()) -> str:
        """Answer a user query via real LLM (when configured/non-local) or deterministic fallback."""
        self.last_ask_used_llm, self.last_ask_effort = False, ""
        if self._client is not None and self._client.is_configured() and not self._offline and (evidence_cards or evidence_observations or evidence_snippets):
            llm_ans = llm_answer_question(self._client, question, evidence_cards, evidence_observations, effort=effort, evidence_snippets=evidence_snippets)
            if llm_ans:
                self.last_ask_used_llm = True
                self.last_ask_effort = self._client.resolve_effort(effort)
                return llm_ans
        lines = [f"问题：{question}"]
        lines.extend(f"- [{c.title}] {c.summary}" for c in evidence_cards[:3])
        for obs in evidence_observations[:3]:
            if obs.facts:
                lines.append(f"- 事实依据：{obs.facts[0].claim}")
            if obs.unknowns:
                lines.append(f"- 未写明/待确认：{'; '.join(obs.unknowns)}")
        return "\n".join(lines)

    def answer_question(self, question: str, evidence_cards: Sequence[Card], evidence_observations: Sequence[Observation]) -> str:
        """Answer a user query grounded strictly in supplied cards and observations."""
        return self.answer_question_with_effort(question, evidence_cards, evidence_observations, effort="low")

    def synthesize_issue_digest(self, cards: Sequence[Card], slot_label: str, coverage: CoverageSnapshot) -> str | None:
        """Synthesize concise bullet overview for an issue digest (None when offline/unconfigured)."""
        if self._client is None or not self._client.is_configured() or self._offline:
            return None
        return llm_synthesize_issue_digest(self._client, cards, slot_label, coverage)
