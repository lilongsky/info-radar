"""Usecase: manual Deep Probe (深挖) for published issue cards with Gate 5 privacy isolation."""

from __future__ import annotations

import hashlib
import json
import os
import secrets
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import Any

from inforadar.contracts.artifact import ArtifactScope, Segment, StorageTier
from inforadar.contracts.evidence import EvidenceCitation
from inforadar.contracts.issue import Card
from inforadar.contracts.observation import Observation
from inforadar.domain.tokenizer import tokenize_query
from inforadar.ports.clock import ClockPort
from inforadar.ports.reader import CardSynthesizerPort
from inforadar.ports.search import HybridSearchPort
from inforadar.ports.store import DerivedStorePort, RadarStorePort

_PROBES_SUBDIR = "probes"
_PROMPT_ECHO_PREFIXES = ("请对以下卡片", "请根据", "【待核实主题】", "问题：请对以下卡片", "问题：请根据")


def _probe_key(issue_id: str, card_id: str) -> str:
    return hashlib.sha256(f"{issue_id}\0{card_id}".encode("utf-8")).hexdigest()[:24]

def _probes_dir(data_root: Path | str) -> Path:
    return Path(data_root).resolve() / _PROBES_SUBDIR

def _is_local_marker_obs(obs: Observation) -> bool:
    return obs.reader_model.startswith("local-") or "local_scope_cloud_blocked" in obs.unknowns

def _iter_card_citations(card: Card) -> Iterator[EvidenceCitation]:
    for stmt in card.statements:
        yield from stmt.citations
    for cc in card.required_counterclaims:
        yield from cc.citations
    for dispute in card.disputes:
        for cc in dispute.counterclaims:
            yield from cc.citations

def _is_card_local_only(
    card: Card, topic_pairs: Sequence[tuple[Segment, Observation]], radar_store: RadarStorePort,
) -> bool:
    if card.card_id.startswith("card-local-") or card.tid.startswith("top-local-") or "local_scope_cloud_blocked" in card.unknowns:
        return True
    for cit in _iter_card_citations(card):
        art = radar_store.get_artifact(cit.a) if cit.a is not None else None
        if art is not None and art.scope == ArtifactScope.LOCAL:
            return True
    for seg, obs in topic_pairs:
        if seg.scope == ArtifactScope.LOCAL or _is_local_marker_obs(obs):
            return True
        art = radar_store.get_artifact(seg.artifact_a) if seg.artifact_a is not None else None
        if art is not None and art.scope == ArtifactScope.LOCAL:
            return True
    return False

def _is_prompt_echo(text: str) -> bool:
    stripped = text.lstrip()
    return any(stripped.startswith(prefix) for prefix in _PROMPT_ECHO_PREFIXES)

def _hit_dict(
    kind: str, ref_id: str, source: str, channel: str, snippet: str,
    artifact_a: int | None, issue_id: str | None, card_id: str | None, scope: str,
) -> dict[str, Any]:
    return {
        "kind": kind, "ref_id": ref_id, "source": source, "channel": channel,
        "snippet": snippet[:280], "artifact_a": artifact_a,
        "issue_id": issue_id, "card_id": card_id, "scope": scope,
    }

def _collect_local_hits(
    card: Card, issue_id: str, topic_pairs: Sequence[tuple[Segment, Observation]],
    radar_store: RadarStorePort, derived_store: DerivedStorePort,
    hybrid_search: HybridSearchPort | None, *, allow_local_scope: bool, now_ms: int,
) -> list[dict[str, Any]]:
    hits: list[dict[str, Any]] = []
    seen_refs: set[str] = set()
    for seg, obs in topic_pairs:
        art = radar_store.get_artifact(seg.artifact_a) if seg.artifact_a is not None else None
        if art is not None and art.storage == StorageTier.STUB:
            continue
        is_local = (
            seg.scope == ArtifactScope.LOCAL
            or (art is not None and art.scope == ArtifactScope.LOCAL)
            or _is_local_marker_obs(obs)
        )
        if not allow_local_scope and is_local:
            continue
        scope_val = ArtifactScope.LOCAL.value if is_local else (art.scope.value if art is not None else seg.scope.value)
        ref = f"artifact:{seg.artifact_a}" if seg.artifact_a is not None else f"segment:{seg.segment_id}"
        if ref not in seen_refs:
            seen_refs.add(ref)
            snip = obs.facts[0].claim if obs.facts else seg.text
            hits.append(_hit_dict("topic_segment", ref, seg.source, seg.channel, snip, seg.artifact_a, issue_id, card.card_id, scope_val))

    # Gate 5 (#4): never invoke hybrid_search (which may call remote Ollama embeddings) for local_only cards.
    ranked: list[tuple[int, float]] = []
    if allow_local_scope:
        search_fts_fn = getattr(derived_store, "search_fts", None)
        tokenized = tokenize_query(card.title)
        if callable(search_fts_fn) and tokenized:
            try:
                ranked = [(int(art_a), float(score)) for _doc_id, art_a, score in search_fts_fn(tokenized, limit=12)]
            except Exception:
                ranked = []
    elif hybrid_search is not None:
        try:
            ranked = [(int(art_a), float(score)) for art_a, score in hybrid_search.search(card.title, limit=12, now_ms=now_ms)]
        except Exception:
            ranked = []

    for artifact_a, _score in ranked:
        art = radar_store.get_artifact(artifact_a)
        if art is None or art.storage == StorageTier.STUB:
            continue
        if not allow_local_scope and art.scope == ArtifactScope.LOCAL:
            continue
        ref = f"artifact:{art.a}"
        if ref in seen_refs:
            continue
        segs = list(derived_store.get_segments_for_artifact(artifact_a))
        if not allow_local_scope and segs:
            safe_segs = [s for s in segs if s.scope != ArtifactScope.LOCAL]
            if not safe_segs:
                continue
            snip = safe_segs[0].text
        else:
            snip = segs[0].text if segs else (art.body.text if art.body else "")
        seen_refs.add(ref)
        hits.append(_hit_dict("artifact", ref, art.source, art.channel, snip, art.a, issue_id, card.card_id, art.scope.value))
    return hits[:16]

def _build_probe_prompt(card: Card) -> str:
    return (
        f"请对以下卡片进行深度核实（深挖）：「{card.title}」\n原摘要：{card.summary[:400]}\n"
        "请严格基于提供的本地归档证据与公开网页搜索结果，按以下结构输出简明中文报告：\n"
        "1. 核实结论：哪些关键事实已被证实、证伪或仍缺乏证据\n"
        "2. 补充事实：归档或外部来源新增的重要时间线、数据与背景\n"
        "3. 来源分歧：不同信源或观点间的差异（如有）\n"
        "4. 待核实缺口：仍未确认、需后续追踪的关键问题"
    )

def _hit_tag(h: dict[str, Any]) -> str:
    return f"{h['source']}/{h['channel']}" if h["channel"] else h["source"]

def _deterministic_summary(
    card: Card, local_hits: Sequence[dict[str, Any]], web_sources: Sequence[dict[str, str]], *, local_only: bool,
) -> str:
    if local_only:
        lines = [
            "本地深挖已完成（受隐私边界保护，未联网、未调用云端模型）。",
            f"- 核实结论：仅基于本地归档整理「{card.title}」，命中 {len(local_hits)} 条本地相关记录。",
        ]
        lines.extend(f"- 补充线索：[{_hit_tag(h)}] {h['snippet'][:120]}" for h in local_hits[:4])
        lines.append("- 待核实缺口：该条目包含 local 范围内容，未进行公开网页交叉核实。")
        return "\n".join(lines)
    lines = [f"核实结论：围绕「{card.title}」检索到 {len(web_sources)} 条公开网页来源与 {len(local_hits)} 条归档记录。"]
    if web_sources:
        lines.append("补充事实（公开网页）：")
        lines.extend(f"- [{s['provider']}] {s['title']}：{s['snippet'][:120]}" for s in web_sources[:4])
    if local_hits:
        lines.append("归档线索：")
        lines.extend(f"- [{_hit_tag(h)}] {h['snippet'][:120]}" for h in local_hits[:4])
    lines.append("来源分歧与待核实缺口：当前为确定性汇总（未启用 LLM 研判），请结合原始链接与归档片段交叉核对。")
    return "\n".join(lines)

def _persist_probe(data_root: Path | str, record: dict[str, Any]) -> None:
    target_dir = _probes_dir(data_root)
    target_dir.mkdir(parents=True, exist_ok=True)
    key = _probe_key(record["issue_id"], record["card_id"])
    final_path = target_dir / f"{key}.json"
    tmp_path = target_dir / f".{key}.{secrets.token_hex(6)}.tmp"
    payload = json.dumps(record, ensure_ascii=False, indent=2).encode("utf-8")
    fd = os.open(str(tmp_path), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        try:
            view, written = memoryview(payload), 0
            while written < len(view):
                written += os.write(fd, view[written:])
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(tmp_path, final_path)
    except Exception:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise

def load_issue_probes(data_root: Path | str, issue_id: str) -> dict[str, dict[str, Any]]:
    """Load persisted probe JSON records for an issue safely, ignoring corrupt files."""
    target_dir = _probes_dir(data_root)
    if not target_dir.is_dir():
        return {}
    out: dict[str, dict[str, Any]] = {}
    for entry in sorted(target_dir.iterdir()):
        if entry.name.startswith(".") or entry.suffix != ".json" or entry.is_symlink():
            continue
        try:
            if entry.resolve().parent != target_dir:
                continue
            data = json.loads(entry.read_text(encoding="utf-8"))
        except (OSError, ValueError, TypeError):
            continue
        if isinstance(data, dict) and data.get("issue_id") == issue_id and isinstance(data.get("card_id"), str) and data["card_id"]:
            out[data["card_id"]] = data
    return out

def probe_issue_card(
    issue_id: str, card_id: str, *,
    radar_store: RadarStorePort, derived_store: DerivedStorePort,
    hybrid_search: HybridSearchPort | None, synthesizer: CardSynthesizerPort | None,
    web_search: Any | None, clock: ClockPort, data_root: Path | str,
) -> dict[str, Any]:
    """Run Deep Probe (深挖) on a single card with strict Gate 5 local-scope isolation."""
    issue = radar_store.get_issue(issue_id)
    if issue is None:
        raise KeyError(f"Issue not found: {issue_id}")
    card = next((c for c in issue.cards if c.card_id == card_id), None)
    if card is None:
        raise KeyError(f"Card not found: {card_id} in {issue_id}")

    probed_ms = int(clock.now_ms())
    topic_pairs = list(derived_store.get_topic_observations(card.tid))
    local_only = _is_card_local_only(card, topic_pairs, radar_store)
    local_hits = _collect_local_hits(
        card, issue_id, topic_pairs, radar_store, derived_store, hybrid_search,
        allow_local_scope=local_only, now_ms=probed_ms,
    )

    web_sources: list[dict[str, str]] = []
    used_llm = False
    effort_used = "local_only" if local_only else "deterministic"
    summary = ""

    if not local_only:
        if web_search is not None and callable(getattr(web_search, "search", None)):
            try:
                raw_web = web_search.search([card.title], limit=6)
                web_sources = [
                    {k: str(item.get(k) or "") for k in ("title", "url", "snippet", "provider")}
                    for item in raw_web if isinstance(item, dict) and item.get("url")
                ]
            except Exception:
                web_sources = []
        if synthesizer is not None and (web_sources or local_hits or topic_pairs):
            cloud_obs = [
                obs for seg, obs in topic_pairs
                if seg.scope != ArtifactScope.LOCAL and not _is_local_marker_obs(obs)
                and (seg.artifact_a is None or (art := radar_store.get_artifact(seg.artifact_a)) is None or art.scope != ArtifactScope.LOCAL)
            ][:12]
            snippets: list[dict[str, Any]] = [
                {
                    "kind": "web_source", "ref_id": f"web:{s['provider']}:{idx}",
                    "artifact_a": None, "issue_id": None, "card_id": None,
                    "source": s["provider"], "channel": s["url"], "scope": "public",
                    "posted_ms": None, "snippet": f"{s['title']}｜{s['snippet']} ({s['url']})",
                }
                for idx, s in enumerate(web_sources, start=1)
            ]
            snippets.extend({**h, "posted_ms": None} for h in local_hits[:10] if h["scope"] != ArtifactScope.LOCAL.value)
            try:
                synth_fn = getattr(synthesizer, "answer_question_with_effort", None)
                if callable(synth_fn):
                    text = synth_fn(_build_probe_prompt(card), [card], cloud_obs, effort="high", evidence_snippets=snippets)
                    llm_ok = bool(getattr(synthesizer, "last_ask_used_llm", False))
                    if llm_ok and isinstance(text, str) and text.strip() and not _is_prompt_echo(text):
                        summary, used_llm = text.strip(), True
                        effort_used = str(getattr(synthesizer, "last_ask_effort", "") or "high")
                else:
                    text = synthesizer.answer_question(_build_probe_prompt(card), [card], cloud_obs)
                    if isinstance(text, str) and text.strip() and not _is_prompt_echo(text):
                        summary, used_llm, effort_used = text.strip(), True, "default"
            except Exception:
                summary, used_llm = "", False

    if not summary:
        summary = _deterministic_summary(card, local_hits, web_sources, local_only=local_only)

    web_verified = bool(web_sources) and used_llm
    verdict = "web_verified" if web_verified else ("web_retrieved" if web_sources else ("local_only" if local_only else "archive_expanded"))
    record: dict[str, Any] = {
        "issue_id": issue_id, "card_id": card_id, "tid": card.tid, "title": card.title,
        "trigger": "manual", "probed_ms": probed_ms, "summary": summary, "verdict": verdict,
        "local_only": local_only, "web_verified": web_verified,
        "web_count": len(web_sources), "local_count": len(local_hits),
        "effort_used": effort_used, "used_llm": used_llm,
        "web_sources": web_sources, "local_hits": local_hits,
    }
    _persist_probe(data_root, record)
    return record
