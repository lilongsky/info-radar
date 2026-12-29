"""2-pass parallel LLM Topic Discovery helper using discover_topic_v1 via MagpieClient."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import httpx

from inforadar.adapters.magpie.client import (
    LocalScopeCloudLeakError,
    MagpieBudgetError,
    MagpieClient,
    MagpieQuarantinedError,
    MagpieTruncationError,
)
from inforadar.adapters.magpie.concurrency import MagpieTransientError
from inforadar.adapters.magpie.prompts import load_prompt
from inforadar.contracts.observation import Observation
from inforadar.contracts.topic import Topic, TopicIdentity

_RECOVERABLE_ERRORS = (
    MagpieBudgetError,
    MagpieQuarantinedError,
    MagpieTransientError,
    MagpieTruncationError,
    httpx.HTTPError,
    ValueError,
    KeyError,
    json.JSONDecodeError,
)
_PLACEHOLDER_SUBJECTS = frozenset({"未命名议题", "待定性观察", "待定性观察汇总", "general", "未知", "其他"})
_CONSOLIDATE_THRESHOLD = 8
_CONSOLIDATE_CHUNK_SIZE = 80
_CONSOLIDATE_PROMPT = (
    "You merge duplicate newly-proposed topics covering the same underlying event or entity. "
    "Return JSON only: {\"merges\": [{\"from_tid\": \"<new_tid>\", \"into_tid\": \"<canonical_tid>\"}]}. "
    "Only merge genuine duplicates; preserve distinct topics and never create cycles."
)


def _safe_str(val: Any, default: str = "") -> str:
    return val.strip() if isinstance(val, str) and val.strip() else default


def _norm_subject(subject: str) -> str:
    return re.sub(r"[\s\-_/.,:;!?，。！？、：；（）【】]+", "", subject).lower()


def _build_tid(subject: str, event: str, phase: str, now_ms: int) -> str:
    norm = _norm_subject(f"{subject}|{event}|{phase}")
    digest = hashlib.sha256(f"{norm}|{now_ms}".encode("utf-8")).hexdigest()[:12]
    return f"t-{digest}"


def _condense_observation(obs: Observation) -> dict[str, Any]:
    comms: list[str] = []
    for v in obs.voices:
        if v.speaker_id and v.speaker_id not in comms:
            comms.append(v.speaker_id[:48])
    return {
        "obs_id": obs.obs_id,
        "communities": comms[:2],
        "facts": [
            {
                "subject": f.subject[:40],
                "claim": f.claim[:120],
                "value": f.value,
                "unit": f.unit,
                "provenance": f.provenance.value,
            }
            for f in obs.facts[:3]
        ],
        "voices": [
            {
                "role": v.speaker_role.value,
                "position": v.position[:100],
                "dispute": v.dispute[:80],
                "evidence_kind": v.evidence_kind.value,
            }
            for v in obs.voices[:2]
        ],
        "alert": obs.alert.reason[:80] if obs.alert and obs.alert.triggered else "",
        "rumor": obs.rumor.claim[:80] if obs.rumor and obs.rumor.is_rumor else "",
    }


def _topic_entry(t: Topic) -> dict[str, str]:
    return {
        "tid": t.tid,
        "subject": t.subject[:48],
        "event": (t.identity.event if t.identity else t.episode)[:64],
        "central_question": (t.identity.central_question if t.identity else "")[:96],
    }


def _is_local_obs(obs: Observation) -> bool:
    return obs.reader_model.startswith("local-") or "local_scope_cloud_blocked" in obs.unknowns


def _dedup_key(subject: str, version: str, event: str) -> tuple[str, str, str]:
    return (_norm_subject(subject), _norm_subject(version), _norm_subject(event)[:24])


def _parse_shard_response(
    resp: Mapping[str, Any],
    batch_ids: set[str],
    known_tids: set[str],
    now_ms: int,
) -> tuple[dict[str, Topic], dict[str, str]]:
    """Parse one discovery shard response into local proposed topics and assignments."""
    local_topics: dict[str, Topic] = {}
    local_by_subj: dict[str, str] = {}
    local_assign: dict[str, str] = {}
    raw_list = resp.get("assignments")
    if not isinstance(raw_list, list):
        return local_topics, local_assign

    for entry in raw_list:
        if not isinstance(entry, Mapping):
            continue
        obs_id = _safe_str(entry.get("obs_id"))
        if not obs_id or obs_id not in batch_ids:
            continue
        target_tid = _safe_str(entry.get("tid"))
        create_new = bool(entry.get("create_new", False))
        if not create_new and target_tid and (target_tid in known_tids or target_tid in local_topics):
            local_assign[obs_id] = target_tid
            continue
        ident_raw = entry.get("identity") if isinstance(entry.get("identity"), Mapping) else {}
        subject = _safe_str(ident_raw.get("subject"))[:48]
        event = _safe_str(ident_raw.get("event"))[:64] or "最新进展"
        version = _safe_str(ident_raw.get("version"))[:24]
        phase = _safe_str(ident_raw.get("phase"))[:24] or "initial"
        cq = (
            _safe_str(ident_raw.get("central_question"))[:120]
            or f"关于 {subject or event} 的核心事实与多方依据为何？"
        )
        if not subject or subject.lower() in _PLACEHOLDER_SUBJECTS or subject.startswith("待定性观察"):
            continue
        subj_key = _dedup_key(subject, version, event)
        if subj_key in local_by_subj:
            local_assign[obs_id] = local_by_subj[subj_key]
            continue
        tid = _build_tid(subject, event, phase, now_ms)
        if tid not in known_tids and tid not in local_topics:
            local_topics[tid] = Topic(
                tid=tid,
                subject=subject,
                episode=phase,
                opened_ms=now_ms,
                identity=TopicIdentity(
                    subject=subject,
                    event=event,
                    version=version,
                    phase=phase,
                    central_question=cq,
                ),
            )
        local_by_subj[subj_key] = tid
        local_assign[obs_id] = tid
    return local_topics, local_assign


def _resolve_merges_cycle_safe(
    raw_merges: Any,
    new_topics: Mapping[str, Topic],
    known_tids: set[str],
) -> dict[str, str]:
    """Build a 1-hop, cycle-free remap dict {from_tid: canonical_tid} guarding unknown tids."""
    if not isinstance(raw_merges, list):
        return {}
    valid_targets = known_tids | set(new_topics.keys())
    resolved: dict[str, str] = {}
    into_tids: set[str] = set()
    for item in raw_merges:
        if not isinstance(item, Mapping):
            continue
        src = _safe_str(item.get("from_tid"))
        dst = _safe_str(item.get("into_tid"))
        if not src or not dst or src == dst:
            continue
        if src not in new_topics or dst not in valid_targets:
            continue
        # Strictly 1-hop merges: reject cycles and unanchored A->B->C chains.
        if src in resolved or src in into_tids or dst in resolved:
            continue
        resolved[src] = dst
        into_tids.add(dst)
    return resolved


def _run_shard(
    client: MagpieClient,
    system_prompt: str,
    catalog: list[dict[str, str]],
    batch: Sequence[Observation],
    known_tids: set[str],
    now_ms: int,
) -> tuple[dict[str, Topic], dict[str, str]]:
    payload = {
        "existing_topics": catalog,
        "observations": [_condense_observation(o) for o in batch],
    }
    batch_hash = hashlib.sha256(",".join(sorted(o.obs_id for o in batch)).encode("utf-8")).hexdigest()[:12]
    try:
        resp = client.complete_json(
            system_prompt,
            payload,
            quarantine_key=f"discover:{batch_hash}",
            max_tokens=16384,
            reasoning_effort=client.resolve_effort("none"),
        )
    except LocalScopeCloudLeakError:
        raise
    except _RECOVERABLE_ERRORS:
        return {}, {}
    return _parse_shard_response(resp, {o.obs_id for o in batch}, known_tids, now_ms)


def _run_consolidation_chunk(
    client: MagpieClient, catalog: list[dict[str, str]], chunk_topics: dict[str, Topic],
    known_tids: set[str], quarantine_key: str, *, max_tokens: int = 4096,
) -> dict[str, str]:
    cons_payload = {"existing_topics": catalog[:60], "proposed_topics": [_topic_entry(t) for t in chunk_topics.values()]}
    try:
        cons_resp = client.complete_json(
            _CONSOLIDATE_PROMPT, cons_payload, quarantine_key=quarantine_key,
            max_tokens=max_tokens, reasoning_effort=client.resolve_effort("high"),
        )
    except LocalScopeCloudLeakError:
        raise
    except _RECOVERABLE_ERRORS:
        return {}
    return _resolve_merges_cycle_safe(cons_resp.get("merges"), chunk_topics, known_tids)


def _apply_merge_map(merge_map: Mapping[str, str], new_topics: dict[str, Topic], assignments: dict[str, str]) -> dict[str, str]:
    if not merge_map:
        return assignments
    remapped = {obs_id: merge_map.get(tid, tid) for obs_id, tid in assignments.items()}
    for merged_tid in merge_map:
        new_topics.pop(merged_tid, None)
    return remapped


def llm_discover_topics(
    client: MagpieClient,
    observations: Sequence[Observation],
    existing_topics: Sequence[Topic],
    now_ms: int,
    *,
    batch_size: int = 15,
    max_workers: int = 6,
    consolidate_threshold: int = _CONSOLIDATE_THRESHOLD,
) -> tuple[tuple[Topic, ...], dict[str, str]]:
    """Assign observations to existing or new 5-tuple Topics (2-pass parallel when multi-shard)."""
    cloud_obs = [
        o
        for o in observations
        if not _is_local_obs(o)
        and (o.facts or o.voices or (o.alert and o.alert.triggered) or (o.rumor and o.rumor.is_rumor))
    ]
    if not cloud_obs:
        return (), {}

    system_prompt = load_prompt(
        "discover_topic_v1",
        "Assign observations to existing or new 5-tuple Topics as JSON {'assignments': [...]}.",
    )
    eff_batch = max(1, int(batch_size))
    known_topics: dict[str, Topic] = {t.tid: t for t in existing_topics}
    known_tids = set(known_topics.keys())
    # existing_topics arrives newest-first (opened_ms DESC); take the newest 100.
    catalog = [_topic_entry(t) for t in list(known_topics.values())[:100]]

    if len(cloud_obs) <= eff_batch:
        new_topics, assignments = _run_shard(client, system_prompt, catalog, cloud_obs, known_tids, now_ms)
        return tuple(new_topics.values()), assignments

    shards = [cloud_obs[i : i + eff_batch] for i in range(0, len(cloud_obs), eff_batch)]
    workers = max(1, min(int(max_workers), len(shards)))
    if workers == 1:
        shard_results = [_run_shard(client, system_prompt, catalog, shard, known_tids, now_ms) for shard in shards]
    else:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futs = [pool.submit(_run_shard, client, system_prompt, catalog, shard, known_tids, now_ms) for shard in shards]
            shard_results = [f.result() for f in futs]

    # Pass 2a: Deterministic (subject, version, event[:24]) dedup across shards.
    new_topics: dict[str, Topic] = {}
    new_by_key: dict[tuple[str, str, str], str] = {}
    tid_remap: dict[str, str] = {}
    assignments: dict[str, str] = {}

    for s_topics, s_assign in shard_results:
        for tid, topic in s_topics.items():
            ident = topic.identity
            dkey = _dedup_key(topic.subject, ident.version if ident else "", ident.event if ident else topic.episode)
            if dkey in new_by_key:
                tid_remap[tid] = new_by_key[dkey]
            elif tid not in known_tids and tid not in new_topics:
                new_topics[tid] = topic
                new_by_key[dkey] = tid
        for obs_id, target_tid in s_assign.items():
            canonical = tid_remap.get(target_tid, target_tid)
            if canonical in known_tids or canonical in new_topics:
                assignments[obs_id] = canonical

    # Pass 2b: Cross-shard semantic consolidation (effort="high", chunked at 80).
    eff_threshold = max(1, int(consolidate_threshold))
    if len(new_topics) > eff_threshold:
        items = list(new_topics.items())
        if len(items) <= _CONSOLIDATE_CHUNK_SIZE:
            mm = _run_consolidation_chunk(client, catalog, new_topics, known_tids, "discover:consolidate")
            assignments = _apply_merge_map(mm, new_topics, assignments)
        else:
            chunks = [dict(items[i : i + _CONSOLIDATE_CHUNK_SIZE]) for i in range(0, len(items), _CONSOLIDATE_CHUNK_SIZE)]
            c_workers = max(1, min(int(max_workers), len(chunks)))
            if c_workers == 1:
                chunk_maps = [_run_consolidation_chunk(client, catalog, ch, known_tids, f"discover:cons:{i}") for i, ch in enumerate(chunks)]
            else:
                with ThreadPoolExecutor(max_workers=c_workers) as pool:
                    futs = [pool.submit(_run_consolidation_chunk, client, catalog, ch, known_tids, f"discover:cons:{i}") for i, ch in enumerate(chunks)]
                    chunk_maps = [f.result() for f in futs]
            for mm in chunk_maps:
                assignments = _apply_merge_map(mm, new_topics, assignments)
            if len(new_topics) > eff_threshold:
                final_tok = 8192 if len(new_topics) > _CONSOLIDATE_CHUNK_SIZE else 4096
                final_map = _run_consolidation_chunk(client, catalog, new_topics, known_tids, "discover:cons:final", max_tokens=final_tok)
                assignments = _apply_merge_map(final_map, new_topics, assignments)

    return tuple(new_topics.values()), assignments
