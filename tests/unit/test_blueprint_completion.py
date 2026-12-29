"""Unit tests for Track 3 blueprint completion: 1->N topic split, DF guard, drift, rumor, watches, CLI/HTTP."""

from __future__ import annotations

import json
import threading
from pathlib import Path
from typing import Any

from inforadar.adapters.sqlite import SqliteDerivedStore, SqliteOpsStore, SqliteRadarStore, init_databases, open_sqlite
from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, ArtifactScope, Segment, StorageTier
from inforadar.contracts.config import RuntimeConfig
from inforadar.contracts.coverage import CoverageSnapshot, CoverageStatus
from inforadar.contracts.intent import IntentKind, IntentMatch, IntentRecord
from inforadar.contracts.issue import CadenceMode, Card, CardTier, Issue, IssueKind, IssueRecipe
from inforadar.contracts.observation import EvidenceKind, Fact, Observation, Provenance, RumorSignal, SpeakerRole, Voice
from inforadar.contracts.topic import Topic, TopicIdentity
from inforadar.entrypoints.cli import build_cli_parser, dispatch_cli
from inforadar.entrypoints.http.routes import handle_api_request
from inforadar.entrypoints.http.server import _needs_write_lock
from inforadar.entrypoints.jobs import AppRuntime
from inforadar.entrypoints.jobs_ops import run_dream, run_maintain
from inforadar.usecases.compose_overview import (
    build_issue_overview_payload,
    compute_card_rumor_status,
    compute_length_drift_notice,
)
from inforadar.usecases.discover import discover_topics
from inforadar.usecases.discover_split import try_split_over_adsorbed_topic


class _Clock:
    def __init__(self, now_ms: int) -> None:
        self._now = now_ms

    def now_ms(self) -> int:
        return self._now


def _obs(
    oid: str,
    seg_id: str,
    subject: str,
    claim: str,
    ts_ms: int,
    *,
    dispute: str = "",
    rumor: RumorSignal | None = None,
    prov: Provenance = Provenance.FIRSTHAND,
) -> Observation:
    return Observation(
        obs_id=oid,
        segment_id=seg_id,
        segment_digest=f"d-{oid}",
        cache_key=f"ck-{oid}",
        reader_model="test-model",
        prompt_ver="v1",
        glossary_ver="v1",
        facts=(Fact(claim=claim, subject=subject, provenance=prov, speaker_role=SpeakerRole.AUTHOR),),
        voices=(
            Voice(
                speaker_id=f"sp-{oid}",
                speaker_role=SpeakerRole.AUTHOR,
                position=claim[:20],
                rationale=claim,
                dispute=dispute,
                evidence_kind=EvidenceKind.MEASUREMENT,
                provenance=prov,
            ),
        ),
        rumor=rumor,
        created_ms=ts_ms,
    )


def _seed_art_seg(radar: Any, derived: Any, uid: str, source: str, text: str, ts_ms: int) -> Segment:
    env = ArtifactEnvelope(
        uid=uid, source=source, channel="ch1", native_id=uid, rev=1,
        posted_ms=ts_ms, received_ms=ts_ms, known_ms=ts_ms,
        scope=ArtifactScope.PUBLIC, storage=StorageTier.HOT,
        body=ArtifactBody(title=text[:24], text=text),
    )
    art = radar.ingest_batch_with_checkpoint([env], source, "ch1", ts_ms)[0]
    seg = Segment(
        segment_id=f"seg-{uid}", artifact_a=art.a, artifact_uid=art.uid,
        source=source, channel="ch1", scope=ArtifactScope.PUBLIC,
        posted_ms=ts_ms, text=text, speaker_roles=("author",),
        span_start=0, span_end=len(text), digest=f"dg-{uid}",
    )
    derived.save_segments([seg])
    return seg


def _make_runtime(tmp_path: Path, now_ms: int) -> tuple[Any, Any, Any, AppRuntime]:
    init_databases(tmp_path)
    r_conn, d_conn, o_conn = open_sqlite(tmp_path / "radar.sqlite"), open_sqlite(tmp_path / "derived.sqlite"), open_sqlite(tmp_path / "ops.sqlite")
    web_root = tmp_path / "web"
    web_root.mkdir(parents=True, exist_ok=True)
    rt = AppRuntime(
        env="shadow", data_root=tmp_path, web_root=web_root,
        config=RuntimeConfig(env="shadow", tz_offset_hours=8),
        radar_store=SqliteRadarStore(r_conn), derived_store=SqliteDerivedStore(d_conn), ops_store=SqliteOpsStore(o_conn),
        object_store=None, clock=_Clock(now_ms), reader=None, synthesizer=None,
        delivery=type("_Noop", (), {"send_issue": lambda *_a, **_kw: (True, "ok")})(),
        hybrid_search=None, budget=None, init_fn=lambda: {}, bridge_v1_fn=lambda *_a: {"bridged": 0},
        rebuild_derived_fn=lambda: 0, restore_drill_fn=lambda *_a: {}, erase_fn=lambda *_a: {},
        hindsight_fn=lambda *_a: {}, wal_checkpoint_fn=lambda: (0, 0, 0), write_lock=threading.RLock(),
    )
    return r_conn, d_conn, o_conn, rt


def test_over_adsorbed_topic_split_and_same_event_guard(tmp_path: Path) -> None:
    now_ms = 1_798_500_000_000
    r_conn, d_conn, o_conn, rt = _make_runtime(tmp_path, now_ms)
    try:
        parent = Topic(
            tid="t-parent", subject="混合主题", episode="init", opened_ms=now_ms - 86_400_000,
            identity=TopicIdentity(subject="混合主题", event="泛讨论", phase="init", central_question="混合？"),
        )
        rt.radar_store.upsert_topics([parent])
        # Seed 2 distinct subjects with 2 substantive obs each and 7 disputes (>6 triggers split review)
        obs_items: list[tuple[Segment, Observation]] = []
        for idx, subj in enumerate(("Alpha芯片", "Alpha芯片", "Beta显卡", "Beta显卡")):
            seg = _seed_art_seg(rt.radar_store, rt.derived_store, f"sp-{idx}", "rss", f"{subj} 实测 {idx}", now_ms - (idx + 1) * 1000)
            obs = _obs(f"o-sp-{idx}", seg.segment_id, subj, f"{subj} 帧率测试 {idx}", now_ms - (idx + 1) * 1000, dispute=f"分歧-{idx}")
            obs_items.append((seg, obs))
        # Extra disputes to exceed max_disputes_before_split=6
        for extra in range(3):
            seg = _seed_art_seg(rt.radar_store, rt.derived_store, f"ex-{extra}", "rss", f"Alpha芯片 细节 {extra}", now_ms - 5000 - extra)
            obs = _obs(f"o-ex-{extra}", seg.segment_id, "Alpha芯片", f"Alpha芯片 功耗 {extra}", now_ms - 5000 - extra, dispute=f"分歧-ex-{extra}")
            obs_items.append((seg, obs))
        rt.derived_store.save_observations([o for _s, o in obs_items])
        rt.derived_store.replace_topic_members([(parent.tid, s.segment_id, o.obs_id, now_ms) for s, o in obs_items])

        # Same-event only -> must NOT split
        same_only = [o for _s, o in obs_items if "Alpha芯片" in o.facts[0].subject]
        assert try_split_over_adsorbed_topic(parent, same_only, now_ms) is None

        rep = discover_topics(rt.radar_store, rt.derived_store, rt.clock, rt.config, discoverer=None)
        assert parent.tid in rep.split_review_tids
        active_tids = {t.tid for t in rep.active_topics}
        assert parent.tid not in active_tids
        children = [t for t in rep.active_topics if t.supersedes == parent.tid]
        assert len(children) == 2
        assert {c.subject for c in children} == {"Alpha芯片", "Beta显卡"}
    finally:
        r_conn.close()
        d_conn.close()
        o_conn.close()


def test_df_generic_guard_blocks_unrelated_merge(tmp_path: Path) -> None:
    now_ms = 1_798_500_000_000
    r_conn, d_conn, o_conn, rt = _make_runtime(tmp_path, now_ms)
    try:
        # Topic whose subject differs from candidate; all shared tokens are high-DF generic words
        existing = Topic(
            tid="t-exist", subject="发布", episode="init", opened_ms=now_ms - 1000,
            identity=TopicIdentity(subject="发布", event="更新", phase="init", central_question="发布更新？"),
        )
        rt.radar_store.upsert_topics([existing])
        seg1 = _seed_art_seg(rt.radar_store, rt.derived_store, "df-1", "rss", "发布 更新", now_ms - 500)
        obs1 = _obs("o-df-1", seg1.segment_id, "其他发布", "更新", now_ms - 500)
        seg2 = _seed_art_seg(rt.radar_store, rt.derived_store, "df-2", "rss", "发布 更新", now_ms - 400)
        obs2 = _obs("o-df-2", seg2.segment_id, "另一发布", "更新", now_ms - 400)
        rt.derived_store.save_observations([obs1, obs2])
        cfg = RuntimeConfig(env="shadow", df_demote_ratio=0.02)
        rep = discover_topics(rt.radar_store, rt.derived_store, rt.clock, cfg, observations=[obs1, obs2], term_df_ratios={"发布": 0.8, "更新": 0.9, "其他发布": 0.8, "另一发布": 0.8})
        # Neither unrelated subject merged into `t-exist`
        t_exist_obs = rt.derived_store.get_topic_observations("t-exist")
        assert t_exist_obs == ()
        assert len(rep.active_topics) >= 3
    finally:
        r_conn.close()
        d_conn.close()
        o_conn.close()


def test_drift_notice_rumor_status_and_watch_matches_route(tmp_path: Path) -> None:
    now_ms = 1_798_500_000_000
    r_conn, d_conn, o_conn, rt = _make_runtime(tmp_path, now_ms)
    try:
        # 1) Drift notice via >28d baseline vs current
        cov = CoverageSnapshot(captured_ms=now_ms, overall_status=CoverageStatus.COMPLETE)
        old_ms = now_ms - 35 * 86_400_000
        old_iss = Issue(
            id="old-1", slot="old-1", kind=IssueKind.DIGEST, at_ms=old_ms, a_max=1, i_max=0, fmt=1,
            recipe=IssueRecipe(mode=CadenceMode.MODE_A, degradation="full", window_start_ms=0, window_end_ms=old_ms),
            coverage=cov, cards=(Card(card_id="c-old", tid="t-old", tier=CardTier.BRIEF, title="旧", summary="字" * 100, char_count=100),),
            digest="old",
        )
        cur_card = Card(card_id="c-cur", tid="t-rumor", tier=CardTier.INTEGRATED, title="新传闻", summary="字" * 200, char_count=200)
        notice = compute_length_drift_notice([old_iss], [cur_card], "mode_a", rt.config, now_ms)
        assert "+100.0%" in notice
        ov = build_issue_overview_payload({"digest": "• 要点一", "cards": []}, length_drift_notice=notice)
        assert ov["length_drift_notice"] == notice
        ov_empty = build_issue_overview_payload({"digest": "• 要点一", "cards": []})
        assert "length_drift_notice" not in ov_empty

        # 2) Rumor status: single_source_unverified -> verified_multi_source
        seg_r1 = _seed_art_seg(rt.radar_store, rt.derived_store, "r1", "tg_group", "网传新机延迟", now_ms - 2000)
        obs_r1 = _obs("o-r1", seg_r1.segment_id, "新机", "网传新机延迟", now_ms - 2000, rumor=RumorSignal(is_rumor=True, claim="延迟", single_source=True))
        rt.derived_store.save_observations([obs_r1])
        rt.derived_store.replace_topic_members([("t-rumor", seg_r1.segment_id, obs_r1.obs_id, now_ms)])
        assert compute_card_rumor_status("t-rumor", rt.derived_store) == "single_source_unverified"
        assert compute_card_rumor_status("t-nonexistent", rt.derived_store) is None

        seg_r2 = _seed_art_seg(rt.radar_store, rt.derived_store, "r2", "rss", "官方确认延迟", now_ms - 1000)
        obs_r2 = _obs("o-r2", seg_r2.segment_id, "新机", "官方确认延迟", now_ms - 1000, prov=Provenance.FIRSTHAND)
        rt.derived_store.save_observations([obs_r2])
        rt.derived_store.link_topic_member("t-rumor", seg_r2.segment_id, obs_r2.obs_id, now_ms)
        assert compute_card_rumor_status("t-rumor", rt.derived_store) == "verified_multi_source"

        # 3) _issue_detail_dict attaches rumor_status & overview.length_drift_notice
        rt.radar_store.publish_issue_bundle([], old_iss, (), ())
        cur_iss = Issue(
            id="cur-1", slot="cur-1", kind=IssueKind.DIGEST, at_ms=now_ms, a_max=1, i_max=0, fmt=1,
            recipe=IssueRecipe(mode=CadenceMode.MODE_A, degradation="full", window_start_ms=0, window_end_ms=now_ms),
            coverage=cov, cards=(cur_card,), digest="• 要点",
        )
        rt.radar_store.publish_issue_bundle([], cur_iss, (), ())
        st, detail = handle_api_request("GET", "/api/issues/cur-1", "", b"", rt)
        assert st == 200
        assert detail["cards"][0]["rumor_status"] == "verified_multi_source"
        assert "+100.0%" in detail["overview"]["length_drift_notice"]

        # 4) Watch matches enrichment via DerivedStorePort.list_matches_for_target + GET /api/watches
        wrec = rt.radar_store.append_intent(IntentRecord(
            owner="user", target="watch-alpha", kind=IntentKind.WATCH,
            at_ms=now_ms - 1000, expires_ms=now_ms + 86_400_000, value=json.dumps({"query": "Alpha"}),
        ))
        matches = [
            IntentMatch(
                match_id=f"m-{i}", segment_id=seg_r1.segment_id, obs_id=obs_r1.obs_id,
                intent_i=wrec.i, target="watch-alpha", kind=IntentKind.WATCH,
                matched=True, score=0.9, matched_terms=("Alpha",), rationale=f"hit-{i}", created_ms=now_ms - i * 10,
            )
            for i in range(6)
        ]
        rt.derived_store.save_intent_matches(matches)
        assert len(rt.derived_store.list_matches_for_target("watch-alpha", limit=20)) == 6
        st_w, wdata = handle_api_request("GET", "/api/watches", "", b"", rt)
        assert st_w == 200
        item = next(w for w in wdata["watches"] if w["target"] == "watch-alpha")
        assert item["match_count"] == 6
        assert len(item["recent_matches"]) == 5
        assert item["recent_matches"][0]["rationale"] == "hit-0"

        # 5) /api/dream write lock + CLI dream & maintain --with-dream
        assert _needs_write_lock("/api/dream/run") is True
        assert _needs_write_lock("/api/dream/proposals/abc/confirm") is True
        parser = build_cli_parser()
        args_d = parser.parse_args(["dream", "--lookback-days", "14", "--ttl-days", "7", "--deterministic"])
        assert dispatch_cli(args_d, rt) == 0
        args_m = parser.parse_args(["maintain", "--with-dream"])
        assert args_m.with_dream is True
        mres = run_maintain(rt, with_dream=True)
        assert "dream" in mres and "generated" in mres["dream"]
        dres = run_dream(rt, deterministic_only=True)
        assert dres["generated"] == []
    finally:
        r_conn.close()
        d_conn.close()
        o_conn.close()
