from __future__ import annotations

import json
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

from fastapi.testclient import TestClient

from app.db import stable_id
from app.jobs import digest as digest_job
from app.main import create_app
from app.memory.markdown_store import MarkdownStore
from app.memory.retriever import MemoryRetriever
from app.pipeline.analyze import Analyzer
from app.pipeline.ingest import ingest, parse_items
from app.pipeline.undercurrent import (
    DEFAULT_PRIVATE_THRESHOLD,
    PROMPT_VERSION,
    build_tg_spam_context,
    build_undercurrent_guidance,
    compute_rank_score,
    detect_probe_e,
    evaluate_code_gate,
    extract_explicit_exclusions,
    get_source_threshold,
    parse_segment_lines,
    prefilter_tg_segment,
    run_undercurrent_pipeline,
    select_undercurrent_quota,
    update_threshold_controller,
    window_ocr_text,
)
from app.schemas import IngestItem


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat(timespec="seconds")


def _ingest_chat(db, settings, *, source: str, channel_id: str, channel_name: str,
                 msg_id: str, ts: datetime, content: str, author: str = "张三",
                 chat_meta: dict | None = None) -> str:
    payload = {
        "source": source,
        "channel_id": channel_id,
        "channel_name": channel_name,
        "message_id": msg_id,
        "author": author,
        "timestamp": _iso(ts),
        "content": content,
    }
    if chat_meta:
        payload["chat_meta"] = chat_meta
    ids = ingest([IngestItem.model_validate(payload)], settings, db)
    assert len(ids) == 1
    return ids[0]


def _client(settings) -> TestClient:
    return TestClient(
        create_app(settings),
        base_url="https://radar.test",
        headers={
            "Tailscale-User-Login": "owner@example.test",
            "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN"),
        },
    )


def test_ingest_chat_meta_backward_compatible_and_stored(settings, db):
    now_dt = datetime.now(timezone.utc)
    plain_raw = {
        "source": "qq_group", "channel_id": "q1", "channel_name": "测试QQ群",
        "message_id": "m1", "timestamp": _iso(now_dt), "content": "[10:00 甲]: 测试无chat_meta兼容",
    }
    with_meta_raw = {
        "source": "wechat_group", "channel_id": "w1@chatroom", "channel_name": "测试微信群",
        "message_id": "m2", "timestamp": _iso(now_dt), "content": "[10:01 乙]: [聊天记录] 通知",
        "chat_meta": {"forward_hashes": ["abc12345deadbeef"], "forward_parse": "recovered"},
    }
    items = parse_items(json.dumps([plain_raw, with_meta_raw]).encode())
    ids = ingest(items, settings, db)
    assert len(ids) == 2
    row = db.rows("SELECT extra_json FROM raw_items WHERE memory_id=?", (ids[1],))[0]
    extra = json.loads(row["extra_json"])
    assert extra["forward_hashes"] == ["abc12345deadbeef"]
    assert extra["forward_parse"] == "recovered"


def test_tg_prefilter_s1_to_s6_and_exemptions():
    s5_bot = {
        "memory_id": "s5_drop", "channel_id": "tg1",
        "content": "[10:00 guard_bot]: @spamuser 已被封禁踢出本群",
        **parse_segment_lines("[10:00 guard_bot]: @spamuser 已被封禁踢出本群"),
    }
    s5_platform_exempt = {
        "memory_id": "s5_keep", "channel_id": "tg1",
        "content": "[10:00 notice_bot]: @all 全系服务紧急维护停服公告，预计影响所有用户",
        **parse_segment_lines("[10:00 notice_bot]: @all 全系服务紧急维护停服公告，预计影响所有用户"),
    }
    s6_cve_drop = {
        "memory_id": "s6_drop", "channel_id": "tg2",
        "content": "[10:00 rss_bot]: [链接] Debian minor docs update https://example.org/1",
        **parse_segment_lines("[10:00 rss_bot]: [链接] Debian minor docs update https://example.org/1"),
    }
    s6_cve_exempt = {
        "memory_id": "s6_keep", "channel_id": "tg2",
        "content": "[10:00 sec_bot]: [链接] CVSS 9.8 0day 在野利用漏洞通告 https://example.org/2",
        **parse_segment_lines("[10:00 sec_bot]: [链接] CVSS 9.8 0day 在野利用漏洞通告 https://example.org/2"),
    }
    s3_micro = {
        "memory_id": "s3_drop", "channel_id": "tg3",
        "content": "[10:00 甲]: 嗯嗯\n[10:01 乙]: [表情]",
        **parse_segment_lines("[10:00 甲]: 嗯嗯\n[10:01 乙]: [表情]"),
    }
    segs = [s5_bot, s5_platform_exempt, s6_cve_drop, s6_cve_exempt, s3_micro]
    ctx = build_tg_spam_context(segs)
    assert prefilter_tg_segment(s5_bot, ctx) == "S5_single_ban_or_join"
    assert prefilter_tg_segment(s5_bot, ctx, s5_enabled=False) is None
    assert prefilter_tg_segment(s5_platform_exempt, ctx) is None
    assert prefilter_tg_segment(s6_cve_drop, ctx) == "S6_rss_cve_bot"
    assert prefilter_tg_segment(s6_cve_exempt, ctx) is None
    assert prefilter_tg_segment(s3_micro, ctx) == "S3_micro_or_empty"


def test_window_ocr_text_preserves_head_keywords_and_tail():
    noise = "无关表格流水账" * 400
    body = noise + " 关键发现 reasoning_tokens 为 0，DeepSeek 吞吐实测数据 " + noise + " 末尾汇总结论。"
    win = window_ocr_text(body, is_probe_e=True)
    assert len(win) <= 3050
    assert "reasoning_tokens" in win
    assert "DeepSeek" in win
    assert "末尾汇总结论。" in win


def test_probe_e_cross_group_forward_hash_and_disjoint_authors():
    now_ts = datetime.now(timezone.utc).timestamp()
    s1 = {
        "memory_id": "id1", "source": "wechat_group", "channel_id": "g1", "channel_name": "甲群",
        "ts": now_ts, "day": "2026-12-03", "author_set": {"张三"}, "media_ids": (),
        "forward_hashes": ["deadbeef12345678"],
    }
    s2_disjoint = {
        "memory_id": "id2", "source": "wechat_group", "channel_id": "g2", "channel_name": "乙群",
        "ts": now_ts + 600, "day": "2026-12-03", "author_set": {"李四"}, "media_ids": (),
        "forward_hashes": ["deadbeef12345678"],
    }
    s3_same_author = {
        "memory_id": "id3", "source": "wechat_group", "channel_id": "g3", "channel_name": "丙群",
        "ts": now_ts + 700, "day": "2026-12-03", "author_set": {"张三"}, "media_ids": (),
        "forward_hashes": ["deadbeef12345678"],
    }
    hits = detect_probe_e([s1], [s1, s2_disjoint, s3_same_author], {})
    assert any("乙群" in h for h in hits["id1"])
    assert not any("丙群" in h for h in hits["id1"])


def test_code_gate_rules_and_regressions():
    seg_3_authors = {
        "content": "[10:00 甲]: 消息A\n[10:01 乙]: 消息B\n[10:02 丙]: 消息C",
        **parse_segment_lines("[10:00 甲]: 消息A\n[10:01 乙]: 消息B\n[10:02 丙]: 消息C"),
    }
    # Bad evidence_refs -> drop
    ok, why, _ = evaluate_code_gate({
        "label": "RUMOR_INTEL", "key_claim": "传闻", "evidence_refs": ["M99"],
        "evidence_type": "insider_claim", "scope": "industry", "novelty": "new",
        "exclusion_hit": None, "signal_confidence": 0.9,
    }, seg_3_authors, threshold=0.60)
    assert not ok and why == "bad_evidence_refs"

    # Official platform announcement with firsthand ref -> exempted from restates_public/public_news_reaction
    ok, why, wc = evaluate_code_gate({
        "label": "POLICY_INDUSTRY", "key_claim": "平台重置全员配额并下架旧模型", "evidence_refs": ["M1", "M2"],
        "evidence_type": "public_media_relay", "scope": "platform_wide", "novelty": "restates_public",
        "exclusion_hit": "public_news_reaction", "signal_confidence": 0.85,
    }, seg_3_authors, threshold=0.60)
    assert ok and why == "pass" and wc == 2

    # GROUP_CONFLICT with scope='individual' (db9e63e2 regression) -> blocked
    ok, why, _ = evaluate_code_gate({
        "label": "GROUP_CONFLICT", "key_claim": "单方面吐槽外部人物", "evidence_refs": ["M1"],
        "evidence_type": "multi_witness", "scope": "individual", "novelty": "new",
        "exclusion_hit": None, "signal_confidence": 0.80,
    }, seg_3_authors, threshold=0.60)
    assert not ok and why == "conflict_guard"

    # Static FAQ routine_support (05c5b329 regression) -> blocked
    ok, why, _ = evaluate_code_gate({
        "label": "POLICY_INDUSTRY", "key_claim": "家庭组额度共享12个月冷却规则科普", "evidence_refs": ["M1"],
        "evidence_type": "multi_witness", "scope": "platform_wide", "novelty": "adds_detail",
        "exclusion_hit": "routine_support", "signal_confidence": 0.70,
    }, seg_3_authors, threshold=0.60)
    assert not ok and why == "excl_routine_support"


def test_extract_explicit_exclusions_bypasses_interest_scope():
    const_text = (
        "# 个人兴趣宪法\n\n## 优先收录\n优先专利审查、AI大模型。\n\n"
        "## 排除\n- 某特定中转站自身故障\n- 无字壁纸与二手交易\n\n"
        "## 最近反馈整理\n- 医院泛体检通稿不进入日报。\n"
    )
    excl = extract_explicit_exclusions(const_text)
    assert "特定中转站自身故障" in excl
    assert "医院泛体检通稿" in excl
    assert "专利审查" not in excl


def test_feedback_and_notes_loop_calibrates_guidance_rank_and_stays_isolated(settings, db):
    now_dt = datetime.now(timezone.utc)
    raw1 = _ingest_chat(db, settings, source="qq_group", channel_id="q100", channel_name="高产情报群",
                        msg_id="m100", ts=now_dt, content="[10:00 甲]: 内部配额突发变动")
    fid = stable_id("uc", raw1, PROMPT_VERSION)
    with db.transaction(), db.connect() as conn:
        conn.execute("""
            INSERT INTO undercurrent_findings VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """, (fid, raw1, "qq_group", "q100", "高产情报群", "POLICY_INDUSTRY", 0.78, 0.80,
              "某平台限额骤降50%", "某平台限额骤降50%", "{}", "c1", PROMPT_VERSION, "mock", _iso(now_dt), "active", None))
        conn.execute("INSERT INTO undercurrent_finding_items VALUES (?,?)", (fid, raw1))
        conn.execute("INSERT INTO undercurrent_group_stats(source, channel_id, day, segments) VALUES ('qq_group','q100',?,10)",
                     (_iso(now_dt)[:10],))

    before_rank = compute_rank_score(
        {"signal_confidence": 0.75, "evidence_type": "insider_claim", "scope": "platform_wide", "novelty": "new"},
        group_stats={"segments": 10, "judged_true": 0, "user_up": 0, "user_down": 0},
    )

    with _client(settings) as client:
        r_guide = client.put("/api/undercurrent/guidance", json={"text": "保留平台配额/封号突变；忽略游戏抽卡晒图"})
        assert r_guide.status_code == 200
        r_fb = client.post(f"/api/undercurrent/{fid}/feedback", json={"vote": 1, "note": "非常及时的一手额度变动"})
        assert r_fb.status_code == 200 and r_fb.json()["vote"] == 1
        r_detail = client.get(f"/api/undercurrent/{fid}")
        assert r_detail.status_code == 200
        assert r_detail.json()["vote"] == 1
        assert r_detail.json()["note"] == "非常及时的一手额度变动"

    # Must NEVER pollute mainboard feedbacks, memory_notes, or reviewed_items
    assert db.rows("SELECT COUNT(*) AS c FROM feedbacks")[0]["c"] == 0
    assert db.rows("SELECT COUNT(*) AS c FROM memory_notes")[0]["c"] == 0
    assert db.rows("SELECT COUNT(*) AS c FROM reviewed_items")[0]["c"] == 0

    guidance = build_undercurrent_guidance(db, "## 排除\n- 广告")
    assert "忽略游戏抽卡晒图" in guidance["user_rules"]
    assert any("某平台限额骤降50%" in ex and "非常及时的一手额度变动" in ex for ex in guidance["preferred_examples"])

    row_stats = db.rows("SELECT user_up, user_down FROM undercurrent_group_stats WHERE source='qq_group' AND channel_id='q100'")[0]
    assert row_stats["user_up"] == 1 and row_stats["user_down"] == 0
    after_rank = compute_rank_score(
        {"signal_confidence": 0.75, "evidence_type": "insider_claim", "scope": "platform_wide", "novelty": "new"},
        group_stats={"segments": 10, "judged_true": 0, "user_up": 1, "user_down": 0},
    )
    assert after_rank > before_rank


def test_quota_allocation_and_mainboard_dedup():
    cands = []
    # 1 mainboard duplicate item
    cands.append({
        "memory_id": "dup_main", "source": "wechat_group", "channel_id": "w0",
        "key_claim": "已进主报事件", "rank_score": 1.5, "cluster_key": "ck0", "item_ids": ("main_item_1",),
    })
    # 10 high-score TG candidates from 5 groups + 5 lower-score private candidates from 3 groups
    for i in range(10):
        cands.append({
            "memory_id": f"tg_{i}", "source": "tg_group", "channel_id": f"tg_g{i // 2}",
            "key_claim": f"TG信号_{i}", "rank_score": 0.99 - i * 0.01, "cluster_key": f"ck_tg_{i}", "item_ids": (f"i_tg_{i}",),
        })
    for i in range(5):
        cands.append({
            "memory_id": f"priv_{i}", "source": "wechat_group", "channel_id": f"wx_g{i // 2}",
            "key_claim": f"私域信号_{i}", "rank_score": 0.75 - i * 0.01, "cluster_key": f"ck_wx_{i}", "item_ids": (f"i_wx_{i}",),
        })
    sel, sup = select_undercurrent_quota(cands, mainboard_item_ids={"main_item_1"}, cap=12, private_min=4, source_max=7, group_max=2)
    assert ("dup_main", "dedup_main") in sup
    assert len(sel) == 12
    priv_cnt = sum(1 for c in sel if c["source"] != "tg_group")
    tg_cnt = sum(1 for c in sel if c["source"] == "tg_group")
    assert priv_cnt >= 4
    assert tg_cnt <= 7


def test_pruned_visibility_and_forward_blacklist(settings, db):
    now_dt = datetime.now(timezone.utc)
    raw1 = _ingest_chat(db, settings, source="qq_group", channel_id="q200", channel_name="黑名单测试群",
                        msg_id="m200", ts=now_dt, content="[10:00 甲]: 测试黑名单与软删可见性")
    fid = stable_id("uc", raw1, PROMPT_VERSION)
    with db.transaction(), db.connect() as conn:
        conn.execute("""
            INSERT INTO undercurrent_findings VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """, (fid, raw1, "qq_group", "q200", "黑名单测试群", "RUMOR_INTEL", 0.80, 0.80,
              "内部测试爆料", "摘要", "{}", "ck_b", PROMPT_VERSION, "mock", _iso(now_dt), "active", None))
        conn.execute("INSERT INTO undercurrent_finding_items VALUES (?,?)", (fid, raw1))

    assert len(db.list_undercurrent_findings("owner@example.test")) == 1

    # Pruned raw_item hides finding without rewriting finding status; restoring brings it back
    with db.transaction(), db.connect() as conn:
        conn.execute("UPDATE raw_items SET status='pruned' WHERE memory_id=?", (raw1,))
    assert db.list_undercurrent_findings("owner@example.test") == []
    with db.transaction(), db.connect() as conn:
        conn.execute("UPDATE raw_items SET status='active' WHERE memory_id=?", (raw1,))
    assert len(db.list_undercurrent_findings("owner@example.test")) == 1

    # Undelivered finding hidden when channel blacklisted; delivered finding remains visible
    with db.transaction(), db.connect() as conn:
        conn.execute("INSERT INTO channel_blacklist VALUES ('qq_group','q200','黑名单测试群','',?)", (_iso(now_dt),))
    assert db.list_undercurrent_findings("owner@example.test") == []
    db.record_undercurrent_deliveries("rep_1", [fid], delivered_at=_iso(now_dt))
    assert len(db.list_undercurrent_findings("owner@example.test")) == 1


def test_threshold_controller_bounds_and_kappa_freeze(db):
    t0 = get_source_threshold(db, "private")
    assert t0 == DEFAULT_PRIVATE_THRESHOLD

    # First low-precision breach sets breach direction, second moves +0.02
    r1 = update_threshold_controller(db, "private", strict_p=0.48, recall_est=0.80, anchor_kappa=0.82)
    assert not r1["changed"] and r1["threshold"] == DEFAULT_PRIVATE_THRESHOLD
    r2 = update_threshold_controller(db, "private", strict_p=0.49, recall_est=0.80, anchor_kappa=0.82)
    assert r2["changed"] and r2["threshold"] == round(DEFAULT_PRIVATE_THRESHOLD + 0.02, 4)

    # Reverse relaxation when precision headroom > 10pp and recall < 0.75
    update_threshold_controller(db, "private", strict_p=0.72, recall_est=0.65, anchor_kappa=0.85)
    r_relax = update_threshold_controller(db, "private", strict_p=0.72, recall_est=0.65, anchor_kappa=0.85)
    assert r_relax["threshold"] == DEFAULT_PRIVATE_THRESHOLD

    # Drift freeze when anchor_kappa < 0.70
    r_freeze = update_threshold_controller(db, "private", strict_p=0.30, recall_est=0.90, anchor_kappa=0.61)
    assert r_freeze["frozen"] and not r_freeze["changed"]


def test_undercurrent_pipeline_end_to_end_and_digest_fault_isolation(settings, db, monkeypatch):
    cfg = replace(settings, values={
        **settings.values,
        "MAGPIE_API_KEY": "test-key",
        "MAGPIE_BASE_URL": "http://127.0.0.1:9999/v1",
        "EMAIL_TRIAGE_ENABLED": "false",
        "CHAT_DISTILL_ENABLED": "false",
        "TG_DISTILL_ENABLED": "false",
        "TOPIC_LINK_ENABLED": "false",
        "ACTIVE_SEARCH_ENABLED": "false",
    })
    now_dt = datetime.now(timezone.utc)
    raw_ok = _ingest_chat(
        db, cfg, source="wechat_group", channel_id="wx1@chatroom", channel_name="真群聊",
        msg_id="wx_msg1", ts=now_dt, content="[10:00 张三]: 内部消息称明天某平台全系调整配额并开启新风控",
    )

    notes = MarkdownStore(cfg.memory, db)

    def fake_send(_body):
        return {
            "finish_reason": "stop",
            "message": {
                "content": json.dumps({
                    "items": [{
                        "id": "S1",
                        "label": "POLICY_INDUSTRY",
                        "key_claim": "某平台明天全系调整配额并开启新风控",
                        "evidence_refs": ["M1"],
                        "evidence_type": "insider_claim",
                        "scope": "platform_wide",
                        "novelty": "new",
                        "exclusion_hit": None,
                        "signal_confidence": 0.86,
                    }]
                }, ensure_ascii=False)
            },
        }

    analyzer = Analyzer(cfg, MemoryRetriever(cfg, db, notes), send=fake_send)
    res = run_undercurrent_pipeline(cfg, db, analyzer, "# 个人兴趣宪法\n\n## 优先收录\n专利", moment_utc=now_dt)
    assert res["findings"] == 1
    assert len(res["selected_ids"]) == 1
    assert db.rows("SELECT COUNT(*) AS c FROM reviewed_items")[0]["c"] == 0
    assert db.rows("SELECT COUNT(*) AS c FROM feedbacks")[0]["c"] == 0
    assert db.rows("SELECT disposition FROM undercurrent_scans WHERE item_id=?", (raw_ok,))[0]["disposition"] == "scanned"

    with _client(cfg) as client:
        r_api = client.get("/api/undercurrent")
        assert r_api.status_code == 200
        assert r_api.json()["count"] == 1
        r_index = client.get("/")
        assert r_index.status_code == 200 and 'id="undercurrent"' in r_index.text

    # Digest fault isolation: raising inside run_undercurrent_pipeline must NOT abort _digest
    monkeypatch.setattr(digest_job, "run_undercurrent_pipeline", lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("boom")))
    monkeypatch.setattr(Analyzer, "summarize_report", lambda self, grouped, ref="": {"highlights": [], "by_source": []})
    digest_job._digest(cfg, db, now_dt, "am", reanalyze_recent=False)
    assert db.rows("SELECT COUNT(*) AS c FROM reports")[0]["c"] == 1
def test_undercurrent_excludes_blacklisted_context_and_feedback_examples(settings, db):
    from app.pipeline.undercurrent import DEFAULT_SELF_AUTHORS, _self_authors

    assert DEFAULT_SELF_AUTHORS == frozenset({"unknown", "群友", "系统", ""})
    cfg_self = replace(settings, values={
        **settings.values,
        "UNDERCURRENT_SELF_AUTHORS": "custom_me, alias_me",
        "MAGPIE_API_KEY": "test-key",
        "MAGPIE_BASE_URL": "http://127.0.0.1:9999/v1",
    })
    assert "custom_me" in _self_authors(cfg_self) and "alias_me" in _self_authors(cfg_self)

    now_dt = datetime.now(timezone.utc)
    # Earlier message in a channel that is later blacklisted, sharing the same forward_hash
    blk_item = _ingest_chat(
        db, cfg_self, source="wechat_group", channel_id="blk_wx", channel_name="已拉黑泄漏群",
        msg_id="blk_m1", ts=now_dt - timedelta(hours=4),
        content="[09:00 路人甲]: 转发一条内部消息",
        chat_meta={"forward_hashes": ["shared_fwd_hash_1234"]},
    )
    active_item = _ingest_chat(
        db, cfg_self, source="wechat_group", channel_id="ok_wx", channel_name="正常观察群",
        msg_id="ok_m1", ts=now_dt,
        content="[10:00 custom_me]: 我自己发一句\n[10:01 路人乙]: 平台全系突发调整配额",
        chat_meta={"forward_hashes": ["shared_fwd_hash_1234"]},
    )
    # Seed a finding + positive feedback on the blacklisted channel to verify feedback isolation too
    blk_fid = stable_id("uc", blk_item, PROMPT_VERSION)
    with db.transaction(), db.connect() as conn:
        conn.execute(
            "INSERT INTO channel_blacklist VALUES ('wechat_group','blk_wx','已拉黑泄漏群','',?)",
            (_iso(now_dt),),
        )
        conn.execute("""
            INSERT INTO undercurrent_findings VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """, (blk_fid, blk_item, "wechat_group", "blk_wx", "已拉黑泄漏群", "RUMOR_INTEL", 0.8, 0.8,
              "不应泄漏的旧断言", "摘要", "{}", "ck_blk", PROMPT_VERSION, "mock", _iso(now_dt), "active", None))
        conn.execute("INSERT INTO undercurrent_finding_items VALUES (?,?)", (blk_fid, blk_item))
        conn.execute(
            "INSERT INTO undercurrent_feedbacks VALUES (?,?,?,?,?,?,?)",
            (stable_id("ucfb", blk_fid, "owner"), blk_fid, "owner", 1, "不应出现", _iso(now_dt), "active"),
        )

    assert db.list_undercurrent_feedback_examples() == []

    captured_payloads = []
    notes = MarkdownStore(cfg_self.memory, db)

    class CaptureAnalyzer(Analyzer):
        def _completion(self, system, payload, **kwargs):
            captured_payloads.append(payload)
            return {
                "finish_reason": "stop",
                "message": {
                    "content": json.dumps({
                        "items": [{
                            "id": "S1",
                            "label": "POLICY_INDUSTRY",
                            "key_claim": "平台突发调整配额",
                            "evidence_refs": ["M2"],
                            "evidence_type": "insider_claim",
                            "scope": "platform_wide",
                            "novelty": "new",
                            "exclusion_hit": None,
                            "signal_confidence": 0.85,
                        }]
                    }, ensure_ascii=False)
                },
            }

    analyzer = CaptureAnalyzer(cfg_self, MemoryRetriever(cfg_self, db, notes))
    res = run_undercurrent_pipeline(cfg_self, db, analyzer, "", moment_utc=now_dt)
    assert res["blacklisted"] == 1
    assert res["findings"] == 1
    assert len(captured_payloads) == 1
    serialized = json.dumps(captured_payloads[0], ensure_ascii=False)
    assert "已拉黑泄漏群" not in serialized
    assert "不应泄漏的旧断言" not in serialized
    assert "cross_group_image_hits" not in captured_payloads[0]["segments"][0]


def test_undercurrent_no_api_key_reports_accurate_blacklisted_and_prefiltered_counts(settings, db):
    cfg_nokey = replace(settings, values={**settings.values, "MAGPIE_API_KEY": ""})
    now_dt = datetime.now(timezone.utc)
    _ingest_chat(
        db, cfg_nokey, source="qq_group", channel_id="blk_q", channel_name="黑名单群",
        msg_id="m_blk", ts=now_dt, content="[10:00 甲]: 平台风控变动",
    )
    _ingest_chat(
        db, cfg_nokey, source="tg_group", channel_id="tg_micro", channel_name="微消息群",
        msg_id="m_tg_micro", ts=now_dt, content="[10:01 甲]: 嗯",
    )
    _ingest_chat(
        db, cfg_nokey, source="wechat_group", channel_id="ok_wx", channel_name="正常群",
        msg_id="m_ok", ts=now_dt, content="[10:02 乙]: 今天某服务发布重要变更通知",
    )
    with db.transaction(), db.connect() as conn:
        conn.execute(
            "INSERT INTO channel_blacklist VALUES ('qq_group','blk_q','黑名单群','',?)",
            (_iso(now_dt),),
        )
    notes = MarkdownStore(cfg_nokey.memory, db)
    analyzer = Analyzer(cfg_nokey, MemoryRetriever(cfg_nokey, db, notes))
    res = run_undercurrent_pipeline(cfg_nokey, db, analyzer, "", moment_utc=now_dt)
    assert res["scanned"] == 0
    assert res["blacklisted"] == 1
    assert res["prefiltered"] == 1
    assert res["findings"] == 0
