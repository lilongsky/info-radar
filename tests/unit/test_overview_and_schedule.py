"""Unit tests for LLM digest Gate-5 isolation, overview builder, PM slot guard, constitution sync, and sync progress."""

from __future__ import annotations

import fcntl
import json
import os
import threading
import time
from pathlib import Path
from typing import Any

import pytest

from inforadar.adapters.magpie.client import LocalScopeCloudLeakError, MagpieBudgetError
from inforadar.adapters.magpie.llm_digest import llm_synthesize_issue_digest
from inforadar.adapters.magpie.reader_adapter import MagpieReaderAdapter
from inforadar.adapters.sqlite import SqliteDerivedStore, SqliteOpsStore, SqliteRadarStore, init_databases, open_sqlite
from inforadar.contracts.config import RuntimeConfig
from inforadar.contracts.coverage import CoverageSnapshot, CoverageStatus
from inforadar.contracts.evidence import EvidenceCitation, Statement
from inforadar.contracts.issue import Card, CardTier
from inforadar.entrypoints.http.routes import handle_api_request
from inforadar.entrypoints.jobs import AppRuntime
from inforadar.entrypoints.jobs_ops import get_sync_state, reset_sync_state
from inforadar.usecases.compose_overview import (
    build_issue_digest_text,
    build_issue_overview_payload,
    resolve_pm_digest_slot,
)


def _cov(status: CoverageStatus = CoverageStatus.COMPLETE) -> CoverageSnapshot:
    return CoverageSnapshot(captured_ms=1_798_300_000_000, overall_status=status, sources=(), receipt_line="全源正常")


def _card(
    cid: str,
    title: str,
    summary: str,
    *,
    tier: CardTier = CardTier.INTEGRATED,
    unknowns: tuple[str, ...] = (),
    source: str = "",
    comms: tuple[str, ...] = (),
    hc: str = "",
) -> Card:
    cits = (EvidenceCitation(sid="s1", tid=f"t-{cid}", a=1, span="0:5", quote="ok", source=source),) if source else ()
    stmts = (Statement(sid="s1", text=summary[:60], citations=cits),) if cits else ()
    return Card(
        card_id=cid, tid=f"t-{cid}", tier=tier, title=title, summary=summary,
        statements=stmts, unknowns=unknowns, community_perspectives=comms, headcount_contrast=hc,
        char_count=len(summary),
    )


def _ts_ms(year: int, month: int, day: int, hour: int, minute: int = 0, tz_offset_hours: int = 8) -> int:
    epoch = time.mktime((year, month, day, hour, minute, 0, 0, 0, 0)) - time.timezone
    return int((epoch - tz_offset_hours * 3600) * 1000)


class _StubMagpieClient:
    def __init__(self, response: dict[str, Any] | Exception) -> None:
        self.response = response
        self.calls: list[dict[str, Any]] = []

    def resolve_effort(self, stage_default: str | None = None) -> str:
        return stage_default or "low"

    def complete_json(self, system_prompt: str, payload: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
        self.calls.append({"system_prompt": system_prompt, "payload": payload, "kwargs": kwargs})
        if isinstance(self.response, Exception):
            raise self.response
        return self.response


def test_llm_digest_excludes_local_cards_and_handles_errors() -> None:
    local_by_id = _card("card-local-1", "私密邮件", "绝密银行余额123456")
    local_by_unk = _card("card-pub-9", "私密备忘", "内部薪资细节", unknowns=("local_scope_cloud_blocked",))
    pub_cards = [_card(f"card-pub-{i}", f"议题{i}", f"公开摘要内容{i}" * 20, hc="5人 vs 2人") for i in range(30)]

    client = _StubMagpieClient({"highlights": ["• 要点一：关键事实1", "- 要点二：分歧2", "要点三", "要点四", "要点五", "要点六", "要点七"]})
    out = llm_synthesize_issue_digest(client, [local_by_id, local_by_unk, *pub_cards], "2026-12-29-mode_a-pm", _cov())
    assert out is not None
    lines = out.splitlines()
    assert len(lines) == 6
    assert lines[0] == "• 要点一：关键事实1"
    assert lines[1] == "• 要点二：分歧2"

    assert len(client.calls) == 1
    sent_payload = client.calls[0]["payload"]
    assert client.calls[0]["kwargs"]["quarantine_key"] == "digest:2026-12-29-mode_a-pm"
    assert client.calls[0]["kwargs"]["max_tokens"] == 2048
    assert client.calls[0]["kwargs"]["reasoning_effort"] == "low"
    assert len(sent_payload["cards"]) == 25
    sent_dump = json.dumps(sent_payload, ensure_ascii=False)
    assert "绝密银行余额" not in sent_dump
    assert "内部薪资细节" not in sent_dump
    assert all(len(c["summary"]) <= 220 for c in sent_payload["cards"])

    # Only local cards -> returns None without calling Magpie
    empty_client = _StubMagpieClient({"highlights": ["should not happen"]})
    assert llm_synthesize_issue_digest(empty_client, [local_by_id, local_by_unk], "slot", _cov()) is None
    assert empty_client.calls == []

    # Recoverable error -> returns None
    err_client = _StubMagpieClient(MagpieBudgetError("budget exceeded"))
    assert llm_synthesize_issue_digest(err_client, pub_cards[:2], "slot", _cov()) is None

    # LocalScopeCloudLeakError -> re-raised immediately
    leak_client = _StubMagpieClient(LocalScopeCloudLeakError("leak"))
    with pytest.raises(LocalScopeCloudLeakError):
        llm_synthesize_issue_digest(leak_client, pub_cards[:2], "slot", _cov())

    # Adapter returns None when offline or unconfigured
    assert MagpieReaderAdapter(offline=True).synthesize_issue_digest(pub_cards[:2], "slot", _cov()) is None


def test_build_issue_digest_text_and_overview_payload() -> None:
    cards = [
        _card("card-1", "议题A", "A的公开摘要" * 20, source="rss"),
        _card("card-local-1", "本地邮件", "不应进入云端总览", unknowns=("local_scope_cloud_blocked",)),
        _card("card-2", "议题B", "B的摘要", comms=("telegram/技术群", "v2ex:硬件")),
        _card("card-3", "议题C", "C的摘要", source="rss"),
    ]

    class _FakeSynth:
        def __init__(self) -> None:
            self.seen_ids: list[str] = []

        def synthesize_issue_digest(self, cs: list[Card], slot: str, cov: CoverageSnapshot) -> str:
            self.seen_ids = [c.card_id for c in cs]
            return "• 合成要点一\n• 合成要点二"

    synth = _FakeSynth()
    llm_text = build_issue_digest_text(cards, "fallback", "slot-1", _cov(), synthesizer=synth, deterministic_only=False)
    assert "card-local-1" not in synth.seen_ids
    assert llm_text.startswith("• 合成要点一\n• 合成要点二")
    assert "[本地私密]" in llm_text and "另有 1 张" in llm_text

    det_text = build_issue_digest_text(cards, "fallback", "slot-1", _cov(), synthesizer=synth, deterministic_only=True)
    assert "• 【议题A】" in det_text
    assert "不应进入云端总览" not in det_text
    assert "另有 1 张本地作用域卡片" in det_text

    # Legacy one-liner overview derivation + by_source aggregation
    raw_cards = [json.loads(c.model_dump_json()) for c in cards]
    legacy_ov = build_issue_overview_payload({"digest": "Mode A 晚间跨社区全景主报（4 张）", "cards": raw_cards})
    assert legacy_ov["headline"] == "Mode A 晚间跨社区全景主报（4 张）"
    assert len(legacy_ov["highlights"]) == 3
    assert legacy_ov["highlights"][0].startswith("【议题A】")
    by_src = {g["source"]: g for g in legacy_ov["by_source"]}
    assert by_src["rss"]["count"] == 2
    assert legacy_ov["by_source"][0]["source"] == "rss"
    assert by_src["telegram"]["count"] == 1
    assert by_src["v2ex"]["count"] == 1

    # Bullet digest parsing
    bullet_ov = build_issue_overview_payload({"digest": llm_text, "cards": raw_cards})
    assert bullet_ov["highlights"][0] == "合成要点一"
    assert any("[本地私密]" in h for h in bullet_ov["highlights"])


def test_resolve_pm_digest_slot_guards_canonical_pm() -> None:
    daytime_ms = _ts_ms(2026, 12, 29, 14, 5, tz_offset_hours=8)
    evening_ms = _ts_ms(2026, 12, 29, 22, 10, tz_offset_hours=8)

    # Regular scheduled run respects allowed_digest_slots and existing_ids
    assert resolve_pm_digest_slot("2026-12-29", "mode_a", daytime_ms, 8, 22, set(), force_publish=False, allowed_digest_slots=set()) is None
    assert resolve_pm_digest_slot("2026-12-29", "mode_a", evening_ms, 8, 22, set(), force_publish=False, allowed_digest_slots={"2026-12-29-mode_a-pm"}) == "2026-12-29-mode_a-pm"
    assert resolve_pm_digest_slot("2026-12-29", "mode_a", evening_ms, 8, 22, {"2026-12-29-mode_a-pm"}, force_publish=False, allowed_digest_slots=None) is None

    # Daytime manual run mints -manual-HHMM and increments on collision, never stealing -pm
    s1 = resolve_pm_digest_slot("2026-12-29", "mode_a", daytime_ms, 8, 22, set(), force_publish=True, allowed_digest_slots=set())
    assert s1 == "2026-12-29-mode_a-manual-1405"
    s2 = resolve_pm_digest_slot("2026-12-29", "mode_a", daytime_ms, 8, 22, {s1}, force_publish=True, allowed_digest_slots=set())
    assert s2 == "2026-12-29-mode_a-manual-1405-2"

    # Evening force_publish uses canonical -pm if free, else -pm-plus / -pm-plus-2
    assert resolve_pm_digest_slot("2026-12-29", "mode_a", evening_ms, 8, 22, set(), force_publish=True, allowed_digest_slots=set()) == "2026-12-29-mode_a-pm"
    assert resolve_pm_digest_slot("2026-12-29", "mode_a", evening_ms, 8, 22, {"2026-12-29-mode_a-pm"}, force_publish=True, allowed_digest_slots=set()) == "2026-12-29-mode_a-pm-plus"
    assert resolve_pm_digest_slot("2026-12-29", "mode_a", evening_ms, 8, 22, {"2026-12-29-mode_a-pm", "2026-12-29-mode_a-pm-plus"}, force_publish=True, allowed_digest_slots=set()) == "2026-12-29-mode_a-pm-plus-2"

    # Past-day backfill during daytime also targets canonical -pm or -pm-plus
    assert resolve_pm_digest_slot("2026-12-28", "mode_a", daytime_ms, 8, 22, set(), force_publish=True, allowed_digest_slots=set()) == "2026-12-28-mode_a-pm"


class _FixedClock:
    def __init__(self, now_ms: int) -> None:
        self._now = now_ms

    def now_ms(self) -> int:
        return self._now


def _make_runtime(tmp_path: Path, now_ms: int) -> tuple[Any, Any, Any, AppRuntime]:
    init_databases(tmp_path)
    r_conn, d_conn, o_conn = open_sqlite(tmp_path / "radar.sqlite"), open_sqlite(tmp_path / "derived.sqlite"), open_sqlite(tmp_path / "ops.sqlite")
    web_root = tmp_path / "web"
    web_root.mkdir(parents=True, exist_ok=True)
    rt = AppRuntime(
        env="main", data_root=tmp_path, web_root=web_root,
        config=RuntimeConfig(env="main", tz_offset_hours=8),
        radar_store=SqliteRadarStore(r_conn), derived_store=SqliteDerivedStore(d_conn), ops_store=SqliteOpsStore(o_conn),
        object_store=None, clock=_FixedClock(now_ms), reader=None, synthesizer=None,
        delivery=type("_Noop", (), {"send": lambda *_a, **_kw: (True, "ok")})(),
        hybrid_search=None, budget=None, init_fn=lambda: {}, bridge_v1_fn=lambda *_a: {"bridged": 0},
        rebuild_derived_fn=lambda: 0, restore_drill_fn=lambda *_a: {}, erase_fn=lambda *_a: {},
        hindsight_fn=lambda *_a: {}, wal_checkpoint_fn=lambda: (0, 0, 0), write_lock=threading.RLock(),
    )
    return r_conn, d_conn, o_conn, rt


def test_put_constitution_syncs_intents_and_sync_state_progress(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    now_ms = _ts_ms(2026, 12, 29, 15, 0, tz_offset_hours=8)
    r_conn, d_conn, o_conn, rt = _make_runtime(tmp_path, now_ms)
    reset_sync_state()
    monkeypatch.delenv("INFORADAR_RUNTIME_LOCK", raising=False)
    try:
        md = "## 优先收录\n- AI 大模型评估\n\n## 排除\n- 广告推广\n"
        body = json.dumps({"content": md}, ensure_ascii=False).encode("utf-8")
        st, data = handle_api_request("PUT", "/api/constitution", "", body, rt)
        assert st == 200
        assert "intents_synced" in data
        assert data["intents_synced"]["imported"] >= 2
        assert data["intents_synced"]["triggered_reread"] is False

        from inforadar.entrypoints.sync_progress import write_sync_progress
        write_sync_progress(tmp_path, active=True, stage="reading", label="盲读中", detail="3/8 批", done=3, total=8, started_ms=now_ms - 5000, now_ms=now_ms)
        # Lock NOT held -> running stays False, progress still attached
        st_free = get_sync_state(rt)
        assert st_free["running"] is False
        assert st_free["progress"]["stage"] == "reading"

        # Simulate external scheduled launchd run holding .sync.lock
        lock_path = tmp_path / ".sync.lock"
        fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o600)
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            st_busy = get_sync_state(rt)
            assert st_busy["running"] is True
            assert st_busy["scheduled"] is True
            assert st_busy["progress"]["detail"] == "3/8 批"
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)
    finally:
        reset_sync_state()
        r_conn.close()
        d_conn.close()
        o_conn.close()
