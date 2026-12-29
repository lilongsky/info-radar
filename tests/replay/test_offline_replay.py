"""Deterministic multi-day offline replay tests (zero network)."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from inforadar.adapters.notify import ShadowSink
from inforadar.adapters.sqlite import SqliteDerivedStore, SqliteOpsStore, SqliteRadarStore, init_databases, open_sqlite
from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, ArtifactScope, Segment, StorageTier
from inforadar.contracts.config import RuntimeConfig
from inforadar.contracts.coverage import CoverageSnapshot, CoverageStatus, SourceCoverage
from inforadar.contracts.intent import IntentKind, IntentRecord
from inforadar.contracts.issue import CardTier
from inforadar.contracts.observation import (
    AlertSignal,
    EvidenceKind,
    Fact,
    Observation,
    Provenance,
    SpeakerRole,
    Voice,
)
from inforadar.domain.admission import compute_read_cache_key
from inforadar.entrypoints.http.routes import handle_api_request
from inforadar.entrypoints.jobs import AppRuntime, MutableReplayClock, run_cycle
from inforadar.usecases.ingest import ingest_artifacts_direct
from inforadar.usecases.plan import estimate_plan
from inforadar.usecases.read import run_blind_read

FIXTURES_DIR = Path(__file__).resolve().parent / "fixtures"


class RecordedOfflineReader:
    """Zero-network BlindReaderPort fixture that asserts LOCAL never enters cloud read."""

    def __init__(self, clock: MutableReplayClock, recorded_path: Path) -> None:
        self._clock = clock
        self._by_native = json.loads(recorded_path.read_text(encoding="utf-8"))["by_native_id"]
        self.cloud_calls = 0
        self.seen_scopes: list[ArtifactScope] = []

    def read(self, segments: Sequence[Segment], glossary: Mapping[str, str]) -> Sequence[Observation]:
        self.cloud_calls += 1
        g_ver = hashlib.sha256(json.dumps(dict(glossary), sort_keys=True).encode()).hexdigest()[:12]
        out: list[Observation] = []
        for seg in segments:
            self.seen_scopes.append(seg.scope)
            assert seg.scope != ArtifactScope.LOCAL, "scope='local' MUST NEVER enter cloud BlindReader"
            rec_key = next((k for k in self._by_native if k in seg.text or self._matches_seg(k, seg)), None)
            spec = self._pick_spec(seg)
            facts = tuple(
                Fact(
                    claim=f["claim"], subject=f["subject"], value=f.get("value"), unit=f.get("unit"),
                    setting=f.get("setting"), provenance=Provenance(f["provenance"]),
                    speaker_role=SpeakerRole(f["speaker_role"]),
                    span=f"{seg.span_start}:{seg.span_end}", quote=f["quote"],
                )
                for f in spec.get("facts", ())
            )
            voices = tuple(
                Voice(
                    speaker_id=v["speaker_id"], speaker_role=SpeakerRole(v["speaker_role"]),
                    position=v["position"], rationale=v["rationale"], dispute=v["dispute"],
                    evidence_kind=EvidenceKind(v["evidence_kind"]), provenance=Provenance(v["provenance"]),
                    setting=v.get("setting"), span=f"{seg.span_start}:{seg.span_end}", quote=v["quote"],
                )
                for v in spec.get("voices", ())
                if not seg.speaker_roles or v["speaker_role"] in seg.speaker_roles or len(spec.get("voices", ())) == 1
            )
            ar = spec.get("alert")
            alert = AlertSignal(**ar) if ar else None
            ckey = compute_read_cache_key(seg.digest, "recorded-replay-v1", "p1", g_ver)
            obs_id = hashlib.sha256(f"{seg.segment_id}:{ckey}".encode()).hexdigest()[:24]
            out.append(Observation(
                obs_id=obs_id, segment_id=seg.segment_id, segment_digest=seg.digest, cache_key=ckey,
                reader_model="recorded-replay-v1", prompt_ver="p1", glossary_ver=g_ver,
                facts=facts, voices=voices, alert=alert, created_ms=self._clock.now_ms(),
            ))
        return tuple(out)

    def _matches_seg(self, key: str, seg: Segment) -> bool:
        return False

    def _pick_spec(self, seg: Segment) -> dict[str, Any]:
        for spec in self._by_native.values():
            for f in spec.get("facts", ()):
                if f["quote"] in seg.text:
                    return spec
            for v in spec.get("voices", ()):
                if v["quote"] in seg.text:
                    return spec
        # Fallback for subtitle/comment slices belonging to bv-2001
        if seg.source == "bilibili":
            return self._by_native["bv-2001"]
        return {}


def _make_runtime(tmp_path: Path) -> tuple[AppRuntime, RecordedOfflineReader, list[Any]]:
    data_root = tmp_path / "shadow_replay"
    init_databases(data_root)
    radar_conn = open_sqlite(data_root / "radar.sqlite", allow_create=False)
    derived_conn = open_sqlite(data_root / "derived.sqlite", allow_create=False)
    ops_conn = open_sqlite(data_root / "ops.sqlite", allow_create=False)

    radar_store = SqliteRadarStore(radar_conn)
    derived_store = SqliteDerivedStore(derived_conn)
    ops_store = SqliteOpsStore(ops_conn)
    clock = MutableReplayClock(1765742400000)
    reader = RecordedOfflineReader(clock, FIXTURES_DIR / "recorded_observations.json")
    delivery = ShadowSink(data_root / "reports" / "shadow_outbox.jsonl")
    config = RuntimeConfig(env="shadow", enable_daytime_alerts=True)

    rt = AppRuntime(
        env="shadow", data_root=data_root, web_root=Path(__file__).resolve().parents[2] / "web",
        config=config, radar_store=radar_store, derived_store=derived_store, ops_store=ops_store,
        object_store=None, clock=clock, reader=reader, synthesizer=None, delivery=delivery,
        hybrid_search=None, budget=None,
        init_fn=lambda: {}, bridge_v1_fn=lambda *_: {}, rebuild_derived_fn=lambda: 0,
        restore_drill_fn=lambda *_: {}, erase_fn=lambda *_: {},
        hindsight_fn=lambda *_: {"stages": [], "summary": "offline"},
    )
    return rt, reader, [radar_conn, derived_conn, ops_conn]


def _ingest_day(rt: AppRuntime, day_data: dict[str, Any]) -> None:
    envelopes = [
        ArtifactEnvelope(
            uid=a["uid"], source=a["source"], channel=a["channel"], native_id=a["native_id"],
            rev=a.get("rev", 1), posted_ms=a.get("posted_ms"), received_ms=a["received_ms"],
            known_ms=a["known_ms"], scope=ArtifactScope(a["scope"]), storage=StorageTier.HOT,
            body=ArtifactBody.model_validate_json(json.dumps(a["body"])),
        )
        for a in day_data["artifacts"]
    ]
    ingest_artifacts_direct(envelopes, rt.radar_store, rt.ops_store, rt.clock, rt.config, stream=day_data["day"])
    for cov in day_data["coverage"]:
        rt.ops_store.record_source_health(
            SourceCoverage(
                source=cov["source"], channel=cov.get("channel", "*"),
                status=CoverageStatus(cov["status"]), collected_count=cov["collected_count"],
                expected_median=cov.get("expected_median", 0.0),
                comment_nonempty_rate=cov.get("comment_nonempty_rate"),
                subtitle_rate=cov.get("subtitle_rate"), note=cov.get("note", ""),
            ),
            int(day_data["now_ms"]),
        )


def test_multi_day_offline_replay_end_to_end(tmp_path: Path) -> None:
    fixture = json.loads((FIXTURES_DIR / "multi_day_replay.json").read_text(encoding="utf-8"))
    rt, reader, conns = _make_runtime(tmp_path)
    try:
        glossary = fixture["glossary"]
        for raw_i in fixture["intents"]:
            rt.radar_store.append_intent(IntentRecord(
                owner="user", target=raw_i["target"], kind=IntentKind(raw_i["kind"]),
                at_ms=raw_i["at_ms"], expires_ms=raw_i["expires_ms"], value=raw_i["value"],
            ))

        # --- Day 1: flash / alert + local privacy + cache-key idempotency ---
        day1 = fixture["days"][0]
        rt.clock.set_ms(day1["now_ms"])
        _ingest_day(rt, day1)
        plan1 = estimate_plan(rt.radar_store, rt.derived_store, rt.ops_store, rt.clock, rt.config)
        assert plan1.cache_misses >= 1 and plan1.within_budget

        rep1 = run_cycle(rt, day_label=day1["day"], deterministic_only=True, glossary=glossary)
        assert rep1["local_skipped_cloud"] >= 1
        assert ArtifactScope.LOCAL not in reader.seen_scopes
        assert "2026-12-14-mode_b-am" in rep1["published_issues"]
        assert "2026-12-14-mode_a-alert" in rep1["published_issues"]

        # Invariant #3: re-running read skips all cached segments with 0 new observations.
        reread = run_blind_read(rt.radar_store, rt.derived_store, reader, rt.clock, rt.config, glossary=glossary)
        assert reread.observations_saved == 0 and reread.skipped_cached >= 1

        # --- Day 2: cross-community panorama with minority counterclaim & Mode A/B ---
        day2 = fixture["days"][1]
        rt.clock.set_ms(day2["now_ms"])
        _ingest_day(rt, day2)
        rep2 = run_cycle(rt, day_label=day2["day"], deterministic_only=True, glossary=glossary)
        assert set(rep2["published_issues"]) >= {
            "2026-12-15-mode_a-pm", "2026-12-15-mode_b-am", "2026-12-15-mode_b-pm"
        }

        iss_a_pm = rt.radar_store.get_issue("2026-12-15-mode_a-pm")
        iss_b_pm = rt.radar_store.get_issue("2026-12-15-mode_b-pm")
        assert iss_a_pm is not None and iss_b_pm is not None
        assert iss_a_pm.coverage.overall_status == CoverageStatus.PARTIAL
        pano_card = next(c for c in iss_a_pm.cards if c.tier == CardTier.PANORAMA)
        assert pano_card.required_counterclaims
        assert "vs" in pano_card.headcount_contrast
        assert any(s.represents_counterclaim_id for s in pano_card.statements)

        # Clickable citations stored in radar.sqlite & exposed via HTTP API
        cits = rt.radar_store.list_citations("2026-12-15-mode_a-pm", card_id=pano_card.card_id)
        assert len(cits) >= 1
        st_code, payload = handle_api_request(
            "GET", f"/api/citations/2026-12-15-mode_a-pm/{pano_card.card_id}", "", b"", rt
        )
        assert st_code == 200 and len(payload["citations"]) >= 1
        assert payload["citations"][0]["span_end"] > payload["citations"][0]["span_start"]

        # --- Day 4 (+70h): late offline group overturn triggers `correction` card ---
        day4 = fixture["days"][2]
        rt.clock.set_ms(day4["now_ms"])
        _ingest_day(rt, day4)
        rep4 = run_cycle(rt, day_label=day4["day"], deterministic_only=True, glossary=glossary)
        iss_day4 = rt.radar_store.get_issue("2026-12-17-mode_a-pm")
        assert iss_day4 is not None
        assert any(c.tier == CardTier.CORRECTION for c in iss_day4.cards)

        # Verify Web API Watch creation (does NOT trigger BlindRead) & Ask Radar (read-only)
        w_status, w_res = handle_api_request(
            "POST",
            "/api/watches",
            "",
            json.dumps({"target": "watch_xdock_cable", "query": "0.8m 主动线", "expires_days": 5}).encode(),
            rt,
        )
        assert w_status == 201 and w_res["triggered_reread"] is False
        a_status, a_res = handle_api_request(
            "POST", "/api/ask", "", json.dumps({"query": "XDock-T4 掉盘"}).encode(), rt
        )
        assert a_status == 200 and len(a_res["hits"]) >= 1
    finally:
        for c in conns:
            c.close()


def test_cli_replay_and_http_static_serving(tmp_path: Path) -> None:
    import threading
    import urllib.request

    from inforadar.bootstrap import build_runtime, cli_main
    from inforadar.entrypoints.http.server import create_http_server

    data_root = tmp_path / "cli_shadow"
    assert cli_main(["init", "--env", "shadow", "--data-root", str(data_root)]) == 0
    rc = cli_main([
        "replay", "--offline", "--env", "shadow", "--data-root", str(data_root),
        "--fixture", str(FIXTURES_DIR / "multi_day_replay.json"),
    ])
    assert rc == 0
    assert (data_root / "reports" / "shadow_outbox.jsonl").is_file()

    rt = build_runtime(env="shadow", data_root=data_root, open_existing_dbs=True, offline=True)
    server = create_http_server(rt, host="127.0.0.1", port=0)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        for path, expected_sub in (
            ("/", "InfoRadar2"),
            ("/styles.css", ".app-shell"),
            ("/api/client.js", "requestJson"),
            ("/pages/app.js", "loadBootstrap"),
            ("/api/health", '"db_ok": true'),
            ("/api/issues?mode=mode_a", '"issues"'),
        ):
            with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=3) as resp:
                assert resp.status == 200
                text = resp.read().decode("utf-8")
                assert expected_sub in text
    finally:
        server.shutdown()
        server.server_close()
        if rt.close_fn:
            rt.close_fn()
