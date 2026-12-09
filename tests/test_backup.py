"""Run the deployed zsh script against temporary project data and a local NAS double."""
from contextlib import ExitStack, closing
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys

import httpx
import pytest

from app.db import Database
from scripts.verify_backup import COLLECTIONS, compare_documents, restored_points, verify_files

PROJECT = Path(__file__).resolve().parents[1]
PREVIOUS = "20261124_033000"
BATCH = "20261125_033000"
RECOVERY = "20261125_093800"


@pytest.fixture
def backup(tmp_path):
    repo = tmp_path / "project"
    (repo / "scripts").mkdir(parents=True)
    script = repo / "scripts/backup_to_nas.sh"
    shutil.copy(PROJECT / "scripts/backup_to_nas.sh", script)
    shutil.copy(PROJECT / "scripts/verify_backup.py", repo / "scripts")
    (repo / ".venv/bin").mkdir(parents=True)
    (repo / ".venv/bin/python").write_text(f'#!/bin/sh\nexec "{sys.executable}" "$@"\n')
    (repo / ".venv/bin/python").chmod(0o700)
    (repo / "config").mkdir()
    (repo / "config/test.yaml").write_text("key: value")
    (repo / "data").mkdir()
    (repo / ".env").write_text("MEMORY_VECTOR_ENABLED=true\n")
    Database(repo / "data/radar.db").initialize()
    nas = tmp_path / "nas"
    nas.mkdir()
    ptr = nas / "macmini-latest-batch.txt"
    ptr.write_text(PREVIOUS + "\n")
    for dest in ("info-radar", "infra-qdrant"):
        (nas / dest / "runs" / PREVIOUS).mkdir(parents=True)

    # No subprocess in this harness can contact the configured NAS, Qdrant or OrbStack.
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    wrappers = {
        "ssh": r'''
            cmd="${!#}"
            [[ "$cmd" == find\ * ]] && exit 0
            mount_command="mountpoint -q /mnt/backup"
            if [[ "$cmd" == "$mount_command"* && "$FAIL" == nas_* ]]; then
                echo probe >> "$TEST_NAS/probes"
                case "$FAIL" in
                    nas_warming) [[ $(wc -l < "$TEST_NAS/probes") -ge 3 ]] || exit 255;;
                    nas_unmounted) exit 32;;
                esac
            fi
            cmd=${cmd//"$mount_command"/true}
            if [[ "$cmd" == "python3 -"* && ( "$FAIL" == corrupt || "$FAIL" == degraded_corrupt ) ]]; then
                echo corrupt > "$TEST_NAS/info-radar/runs/$TEST_BATCH/env.backup"
            fi
            /bin/sh -ec "${cmd//\/mnt\/backup\/backups/$TEST_NAS}"
        ''',
        "rsync": r'''
            args=()
            for arg in "$@"; do
                if [[ "$arg" == nas-backup:* ]]; then
                    [[ "$FAIL" == upload && "$arg" == */infra-qdrant/* ]] && exit 23
                    arg="${arg#nas-backup:}"
                fi
                args+=("${arg//\/mnt\/backup\/backups/$TEST_NAS}")
            done
            exec "$REAL_RSYNC" "${args[@]}"
        ''',
        "scp": "exit 99",
        "sleep": '[[ "$FAIL" == nas_* ]] || exec /bin/sleep "$@"',
        "date": '''case "$1" in
            +%Y%m%d_%H%M%S) echo "$TEST_BATCH";;
            +%u) [[ "$FAIL" == weekly* ]] && echo 7 || echo 3;;
            +%Y-%m-%d) echo 2026-11-29;;
            *) /bin/date "$@";;
        esac''',
        "cp": '''
            if [[ "$FAIL" == weekly_partial && "$2" == */weekly_radar_*.tmp.* ]]; then
                echo partial > "$2"
                exit 1
            fi
            exec /bin/cp "$@"
        ''',
        "orbctl": '''
            case "$1" in
                status) if [[ "$FAIL" == stopped ]]; then echo Stopped; exit 1; fi; echo Running;;
                start) touch "$TEST_NAS/orb-started";;
                *) exit 98;;
            esac
        ''',
        "curl": r'''
            echo "$*" >> "$TEST_NAS/curl.log"
            case "$*" in
                */readyz)
                    [[ "$FAIL" == offline || "$FAIL" == degraded_corrupt ]] && exit 7
                    [[ "$FAIL" == warming_* && "$*" != *" --retry "* ]] && exit "${FAIL#warming_}"
                    [[ ( "$FAIL" == stopped || "$FAIL" == engine_down ) && ! -e "$TEST_NAS/orb-started" ]] && exit 7
                    echo ready;;
                */_ping) [[ "$FAIL" == engine_down ]] && exit 7; echo OK;;
                */collections)
                    [[ "$FAIL" == collection ]] && { echo '{"result":{"collections":[]}}'; exit 0; }
                    echo "$COLLECTION_LIST";;
                *"-X POST"*)
                    [[ "$FAIL" == snapshot_create && "$*" == */info_radar_events/* ]] && exit 22
                    echo "$SNAPSHOT_DESCRIPTION";;
                *"-X DELETE"*) echo '{}';;
                *" -o "*)
                    snapshot=sample
                    if [[ "$*" == */info_radar_events/* ]]; then
                        case "$FAIL" in
                            download) exit 7;;
                            short_snapshot) snapshot=x;;
                            corrupt_snapshot) snapshot=damage;;
                        esac
                    fi
                    echo "$snapshot" > "${@: -1}";;
                */) echo '{"version":"1.13.4"}';;
                *) exit 97;;
            esac
        ''',
    }
    for name, body in wrappers.items():
        tool = bin_dir / name
        tool.write_text("#!/bin/bash\n" + body + "\n")
        tool.chmod(0o700)

    def run(fail="", *, batch=BATCH):
        env = dict(os.environ, PATH=str(bin_dir) + os.pathsep + os.environ["PATH"],
                   TEST_NAS=str(nas), TEST_BATCH=batch, REAL_RSYNC=shutil.which("rsync"), FAIL=fail,
                   SNAPSHOT_DESCRIPTION=json.dumps({"result": {"name": "test.snapshot", "size": 7,
                       "checksum": hashlib.sha256(b"sample\n").hexdigest()}}),
                   COLLECTION_LIST=json.dumps({"result": {"collections": [{"name": c} for c in COLLECTIONS]}}))
        return subprocess.run(["/bin/zsh", str(script)], env=env, capture_output=True, text=True, timeout=30)

    return repo, nas, ptr, run


@pytest.mark.parametrize("failure", ["nas_warming", "nas_unmounted"])
def test_backup_waits_for_the_nas_mount(backup, failure):
    _, nas, ptr, run = backup
    result = run(failure)
    assert len((nas / "probes").read_text().splitlines()) >= 3
    if failure == "nas_warming":
        assert result.returncode == 0, result.stderr
        assert ptr.read_text().strip() == BATCH
    else:
        assert result.returncode != 0 and ptr.read_text().strip() == PREVIOUS
        assert not (nas / "curl.log").exists()
        assert not (nas / "info-radar/runs" / BATCH).exists()


@pytest.mark.parametrize("pointer", [None, "", "broken-pointer"])
def test_verified_backup_can_replace_missing_or_damaged_pointer(backup, pointer):
    _, nas, ptr, run = backup
    old_file = nas / "info-radar/runs" / PREVIOUS / "original"
    old_file.write_text("existing batch")
    if pointer is None:
        ptr.unlink()
    else:
        ptr.write_text(pointer)
    result = run()
    assert result.returncode == 0, result.stderr
    assert ptr.read_text().strip() == BATCH
    assert old_file.read_text() == "existing batch"
    verify_files(BATCH, *(nas / side / "runs" / BATCH for side in ("info-radar", "infra-qdrant")))


def test_nas_pointer_io_failure_aborts_before_snapshots(backup):
    _, nas, ptr, run = backup
    ptr.unlink()
    ptr.mkdir()  # cat fails on a directory even when the test runs as an administrator.
    result = run()
    assert result.returncode != 0 and ptr.is_dir()
    assert not (nas / "curl.log").exists()
    assert not (nas / "info-radar/runs" / BATCH).exists()


@pytest.mark.parametrize("damage", ["empty", "unrelated", "orphan"])
def test_invalid_radar_database_keeps_previous_publication(backup, damage):
    repo, nas, ptr, run = backup
    path = repo / "data/radar.db"
    if damage in {"empty", "unrelated"}:
        path.write_bytes(b"")
    with sqlite3.connect(path) as db:
        if damage == "unrelated":
            db.execute("CREATE TABLE other_project(id INTEGER PRIMARY KEY)")
        if damage == "orphan":
            db.execute("PRAGMA foreign_keys=OFF")
            db.execute("INSERT INTO event_items VALUES ('lost-event', 'lost-item')")
        assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
    result = run()
    assert result.returncode != 0 and "雷达库" in result.stderr
    assert ptr.read_text().strip() == PREVIOUS
    assert not (nas / "curl.log").exists()
    assert not (nas / "info-radar/runs" / BATCH).exists()


@pytest.mark.parametrize("failure", ["database", "env", "upload", "corrupt", "degraded_corrupt", "locked"])
def test_failed_backup_keeps_pointer(backup, failure):
    repo, nas, ptr, run = backup
    if failure in ("database", "env"):
        (repo / {"database": "data/radar.db", "env": ".env"}[failure]).unlink()
    with (repo / "data/.backup.lock").open("a") as lock:
        if failure == "locked":
            fcntl.lockf(lock, fcntl.LOCK_EX)
        result = run(failure)
    assert result.returncode != 0 and ptr.read_text().strip() == PREVIOUS
    assert not list((repo / "data").glob(".backup_stage*"))
    messages = {"database": "缺少必需数据库", "env": "缺少必需配置", "locked": "无法取得冷备锁",
                "corrupt": "SHA-256", "degraded_corrupt": "SHA-256"}
    if failure in messages:
        assert messages[failure] in result.stderr
    if failure == "degraded_corrupt":
        assert "WARN: Qdrant 备份降级" in result.stderr
    if failure == "upload":
        assert (nas / "info-radar/runs" / BATCH / "manifest.json").is_file()
        assert not (nas / "infra-qdrant/runs" / BATCH / "manifest.json").exists()


@pytest.mark.parametrize("vector", [False, True])
def test_backup_recovery_and_batch_collision(backup, vector):
    repo, nas, ptr, run = backup
    if not vector:
        (repo / ".env").write_text("MEMORY_VECTOR_ENABLED=false\n")
    result = run("stopped")
    assert result.returncode == 0, result.stderr
    assert ptr.read_text().strip() == BATCH
    assert (nas / "orb-started").exists() == vector
    assert (nas / "curl.log").exists() == vector
    radar, vectors = [nas / side / "runs" / BATCH for side in ("info-radar", "infra-qdrant")]
    doc = verify_files(BATCH, radar, vectors)
    assert doc["qdrant_status"] == ("healthy" if vector else "disabled") and doc["qdrant_reason"] is None
    assert bool(doc["qdrant_collections"]) == vector
    # A same-second run must leave the original published contents intact.
    (repo / ".env").write_text("MEMORY_VECTOR_ENABLED=false\nNEW=1\n")
    assert run().returncode != 0
    verify_files(BATCH, radar, vectors)
    config = radar / "config_mirror/test.yaml"
    config.unlink()
    with pytest.raises(ValueError, match="文件清单不完整"):
        verify_files(BATCH, radar, vectors)
    config.write_text("key: value")
    (radar / "env.backup").write_text("damaged")
    with pytest.raises(ValueError, match="SHA-256"):
        verify_files(BATCH, radar, vectors)
    if vector:
        col_name, snap_info = next(iter(doc["qdrant_collections"].items()))
        snapshot = vectors / "collections" / col_name / snap_info["file"]
        snap_bytes = snapshot.read_bytes()
        snapshot.write_bytes(b"damaged qdrant snapshot")
        with pytest.raises(ValueError, match="SHA-256"):
            verify_files(BATCH, radar, vectors)
        snapshot.write_bytes(snap_bytes)


@pytest.mark.parametrize("curl_exit", [22, 52], ids=["http-503", "empty-reply"])
def test_backup_waits_for_http_readiness(backup, curl_exit):
    _, nas, ptr, run = backup
    result = run(f"warming_{curl_exit}")
    assert result.returncode == 0, result.stderr
    assert ptr.read_text().strip() == BATCH
    probe, retries = [line for line in (nas / "curl.log").read_text().splitlines() if line.endswith("/readyz")]
    assert "--retry " not in probe
    assert "--retry 24" in retries and "--retry-all-errors" in retries and "--retry-max-time 120" in retries
    assert not (nas / "orb-started").exists()
    radar, vectors = (nas / side / "runs" / BATCH for side in ("info-radar", "infra-qdrant"))
    assert verify_files(BATCH, radar, vectors)["qdrant_status"] == "healthy"


def test_backup_starts_unavailable_engine_with_gui_running(backup):
    _, nas, ptr, run = backup
    result = run("engine_down")
    assert result.returncode == 0, result.stderr
    assert (nas / "orb-started").is_file() and ptr.read_text().strip() == BATCH


def test_incremental_backup_detects_same_size_same_mtime_changes(backup):
    repo, nas, _, run = backup
    source = repo / "config/test.yaml"
    previous = nas / "info-radar/runs" / PREVIOUS / "config_mirror/test.yaml"
    previous.parent.mkdir()
    previous.write_text("key: stale")
    shutil.copystat(source, previous)
    assert previous.stat().st_size == source.stat().st_size
    result = run()
    assert result.returncode == 0, result.stderr
    assert (nas / "info-radar/runs" / BATCH / "config_mirror/test.yaml").read_bytes() == source.read_bytes()
    assert previous.read_text() == "key: stale"


@pytest.mark.parametrize("failure", ["weekly_partial", "weekly_ok"])
def test_weekly_archive_replacement(backup, failure):
    _, nas, ptr, run = backup
    archive = nas / "info-radar/weekly_radar_2026-11-29.db"
    archive.write_bytes(b"previous weekly archive")
    result = run(failure)
    if failure == "weekly_partial":
        assert result.returncode != 0 and ptr.read_text().strip() == PREVIOUS
        assert "阶段=周归档, exit=1" in result.stderr
        assert archive.read_bytes() == b"previous weekly archive"
    else:
        assert result.returncode == 0, result.stderr
        assert archive.read_bytes() == (nas / "info-radar/runs" / BATCH / "radar.db").read_bytes()
        assert ptr.read_text().strip() == BATCH
    assert not list(archive.parent.glob("weekly_radar_*.tmp.*"))


def test_blank_vector_setting_uses_enabled_default(backup):
    repo, nas, _, run = backup
    (repo / ".env").write_text('MEMORY_VECTOR_ENABLED="  "\n')
    result = run()
    assert result.returncode == 0, result.stderr
    radar, vectors = [nas / side / "runs" / BATCH for side in ("info-radar", "infra-qdrant")]
    assert verify_files(BATCH, radar, vectors)["memory_vector_enabled"] is True


@pytest.mark.parametrize(("failure", "reason", "deleted"), [
    pytest.param("offline", "Qdrant 就绪等待超时", [], id="offline"),
    pytest.param("collection", "缺少必需集合", [], id="collection"),
    pytest.param("snapshot_create", "快照创建", ["items"], id="create"),
    pytest.param("download", "快照下载", ["items", "events"], id="download"),
    pytest.param("short_snapshot", "下载长度", ["items", "events"], id="short-snapshot"),
    pytest.param("corrupt_snapshot", "源端 SHA-256", ["items", "events"], id="corrupt-snapshot"),
])
def test_backup_publishes_truth_when_qdrant_degrades(backup, failure, reason, deleted):
    repo, nas, ptr, run = backup
    result = run(failure)
    assert result.returncode == 0, result.stderr
    assert ptr.read_text().strip() == BATCH
    assert "WARN: Qdrant 备份降级" in result.stderr and reason in result.stderr
    assert not list((repo / "data").glob(".backup_stage*"))
    curl_log = (nas / "curl.log").read_text()
    if failure == "offline":
        assert "--retry-max-time 120" in curl_log
    assert [line.split("/")[-3] for line in curl_log.splitlines() if "-X DELETE" in line] == [
        "info_radar_" + name for name in deleted
    ]

    radar, vectors = (nas / side / "runs" / BATCH for side in ("info-radar", "infra-qdrant"))
    assert not vectors.exists()
    doc = verify_files(BATCH, radar, vectors)
    assert doc["memory_vector_enabled"] is True and doc["qdrant_status"] == "degraded"
    assert reason in doc["qdrant_reason"]
    assert doc["required_info_radar_collections"] == [] and doc["qdrant_collections"] == {}


def test_degraded_backup_verifies_each_truth_file(backup):
    repo, nas, _, run = backup
    note = repo / "data/memory/topics/example.md"
    note.parent.mkdir(parents=True)
    note.write_text("Memory fixture")
    result = run("offline")
    assert result.returncode == 0, result.stderr

    radar, vectors = (nas / side / "runs" / BATCH for side in ("info-radar", "infra-qdrant"))
    doc = verify_files(BATCH, radar, vectors)
    assert doc["qdrant_status"] == "degraded"
    assert set(doc["memory_files"]) == {"data_mirror/memory/topics/example.md"}
    for name in ("radar.db", "env.backup", "config_mirror/test.yaml", *doc["memory_files"]):
        path = radar / name
        contents = path.read_bytes()
        path.write_bytes(b"damaged truth file")
        with pytest.raises(ValueError, match="SHA-256"):
            verify_files(BATCH, radar, vectors)
        path.write_bytes(contents)


def test_restore_checks_ids_and_payload_across_pages_even_when_counts_match():
    pages = []
    expected = {i: {"memory_id": i, "title": "title", "text": f"content {i}"} for i in (1, 2, 3)}

    def scroll(request):
        query = json.loads(request.content)
        pages.append(query.get("offset"))
        assert query["with_payload"] == ["memory_id", "title", "text"] and not query["with_vector"]
        ids, offset = ([1, 2], 4) if query.get("offset") is None else ([4], None)
        points = [{"id": i, "payload": expected.get(i)} for i in ids]
        if 2 in ids:
            points[1]["payload"] = {**expected[2], "text": "previous revision"}
        return httpx.Response(200, json={"result": {"points": points, "next_page_offset": offset}})

    with httpx.Client(base_url="http://test", transport=httpx.MockTransport(scroll)) as client:
        count, differences = compare_documents(expected, restored_points(client, "info_radar_items"))
    assert pages == [None, 4] and count == 3
    assert differences == {"missing": 1, "extra": 1, "stale_payload": 1}


@pytest.mark.parametrize("failure,dependency", [("offline", "qdrant"), ("nas_unmounted", "nas")])
def test_scheduled_outage_recovers_after_a_later_collection(backup, monkeypatch, failure, dependency):
    from datetime import datetime
    from app.config import Settings
    from app.jobs import collect

    repo, nas, ptr, run = backup
    marker = repo / "data/.backup-retry"
    monkeypatch.setenv("XPC_SERVICE_NAME", "com.inforadar.backup")
    outage = run(failure)
    if failure == "offline":
        assert outage.returncode == 0, outage.stderr
        assert ptr.read_text().strip() == BATCH
    else:
        assert outage.returncode != 0 and ptr.read_text().strip() == PREVIOUS
    assert marker.read_text().strip() == "20261125 " + dependency

    monkeypatch.setenv("XPC_SERVICE_NAME", "com.inforadar.collect")
    settings = Settings(repo, {})
    ready = False
    requests = []

    def resume(command, **options):
        requests.append(command)
        with monkeypatch.context() as job:
            job.setenv("XPC_SERVICE_NAME", "com.inforadar.backup")
            assert run(batch=RECOVERY).returncode == 0

    monkeypatch.setattr(collect, "_backup_dependency_ready", lambda name: ready and name == dependency)
    monkeypatch.setattr(collect, "run_command", resume)
    today = datetime(2026, 11, 25, 9, 38)
    collect.retry_pending_backup(settings, today)
    assert not requests and marker.exists()
    ready = True
    # Exercise the same CLI entry point and job identity used by launchd.
    class TestDate(collect.date):
        @classmethod
        def today(cls):
            return today.date()

    monkeypatch.setattr(collect, "date", TestDate)
    monkeypatch.setattr(collect.Settings, "load", lambda: settings)
    monkeypatch.setattr(collect, "run", lambda *_, allow_vision: {"indexed": 0})
    monkeypatch.setattr(sys, "argv", ["collect"])
    collect.main()
    assert requests == [["launchctl", "kickstart", f"gui/{os.getuid()}/com.inforadar.backup"]]
    assert not marker.exists() and ptr.read_text().strip() == RECOVERY
    radar, vectors = [nas / side / "runs" / RECOVERY for side in ("info-radar", "infra-qdrant")]
    doc = verify_files(RECOVERY, radar, vectors)
    assert doc["qdrant_status"] == "healthy"
    assert "data_mirror/.backup-retry" not in doc["mirror_files"]
    assert not (radar / "data_mirror/.backup-retry").exists()
    collect.retry_pending_backup(settings, today)
    assert len(requests) == 1


def test_backup_retry_ignores_old_markers_manual_runs_and_permanent_failures(backup, monkeypatch):
    from datetime import datetime
    from app.config import Settings
    from app.jobs import collect

    repo, _, ptr, run = backup
    marker = repo / "data/.backup-retry"
    monkeypatch.setenv("XPC_SERVICE_NAME", "com.inforadar.backup")
    assert run("offline").returncode == 0
    settings = Settings(repo, {})
    monkeypatch.setattr(collect, "_backup_dependency_ready", lambda _: pytest.fail("unexpected network probe"))
    collect.retry_pending_backup(settings, datetime(2026, 11, 25, 9))
    monkeypatch.setenv("XPC_SERVICE_NAME", "com.inforadar.collect")
    collect.retry_pending_backup(settings, datetime(2026, 11, 26, 0))
    assert marker.exists()
    assert run("corrupt", batch=RECOVERY).returncode != 0
    assert not marker.exists() and ptr.read_text().strip() == BATCH


@pytest.mark.parametrize("failure", ["probe", "kickstart"])
def test_backup_retry_request_is_retriable_if_service_check_or_launchd_fails(backup, monkeypatch, failure):
    from datetime import date
    from app.config import Settings
    from app.jobs import collect

    repo, _, ptr, _ = backup
    monkeypatch.setenv("XPC_SERVICE_NAME", "com.inforadar.collect")
    marker = repo / "data/.backup-retry"
    marker.write_text("20261125 nas\n")
    commands = []

    def unavailable(command, **options):
        commands.append(command[0])
        if command[0] == "ssh":
            if failure == "probe":
                raise subprocess.TimeoutExpired(command, 5)
            return subprocess.CompletedProcess(command, 0)
        raise subprocess.CalledProcessError(1, command)

    monkeypatch.setattr(collect, "run_command", unavailable)
    collect.retry_pending_backup(Settings(repo, {}), date(2026, 11, 25))
    assert commands == (["ssh"] if failure == "probe" else ["ssh", "launchctl"])
    assert marker.read_text() == "20261125 nas\n" and ptr.read_text().strip() == PREVIOUS
