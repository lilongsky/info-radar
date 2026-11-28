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
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import httpx
import pytest

from app.db import Database
from scripts.verify_backup import COLLECTIONS, compare_documents, restored_points, verify_files

PROJECT = Path(__file__).resolve().parents[1]
PREVIOUS = "20261124_033000"
BATCH = "20261125_033000"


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
            if [[ "$cmd" == "python3 -"* && "$FAIL" == corrupt ]]; then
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
        "date": f'''case "$1" in
            +%Y%m%d_%H%M%S) echo {BATCH};;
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
            if [[ "$FAIL" == warming && "${@: -1}" == */readyz ]]; then
                exec "$REAL_CURL" "${@:1:$#-1}" "$TEST_READY_URL"
            fi
            case "$*" in
                */readyz)
                    [[ "$FAIL" == offline ]] && exit 7
                    [[ ( "$FAIL" == stopped || "$FAIL" == engine_down ) && ! -e "$TEST_NAS/orb-started" ]] && exit 7
                    echo ready;;
                */_ping) [[ "$FAIL" == engine_down ]] && exit 7; echo OK;;
                */collections)
                    [[ "$FAIL" == collection ]] && { echo '{"result":{"collections":[]}}'; exit 0; }
                    echo "$COLLECTION_LIST";;
                *"-X POST"*) echo "$SNAPSHOT_DESCRIPTION";;
                *"-X DELETE"*) echo '{}';;
                *" -o "*)
                    [[ "$FAIL" == download ]] && exit 7
                    case "$FAIL" in
                        short_snapshot) echo x;;
                        corrupt_snapshot) echo damage;;
                        *) echo sample;;
                    esac > "${@: -1}";;
                */) echo '{"version":"1.13.4"}';;
                *) exit 97;;
            esac
        ''',
    }
    for name, body in wrappers.items():
        tool = bin_dir / name
        tool.write_text("#!/bin/bash\n" + body + "\n")
        tool.chmod(0o700)

    def run(fail="", ready_url=""):
        env = dict(os.environ, PATH=str(bin_dir) + os.pathsep + os.environ["PATH"],
                   TEST_NAS=str(nas), TEST_BATCH=BATCH, REAL_RSYNC=shutil.which("rsync"), FAIL=fail,
                   REAL_CURL=shutil.which("curl"), TEST_READY_URL=ready_url,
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


@pytest.mark.parametrize("failure", ["database", "env", "offline", "collection", "download", "upload", "corrupt", "locked"])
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
    if failure in ("database", "env", "collection", "locked", "corrupt"):
        messages = {"database": "缺少必需数据库", "env": "缺少必需配置", "collection": "缺少必需集合",
                    "locked": "无法取得冷备锁", "corrupt": "SHA-256"}
        assert messages[failure] in result.stderr
    if failure == "offline":
        assert result.returncode == 4
        assert f"batch={BATCH}, 阶段=向量配置和 Qdrant 快照, exit=4" in result.stderr
        assert "--retry-max-time 120" in (nas / "curl.log").read_text()
    if failure == "download":
        assert "-X DELETE" in (nas / "curl.log").read_text()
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
    assert bool(verify_files(BATCH, radar, vectors)["qdrant_collections"]) == vector
    assert not verify_files(BATCH, radar, vectors)["wewe_rss_dbs"]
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


@pytest.mark.parametrize("warmup_response", [503, None])
def test_backup_waits_for_http_readiness(backup, warmup_response):
    _, nas, ptr, run = backup

    class Readiness(BaseHTTPRequestHandler):
        calls = 0

        def do_GET(self):
            type(self).calls += 1
            if self.calls < 3 and warmup_response is None:
                self.close_connection = True
                return
            self.send_response(200 if self.calls >= 3 else warmup_response)
            self.end_headers()

        def log_message(self, fmt, *args):
            pass

    with HTTPServer(("127.0.0.1", 0), Readiness) as server:
        serving = threading.Thread(target=server.serve_forever, daemon=True)
        serving.start()
        try:
            result = run("warming", f"http://127.0.0.1:{server.server_port}/readyz")
        finally:
            server.shutdown()
            serving.join()
    assert result.returncode == 0, result.stderr
    assert Readiness.calls == 3 and ptr.read_text().strip() == BATCH
    assert not (nas / "orb-started").exists()


def test_backup_starts_unavailable_engine_with_gui_running(backup):
    _, nas, ptr, run = backup
    result = run("engine_down")
    assert result.returncode == 0, result.stderr
    assert (nas / "orb-started").is_file() and ptr.read_text().strip() == BATCH


def test_backup_snapshots_each_telegram_session_and_excludes_account_locks(backup):
    repo, nas, ptr, run = backup
    sessions = repo / "data/sessions"
    sessions.mkdir()
    markers = {"tg_radar.session": 42, "tg_acc_0123abcd.session": 99}
    with ExitStack() as stack:
        writers = {}
        for name, marker in markers.items():
            writer = stack.enter_context(closing(sqlite3.connect(sessions / name)))
            writers[name] = writer
            writer.execute("PRAGMA journal_mode=WAL")
            writer.execute("PRAGMA wal_autocheckpoint=0")
            writer.execute("CREATE TABLE marker(value)")
            writer.execute("INSERT INTO marker VALUES (?)", (marker,))
            writer.commit()
            assert (sessions / f"{name}-wal").stat().st_size > 0
        for name in (".collect.lock", ".digest.lock"):
            (repo / "data" / name).touch()
        for name in (".tg-session.lock", ".tg-session-acc_0123abcd.lock"):
            lock = stack.enter_context((repo / "data" / name).open("ab"))
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        result = run()
        assert result.returncode == 0, result.stderr
        assert ptr.read_text().strip() == BATCH
        mirror = nas / "info-radar/runs" / BATCH / "data_mirror"
        assert not list(mirror.glob(".*.lock"))
        restored = mirror / "sessions"
        assert {p.name for p in restored.iterdir()} == set(markers)
        for name, marker in markers.items():
            with closing(sqlite3.connect((restored / name).as_uri() + "?immutable=1", uri=True)) as db:
                assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
                assert db.execute("SELECT value FROM marker").fetchall() == [(marker,)]
            assert writers[name].execute("SELECT value FROM marker").fetchall() == [(marker,)]


def test_backup_snapshots_we_mp_rss_databases_and_state(backup):
    repo, nas, ptr, run = backup
    data = repo / "data/we-mp-rss"
    (data / "archive").mkdir(parents=True)
    for directory in ("cache", "weread-chrome-profile", "logs"):
        cache = data / directory
        cache.mkdir()
        (cache / "scratch.db").write_bytes(b"transient data")
    state_files = {"wx.lic": b"token_data: {}\n", "key.lic": b"encrypted cookie fixture"}
    for name, content in state_files.items():
        (data / name).write_bytes(content)

    with closing(sqlite3.connect(data / "db.db")) as writer:
        writer.execute("PRAGMA journal_mode=WAL")
        writer.execute("PRAGMA wal_autocheckpoint=0")
        writer.execute("CREATE TABLE marker(value)")
        writer.execute("INSERT INTO marker VALUES (42)")
        writer.commit()
        assert (data / "db.db-wal").stat().st_size > 0
        with closing(sqlite3.connect(data / "archive/db.db")) as archive:
            archive.execute("CREATE TABLE marker(value)")
            archive.execute("INSERT INTO marker VALUES (17)")
            archive.commit()

        result = run()
        assert result.returncode == 0, result.stderr
        assert ptr.read_text().strip() == BATCH
        assert writer.execute("SELECT value FROM marker").fetchall() == [(42,)]

    radar, vectors = (nas / side / "runs" / BATCH for side in ("info-radar", "infra-qdrant"))
    doc = verify_files(BATCH, radar, vectors)
    assert set(doc["we_mp_rss_dbs"]) == {"db.db", "archive/db.db"}
    assert doc["we_mp_rss_state_files"] == {
        name: hashlib.sha256(content).hexdigest() for name, content in state_files.items()
    }
    assert not (radar / "data_mirror/we-mp-rss").exists()
    snapshots = radar / "we_mp_rss_db"
    assert {p.relative_to(snapshots).as_posix() for p in snapshots.rglob("*") if p.is_file()} == set(doc["we_mp_rss_dbs"])
    for name, value in (("db.db", 42), ("archive/db.db", 17)):
        with closing(sqlite3.connect((snapshots / name).as_uri() + "?immutable=1", uri=True)) as db:
            assert db.execute("SELECT value FROM marker").fetchall() == [(value,)]
    for name, content in state_files.items():
        path = radar / "we_mp_rss_state" / name
        assert path.read_bytes() == content
        assert path.stat().st_mode & 0o777 == 0o600

    for path in (snapshots / "archive/db.db", radar / "we_mp_rss_state/wx.lic"):
        content = path.read_bytes()
        path.write_bytes(b"damaged snapshot")
        with pytest.raises(ValueError, match="SHA-256"):
            verify_files(BATCH, radar, vectors)
        path.write_bytes(content)


def test_backup_verifies_legacy_manifest_and_wewe_db(backup):
    repo, nas, _, run = backup
    source = repo / "data/wewe-rss/wewe-rss.db"
    source.parent.mkdir()
    with closing(sqlite3.connect(source)) as writer:
        writer.execute("CREATE TABLE marker(value)")
        writer.commit()
    result = run()
    assert result.returncode == 0, result.stderr

    radar, vectors = (nas / side / "runs" / BATCH for side in ("info-radar", "infra-qdrant"))
    manifest = json.loads((radar / "manifest.json").read_text())
    for new_key in ("we_mp_rss_dbs", "we_mp_rss_state_files"):
        manifest.pop(new_key)
    for side in (radar, vectors):
        (side / "manifest.json").write_text(json.dumps(manifest))
    assert set(verify_files(BATCH, radar, vectors)["wewe_rss_dbs"]) == {source.name}
    (radar / "wewe_rss_db" / source.name).write_bytes(b"damaged legacy snapshot")
    with pytest.raises(ValueError, match="SHA-256"):
        verify_files(BATCH, radar, vectors)


@pytest.mark.parametrize("name", ["sessions/telegram.session", "we-mp-rss/archive/db.db"])
def test_invalid_source_database_blocks_publication(backup, name):
    repo, nas, ptr, run = backup
    source = repo / "data" / name
    source.parent.mkdir(parents=True)
    source.write_bytes(b"not a database")
    result = run()
    assert result.returncode != 0 and ptr.read_text().strip() == PREVIOUS
    assert not (nas / "info-radar/runs" / BATCH).exists()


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


@pytest.mark.parametrize("failure", ["short_snapshot", "corrupt_snapshot"])
def test_backup_checks_source_snapshot_before_publishing(backup, failure):
    _, nas, ptr, run = backup
    result = run(failure)
    assert result.returncode != 0
    assert ptr.read_text().strip() == PREVIOUS
    assert not (nas / "info-radar/runs" / BATCH).exists()
    assert "-X DELETE" in (nas / "curl.log").read_text()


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
    assert run(failure).returncode != 0
    assert marker.read_text().strip() == "20261125 " + dependency
    assert ptr.read_text().strip() == PREVIOUS

    monkeypatch.setenv("XPC_SERVICE_NAME", "com.inforadar.collect")
    settings = Settings(repo, {})
    ready = False
    requests = []

    def resume(command, **options):
        requests.append(command)
        with monkeypatch.context() as job:
            job.setenv("XPC_SERVICE_NAME", "com.inforadar.backup")
            assert run().returncode == 0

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
    assert not marker.exists() and ptr.read_text().strip() == BATCH
    radar, vectors = [nas / side / "runs" / BATCH for side in ("info-radar", "infra-qdrant")]
    assert "data_mirror/.backup-retry" not in verify_files(BATCH, radar, vectors)["mirror_files"]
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
    assert run("offline").returncode == 4
    settings = Settings(repo, {})
    monkeypatch.setattr(collect, "_backup_dependency_ready", lambda _: pytest.fail("unexpected network probe"))
    collect.retry_pending_backup(settings, datetime(2026, 11, 25, 9))
    monkeypatch.setenv("XPC_SERVICE_NAME", "com.inforadar.collect")
    collect.retry_pending_backup(settings, datetime(2026, 11, 26, 0))
    assert marker.exists()
    assert run("collection").returncode != 0
    assert not marker.exists() and ptr.read_text().strip() == PREVIOUS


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
