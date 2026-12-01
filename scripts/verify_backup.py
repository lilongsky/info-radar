"""从 NAS 只读拉取同一批次，在临时目录和独立 Qdrant 中做恢复演练。"""
import argparse
from contextlib import closing, contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time


NAS_ROOT = "/mnt/backup/backups"
COLLECTIONS = {"info_radar_" + name for name in ("items", "events", "entities", "feedbacks")}
RADAR_TABLES = {"raw_items", "events", "event_items", "entities", "feedbacks", "reports",
                "channel_watermarks", "memory_notes", "push_subscriptions", "job_state"}
SSH = ["ssh", "-oBatchMode=yes", "-oConnectTimeout=10"]


def output(*args, timeout=180):
    return subprocess.check_output(args, text=True, timeout=timeout).strip()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def verify_file(root, name, digest):
    path = root / name
    if path.resolve() != path or not path.is_relative_to(root) or not path.is_file():
        raise ValueError("清单文件路径无效")
    if sha256_file(path) != digest:
        raise ValueError("备份文件 SHA-256 校验失败")
    return path


def check_database(path, *, radar=False):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
        if db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
            raise ValueError("SQLite 完整性检查失败")
        if radar:
            tables = {name for name, in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            if not RADAR_TABLES.issubset(tables):
                raise ValueError("雷达库缺少必需数据表")
            if db.execute("PRAGMA foreign_key_check").fetchone() is not None:
                raise ValueError("雷达库存在失效的外键引用")


def verify_files(batch, radar, vectors):
    doc = json.loads((radar / "manifest.json").read_text(encoding="utf-8"))
    enabled = doc.get("memory_vector_enabled", True)
    if not isinstance(enabled, bool):
        raise ValueError("清单中的向量开关无效")
    qdrant_status = doc.get("qdrant_status", "healthy" if enabled else "disabled")
    if qdrant_status not in (("healthy", "degraded") if enabled else ("disabled",)):
        raise ValueError("清单中的 Qdrant 状态与向量开关不匹配")

    vectors_manifest = vectors / "manifest.json"
    if doc["batch"] != batch or (
        (qdrant_status != "degraded" or vectors_manifest.exists())
        and doc != json.loads(vectors_manifest.read_text(encoding="utf-8"))
    ):
        raise ValueError("批次号或双侧清单不一致")
    check_database(verify_file(radar, "radar.db", doc["radar_db_sha256"]), radar=True)
    verify_file(radar, "env.backup", doc["env_backup_sha256"])
    for name, info in doc.get("wewe_rss_dbs", {}).items():
        if Path(name).name != name or not name.endswith(".db"):
            raise ValueError("WeWe-RSS 库名无效")
        check_database(verify_file(radar / "wewe_rss_db", name, info["sha256"]))
    for name, info in doc.get("we_mp_rss_dbs", {}).items():
        path = Path(name)
        if path.is_absolute() or path.as_posix() != name or not name.endswith(".db"):
            raise ValueError("we-mp-rss 库路径无效")
        check_database(verify_file(radar / "we_mp_rss_db", name, info["sha256"]))
    for name, digest in doc.get("we_mp_rss_state_files", {}).items():
        if name not in {"wx.lic", "key.lic"}:
            raise ValueError("we-mp-rss 授权状态文件名无效")
        verify_file(radar / "we_mp_rss_state", name, digest)
    if "mirror_files" in doc:
        mirrored = {p.relative_to(radar).as_posix()
                    for directory in ("config_mirror", "data_mirror")
                    for p in (radar / directory).rglob("*") if not p.is_symlink() and p.is_file()}
        if mirrored != set(doc["mirror_files"]):
            raise ValueError("配置或数据镜像文件清单不完整")
        for name, digest in doc["mirror_files"].items():
            verify_file(radar, name, digest)
    for name, digest in doc.get("memory_files", {}).items():
        if not Path(name).is_relative_to("data_mirror/memory"):
            raise ValueError("记忆文件路径无效")
        verify_file(radar, name, digest)

    expected = COLLECTIONS if qdrant_status == "healthy" else set()
    if set(doc["qdrant_collections"]) != expected or set(doc.get("required_info_radar_collections", expected)) != expected:
        raise ValueError("快照集合与雷达必需集合不匹配")
    if qdrant_status == "healthy" and not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", doc.get("qdrant_version") or ""):
        raise ValueError("缺少有效的 Qdrant 版本")
    for col, snap in doc["qdrant_collections"].items():
        if Path(snap["file"]).name != snap["file"] or not snap["file"].endswith(".snapshot"):
            raise ValueError("无效的快照文件名")
        verify_file(vectors / "collections" / col, snap["file"], snap["sha256"])
    return doc


@contextmanager
def isolated_qdrant(version):
    import httpx

    orb = Path.home() / ".orbstack"
    executable = shutil.which("docker") or orb / "bin/docker"
    if not os.access(executable, os.X_OK):
        raise RuntimeError("未找到本机 Docker 客户端，无法启动隔离演练容器")
    docker = [str(executable)]
    socket = orb / "run/docker.sock"
    if socket.is_socket():
        docker.extend(["--host", "unix://" + str(socket)])
    container = output(*docker, "run", "--pull=never", "--rm", "-d", "-p",
                       "127.0.0.1::6333", f"qdrant/qdrant:v{version}")
    try:
        address = output(*docker, "port", container, "6333/tcp")
        if not re.fullmatch(r"127\.0\.0\.1:[0-9]+", address):
            raise ValueError("演练容器未独占本机回环端口")
        with httpx.Client(base_url="http://" + address, trust_env=False, timeout=120) as client:
            for _ in range(60):
                try:
                    if client.get("/readyz", timeout=1).is_success:
                        break
                except httpx.TransportError:
                    pass
                time.sleep(0.5)
            else:
                raise RuntimeError("演练容器未就绪")
            if client.get("/").raise_for_status().json()["version"] != version:
                raise ValueError("演练容器与备份版本不匹配")
            yield client
    finally:
        subprocess.run([*docker, "rm", "-f", "-v", container], check=True, stdout=subprocess.DEVNULL, timeout=30)


def upload_snapshot(client, col, path):
    with path.open("rb") as stream:
        result = client.post(f"/collections/{col}/snapshots/upload", params={"priority": "snapshot"},
                             files={"snapshot": (path.name, stream)}).raise_for_status().json()
    if result.get("result") is not True or result.get("status") != "ok":
        raise RuntimeError(f"{col} 快照恢复失败")


def restored_points(client, collection):
    body = {"limit": 256, "with_payload": ["memory_id", "title", "text"], "with_vector": False}
    while True:
        result = client.post(f"/collections/{collection}/points/scroll", json=body).raise_for_status().json()["result"]
        yield from result["points"]
        offset = result["next_page_offset"]
        if offset is None:
            break
        if not result["points"] or offset == body.get("offset"):
            raise ValueError("Qdrant 分页读取未推进")
        body["offset"] = offset


def compare_documents(documents, actual):
    remaining = {key: row for key, row in documents.items() if row["text"].strip()}
    total = extra = stale = 0
    for point in actual:
        total += 1
        row = remaining.pop(point["id"], None)
        if row is None:
            extra += 1
        elif any((point.get("payload") or {}).get(key) != row[key] for key in ("memory_id", "title", "text")):
            stale += 1
    return total, {"missing": len(remaining), "extra": extra, "stale_payload": stale}


def restore_vectors(doc, vectors, radar):
    if not doc["qdrant_collections"]:
        return {}, {}
    # NAS --verify-files runs on the system Python. Only the local restore uses the app.
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from app.db import Database
    from app.memory.markdown_store import MarkdownStore
    from app.vector_store import VectorStore

    db = Database(radar / "radar.db")
    notes = MarkdownStore(radar / "data_mirror/memory", db)
    with isolated_qdrant(doc["qdrant_version"]) as client:
        counts, differences = {}, {}
        for kind, documents in VectorStore.truth_documents(db, notes):
            col = "info_radar_" + kind
            snap = doc["qdrant_collections"][col]
            upload_snapshot(client, col, vectors / "collections" / col / snap["file"])
            counts[col], delta = compare_documents(documents, restored_points(client, col))
            if any(delta.values()):
                differences[col] = delta
        return counts, differences


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify-files", nargs=2, type=Path, metavar=("RADAR", "VECTORS"),
                        help="只读校验指定批次目录，不启动容器")
    parser.add_argument("batch", nargs="?", help="默认读取当前已发布批次")
    args = parser.parse_args()
    os.umask(0o077)
    if args.verify_files and not args.batch:
        parser.error("--verify-files 需要明确指定批次号")
    batch = args.batch or output(*SSH, "nas-backup", f"mountpoint -q /mnt/backup && cat {NAS_ROOT}/macmini-latest-batch.txt")
    if not re.fullmatch(r"[0-9]{8}_[0-9]{6}", batch):
        raise ValueError("无效的 NAS 批次号")
    if args.verify_files:
        verify_files(batch, *(path.resolve() for path in args.verify_files))
        print(f"批次 {batch} 的清单、文件哈希和 SQLite 完整性已校验")
        return
    with tempfile.TemporaryDirectory(prefix="inforadar-restore-") as directory:
        root = Path(directory).resolve()
        radar, vectors = root / "info-radar", root / "infra-qdrant"
        for target in (radar, vectors):
            target.mkdir()
            output("rsync", "-az", "--safe-links", "--timeout=120", "-e", " ".join(SSH),
                   f"nas-backup:{NAS_ROOT}/{target.name}/runs/{batch}/", str(target))
            if target == radar:
                doc = json.loads((radar / "manifest.json").read_text(encoding="utf-8"))
                if doc.get("qdrant_status") == "degraded":
                    break
        doc = verify_files(batch, radar, vectors)
        counts, differences = restore_vectors(doc, vectors, radar)
        print(json.dumps({"batch": batch, "sqlite": "ok", "wewe_dbs": len(doc.get("wewe_rss_dbs", {})),
                          "we_mp_rss_dbs": len(doc.get("we_mp_rss_dbs", {})),
                          "we_mp_rss_state_files": len(doc.get("we_mp_rss_state_files", {})),
                          "memory_files": len(doc.get("memory_files", {})), "qdrant_version": doc["qdrant_version"],
                          "qdrant_status": doc.get("qdrant_status"), "qdrant_reason": doc.get("qdrant_reason"),
                          "restored_points": counts, "index_differences": differences}))
        if differences:
            sys.exit(2)


if __name__ == "__main__":
    main()
