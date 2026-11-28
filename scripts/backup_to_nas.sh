#!/bin/zsh
set -euo pipefail
umask 077

BASE_DIR="${0:A:h:h}"
RUN_TS="$(date +%Y%m%d_%H%M%S)"
NAS_BACKUP_BASE="/mnt/backup/backups"
NAS_ROOT="$NAS_BACKUP_BASE/info-radar"
NAS_QDRANT_ROOT="$NAS_BACKUP_BASE/infra-qdrant"
LATEST_PTR="$NAS_BACKUP_BASE/macmini-latest-batch.txt"
REQUIRED_IR_COLS=(info_radar_items info_radar_events info_radar_entities info_radar_feedbacks)
REQUIRED_IR_CSV="info_radar_items,info_radar_events,info_radar_entities,info_radar_feedbacks"

# 内核在进程退出时释放锁。锁文件保留在原位，手动和 launchd 使用同一把锁。
mkdir -p "$BASE_DIR/data"
LOCK_FILE="$BASE_DIR/data/.backup.lock"
: >> "$LOCK_FILE"
zmodload zsh/system
if ! zsystem flock -t 0 -f LOCK_FD "$LOCK_FILE"; then
  echo "[$(date '+%F %T')] ERROR: 无法取得冷备锁（batch=$RUN_TS）" >&2
  exit 1
fi
STAGE_DIR=""
QSTAGE_DIR=""
SNAP_CLEANUP_URL=""
RETRY_FILE="$BASE_DIR/data/.backup-retry"
retry_dependency=""
phase="创建暂存目录"
cleanup() {
  local rc=$?
  if (( rc != 0 )); then
    echo "[$(date '+%F %T')] 冷备失败（batch=$RUN_TS, 阶段=$phase, exit=$rc）" >&2
  fi
  if [[ -n "$SNAP_CLEANUP_URL" ]]; then
    curl --noproxy '*' -fsS --max-time 15 -X DELETE "$SNAP_CLEANUP_URL" >/dev/null || echo "WARN: 暂存的 Qdrant 快照清理失败" >&2
  fi
  if [[ -n "$retry_dependency" ]]; then
    if [[ "${XPC_SERVICE_NAME:-}" == com.inforadar.backup ]]; then
      if print -r -- "${RUN_TS%%_*} $retry_dependency" > "$STAGE_DIR/.backup-retry" && mv -f "$STAGE_DIR/.backup-retry" "$RETRY_FILE"; then
        echo "[$(date '+%F %T')] 已登记当天冷备补跑（依赖=$retry_dependency）" >&2
      else
        echo "WARN: 无法记录本机冷备补跑标记" >&2
      fi
    fi
  elif (( rc != 130 && rc != 143 )); then
    rm -f -- "$RETRY_FILE" || echo "WARN: 无法清除本机冷备补跑标记" >&2
  fi
  [[ -z "$STAGE_DIR" ]] || rm -rf -- "$STAGE_DIR"
  [[ -z "$QSTAGE_DIR" ]] || rm -rf -- "$QSTAGE_DIR"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM HUP
echo "[$(date '+%F %T')] 冷备开始（batch=$RUN_TS）"
STAGE_DIR="$(mktemp -d "$BASE_DIR/data/.backup_stage.${RUN_TS}.XXXXXX")"
QSTAGE_DIR="$(mktemp -d "$BASE_DIR/data/.backup_stage.qdrant.${RUN_TS}.XXXXXX")"
mkdir -p "$STAGE_DIR/wewe_rss_db" "$STAGE_DIR/we_mp_rss_db" "$STAGE_DIR/we_mp_rss_state" "$QSTAGE_DIR/collections"

SSH_OPTS=(-o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=15 -o ServerAliveCountMax=3)
export RSYNC_RSH="ssh ${SSH_OPTS[*]}"
# 0. 先检查 NAS 目标磁盘确实已挂载，并读取上一个已发布批次号（用于 --link-dest 增量硬链接）
phase="检查 NAS"
# 登录后 Tailnet 和 NAS 挂载可能晚于 launchd。只重试无副作用的探测。
for attempt in {1..6}; do
  if timeout 15 ssh "${SSH_OPTS[@]}" nas-backup "mountpoint -q /mnt/backup"; then
    break
  else
    rc=$?
  fi
  if (( attempt == 6 )); then
    retry_dependency=nas
    echo "ERROR: NAS 连接或备份盘挂载仍未就绪" >&2
    exit "$rc"
  fi
  echo "[$(date '+%F %T')] NAS 连接或备份盘尚未就绪（第 $attempt 次检查，exit=$rc），5 秒后重试" >&2
  sleep 5
done
ssh "${SSH_OPTS[@]}" nas-backup "mountpoint -q /mnt/backup && mkdir -p '$NAS_ROOT/runs' '$NAS_QDRANT_ROOT/runs'"
PREV_BATCH="$(ssh "${SSH_OPTS[@]}" nas-backup "if test -e '$LATEST_PTR' || test -L '$LATEST_PTR'; then cat '$LATEST_PTR'; fi")"
PREV_BATCH="${PREV_BATCH%$'\r'}"
LINK_DEST_OPT=()
if [[ "$PREV_BATCH" =~ "^[0-9]{8}_[0-9]{6}$" ]] && ssh "${SSH_OPTS[@]}" nas-backup "test -d '$NAS_ROOT/runs/$PREV_BATCH'" >/dev/null 2>&1; then
  # rsync 默认仅比较大小和修改时间，可能错误复用同秒修改的旧配置。
  LINK_DEST_OPT=(--checksum --link-dest="$NAS_ROOT/runs/$PREV_BATCH")
fi

# 1. radar.db 强制存在校验 + 在线热备份 + 完整性校验 + SHA256
phase="本机数据库和文件镜像"
snapshot_sqlite() {
  "$BASE_DIR/.venv/bin/python" - "$1" "$2" "$BASE_DIR/scripts" "${3:-}" <<'PY_DB'
from contextlib import closing
from pathlib import Path
import sqlite3
import sys
import time

sys.path.insert(0, sys.argv[3])
from verify_backup import check_database

source, destination = map(Path, sys.argv[1:3])
if not source.is_file() or source.is_symlink():
    raise SystemExit("SQLite 快照源必须是普通文件")
busy_since = None

def check_progress(status, remaining, total):
    global busy_since
    if status in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
        if busy_since is None:
            busy_since = time.monotonic()
        elif time.monotonic() - busy_since >= 30:
            raise TimeoutError("等待 SQLite 快照源解锁超时")
    else:
        busy_since = None

with closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True)) as src:
    with closing(sqlite3.connect(destination)) as dst:
        src.backup(dst, progress=check_progress)
        if dst.execute("PRAGMA journal_mode=DELETE").fetchone() != ("delete",):
            raise SystemExit("SQLite 快照日志模式切换失败")
check_database(destination, radar=sys.argv[4] == "radar")
PY_DB
}
if [ ! -f "$BASE_DIR/data/radar.db" ]; then
  echo "ERROR: 缺少必需数据库 $BASE_DIR/data/radar.db，拒绝打包发布" >&2
  exit 1
fi
snapshot_sqlite "$BASE_DIR/data/radar.db" "$STAGE_DIR/radar.db" radar
DB_SHA256="$(shasum -a 256 "$STAGE_DIR/radar.db" | awk '{print $1}')"
test -n "$DB_SHA256"

# 2. 为新旧公众号 RSS 的 SQLite 库单独生成在线一致快照
WEWE_ITEMS=""
for wewe_db in "$BASE_DIR/data/wewe-rss"/*.db(N); do
  db_name="$(basename "$wewe_db")"
  snapshot_sqlite "$wewe_db" "$STAGE_DIR/wewe_rss_db/$db_name"
  db_sha="$(shasum -a 256 "$STAGE_DIR/wewe_rss_db/$db_name" | awk '{print $1}')"
  WEWE_ITEMS="${WEWE_ITEMS}${db_name}|${db_sha}"$'\n'
done

WE_MP_RSS_DATA="$BASE_DIR/data/we-mp-rss"
for mp_db in "$WE_MP_RSS_DATA"/**/*.db(ND); do
  db_name="${mp_db#"$WE_MP_RSS_DATA/"}"
  case "$db_name" in
    cache/*|weread-chrome-profile/*|logs/*) continue ;;
  esac
  db_snapshot="$STAGE_DIR/we_mp_rss_db/$db_name"
  mkdir -p "${db_snapshot:h}"
  snapshot_sqlite "$mp_db" "$db_snapshot"
done

# wx.lic 保存公众号授权信息，key.lic 保存加密的浏览器 Cookie。
for name in wx.lic key.lic; do
  state_file="$WE_MP_RSS_DATA/$name"
  [[ -e "$state_file" || -L "$state_file" ]] || continue
  if [[ ! -f "$state_file" || -L "$state_file" ]]; then
    echo "ERROR: we-mp-rss 授权状态文件必须是普通文件 ($name)" >&2
    exit 1
  fi
  staged_state="$STAGE_DIR/we_mp_rss_state/$name"
  install -m 600 "$state_file" "$staged_state"
  if [[ ! -s "$staged_state" ]] || ! cmp -s "$state_file" "$staged_state"; then
    echo "ERROR: we-mp-rss 授权状态文件为空或快照期间发生变化 ($name)" >&2
    exit 1
  fi
done

# 3. 打包配置、宪法、日报与会话文件（运行中的 RSS 数据目录已单独处理）
if [ ! -f "$BASE_DIR/.env" ]; then
  echo "ERROR: 缺少必需配置 $BASE_DIR/.env，拒绝打包发布" >&2
  exit 1
fi
install -m 600 "$BASE_DIR/.env" "$STAGE_DIR/env.backup"
ENV_SHA256="$(shasum -a 256 "$STAGE_DIR/env.backup" | awk '{print $1}')"
test -n "$ENV_SHA256"

rsync -az --delete \
  --exclude '/.backup.lock' \
  --exclude '/.collect.lock' --exclude '/.digest.lock' --exclude '/.tg-session*.lock' \
  --exclude '/.xhs-collect.lock' --exclude 'xiaohongshu/bin/' \
  --exclude '/.backup-retry' \
  --exclude 'media_cache/' \
  --exclude 'wewe-rss/' \
  --exclude 'we-mp-rss/' \
  --exclude '/sessions/*.session' --exclude '/sessions/*.session-wal' \
  --exclude '/sessions/*.session-shm' --exclude '/sessions/*.session-journal' \
  --exclude 'radar.db*' \
  --exclude '.backup_stage*/' \
  --exclude 'pre_restore_*/' \
  "$BASE_DIR/data/" "$STAGE_DIR/data_mirror/"

# Telethon 会话也是 SQLite；登录或采集可能正在写入。
if [[ -L "$STAGE_DIR/data_mirror/sessions" ]]; then
  echo "ERROR: 会话暂存目录是符号链接，无法建立独立快照" >&2
  exit 1
fi
for session in "$BASE_DIR/data/sessions"/*.session(N); do
  mkdir -p "$STAGE_DIR/data_mirror/sessions"
  snapshot_sqlite "$session" "$STAGE_DIR/data_mirror/sessions/${session:t}"
done
rsync -az --delete "$BASE_DIR/config/" "$STAGE_DIR/config_mirror/"

# 4. 验证可选向量层并为雷达专用集合生成快照
phase="向量配置和 Qdrant 快照"
MEMORY_VECTOR_ENABLED="$("$BASE_DIR/.venv/bin/python" - "$STAGE_DIR/env.backup" <<'PY_CFG'
from sys import argv
from dotenv import dotenv_values
value = (dotenv_values(argv[1]).get("MEMORY_VECTOR_ENABLED") or "").strip().lower() or "true"
if value not in {"true", "false", "1", "0", "yes", "no"}:
    raise SystemExit("Invalid MEMORY_VECTOR_ENABLED")
print(str(value in {"true", "1", "yes"}).lower())
PY_CFG
)"
QDRANT_VER=""
MANIFEST_ITEMS=""
COLS=()
if [ "$MEMORY_VECTOR_ENABLED" = true ]; then
  QBASE="http://127.0.0.1:6333"
  if ! curl --noproxy '*' -fsS --max-time 3 "$QBASE/readyz" >/dev/null 2>&1; then
    echo "[$(date '+%F %T')] 等待本机 Qdrant 就绪" >&2
    # GUI 已登录不代表容器引擎已启动。探测 OrbStack 自己的 Docker 引擎。
    orb_state="$(timeout 5 orbctl status 2>/dev/null || true)"
    engine_ping="$(curl --noproxy '*' --unix-socket "$HOME/.orbstack/run/docker.sock" -fsS --max-time 3 http://localhost/_ping 2>/dev/null || true)"
    if [[ "$orb_state" == Stopped || ( "$orb_state" != Starting && "$engine_ping" != OK ) ]]; then
      echo "[$(date '+%F %T')] OrbStack 容器引擎未就绪，尝试启动" >&2
      timeout 60 orbctl start || echo "WARN: OrbStack 启动命令未成功，继续探测就绪状态" >&2
    fi
    if ! curl --noproxy '*' -fsS --connect-timeout 2 --max-time 4 --retry 24 --retry-all-errors --retry-delay 5 --retry-max-time 120 "$QBASE/readyz" >/dev/null; then
      retry_dependency=qdrant
      echo "[$(date '+%F %T')] ERROR: Qdrant 就绪等待超时，本批次未发布" >&2
      exit 4
    fi
  fi
  QREAD=(curl --noproxy '*' -fsS --connect-timeout 3 --max-time 120 --retry 2 --retry-connrefused)
  QROOT="$("${QREAD[@]}" "$QBASE/")"
  QDRANT_VER="$(jq -er '.version' <<< "$QROOT")"
  COLS_JSON="$("${QREAD[@]}" "$QBASE/collections")"
  for col in "${REQUIRED_IR_COLS[@]}"; do
    if ! jq -e --arg col "$col" 'any(.result.collections[]; .name == $col)' <<< "$COLS_JSON" >/dev/null; then
      echo "ERROR: 缺少必需集合 $col，本批次未发布" >&2
      exit 1
    fi
    COLS+=("$col")
  done
  for col in "${COLS[@]}"; do
    SNAP_URL="$QBASE/collections/$col/snapshots"
    SNAP_JSON="$(curl --noproxy '*' -sfS --max-time 180 -X POST "$SNAP_URL")"
    SNAP_NAME="$(printf '%s' "$SNAP_JSON" | jq -er '.result.name')"
    [[ "$SNAP_NAME" == [a-zA-Z0-9_-]*.snapshot && "$SNAP_NAME" != *[^a-zA-Z0-9._-]* ]]
    SNAP_CLEANUP_URL="$SNAP_URL/$SNAP_NAME"
    SNAP_BYTES="$(jq -er '.result.size | numbers | select(. > 0 and . == floor)' <<< "$SNAP_JSON")"
    SOURCE_SHA="$(jq -r '.result.checksum // empty' <<< "$SNAP_JSON")"
    mkdir -p "$QSTAGE_DIR/collections/$col"
    SNAP_PATH="$QSTAGE_DIR/collections/$col/$SNAP_NAME"
    "${QREAD[@]}" "$SNAP_CLEANUP_URL" -o "$SNAP_PATH"
    if (( $(wc -c < "$SNAP_PATH") != SNAP_BYTES )); then
      echo "ERROR: $col 下载长度与 Qdrant 快照元数据不符" >&2
      exit 1
    fi
    SNAP_SHA="$(shasum -a 256 "$SNAP_PATH" | awk '{print $1}')"
    if [[ -n "$SOURCE_SHA" && "$SNAP_SHA" != "$SOURCE_SHA" ]]; then
      echo "ERROR: $col 下载文件与 Qdrant 源端 SHA-256 不符" >&2
      exit 1
    fi
    curl --noproxy '*' -sfS --max-time 15 -X DELETE "$SNAP_CLEANUP_URL" >/dev/null
    SNAP_CLEANUP_URL=""
    MANIFEST_ITEMS="${MANIFEST_ITEMS}${col}|${SNAP_NAME}|${SNAP_SHA}"$'\n'
  done
else
  REQUIRED_IR_CSV=""
fi

# 5. 发布前齐备性总门禁 + 生成同批次 manifest.json（任何必需项或哈希校验失败直接阻断，绝不传 NAS）
phase="生成清单"
python3 -E - "$STAGE_DIR" "$QSTAGE_DIR" "$RUN_TS" "$QDRANT_VER" "$DB_SHA256" "$ENV_SHA256" "$WEWE_ITEMS" "$MANIFEST_ITEMS" "$REQUIRED_IR_CSV" "$MEMORY_VECTOR_ENABLED" << 'PY'
import hashlib, json, pathlib, sys

stage_dir = pathlib.Path(sys.argv[1])
qstage_dir = pathlib.Path(sys.argv[2])
run_ts, qver, db_sha, env_sha, raw_wewe, raw_items, req_csv, vector_flag = sys.argv[3:11]
vector_enabled = vector_flag == "true"
required_cols = [c.strip() for c in req_csv.split(",") if c.strip()]

def sha256_file(p: pathlib.Path) -> str:
    h = hashlib.sha256()
    with p.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()

assert qver or not vector_enabled, "Qdrant 版本号为空"
db_file = stage_dir / "radar.db"
assert db_file.is_file() and db_file.stat().st_size > 0, "暂存区缺少 radar.db"
assert db_sha and sha256_file(db_file) == db_sha, "radar.db SHA256 校验失败"

env_file = stage_dir / "env.backup"
assert env_file.is_file() and env_file.stat().st_size > 0, "暂存区缺少 env.backup"
assert env_sha and sha256_file(env_file) == env_sha, "env.backup SHA256 校验失败"

wewe_map = {}
for line in raw_wewe.strip().splitlines():
    if "|" in line:
        name, sha = line.split("|", 1)
        wp = stage_dir / "wewe_rss_db" / name
        assert wp.is_file() and wp.stat().st_size > 0 and sha256_file(wp) == sha, f"wewe_rss_db/{name} 校验失败"
        wewe_map[name] = {"sha256": sha}

qmap = {}
for line in raw_items.strip().splitlines():
    if "|" in line:
        col, fname, sha = line.split("|", 2)
        sp = qstage_dir / "collections" / col / fname
        assert sp.is_file() and sp.stat().st_size > 0 and sha256_file(sp) == sha, f"集合快照 {col}/{fname} 校验失败"
        qmap[col] = {"file": fname, "sha256": sha}

missing_cols = [c for c in required_cols if c not in qmap]
assert not missing_cols, f"缺少必需信息雷达集合快照，拒绝发布批次: {missing_cols}"

mirror_files = {
    p.relative_to(stage_dir).as_posix(): sha256_file(p)
    for name in ("config_mirror", "data_mirror")
    for p in sorted((stage_dir / name).rglob("*"))
    if not p.is_symlink() and p.is_file()
}
memory_files = {name: sha for name, sha in mirror_files.items()
                if name.startswith("data_mirror/memory/") and name.endswith(".md")}
we_mp_rss_db = stage_dir / "we_mp_rss_db"

doc = {
    "batch": run_ts,
    "qdrant_version": qver or None,
    "memory_vector_enabled": vector_enabled,
    "radar_db_sha256": db_sha,
    "env_backup_sha256": env_sha,
    "required_info_radar_collections": required_cols,
    "wewe_rss_dbs": wewe_map,
    "we_mp_rss_dbs": {
        p.relative_to(we_mp_rss_db).as_posix(): {"sha256": sha256_file(p)}
        for p in sorted(we_mp_rss_db.rglob("*.db"))
    },
    "we_mp_rss_state_files": {
        p.name: sha256_file(p) for p in sorted((stage_dir / "we_mp_rss_state").iterdir())
    },
    "qdrant_collections": qmap,
    "memory_files": memory_files,
    "mirror_files": mirror_files,
}
for out in (stage_dir / "manifest.json", qstage_dir / "manifest.json"):
    out.write_text(json.dumps(doc, ensure_ascii=False, indent=2), encoding="utf-8")
PY

# 6. 门禁全部通过后才上传双边批次目录（此时仍未更新单一批次指针）
# 独占新批次号，即使同秒重试也不能写入已有的批次目录。
phase="上传双侧批次"
ssh "${SSH_OPTS[@]}" nas-backup "mkdir '$NAS_ROOT/runs/$RUN_TS' && mkdir '$NAS_QDRANT_ROOT/runs/$RUN_TS'"
rsync -az --timeout=120 "${LINK_DEST_OPT[@]}" \
  --exclude '/radar.db-wal' --exclude '/radar.db-shm' \
  --exclude '/wewe_rss_db/*-wal' --exclude '/wewe_rss_db/*-shm' \
  "$STAGE_DIR/" "nas-backup:$NAS_ROOT/runs/$RUN_TS/"
rsync -az --timeout=120 "$QSTAGE_DIR/" "nas-backup:$NAS_QDRANT_ROOT/runs/$RUN_TS/"

# 在目标盘独立重读清单、文件哈希和 SQLite。失败时保留原发布指针。
phase="NAS 校验"
ssh "${SSH_OPTS[@]}" nas-backup "python3 - '$RUN_TS' --verify-files '$NAS_ROOT/runs/$RUN_TS' '$NAS_QDRANT_ROOT/runs/$RUN_TS'" < "$BASE_DIR/scripts/verify_backup.py"

# 7. 周归档从已校验的 NAS 副本复制。同盘暂存并比较成功后才替换旧归档。
if [ "$(date +%u)" = "7" ]; then
  phase="周归档"
  WEEK_TAG="$(date +%Y-%m-%d)"
  WEEKLY_DB="$NAS_ROOT/weekly_radar_${WEEK_TAG}.db"
  ssh "${SSH_OPTS[@]}" nas-backup "sh -s -- '$NAS_ROOT/runs/$RUN_TS/radar.db' '$WEEKLY_DB'" <<'WEEKLY'
set -eu
candidate=$(mktemp "$2.tmp.XXXXXX")
trap 'rm -f -- "$candidate"' EXIT
cp "$1" "$candidate"
cmp -s "$1" "$candidate"
mv -f -- "$candidate" "$2"
WEEKLY
fi

# 8. 双侧批次与本次所需的周归档均已验证，可以切换唯一批次指针。
phase="切换发布指针"
ssh "${SSH_OPTS[@]}" nas-backup "printf '%s\n' '$RUN_TS' > '${LATEST_PTR}.tmp.$$' && mv -f '${LATEST_PTR}.tmp.$$' '$LATEST_PTR'"

# 9. 仅在本次全部成功后，再清理超过 14 天的历史批次（绝不删除当前批次）
phase="发布后保留期清理"
ssh "${SSH_OPTS[@]}" nas-backup "find '$NAS_ROOT/runs' '$NAS_QDRANT_ROOT/runs' -regextype posix-extended -maxdepth 1 -mindepth 1 -type d -regex '.*/[0-9]{8}_[0-9]{6}' ! -name '$RUN_TS' -mtime +14 -exec test -f {}/manifest.json \\; -exec rm -rf -- {} +"

echo "[$(date '+%F %T')] NAS 冷备完成（batch=$RUN_TS, qdrant=v$QDRANT_VER, collections=${#COLS[@]}）"
