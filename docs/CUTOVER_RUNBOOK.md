# InfoRadar2 V2 生产切换与回滚手册

> 原则：切换期间**零修改 V1 生产代码与采集器**；V2 仅以只读桥接（`mode=ro` + `PRAGMA query_only=ON`）读取 V1 数据库。
> 所有密钥均不在仓库或 launchd plist 中明文存放，运行时由 `run_with_env.sh` 从本机配置动态加载。

变量约定（默认使用 `$HOME`，如需手动填写绝对路径请用 `/Users/YOUR_USER/...` 占位替换）：

```bash
export REPO_ROOT="$HOME/Library/Application Support/InfoRadar2/runtime"
export DATA_ROOT="$HOME/Library/Application Support/InfoRadar2/data/main"
export SUPPORT_DIR="$HOME/Library/Application Support/InfoRadar2"
export V1_DB="$HOME/info-radar/data/radar.db"
export V1_CONSTITUTION="$HOME/info-radar/data/constitution.md"
```

---

## 1. 切换前检查清单（Pre-Cutover Checklist）

1. **存储与挂载正常**：内置 NVMe 部署时确认根卷 `/` 空间充足（若将数据目录置于外置盘如 `/Volumes/YOUR_DRIVE/InfoRadar2Data/main`，请确认已挂载、非软链接且 `launchd` 使用的解释器已获 macOS Removable Volumes / Full Disk Access 授权）。
2. **Magpie 服务健康**：确认 `http://127.0.0.1:3425/v1/models` 正常响应，专用池 `group/inforadar2-deepseek-v41-flash` 可用。
3. **Ollama（可选但推荐）**：若启用语义向量检索，确认本地 Ollama 已启动且已拉取 `bge-m3`。离线时自动降级为 FTS5 + 图谱检索。
4. **测试套件全绿**：
   ```bash
   cd "$REPO_ROOT"
   uv run pytest tests/architecture
   uv run pytest tests/contracts tests/unit
   uv run pytest tests/replay tests/chaos tests/evals
   uv run python -m evals.scorers.runner
   ```
5. **plist 与脚本语法校验**：
   ```bash
   plutil -lint ops/launchd/*.plist
   python3 -m py_compile ops/setup_production.py
   ```
6. **双盲/Shadow 实测通过**：已在独立 `shadow` 数据目录完成真实周期验证与人工审阅，无 P0/P1 阻断项。
7. **确认 V1 采集链路健康**：V1 的 `com.inforadar.collect` 等采集任务正常运行，确保只读桥接持续有新数据。

---

## 2. 初始化与宿主机装配

按顺序执行（**幂等**，可重复运行）：

```bash
cd "$REPO_ROOT"

# 2.1 初始化 V2 main 生产数据库与 .instance_id（唯一 mode=rwc 路径）
.venv/bin/radar init --env main --data-root "$DATA_ROOT"

# 2.2 导入 V1 宪法/关注规则（只读读取，不触发云端 BlindRead）
.venv/bin/radar import-v1-intents --env main --data-root "$DATA_ROOT" \
  --constitution "$V1_CONSTITUTION"

# 2.3 回填历史观察向量（Ollama 离线时会安全返回 0）
.venv/bin/radar index-vectors --env main --data-root "$DATA_ROOT" --limit 5000

# 2.4 装配内置盘 Support 目录、卷绑定、run_with_env.sh 与渲染后的 plist（默认不安装 launchd）
/usr/bin/python3 ops/setup_production.py \
  --repo-root "$REPO_ROOT" \
  --data-root "$DATA_ROOT" \
  --v1-db "$V1_DB" \
  --verify
```

可选自定义环境变量（如通知 Webhook、VAPID、可选 `INFORADAR_DERIVED_DIR` 或自定义阈值）：写入 `"$SUPPORT_DIR/env.local"`（权限建议 `0600`），格式为标准 `KEY=VALUE` 行，`run_with_env.sh` 会在执行前自动导入。

```bash
# 示例 env.local（按需取消注释，严禁提交到仓库）
# INFORADAR_DERIVED_DIR="/Users/YOUR_USER/Library/Application Support/InfoRadar2/derived"
# INFORADAR_NOTIFY_WEBHOOK_URL=https://...
```

### 首次手动试跑一次完整周期

```bash
/usr/bin/python3 "$SUPPORT_DIR/preflight.py" \
  --binding "$SUPPORT_DIR/volume-binding.main.json" \
  --exec "$SUPPORT_DIR/run_with_env.sh" \
  "$REPO_ROOT/.venv/bin/radar" sync-and-cycle \
  --env main --v1-db "$V1_DB" --since-days 2 --limit 5000 --backup
```

确认退出码为 `0`、`outbox` 正常落盘、Web UI 数据可读后再执行切换。

---

## 3. 原子切换（Atomic Cutover）

> 切换时**仅停用** V1 的出刊与做梦任务（`com.inforadar.digest`、`com.inforadar.dream`）。
> **保留** V1 的采集与维护任务（`collect`、`xiaohongshu_collect`、`xiaohongshu_mcp`、`weread_refresh`、`backup`、`server`）继续运行，为 V2 只读桥接供数。

```bash
UID_NUM="$(id -u)"

# 3.1 安装并加载 V2（仅安装 com.inforadar2.main 与 com.inforadar2.server）
/usr/bin/python3 "$REPO_ROOT/ops/setup_production.py" \
  --repo-root "$REPO_ROOT" \
  --data-root "$DATA_ROOT" \
  --v1-db "$V1_DB" \
  --install-launchd

# 3.2 仅卸载 V1 的 digest 与 dream（不修改 plist 文件，便于秒级回滚）
launchctl bootout "gui/$UID_NUM/com.inforadar.digest"
launchctl bootout "gui/$UID_NUM/com.inforadar.dream"

# 3.3 核对运行态
launchctl list | grep inforadar
curl -sf http://127.0.0.1:18421/api/status | python3 -m json.tool
```

说明：
- `com.inforadar2.main` 每 `1800` 秒运行一次 `sync-and-cycle --backup`，使用独立锁 `runtime.lock`。
- `com.inforadar2.server` 常驻监听 `127.0.0.1:18421`（`KeepAlive=true`），使用独立锁 `server.lock`，不会阻塞定时任务。
- 两个任务均以内置盘 `$SUPPORT_DIR` 为 `WorkingDirectory`，外置盘意外拔出时由 `preflight.py` 快速 fail-closed 并记录日志到 `$SUPPORT_DIR/emergency-logs/`。

---

## 4. 10 秒紧急回滚（Rollback）

如发现推送异常、持续错误或需要立即切回 V1：

```bash
UID_NUM="$(id -u)"

# 1. 卸载 V2 服务（不删除数据目录，保留现场便于排障）
launchctl bootout "gui/$UID_NUM/com.inforadar2.main" 2>/dev/null || true
launchctl bootout "gui/$UID_NUM/com.inforadar2.server" 2>/dev/null || true

# 2. 立即恢复 V1 出刊与做梦任务
launchctl bootstrap "gui/$UID_NUM" "$HOME/Library/LaunchAgents/com.inforadar.digest.plist"
launchctl bootstrap "gui/$UID_NUM" "$HOME/Library/LaunchAgents/com.inforadar.dream.plist"

# 3. 验证 V1 已接管
launchctl list | grep inforadar
```

---

## 5. Ask Radar（问雷达）CLI 与 Web UI

### Web UI
访问 `http://127.0.0.1:18421`：
- 顶部状态徽章显示当前环境、期数与活跃盯梢数。
- **问雷达**标签页支持：动态推理档位（默认 `自动（动态）`，并从 Magpie `/v1/models` 实时拉取 `/api/ask/options` 返回的 `reasoning_levels`）、命中上限（`6 / 10 / 16`）、历史提问（仅存浏览器本地）、来源/隐私保护状态徽章、一键转为 7 天短期盯梢。
- 点击正文中的 `[a:<id>]` 或证据卡片即可打开原文溯源抽屉。

### CLI
```bash
cd "$REPO_ROOT"

# 默认自动档位（多源/争议/分析型问题自动升档）
.venv/bin/radar ask "近期 M4 Mac mini 散热器实测有哪些分歧？" --env main --data-root "$DATA_ROOT"

# 显式指定 Magpie 返回的任意推理档位（如 none / low / medium / high / max）或 JSON 输出
.venv/bin/radar ask "M4 Mac mini 重点信息" --env main --data-root "$DATA_ROOT" --effort low --limit 8
.venv/bin/radar ask "对比近期 AI 工具额度变化" --env main --data-root "$DATA_ROOT" --effort high --json
```

---

## 6. 双盘存储分层与 16GB 统一内存预算

| 介质 / 层级 | 存放内容 | 预算与保护策略 |
| --- | --- | --- |
| **内置 NVMe SSD**（`< 50 MiB`） | `preflight.py`、`volume-binding.*.json`、`runtime.lock` / `server.lock`、`run_with_env.sh`、`emergency-logs/launchd-*.log` | `run_with_env.sh` 启动时自动轮转 `> 10 MiB` 的日志（`.log → .1..5`，最多保留 5 份 = 50 MiB 上限）；可重建的 `derived.sqlite` 默认留在外置盘保护内置盘 TBW，如需极致冷读延迟可在 `env.local` 显式 opt-in `INFORADAR_DERIVED_DIR`。 |
| **外置 USB-C SSD**（主数据盘） | `radar.sqlite`、`derived.sqlite`、`ops.sqlite`、向量分片、冷归档与快照 | SQLite 配置 `cache_size=-16000`（16 MiB）、`mmap_size=0`（避免 USB 外置盘热拔插时发生 SIGBUS）、`journal_size_limit=33554432`（32 MiB WAL 上限）；`bge-m3` 向量采用 `float16` 存储、`batch_size=16` 增量写入、内存热缓存上限 `64 MiB`；冷归档采用 `.json.gz`（gzip 压缩约省 75% 空间）；快照自动轮转保留最新 7 份。 |

日常维护（冷归档 + 向量 delta 合并 + 三库 `PRAGMA optimize` / WAL truncate checkpoint + 备份轮转清理）：

```bash
cd "$REPO_ROOT"
.venv/bin/radar maintain --env main --data-root "$DATA_ROOT"
```

> **Mac mini 跨项目 GPU 互斥锁**：本地 Ollama `bge-m3` 向量化与 V1 共享同一个跨项目 GPU 锁（`HEAVY_GPU_LOCK_FILE`，默认 `/tmp/macmini_heavy_gpu.lock`；等待上限 `GPU_LOCK_WAIT_SEC`，默认 `10s`）。
> 当生图等重型 Metal 任务占用锁且等待超时时，嵌入自动跳过、问雷达优雅降级为 FTS5 + 图谱检索，不争抢统一内存。

---

## 7. 备份与恢复演练

- `com.inforadar2.main` 每次 `sync-and-cycle --backup` 均会执行在线 SQLite 快照与完整性校验。
- 手动全量备份（输出 `manifest.json` 与 `manifest.sha256`）：
  ```bash
  cd "$REPO_ROOT"
  /usr/bin/python3 -m ops.backup \
    --data-root "$DATA_ROOT" \
    --backup-root "$DATA_ROOT/backups"
  ```
- 隔离临时目录恢复演练（验证 SHA-256、`PRAGMA integrity_check`、外键、期次 JSON 与引用钉死）：
  ```bash
  cd "$REPO_ROOT"
  # 方式 A：对现有快照目录演练
  /usr/bin/python3 -m ops.restore_drill \
    --snapshot-dir "$DATA_ROOT/backups/<SNAPSHOT_ID>"

  # 方式 B：对现网数据即时快照并完成恢复演练
  /usr/bin/python3 -m ops.restore_drill --data-root "$DATA_ROOT"
  ```
- 建议至少每月执行一次恢复演练，并保留异地/冷备副本。

---

## 8. 常见故障排查

| 现象 | 排查入口 | 处理方式 |
| --- | --- | --- |
| **外置盘未挂载 / VolumeUUID 不匹配 / `.instance_id` 缺失** | `$SUPPORT_DIR/emergency-logs/preflight-YYYY-MM-DD.log` | 确认外置盘已重新挂载且非软链接；若磁盘格式化/迁移过，核实后重新运行 `ops/setup_production.py --verify`。 |
| **TCC / 外置盘读写被拒** | `launchd-*.err.log` 中出现 `tcc_probe` | 检查系统设置 → 隐私与安全性 → 可移除宗卷权限（Terminal / Python / launchd）。 |
| **Magpie 429 / 上游冷却 / 超时** | `~/.config/magpie/usage.jsonl` 与 `$SUPPORT_DIR/emergency-logs/launchd-main.err.log` | 确认 `group/inforadar2-deepseek-v41-flash` 内其余 provider 仍健康；暂时 429 不触发隔离熔断，等待冷却结束或调整组权重。 |
| **Ollama 离线 / 向量索引未增长** | `curl -sf http://127.0.0.1:11434/api/tags` | 重启 Ollama 并确认 `bge-m3` 存在；恢复后执行 `radar index-vectors --env main --data-root "$DATA_ROOT"` 幂等补齐。离线期间检索自动降级为 FTS5 + 图谱。 |
| **锁冲突（`unable to acquire exclusive runtime.lock`）** | `ls -l "$SUPPORT_DIR"/*.lock` 与 `launchctl list \| grep inforadar2` | `main` 与 `server` 已拆分独立锁；若上轮 `main` 周期仍在运行，等待自然结束即可，勿强杀正在写入 SQLite 的进程。 |
| **Web UI 无法访问（18421）** | `$SUPPORT_DIR/emergency-logs/launchd-server.err.log` | 检查 `lsof -i :18421` 是否冲突，或执行 `launchctl kickstart -k gui/$(id -u)/com.inforadar2.server`。 |
