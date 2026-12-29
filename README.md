<div align="center">

# InfoRadar2（信息雷达 V2）

**本地优先、隐私加固的跨社区全景信息雷达与证据溯源阅读器**

无偏好盲读（Blind-Read） · 不可变账本与引用锁定 · 有据少数主张对称保底 · 受限 Dreaming · 零容器模块化单体

[![Python](https://img.shields.io/badge/Python-%3E%3D3.12-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)
[![Storage](https://img.shields.io/badge/Storage-SQLite%20WAL%20%C2%B7%20FTS5%20%C2%B7%20NumPy-009688)](#系统架构)
[![Frontend](https://img.shields.io/badge/Frontend-Zero--Build%20ES%20Modules-0A84FF)](#核心特性)
[![Platform](https://img.shields.io/badge/Platform-macOS%20%C2%B7%20Linux-555555)](#快速开始)

[设计原则](#为什么重构为-v2) · [核心特性](#核心特性) · [系统架构](#系统架构) · [快速开始](#快速开始) · [CLI 与配置](#常用-cli-与配置速查) · [验证与门禁](#验证与五大语义门禁) · [安全与隐私](#安全与隐私边界) · [文档](#延伸文档与许可)

</div>

> **分支说明**：当前 `v2` 分支为 InfoRadar2（V2）默认开源架构，旧版 V1 代码完整保留在 [`v1`](https://github.com/lilongsky/info-radar/tree/v1) 分支。

---

## 为什么重构为 V2

V2 的目标不是把信息流折叠成更多抽屉，而是围绕同一话题回答**五个本质问题**：发生了什么、哪些结论已被交叉验证、各社区为什么看法不同、表面冲突是否源于版本或统计口径差异，以及有哪些值得保留的有据少数派反例。

系统的长期可靠性由**数据结构、SQLite 触发器与 AST 架构门禁**强制保证（完整规范见 [ARCHITECTURE.md](ARCHITECTURE.md)）：

| 工程不变量 | 强制约束机制 |
|---|---|
| **首读不知道用户是谁** | `BlindReaderPort.read(segments, glossary)` 函数签名不含任何偏好、盯梢或兴趣参数，杜绝偏好污染与改规则触发全库重读。 |
| **不可变账本与引用锁定** | `issue`、`citation`、`intent` 由 SQLite 触发器禁止改删（全局禁用 `OR REPLACE`）；被引用的 `artifact` 永久禁止裁剪为 `stub`。 |
| **有据少数主张双向保底** | 凡带实测、数据、复现或一线口径拆解的少数派观点，最低定档 `integrated` 并显式标出人数对比（如 `14 人 vs 1 人`）；校验缺失时由确定性程序保底补入。 |
| **受限 Dreaming** | 自动学习无权直接改写宪法或 `intent`；仅生成带历史反事实预览的有限期提议，经用户明确确认后才生效。 |
| **Fail-Closed 双盘防护** | 仅显式 `radar init` 允许建库（`mode=rwc`）；日常守护进程先经内置盘 `preflight.py` 校验挂载点、`VolumeUUID`、`.instance_id` 与 TCC 读写探针后再以 `mode=rw` 启动。 |
| **本地隐私零外泄** | `scope=local` 工件永不进入云端大模型、云端语义索引、深挖外搜或公共推送；`local` 卡片与观察在 Dreaming 润色与总览合成中硬性排除。 |

---

## 核心特性

### 1. 原生多源采集与白天纯采集模式

- **原生多源采集**（`src/inforadar/adapters/sources/`）：
  - **RSS / Atom（含 Coolapk 订阅源）**：支持标准订阅源与健康度水位追踪。
  - **IMAP / Apple Mail 只读邮件**：严格只读，绝不修改未读状态或目录结构；macOS 定时任务通过 `uv` 入口复用完全磁盘访问（TCC）权限。
  - **Telegram 多账号轮询**：首次接入默认回溯 48 小时并按通道限额保护；支持多账号并发、Round-Robin 游标轮转与 `FloodWaitError` 提前安全停手（保留已拉取工件与游标）。
  - **Bilibili、小红书、小黑盒与本地 Dropzone**：支持多源并发拉取与主线程串行 SQLite 入库，内置跨进程实时同步进度条（`.sync_progress.json`）及只读历史 Dropzone 镜像兼容。
- **白天纯采集、晚间统一阅读发刊（默认开启）**：
  - `read_only_when_due=True` 且 `enable_daytime_alerts=False` 时，白天定时 `sync-and-cycle` **只采集原文入库**，跳过预算估算、分段、FTS5、向量索引、盲读（0 LLM 消耗）、话题发现、刊物合成与日间告警；仅保留 `wal_checkpoint` 与 `deadman` 心跳，并自动节流快照备份（`<12h` 且无新刊时返回 `skipped_collect_only`）。
  - 晚间到达 `digest_pm_hour`（默认 `22:00`）后首次触发统一执行全链路阅读、索引与发刊；同晚后续触发再次读前跳过。
  - 手动 `radar run-cycle` 或 `--force-publish` 仍可随时绕过门禁即时生成刊物（白天手动出刊自动使用 `-manual-HHMM` 槽位，避免提前锁死晚间正式 `-pm` 槽位）。

### 2. 六阶段认知流水线与全景单日总结

1. **无偏好盲读（Blind-Read）**：按片段数与字符预算动态打包（默认 `12` 段 / `3200` 字，`AIMD` 自适应并发），实时查询网关可用推理档位（如 `none` / `low` / `medium` / `high`），结构化提取 `Fact`、`Voice`、`unknown`、`alert` 与 `rumor`。
2. **全流意图匹配（Match）**：对照活跃 `intent`（规则、排除、短期盯梢）做轻量匹配，**修改偏好物理禁止触发历史重读**。
3. **开放流话题发现与生命周期治理（Discover）**：基于“主体 + 事件 + 版本 + 阶段 + 中心问题”五元组归题，内置 **7 天静默关闭（无重开接口）**、**28 天阶段分卷（`continues`）**、**过度吸附 `1->N` 混题拆分（`supersedes`）** 与 **高频泛词（DF > 2%）降权守卫**。
4. **全量声音回捞（Full-Voice Sweep）**：话题入选后跨全库回捞所有关联观察（含未命中用户偏好的反例与迟到离线消息）。
5. **争点矩阵合成与确定性门禁（Compose & Grounding Gate）**：同源搬运去重、独立复现累加、口径分母拆解；自适应五档卡片（`flash` / `brief` / `integrated` / `panorama` / `correction`），超出目标字数 25% 最多定向压缩 1 次，并做逐句引用与数字校验。
6. **单日总结、篇幅漂移提示与传闻核验**：自动生成多要点 `digest`、`overview.highlights` 与可点击筛选的分来源概览 `overview.by_source`；滚动 28 天篇幅中位数漂移 >25% 时给出温和提示（绝不硬截断大新闻日）；传闻卡片自动标注「单源初报待核实」或「传闻已多源验证」。

### 3. 问雷达（Ask Radar）与零容器混合检索

- **三路并集本地检索**（零 Docker / Qdrant 依赖）：
  - **FTS5 双字/子词预切分**：中文连续字符切相邻双字（bigrams），英文数字拆分驼峰/型号边界，同时命中 `额度`、`降价` 与 `M4`、`o3`。
  - **回复链与媒体传播图**：沿群聊引用楼层、`canonical_url` 与图片 `SHA-256 / pHash` 召回上下文。
  - **按日 NumPy 热向量矩阵**：可选本地 Ollama `bge-m3`，采用 `float16` 流式 `readinto()` 扫描（避免外接 USB-C SSD 上 `mmap` 触发 `SIGBUS`），用完自动卸载模型并支持共享 GPU 锁；离线或不可用时自动无缝降级为词法 + 图检索。
- **可点击逐句溯源**：问答结果附带 `[a:id@start:end]` 与 `[issue:id/card]` 引用，并诚实披露覆盖缺口；非本地卡片支持手动触发联网深挖（Brave / Tavily）。

### 4. 短期盯梢（Watch Tasks）、受限 Dreaming 与只读专题档案

- **短期盯梢（`intent(kind='watch')`）**：带强制 TTL 到期语义、防旧版本复活与 `B0~B3` 零脑补核验门禁；支持在 Web UI 直接停止盯梢并折叠查看最近命中记录（`match_count` + `recent_matches`）。
- **受限 Dreaming（`radar dream`）**：基于真实用户反馈生成带**历史反事实预览**（精确影响计数 + 至多 3 个非本地历史标题）的有限期提议；`sample_span_days < 14` 时硬性禁止大类/全平台负向规则提议；仅经 Web UI「设置 → 提议与巡检」或审批接口明确确认后才写入 `intent` 并触发本地轻量匹配（`triggered_reread=False`）。
- **只读专题档案（Dossiers）**：支持以独立只读 JSON 档案挂载历史专题（默认精选去噪视图 `filter=featured`，零写入 `topic` 表、零 LLM 消耗、零召回污染），并可一键转入「问雷达」或创建 7 天盯梢。

### 5. 零构建 Apple HIG Web UI 与无人值守运维

- **纯原生 ES Modules 前端**（`web/`）：浅色/深色自适应、Segmented Controls、骨架屏与 SWR 缓存、GZip + `ETag`/`304`、零外部 CDN、零 `innerHTML` / `outerHTML` / `insertAdjacentHTML`。6 大工作区：今日刊物、专题、问雷达、短期盯梢、复盘（Hindsight）、设置（常规与推理 / 来源与平台 / 频道与宪法 / 事务邮件 / 提议与巡检）。
- **三库物理隔离 + 三守护进程（macOS `launchd`）**：
  - `radar.sqlite`（不可丢账本 + 同事务游标/发件箱）、`derived.sqlite`（可重建缓存/FTS5/话题成员）、`ops.sqlite`（高频预算预占/来源健康/退化哨兵/隔离/告警状态）。
  - `com.inforadar2.main`（定时采集与白天纯采集/晚间出刊）、`com.inforadar2.server`（Web UI 与只读/审批 API）、`com.inforadar2.maintain`（每晚 `03:30` 自动执行全量维护与 `--with-dream` 提议生成）。
- **全量夜间维护与跨 Python 快照备份**：自动执行 `Observation` 按月 `.jsonl.gz` 归档（去重 + `0o600`）、120 天冷归档、引信安全的 `objects/sha256/` 媒体 GC、4 维模型退化哨兵检查、`alert_state` 边沿去重（`firing`/`resolved` 零告警风暴）、超 24 小时孤儿 `held` 预占释放、向量压缩与 WAL 截断检查点；在线备份自动转为 `PRAGMA journal_mode=DELETE`，兼容系统 Python 3.9 与 3.13 只读校验，支持可选加密钩子与 NAS 目录原子同步。

---

## 系统架构

```mermaid
flowchart TB
    subgraph Collect["1. 原生多源采集（白天纯入库）"]
        direction LR
        C1["RSS / Coolapk"]
        C2["IMAP / Apple Mail 只读"]
        C3["Telegram 多账号轮询"]
        C4["Bilibili / 小红书 / 小黑盒 / Dropzone"]
    end

    subgraph Storage["2. 三库事务内核 + 零容器索引"]
        direction LR
        S1[("radar.sqlite<br/>不可变账本 · checkpoint · outbox")]
        S2[("derived.sqlite<br/>FTS5 双字切词 · 图 · 缓存")]
        S3[("ops.sqlite<br/>预算预占 · 健康 · 哨兵 · 告警")]
        S4["vectors/<br/>按日 bge-m3 float16 分片"]
        S5["archive/ · objects/<br/>冷归档与内容寻址媒体"]
    end

    subgraph Pipeline["3. 认知流水线（晚间统一执行 / 可手动覆盖）"]
        direction LR
        P1["Blind-Read 盲读<br/>(零偏好签名)"]
        P2["Intent 匹配<br/>(Watch B0-B3)"]
        P3["开放流归题<br/>(7d关闭 / 28d分卷 / 1→N拆分)"]
        P4["全量回捞 × 争点矩阵<br/>(少数派保底 · Grounding Gate)"]
        P5["单日总结 · 篇幅漂移<br/>传闻核验 · 原子出刊"]
        P1 --> P2 & P3
        P2 & P3 --> P4 --> P5
    end

    subgraph Ops["4. 交互与无人值守闭环"]
        direction LR
        O1["零构建 Apple HIG Web UI<br/>刊物 · 专题 · 问雷达 · 盯梢 · 复盘"]
        O2["受限 Dreaming<br/>反事实预览 → 人工确认写入 intent"]
        O3["夜间 maintain (03:30)<br/>月归档 · 媒体GC · 哨兵 · 快照备份"]
    end

    Collect --> S1
    S1 --> Pipeline
    Pipeline --> S2 & S3 & S4
    Pipeline --> S1
    S1 & S2 & S4 --> O1
    O1 -. "反馈" .-> O2
    O2 -. "确认后" .-> S1
    O3 --> S1 & S2 & S3 & S5
```

### AST 强制单向依赖边界（由 `tests/architecture` 自动拦截）

| 分层 | 允许直接依赖 | 禁止 |
|---|---|---|
| `contracts` | Python 标准库、`pydantic` | 任何 I/O、配置或内部包 |
| `domain` | `contracts` + 纯标准库 | SQL、网络、磁盘 I/O、系统时钟 |
| `ports` | `contracts` + 标准库 | 具体适配器实现 |
| `usecases` | `contracts`、`domain`、`ports` | 裸 SQL、平台 SDK |
| `adapters/*` | `contracts`、`ports` | 跨适配器互调、`domain` 导入（SQL 仅限 `adapters/sqlite/` 及 `v1_bridge/` 只读 `SELECT`） |
| `entrypoints` | `contracts`、`usecases` | 绕过用例层直连存储 |
| `bootstrap` | 全部内部包（唯一组装根） | 被任何其他模块反向导入 |

### 目录结构

```text
InfoRadar2/
├── src/inforadar/
│   ├── contracts/      # 不可变 Pydantic strict/frozen 数据契约
│   ├── domain/         # 纯函数规则（盲读分片、生命周期、争点合成、Grounding、预算、偏好）
│   ├── ports/          # 面向业务语义的窄协议
│   ├── usecases/       # ingest / read / match / discover / compose / publish / ask / dream / maintain
│   ├── adapters/       # sqlite / v1_bridge / sources / search / vision / magpie / notify
│   ├── entrypoints/    # cli.py / jobs.py / jobs_ops.py / http/
│   └── bootstrap.py    # 唯一依赖注入组装根
├── web/                # 零构建原生 ES Modules 前端（pages / features / ui / api）
├── prompts/            # 版本化提示词模板
├── migrations/         # 只增不改的 SQLite 迁移（radar / derived / ops）
├── ops/                # preflight.py / backup.py / restore_drill.py / setup_production.py / launchd/
├── evals/              # 冻结黄金集清单与五大语义回归门禁 + Hindsight 跨代评测器
├── tests/              # architecture / contracts / unit / replay / chaos / evals
└── docs/               # CUTOVER_RUNBOOK.md / decisions/ADR-0001-architecture-charter.md
```

---

## 快速开始

### 环境要求

| 类别 | 组件 | 说明 |
|---|---|---|
| **必需** | Python `>= 3.12` & [uv](https://docs.astral.sh/uv/) | 项目运行与依赖锁定环境 |
| **必需** | OpenAI 兼容模型网关 | 推荐本地网关（如 [Magpie](https://github.com/yetone/magpie)），支持 `/v1/models` 动态推理档位查询 |
| **可选** | Ollama（`bge-m3`） | 启用本地向量语义检索（未安装自动降级为 FTS5 + 图检索） |
| **可选** | Brave / Tavily API Key | 启用非本地卡片的手动联网深挖（Deep Probe） |
| **可选（macOS）** | `launchd` / Apple Mail / Apple Vision | 定时守护进程、免二次登录只读邮件与本地离线 OCR |

### 安装与本地启动

```bash
# 1. 克隆仓库（默认分支为 v2）并同步依赖
git clone https://github.com/lilongsky/info-radar.git InfoRadar2
cd InfoRadar2
uv sync --frozen

# 2. 复制并配置环境变量模板（严禁提交真实密钥）
mkdir -p "$HOME/Library/Application Support/InfoRadar2"
cp .env.example "$HOME/Library/Application Support/InfoRadar2/env.local"
chmod 600 "$HOME/Library/Application Support/InfoRadar2/env.local"

# 3. 显式初始化三库（唯一允许 mode=rwc 建库的路径）
uv run radar init --env main --data-root "$HOME/Library/Application Support/InfoRadar2/data/main"

# 4. 启动 Web UI 与 API（默认 http://127.0.0.1:18421）
uv run radar serve --env main --host 127.0.0.1 --port 18421

# 5. 在另一终端执行一次原生采集与周期运行（白天默认纯采集；加 --force-publish 可立即出刊）
uv run radar sync-and-cycle --env main --native --backup
```

### macOS `launchd` 无人值守部署

```bash
# 校验内置盘 Fail-Closed 预检、卷 UUID 绑定与 3 个 plist 模板
/opt/homebrew/bin/uv run --no-project --python /usr/bin/python3 ops/setup_production.py --verify

# 正式安装并启用 com.inforadar2.{main,server,maintain}
/opt/homebrew/bin/uv run --no-project --python /usr/bin/python3 ops/setup_production.py --install-launchd
```

---

## 常用 CLI 与配置速查

### 核心 `radar` 子命令

| 命令 | 用途 |
|---|---|
| `radar init` | 显式初始化 `radar.sqlite`、`derived.sqlite`、`ops.sqlite` 与 `.instance_id` |
| `radar plan --since-days 7` | 干跑预算预检（输出缓存未命中数、批次数与最坏微美元费用上界） |
| `radar sync-and-cycle --native --backup` | 采集并按调度执行周期（白天默认纯采集入库，晚间统一阅读发刊） |
| `radar run-cycle [--force-publish]` | 手动绕过白天纯采集门禁，执行完整阅读、归题与出刊 |
| `radar ask "<query>" [--effort auto]` | 只读混合检索问答，返回带原文引用与覆盖缺口说明的回答 |
| `radar dream [--lookback-days 14]` | 基于真实反馈生成带历史反事实预览的受限偏好提议（不写 `intent`） |
| `radar maintain [--with-dream]` | 执行观察月归档、冷归档、媒体 GC、哨兵检查、孤儿预占释放与 WAL 截断 |
| `radar replay --offline` | 零网络、零费用的多日确定性录制回放 |
| `radar restore-drill` | 执行隔离目录在线备份完整性与恢复演练 |
| `radar rebuild-derived` | 清空并从主账本 `radar.sqlite` 完整重建 `derived.sqlite` |
| `radar erase --artifact-a <id> --confirm <tok> --reason <msg>` | 主人显式合规擦除未引用工件并记录审计 |

### 关键环境变量（完整列表见 [`.env.example`](.env.example)）

| 分组 | 变量名 | 说明 |
|---|---|---|
| **存储与环境** | `INFORADAR_ENV` / `INFORADAR_DATA_ROOT` / `INFORADAR_DERIVED_DIR` | 环境模式（`main`/`shadow`）、主数据目录及可选派生库独立快盘路径 |
| **模型网关** | `MAGPIE_BASE_URL` / `MAGPIE_MODEL` / `MAGPIE_API_KEY` | OpenAI 兼容网关地址、默认模型及密钥 |
| **吞吐与并发** | `INFORADAR_BATCH_SEGMENTS` / `INFORADAR_BATCH_MAX_CHARS` / `INFORADAR_CLOUD_CONCURRENCY` | 盲读字符预算分批与并发上限（默认 `12` / `3200` / `6`） |
| **采集与桥接** | `INFORADAR_NATIVE_COLLECT` / `INFORADAR_V1_DB` / `INFORADAR_LEGACY_DROPZONE_MIRROR` | 原生采集开关、可选只读 V1 桥接库与历史 Dropzone 只读镜像 |
| **检索与 GPU** | `OLLAMA_BASE_URL` / `OLLAMA_EMBED_MODEL` / `HEAVY_GPU_LOCK_FILE` | 本地 `bge-m3` 向量配置与共享 GPU 互斥锁 |
| **通知与备份** | `INFORADAR_NOTIFY_WEBHOOK_URL` / `DEADMAN_URL` / `VAPID_*` / `INFORADAR_BACKUP_ENCRYPT_CMD` / `INFORADAR_NAS_BACKUP_DIR` | 可选 Webhook、空心跳 Dead-man、Web Push VAPID 密钥（兼容 `INFORADAR_VAPID_*`）、备份加密钩子与 NAS 异机镜像目录 |

---

## 验证与五大语义门禁

```bash
# 架构边界、单文件 <=350 行软上限、零 SQL 越界、黄金集防混改
uv run pytest tests/architecture -W error::UserWarning

# 契约与全部单元测试（含白天纯采集、Dreaming、夜间维护与哨兵、话题拆分等）
uv run pytest tests/contracts tests/unit

# 多日离线确定性回放、混沌演练与离线评测
uv run pytest tests/replay tests/chaos tests/evals

# 五大语义回归门禁与黄金集 SHA-256 完整性校验
uv run python -m evals.scorers.runner

# 前端语法、零 unsafe HTML 与 launchd plist 校验
for f in web/api/*.js web/ui/*.js web/features/*.js web/pages/*.js; do node --check "$f"; done
! grep -rnE "innerHTML|outerHTML|insertAdjacentHTML" web/
plutil -lint ops/launchd/com.inforadar2.*.plist
```

五大门禁（`evals/scorers/`）：**Gate 1** Hindsight 漏报阶段归因 · **Gate 2** 少数派有据声音存活率 `100%` · **Gate 3** 跨源零串台归因 · **Gate 4** 短期盯梢 `B0–B3` 零脑补 · **Gate 5** `private`/`local` 私域零外泄。

---

## 安全与隐私边界

- **本地作用域绝对隔离**：`scope=local` 工件绝不离开本机，不参与云端盲读、云端摘要、深挖外搜或 Webhook/Web Push 推送。
- **出站脱敏**：发送至大模型网关前自动脱敏手机号、邮箱、QQ 号与疑似令牌（`sk-` / `Bearer` / `gho_`）。
- **只读与锁隔离**：Apple Mail、IMAP 与 V1 桥接全程只读；`main`、`server` 与手动同步各自使用独立锁文件（`runtime.lock` / `server.lock`），HTTP 写接口强制同源检查与写锁串行化。
- **无敏感数据入库**：仓库仅包含代码、合成测试夹具与脱敏模板；运行数据、密钥、数据库、私有聊天记录均由 `.gitignore` 强制排除。

---

## 延伸文档与许可

- [ARCHITECTURE.md](ARCHITECTURE.md) — 完整架构宪章、三库 DDL、认知流水线与测试金字塔
- [AGENTS.md](AGENTS.md) — 仓库硬边界与 AI 协作规范
- [docs/CUTOVER_RUNBOOK.md](docs/CUTOVER_RUNBOOK.md) — 从 V1 影子对照到正式切流与回滚手册
- [docs/decisions/ADR-0001-architecture-charter.md](docs/decisions/ADR-0001-architecture-charter.md) — 架构宪章决策记录

本项目基于 [MIT License](LICENSE) 开源。
