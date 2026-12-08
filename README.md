<div align="center">

# Info Radar（信息雷达）

**本地优先的 AI 信息聚合、长期记忆与早晚报引擎 + PWA 阅读器**

支持标准开放协议只读采集（RSS / Atom、IMAP / Apple Mail、本地与 iCloud 目录、iOS 快捷指令及 Webhook API），<br>经脱敏清洗、OCR 与多模态读图、群聊异动捕捉、跨源事件研判与证据溯源校验后生成每日简报，通过 PWA 与 Web Push 推送。

[![Python](https://img.shields.io/badge/Python-%3E%3D3.12-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)
[![Stack](https://img.shields.io/badge/Stack-FastAPI%20%C2%B7%20SQLite%20FTS5%20%C2%B7%20PWA-009688)](#系统架构)
[![Platform](https://img.shields.io/badge/Platform-macOS%20%C2%B7%20Linux-555555)](#环境要求)

[核心特性](#核心特性) · [系统架构](#系统架构) · [快速开始](#快速开始) · [配置与定时运维](#核心配置与定时运维) · [Webhook 接入](#外部采集插件接入协议) · [测试与开发](#测试与开发) · [安全与隐私](#安全与隐私) · [开源溯源与许可](#开源溯源与致谢)

</div>

---

## 核心特性

### 1. 多源开放协议只读采集

- **RSS / Atom 订阅**（`app/collectors/rss.py`）：按 `config/channels.yaml` 拉取标准订阅源，支持配合 `docker/docker-compose.yml` 中的 RSSHub 容器扩展订阅源。
- **IMAP 与本机 Apple Mail 只读邮件**（`app/collectors/email_imap.py`、`app/collectors/apple_mail.py`、`app/pipeline/email_triage.py`）：
  - 支持 IMAP `EXAMINE` 只读模式与 macOS 本机 Apple Mail（`Envelope Index` + `.emlx`）免二次登录只读同步，**绝不修改未读状态或邮件目录结构**。
  - 提取发件域名、邮件头信号与附件元数据，经两阶段大模型初筛分类（**A 类**事务行动 / **B 类**订阅资讯 / **C 类**噪音营销），再分别按事务紧迫度、个人兴趣宪法及 C 类复核防漏独立评判，A 类事务在 PWA「事务邮件」视图独立管理。
- **本地 Dropzone / iCloud 收件箱**（`app/collectors/dropzone.py`、`app/collectors/icloud_inbox.py`）：自动扫描本地 `data/dropzone/pending/` 中的 `.jsonl` / 文本文件，以及跨设备 iCloud 截图、`.webloc` / `.url` 链接投喂。
- **iOS 快捷指令投喂**（`POST /api/ingest/shortcut`）：支持表单与 JSON 上传图片、网页分享与批注，使用 `scripts/build_shortcut.py` 一键生成并签名 `.shortcut`。URL 解析依次尝试本地已采集库、公开分享链接快路径与 `trafilatura` 正文抽取，并可通过 `SHORTCUT_RENDERER` 启用 Playwright + Chrome 渲染与视觉兜底（未安装 Chrome 时自动跳过）。
- **标准 Webhook API**（`POST /api/ingest`）：为外部自建采集脚本或自动化工作流提供统一的 JSON 批量投喂入口。

### 2. 智能处理流水线与严格溯源

- **内容清洗与脱敏**（`app/pipeline/sanitize.py`）：过滤播放器及模板噪声；发送给模型网关前自动脱敏手机号、邮箱与号码串等敏感信息。
- **OCR 与多模态读图**（`app/pipeline/ocr.py`、`app/pipeline/image_reader.py`）：支持 macOS Apple Vision 本地离线识别（含长图自动切片）与远端视觉模型兜底，并配备文件哈希与感知哈希缓存去重。
- **群聊 Map-Reduce 提炼与跨源合并**（`app/pipeline/chat_distill.py`、`app/pipeline/consolidate.py`）：对高噪群聊按字符容量动态分箱提纯、去重，并执行跨源事件合并与交叉印证。
- **群聊异动与暗流引擎（Undercurrent）**（`app/pipeline/undercurrent.py`）：默认随早晚报启用（`UNDERCURRENT_ENABLED=true`），**独立于个人兴趣宪法**，通过已配置的 Magpie 网关扫描近 48 小时通过 Webhook / Dropzone 接入的活跃群聊正文与关联 OCR（未接入群聊数据时自动跳过），捕捉突发预警、平台规则变更、未公开传闻与群内冲突，并在 PWA「群聊异动」视图提供赞 / 踩 / 批注校准与自定义筛选规则闭环。
- **Magpie 统一网关分析与溯源校验**（`app/pipeline/analyze.py`、`app/pipeline/grounding.py`）：严格基于原文证据生成结构化标题、摘要、要点与评分，并验证 `[来源·频道 时间]` 归因。

### 3. 长期记忆、专题 Wiki 与主动深挖

- **可演化的长期记忆**（`app/memory/`）：支持在线编辑「个人兴趣宪法」、👍 / 👎 与批注反馈、夜间 Dreaming 自动反思与容错专题 Wiki 编译（`reflect.py`、`topics.py`），以及 Markdown + SQLite FTS5 + 可选 Qdrant 向量的混合召回（`retriever.py`）。
- **多源研判与专题时间线**：PWA 阅读器支持在「多源研判」「专题时间线」「原始素材」之间切换。日报自动标记信源分歧与多方视角，研判页展示交叉核验、观点对比和来源快照；时间线串联专题进展，支持置顶重点追踪及在记忆页编辑 Wiki「手动备注」。
- **主动深挖与本地打捞**（`app/search/probe.py`）：结合 Brave 检索、Tavily 核验与本地最近 14 天 SQLite FTS5 存量打捞，在阅读器展示核实徽章、补充证据与上次深挖时间，并支持手动重新深挖。

### 4. 响应式 PWA 阅读器与自动化运维

- **5 大工作区视图**（`app/web/`）：日报、事务邮件、群聊异动、记忆、采集与设置；支持图片灯箱、群聊对话气泡式原文排版、历史期次 `?full_limit=1` 按需懒加载与 GZip / ETag 304 静态缓存。
- **治理与推送**：支持频道分级（`PUT /api/channels/tiers`）、本地频道黑名单（`/api/channels/blacklist`）、各通道 24 小时采集水位监控（`GET /api/watermarks`）以及 VAPID Web Push 早晚报推送（`app/push/webpush.py`）。
- **冷热分层清理与 NAS 一致性冷备**：`app/jobs/housekeeping.py` 自动清理过期素材与孤立媒体并轮转兴趣宪法历史；`scripts/backup_to_nas.sh` 与 `scripts/verify_backup.py` 提供 SQLite + Qdrant 在线快照冷备与隔离恢复演练。

> 更多架构权衡与已确认的校验边界，请参阅 [docs/audit-decisions.md](docs/audit-decisions.md)。

---

## 系统架构

![Info Radar 系统架构](docs/assets/architecture.svg)

<details>
<summary>展开查看纯文本 Mermaid 架构图</summary>

```mermaid
flowchart TB
    subgraph Input["1. 多源开放协议只读采集"]
        direction LR
        I1["RSS / Atom · RSSHub"]
        I2["IMAP / Apple Mail 只读"]
        I3["Dropzone / iCloud"]
        I4["iOS 快捷指令"]
        I5["Webhook /api/ingest"]
    end

    subgraph Pipeline["2. 智能处理与研判流水线"]
        direction LR
        P1["清洗脱敏 · OCR / 视觉读图"]
        P2["邮件 A/B/C 分流"]
        P3["群聊提纯 · 暗流异动"]
        P4["Magpie 研判 · 跨源合并 · 溯源"]
        P5["主动深挖 · Brave / Tavily / FTS5"]
        P1 --> P2 & P3
        P2 & P3 --> P4 --> P5
    end

    subgraph Storage["3. 本地信息库与长期记忆"]
        direction LR
        S1[("SQLite + FTS5 信息库")]
        S2["Markdown 记忆 · 专题 Wiki"]
        S3[("Qdrant 向量库 · 可选")]
        S4["夜间 Dreaming 反思与编译"]
        S1 <--> S2
        S1 <--> S3
        S1 -.-> S4
        S4 --> S2
    end

    subgraph Delivery["4. PWA 阅读器与运维闭环"]
        direction LR
        D1["PWA 5 视图阅读器"]
        D2["Web Push 早晚报推送"]
        D3["赞/踩反馈 · 宪法与规则校准"]
        D4["Housekeeping · NAS 快照冷备"]
    end

    Input --> Pipeline
    Pipeline --> Storage
    Storage --> Delivery
    D3 -. "偏好与规则演化" .-> S4

    classDef inputNode fill:#EFF6FF,stroke:#3B82F6,color:#1E3A8A,stroke-width:1.5px
    classDef pipeNode fill:#ECFDF5,stroke:#10B981,color:#064E3B,stroke-width:1.5px
    classDef alertNode fill:#FFF7ED,stroke:#F97316,color:#7C2D12,stroke-width:1.5px
    classDef storeNode fill:#F5F3FF,stroke:#8B5CF6,color:#4C1D95,stroke-width:1.5px
    classDef outNode fill:#F8FAFC,stroke:#64748B,color:#0F172A,stroke-width:1.5px

    class I1,I2,I3,I4,I5 inputNode
    class P1,P2,P4,P5 pipeNode
    class P3 alertNode
    class S1,S2,S3,S4 storeNode
    class D1,D2,D3,D4 outNode

    style Input fill:transparent,stroke:#3B82F6,stroke-width:1.5px,stroke-dasharray:4 3
    style Pipeline fill:transparent,stroke:#10B981,stroke-width:1.5px,stroke-dasharray:4 3
    style Storage fill:transparent,stroke:#8B5CF6,stroke-width:1.5px,stroke-dasharray:4 3
    style Delivery fill:transparent,stroke:#64748B,stroke-width:1.5px,stroke-dasharray:4 3
```

</details>

### 目录结构

```text
info-radar/
├── app/
│   ├── collectors/        # RSS、IMAP、Apple Mail、Dropzone、iCloud 只读采集器
│   ├── pipeline/          # 清洗脱敏、OCR/视觉读图、邮件分流、群聊提纯、暗流引擎、跨源合并与溯源校验
│   ├── memory/            # 兴趣宪法、Dreaming 反思、专题 Wiki、实体/来源画像与混合检索
│   ├── search/            # 主动深挖、Brave/Tavily 检索与本地 FTS5 存量打捞
│   ├── jobs/              # collect（采集）、digest（早晚报）、housekeeping（冷热清理）定时入口
│   ├── push/              # VAPID Web Push 推送
│   ├── web/               # 零构建响应式 PWA 前端（HTML / CSS / JS / Service Worker）
│   ├── config.py          # 配置与环境变量加载
│   ├── db.py              # SQLite + FTS5 持久化与事务治理
│   ├── main.py            # FastAPI 应用与全部 API 路由
│   ├── media_cache.py     # 本地媒体缓存与缩略图
│   ├── schemas.py         # Pydantic 数据契约
│   ├── security.py        # Tailscale / Bearer / 会话鉴权
│   └── vector_store.py    # Qdrant 客户端封装
├── config/                # RSS 订阅源与邮箱配置模板（channels.yaml、email_accounts.yaml）
├── docker/                # 可选 RSSHub 容器编排（docker-compose.yml）
├── docs/                  # 设计权衡与审计边界文档（audit-decisions.md）
├── launchd/               # macOS launchd 后台服务与定时任务 plist 模板
├── scripts/               # 连通性自检、快捷指令生成、NAS 备份与恢复演练、浏览器测试脚本
└── tests/                 # 单元、集成测试及 Playwright 浏览器端到端测试（tests/browser/）
```

---

## 快速开始

### 环境要求

| 类别 | 组件 | 说明 |
|---|---|---|
| **必需** | Python `>= 3.12` | 项目运行与开发基础环境 |
| **必需** | [uv](https://docs.astral.sh/uv/) | 依赖安装与脚本执行 |
| **必需** | OpenAI 兼容模型网关 | 推荐使用 [yetone/magpie](https://github.com/yetone/magpie) 统一管理模型路由与密钥 |
| **可选** | Docker / OrbStack | 仅在需要通过 `docker/docker-compose.yml` 自托管 RSSHub 时使用 |
| **可选** | Ollama（`bge-m3`）+ Qdrant | 启用本地向量语义召回（不启用也可仅用 Markdown + SQLite FTS5） |
| **可选** | Brave / Tavily API Key | 启用主动深挖中的外部联网核验（未配置时自动降级为本地 FTS5 证据打捞） |
| **可选（macOS）** | Apple Vision / Apple Mail / `launchd` | 原生离线 OCR、免二次登录只读邮件与系统级定时守护 |

### 1. 克隆仓库并安装依赖

```bash
git clone https://github.com/lilongsky/info-radar.git
cd info-radar
uv sync
```

### 2. 配置环境变量与数据源

```bash
cp .env.example .env
```

按实际环境编辑 `.env`（至少填写 `PWA_ACCESS_TOKEN`、`INGEST_BEARER_TOKEN`、`MAGPIE_BASE_URL`、`MAGPIE_API_KEY` 与模型名），并按需修改：

- `config/channels.yaml`：RSS / Atom 订阅源列表
- `config/email_accounts.yaml`：IMAP 邮箱配置、Apple Mail 选项与前置过滤规则

### 3. 启动 RSSHub（可选）

如果订阅源依赖自托管 RSSHub，可启动内置编排容器（默认监听 `127.0.0.1:11200`）：

```bash
docker compose -f docker/docker-compose.yml up -d
```

### 4. 连通性自检（推荐）

在首次跑通采集和日报前，可使用内置脚本逐项验证外部依赖：

```bash
# 1. 验证 Magpie 大模型与多模态视觉连通性
uv run python scripts/verify_llm.py

# 2. 验证 IMAP 只读邮箱连接（可指定 --account <id>）
uv run python scripts/verify_email_imap.py

# 3. 验证 macOS 本机 Apple Mail 只读权限（需授予终端/Python 完全磁盘访问权限）
uv run python scripts/verify_apple_mail.py

# 4. 验证 macOS Apple Vision 本地 OCR（需传入测试图片路径）
uv run python scripts/test_vision_ocr.py /path/to/sample.png
```

### 5. 启动服务与试跑流水线

```bash
# 启动 FastAPI + PWA Web 服务（默认监听 http://127.0.0.1:8787）
uv run uvicorn app.main:app --host 127.0.0.1 --port 8787

# 在另一终端干跑采集与早晚报任务，验证配置无误
uv run python -m app.jobs.collect --dry-run
uv run python -m app.jobs.digest --dry-run
```

> **iOS 快捷指令生成**：完成 `.env` 中的 `PUBLIC_BASE_URL`（或服务端地址）与 `INGEST_BEARER_TOKEN` 配置后，可运行 `uv run python scripts/build_shortcut.py` 一键生成并签名「投喂到信息雷达」`.shortcut` 文件。

---

## 核心配置与定时运维

### 关键环境变量速查

以下仅列出核心配置项，完整字段与默认值请直接查阅 [`.env.example`](.env.example)：

| 分组 | 变量名 | 说明 |
|---|---|---|
| **访问控制** | `APP_HOST` / `APP_PORT` | 服务监听地址与端口（默认 `127.0.0.1:8787`） |
| **访问控制** | `PWA_ACCESS_TOKEN` / `INGEST_BEARER_TOKEN` | PWA 登录口令与 Webhook/快捷指令 Bearer Token |
| **访问控制** | `ALLOWED_TS_USERS` / `PWA_TAILSCALE_AUTH` | Tailscale 登录账号白名单与免口令代理开关 |
| **模型网关** | `MAGPIE_BASE_URL` / `MAGPIE_API_KEY` | Magpie 统一网关地址与密钥 |
| **模型网关** | `LLM_MODEL_ANALYZE` / `LLM_MODEL_VISION` | 文本分析与视觉理解逻辑模型名 |
| **群聊与暗流** | `CHAT_DISTILL_ENABLED` / `TG_DISTILL_ENABLED` | 群聊 Map-Reduce 与广播频道流提纯开关（接入对应来源时生效） |
| **群聊与暗流** | `UNDERCURRENT_ENABLED` / `UNDERCURRENT_SELF_AUTHORS` | 群聊异动暗流引擎开关及去重时排除的自身发言人名称 |
| **检索与记忆** | `ACTIVE_SEARCH_ENABLED` / `BRAVE_API_KEY` / `TAVILY_API_KEY` | 日报自动补查与主动深挖外部搜索密钥 |
| **检索与记忆** | `MEMORY_RETRIEVAL_BACKENDS` / `QDRANT_URL` | 记忆召回后端（`markdown_index,sqlite_fts5,qdrant_vector`）与向量库地址 |
| **OCR 与渲染** | `OCR_BACKEND` / `SHORTCUT_RENDERER` | `apple_vision` 或 `remote_api`；快捷指令 URL 渲染兜底（`playwright` \| `none`） |
| **邮件与收件箱** | `APPLE_MAIL_ENABLED` / `EMAIL_TRIAGE_ENABLED` / `ICLOUD_INBOX_DIR` | 本机 Apple Mail 开关、LLM 邮件分流与 iCloud 收件箱绝对路径 |
| **运维与推送** | `VAPID_PUBLIC_KEY` / `VAPID_PRIVATE_KEY` | iOS PWA Web Push VAPID 密钥对 |
| **运维与推送** | `HOUSEKEEPING_HOT_DAYS` / `HOUSEKEEPING_COLD_DAYS` | 热数据保留天数（至少 14 天）与冷数据清理阈值 |
| **冷备目标** | `NAS_SSH_HOST` / `NAS_BACKUP_DIR` | NAS SSH 主机别名与冷备目标路径 |

### 后台服务与定时任务（macOS `launchd`）

仓库 `launchd/` 目录下提供了完整的后台守护与定时任务模板。部署前请将其中的 `/Users/YOUR_USER` 替换为实际用户目录绝对路径（`plist` 不支持 `~` 缩写），再复制并加载至 `~/Library/LaunchAgents/`：

| 模板文件 | 执行入口 | 默认周期 | 职责说明 |
|---|---|---|---|
| `launchd/com.inforadar.server.plist` | `uvicorn app.main:app` | 常驻（`KeepAlive`） | 运行 PWA 与 REST API 服务 |
| `launchd/com.inforadar.collect.plist` | `python -m app.jobs.collect` | 每 30 分钟 | 拉取 RSS、IMAP / Apple Mail、Dropzone / iCloud 并补齐向量索引 |
| `launchd/com.inforadar.digest.plist` | `python -m app.jobs.digest` | 每日 `07:30` / `22:30` | 生成早晚报、运行邮件分流、群聊提纯、暗流检测、跨源研判与 Web Push |
| `launchd/com.inforadar.dream.plist` | `python -m app.memory.reflect --dream` | 每日 `02:15` | 执行夜间 Dreaming 偏好反思与专题 Wiki 容错编译 |
| `launchd/com.inforadar.housekeeping.plist` | `python -m app.jobs.housekeeping` | 每日 `03:05` | 冷热存储分层清理、孤立媒体回收与宪法快照轮转 |
| `launchd/com.inforadar.backup.plist` | `scripts/backup_to_nas.sh` | 每日 `03:30` | 对 SQLite 与 Qdrant 执行在线一致性快照并增量同步至 NAS |

> **手动运维常用参数**：
> - `uv run python -m app.jobs.digest --edition am --reanalyze-recent`：重算最近 36 小时活跃素材并生成早报
> - `uv run python -m app.memory.reflect --dream --topics-only --force`：强制单跑一次专题 Wiki 编译
> - `uv run python -m app.jobs.housekeeping --dry-run`：预览冷热数据清理范围（加 `--vacuum` 可执行 SQLite 压缩）
> - `uv run python scripts/verify_backup.py`：从 NAS 只读拉取最新冷备批次并在临时目录执行恢复演练

---

## 外部采集插件接入协议

任何自建采集脚本或自动化工具都可以通过标准 Webhook 接口向 Info Radar 投喂数据：

- **端点**：`POST /api/ingest`
- **请求头**：
  - `Authorization: Bearer <INGEST_BEARER_TOKEN>`
  - `Content-Type: application/json`
- **请求体**：支持单个 JSON 对象或最多 **200** 条对象的 JSON 数组（单次请求上限 **22 MB**）。

### 字段说明

| 字段 | 必填 | 说明 |
|---|---|---|
| `source` | 是 | 来源标识，例如 `manual`、`email`、`wechat_mp`、`qq_group`、`wechat_group`、`xiaoheihe`、`coolapk` |
| `channel_id` | 是 | 频道 / 群聊 / 订阅 ID（如 `tech-blog`） |
| `channel_name` | 是 | 展示用的频道名称 |
| `message_id` | 是 | 频道内唯一消息 ID，用于幂等去重 |
| `timestamp` | 是 | **必须带时区**的 ISO-8601 时间（如 `2026-11-28T23:00:00+08:00`） |
| `author` | 否 | 作者名称 |
| `content` | 否 | 正文文本（最长 120,000 字符） |
| `url` | 否 | 原文链接（仅接受 `http://` / `https://`） |
| `images` | 否 | 图片列表（最多 12 张），每项为 `{"ref": "...", "is_sticker": false, "ocr_text": ""}`；`ref` 支持 `data:image/png;base64,...` 内联图片或 `IMAGE_URL_HOSTS` 白名单内的 URL |
| `batch_meta` | 否 | 可选：`{"is_manual_highlight": false, "expected_interval_hours": 12}` |
| `chat_meta` | 否 | 可选群聊同步元数据：`{"forward_hashes": [...], "forward_parse": "ok\|recovered\|regex\|failed", "uncached_image_md5s": [...]}`，用于跨群合并转发识别与溯源 |

### `curl` 批量投喂示例

```bash
curl -X POST "http://127.0.0.1:8787/api/ingest" \
  -H "Authorization: Bearer ${INGEST_BEARER_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '[
    {
      "source": "manual",
      "channel_id": "custom-scraper",
      "channel_name": "自建技术雷达",
      "message_id": "post-20261128-001",
      "author": "Alice",
      "timestamp": "2026-11-28T22:30:00+08:00",
      "content": "本地推理引擎发布 2.0 版本，内存占用下降 30%。",
      "url": "https://example.com/posts/001",
      "batch_meta": {
        "is_manual_highlight": false,
        "expected_interval_hours": 24
      }
    }
  ]'
```

<details>
<summary>展开查看：iOS 快捷指令端点（<code>/api/ingest/shortcut</code>）与 Dropzone 离线同步心跳格式（<code>sync_heartbeat_v1</code>）</summary>

- **iOS 快捷指令端点**：`POST /api/ingest/shortcut`（同样使用 `Authorization: Bearer <INGEST_BEARER_TOKEN>`），支持表单与 JSON 混合上传图片、网页链接与批注，返回写入后的条目 ID 与后台抽取状态。
- **Dropzone 离线同步心跳（可选）**：当外部采集端通过向 `data/dropzone/pending/` 写入 `.jsonl` 文件进行离线投喂时，可同时写入一份 `sync_heartbeat_v1` JSON 文件上报采集状态与水位：

```json
{
  "schema": "sync_heartbeat_v1",
  "batch_id": "batch_20261128T140000Z_a1b2c3d4",
  "producer": "external-worker",
  "scanned_at": "2026-11-28T14:00:00Z",
  "expected_interval_hours": 26,
  "sources": {
    "wechat_mp": {
      "enabled": true,
      "ok": true,
      "exported_items": 12,
      "active_channels": 5,
      "error": null
    }
  }
}
```

</details>

---

## 测试与开发

```bash
# 运行全部单元与集成测试（默认跳过需要 Chromium 的浏览器用例）
uv run pytest

# 运行浏览器端到端测试（自动安装 Playwright Chromium 并执行 tests/browser/）
scripts/run_browser_tests.sh

# 仅调试指定浏览器用例或使用本机 Chrome 渠道
scripts/run_browser_tests.sh -k memory --headed
RADAR_SKIP_BROWSER_INSTALL=1 scripts/run_browser_tests.sh --browser-channel chrome
```

- 每个浏览器端到端用例均使用独立的种子数据和服务实例，并通过请求门控精确控制请求到达服务端、响应回到页面的先后顺序，用来覆盖记忆编辑器的保存、读取与登录过期等复杂时序。
- 在修改主链路、记忆 / 专题编译、主动检索、黑名单或数据清理逻辑前，请先阅读 [docs/audit-decisions.md](docs/audit-decisions.md) 中已确认的设计权衡与校验边界。

---

## 安全与隐私

- **邮件只读原则**：IMAP 邮箱认证请**务必使用应用专用密码或授权码**，切勿填写邮箱登录主密码；IMAP `EXAMINE` 与 Apple Mail 采集全程保持只读，不修改未读标记。
- **凭据与数据隔离**：请妥善保管 `.env`、各类 Token 与本地 `data/` 目录，切勿提交到版本库；外发至大模型网关的正文会自动过滤手机号、邮箱与号码串等敏感字段。
- **最小暴露面部署**：建议始终将服务绑定在 `127.0.0.1`（`pyproject.toml` / `app/main.py` 默认已关闭公开 Swagger 文档页 `docs_url=None`），并通过 Tailscale HTTPS Serve 配合 `ALLOWED_TS_USERS` 与 `PWA_ACCESS_TOKEN` 实现零信任访问控制。

---

## 开源溯源与致谢

Info Radar 的业务代码均为独立编写（仓库内未拷贝或内嵌第三方源码），在架构设计、外部基础设施协同与底层能力上受益于以下优秀开源项目，特此溯源与致谢：

### 1. 设计理念与架构启发（仅借鉴设计思路，未复用源码）

- **[zexuanw958-svg/dafeiyu-config-pack](https://github.com/zexuanw958-svg/dafeiyu-config-pack)**（`MIT`）：启发了严格的来源与时间标签防串台机制（`[来源·频道 时间]` 原文溯源）、周期性偏好提炼与演化思路（在本项目中演进为「个人兴趣宪法」与每周自动反思），以及多源每日时间线归并实践。
- **[lxfight-s-Astrbot-Plugins/astrbot_plugin_livingmemory](https://github.com/lxfight-s-Astrbot-Plugins/astrbot_plugin_livingmemory)**（[AstrBot](https://github.com/AstrBotDevs/AstrBot) 生态插件，`AGPL-3.0`）：启发了长期记忆动态生命周期、混合检索与周期性反思演化的设计理念（本项目 `app/memory/` 为独立全新实现，未包含或衍生自其代码）。

### 2. 协同开源服务与模型底座（标准协议通信 / 独立容器协同）

- **[yetone/magpie](https://github.com/yetone/magpie)**（`MIT`）：OpenAI 兼容的大模型与多模态统一网关，提供模型路由、降级兜底与密钥管理。
- **[DIYgod/RSSHub](https://github.com/DIYgod/RSSHub)**（`AGPL-3.0`）：可选的外部独立 RSS 生成容器（见 `docker/docker-compose.yml`）；本项目仅通过标准 HTTP 协议订阅其输出的 RSS/Atom 流，未静态链接或打包任何 RSSHub 代码。
- **[qdrant/qdrant](https://github.com/qdrant/qdrant)**（`Apache-2.0`）：可选向量检索引擎，支撑长期记忆与历史事件的语义召回（`app/vector_store.py`）。
- **[ollama/ollama](https://github.com/ollama/ollama)**（`MIT`）与 **[FlagOpen/FlagEmbedding](https://github.com/FlagOpen/FlagEmbedding)**（`BAAI/bge-m3`，`MIT`）：本地 Embedding 推理服务与默认多语言向量模型（`app/pipeline/embed.py`）。
- **[tailscale/tailscale](https://github.com/tailscale/tailscale)**（`BSD-3-Clause`）：内网组网与 HTTPS 反向代理，配合身份请求头实现零信任访问控制（`app/security.py`）。
- **[astral-sh/uv](https://github.com/astral-sh/uv)**（`Apache-2.0 / MIT`）：高性能 Python 依赖与环境管理工具。

### 3. 核心开源依赖库

本项目直接依赖的开源组件均采用与 `MIT` 兼容的开源协议：

- **Web 框架与数据校验**：[FastAPI](https://github.com/fastapi/fastapi)（`MIT`）、[Starlette](https://github.com/Kludex/starlette)（`BSD-3-Clause`）、[Uvicorn](https://github.com/Kludex/uvicorn)（`BSD-3-Clause`）、[Pydantic](https://github.com/pydantic/pydantic)（`MIT`）、[python-multipart](https://github.com/Kludex/python-multipart)（`Apache-2.0`）
- **网络通信、订阅与网页/邮件解析**：[HTTPX](https://github.com/encode/httpx)（`BSD-3-Clause`）、[Requests](https://github.com/psf/requests)（`Apache-2.0`）、[feedparser](https://github.com/kurtmckee/feedparser)（`BSD-2-Clause`）、[imap-tools](https://github.com/ikvk/imap_tools)（`Apache-2.0`）、[trafilatura](https://github.com/adbar/trafilatura)（`Apache-2.0`）、[Playwright](https://github.com/microsoft/playwright-python)（`Apache-2.0`，可选无头浏览器渲染兜底）、[python-socks](https://github.com/romis2012/python-socks)（`Apache-2.0`）、[PyYAML](https://github.com/yaml/pyyaml)（`MIT`）、[python-dotenv](https://github.com/theskumar/python-dotenv)（`BSD-3-Clause`）
- **图像处理、感知哈希与本地 OCR**：[Pillow](https://github.com/python-pillow/Pillow)（`MIT-CMU`）、[ImageHash](https://github.com/JohannesBuchner/imagehash)（`BSD-2-Clause`）、[PyObjC](https://github.com/ronaldoussoren/pyobjc)（`pyobjc-framework-Vision` / `pyobjc-framework-Quartz`，`MIT`，驱动 macOS Apple Vision 本地 OCR）
- **Web Push 推送、全文检索与测试**：[pywebpush](https://github.com/web-push-libs/pywebpush)（`MPL-2.0`）、[py-vapid](https://github.com/mozilla-services/vapid)（`MPL-2.0`）、[SQLite & FTS5](https://www.sqlite.org/)（`Public Domain`）、[pytest](https://github.com/pytest-dev/pytest)（`MIT`）、[Playwright](https://github.com/microsoft/playwright-python)（`Apache-2.0`，浏览器测试）

---

## 免责声明

本项目仅包含标准开放协议接入与本地 AI 处理/展示引擎，仅供个人学习与技术研究使用。如使用者自行编写外部采集插件接入第三方平台数据，请严格遵守对应平台的服务条款、robots 协议及相关法律法规，一切后果由使用者自行承担。

## 署名与许可

本项目采用 **MIT License** 开源，版权归 **lilongsky** 所有（`Copyright (c) 2026 lilongsky`）。

- 使用、修改或再分发本项目代码时，**必须保留 [LICENSE](LICENSE) 文件中的版权声明与许可声明**。
- 欢迎在衍生项目的 README 或说明中注明：**基于 `lilongsky/info-radar`**。
