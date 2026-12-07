# Info Radar（信息雷达）

本地优先的 AI 信息聚合、长期记忆与早晚报引擎 + PWA 前端：支持标准开放协议输入（RSS / Atom、IMAP 只读邮件、本地 / iCloud 目录投喂、iOS 快捷指令与标准 Webhook API），经清洗、OCR 与多模态读图、群聊提炼、跨源事件合并及大模型筛选摘要后生成每日简报，通过 PWA 与 Web Push 推送，并支持本地记忆检索与 NAS 一致性冷备。

---

## 核心架构与功能

- **标准开放协议输入**
  - **RSS / Atom 订阅（`app/collectors/rss.py`）**：按 `config/channels.yaml` 拉取标准订阅源，可按需搭配 `docker/docker-compose.yml` 中的 RSSHub 使用。
  - **IMAP & 本机 Apple Mail 只读邮件（`app/collectors/email_imap.py`、`app/collectors/apple_mail.py`、`app/pipeline/email_triage.py`）**：支持 IMAP `EXAMINE` 只读模式与 Mac mini 本机 Apple Mail（`Envelope Index` + `.emlx`）免二次登录只读同步，绝不修改未读状态；提取发件域名、邮件头信号与附件元数据，由大模型全量初筛分类（A 类事务行动 / B 类订阅资讯 / C 类噪音营销），再分别按事务紧迫度、兴趣宪法及 C 类复核防漏独立评判，A 类事务独立列出管理。
  - **本地 Dropzone / iCloud 收件箱（`app/collectors/dropzone.py`、`app/collectors/icloud_inbox.py`）**：支持自动扫描本地 `data/dropzone/pending/` 的 `.jsonl` / 文本文件与跨设备 iCloud 截图、`.webloc` / `.url` 链接投喂。
  - **iOS 快捷指令投喂（`POST /api/ingest/shortcut`）**支持表单与 JSON 上传图片、网页分享与批注。用 `scripts/build_shortcut.py` 一键生成并签名 `.shortcut`。URL 解析依次尝试本地已采集库、公开分享链接的快路径和 `trafilatura` 正文抽取，最后可通过 `SHORTCUT_RENDERER` 启用 Playwright + Chrome 渲染与视觉兜底，缺少 Chrome 时跳过。
  - **标准 Webhook API（`POST /api/ingest`）**：为外部自建采集脚本或自动化工具提供统一的 JSON 批量投喂入口。
- **智能处理流水线（`app/pipeline/`）**
  - **内容清洗与脱敏（`sanitize.py`）**：过滤播放器噪声，发送给模型前自动脱敏手机号、邮箱与号码串。
  - **OCR 与多模态读图（`ocr.py`、`image_reader.py`）**：支持 macOS Apple Vision 本地识别与远端视觉模型兜底，带哈希与感知哈希缓存。
  - **群聊 Map-Reduce 提炼与跨源事件合并（`chat_distill.py`、`consolidate.py`）**：对高噪信息流做分箱提纯、去重与跨源交叉印证。
  - **群聊异动与暗流引擎（`undercurrent.py`）**：默认启用（`UNDERCURRENT_ENABLED=true`），独立于个人兴趣宪法，通过已配置的 Magpie 网关扫描近 48 小时活跃群聊（`qq_group` / `wechat_group` / `tg_group`）正文与关联 OCR，捕捉突发预警、平台规则变更、未公开传闻与群内冲突，并在 PWA「群聊异动」视图提供赞/踩/批注校准与自定义筛选规则闭环。
  - **Magpie 统一网关分析与溯源校验（`analyze.py`、`grounding.py`）**：严格基于原文证据生成结构化标题、摘要、要点与评分。
- **长期记忆与反馈闭环（`app/memory/`）**
  - 支持「个人兴趣宪法」编辑、👍/👎 与批注反馈、每周自动反思（`reflect.py`）、专题 Wiki 容错编译（`topics.py`），以及 Markdown + SQLite FTS5 + 可选 Qdrant 向量的混合召回。
- **PWA 前端与运维（`app/web/`、`app/push/`、`scripts/`）**
  - 响应式早晚报阅读器（含图片灯箱、群聊对话气泡式原文排版、历史期次 `?full_limit=1` 按需懒加载与 GZip / ETag 304 静态缓存）、长期记忆编辑、各通道健康度与 24h 水位监控、本地通道黑名单、VAPID Web Push 推送，以及 `scripts/backup_to_nas.sh` NAS 在线快照冷备。
  - **多源研判与专题 Wiki**。阅读器在「多源研判」「专题时间线」「原始素材」之间切换。日报标记信源分歧与多方视角，研判页展示交叉核验、观点对比和来源快照。时间线串联专题进展，可设为重点追踪，并在记忆页编辑 Wiki 的「手动备注」。
  - **主动深挖**。配套服务端使用 Brave 检索、Tavily 核验，并通过 SQLite FTS5 打捞本地最近 14 天的群聊与存量档案。阅读器展示核实与深挖徽章、补充证据和上次深挖时间，支持重新深挖。

启用这些阅读器功能需要服务端提供增强的事件详情、`GET /api/topics/{id_or_slug}`、`PUT /api/topics/{id}/pin`、记忆手动备注写入、`POST /api/events/{id}/probe` 与 `/api/undercurrent*` 暗流接口；架构权衡与已确认的校验边界见 [docs/audit-decisions.md](docs/audit-decisions.md)。

---

## 快速开始

### 1. 安装依赖

需要 Python `>=3.12`，推荐使用 [uv](https://docs.astral.sh/uv/)：

```bash
uv sync
```

### 2. 配置环境变量

```bash
cp .env.example .env
```

按实际环境填写 `.env` 中的服务鉴权 Token、Magpie 模型网关及所需数据源配置，并根据需要编辑：

- `config/channels.yaml`：RSS / Atom 订阅源列表
- `config/email_accounts.yaml`：IMAP 邮箱与本地过滤规则

### 3. 启动 RSSHub（可选）

如果订阅源依赖 RSSHub，可启动 `docker/docker-compose.yml` 中的容器：

```bash
docker compose -f docker/docker-compose.yml up -d
```

### 4. 启动服务与运行测试

```bash
uv run uvicorn app.main:app --host 127.0.0.1 --port 8787
uv run pytest
```

`uv run pytest` 只跑单元与集成测试。前端的端到端浏览器测试（`tests/browser/`，Playwright + Chromium）默认不跑，本地与 CI 统一用：

```bash
scripts/run_browser_tests.sh
```

脚本会先安装 Playwright 的 Chromium（CI 中附带系统依赖），再运行全部浏览器用例；额外参数原样传给 pytest（如 `-k memory --headed`）。每个用例使用独立的种子数据和服务实例，并通过请求门控精确控制请求到达服务端、响应回到页面的先后顺序，用来覆盖记忆编辑器的保存、读取与登录过期等时序。

### 5. macOS `launchd` 定时任务（可选）

`launchd/*.plist` 提供了服务端、采集、日报与冷备的定时配置示例。使用前请将其中的 `/Users/YOUR_USER` 替换为你的实际用户目录（`plist` 不支持 `~` 缩写），再加载到 `~/Library/LaunchAgents/`。

配套服务端通过 `app/jobs/housekeeping.py` 整理冷热存储，清理过期素材与孤立媒体，并轮转兴趣宪法历史。macOS 定时配置见 `launchd/com.inforadar.housekeeping.plist`。

---

## 外部采集插件接入（`POST /api/ingest`）

任何自建采集脚本都可以通过标准 Webhook 接口向 Info Radar 投喂数据：

- **端点**：`POST /api/ingest`
- **请求头**：
  - `Authorization: Bearer <INGEST_BEARER_TOKEN>`
  - `Content-Type: application/json`
- **请求体**：支持单个 JSON 对象或最多 **200** 条对象的 JSON 数组（单次请求上限 22 MB）。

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

### Dropzone 离线同步心跳（可选）

如果外部采集端通过向 `data/dropzone/pending/` 写入 `.jsonl` 文件进行离线投喂，也可以写入一份 `sync_heartbeat_v1` JSON 文件上报采集状态与水位：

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

---

## 安全提示

- IMAP 邮箱认证请**务必使用应用专用密码或授权码**，切勿填写邮箱登录主密码。
- 请妥善保管 `.env` 与各类 Token，切勿提交到版本库。
- 建议将服务端绑定在 `127.0.0.1`，并通过 Tailscale 等内网隧道配合 `ALLOWED_TS_USERS` 与 `PWA_ACCESS_TOKEN` 进行访问控制。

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

## 免责声明

本项目仅包含标准开放协议接入与本地 AI 处理/展示引擎，仅供个人学习与技术研究使用。如使用者自行编写外部采集插件接入第三方平台数据，请严格遵守对应平台的服务条款、robots 协议及相关法律法规，一切后果由使用者自行承担。

## 署名与许可

本项目采用 **MIT License** 开源，版权归 **lilongsky** 所有（`Copyright (c) 2026 lilongsky`）。

- 使用、修改或再分发本项目代码时，**必须保留 `LICENSE` 文件中的版权声明与许可声明**。
- 欢迎在衍生项目的 README 或说明中注明：**基于 `lilongsky/info-radar`**。
