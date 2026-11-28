# Info Radar（信息雷达）

本地优先的 AI 信息聚合、长期记忆与早晚报引擎 + PWA 前端：支持标准开放协议输入（RSS / Atom、IMAP 只读邮件、本地 / iCloud 目录投喂、iOS 快捷指令与标准 Webhook API），经清洗、OCR 与多模态读图、群聊提炼、跨源事件合并及大模型筛选摘要后生成每日简报，通过 PWA 与 Web Push 推送，并支持本地记忆检索与 NAS 一致性冷备。

---

## 核心架构与功能

- **标准开放协议输入**
  - **RSS / Atom 订阅（`app/collectors/rss.py`）**：按 `config/channels.yaml` 拉取标准订阅源，可按需搭配 `docker/docker-compose.yml` 中的 RSSHub 使用。
  - **IMAP 只读邮件（`app/collectors/email_imap.py`）**：强制以 `EXAMINE` 只读模式同步，绝不修改未读状态；支持关键词与发件人本地硬过滤（`config/email_accounts.yaml`）。
  - **本地 Dropzone / iCloud 收件箱（`app/collectors/dropzone.py`、`app/collectors/icloud_inbox.py`）**：支持自动扫描本地 `data/dropzone/pending/` 的 `.jsonl` / 文本文件与跨设备 iCloud 截图、`.webloc` / `.url` 链接投喂。
  - **iOS 快捷指令投喂（`POST /api/ingest/shortcut`）**：支持表单上传图片、文本与批注，内置长图切片 OCR。
  - **标准 Webhook API（`POST /api/ingest`）**：为外部自建采集脚本或自动化工具提供统一的 JSON 批量投喂入口。
- **智能处理流水线（`app/pipeline/`）**
  - **内容清洗与脱敏（`sanitize.py`）**：过滤播放器噪声，发送给模型前自动脱敏手机号、邮箱与号码串。
  - **OCR 与多模态读图（`ocr.py`、`image_reader.py`）**：支持 macOS Apple Vision 本地识别与远端视觉模型兜底，带哈希与感知哈希缓存。
  - **群聊 Map-Reduce 提炼与跨源事件合并（`chat_distill.py`、`consolidate.py`）**：对高噪信息流做分箱提纯、去重与跨源交叉印证。
  - **Magpie 统一网关分析与溯源校验（`analyze.py`、`grounding.py`）**：严格基于原文证据生成结构化标题、摘要、要点与评分。
- **长期记忆与反馈闭环（`app/memory/`）**
  - 支持「个人兴趣宪法」编辑、👍/👎 与批注反馈、每周自动反思（`reflect.py`），以及 Markdown + SQLite FTS5 + 可选 Qdrant 向量的混合召回。
- **PWA 前端与运维（`app/web/`、`app/push/`、`scripts/`）**
  - 响应式早晚报阅读器（含图片灯箱与原文溯源展开）、长期记忆编辑、各通道健康度与 24h 水位监控、本地通道黑名单、VAPID Web Push 推送，以及 `scripts/backup_to_nas.sh` NAS 在线快照冷备。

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

### 5. macOS `launchd` 定时任务（可选）

`launchd/*.plist` 提供了服务端、采集、日报与冷备的定时配置示例。使用前请将其中的 `/Users/YOUR_USER` 替换为你的实际用户目录（`plist` 不支持 `~` 缩写），再加载到 `~/Library/LaunchAgents/`。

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
| `source` | 是 | 来源标识：`manual`、`email`、`wechat_mp`、`qq_group`、`wechat_group`、`tg_group`、`bilibili`、`xiaohongshu`、`xiaoheihe`、`coolapk` |
| `channel_id` | 是 | 频道 / 群聊 / 订阅 ID（如 `tech-blog`） |
| `channel_name` | 是 | 展示用的频道名称 |
| `message_id` | 是 | 频道内唯一消息 ID，用于幂等去重 |
| `timestamp` | 是 | **必须带时区**的 ISO-8601 时间（如 `2026-11-28T23:00:00+08:00`） |
| `author` | 否 | 作者名称 |
| `content` | 否 | 正文文本（最长 120,000 字符） |
| `url` | 否 | 原文链接（仅接受 `http://` / `https://`） |
| `images` | 否 | 图片列表（最多 12 张），每项为 `{"ref": "...", "is_sticker": false, "ocr_text": ""}`；`ref` 支持 `data:image/png;base64,...` 内联图片或 `IMAGE_URL_HOSTS` 白名单内的 URL |
| `batch_meta` | 否 | 可选：`{"is_manual_highlight": false, "expected_interval_hours": 12}` |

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

## 免责声明

本项目仅包含标准开放协议接入与本地 AI 处理/展示引擎，仅供个人学习与技术研究使用。如使用者自行编写外部采集插件接入第三方平台数据，请严格遵守对应平台的服务条款、robots 协议及相关法律法规，一切后果由使用者自行承担。

## 署名与许可

本项目采用 **MIT License** 开源，版权归 **lilongsky** 所有（`Copyright (c) 2026 lilongsky`）。

- 使用、修改或再分发本项目代码时，**必须保留 `LICENSE` 文件中的版权声明与许可声明**。
- 欢迎在衍生项目的 README 或说明中注明：**基于 `lilongsky/info-radar`**。
