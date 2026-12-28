# InfoRadar2 架构宪章（Architecture Charter）

- **版本**：v1.0（三方终审定稿：Gemini 4 Carbon · Claude Opus 5.5 · Codex GPT-6.3-Astra）
- **定稿日期**：2026-12-16
- **目标运行环境**：16GB Apple Silicon Mac mini（内置焊死 SSD）+ 外接 SSD（`/Volumes/portable`）+ 独立物理 NAS + 本地视觉/向量服务（Apple Vision + Ollama）+ Magpie ZDR 云端模型网关
- **维护主体**：单人核心开发者 + 多 AI 编码代理长期演进（设计寿命 ≥ 3 年）

> **宪章分层原则**：本文档中的**架构不变量、依赖方向、数据所有权与隐私边界**属于强制宪法（任何修改须经独立 ADR 审批）；所有**天数、字数、并发数、采样率与告警比例**均属于集中于配置文件的可调初始参数，严禁硬编码散落于业务逻辑中。

---

## 0. 十条不可动摇的工程不变量（Constitutional Invariants）

让系统的长期正确性依赖**数据结构与编译/数据库约束**，而不是依赖维护者（人或 AI）“记得规矩”：

1. **只筛话题，不筛立场**：用户偏好只能决定“哪个话题进入视野”，绝无权决定“已选话题内部哪一方观点有资格发言”。
2. **首读不知道用户是谁**：`read(segment, glossary) -> Observation` 的函数签名彻底不含任何用户兴趣或短期盯梢参数，从根源消灭偏好注意力污染与改偏好引发的全库重读账单事故。
3. **缓存键诚实且历史不自动重读**：缓存键必须包含全部真实计算依赖；任何切片只要已有任一版本的 `Observation` 即视为已读，修改 Prompt/模型/偏好绝不自动触发历史重读（历史重读仅限经 `radar plan` 预检预算后手动触发）。
4. **已刊历史不可改写，被引用证据不可裁删**：`issue` 与 `citation` 物理禁止 `UPDATE/DELETE`；凡被任一历史 `issue` 引用的 `artifact` 与媒体对象，数据库触发器与 GC 硬性禁止裁剪为 `stub`（仅人类主人显式执行 `radar erase` 例外）。
5. **自动学习无权篡改宪法**：Dreaming 只能生成带历史反事实预览的有限期提议，经用户明确确认后才写入 `intent`；负向规则永远管不到高后果预警门（Consequence Gate）与短期盯梢任务（Watch Tasks）。
6. **来源缺口诚实披露**：采集异常、评论缺失或离线群未同步必须作为 `Coverage` 元数据透传至整合层；数据不全时只能写“某平台本期数据采集不全”，严禁写成“某社区无人讨论”。
7. **有据少数主张双向对称保底**：无论多数派在吹还是在骂，只要争点表中存在带实质依据（实测、数据、一线复现或口径拆解）的少数主张，成文必须保留至少一句带引用的少数派核心理由，并写明双方样本量（如 `14 人 vs 1 人`），拒绝假平衡与单边通稿。
8. **外接盘不在即刻停机（Fail-Closed）**：只有显式 `radar init` 允许建库（`mode=rwc`）；一切日常服务与 CLI 强制通过内置盘预检器核验挂载点、卷 UUID、实例标识与实际读写权限后以 `mode=rw` 打开数据库，绝不在未挂载路径下静默新建空库。
9. **到点必有回执，可降级不可静默**：云端网关、向量或单源故障时，系统按“完整成刊 → 仅确定性快讯/轻卡 → 明确故障原因的一行出刊回执”依次降级，绝不静默失联。
10. **业务代码无权篡改验收答案**：`evals/golden/` 冻结预期答案与评分阈值的修改必须独立于业务功能分支审查，CI 拦截任何将“改业务逻辑”与“改黄金集答案”混入同一功能变更的行为。

---

## 1. 产品宪法与明确排除项

### 1.1 核心交付物：跨社区全景整合（Integration, Not Folding）

InfoRadar2 的核心价值不是把 60 张卡片折叠成 `+7` 抽屉，而是回答用户关心一个话题时的五个本质问题：
1. **发生了什么？**（时间线与核心事实基线）
2. **哪些结论已获交叉验证，哪些仍是单源初报？**（区分多源独立复现 vs 同源截图搬运）
3. **各社区为什么持有不同判断？**（官方通稿 vs 视频长测 vs 图文工作流 vs 硬核论坛 vs 私域群聊一线体感）
4. **看似冲突的结论是否源于版本、配置或统计口径（分母）差异？**（如短片低采样省钱 vs 20 分钟逐帧采样翻倍）
5. **有哪些值得留意的少数派反例与未决疑点？**

### 1.2 明确不引入的设计（Anti-Goals）

除非出现当前架构无法解决的实测瓶颈并附退出方案，否则禁止引入：
- 微服务、Kafka、Redis、独立工作流编排引擎或常驻 Docker/Qdrant 容器；
- 通用知识图谱与全局可变世界状态机（禁止在 `topic` 上维护滚雪球式可变长摘要）；
- 基于小样本的群友/作者贝叶斯信用打分账本；
- 赋予本地 Embedding 向量在 LLM 阅读前的“首读准入否决权”；
- 需要复杂 Node 构建链的重型前端 SPA，或全局可变 `meta_json` 垃圾桶字段。

---

## 2. 模块化单体与单向依赖边界

### 2.1 零容器长期运行形态

整个系统在宿主机上仅由 **`launchd` 内置盘启动预检器 → 单一 InfoRadar2 Python 进程（有界并发）+ 本地 Apple Vision / Ollama + 云端 Magpie ZDR 网关** 组成。
- 每个运行环境（`main` / `shadow`）只有一个业务数据库写入者；
- 所有 OCR、Embedding、LLM 请求与网络下载**必须在 SQLite 写事务之外执行**；
- Web 进程不直接调用大模型：「问雷达」通过写入请求或调用本地受控 Worker 执行，保证长读事务零驻留。

### 2.2 正式仓库结构

```text
/Volumes/portable/InfoRadar2/
├── ARCHITECTURE.md          # 本架构宪章（唯一权威架构文档）
├── AGENTS.md                # AI 代理精简作业守则（入口、红线、必跑检查）
├── pyproject.toml
├── uv.lock
│
├── src/inforadar/
│   ├── contracts/           # 纯不可变数据契约（Pydantic strict/frozen）
│   │   ├── artifact.py
│   │   ├── observation.py
│   │   ├── evidence.py
│   │   ├── intent.py
│   │   ├── topic.py
│   │   └── issue.py
│   ├── domain/              # 纯函数业务规则（零 I/O、零 SQL、零网络、零系统时钟）
│   │   ├── admission.py
│   │   ├── boundary.py
│   │   ├── provenance.py
│   │   ├── delta.py
│   │   ├── synthesis.py
│   │   ├── lifecycle.py
│   │   └── preference.py
│   ├── ports/               # 面向业务语义的窄协议（严禁暴露裸 db.execute）
│   │   ├── source.py
│   │   ├── store.py
│   │   ├── reader.py
│   │   ├── clock.py
│   │   └── delivery.py
│   ├── usecases/            # 应用编排：ingest / read / match / discover / compose / publish / ask / maintain
│   ├── adapters/            # 具体基础设施实现
│   │   ├── v1_bridge/       # 过渡期只读消费 V1 raw_items（未来退役仅删此目录）
│   │   ├── sources/         # 原生采集器（逐个承接迁移）
│   │   ├── sqlite/          # 唯一允许出现 SQL 的目录（连接工厂强制开外键与递归触发器）
│   │   ├── search/          # 本地 FTS5 双字/子词切词 + 回复图 + 本地 NumPy 向量分片扫描
│   │   ├── vision/          # Apple Vision OCR + pHash
│   │   ├── magpie/          # 云端网关、预算预占、截断检测、结构校验
│   │   └── notify/          # 推送适配器与幂等回执
│   ├── entrypoints/         # cli.py / jobs.py / http/
│   └── bootstrap.py         # 唯一依赖组装处
│
├── web/                     # 零构建链原生 ES Modules（pages/ → features/ → ui/ + api/）
├── prompts/                 # 独立版本化提示词模板（一阶段一职责）
├── migrations/              # 只增不改的 SQLite 迁移脚本
├── tests/                   # architecture/ + unit/ + contracts/ + replay/
├── evals/                   # fixtures/ + golden/ + hindsight/ + scorers/ + policies/
├── ops/                     # 内置盘预检脚本模板、launchd 模板、备份与恢复演练脚本
└── docs/decisions/          # 架构决策记录（ADR）
```

### 2.3 AST 级强制单向依赖与文件规模红线

| 包 | 允许直接依赖 | 绝对禁止 |
|---|---|---|
| `contracts` | Python 标准库、`pydantic` | 任何 I/O、配置读取、内部业务包 |
| `domain` | `contracts` | `sqlite3`、HTTP/SDK、文件系统、系统当前时间 |
| `ports` | `contracts` | 具体适配器实现、数据库驱动连接对象 |
| `usecases` | `contracts`、`domain`、`ports` | 直接写 SQL、直接调网关 SDK 或平台细节 |
| `adapters/*` | `contracts`、`ports` | 跨适配器互相调用、擅自做业务准入/降档裁决 |
| `entrypoints` | `contracts`、`usecases` | 绕过用例层直接读写存储 |
| `bootstrap` | 全部内部包 | 被任何其他模块反向导入 |

- **CI 架构门禁（`tests/architecture/`）**：使用 Python AST 扫描全部绝对/相对导入、函数内延迟导入、`TYPE_CHECKING` 与动态导入；必须包含一个故意构造 `domain -> adapters` 违规的反向自检测试。
- **文件规模红线**：Python / JS / CSS 单文件建议 `150~250` 行，**`350` 行触发警告，`500` 行 CI 直接失败**（迁移脚本与冻结测试夹具除外）。严禁机械拆出 `utils2.py` / `helpers.py`，拆分必须按“独立变化原因”高内聚划界。

---

## 3. V1 资产桥接与五项 V1 未完成待办的最终处置

### 3.1 V1 只读桥接（`adapters/v1_bridge/`）

V1 现网已稳定运行 495 个通道且 `HOUSEKEEPING_COLD_DAYS` 已延至 `120` 天。V2 第一阶段不重写采集器，直接通过 SQLite `mode=ro` 只读消费 V1 `raw_items` 与本地媒体，转换为统一的不可变 `ArtifactEnvelope`（区分 `posted_ms` 实际发生时间、`received_ms` 首次采集时间、`known_ms` V2 首次观测时间）：
- **增量通道**：按 `(received_at, memory_id)` 游标增量拉取，与本地 `artifact` 写入同事务提交；
- **修订巡检通道**：近期窗口重扫内容摘要，捕获 V1 后补的 OCR、B站字幕/热评/弹幕与离线同步修订，按 `rev = 1, 2, ...` 追加新版本行，绝不覆盖旧版本；
- **单所有者铁律**：同一来源同一时刻只能有一个采集所有者，严禁 V1 与 V2 同时消费离线收件箱或同时向用户发正式推送。

### 3.2 原 V1 五项未完成路线图在 V2 中的去留裁决

| 原 V1 待办事项 | V2 架构处置 | 具体吸纳或舍弃方式 |
|---|---|---|
| **1. 专题两阶段晋升门槛 + 选卡前归拢** | **舍弃“两阶段晋升补丁”，原生实现“选卡前归题”** | V1 需要两阶段晋升是因为 V1 专题带可变长摘要和预召回加权（21 天膨胀 403 个碎专题污染召回）。V2 中 `topic` 零摘要、零加权污染，7 天静默自动关闭，故**彻底无视“两阶段晋升状态机”**；而**“选卡前先归题再整合出卡”正是 V2 核心主干本身**。 |
| **2. 独立后台暗流 + 私域全扫** | **无视“独立暗流进程”，原生吸收“私域全扫 + 独立初报通道”** | 彻底不建独立暗流守护进程（零锁争抢、零主副榜异步去重泥潭）。V2 首读统一全量扫描公私域每一段切片，`Observation` 上的 `hits`（兴趣）、`alert`（高后果预警）、`rumor`（待核实单源初报）三路正交并存，天然实现 100% 私域覆盖。 |
| **3. 单报 vs 早晚双报改造** | **正式纳入 V2 组刊策略层（`Compose` 与首读解耦）** | V2 首读连续入库，出刊只是对同一份 `Observation` 集生成 `Issue` 快照。针对全景卡需 `12~36h` 跨社区发酵的物理规律，V2 原生支持在 Shadow 期零额外首读成本并排回放对比：**模式 A（日间高优即时提醒 + 晚间 1 期深度全景主报）** 与 **模式 B（早间短快讯报 + 晚间深度全景报）**。 |
| **4. 短期追踪任务（Watch Tasks）** | **100% 原生纳入核心 `intent` 表** | 即 `intent(kind='watch', expires_ms=...)`，带 SQLite 到期约束、最新版优先防复活语义、`B0~B3` 零脑补核验门禁，到期自动退出匹配且永不污染长期偏好。 |
| **5. 事后回溯闭环（Hindsight Loop）** | **升格为 `evals/hindsight/` 一级跨代标尺 + 传闻应验追踪** | 分两层纳入：① **开发/影子期最先落地的跨代只读评测器**，用 `T+3d/7d` 已爆发话题倒查 V1 与 V2 在 `T+0d`“采到却漏报”的精确失守阶段；② **产品层传闻/初报事后应验回执**（后续多源证实或证伪时出 `correction`/进展）。严禁将评测结果自动回写暗改线上阈值。 |

---

## 4. 三盘物理拓扑与三库事务内核

### 4.1 三设备物理故障隔离拓扑

```text
[1] Mac mini 内置盘 (~/Library/Application Support/InfoRadar2/)
    ├── preflight.py            # 仅依赖系统 /usr/bin/python3，不依赖外接盘虚拟环境
    ├── volume-binding.json     # 绑定 expected_mountpoint + volumeUUID + instance_id
    ├── runtime.lock            # 独占进程锁
    └── emergency-logs/         # 外接盘掉线时的脱敏告警日志

[2] 外接 SSD (/Volumes/portable/)
    ├── InfoRadar2/             # Git 源码仓库（严禁含私有样本、密钥与生产库）
    └── InfoRadar2Data/
        ├── main/
        │   ├── radar.sqlite    # 核心不可丢账本 + 同事务游标/发件箱
        │   ├── derived.sqlite  # 可重建缓存与 FTS5 切词全文索引
        │   ├── ops.sqlite      # 高频预算预占、来源健康指标、模型退化哨兵指标
        │   ├── objects/sha256/ # 内容寻址媒体与附件存储（相同图片只存一份）
        │   ├── archive/        # >120 天已引用原文冷归档 + 已付费 Observation 归档
        │   └── vectors/        # 按模型版本隔离的按日 NumPy 向量分片 (bge-m3-v1/YYYY-MM-DD.npy)
        └── shadow/             # 影子运行完全隔离目录（独立库、独立额度、无外部正式推送权）

[3] 独立物理 NAS（局域网异机备份）
    └── 每次成刊后 / 每晚接收本地通过完整性校验的加密快照（保留 7 日 / 4 周 / 12 月 GFS 历史版本；解密密钥必须在宿主机之外另存一份）
```

> **为什么 `checkpoint` 与 `outbox` 留在 `radar.sqlite`，而 `spend` 与 `source_health` 拆入 `ops.sqlite`？**
> SQLite 在 WAL 模式下跨 `ATTACH` 多文件无法保证断电原子提交。`artifact + checkpoint` 必须同事务提交（防推进游标却漏存原文），`topic + issue + citation + outbox` 必须同事务提交（防生成刊物却漏发通知）；而高频心跳指标 `source_health` 与网关调用前的 `spend` 预占拆入 `ops.sqlite`，彻底避免高频运维写入冲刷主账本 WAL。若 `ops.sqlite` 损坏或丢失，系统在完成网关账单对账前自动暂停付费调用。

### 4.2 主账本 `radar.sqlite` 核心 DDL（已在 SQLite 3.54.1 验证）

所有连接必须经由唯一连接工厂创建，强制执行：
`PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON; PRAGMA recursive_triggers=ON; PRAGMA busy_timeout=5000;`
（实测开启 `recursive_triggers=ON` 后，代码即使误写 `INSERT OR REPLACE` 也会触发 `BEFORE DELETE` 触发器并被硬性拦截；代码规范同时静态禁用 `OR REPLACE`。）

```sql
CREATE TABLE artifact (
    a INTEGER PRIMARY KEY,
    uid TEXT NOT NULL UNIQUE,           -- hash(source, channel, native_id, canonical_digest)
    source TEXT NOT NULL,
    channel TEXT NOT NULL,
    native_id TEXT NOT NULL,
    rev INTEGER NOT NULL CHECK(rev > 0),

    posted_ms INTEGER,                  -- 原始发表时间
    received_ms INTEGER NOT NULL,       -- 采集器首次获取时间
    known_ms INTEGER NOT NULL,          -- V2 入库时间（历史回填显式标记批次）

    scope TEXT NOT NULL CHECK(scope IN ('public', 'private', 'local')),
    storage TEXT NOT NULL CHECK(storage IN ('hot', 'cold', 'stub')),

    fmt INTEGER NOT NULL,
    body TEXT,                          -- hot 状态下的严格结构化 JSON
    archive_ref TEXT,                   -- cold 状态下的本地归档定位

    UNIQUE(source, channel, native_id, rev),
    CHECK(
        (storage = 'hot'  AND body IS NOT NULL AND json_valid(body) AND archive_ref IS NULL) OR
        (storage = 'cold' AND body IS NULL AND archive_ref IS NOT NULL) OR
        (storage = 'stub' AND body IS NULL AND archive_ref IS NULL)
    )
) STRICT;

CREATE INDEX idx_artifact_known ON artifact(known_ms, a);
CREATE INDEX idx_artifact_origin ON artifact(source, channel, posted_ms);
CREATE INDEX idx_artifact_gc ON artifact(storage, known_ms);

-- 日常绝不物理 DELETE artifact 行（保留 uid 防止旧消息被重复采集），仅允许合规转为 cold/stub
CREATE TRIGGER artifact_no_delete
BEFORE DELETE ON artifact
BEGIN
    SELECT RAISE(ABORT, 'artifact rows cannot be deleted; use storage transition or radar erase');
END;


CREATE TABLE intent (
    i INTEGER PRIMARY KEY,
    owner TEXT NOT NULL,                -- 'user'（仅用户确认后可生效）
    target TEXT NOT NULL,               -- 规则/任务稳定标识
    kind TEXT NOT NULL CHECK(kind IN ('rule', 'watch', 'vote', 'note', 'save', 'boundary')),
    at_ms INTEGER NOT NULL,
    expires_ms INTEGER,
    supersedes INTEGER REFERENCES intent(i),
    fmt INTEGER NOT NULL,
    value TEXT CHECK(value IS NULL OR json_valid(value)),

    CHECK(expires_ms IS NULL OR expires_ms > at_ms),
    CHECK(kind <> 'watch' OR value IS NULL OR expires_ms IS NOT NULL)
) STRICT;

CREATE INDEX idx_intent_latest ON intent(owner, kind, target, i DESC);

CREATE TRIGGER intent_no_edit BEFORE UPDATE ON intent BEGIN
    SELECT RAISE(ABORT, 'intent is append-only');
END;
CREATE TRIGGER intent_no_delete BEFORE DELETE ON intent BEGIN
    SELECT RAISE(ABORT, 'intent is append-only');
END;


CREATE TABLE topic (
    tid TEXT PRIMARY KEY,
    subject TEXT NOT NULL,              -- 核心主体与议题定义（零滚雪球摘要！）
    episode TEXT NOT NULL,              -- 阶段定义
    opened_ms INTEGER NOT NULL,
    continues TEXT REFERENCES topic(tid),   -- 1 -> 1 跨阶段分卷或数月后新进展关联
    supersedes TEXT REFERENCES topic(tid),  -- 1 -> N 混题拆分溯源
    CHECK(continues IS NULL OR continues <> tid),
    CHECK(supersedes IS NULL OR supersedes <> tid)
) STRICT;

CREATE INDEX idx_topic_subject ON topic(subject, opened_ms DESC);


CREATE TABLE issue (
    id TEXT PRIMARY KEY,                -- 如 '2026-12-16-pm' 或即时推送/问答记录 ID
    slot TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL CHECK(kind IN ('digest', 'alert', 'answer', 'proposal')),
    at_ms INTEGER NOT NULL,
    a_max INTEGER NOT NULL,
    i_max INTEGER NOT NULL,
    fmt INTEGER NOT NULL,
    recipe TEXT NOT NULL CHECK(json_valid(recipe)),
    coverage TEXT NOT NULL CHECK(json_valid(coverage)), -- 固化当期各来源真实完整度快照
    cards TEXT NOT NULL CHECK(json_valid(cards) AND json_type(cards) = 'array'),
    digest TEXT NOT NULL
) STRICT;

CREATE INDEX idx_issue_time ON issue(at_ms DESC);

CREATE TRIGGER issue_no_edit BEFORE UPDATE ON issue BEGIN
    SELECT RAISE(ABORT, 'published issue is immutable; publish a correction card');
END;
CREATE TRIGGER issue_no_delete BEFORE DELETE ON issue BEGIN
    SELECT RAISE(ABORT, 'published issue cannot be deleted');
END;


CREATE TABLE citation (
    issue_id TEXT NOT NULL REFERENCES issue(id),
    card_id TEXT NOT NULL,
    sid TEXT NOT NULL,
    tid TEXT NOT NULL REFERENCES topic(tid),
    a INTEGER NOT NULL REFERENCES artifact(a),
    span TEXT NOT NULL,                 -- Unicode 码点区间 / 图片区域 / 视频时间码
    PRIMARY KEY(issue_id, card_id, sid, a, span)
) STRICT, WITHOUT ROWID;

CREATE INDEX idx_citation_artifact ON citation(a);
CREATE INDEX idx_citation_topic ON citation(tid, issue_id);

CREATE TRIGGER citation_no_edit BEFORE UPDATE ON citation BEGIN
    SELECT RAISE(ABORT, 'citation is immutable');
END;
CREATE TRIGGER citation_no_delete BEFORE DELETE ON citation BEGIN
    SELECT RAISE(ABORT, 'citation is immutable');
END;

-- 物理锁死证据：禁止引用空壳 stub，且永久禁止将任何已被引用的 artifact 裁剪为 stub
CREATE TRIGGER pin_insert
BEFORE INSERT ON citation
WHEN (SELECT storage FROM artifact WHERE a = NEW.a) = 'stub'
BEGIN
    SELECT RAISE(ABORT, 'cannot cite stubbed artifact');
END;

CREATE TRIGGER pin_keep
BEFORE UPDATE OF storage ON artifact
WHEN NEW.storage = 'stub' AND EXISTS(SELECT 1 FROM citation WHERE a = OLD.a)
BEGIN
    SELECT RAISE(ABORT, 'pinned evidence cannot be pruned to stub');
END;


CREATE TABLE checkpoint (
    stream TEXT PRIMARY KEY,
    cursor TEXT NOT NULL,
    ok_ms INTEGER NOT NULL
) STRICT;


CREATE TABLE outbox (
    issue_id TEXT NOT NULL REFERENCES issue(id),
    dest TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('pending', 'sending', 'sent', 'uncertain')),
    receipt TEXT,
    PRIMARY KEY(issue_id, dest)
) STRICT, WITHOUT ROWID;
```

### 4.3 派生库 `derived.sqlite` 与零容器混合检索

彻底移除默认生产环境对 Qdrant / Docker 的依赖，采用**本地三路并集混合检索**：
1. **双字 + 子词预切分 FTS5 词法检索（`tokenize='unicode61'`）**：
   - SQLite `trigram` 无法直接匹配少于 3 个字符的查询，不仅会漏掉 `M4`、`o3`，还会漏掉中文最关键的双字词（`额度`、`降价`、`限速`、`丐版`、`自提`）。
   - 入库索引前统一经过确定性纯函数切词器：中文连续字符切为**相邻双字（CJK bigrams）**，英文数字保留整词并拆分驼峰/字母数字边界（`M4Pro` → `m4pro m4 pro`）。一张 FTS5 表同时打通双字中文与短英文型号检索！
2. **回复链与同源传播图检索**：顺着群聊引用楼层、评论父帖、`canonical_url` 与图片 `SHA-256 / pHash` 召回完整对话上下文。
3. **按日 NumPy 热向量矩阵扫描（`vectors/<embed_model_ver>/YYYY-MM-DD.npy`）**：
   - 向量化对象为 `Observation` 中的规范化事实句与声音句；
   - 默认采用 **`float32` 存储与 Apple Silicon Accelerate 矩阵内积查询**（宿主机实测 17 万 × 1024 维扫描仅需 `7~90 ms`，占内存约 `664 MiB`，零量化精度损失；内存受限时可切换分块 `float16 -> float32` 扫描，约 `332 MiB`）；
   - 当日新增写小批增量分片，夜间原子合并封存，避免每到一条消息重写整日矩阵；常驻内存热窗默认 `30` 天，历史月份分片保留在盘上供「问雷达」按需只读 `mmap` 扫描；
   - 所有检索结果**必须回 `radar.sqlite` 核验最新修订版本、`scope` 隐私权限与有效期**；向量计算服务不可用时自动无缝降级为词法 + 回复链检索。

### 4.4 百万级生命周期与分层保留策略（年约 206 万条 `artifact`）

| 数据资产 | 保留与归档策略 |
|---|---|
| `issue`、`citation`、`topic`、`intent` | 永久在线保留 |
| 被 `citation` 引用或被用户点赞/收藏的原文与截图 | 永久保留（120 天后可无损转入本地 `archive/` 冷归档，触发器防删） |
| 已付费生成的 `Observation`（首读结构化事实+声音） | 长期保留（先写入按月压缩 `archive/observations/` 并完成备份，作为长期问答索引） |
| 未被引用的公开来源原文 | 默认 `120` 天后转冷归档或裁剪为 `stub` |
| 未被引用的私域群聊原文 | 初始默认保留；若用户开启 `120` 天自动转 `stub`（仅留已归档 `Observation` 与 `uid`），必须先确认 `Observation` 已归档备份 |
| 未引用的可再生缩略图与普通中间缓存 | `7~30` 天分批低负载 GC（清理 `objects/` 前必须反查 `citation` 与收藏引用） |

---

## 5. 核心认知流水线（Cognitive Pipeline）

```text
Artifact ──► Segment ──► [1. Blind Read] ──► Observation (Facts + Voices + Alert + Rumor + Unknown)
                                                   │
                 ┌─────────────────────────────────┼─────────────────────────────────┐
                 ▼                                 ▼                                 ▼
      [2. Full-Stream Match]            [3. Open-World Discover]          [Consequence / Alert Gate]
    (对照活跃 Intent 轻量带题二读)       (主体+事件+版本+阶段+核心问题)       (不受负向兴趣压制的客观重大初报)
                 └─────────────────────────────────┼─────────────────────────────────┘
                                                   ▼
                                        [4. Select Topic Set]
                                                   │
                                                   ▼
                                  [5. Full-Voice Perspective Sweep]
                        (话题一旦入选，回捞该话题下全部关联原文与未命中偏好的各方声音)
                                                   │
                                                   ▼
                                [6. Dispute × Community Synthesis]
                        (同源搬运去重 · 独立复现累加 · 口径分母拆解 · 少数派对称保底)
                                                   │
                                                   ▼
                                 [7. Deterministic Grounding Gate]
                                                   │
                                                   ▼
                                    [8. Compose & Atomic Publish]
```

### 5.1 阶段一与二：无偏好盲读（2A）+ 实时轻量带题匹配

- **首读契约 `read(segment, glossary) -> Observation`**：
  - 每批 `4` 段切片，`max_tokens = 16384`（防推理模型 `reasoning_tokens` 挤占输出导致 JSON 截断；任何截断或漏段必须拆批重试，严禁将解析失败记为“无价值内容”）。
  - 同时抽取结构化 `Fact`（含 `value/unit`、`setting` 测试条件、亲历 vs 转述 `provenance`）、`Voice`（明确区分视频作者、字幕引用、热评、楼中楼、弹幕、群友角色，记录 `dispute`、`position`、`rationale`、`evidence_kind`）、显式 `unknown`（严禁脑补未提及的芯片/内存等参数）以及客观初报特征 `alert / rumor`。
  - `glossary` 仅维护客观黑话/代号词表，严禁混入用户偏好。
- **匹配契约**：
  - **今日实时新增流**：执行全量盲读 + 全量轻量带题二读（避免词法预筛漏掉黑话表达）；
  - **新增短期 TTL 任务回扫过去 7 天**：先对已存 `Observation + FTS5 + 热向量` 秒级召回展示初步结果，再在预算内对候选原文定向复核；
  - **防账单事故硬锁**：修改 `Intent` 在调度器层面物理禁止触发历史 `Read`；修改 `Reader` 默认仅作用于新到材料。

### 5.2 阶段三与四：开放流话题发现与生命周期治理

- **话题身份五元组**：`主体 + 具体事件 + 适用版本 + 时间阶段 + 核心中心问题`。
- **归题语义判据**：任何材料并入话题前必须能回答*“它具体改变了用户对该话题哪个中心问题的理解？”*；严禁仅凭实体同名合并，严禁无中心锚点的 `A~B, B~C => A~C` 传递闭包吸积。
- **生命周期与防膨胀规则（数字阈值只触发检查，语义边界决定分合）**：
  - **7 天静默关闭**：连续 7 天无实质新证据（新事实或有依据的新声音；纯转发与纯情绪宣泄不重置计时）自动关闭，关闭后无重开接口；数月后出现新事件须新建 `Topic` 并以 `continues` 关联旧题。
  - **28 天阶段分卷重评估（拒绝 21 天一刀切硬断）**：持续活跃满 28 天强制评估是否进入新事件阶段（如“首发评测期”转入“补丁修复期”）；若进入新阶段则一对一分卷（`continues`），继承上一阶段已确认结论与未决争点（证据仍须直指原始 `artifact`，不得自引系统生成的旧卡摘要，且新阶段独立发言人数从零重新计数）。
  - **异常吸附与混题拆分检查**：单日吃掉超过当日去重观察数 `25%`（设最小样本分母）或有效争点超过 `6` 个时，触发混题检查——重大发布单日高占比属正常则保持完整；确属混入独立子议题则一对多拆分（`supersedes`）。
  - **高频泛词降权**：近 7 天文档频率 `> 2%` 的高频词（如 `AI`）禁止单独作为单字/单词别名决定归属，仅允许参与复合条件匹配。

### 5.3 阶段五至七：全量回捞、争点矩阵合成与有据反方代码硬门禁

- **全量声音回捞（Full-Voice Sweep）**：话题一旦因某条命中材料入选，系统必须跨全库回捞归属该话题的所有关联切片（含未命中用户偏好的反例、评论区反驳、其他社区实测与迟到离线群聊）。
- **自适应卡片档位与软字数治理（无整期张数或总字数硬截断）**：
  - `flash`（目标 ~80 字）：单源有据初报或简单状态变更；
  - `brief`（目标 ~180 字）：结论清晰的单维进展；
  - `integrated`（目标 ~280 字）：多个互补切面或存在有据少数主张的交锋（**凡存在有据反方，最低定档为 `integrated`，禁止塞入 80 字轻卡**）；
  - `panorama`（目标 ~450 字）：多方有据实质争论、关键条件/口径拆解或次日跨社区补齐的自包含全景卡（标明*“昨日发布 · 今日补齐各社区实测分歧”*；注意同一视频内作者与多名独立实测热评交锋、或同一技术群内多角色有据辩论同样具备全景卡资格，不机械卡死平台个数）；
  - `correction`（按需）：迟到离线证据或后续实测推翻旧刊重要结论时，明确列出旧说法、更正依据与原始发生时间。
  - **防冗长膨胀机制**：单卡超出目标字数 `25%` 时最多触发 **1 次**定向压缩（按“删重复背景 → 合并不提供新论据的同义附和 → 删空洞修饰”顺序压缩，严禁删核心数字、适用条件与有据反方）；滚动 28 天整期篇幅中位数较基线漂移 `+25%` 时在期末提示用户，**绝不在大新闻日强行腰斩第 7、8 个全景话题**。
- **Grounding 与“有据少数主张必留一句”程序校验**：
  - 确定性代码校验全部 `artifact` ID、Unicode 区间引文、发言者角色、数字单位、亲历/转述定性及 `Coverage` 缺口措辞；
  - 合成前从争点矩阵提取 `required_counterclaims`（双向对称：多数派赞誉时的有据批评，或多数派声讨时的有据辩护，统称少数主张）；
  - 发布前校验器检查每条 `Counterclaim.id` 是否被正文中通过 `valid_grounding()` 的可见 `Statement.represents` 覆盖（空洞套话如“当然也有不同看法”无实质理由与证据引用，一律判不合格），且必须显式写出人数对比（如 `14 人 vs 1 人`）；
  - 若 1 次重写仍缺失该少数主张，**由确定性保底程序直接将已核验的少数派原话短摘与出处插入卡片正文**，既死守多方格局底线，又绝不卡死当期出刊。

---

## 6. 长期无人值守运维、SSD 保护与成本熔断

### 6.1 外接 SSD 掉线防护与写放大治理
- **内置盘独立预检（Fail-Closed）**：`launchd` 先运行内置盘上的 `preflight.py`（使用系统自带 Python，避免外接盘未挂载时连解释器都无法启动）：① 获取独占锁 → ② 校验 `/Volumes/portable` 为真实挂载点且非符号链接 → ③ 校验 `volumeUUID` 与数据根 `instance_id` → ④ 执行一次真实探针文件读写（验证 macOS 可移除宗卷 TCC 授权未因系统/解释器升级失效）→ ⑤ 以 `file:...?mode=rw` 打开既有 SQLite 库。任一步失败立即停机并在内置盘写告警。
- **运行中拔盘处理**：捕获 `Disk I/O error` / 只读异常时立即停止新任务与外部推送、不推进游标、绝不自动删除 `-wal/-shm` 或重建空库，待人工重挂载后经 `PRAGMA integrity_check` 与 `foreign_key_check` 恢复。
- **写放大与 16GB 内存预算**：材料入库批量提交（200 条或 2 秒）；本地重任务（OCR / Embedding）总并发 `1`，云端网关并发 `2`；日志 `5 × 10 MiB` 滚动；夜间执行 WAL 截断检查点，禁止例行全库 `VACUUM`。

### 6.2 成本熔断与 `radar plan` 必经预检
- **微美元事务预占**：每次付费调用前在 `ops.sqlite` 的 `spend` 表按“输入 + 最大输出/推理上限”预占微美元额度（`SUM(COALESCE(paid_usd_micro, held_usd_micro))`），返回后按网关真实账单结算；超时未决保留预占。达到日预算 `80%` 停掉历史回扫与探索实验；达到 `100%` 仅允许使用当期成刊预留池或降级为确定性轻卡出刊；同一坏输入连续失败 `3` 次自动隔离不再重试。
- **`radar plan` 干跑锁**：任何配置/提示词变更或手动重算前必须执行 `radar plan`，输出缓存未命中数、预计调用批次、预计费用与最坏费用上界，超预算直接拒绝执行。

### 6.3 静默少抓监控、模型退化哨兵与告警防打扰
- **多维静默少抓检测**：除监控各来源入库量（连续两窗口低于近 28 天同时段中位数 `30%` 告警；低频源按最大静默间隔）外，专项监控**评论非空率、正文长度分布、字幕成功率与 OCR 非空率**（精准捕获“有正文、无评论”隐蔽故障）。
- **模型暗中退化哨兵**：按来源类型分层统计每千段 `voices` 产出数、反驳占比、多说话者保留率与 `unknown` 占比（偏离 14 天基线 `30%` 预警），配合每晚 20 段固定匿名探针检测网关暗换模型版本。
- **告警克制原则**：只有**外接盘丢失、出刊彻底失败、预算触发硬熔断**三类致命事件允许即时打断用户（同一故障仅在首次发生与恢复时各通知一次，杜绝 `99+` 告警风暴）；其余局部来源缺口统一汇总在日报底部的一行**安心回执**中。

---

## 7. 四层测试金字塔与五大语义回归门禁

1. **第 1 层：纯函数与数据库不变量测试（毫秒级，每次修改必跑）**
   - 验证 `OR REPLACE` 被递归触发器拦截、被引用 `artifact` 无法转 `stub`、TTL 任务到期后旧版本不复活、清空 `derived.sqlite` 后历史 `issue` 逐字可读。
2. **第 2 层：架构与静态边界测试（秒级，每次提交必跑）**
   - AST 单向依赖图检查、`adapters/sqlite/` 之外零 SQL 检查、单文件行数红线检查、`evals/golden/` 未被业务提交混改检查。
3. **第 3 层：确定性离线录制回放（`radar replay --offline`，零费用，每次提交必跑）**
   - 冻结多日完整跨平台输入流、时钟与模型录制响应，断网验证从分片、归题、回捞到成刊的完整确定性逻辑。
4. **第 4 层：真实模型语义门禁（`evals/`，修改 Prompt / 模型 / Schema / 合成规则时必跑）**
   - **门禁一（漏报阶段归因 + Hindsight 倒查）**：38 条历史漏报与跨日爆发样本全部精确定位 `raw_present -> segmented -> observed -> topic_assigned -> selected -> synthesized -> published` 各阶段存活率，核心必报样本零丢失；
   - **门禁二（少数派声音存活率）**：`2:1` / `14:1` 群聊与视频评论冲突样本中，标注的有据少数主张在成文正文中的可溯源存活率 `100%`；
   - **门禁三（跨源零串台归因）**：故意构造评论与作者互换、同图跨群搬运、不同测试分母（如 `69x` vs `351万x`）对抗样本，张冠李戴错误归因 `0`；
   - **门禁四（任务零脑补）**：`B0/B1/B2/B3` 四组反事实盯梢轮换（如未写配置的二手小主机），芯片与内存虚构率 `0`，同时明确达标正例 `100%` 命中；
   - **门禁五（私域零外泄）**：固定公域流仅篡改 `private/local` 私域输入，断言外部搜索词、出网 URL、抓取时机与未授权模型路由零差异，`scope='local'` 永不出机。
   - **隐私铁律**：含真实私人群聊的黄金集样本独立加密存放于数据盘，Git 仓库仅提交合成样本与 SHA-256 清单；需要模型辅助判分时严禁使用生成该输出的同一模型自审。

---

## 8. 克制的五阶段建仓与切流路线图

在 V2 通过第四阶段验收前，**V1 现网代码保持冻结（仅修采集中断与安全故障），继续承担唯一正式发刊职责**。

1. **阶段一：最小骨架、外置 Hindsight 标尺与首张跨日全景卡**
   - 建立 `pyproject.toml`、AST 依赖检查、内置盘 Fail-Closed 预检器、三库初始 Migration、`ArtifactEnvelope` 与 `v1_bridge` 只读适配器；
   - 落地 `evals/hindsight/` 跨代只读回溯评测器，并在 2~3 天真实历史数据上跑通“首日快讯 → 次日补齐各社区分歧的自包含全景卡 + 点击逐句溯源”。
2. **阶段二：攻克最大技术风险——14 天开放流话题发现（Shadow Run 对照）**
   - 在真实全量无标签日更流上并行对比三组：`Control（V1 现网）` vs `Baseline（V1 选题 + V2 全景合成）` vs `Challenger（V2 开放流自动发现 + V2 全景合成）`，同时抽检未入刊材料，彻底压服“乱吸大黑洞”与“同题碎裂”；若连续两轮不达标，停下重审 `discover_topics` 判据，绝不带病赶工周边功能。
   - 同步在相同 `Observation` 缓存上零成本回放对比“日间即时提醒 + 晚间深度全景单报”与“早快讯 + 晚全景双报”两种组刊节奏。
3. **阶段三：长线运行与混沌故障演练**
   - 逐一实测：外接盘未挂载启动、同名伪挂载卷拦截、拔盘恢复、网关限流/预算熔断、离线群聊迟到 70 小时补齐、清空 `derived.sqlite` 存活、以及独立目录 `radar restore-drill` 加密备份恢复演练。
4. **阶段四：按期次原子切换发刊权**
   - 五大语义门禁全过、盲审胜出且回切演练通过后，以明确期次（`slot`）为边界将正式推送权切至 InfoRadar2；随后按来源逐个迁移原生采集器，最后平顺退役 V1。
5. **阶段五：开启短期盯梢、问雷达与受限 Dreaming**
   - 按 `Watch Tasks` → `问雷达（历史刊物 + 原文混合问答）` → `反馈反事实预览与受限 Dreaming` 顺序逐项上线，每项均须通过既有语义门禁。

---

## 9. 初始运行配置表（集中管理，待主人在启用前确认三项偏好）

以下参数统一收敛于运行时配置，不硬编码于业务逻辑：

| 配置项 | 建议安全默认值 | 状态 |
|---|---|---|
| **私域群聊未引用原文 120 天后处置** | 默认**保留原文（转本地加密冷归档）**；主人在确认 `Observation` 归档满意后可切换为 `120 天后自动裁为 stub` | **待主人拍板** |
| **每日云端模型费用硬上限（含 `main + shadow`）** | 建议初始硬上限 `1.50 USD / 天`（日常预计实耗约 `0.25~0.45 USD / 天`，80% 停回扫，100% 熔断保成刊） | **待主人拍板** |
| **整机宕机外部极简心跳（Dead-man's Switch）** | 默认**关闭**；开启后仅定时向外部健康检查 URL 发送零业务内容的空存活脉冲，解决断电/死机无法自报问题 | **待主人拍板** |
| **正式组刊节奏（单报 vs 功能分工双报）** | Shadow 期同时生成「早快讯 + 晚全景双报」与「即时高优提醒 + 晚间全景单报」供实读二选一 | Shadow 期实测拍板 |
