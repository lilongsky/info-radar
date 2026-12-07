# 审计决策与有意权衡（Audit Decisions & Accepted Trade-offs）

后续审计沿用以下校验边界。出现新的失败样例或输入契约变化时，再评估相应决策。

## Dreaming Wiki 编译保留抽象归纳

遵循 Bitter Lesson 与既定的偏好编译约定，[reflect.py](../app/memory/reflect.py) 的 `dream_preferences` 和 [topics.py](../app/memory/topics.py) 的 `dream_topics` 允许从多条记忆中归纳模式。编译通过 `_dream_output` 和 `_compiled_topic` 检查结构及引用范围，不接入 `grounding.py` 的句子级字面校验，避免误判有依据的归纳。

## 跨源研判按条核验合并证据

`app/pipeline/consolidate.py` 中的 `_sanitize_analysis_blocks` 用本组参与渠道白名单约束来源归因，并用 `check_grounding` 在合并证据中对单条声明做轻量核验。`verification.consensus` 和 `comparison.stances` 不按渠道重算字面重叠率。同一事实在不同渠道往往措辞不同，逐渠道重算容易误丢有效的共识与观点。

## 主链路的 `story_link.delta` 不设极性黑名单

`app/memory/topics.py` 的 `_LINK_SYSTEM` 要求 LLM 结构化输出中的 `delta` 只包含当期新增或变化的事实。`_apply_link` 在 `delta` 缺失或未通过 `check_grounding` 基础核验时回退到当期事件摘要。否定词和极性正则会受引语、双重否定和限定条件影响，容易误报或漏报。

## `MarkdownStore` 保持 128 KB 单文件上限

`app/memory/markdown_store.py` 的 `MarkdownStore._read_entry` 以 128 KB（128,000 字节）为单文件读取上限。`_save_entry` 在写前按 UTF-8 字节预算轻量裁剪正文，专题笔记的 `source_ids` 去重后保留最近 150 条，避免生成超出读取上限的文件。保留单文件存储可以省去分片的读取、更新和索引维护。

## 第三轮审计确认的边界

### `MEMORY.md` 和 `memory_notes` 采用本地重建

`MEMORY.md` 和 `memory_notes` 表都是单机本地的可重建派生索引。以 SQLite 事件记录中的 `story_link` 与单篇 Markdown 笔记为准。索引出现偏差时，可在重启恢复或下次写入时重建。跨 Markdown 文件与 SQLite 的分布式两阶段提交（2PC）和回滚超出一致性保障范围。

### 正文升级后重入链接的历史文章可参照当前专题 Wiki

事件对事件的历史候选召回（`_historical_matches` 和向量召回）严格要求 `candidate.created_at <= event.created_at`。旧文章因正文字段升级重新进入链接流程时，可以将已成型且持续演进的专题 Wiki 的当前摘要作为背景。

### Web 前端与 API 同进程原子发布

`app/web/app.js` 和 `app/main.py` 由同一 FastAPI 服务提供，随同一个 Git 提交和服务重启一起发布。后端继续兼容旧缓存数据。新前端以同次发布的后端协议为准，包括专题备注编辑的 `manual_only: true`。已废弃的历史后端版本超出前端协议兼容范围。

## 第四轮审查边界说明（Round 4 Accepted Boundaries）

### Topics Wiki 沿用 Phase 2 的三节约定

Topics Wiki 自 Phase 2 引入，固定节为 `## 现状与定性`、`## 关键时间线` 与文末 `## 手动备注`。`manual_only` 仅管理文末备注节，历史 `## 附件` 迁移超出兼容范围。

### `channel_blacklist` 用于前向采集与整合过滤

频道拉黑后，该频道的内容禁止新入库、参与后续新合并或计入加分。已出报摘要视为历史快照，溯源清洗超出黑名单的作用域。历史单频道旧事件在重分析中被重选时，按常规重分析流程处理。

### `platform_diffs` 使用参与渠道与来源别名白名单

简易别名校验在召回率与误杀率之间取平衡。嵌套括号或语义修饰的句法树分析超出校验范围。 [consolidate.py](../app/pipeline/consolidate.py)

### 已打开的桌面端和 PWA 阅读抽屉保留可读快照

后端在后台刷新日报时重置列表与缓存。已打开的详情抽屉及历史离线期次条目继续显示当前快照，直到用户关闭重开或显式触发深挖。

## Phase 3 主动检索边界说明

### 主动检索不跨外部 HTTP 请求做两阶段黑名单回查

沿用前向 `channel_blacklist` 口径，检索前过滤已拉黑频道；[probe.py](../app/search/probe.py) 在写回深挖结果的事务提交阶段会再次核验最新黑名单并清理已拉黑归因，但不在外部 HTTP 抓取期间持有分布式锁。

### 本地存量打捞通过 `report_events` 做尽力去重

缺少 `item_id` 的历史快照按已有索引尽力去重，内容回溯与反推归因超出本阶段范围。

## 终验边界说明（Closing Accepted Boundaries）

1. **软清理首发即启用 Tombstone。** 原始条目软清理后进入 `status='pruned'`。首发前无旧版硬删造成的 `rowid` 回绕历史。极端离线恢复可用 `rebuild_from_truth` 全量重建向量索引。
2. **本地 FTS5 存量打捞使用有界候选池。** 每条查询最多取 `max(limit * 4, 32)` 个符合条件的候选做摘要提取。高频词命中全是外链时，候选池耗尽即结束打捞，避免为补足结果无上限扫表。
3. **超长连续路径按摘要窗口裁剪。** 普通文本按空白或行界裁剪。整条无空白 URL 若超过摘要窗口，本身无可提取的自然语言事实，可在网关请求前直接丢弃。为找回截断前缀而对全库运行正则超出打捞范围。
4. **`digest` SQL 黑名单按来源规则规范化频道 ID。** `db.ingest`、`consolidate`、`salvage` 和 `fallback_alert` 按各来源的既有规范化口径（大小写敏感与否依各来源约定）比较频道 ID。配套入库改动让 `db.ingest` 在同一个 `BEGIN IMMEDIATE` 事务内核验黑名单并写入。历史已入库且未审核的非 ASCII 特殊大小写变体（如 `ß`）超出本次全表重写范围。
5. **专题 24 小时冷却查重聚焦活跃专题 Wiki。** 每次 Digest 以活跃 Wiki 解析专题引用。已归档（`archived`）且仅有遗留 `slug` 互引的专题超出每次 Digest 的归档文件扫描范围。
6. **生产 `reanalyze_recent` 原子清空 `$.probe`。** 重分析在更新事件的同一事务中清除旧深挖结果。只改 `key_points` 并保留 `$.probe` 属于人工构造的测试场景。
7. **`rss.py` 与 `housekeeping.py` 不跨外部图片下载持写锁互斥**：`rss.py` 已在每次处理条目注册媒体前核验 `status='pruned'` 防止常规轮询复活旧孤儿媒体；`housekeeping.py` 每日 `03:05` 仅清理 30 天前数据，若极端并发窗口内有条目在首图与次图之间被清理，次图将在次日清理周期自然回收，不在外部 HTTP 下载阶段长期持有数据库写锁。
8. **中文全角和排版弯引号（`‘’“”`）作为正文边界。** URL 匹配允许 ASCII 撇号后紧接常见非 CJK 字母或 URL 字符，如 `O'Brien`、`L'Équipe`。`‘’“”` 和紧邻 CJK 正文的闭合撇号作为正文分隔符，保留后续语句。
9. **网关提示词与检索服务商文本采用尽力而为的 URL 和凭据清洗。** 常规清洗覆盖标准 URL、查询参数、Cookie、请求头中的凭据、常见不可见格式字符，以及单层 CSV 中以两个双引号表示一个双引号的转义。多层嵌套编码或转义、针对分隔符冲突的对抗性合成模糊测试，以及任意合成 Unicode 输入的对抗性密码学数据防泄漏（DLP）保障，均超出提示词和摘要清洗的范围。
