# Observer 运行说明（Loop 6）

2026-12-16。本文说明怎么启用、配置和查询 formem 的 Observer，以及它对外承诺与不承诺什么。协议细节见 [Loop 6 计划](../plans/20261214-memory-intelligence/3-observer-episode-formation.md#冻结基线2026-12-16-实现用)。

## 组成

| 组件 | 作用 | 默认 |
| --- | --- | --- |
| DSH `trace.enabled` | 从 `session/event` 采集工具调用与结果，脱敏后投递 `/ingest_trace` | 关 |
| `ingest_trace` job | 校验并不可变保存轨迹证据到 `metadata/formem/traces/` | 开（没有流量） |
| `observer_formation` job | 后台按「同项目、同会话、连续轮次」批量调用一次模型并形成情景 | 关 |
| `components.as_llm.observer` | Observer 唯一被允许调用的命名模型 | 未声明 |
| `search_scoped` | 自动召回：项目范围 + 情景接替被覆盖原文 | 开 |
| `observer_status` / `observer_usage` / `observer_history_*` | 状态、用量、历史预览/确认/进度接口 | 开 |

旧配置（只启用 `plugins: [formem]`）行为不变：v1 对话写入、原文候选、项目隔离照旧，Observer 零调用，也不会采集轨迹（DSH 端默认关）。

## 启用

```yaml
plugins:
  - formem

jobs:
  observer_formation:
    enabled: true          # 首次置 true 时写入起点；此前证据不自动处理
    max_events: 6          # 每批最多连续轮次
    max_attempts: 3        # 同一批失败重试上限
    retry_cooldown: 300    # 失败后的冷却秒数
    model_timeout: 180     # 单次模型调用上限

components:
  as_llm:
    observer:              # 名字固定为 observer；不要用 default
      backend: deepseek
      model: deepseek-v4-pro
      stream: false
      max_retries: 0       # 0 才能保证账目完整：SDK 内部重试不可观察
      client_kwargs:
        max_retries: 0     # 同样关掉 OpenAI 客户端自己的 5xx 重试，否则 HTTP 请求数会多于账目
      credential:
        api_key: <从运行环境注入，不写进仓库>
      parameters:
        thinking_enable: false
        max_tokens: 4096
```

要点：

- **两个开关分开。** 轨迹采集由 DSH 端 `trace.enabled` 决定；服务端 `ingest_trace` 只负责接收。Observer 由 `observer_formation.enabled` 与 `components.as_llm.observer` 共同决定：任一缺失都零调用。
- **起点只写一次。** 首次启用时持久化 `metadata/formem/observer-state.json` 的 `enabled_at`，此后只有 `received_at` 晚于它的证据会被自动处理。重启沿用原起点与进度。
- **历史必须另行发起。** 启用前的材料只能通过 `observer_history_preview` → `observer_history_confirm` 处理。
- 失败有界：同一批超过 `max_attempts` 后留在待处理状态但不再重试；证据、原文候选与现有召回视图不受影响。
- 模型不可用时保留全部证据，只记失败账目。

## 一次形成的流程

1. 选批：同项目（`cwd` 解析出的 owner 相同）、同会话、起点之后、尚未处理的连续轮次。
2. 编号证据：每轮对话消息在前，该轮工具调用在后；调用给出 name/status/参数/结果。
3. 调一次 `generate_structured_output`，`tool_choice` 显式指定结构化函数，避免策略阶梯重复请求。
4. 校验：编号必须属于本批；每条主张至少一个编号；决定必须同时引用提议（助手）与回应（用户）且顺序正确；短答「同意」只能指向**紧邻的前一提案**，否则确认留「待核实」；`expectation` 必须能在所引证据原文里找到；`quotes` 只保留原文中存在的片段。
5. 发布：`daily/<day>/episode-<digest>.md`（`status: formed`），部分覆盖时另写 `episode-<digest>.md`（`status: residual`）保存未覆盖原文。
6. 记账：每次模型尝试一条 `metadata/formem/usage.jsonl`。

被丢弃的主张会写进日志（`dropped claim: ...`）并计入 `state.formed[*].rejected`，不影响其余内容发布。

## 召回切换

- 情景覆盖的片段由 `covered[].event_id` 记录；`SearchScopeStep` 只在**情景笔记与它引用的全部 residual 笔记都已进入索引**时，才把这些事件的原文候选排除。
- 索引还没更新、发布失败或笔记被删时，原文候选照旧可召回；不会出现空洞。
- 情景与 residual 都按项目隔离，规则与上一轮相同。
- 轨迹证据不进索引，也不会被自动注入；它只能通过情景正文与 `citations` 追溯。

## 接口

所有接口都是 `POST /<job>`，返回 ReMe 信封，`answer` 为结果对象。

| 接口 | 输入 | 说明 |
| --- | --- | --- |
| `observer_status` | 无 | `configured/enabled/model/started_at/pending_events/episodes/blocked_batches`、用量汇总、历史任务列表 |
| `observer_usage` | `project? task? model? since? until?` | 调用数、成功/失败、重试、Token（含缓存）、`usage_complete`、按单价的费用；缺单价时 `cost: null` |
| `observer_history_preview` | `project? session_id? since? until?` | 只在本地统计事件/轮次/轨迹/会话数与批数；保存预览，不建任务、不调模型 |
| `observer_history_confirm` | `preview_id` | 返回 `task_id`；同一预览重复确认返回同一任务；已处理事件自动跳过 |
| `observer_history_status` | `task_id` | 状态、剩余、已处理/形成/失败/跳过数、该任务的用量 |

`project` 既可以是归属键（`repo:/abs/root`、`dir:/abs/dir`），也可以是一个绝对目录。

## 用量与费用

- 每次尝试（成功、失败、校验失败）都记一条，含 provider、model、起止时间、延迟、结果、输入/输出/缓存读/缓存写 Token。
- `usage_complete` 只有在该次调用拿到用量、且模型配置 `max_retries: 0` 时为真；任一尝试不完整，汇总就标为不完整。
- 费用按 `jobs.observer_formation.pricing` 的单价表计算；没有单价的模型只报 Token，`cost` 为 `null`，不会显示 0。
- 执行 Agent 的对话费用不在此账本内。

## 已知限制

- 首版只在同一会话内、同一项目内跨轮；跨会话联想留给后续轮次。
- 工具调用与对话消息的先后关系以「轮」为单位近似：同一轮内先列消息、再列调用，调用之间按日志顺序。跨轮顺序准确。
- 场景型提示词与模型能力共同决定语义质量；formem 只保证出处、顺序与指认不虚构，不保证模型概括一定正确。
- 轨迹证据当前不参与检索，只能通过情景引用回溯；原文候选是否已被情景覆盖由笔记 frontmatter 决定，删改这些字段会改变召回。
