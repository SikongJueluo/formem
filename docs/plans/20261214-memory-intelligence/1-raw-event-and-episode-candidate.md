# Loop contract: RawEvent 与 EpisodeCandidate 最小闭环

这是 formem 仓内的第一个闭环，对应 DSH ReMe 集成讨论中的 loop 4。

## Final goal

建立跨 Agent 的长期认知基础设施：记忆在后台自动形成，能够溯源、关联、修正和退出；写入不阻塞执行，处理成本随有价值的信息而非原始事件数增长，原始证据始终支持重新提炼。

## Starting point

- DSH 已完成两项薄职责：召回注入，以及 root agent 每个 turn 结束后向 `POST /ingest_turn` 投递 v1 payload。当前真实 ReMe 对该路径返回 404，DSH 静默降级，不影响会话。
- v1 payload 为 `{v, session_id, turn, cwd, messages}`；`messages` 只含真实 user 文本与 assistant 的 text 块，不含注入的 `reme-memory` 消息、reasoning、tool-call 或完整 Agent 轨迹。
- ReMe 已锁定 0.4.2.3，`reme.plugins` entry point、`plugin.yaml`、普通 HTTP job 与原生 `BackgroundJob` 均可用。普通 HTTP job 会等待 job 返回，后台 job 支持异常监督、退避重启与关闭时停止。
- 现有 ReMe 单元关闭了 `dream_cron`、`resource_watch_loop`、`proactive_refresh_cron`、服务日志以及 web/MCP 暴露面；索引 loop 保留。本循环不得重新打开这些暴露面。
- formem 当前只有包骨架，没有 entry point、插件 manifest、ingest job 或记忆存储实现。

## Minimum closed loop

- Endpoint: formem 作为 ReMe Python 插件接收现有 v1 `/ingest_turn`，同步、幂等保存不可变 RawEvent，再由可恢复的后台任务为每个有效 turn 形成最多一条可检索的 EpisodeCandidate Markdown。候选带来源、时间、workspace 与“未验证”状态；新会话能够通过现有 ReMe 检索和 DSH 注入召回它。
- Boundary: 本轮不做消息切分、模型摘要、语义事实/偏好/流程提取、候选晋升、跨记忆语义去重、记忆内容冲突处理、Consolidator/dream、知识图谱、评分退出、管理 UI 或 workspace 隔离策略；不采集工具与推理轨迹，不增加 DSH 离线重试，不修改 DSH v1 协议和插件行为，不向 ReMe/formem 配置任何 LLM key。

## Principle and decisions

### 1. 证据与可检索记忆分离

- **RawEvent** 是原始证据：按 `session_id + turn` 派生稳定 `event_id`，保存完整 v1 payload、`schema_version` 与 `received_at`。证据位于 ReMe 检索索引之外，不参与 `/search`，不得被后续提炼原地改写。
- RawEvent 的持久化同时构成待处理依据；处理游标或候选映射单独保存，不通过修改原始证据来记录处理状态。重启后扫描尚未形成候选的事件并继续处理，不依赖纯内存队列。
- **EpisodeCandidate** 是 RawEvent 的可检索投影：本轮不提炼，正文按 `messages` 原顺序呈现 user/assistant 文本，并明确标注“候选、未验证”。它不是稳定事实，也不需要人工审核后才可检索。
- RawEvent 与候选分开保存是有意的证据冗余：以后可以更换分割或提炼算法并重放，而不污染证据或重新积累对话。

### 2. 接收与形成是异步两个阶段

最小外部契约保持为：

```text
POST /ingest_turn
{
  "v": 1,
  "session_id": "…",
  "turn": 12,
  "cwd": "/home/…/Projects/foo",
  "messages": [
    {"role": "user", "text": "…"},
    {"role": "assistant", "text": "…"}
  ]
}
```

证据原子落盘成功后返回：

```json
{
  "success": true,
  "answer": {
    "event_id": "<session_id>:<turn>",
    "status": "accepted"
  }
}
```

- `accepted` 只表示 RawEvent 已可靠保存，**不表示候选已形成或索引已可召回**。HTTP 路径不得等待候选形成或索引完成。
- 相同 `event_id`、相同 payload 重复投递时幂等返回同一结果，最终只有一份 RawEvent 和一条候选；相同 `event_id` 携带不同 payload 时必须报错，不得覆盖原证据。
- 原生后台 job 负责候选形成与异常重试。候选写出也必须幂等，异常发生在接收之后时，无需 DSH 重投即可在重启或后续处理中补齐。

### 3. EpisodeCandidate 的稳定数据形状

候选使用带 frontmatter 的 Markdown，至少包含：

```yaml
kind: episode
status: candidate
occurred_at: ...
workspace: ...
evidence_event_id: ...
schema_version: 1
```

- `workspace` 来自 v1 `cwd`，本轮只记录元数据，不改变现有检索的 workspace 行为。
- v1 没有事件时间戳，`occurred_at` 本轮由 ReMe 接收时间填充，不伪造更精确的发生时间，也不为此扩展 DSH 协议。
- 正文保留该 turn 的真实 user/assistant 文本与“未验证”标记；`evidence_event_id` 必须能反查内容一致的 RawEvent。
- 每个有效事件最多形成一条候选；空或无效请求不能生成候选。除传输层已有的保护性截断外，本轮不增加语义筛选或内容切分。

### 4. ReMe 插件与部署边界

- formem 通过 `reme.plugins` entry point 与包内 `plugin.yaml` 注册一个 `/ingest_turn` HTTP job 和一个原生后台形成 job，不另起 HTTP 服务。
- nix 将 formem 与 `reme-ai[core]` 0.4.2.3 安装进同一运行环境，并在真实服务配置中以 `plugins: ["formem"]` 启用；不能用测试进程直接 import 插件替代真实装载验收。
- DSH 保持现状：插件未安装时 `/ingest_turn` 的 404 只产生 debug；安装后仍 fire-and-forget。现有召回、预算、降级和 `source.kind=reme-memory` 注入逻辑不改。
- ReMe/formem 全程不配置或调用 LLM；已有模型类写回 job、服务日志和 web/MCP 开关保持关闭。

## Acceptance

- Automated:
  - Command（formem 仓）：`uv run pytest`；`uv run ruff check .`；`uv run pyright src tests`；`uv run python scripts/accept-episode-recall.py`。
  - Command（nixos 仓）：`nix build -o /tmp/reme-formem-result .#reme`；`nix eval --json .#nixosConfigurations.Minisforum.config.home-manager.users.sikongjueluo.systemd.user.services.reme.Service`；用单元同款命令行启动隔离探针完成插件装载与恢复测试。
  - Command（dsh-extensions 仓）：`pnpm typecheck`；`npx oxlint`；`node scripts/reme-ingest-accept.mjs`；`node scripts/reme-accept.mjs`（完整读侧回归，含真实 headless 召回）。
  - Cases:
    - **真实插件装载**：nix 产物中 formem 与 ReMe 0.4.2.3 同环境，`reme.plugins` 能发现 formem；探针及部署后的真实服务均加载插件，合法 `/ingest_turn` 返回上述 `accepted`，不再是 404；既有索引 loop 保持启用，模型类 job 与 web/MCP 面保持关闭。
    - **接收不等形成**：用受控阻塞暂停候选形成，投递合法 v1 请求；候选尚未形成时请求已经返回 `accepted`，且磁盘上的 RawEvent 与请求 payload 完整一致。
    - **重复与冲突**：同一事件同 payload 连续投递两次，返回同一 `event_id`，最终恰好一份 RawEvent、一条候选；后台重复处理仍只有一条候选；同 id 不同 payload 被拒绝且原证据不变。
    - **重启恢复**：构造已接收但未形成候选的 RawEvent，重启隔离 ReMe 探针；不重新投递，后台任务最终补成同一条候选，重复恢复不增加文件。
    - **证据隔离与溯源**：候选 frontmatter 字段齐全，正文含 user/assistant 原文与“未验证”标记；`evidence_event_id` 能定位完全一致的 RawEvent；`/search` 只命中候选 Markdown，不命中 RawEvent。
    - **真实两轮召回**：第一轮用真实 DSH headless 对话写入唯一 label 与 token；轮询候选和 `/search` 直到就绪后，开启第二个全新会话，prompt 只含 label、绝不含 token；第二轮必须答出 token，且会话日志存在包含该 token 的 `source.kind=reme-memory` 注入，候选来源指向第一轮事件。
    - **零模型与失败降级**：ReMe/formem 进程在无 LLM key 的环境完成证据接收、候选形成与检索；真实 DSH headless 使用宿主已有模型配置，且不向 ReMe 传递模型凭据。候选形成失败时 RawEvent 仍可恢复、DSH 会话无错误外泄；formem 未启用时维持现有 404 静默降级；现有读侧和 stub ingest 验收全部继续通过。
    - **索引延迟**：记录从 `accepted` 到 `/search` 首次命中候选的实测耗时，探针与真实服务各至少一次，并将数值和测量方式回填到本项；实现前不设未经验证的性能阈值，轮询超时只作为防挂死保护。
- Default behaviour: nix 部署后 formem 默认随 ReMe 启用，DSH 无需新增配置或 LLM key；每轮先确认证据接收，候选随后最终一致地可检索，不保证下一条即时消息已经能召回。候选默认带“未验证”标记；RawEvent 默认不可检索；后台失败保留证据并恢复，插件缺失或不可达不影响 DSH 会话。没有新增 UI 或人工操作入口。

## Key path

1. 在 formem 先锁定 RawEvent、候选 schema、幂等与原子写入测试，再实现 ReMe entry point、HTTP ingest job 和原生后台形成 job；运行 Python 质量检查及隔离探针的异步、冲突、恢复和证据隔离测试。
2. 在 nixos 仓把 formem 加入 ReMe 运行环境并启用插件，保持现有服务安全开关不变；构建产物并用单元同款命令行完成探针验收。真实部署仍按宿主边界由用户执行 `nh os switch`，agent 随后运行真实服务验收与 `accept-episode-recall.py`，不把部署步骤计作人工验收。
3. 回归 DSH 现有 ingest 与完整读侧验收，运行两仓约定的 typecheck/lint；实测索引延迟并立即回填本合同。
4. Independent review: 实现与自动化验收通过后，启动未参与实现的独立子代理，按本合同评审 formem、nixos 及任何验收脚本改动；记录精确的 change/commit id 并冻结被评层。阻塞问题修复后重审，最多 3 轮；超过仍未收敛则停止并报告，不强行继续。
5. Hand off to the loop review: 独立评审通过后，将实测结果与评审轨迹追加到本页，主动进入 `loop-iterate`，再讨论下一轮的消息分割、语义提炼与候选晋升。

## 实测：索引形成延迟（2026-12-14）

测量方式：`uv run python scripts/accept-episode-recall.py --skip-llm` 是权威口径。脚本在
HTTP 返回 `accepted` 后立即记单调时钟，以 0.2s 轮询候选文件出现与 `/search` 首次命中，
三个数值分别是 `accepted → 候选文件出现`、`候选文件 → /search 首次命中`、
`accepted → /search 首次命中`。headless 模式观察不到 HTTP 返回时刻，其数值从插件记录的
接收时间起算并带 `seed_received_` 前缀，不与权威口径混用。索引延迟主要由 ReMe 现有
`index_update_loop` 的 watcher 去抖（`debounce=5000ms`）决定，候选出现由 1s 轮询决定；
不设产品阈值，只作为防挂死保护。

- 开发环境探针（2433，editable 插件代码，隔离 workspace）：0.201s / 2.808s / 3.008s。
- nix 产物探针（2443，`nix build .#reme` 的 venv、单元同款命令行仅改端口/workspace/日志，
  隔离 workspace）：0.401s / 1.115s / 1.516s。
- 真实服务（2333，`nh os switch` 部署，`~/.reme`）：0.802s / 2.830s / 3.632s。
- headless 端到端（nix 产物探针，两轮真实 DSH）：`seed_received → 候选` 0.693s、
  `seed_received → 可检索` 2.624s；第二轮新会话 prompt 只含 label，回答出 token，会话日志存在
  含 token 与候选路径的 `source.kind=reme-memory` 注入。

脚本默认在结束时删除本次 run 写入的证据与候选，并轮询确认磁盘与索引都清空（`--keep-artifacts`
可保留），真实服务验收不会留下测试记忆。

## 验收与独立评审记录（2026-12-14）

### 自动化验收

- formem：`uv run pytest` 59 passed；`uv run ruff check .` 无问题；`uv run pyright src tests scripts` 0 错误。
- nix：`nix build .#reme` 成功；`nix eval` 的 reme Service.ExecStart 含 `config=/nix/store/…-reme-formem.yaml`；
  产物 venv 内 reme 0.4.2.3 + formem 0.1.0 + `reme.plugins` entry point formem；单元同款命令行的隔离探针
  完成插件装载、异步接收、重复/冲突、重启恢复与两轮 headless 召回。
- DSH：`pnpm typecheck`、`node scripts/reme-ingest-accept.mjs`、`node scripts/reme-accept.mjs` 通过；
  `npx oxlint` 在 dsh-extensions 报 6 个既有错误，本轮未修改该仓，属基线问题。
- 真实服务 2333（`~/.reme`）：延迟见上节；两轮 headless 召回通过（第二轮 prompt 只含 label 仍答出 token，
  会话日志注入 body 同时含 token 与候选相对路径）；cleanup 删除两轮事件并确认磁盘与索引清空。
- 部署后真实 DSH 会话已持续产生证据与候选（验收时 9 evidence / 9 candidates）；首次部署的旧命名
  （UTC 日期 + 12 hex）与新命名并存产生的 4 个重复候选，已按 `evidence_event_id` 清理，证据未动。

### 独立评审轨迹（未参与实现的子代理，只读评审）

- Round 1（formem `1c1c93a5` / nixos `3a738c1c`）：rework。阻塞项：后台扫描阻塞事件循环、证据发布
  竞态与持久性边界、坏文件阻塞全部事件、延迟口径不符、验收脚本污染真实记忆且 frontmatter 解析脆弱。
- 修复层 formem `4b110ba7` / nixos `1e6e8528`：独占原子创建 + 目录 fsync、formation 移入 worker 线程、
  逐文件隔离、单调时钟权威口径、`/app_config` preflight、按行 frontmatter、结束后清理测试记忆。
- Round 2（formem `4b110ba7` / nixos `1e6e8528`）：rework。阻塞项：cleanup 通配符判定恒真、seed
  轮询使用静态快照、晚到 ingest 的清理竞态。
- 修复层 formem `fb307099`：候选相对路径集合判定、轮询时重读证据、20s 有界晚到清理与二次删除、
  `files_clean` 与 `search_index_clean` 独立验证。
- Round 3（formem `fb307099` / nixos `e95bda3e`）：rework。阻塞项：cleanup 失败只写 summary 不让
  验收失败，且 `files_gone` 未覆盖证据文件。
- 最终修复层：cleanup 失败改为 `check` 失败退出，`files_gone` 同时检查证据与候选，`expected_events`
  作为失败条件。**按合同「最多 3 轮，未收敛则停止并报告」，第 3 轮仍未收敛，评审到此停止；最后这个
  修复未再经独立复审，只做了命令级验证（正常 run exit 0 且 cleanup 两项均为 true），由用户决定是否接受。**

## Review

### Reviewed revision

- Round 1: formem `1c1c93a5` / nixos `3a738c1c` → rework, 5 blocking（事件循环阻塞、原子发布竞态与持久性、坏文件阻塞全量、延迟口径、验收脚本污染与 frontmatter 解析）。
- Round 2: formem `4b110ba7` / nixos `1e6e8528` → rework, 3 blocking（cleanup 通配符恒真、seed 轮询静态快照、晚到 ingest 清理竞态）。
- Round 3: formem `fb307099` / nixos `e95bda3e` → rework, 1 blocking（cleanup 失败不让验收失败、未校验证据文件、`expected_events` 未作失败条件）；该 nixos 层随后被另一个并发会话重新 describe（`8ceb5bb9`，内容 diff 0 文件）。
- 最终验收门修复 formem `9ad893be` **没有再经独立复审**：复审预算在第 3 轮返工后到期，而「3 轮返工 + 1 轮验证」的约定是本次复盘才落地的。nix 打包归项目与 CI 的 `efef2262` 同样只经过本页记录的命令级检查，未经独立复审。

### Against expectations

- Met：endpoint（`/ingest_turn` accepted → 异步候选 → 既有 DSH 召回）；boundary（不改 DSH、无 LLM key、模型类 job 与 web/MCP 保持关闭）；真实插件装载（nix venv 内 reme 0.4.2.3 + formem + `reme.plugins` entry point，探针与真实服务均加载）；接收不等形成（受控阻塞单测 + 探针）；重复/冲突；重启恢复；证据隔离与溯源；真实两轮 headless 召回（第二轮仅 label 仍答出 token，日志注入含 token 与候选路径）；零模型/失败降级；索引延迟按「客户端观测 accepted」口径实测并回填；DSH typecheck、ingest/read 回归；formem 59 tests、ruff、pyright。
- Not met：独立评审收敛条款（三轮均 rework，最终修复未复审）；评审时 DSH `npx oxlint` 报 6 个既有错误（非本轮改动，复盘时复查已恢复 0 错误、退出码 0）。
- Carried 到下一 loop：① workspace/项目隔离（本会话召回实际混入 crew、jikuo 等其他项目记忆）；② 长 turn 的 chunk 切分 + DSH 640 字符注入预算可能拆开 label/token；③ 候选删除后会被证据重新形成（无删除语义）。

### Environment and harness

- skills `2ffc103e`：`loop-discuss` 评审条款改为「3 轮返工 + 1 轮只复核阻断问题的验证轮（不计入上限）」；数值验收要求写明区间两端的观测者并用不同字段名；`loop-iterate` 的信号措辞同步。nixos 的 `sources.lock.json` 已由 `nix run .#skills-sources-lock` 更新到该提交。
- formem `efef2262`：nix 打包定义移入项目 `nix/package.nix`；新增 GitHub Actions（pytest/ruff/pyright）；新增 `AGENTS.md` 导航与 `docs/notes/reme-0.4.2.3-plugin-internals.md`。
- nixos 层（现 `7adce3c5`）：`pkgs/reme/package.nix` 改为 import 项目的 `nix/package.nix`，formem-src 跟进到 `efef2262`；`home/ai/AGENTS.base.md` 新增会话约定——并发会话共享 jj 仓与 `~/.reme`、bash 的 `/tmp` 仅 shell 可见、长驻服务必须用 managed background job、会改宿主目录的验收需先申请写域。
- `session-tmp` 提示中「file 工具可读 `$DSH_SCRATCH`」的表述与实测不符，由用户自行在 dsh-extensions 修正。

### Input to the next loop

- Big circle：维持。formem 仍是独立 Memory Intelligence，ReMe 提供文件/索引/任务基础设施。
- New starting point：formem `efef2262` 为最新；nix 输入同 rev；服务端包代码与已部署版本一致（`src/formem` 未变），无需再 switch；下一 loop 建议优先 workspace/项目隔离（召回按工作区过滤），其次是长 turn 的分块/提炼，再是候选删除与晋升语义。
