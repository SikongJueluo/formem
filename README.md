# formem

formem 是 ReMe 0.4.2.3 的 Python 插件，实现「原始证据 → 可检索情景候选」的最小闭环：

- 接收 DSH 已有的 v1 `POST /ingest_turn`，把每个 turn 原样保存为不可变 **RawEvent**。
  `status: accepted` 只代表证据已原子落盘，不代表候选已形成或已可检索。
- 原生 `BackgroundJob` 为每个 RawEvent 形成至多一条 **EpisodeCandidate** Markdown
  （`daily/<YYYY-MM-DD>/episode-<hash>.md`），带
  `kind/status/occurred_at/workspace/evidence_event_id/schema_version` frontmatter 与
  「未验证」标记，参与 ReMe 索引与 DSH 召回。
- 证据存放在 `<workspace>/<metadata_dir>/formem/events/`，位于 ReMe 检索索引之外；
  同一 `session_id + turn` 重复投递幂等，payload 不同则拒绝且不覆盖证据。
- 提供 `POST /search_scoped` 给 DSH 做自动召回：先按会话目录判断项目归属、在文件存储
  截断候选之前限定范围，再交给 ReMe 原生 `search_step` 排序取前 K 条。情景候选只在同一
  项目内自动召回；`digest/**` 这类非情景笔记保持原来的全工作区召回。

在项目隔离之后，Loop 6 增加了两件事：

- **执行轨迹证据**：DSH 可选地把每轮可观察的工具调用（名称、参数、可观察结果、失败、脱敏标记）投递到独立端点 `POST /ingest_trace`，formem 原样不可变保存，不进索引、不进自动召回。
- **Observer**：后台按「同项目、同会话、连续轮次」把对话与轨迹编成编号证据，调用 ReMe 命名模型 `components.as_llm.observer` 请求结构化情景，校验每条主张的出处、顺序与指认后写成 `status: formed` 的情景笔记；部分覆盖时另写 `status: residual` 的残篇。情景与残篇都进入索引后，被覆盖的那轮原文候选退出自动召回。Observer 默认关闭；历史材料只能先预览再确认补处理；每次模型调用记入账本，缺单价不显示零费用。

完整启用方式、接口形状与限制见 [docs/notes/observer-operation.md](docs/notes/observer-operation.md)。

本轮不做：客户端管理页（留给 Loop 7）、自动扫描全部历史、物理删除原始证据、跨项目推广知识、技能提炼、主动联想、Agent 评分。

## 结构

| 路径 | 作用 |
| --- | --- |
| `src/formem/plugin.yaml` | ReMe 插件 manifest：三个 backend、三个 job 与默认值 |
| `src/formem/jobs.py` | `ingest_turn` HTTP job 与 `episode_formation` 后台 job |
| `src/formem/events.py` | v1 payload 校验、RawEvent、证据存储与冲突检测 |
| `src/formem/candidate.py` | EpisodeCandidate 渲染与幂等写入 |
| `src/formem/scope.py` | 目录归属判断、允许的笔记集合、情景接替被覆盖原文 |
| `src/formem/steps.py` | `search_scoped` 的范围步骤：在 `search_step` 之前写入路径过滤 |
| `src/formem/atomic.py` | 原子文件写入 |
| `src/formem/trace.py`、`trace_job.py` | 轨迹协议校验、不可变轨迹证据、`ingest_trace` job |
| `src/formem/evidence.py`、`episode.py` | 证据编号、模型输出校验、情景/残篇渲染 |
| `src/formem/observer.py`、`observer_api.py` | Observer 后台循环与五个服务端接口 |
| `src/formem/state.py`、`usage.py` | 启用起点/重试/历史任务，逐次调用账本 |
| `scripts/accept-episode-recall.py` | 真实两轮 DSH headless 召回 + 异步/幂等/证据隔离/延迟验收 |
| `scripts/accept-observer.py`、`scripts/observer_probe.py` | Observer 隔离验收与回环模型端点 |
| `docs/plans/20261214-memory-intelligence/` | 本轮闭环合同 |

## 按项目召回

DSH 在每条用户消息前用当前会话目录调 `POST /search_scoped`：

```json
{"query": "...", "limit": 5, "min_score": 0, "cwd": "/abs/session/dir"}
```

归属规则（`scope.py`，与写入时记录的 `workspace` 同源）：

| 目录情况 | 自动召回范围 |
| --- | --- |
| 最近祖先含 `.git` 或 `.jj` | 该仓库根及其全部子目录（同仓多包共享） |
| 确认在仓库外 | 仅该目录本身；父子、相邻目录互不共享 |
| 目录缺失或无法确认 | 跳过该候选；未知归属之间也不共享 |

- 判断只看目录本身：`cwd` 与候选 frontmatter 的 `workspace` 各自解析成
  `repo:<根>` / `dir:<目录>`，两边 owner 相同才允许召回。两者都必须是**绝对且存在**的目录：
  相对路径、带 `..` 的路径、平台无法解析的路径都按无法确认处理（否则坏记录会把服务进程自己的
  工作目录当成归属），单条无法解析只让该条落到未知，不影响其他候选和整次查询。
- 旧候选不需要重新投递或改写。
- 先按 frontmatter 的 `kind` 判断。`episode` 按项目隔离，明确标为 `note` 等其他类型的笔记仍然共享。
  索引中的 `kind` 缺失或全是空白时，对 `episode-` 开头的文件从原文恢复类型和 `workspace`。
  仍无法确认类型时，按 `<daily_dir>/<YYYY-MM-DD>/episode-<摘要>.md` 识别候选，
  摘要为 16 位小写十六进制，兼容旧版的 12 位。候选的 `workspace` 缺失时也从原文件恢复，
  仍无法确认归属就跳过该候选。
- 范围在 `steps.py` 里落成显式路径白名单并写进 `search_filter`，由文件存储
  （local store 的元数据/路径过滤）在截断前应用，因此不会出现「全局前 K 条被别的项目占满」
  而丢掉本项目的候选；`limit`、`min_score` 语义不变。
- 候选 frontmatter 每个字段写成一行（不自动折行）：ReMe 的 chunker 用
  「strip 后等于 `---` 的行」结束头部，长描述折行后可能出现这样一行，头部会被提前截断。
  现有已折行的候选由上面的「按布局识别 + 从文件恢复」兜住。
- 响应保留 ReMe 信封，`metadata.results` 与 `/search` 同形状，并多一个范围回执：

```json
{"scope": {"applied": true, "cwd": "<原样回显请求的 cwd>", "owner": "repo:/abs/root",
           "episodes": 95, "included": 14}}
```

  DSH 只接受 `applied: true` 且 `cwd` 回显一致的结果；没有回执（例如旧版 formem）视为
  「无法确认范围」，不注入任何原文，也不回退到全工作区检索。
- `search_scoped` 关掉了 `expand_links`：ReMe 的链接扩展会把相邻文件的路径、名称、描述与
  锚点一起渲染进答案，而描述取自文件首行，可能包含别的项目候选的内容，绕过范围过滤。
  非情景笔记本身仍照旧召回，只是不再附带相邻文件的元数据。
- 用户主动引用的内容（对话里给出的路径、会话引用）不受影响：它属于用户输入，
  不扩大自动召回范围。

## 开发

```bash
uv sync --all-groups
uv run pytest
uv run ruff check .
uv run pyright src tests
```

构建后端用 hatchling：nix 侧用 nixpkgs 的 python 包集构造 formem，再与 uv2nix 装的
ReMe 依赖合并进同一个 venv。

## 验收

```bash
# Observer：隔离 ReMe + 回环模型端点，跑六组服务端场景（默认不调真实模型）
uv run python scripts/accept-observer.py

# Observer 真实语义：用 DeepSeek 跑「提议 A / 提议 B / 同意」固定样本，记录原始返回与校验结论
uv run python scripts/accept-observer.py --real-model

# 默认：自带隔离 ReMe 服务 + 真实 DSH headless 会话，跑七项隔离场景
uv run python scripts/accept-episode-recall.py

# 精确延迟口径（不调模型）：一条合成 v1 payload 测异步形成、幂等、证据隔离与延迟
uv run python scripts/accept-episode-recall.py --skip-llm

# 指向已存在的实例（例如探针端口或已部署服务）
uv run python scripts/accept-episode-recall.py \
  --endpoint http://127.0.0.1:2333 --workspace ~/.reme
```

- 默认模式自己在临时目录起一个只为本次验收服务的 ReMe（临时 `workspace_dir`、空闲端口、
  关闭 web/MCP/日志与三个写回/模型 job），并启动真实 `dsh headless` 会话；不写 `~/.reme`，
  不访问 `127.0.0.1:2333`。
- 七项场景各自验证：同仓跨目录共享、不同仓库隔离、外仓占满全局前 K 条、仓库外普通目录
  自身隔离、上一轮格式的历史候选、服务端无法确认归属、用户主动跨仓库引用。每次运行生成
  独立的 label/token，逐条打印 `ok ...` 断言，最后打印含全部场景与清理结果的 JSON 汇总。
- 脚本先用 `/app_config` 核对服务 workspace、`plugins` 与服务端 job 开关，避免把测试打到
  错误的实例上；`--endpoint`/`--workspace` 指向外部实例时同样先做这一步。
- `--skip-llm` 是延迟口径的权威模式：`accepted_to_index_s` 从 HTTP 返回 `accepted` 起算到
  `/search` 首次命中候选。真实会话模式观察不到 HTTP 返回时刻，只报告从插件记录的接收时间
  起算的近似值，两种口径不混用。
- 无论成功失败都会清理本次写入的证据、候选与探针文件，并用不带范围的全局 `/search` 核对
  索引确实不再返回它们；清理失败以非零状态退出。`--keep-artifacts` 保留现场（隔离服务仍停止）。
- Observer 验收同样自带隔离服务与回环模型端点，默认不调用真实模型；`--real-model` 用
  DeepSeek 跑固定语义样本，`--with-dsh` 跑一次真实 DSH headless 会话（轨迹落盘 → 情景形成 →
  范围检索召回）。清理同样「无法证明就报错」。

2026-12-16 实测（本机隔离环境）：`pytest` 275 passed，ruff/pyright 无错误；
`accept-observer.py` 84 项断言、29.07 秒、10 次回环模型请求；单独加 `--real-model`
为 92 项断言、37.5 秒，单独加 `--with-dsh` 为 95 项断言、44.09 秒，两者同时为 98 项断言、50.17 秒；`accept-episode-recall.py --skip-llm` 36 项检查、14.31 秒；
DSH 侧 `reme-trace-accept.mjs` 25 项断言、13.1 秒（真实会话投递 1 份轨迹、2 个调用，
密钥形态被脱敏、原文未离开 DSH）。

## 部署

formem 通过 `reme.plugins` entry point 与包内 `plugin.yaml` 装载，不另起 HTTP 服务。
运行环境需要同时安装 formem 与 `reme-ai[core]==0.4.2.3`，并在 ReMe 配置里启用
`plugins: ["formem"]`（nix 侧由 `pkgs/reme` 与 `home/ai/reme.nix` 完成）。

## 已知限制

- 单个 turn 很长时，ReMe 的 markdown chunker 会按大小切块，DSH 每命中又只保留 640 字符：
  label 与 token 仍可能被拆到两个 chunk 或落在注入截断之外。本轮不做语义切分或截断策略调整，
  长对话的完整召回留给后续 loop。
- 候选形成是最终一致的：Evidence 先落盘，候选在下一轮后台轮询（默认 1s）里出现，索引再由
  ReMe 现有 watcher 的去抖窗口（5s）决定，所以刚结束的 turn 不保证下一条消息就能召回。
- 归属判断依赖候选 `workspace` 指向的目录当时仍存在：目录被删除或移动到其他位置后，
  该候选的可确认归属变为未知，于是不再参与自动召回（证据与候选本身不被修改）。
- 归属按目录判断，不做 git 子模块/多仓库工作树的内容级合并：子模块是它自己的仓库，
  与父仓库互不共享。
- `search_scoped` 与旧 `/search` 并存：只加载旧版 formem 的服务没有这个 job，
  DSH 会因无法确认范围而不注入记忆——两端需要一起升级。
