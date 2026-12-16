# formem

ReMe 0.4.2.3 插件：DSH v1 `/ingest_turn` + `/ingest_trace` → 不可变证据 → 可检索 EpisodeCandidate 与 Observer 情景。

## Where to look

- 本轮闭环合同（Observer 情景形成、接口冻结与验收）：[docs/plans/20261214-memory-intelligence/3-observer-episode-formation.md](docs/plans/20261214-memory-intelligence/3-observer-episode-formation.md)，运行与配置见 `docs/notes/observer-operation.md`
- 上一轮闭环合同（项目隔离的验收与评审）：[docs/plans/20261214-memory-intelligence/2-project-scoped-episode-recall.md](docs/plans/20261214-memory-intelligence/2-project-scoped-episode-recall.md)
- 上一轮闭环合同（证据与候选形成、实测延迟）：[docs/plans/20261214-memory-intelligence/1-raw-event-and-episode-candidate.md](docs/plans/20261214-memory-intelligence/1-raw-event-and-episode-candidate.md)
- 插件用到的 ReMe 0.4.2.3 内部接口：`docs/notes/reme-0.4.2.3-plugin-internals.md`（入口、HTTP job、BackgroundJob、配置合并、venv 合并的坑）
- 质量门禁（CI 跑同一组命令）：`uv run pytest`、`uv run ruff check .`、`uv run pyright src tests scripts`
- 打包：`nix/package.nix` 是 formem 的 nix 入口；nixos 只 import 它并做 ReMe venv 合并（见 `~/.config/nixos/pkgs/reme/package.nix`）
- 验收：`uv run python scripts/accept-episode-recall.py`（默认自带隔离服务 + 真实 headless，跑七项项目隔离场景）或加 `--skip-llm`（合成探针精确延迟）；两者默认清理自己写入的证据与候选
- Observer 验收：`uv run python scripts/accept-observer.py`（隔离服务 + 回环模型端点，跑六组服务端场景；加 `--real-model` 才调用真实 DeepSeek 并记录语义结果）

## 结构

| 路径 | 作用 |
| --- | --- |
| `src/formem/plugin.yaml` | `reme.plugins` 包级 manifest（backends + job 默认值） |
| `src/formem/events.py` | v1 校验、RawEvent、证据原子存储、冲突检测、坏文件隔离 |
| `src/formem/jobs.py` | `ingest_turn` HTTP job 与 `episode_formation` 后台 job |
| `src/formem/candidate.py` | EpisodeCandidate 渲染与幂等写入 |
| `src/formem/scope.py` | 目录归属判断、本次查询允许的笔记集合、情景接替被覆盖原文 |
| `src/formem/steps.py` | `search_scoped` 的范围步骤（在 `search_step` 前写入路径过滤） |
| `src/formem/trace.py` | `/ingest_trace` v1 校验、TraceCall/TraceRecord、不可变轨迹证据与按轮合并视图 |
| `src/formem/trace_job.py` | `ingest_trace` HTTP job（重复投递幂等，晚到结果作为后续观察） |
| `src/formem/evidence.py` | 按项目/会话选批并把对话与轨迹编成可引用编号 |
| `src/formem/episode.py` | 模型结构化输出的出处校验与情景/残篇 Markdown 渲染 |
| `src/formem/observer.py` | Observer 后台 job：选批、调用命名模型、校验、发布、用量记账 |
| `src/formem/observer_api.py` | `observer_status`/`observer_usage`/`observer_history_*` 五个接口 |
| `src/formem/state.py` | 首次启用起点、已处理事件、有界重试、历史预览与任务 |
| `src/formem/usage.py` | 逐次调用账本与按单价的费用汇总（缺价不记零） |
| `scripts/observer_probe.py` | 验收用回环 chat-completions 端点（可脚本化错答、故障与用量） |
| `nix/package.nix` | nix 打包入口（hatchling + pyproject.nix passthru 形状） |
| `.github/workflows/ci.yml` | pytest + ruff + pyright |
