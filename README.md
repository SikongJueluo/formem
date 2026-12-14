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

本轮不做语义提炼、事实/偏好抽取、候选晋升、语义去重、Consolidator/dream、知识图谱或管理 UI。

## 结构

| 路径 | 作用 |
| --- | --- |
| `src/formem/plugin.yaml` | ReMe 插件 manifest：两个 backend 与 job 默认值 |
| `src/formem/jobs.py` | `ingest_turn` HTTP job 与 `episode_formation` 后台 job |
| `src/formem/events.py` | v1 payload 校验、RawEvent、证据存储与冲突检测 |
| `src/formem/candidate.py` | EpisodeCandidate 渲染与幂等写入 |
| `src/formem/atomic.py` | 原子文件写入 |
| `scripts/accept-episode-recall.py` | 真实两轮 DSH headless 召回 + 异步/幂等/证据隔离/延迟验收 |
| `docs/plans/20261214-memory-intelligence/` | 本轮闭环合同 |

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
# 对已部署的 ReMe（真实两轮 headless：第一轮写入 label+token，第二轮只带 label）
uv run python scripts/accept-episode-recall.py \
  --endpoint http://127.0.0.1:2333 --workspace ~/.reme

# 隔离探针或无模型凭据时：一条合成 v1 payload，测异步形成、幂等、证据隔离与延迟
uv run python scripts/accept-episode-recall.py \
  --endpoint http://127.0.0.1:2433 --workspace /tmp/reme-probe/workspace --skip-llm
```

- 脚本先用 `/app_config` 核对服务 workspace、`plugins` 与服务端 job 开关，避免把测试打到错误的实例上。
- `--skip-llm` 是延迟口径的权威模式：`accepted_to_index_s` 从 HTTP 返回 `accepted` 起算到
  `/search` 首次命中候选；headless 模式观察不到 HTTP 返回时刻，字段名带 `seed_received_` 前缀，
  从插件记录的接收时间起算，两种口径不混用。
- 默认在结束时删除本次写入的证据与候选并等待索引移除（`--keep-artifacts` 保留），
  真实服务验收不会留下测试记忆。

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
