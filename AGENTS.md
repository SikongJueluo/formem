# formem

ReMe 0.4.2.3 插件：DSH v1 `/ingest_turn` → 不可变 RawEvent → 可检索 EpisodeCandidate。

## Where to look

- 本轮闭环合同（项目隔离的验收与评审）：[docs/plans/20261214-memory-intelligence/2-project-scoped-episode-recall.md](docs/plans/20261214-memory-intelligence/2-project-scoped-episode-recall.md)
- 上一轮闭环合同（证据与候选形成、实测延迟）：[docs/plans/20261214-memory-intelligence/1-raw-event-and-episode-candidate.md](docs/plans/20261214-memory-intelligence/1-raw-event-and-episode-candidate.md)
- 插件用到的 ReMe 0.4.2.3 内部接口：`docs/notes/reme-0.4.2.3-plugin-internals.md`（入口、HTTP job、BackgroundJob、配置合并、venv 合并的坑）
- 质量门禁（CI 跑同一组命令）：`uv run pytest`、`uv run ruff check .`、`uv run pyright src tests scripts`
- 打包：`nix/package.nix` 是 formem 的 nix 入口；nixos 只 import 它并做 ReMe venv 合并（见 `~/.config/nixos/pkgs/reme/package.nix`）
- 验收：`uv run python scripts/accept-episode-recall.py`（默认自带隔离服务 + 真实 headless，跑七项项目隔离场景）或加 `--skip-llm`（合成探针精确延迟）；两者默认清理自己写入的证据与候选

## 结构

| 路径 | 作用 |
| --- | --- |
| `src/formem/plugin.yaml` | `reme.plugins` 包级 manifest（backends + job 默认值） |
| `src/formem/events.py` | v1 校验、RawEvent、证据原子存储、冲突检测、坏文件隔离 |
| `src/formem/jobs.py` | `ingest_turn` HTTP job 与 `episode_formation` 后台 job |
| `src/formem/candidate.py` | EpisodeCandidate 渲染与幂等写入 |
| `src/formem/scope.py` | 目录归属判断与本次查询允许的笔记集合 |
| `src/formem/steps.py` | `search_scoped` 的范围步骤（在 `search_step` 前写入路径过滤） |
| `nix/package.nix` | nix 打包入口（hatchling + pyproject.nix passthru 形状） |
| `.github/workflows/ci.yml` | pytest + ruff + pyright |
