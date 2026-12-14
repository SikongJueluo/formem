# ReMe 0.4.2.3 plugin internals (navigation)

本文件只做导航：formem 依赖的 ReMe 0.4.2.3 接口在哪、以什么顺序生效、哪里有坑。
源码看 `.venv/lib/python3.13/site-packages/reme/`（`uv sync` 后就有），不要凭记忆写代码。

## 插件如何被装载

1. `pyproject.toml` 的 `[project.entry-points."reme.plugins"] formem = "formem"`。
   值是**纯包名**（无冒号）→ `reme/plugin.py::_load_plugin` 走 manifest 模式，
   从包内 `plugin.yaml` 读；带冒号的值是 legacy descriptor（不用）。
2. `reme/plugin_manifest.py::parse_plugin_manifest` 只接受两个键：
   `backends`（名字 → `"module:Class"`）与 `application_defaults`（dict）。
   Class 必须是 `ComponentMixin` 子类；job 的 `component_type` 来自 `BaseJob`/`BackgroundJob`。
3. `reme/plugin.py::PluginManager.merge_config` 把 `application_defaults` 合并到
   用户配置**下面**（用户配置优先），`register` 把 backends 加进本次运行的 registry。
4. 装载后 `reme/application.py::_init_jobs` 按 `config.jobs[name]` 实例化：
   `backend` 必须在 registry 里，构造参数来自 job 配置段（可放自定义键，如 `poll_interval`）。

## HTTP 路由与请求形状

- `reme/components/service/http_service.py::_add_json_job`：每个启用且
  `enable_serve` 的 job 注册成 `POST /{job.name}`（没有额外前缀）。
- 请求体模型是 `reme/schema/request.py::Request`，`extra="allow"`；服务端
  `job(**request.model_dump(exclude_none=True))`，**body 顶层字段直接变成 job 的 kwargs**。
- 响应模型是 `reme/schema/response.py::Response`：`{success, answer, metadata}`，
  `answer` 可为 dict。DSH 侧只看 HTTP 状态（非 2xx 才报错），但合同要求 `answer` 形状。
- 想在命令行传列表参数（如 `plugins=["formem"]`）要穿过 Nix 字符串与 systemd
  ExecStart 两层引号，不可靠；改用配置文件 + `config=`（见下）。

## 配置合并

- `reme/config/config_parser.py::resolve_app_config`：`config=<path>` 指定配置文件，
  否则用内置 `default.yaml`；其余 kwargs 作为覆盖层深合并。
- 配置文件支持 `extends: default`（`_load_config_path`），用来在默认配置上加
  `plugins` 等顶层键，同时保留 jobs/components。
- 相对路径（`workspace_dir`、`metadata_dir`、`daily_dir` 等）在
  `schema/application_config.py` 里定义；`workspace_dir` 会被 resolve 成绝对路径。

## 后台 job 生命周期

- `application.py::_start` 顺序：components → base jobs → stream → background → cron；
  `_start_one` 跳过 `enabled=false`。`BackgroundJob._start` 用
  `asyncio.create_task` 跑 `_run_with_supervisor`（`supervisor=True` 时异常按
  `backoff_base * 2**attempt` 退避重启，`close_timeout` 后强杀）。
- 自定义 `__call__` 必须是长循环（默认实现只跑一次 steps）；必须响应
  `self._stop_event`，否则 `close` 只能等超时取消。
- 事件循环是共享的：job 里的同步磁盘操作要放到 worker 线程
  （`asyncio.to_thread`），否则会卡住 HTTP job 和关闭。

## 索引与检索（本轮依赖的事实）

- `config/default.yaml` 的 `file_store.default` 是 local + `embedding_store: ""`
  → 只有 BM25；`/search` 对候选 Markdown 按 markdown chunker 切块（默认 10,000 字节）。
- `index_update_loop` 只 watch `daily_dir` / `digest_dir` 的 `.md`，
  `watch_changes_step` 默认 `debounce=5000ms`（索引延迟主要来自这里）。
- RawEvent 放在 `metadata/` 下不会被索引；候选必须落在被 watch 的目录里。

## nix 打包的坑

- uv2nix 用 `pyproject.nix` 的 `mkVirtualEnv` 解析依赖：它读
  `passthru.dependencies` 为 **attrset**；nixpkgs 的 `buildPythonPackage` 用
  **list** 做传播。`nix/package.nix` 的外层包装负责换形状，别在 nixos 侧重复。
- formem 仓库是 sha256 git 格式：Nix 的 `github:` / `git+` / tarball-flake 输入都按
  sha1 解析（`hash ... wrong length for sha1` / `flake.nix does not exist`）。
  nixos 侧因此用 **tarball 源 + `import (formemSrc + "/nix/package.nix")`**。
- `reme-ai[core]` 依赖 `openai-codex`，默认镜像没有，`pyproject.toml` 里已固定
  PyPI 为项目 default index。

## 验收脚本用到的外部事实

- DSH headless：`dsh headless --patch <patch.yml> <prompt>`，`DSH_HOME` 指向临时 home，
  模型凭据在 `/run/user/<uid>/dsh-secrets/env`；插件行 `- insert: [{id: reme, name: <bundled js>, config: {endpoint}}]`。
- DSH 会话日志：`$DSH_HOME/sessions/**/session.v4.jsonl.zstd`，**多帧 zstd**，
  必须 `stream_reader(..., read_across_frames=True)` 解；注入消息是
  `type=user/message` 且 `data.source.kind=reme-memory`。
- 真实 ReMe 工作区 `~/.reme` 是所有 DSH 会话共享的：验收脚本必须清理自己写入的
  证据与候选，否则会污染真实记忆。
