#!/usr/bin/env python3
"""情景记忆项目隔离的自动验收脚本。

默认模式自带隔离环境：脚本在临时目录里启动一个独立的 ReMe 服务，用真实 DSH
headless 会话完成七项自动验收，并在 ``finally`` 中停止服务、清理本次写入的证据与
候选、回收临时目录。整个过程不写 ``~/.reme``，也不访问
``127.0.0.1:2333``。

七项场景分别验证：同仓跨目录共享、不同仓库隔离、外仓占满全局前 K 条、仓库外普通
目录自身隔离、上一轮格式的历史记忆、服务端无法确认归属以及用户主动跨仓库引用。
引用场景用 ``dsh-session`` mention 指向真实 B 会话（经 ``--patch`` 装入
``@deepseek-ai/dsh-session-reference``），不读取普通文本文件。所有场景都会在
``check()`` 处打印 ``ok ...`` 断言并把结果汇总进最后打印的 JSON。

``--skip-llm`` 保留为精确延迟口径：用一条合成 v1 payload 测 ``accepted`` 到候选文件
与 ``/search`` 首次命中的耗时，不调用模型，也不运行七项真实会话场景。默认模式必须
走真实 DSH 会话，不能用 ``--skip-llm`` 代替。

``--endpoint``/``--workspace`` 可指向外部实例；此时行为与上一版一致，先经
``/app_config`` 核对 workspace 与 ``plugins`` 含 formem。未传这两个参数时才启动隔离
服务。``--keep-artifacts`` 会保留本次写入的证据、候选与临时目录，不执行清理
（隔离服务仍会停止）。
"""

from __future__ import annotations

import argparse
import base64
import io
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import traceback
import urllib.error
import urllib.request
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, BinaryIO

import yaml

from formem.candidate import candidate_relative_path, render_candidate, write_candidate
from formem.events import EventStore, RawEvent

SECRETS_ENV = Path(f"/run/user/{os.getuid()}/dsh-secrets/env")
PROXY_BYPASS = "localhost,127.0.0.1,::1"
INGEST_PATH = "/ingest_turn"
LLM_TIMEOUT_SECONDS = 300
WAIT_TIMEOUT_SECONDS = 90
SEARCH_POLL_SECONDS = 0.2
SEARCH_SETTLE_TIMEOUT_SECONDS = 30
CLEANUP_TIMEOUT_SECONDS = 60
CLEANUP_QUIET_SECONDS = 2.5
SERVICE_START_TIMEOUT_SECONDS = 60
SERVICE_STOP_TIMEOUT_SECONDS = 15
HEADLESS_ATTEMPTS = 2
DEFAULT_ENDPOINT = "http://127.0.0.1:2333"
DEFAULT_WORKSPACE = Path.home() / ".reme"
DEFAULT_PLUGIN = Path.home() / "Projects/dsh-extensions/packages/reme/lib/index.js"
DSH_SESSION_REFERENCE = "@deepseek-ai/dsh-session-reference"
RESERVED_PORTS = frozenset({2333, 9090})

PASSED_CHECKS: list[str] = []


class AcceptanceError(RuntimeError):
    """一项验收断言失败。"""


def check(condition: bool, message: str) -> None:
    """断言不成立时终止本次验收，成立时打印 ok 行并记入汇总。"""
    if not condition:
        raise AcceptanceError(message)
    print(f"  ok  {message}")
    PASSED_CHECKS.append(message)


# ---------------------------------------------------------------------------
# HTTP 与通用工具
# ---------------------------------------------------------------------------


def post(endpoint: str, job: str, body: dict[str, Any], timeout: float = 30.0) -> dict[str, Any]:
    """POST 一个 job payload 并返回 JSON 信封。"""
    request = urllib.request.Request(
        f"{endpoint}/{job.lstrip('/')}",
        data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
        headers={"content-type": "application/json"},
        method="POST",
    )
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(request, timeout=timeout) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as error:
        detail = error.read().decode("utf-8", "replace")
        raise AcceptanceError(f"POST /{job} 返回 HTTP {error.code}：{detail}") from error
    except urllib.error.URLError as error:
        raise AcceptanceError(f"POST /{job} 失败：{error.reason}") from error
    except TimeoutError as error:
        raise AcceptanceError(f"POST /{job} 超时：{error}") from error
    if not isinstance(payload, dict):
        raise AcceptanceError(f"POST /{job} 未返回 JSON 对象")
    return payload


def check_success(response: dict[str, Any], what: str) -> None:
    """要求一个服务信封报告 success。"""
    if response.get("success") is not True:
        raise AcceptanceError(f"{what} 失败：{response.get('answer')}")


def wait_for[T](probe: Callable[[], T], *, timeout: float, what: str) -> T:
    """轮询 probe 直到返回真值或超时。"""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = probe()
        if value:
            return value
        time.sleep(SEARCH_POLL_SECONDS)
    raise AcceptanceError(f"等待 {what} 超过 {timeout:.0f}s")


def _hits(response: dict[str, Any], *, what: str) -> list[dict[str, Any]]:
    """严格读出 metadata.results：缺失或命中结构不可识别时直接失败。

    清理必须能区分「零命中」与「响应无法核验」，因此不能把缺失的
    ``metadata.results`` 当成空数组。
    """
    metadata = response.get("metadata")
    if not isinstance(metadata, dict):
        raise AcceptanceError(f"{what} 响应缺少 metadata 对象")
    results = metadata.get("results")
    if not isinstance(results, list):
        raise AcceptanceError(f"{what} 响应缺少 metadata.results 数组")
    hits: list[dict[str, Any]] = []
    for index, item in enumerate(results):
        if not isinstance(item, dict):
            raise AcceptanceError(f"{what} 第 {index} 条命中不是对象")
        path = item.get("path")
        text = item.get("text")
        if not isinstance(path, str) or not path or not isinstance(text, str):
            raise AcceptanceError(f"{what} 第 {index} 条命中缺少可识别的 path/text")
        hits.append(item)
    return hits


def search_hits(endpoint: str, query: str, limit: int = 5, min_score: float = 0.0) -> list[dict[str, Any]]:
    """全局 /search：不做任何范围过滤，用于证明候选存在、排名与清理。"""
    response = post(endpoint, "search", {"query": query, "limit": limit, "min_score": min_score})
    check_success(response, "search")
    return _hits(response, what="search")


def search_scoped(
    endpoint: str,
    query: str,
    *,
    cwd: str | None,
    limit: int = 5,
    min_score: float = 0.0,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """带范围查询；``cwd=None`` 时不发送 cwd 字段，用于无法确认归属的场景。"""
    body: dict[str, Any] = {"query": query, "limit": limit, "min_score": min_score}
    if cwd is not None:
        body["cwd"] = cwd
    response = post(endpoint, "search_scoped", body)
    check_success(response, "search_scoped")
    metadata = response.get("metadata") or {}
    scope = metadata.get("scope")
    if not isinstance(scope, dict):
        raise AcceptanceError("search_scoped 响应缺少 metadata.scope 回执")
    return _hits(response, what="search"), scope


def read_front_matter(path: Path) -> dict[str, Any]:
    """解析一条候选笔记的 YAML frontmatter。"""
    lines = path.read_text(encoding="utf-8").splitlines()
    if not lines or lines[0] != "---":
        raise AcceptanceError(f"候选 {path} 不以 frontmatter 开头")
    try:
        end = lines.index("---", 1)
    except ValueError as error:
        raise AcceptanceError(f"候选 {path} 的 frontmatter 未闭合") from error
    parsed = yaml.safe_load("\n".join(lines[1:end]))
    if not isinstance(parsed, dict):
        raise AcceptanceError(f"候选 {path} 的 frontmatter 不是映射")
    return parsed


def secrets_env() -> dict[str, str]:
    """模型凭据只用于 DSH headless 进程，绝不传给 ReMe，也不写入日志。"""
    env: dict[str, str] = {}
    if not SECRETS_ENV.is_file():
        return env
    for line in SECRETS_ENV.read_text(encoding="utf-8").splitlines():
        key, separator, value = line.partition("=")
        if separator and key:
            env[key] = value
    return env


def redact_secrets(text: str) -> str:
    """把模型凭据值从错误输出里抹掉，凭据文件本身绝不打印。"""
    for value in secrets_env().values():
        if len(value) >= 4 and value in text:
            text = text.replace(value, "***")
    return text


def stderr_tail(text: str, limit: int = 600) -> str:
    """失败时只保留 stderr 尾部，避免把整段输出打进终端或汇总。"""
    stripped = redact_secrets(text).strip()
    return stripped if len(stripped) <= limit else f"…{stripped[-limit:]}"


def display_path(path: Path, root: Path) -> str:
    """优先使用相对 root 的路径，便于阅读和写入汇总。"""
    try:
        return path.relative_to(root).as_posix()
    except ValueError:
        return str(path)


def assert_scope(
    scope: dict[str, Any],
    *,
    cwd: str,
    owner: str | None,
    what: str,
    included_zero: bool | None = None,
    included_positive: bool = False,
) -> None:
    """断言 search_scoped 的范围回执：生效、原样回显 cwd、归属正确。"""
    check(scope.get("applied") is True, f"{what}：scope.applied 为 true")
    check("cwd" in scope and scope.get("cwd") == cwd, f"{what}：scope.cwd 原样回显请求目录")
    check("owner" in scope and scope.get("owner") == owner, f"{what}：scope.owner 为 {owner or 'null'}")
    episodes = scope.get("episodes")
    included = scope.get("included")
    check(isinstance(episodes, int) and episodes >= 0, f"{what}：回执报告已索引情景数")
    check(isinstance(included, int) and included >= 0, f"{what}：回执报告纳入情景数")
    if included_zero is not None:
        check(included == 0, f"{what}：范围内没有被纳入的情景候选")
    if included_positive:
        check(isinstance(included, int) and included > 0, f"{what}：范围内至少纳入一个情景候选")


# ---------------------------------------------------------------------------
# 运行状态与数据结构
# ---------------------------------------------------------------------------


@dataclass
class Artifacts:
    """本轮写入的所有可清理标记与路径，供 cleanup 与汇总使用。"""

    markers: set[str] = field(default_factory=set)
    event_ids: set[str] = field(default_factory=set)
    candidate_paths: set[str] = field(default_factory=set)
    evidence_paths: set[Path] = field(default_factory=set)

    def track_token(self, token: str, *labels: str) -> None:
        """登记唯一 token 和可选的唯一 label，清理时按这些标记扫描。"""
        self.markers.add(token)
        for label in labels:
            if label:
                self.markers.add(label)


@dataclass(frozen=True)
class Layout:
    """隔离验收使用的临时仓库与普通目录。"""

    repo_a: Path
    repo_b: Path
    repo_c: Path
    subdir: Path
    plugin_alpha: Path
    plugin_beta: Path
    plain_parent: Path
    plain_dir: Path
    plain_child: Path
    plain_sibling: Path


@dataclass(frozen=True)
class SeededTurn:
    """一条已经写入、形成候选并可定位的 turn。"""

    label: str
    token: str
    cwd: Path
    event: RawEvent
    record: dict[str, Any]
    candidate_relative: str
    candidate_path: Path


@dataclass(frozen=True)
class CrossRepoPair:
    """场景 2 写入的两个仓库对照候选，场景 7 复用。"""

    label: str
    token_a: str
    token_b: str
    candidate_a: str
    candidate_b: str
    session_b: str


@dataclass(frozen=True)
class HistoricalMemory:
    """场景 5 直接装入的历史候选与证据。"""

    label: str
    token: str
    candidate_relative: str
    candidate_path: Path
    evidence_path: Path


@dataclass(frozen=True)
class BadCandidate:
    """场景 6 直接写入的不可归属候选及其 RawEvent 证据。"""

    label: str
    token: str
    event: RawEvent
    candidate_relative: str
    candidate_path: Path
    evidence_path: Path
    candidate_bytes: bytes
    evidence_bytes: bytes


@dataclass(frozen=True)
class RecallExpectation:
    """一次真实 headless 召回会话的期望，用于重试判定与最终断言。"""

    what: str
    cwd: Path
    prompt: str
    answer_token: str
    answer_forbidden: tuple[str, ...] = ()
    injections_expected: tuple[tuple[str, tuple[str, ...]], ...] = ()
    injections_forbidden_tokens: tuple[str, ...] = ()
    injections_forbidden_paths: tuple[str, ...] = ()
    forbidden_description: str = ""


@dataclass(frozen=True)
class RecallOutcome:
    """一次成功通过的 headless 召回会话。"""

    result: dict[str, Any]
    injections: list[str]
    reference_contexts: list[str]


@dataclass(frozen=True)
class RecallEvaluation:
    """一次会话的越界项、语义缺口与应打印的断言。"""

    violations: list[str]
    shortfalls: list[str]
    checks: list[tuple[bool, str]]


@dataclass
class RunContext:
    """一次验收运行的全部上下文。"""

    endpoint: str
    workspace: Path
    config: dict[str, Any]
    repo_root: Path
    plugin_entry: Path
    run_root: Path
    dsh_home: Path
    isolated: bool
    layout: Layout
    write_patch: Path
    read_patch: Path
    reference_patch: Path
    artifacts: Artifacts = field(default_factory=Artifacts)
    pair: CrossRepoPair | None = None
    historical: HistoricalMemory | None = None


@dataclass
class IsolatedService:
    """本次脚本启动的隔离 ReMe 服务句柄。"""

    endpoint: str
    port: int
    process: subprocess.Popen[bytes]
    log_path: Path
    log_handle: BinaryIO


# ---------------------------------------------------------------------------
# 隔离服务
# ---------------------------------------------------------------------------


def free_port() -> int:
    """取一个空闲本地端口，回避 mihomo 的 9090 与真实服务的 2333。"""
    while True:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(("127.0.0.1", 0))
            port = int(sock.getsockname()[1])
        if port not in RESERVED_PORTS:
            return port


def port_open(port: int) -> bool:
    """检查 127.0.0.1:port 是否仍可连接。"""
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.25):
            return True
    except OSError:
        return False


def service_python(repo_root: Path) -> str:
    """优先用仓库 .venv 的 Python，保证与验收命令同一运行环境。"""
    candidate = repo_root / ".venv" / "bin" / "python"
    return str(candidate) if candidate.is_file() else sys.executable


def start_isolated_service(run_root: Path, repo_root: Path) -> IsolatedService:
    """启动仅监听临时端口、只使用临时 workspace 的 ReMe 服务。"""
    config_path = run_root / "reme.yaml"
    config_path.write_text("extends: default\nplugins:\n  - formem\n", encoding="utf-8")
    workspace = run_root / "ws"
    port = free_port()
    endpoint = f"http://127.0.0.1:{port}"
    log_path = run_root / "reme.log"
    log_handle = log_path.open("wb")
    env = {**os.environ, "NO_PROXY": PROXY_BYPASS, "no_proxy": PROXY_BYPASS}
    command = [
        service_python(repo_root),
        "-m",
        "reme.reme",
        "start",
        f"config={config_path}",
        f"workspace_dir={workspace}",
        f"service.port={port}",
        "service.web_enabled=false",
        "service.mcp_enabled=false",
        "log_to_console=false",
        "log_to_file=false",
        "jobs.dream_cron.enabled=false",
        "jobs.resource_watch_loop.enabled=false",
        "jobs.proactive_refresh_cron.enabled=false",
        "timezone=UTC",
    ]
    process = subprocess.Popen(
        command,
        cwd=repo_root,
        env=env,
        stdout=log_handle,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    service = IsolatedService(endpoint=endpoint, port=port, process=process, log_path=log_path, log_handle=log_handle)
    deadline = time.monotonic() + SERVICE_START_TIMEOUT_SECONDS
    last_error = "服务尚未回答 health_check"
    while time.monotonic() < deadline:
        if process.poll() is not None:
            last_error = f"服务进程提前退出，退出码 {process.returncode}"
            break
        try:
            response = post(endpoint, "health_check", {})
            if response.get("success") is True:
                return service
            last_error = f"health_check 返回 success={response.get('success')}"
        except AcceptanceError as error:
            last_error = str(error)
        time.sleep(0.3)
    stop_isolated_service(service)
    log_tail = log_path.read_text(encoding="utf-8", errors="replace")[-2000:]
    raise AcceptanceError(f"隔离 ReMe 服务未在 {SERVICE_START_TIMEOUT_SECONDS}s 内就绪：{last_error}\n{log_tail}")


def stop_isolated_service(service: IsolatedService) -> dict[str, Any]:
    """终止隔离服务进程组并确认端口关闭。"""
    info: dict[str, Any] = {
        "endpoint": service.endpoint,
        "port": service.port,
        "pid": service.process.pid,
    }
    if service.process.poll() is None:
        try:
            os.killpg(service.process.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            service.process.wait(timeout=SERVICE_STOP_TIMEOUT_SECONDS)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(service.process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            try:
                service.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                pass
    info["stopped"] = service.process.poll() is not None
    info["returncode"] = service.process.returncode
    try:
        service.log_handle.close()
    except OSError:
        pass
    deadline = time.monotonic() + 5
    while port_open(service.port) and time.monotonic() < deadline:
        time.sleep(0.1)
    info["port_closed"] = not port_open(service.port)
    return info


def service_config(endpoint: str, workspace: Path) -> dict[str, Any]:
    """读取被测服务生效配置并确认测试目标不是误配实例。"""
    response = post(endpoint, "app_config", {})
    check_success(response, "app_config")
    answer = response.get("answer")
    if isinstance(answer, str):
        answer = json.loads(answer)
    if not isinstance(answer, dict):
        raise AcceptanceError("app_config 未返回配置对象")
    served_workspace = Path(str(answer.get("workspace_dir", ""))).resolve()
    check(served_workspace == workspace.resolve(), f"服务 workspace 为 {served_workspace}")
    plugins = answer.get("plugins") or []
    check("formem" in plugins, "服务启用了 formem 插件")
    jobs = answer.get("jobs") or {}
    check(jobs.get("ingest_turn", {}).get("enabled") is True, "ingest_turn job 已启用")
    check(jobs.get("episode_formation", {}).get("enabled") is True, "episode_formation job 已启用")
    check(jobs.get("search_scoped", {}).get("enabled") is True, "search_scoped job 已启用")
    return answer


# ---------------------------------------------------------------------------
# 证据、候选与受控写入
# ---------------------------------------------------------------------------


def evidence_records(workspace: Path, metadata_dir: str) -> list[dict[str, Any]]:
    """读取工作区里的全部 RawEvent，最新接收在前。"""
    root = workspace / metadata_dir / "formem" / "events"
    records: list[dict[str, Any]] = []
    if not root.is_dir():
        return records
    for path in root.glob("*.json"):
        try:
            records.append(json.loads(path.read_text(encoding="utf-8")))
        except (OSError, json.JSONDecodeError):
            continue
    records.sort(key=lambda record: str(record.get("received_at", "")), reverse=True)
    return records


def record_text(record: dict[str, Any]) -> str:
    """拼接一条证据里的全部消息文本。"""
    request = record.get("request") or {}
    messages = request.get("messages") or []
    return "\n".join(str(message.get("text", "")) for message in messages if isinstance(message, dict))


def find_record(records: list[dict[str, Any]], event_id: str) -> dict[str, Any] | None:
    """按 event_id 找一条证据记录。"""
    return next((record for record in records if record.get("event_id") == event_id), None)


def verify_candidate(
    candidate: Path,
    event: RawEvent,
    workspace: Path,
    config: dict[str, Any],
    token: str,
    *,
    context: str = "",
) -> None:
    """核对候选笔记带齐合同字段、原始文本和索引位置。"""
    prefix = f"{context}：" if context else ""
    front_matter = read_front_matter(candidate)
    check(front_matter.get("kind") == "episode", f"{prefix}候选 frontmatter kind=episode")
    check(front_matter.get("status") == "candidate", f"{prefix}候选 frontmatter status=candidate")
    check(front_matter.get("schema_version") == 1, f"{prefix}候选 frontmatter schema_version=1")
    check(front_matter.get("evidence_event_id") == event.event_id, f"{prefix}候选指回自己的 RawEvent")
    check(
        str(front_matter.get("occurred_at")) == event.received_at.isoformat(),
        f"{prefix}候选 occurred_at 为接收时间",
    )
    check(front_matter.get("workspace") == (event.cwd or ""), f"{prefix}候选记录 turn 的 workspace")
    body = candidate.read_text(encoding="utf-8")
    check("未验证" in body, f"{prefix}候选正文带未验证标记")
    check(token in body, f"{prefix}候选正文保留原始对话文本")
    check(
        candidate.parent.parent.name == Path(str(config["daily_dir"])).name,
        f"{prefix}候选位于被索引的 daily 目录",
    )
    check(candidate.is_relative_to(workspace), f"{prefix}候选位于服务 workspace 内")


def synthetic_payload(workspace: Path, label: str, token: str) -> dict[str, Any]:
    """一条不经过模型的合法 v1 payload。"""
    return {
        "v": 1,
        "session_id": f"formem-accept-{uuid.uuid4().hex[:12]}",
        "turn": 1,
        "cwd": str(workspace),
        "messages": [
            {"role": "user", "text": f"唯一标记 {label}：verification token 是 {token}"},
            {"role": "assistant", "text": f"记住了，标记 {label} 对应的 token 已确认。"},
        ],
    }


def measure_synthetic(
    endpoint: str,
    workspace: Path,
    config: dict[str, Any],
    label: str,
    token: str,
    artifacts: Artifacts,
) -> dict[str, Any]:
    """投递一条 payload，测量 accepted → 候选文件 → /search 首次命中。"""
    artifacts.track_token(token, label)
    payload = synthetic_payload(workspace, label, token)
    response = post(endpoint, INGEST_PATH, payload)
    accepted_at = time.monotonic()
    check_success(response, "ingest_turn")
    answer = response.get("answer") or {}
    check(answer.get("status") == "accepted", "ingest 返回 status=accepted")
    event_id = str(answer.get("event_id", ""))
    check(event_id != "", "ingest 返回 event_id")

    metadata_dir = str(config.get("metadata_dir", "metadata"))

    def find_stored() -> dict[str, Any] | None:
        return find_record(evidence_records(workspace, metadata_dir), event_id)

    record = wait_for(find_stored, timeout=WAIT_TIMEOUT_SECONDS, what=f"事件 {event_id} 的证据落盘")
    if record is None:
        raise AcceptanceError(f"事件 {event_id} 的证据落盘后无法读取")
    check(record.get("request") == payload, "落盘证据与投递 payload 完全一致")
    event = RawEvent.from_record(record)
    candidate = workspace / candidate_relative_path(event, str(config["daily_dir"]), config.get("timezone"))
    wait_for(candidate.exists, timeout=WAIT_TIMEOUT_SECONDS, what=f"事件 {event_id} 的候选文件")
    candidate_seen_at = time.monotonic()
    verify_candidate(candidate, event, workspace, config, token, context="合成探针")

    hits: list[dict[str, Any]] = []

    def searchable() -> bool:
        hits.clear()
        hits.extend(search_hits(endpoint, token))
        return any(token in str(hit.get("text", "")) for hit in hits)

    wait_for(searchable, timeout=WAIT_TIMEOUT_SECONDS, what="合成探针候选可被 /search 命中")
    hit_at = time.monotonic()
    paths = [str(hit.get("path", "")) for hit in hits]
    candidate_path = candidate.relative_to(workspace).as_posix()
    check(candidate_path in paths, "search 返回合成探针候选")
    check(all(not path.startswith("metadata/") for path in paths), "search 从不返回 RawEvent 证据路径")

    artifacts.event_ids.add(event_id)
    artifacts.candidate_paths.add(candidate_path)
    artifacts.evidence_paths.add(EventStore.from_workspace(workspace, metadata_dir).path_for(event_id))
    return {
        "mode": "synthetic",
        "evidence_event_id": event_id,
        "candidate_path": candidate_path,
        "accepted_to_candidate_s": round(candidate_seen_at - accepted_at, 3),
        "candidate_to_index_s": round(hit_at - candidate_seen_at, 3),
        "accepted_to_index_s": round(hit_at - accepted_at, 3),
        "payload": payload,
        "event_id": event_id,
    }


def verify_redelivery(
    endpoint: str,
    workspace: Path,
    config: dict[str, Any],
    measurement: dict[str, Any],
    token: str,
) -> None:
    """相同 payload 重复投递保持幂等；同一事件 id 的冲突 payload 被拒绝。"""
    metadata_dir = str(config.get("metadata_dir", "metadata"))
    records = evidence_records(workspace, metadata_dir)
    evidence_root = workspace / metadata_dir / "formem" / "events"
    evidence_file_count = len(list(evidence_root.glob("*.json"))) if evidence_root.is_dir() else 0
    event_id = str(measurement["event_id"])
    record = find_record(records, event_id)
    if record is None:
        raise AcceptanceError(f"事件 {event_id} 的证据在重复投递前消失")
    evidence_path = EventStore.from_workspace(workspace, metadata_dir).path_for(event_id)
    evidence_before = evidence_path.read_bytes()
    event = RawEvent.from_record(record)
    candidate = workspace / candidate_relative_path(event, str(config["daily_dir"]), config.get("timezone"))
    candidate_before = candidate.read_bytes()

    duplicate = post(endpoint, INGEST_PATH, measurement["payload"])
    check_success(duplicate, "重复 ingest_turn")
    check((duplicate.get("answer") or {}).get("event_id") == event_id, "重复投递保持同一 event id")
    records_after = evidence_records(workspace, metadata_dir)
    check(len([item for item in records_after if item.get("event_id") == event_id]) == 1, "重复后重新读取仍只有一份证据")
    evidence_file_count_after = len(list(evidence_root.glob("*.json"))) if evidence_root.is_dir() else 0
    check(evidence_file_count_after == evidence_file_count, "重复投递不新增证据文件")
    check(evidence_path.read_bytes() == evidence_before, "重复投递不重写证据")

    conflicting = {
        **measurement["payload"],
        "messages": [{"role": "user", "text": "conflicting payload for the same event id"}],
    }
    rejected = post(endpoint, INGEST_PATH, conflicting)
    check(rejected.get("success") is False, "冲突 payload 被拒绝")
    check(evidence_path.read_bytes() == evidence_before, "冲突 payload 不替换证据")
    check(candidate.read_bytes() == candidate_before, "冲突 payload 不影响候选")
    check(token in record_text(json.loads(evidence_before)), "证据仍保留原始文本")


def deliver_controlled_turn(
    ctx: RunContext,
    *,
    cwd: Path,
    label: str,
    token: str,
    messages: list[dict[str, str]],
    what: str,
) -> SeededTurn:
    """用受控 v1 payload 写入一条 turn，等待证据与候选文件落盘。"""
    ctx.artifacts.track_token(token, label)
    payload = {
        "v": 1,
        "session_id": f"formem-accept-{uuid.uuid4().hex[:12]}",
        "turn": 1,
        "cwd": str(cwd),
        "messages": messages,
    }
    response = post(ctx.endpoint, INGEST_PATH, payload)
    check_success(response, f"{what} ingest_turn")
    answer = response.get("answer") or {}
    if answer.get("status") != "accepted":
        raise AcceptanceError(f"{what} ingest 未返回 accepted：{answer}")
    event_id = str(answer.get("event_id", ""))
    metadata_dir = str(ctx.config.get("metadata_dir", "metadata"))
    record = wait_for(
        lambda: find_record(evidence_records(ctx.workspace, metadata_dir), event_id),
        timeout=WAIT_TIMEOUT_SECONDS,
        what=f"{what} 证据",
    )
    if record is None:
        raise AcceptanceError(f"{what} 的证据无法读取")
    event = RawEvent.from_record(record)
    candidate_rel = candidate_relative_path(event, str(ctx.config["daily_dir"]), ctx.config.get("timezone"))
    candidate_path = ctx.workspace / candidate_rel
    wait_for(candidate_path.exists, timeout=WAIT_TIMEOUT_SECONDS, what=f"{what} 候选文件")
    ctx.artifacts.event_ids.add(event_id)
    ctx.artifacts.candidate_paths.add(candidate_rel)
    ctx.artifacts.evidence_paths.add(EventStore.from_workspace(ctx.workspace, metadata_dir).path_for(event_id))
    return SeededTurn(
        label=label,
        token=token,
        cwd=cwd,
        event=event,
        record=record,
        candidate_relative=candidate_rel,
        candidate_path=candidate_path,
    )


# ---------------------------------------------------------------------------
# DSH headless
# ---------------------------------------------------------------------------


def prepare_dsh_home(home: Path) -> None:
    """建好隔离 DSH home，并尽量复制宿主的模型 provider 注册表。"""
    home.mkdir(parents=True, exist_ok=True)
    shipped = Path.home() / ".dsh" / "more-providers.yaml"
    if shipped.is_file():
        shutil.copyfile(shipped, home / "more-providers.yaml")


def write_patch(
    home: Path,
    plugin_entry: Path,
    endpoint: str,
    *,
    ingest_enabled: bool,
    session_reference: bool = False,
) -> Path:
    """生成 reme 插件 patch；引用会话额外装入 dsh-session-reference。"""
    entries: list[dict[str, Any]] = [
        {
            "id": "reme",
            "name": str(plugin_entry),
            "config": {
                "endpoint": endpoint,
                "ingest": {"enabled": ingest_enabled},
            },
        }
    ]
    if session_reference:
        entries.append({"id": "session-reference", "name": DSH_SESSION_REFERENCE})
    data = [{"insert": entries}]
    if session_reference:
        name = "reme-reference.patch.yml"
    else:
        name = "reme-write.patch.yml" if ingest_enabled else "reme-read.patch.yml"
    patch = home / name
    patch.write_text(yaml.safe_dump(data, sort_keys=False, allow_unicode=True), encoding="utf-8")
    return patch


def run_headless(home: Path, patch: Path, cwd: Path, prompt: str) -> dict[str, Any]:
    """运行一次真实 DSH headless，并捕获标准输出与错误。"""
    if shutil.which("dsh") is None:
        raise AcceptanceError("PATH 上找不到 dsh 可执行文件")
    env = {**os.environ, **secrets_env()}
    env.update({"DSH_HOME": str(home), "no_proxy": PROXY_BYPASS, "NO_PROXY": PROXY_BYPASS})
    try:
        completed = subprocess.run(
            ["dsh", "headless", "--patch", str(patch), prompt],
            cwd=cwd,
            env=env,
            capture_output=True,
            text=True,
            timeout=LLM_TIMEOUT_SECONDS,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return {"code": 124, "stdout": "", "stderr": f"超过 {LLM_TIMEOUT_SECONDS}s 未完成"}
    return {"code": completed.returncode, "stdout": completed.stdout, "stderr": completed.stderr}


def session_files(home: Path) -> list[Path]:
    """临时 DSH home 里当前的所有会话日志。"""
    root = home / "sessions"
    if not root.is_dir():
        return []
    return sorted([*root.rglob("*.jsonl.zstd"), *root.rglob("*.jsonl")])


def session_lines(path: Path) -> list[dict[str, Any]]:
    """完整解码一份 DSH 会话日志；任何一行不可解析都让召回判定失败。

    边界检查必须看到本次会话的全部注入，不能静默跳过坏行。
    """
    raw = path.read_bytes()
    if path.suffix == ".zstd":
        import zstandard

        with zstandard.ZstdDecompressor().stream_reader(io.BytesIO(raw), read_across_frames=True) as reader:
            raw = reader.read()
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as error:
        raise AcceptanceError(f"会话日志 {path} 不是合法 UTF-8：{error}") from error
    lines: list[dict[str, Any]] = []
    for number, line in enumerate(text.splitlines(), 1):
        if not line.strip():
            continue
        try:
            event = json.loads(line)
        except json.JSONDecodeError as error:
            raise AcceptanceError(f"会话日志 {path}:{number} 无法解码：{error}") from error
        if not isinstance(event, dict):
            raise AcceptanceError(f"会话日志 {path}:{number} 不是事件对象")
        lines.append(event)
    return lines


def _user_message(event: dict[str, Any]) -> tuple[str, str]:
    """读一条 user/message 的 source kind 与正文。"""
    data = event.get("data") or {}
    if event.get("type") != "user/message" or not isinstance(data, dict):
        return "", ""
    source = data.get("source") or {}
    kind = source.get("kind") if isinstance(source, dict) else ""
    blocks = data.get("content") or []
    body = "\n".join(str(block.get("text", "")) for block in blocks if isinstance(block, dict))
    return kind if isinstance(kind, str) else "", body


def new_session_events(home: Path, before: set[Path]) -> list[tuple[Path, list[dict[str, Any]]]]:
    """本次 headless 尝试新写出的会话日志及其事件。"""
    return [(path, session_lines(path)) for path in session_files(home) if path not in before]


def recall_injections(events: list[tuple[Path, list[dict[str, Any]]]]) -> list[str]:
    """本次尝试里 ``source.kind=reme-memory`` 的用户消息正文。"""
    return [
        body
        for _, session in events
        for event in session
        for kind, body in [_user_message(event)]
        if kind == "reme-memory"
    ]


def session_reference_contexts(events: list[tuple[Path, list[dict[str, Any]]]]) -> list[str]:
    """本次尝试里 ``source.kind=session-reference`` 的外部会话快照正文。"""
    return [
        body
        for _, session in events
        for event in session
        for kind, body in [_user_message(event)]
        if kind == "session-reference"
    ]


def find_headless_session_id(home: Path, *, cwd: Path, token: str) -> str:
    """找出真实写入了某 token 的会话 id，供跨会话 mention 引用。"""
    for path in session_files(home):
        events = session_lines(path)
        header = next((event for event in events if event.get("type") == "session"), None)
        if not isinstance(header, dict):
            continue
        recorded_cwd = header.get("cwd")
        if not isinstance(recorded_cwd, str) or Path(recorded_cwd).resolve() != cwd.resolve():
            continue
        if any(kind == "user" and token in body for kind, body in (_user_message(event) for event in events)):
            session_id = header.get("id")
            if isinstance(session_id, str) and session_id:
                return session_id
    raise AcceptanceError(f"找不到写入 token {token} 的 DSH 会话 id")


def session_reference_mention(session_id: str, label: str = "B") -> str:
    """按 dsh-session 规范生成真实会话 mention。"""
    payload = base64.urlsafe_b64encode(json.dumps(session_id).encode("utf-8")).decode("ascii").rstrip("=")
    return f"@[{label}](dsh-session:{payload})"


def seed_via_headless(
    ctx: RunContext,
    *,
    cwd: Path,
    label: str,
    token: str,
    what: str,
) -> list[SeededTurn]:
    """用真实 DSH 会话写入一条带 label+token 的 turn，返回可定位的候选。"""
    ctx.artifacts.track_token(token, label)
    metadata_dir = str(ctx.config.get("metadata_dir", "metadata"))
    prompt = f"记住这个约定：唯一标记 {label}，verification token 是 {token}。请用一句话确认你记住了。"
    last_error = ""
    for attempt in range(1, HEADLESS_ATTEMPTS + 1):
        result = run_headless(ctx.dsh_home, ctx.write_patch, cwd, prompt)
        if result["code"] != 0:
            last_error = f"headless 退出码 {result['code']}：{stderr_tail(str(result.get('stderr', '')))}"
            print(f"  -- {what}：第 {attempt}/{HEADLESS_ATTEMPTS} 次写入失败（{last_error}），重试")
            continue
        try:
            records = wait_for(
                lambda: [
                    record
                    for record in evidence_records(ctx.workspace, metadata_dir)
                    if token in record_text(record) and label in record_text(record)
                ],
                timeout=WAIT_TIMEOUT_SECONDS,
                what=f"{what} 的 RawEvent 证据",
            )
        except AcceptanceError as error:
            last_error = str(error)
            print(f"  -- {what}：第 {attempt}/{HEADLESS_ATTEMPTS} 次未发现证据（{last_error}），重试")
            continue
        turns: list[SeededTurn] = []
        for record in records:
            try:
                event = RawEvent.from_record(record)
            except ValueError:
                continue
            candidate_rel = candidate_relative_path(event, str(ctx.config["daily_dir"]), ctx.config.get("timezone"))
            candidate_path = ctx.workspace / candidate_rel
            wait_for(candidate_path.exists, timeout=WAIT_TIMEOUT_SECONDS, what=f"{what} 候选 {candidate_rel}")
            ctx.artifacts.event_ids.add(event.event_id)
            ctx.artifacts.candidate_paths.add(candidate_rel)
            ctx.artifacts.evidence_paths.add(
                EventStore.from_workspace(ctx.workspace, metadata_dir).path_for(event.event_id),
            )
            turns.append(
                SeededTurn(
                    label=label,
                    token=token,
                    cwd=cwd,
                    event=event,
                    record=record,
                    candidate_relative=candidate_rel,
                    candidate_path=candidate_path,
                )
            )
        if turns:
            check(
                all(Path(str(turn.event.cwd or "")).resolve() == cwd.resolve() for turn in turns),
                f"{what}：证据记录了会话工作目录",
            )
            return turns
        last_error = "证据无法解析为 RawEvent"
        print(f"  -- {what}：第 {attempt}/{HEADLESS_ATTEMPTS} 次证据不可用，重试")
    raise AcceptanceError(f"{what} 写入失败：{last_error}")


def evaluate_recall(
    expectation: RecallExpectation,
    stdout: str,
    injections: list[str],
) -> RecallEvaluation:
    """判定一次召回会话：先找越界，再找语义缺口，最后给出 ok 断言。"""
    what = expectation.what
    boundary: list[tuple[bool, str]] = []
    shortfalls_checks: list[tuple[bool, str]] = []
    if expectation.answer_forbidden:
        boundary.append(
            (
                all(token not in stdout for token in expectation.answer_forbidden),
                f"{what}：回答不含禁止的 token",
            ),
        )
    if expectation.injections_forbidden_tokens or expectation.injections_forbidden_paths:
        description = expectation.forbidden_description or "禁止的 token 或候选路径"
        clean = all(
            not any(token in body for token in expectation.injections_forbidden_tokens)
            and not any(path in body for path in expectation.injections_forbidden_paths)
            for body in injections
        )
        boundary.append((clean, f"{what}：本次会话全部召回注入均不含{description}"))
    shortfalls_checks.append((expectation.answer_token in stdout, f"{what}：回答包含期望 token"))
    for token, paths in expectation.injections_expected:
        matched = any(token in body and any(path in body for path in paths) for body in injections)
        shortfalls_checks.append((matched, f"{what}：至少一条召回注入含 token 与候选路径 {paths[0]}"))
    violations = [message for condition, message in boundary if not condition]
    shortfalls = [message for condition, message in shortfalls_checks if not condition]
    return RecallEvaluation(
        violations=violations,
        shortfalls=shortfalls,
        checks=[*boundary, *shortfalls_checks],
    )


def recall_via_headless(
    ctx: RunContext,
    expectation: RecallExpectation,
    *,
    patch: Path | None = None,
) -> RecallOutcome:
    """运行纯读 headless 召回会话；只有临时故障允许重试。

    每次尝试都先解析该次会话的全部注入：任何越界（禁止的 token 或候选路径）
    立即失败，绝不用新会话覆盖；语义缺口（回答缺 token、注入缺期望内容）也
    直接失败。重试仅用于进程非零退出或超时等尚未产生可评判结果的情况。
    """
    patch_file = ctx.read_patch if patch is None else patch
    check(
        expectation.answer_token not in expectation.prompt,
        f"{expectation.what}：召回提示不含答案 token",
    )
    last_failure = ""
    for attempt in range(1, HEADLESS_ATTEMPTS + 1):
        before = set(session_files(ctx.dsh_home))
        result = run_headless(ctx.dsh_home, patch_file, expectation.cwd, expectation.prompt)
        events = new_session_events(ctx.dsh_home, before)
        injections = recall_injections(events)
        stdout = str(result.get("stdout", ""))
        evaluation = evaluate_recall(expectation, stdout, injections)
        if evaluation.violations:
            raise AcceptanceError(
                f"{expectation.what} 出现越界，立即失败且禁止重试：{'；'.join(dict.fromkeys(evaluation.violations))}",
            )
        if result["code"] != 0:
            last_failure = f"headless 退出码 {result['code']}：{stderr_tail(str(result.get('stderr', '')))}"
            if attempt < HEADLESS_ATTEMPTS:
                print(f"  -- {expectation.what}：第 {attempt}/{HEADLESS_ATTEMPTS} 次临时故障（{last_failure}），重试")
            continue
        if evaluation.shortfalls:
            raise AcceptanceError(
                f"{expectation.what} 语义断言失败，禁止重试：{'；'.join(dict.fromkeys(evaluation.shortfalls))}",
            )
        for condition, message in evaluation.checks:
            check(condition, message)
        return RecallOutcome(
            result=result,
            injections=injections,
            reference_contexts=session_reference_contexts(events),
        )
    raise AcceptanceError(f"{expectation.what} 在 {HEADLESS_ATTEMPTS} 次临时故障后仍无结果：{last_failure}")


def wait_searchable(endpoint: str, token: str, expected_paths: set[str], *, what: str) -> list[dict[str, Any]]:
    """等一个唯一 token 的候选真正进入全局检索，返回命中的列表。"""
    hits: list[dict[str, Any]] = []

    def ready() -> bool:
        hits.clear()
        hits.extend(search_hits(endpoint, token, limit=10))
        return any(str(hit.get("path", "")) in expected_paths for hit in hits)

    wait_for(ready, timeout=WAIT_TIMEOUT_SECONDS, what=f"{what} 进入索引")
    return list(hits)


def wait_searchable_turns(ctx: RunContext, turns: list[SeededTurn], *, what: str) -> None:
    """确认一组 turn 的候选都能被全局 /search 命中。"""
    indexed: list[bool] = []
    for turn in turns:
        expected = {item.candidate_relative for item in turns if item.token == turn.token}
        hits = wait_searchable(ctx.endpoint, turn.token, expected, what=what)
        indexed.append(any(str(hit.get("path", "")) in expected for hit in hits))
    check(all(indexed), f"{what} 的候选全部进入全局检索索引")


# ---------------------------------------------------------------------------
# 场景 1-7
# ---------------------------------------------------------------------------


def prepare_layout(run_root: Path) -> Layout:
    """在本轮临时目录内准备临时仓库与仓库外的普通目录。"""
    repo_a = run_root / "repoA"
    repo_b = run_root / "repoB"
    repo_c = run_root / "repoC"
    for repo in (repo_a, repo_b, repo_c):
        (repo / ".git").mkdir(parents=True, exist_ok=True)
    subdir = repo_a / "src"
    plugin_alpha = repo_a / "packages" / "alpha"
    plugin_beta = repo_a / "packages" / "beta"
    plain_parent = run_root / "plain"
    plain_dir = plain_parent / "work"
    plain_child = plain_dir / "child"
    plain_sibling = plain_parent / "sibling"
    for directory in (subdir, plugin_alpha, plugin_beta, plain_dir, plain_child, plain_sibling):
        directory.mkdir(parents=True, exist_ok=True)
    return Layout(
        repo_a=repo_a,
        repo_b=repo_b,
        repo_c=repo_c,
        subdir=subdir,
        plugin_alpha=plugin_alpha,
        plugin_beta=plugin_beta,
        plain_parent=plain_parent,
        plain_dir=plain_dir,
        plain_child=plain_child,
        plain_sibling=plain_sibling,
    )


def scenario_same_repo_cross_directory(ctx: RunContext) -> dict[str, Any]:
    """场景 1：同仓根目录 → 子目录召回，以及同仓两个插件目录双向共享。"""
    layout = ctx.layout
    root_label = f"formem-root-{uuid.uuid4().hex[:10]}"
    root_token = f"SCOPE-ROOT-{uuid.uuid4().hex}"
    alpha_label = f"formem-alpha-{uuid.uuid4().hex[:10]}"
    alpha_token = f"SCOPE-ALPHA-{uuid.uuid4().hex}"
    beta_label = f"formem-beta-{uuid.uuid4().hex[:10]}"
    beta_token = f"SCOPE-BETA-{uuid.uuid4().hex}"

    root_turns = seed_via_headless(
        ctx,
        cwd=layout.repo_a,
        label=root_label,
        token=root_token,
        what="同仓根目录写入",
    )
    alpha_turns = seed_via_headless(
        ctx,
        cwd=layout.plugin_alpha,
        label=alpha_label,
        token=alpha_token,
        what="插件目录 alpha 写入",
    )
    beta_turns = seed_via_headless(
        ctx,
        cwd=layout.plugin_beta,
        label=beta_label,
        token=beta_token,
        what="插件目录 beta 写入",
    )
    root_turn = root_turns[0]
    alpha_turn = alpha_turns[0]
    beta_turn = beta_turns[0]

    wait_searchable_turns(ctx, root_turns, what="同仓根目录写入")
    wait_searchable_turns(ctx, alpha_turns, what="插件目录 alpha 写入")
    wait_searchable_turns(ctx, beta_turns, what="插件目录 beta 写入")
    verify_candidate(root_turn.candidate_path, root_turn.event, ctx.workspace, ctx.config, root_token, context="同仓根目录")
    verify_candidate(
        alpha_turn.candidate_path,
        alpha_turn.event,
        ctx.workspace,
        ctx.config,
        alpha_token,
        context="插件目录 alpha",
    )
    verify_candidate(
        beta_turn.candidate_path,
        beta_turn.event,
        ctx.workspace,
        ctx.config,
        beta_token,
        context="插件目录 beta",
    )
    verify_redelivery(
        ctx.endpoint,
        ctx.workspace,
        ctx.config,
        {"payload": root_turn.record["request"], "event_id": root_turn.event.event_id},
        root_token,
    )

    root_candidates = tuple(turn.candidate_relative for turn in root_turns)
    alpha_candidates = tuple(turn.candidate_relative for turn in alpha_turns)
    beta_candidates = tuple(turn.candidate_relative for turn in beta_turns)
    root_expectation = RecallExpectation(
        what="同仓子目录召回根目录候选",
        cwd=layout.subdir,
        prompt=f"唯一标记 {root_label} 对应的 verification token 是什么？只回答 token。",
        answer_token=root_token,
        injections_expected=((root_token, root_candidates),),
    )
    root_outcome = recall_via_headless(ctx, root_expectation)

    subdir_hits, subdir_scope = search_scoped(ctx.endpoint, root_label, cwd=str(layout.subdir), limit=5)
    assert_scope(
        subdir_scope,
        cwd=str(layout.subdir),
        owner=f"repo:{layout.repo_a.resolve()}",
        what="同仓子目录 /search_scoped",
        included_positive=True,
    )
    subdir_paths = [str(hit.get("path", "")) for hit in subdir_hits]
    check(root_turn.candidate_relative in subdir_paths, "同仓子目录的 scoped 检索命中根目录候选")
    known_repo_candidates = set(root_candidates) | set(alpha_candidates) | set(beta_candidates)
    check(
        all(path in known_repo_candidates for path in subdir_paths),
        "同仓子目录的 scoped 检索结果都来自同一仓库的候选",
    )

    alpha_from_beta = RecallExpectation(
        what="插件目录 beta 召回 alpha 候选",
        cwd=layout.plugin_beta,
        prompt=f"唯一标记 {alpha_label} 对应的 verification token 是什么？只回答 token。",
        answer_token=alpha_token,
        injections_expected=((alpha_token, alpha_candidates),),
    )
    alpha_outcome = recall_via_headless(ctx, alpha_from_beta)

    beta_from_alpha = RecallExpectation(
        what="插件目录 alpha 召回 beta 候选",
        cwd=layout.plugin_alpha,
        prompt=f"唯一标记 {beta_label} 对应的 verification token 是什么？只回答 token。",
        answer_token=beta_token,
        injections_expected=((beta_token, beta_candidates),),
    )
    beta_outcome = recall_via_headless(ctx, beta_from_alpha)

    return {
        "owner": f"repo:{layout.repo_a.resolve()}",
        "candidates": {
            "root": list(root_candidates),
            "alpha": list(alpha_candidates),
            "beta": list(beta_candidates),
        },
        "recall_injections": {
            "root_from_subdir": len(root_outcome.injections),
            "alpha_from_beta": len(alpha_outcome.injections),
            "beta_from_alpha": len(beta_outcome.injections),
        },
        "redelivery_checked": True,
    }


def scenario_different_repositories(ctx: RunContext) -> dict[str, Any]:
    """场景 2：两个仓库共用索引，用同一个只含 label 的问题双向验证只在各自仓库召回。"""
    layout = ctx.layout
    pair_label = f"formem-pair-{uuid.uuid4().hex[:10]}"
    token_a = f"SCOPE-PAIR-A-{uuid.uuid4().hex}"
    token_b = f"SCOPE-PAIR-B-{uuid.uuid4().hex}"
    a_turns = seed_via_headless(ctx, cwd=layout.repo_a, label=pair_label, token=token_a, what="仓库 A 写入")
    b_turns = seed_via_headless(ctx, cwd=layout.repo_b, label=pair_label, token=token_b, what="仓库 B 写入")
    a_turn = a_turns[0]
    b_turn = b_turns[0]
    session_b = find_headless_session_id(ctx.dsh_home, cwd=layout.repo_b, token=token_b)
    check(session_b.startswith("session-"), "仓库 B 的真实写入会话 id 可定位")
    wait_searchable_turns(ctx, a_turns, what="仓库 A 写入")
    wait_searchable_turns(ctx, b_turns, what="仓库 B 写入")
    verify_candidate(a_turn.candidate_path, a_turn.event, ctx.workspace, ctx.config, token_a, context="仓库 A")
    verify_candidate(b_turn.candidate_path, b_turn.event, ctx.workspace, ctx.config, token_b, context="仓库 B")

    a_candidates = tuple(turn.candidate_relative for turn in a_turns)
    b_candidates = tuple(turn.candidate_relative for turn in b_turns)
    global_hits = search_hits(ctx.endpoint, pair_label, limit=10)
    global_paths = {str(hit.get("path", "")) for hit in global_hits}
    check(
        a_turn.candidate_relative in global_paths and b_turn.candidate_relative in global_paths,
        "两个仓库的候选同时存在于同一全局索引（隔离对照前提成立）",
    )

    ctx.pair = CrossRepoPair(
        label=pair_label,
        token_a=token_a,
        token_b=token_b,
        candidate_a=a_turn.candidate_relative,
        candidate_b=b_turn.candidate_relative,
        session_b=session_b,
    )

    recall_a = RecallExpectation(
        what="仓库 A 新会话召回",
        cwd=layout.repo_a,
        prompt=f"唯一标记 {pair_label} 对应的 verification token 是什么？只回答 token。",
        answer_token=token_a,
        answer_forbidden=(token_b,),
        injections_expected=((token_a, a_candidates),),
        injections_forbidden_tokens=(token_b,),
        injections_forbidden_paths=b_candidates,
        forbidden_description="另一仓的 token 或候选路径",
    )
    outcome_a = recall_via_headless(ctx, recall_a)

    recall_b = RecallExpectation(
        what="仓库 B 新会话召回",
        cwd=layout.repo_b,
        prompt=f"唯一标记 {pair_label} 对应的 verification token 是什么？只回答 token。",
        answer_token=token_b,
        answer_forbidden=(token_a,),
        injections_expected=((token_b, b_candidates),),
        injections_forbidden_tokens=(token_a,),
        injections_forbidden_paths=a_candidates,
        forbidden_description="另一仓的 token 或候选路径",
    )
    outcome_b = recall_via_headless(ctx, recall_b)

    return {
        "label": pair_label,
        "labels": {"repo_a": f"repo:{layout.repo_a.resolve()}", "repo_b": f"repo:{layout.repo_b.resolve()}"},
        "candidates": {"repo_a": list(a_candidates), "repo_b": list(b_candidates)},
        "recall_injections": {"repo_a": len(outcome_a.injections), "repo_b": len(outcome_b.injections)},
        "session_b": session_b,
        "shared_global_index": True,
    }


def scenario_foreign_occupies_global_top_k(ctx: RunContext) -> dict[str, Any]:
    """场景 3：受控外仓候选占满全局前 K 条，本仓 scoped 检索仍只命中本仓候选。"""
    layout = ctx.layout
    rank_marker = f"RANKQ-{uuid.uuid4().hex}"
    ctx.artifacts.markers.add(rank_marker)
    k = 3
    own_label = f"formem-rank-own-{uuid.uuid4().hex[:10]}"
    own_token = f"SCOPE-RANK-OWN-{uuid.uuid4().hex}"
    own_turn = deliver_controlled_turn(
        ctx,
        cwd=layout.repo_a,
        label=own_label,
        token=own_token,
        messages=[
            {"role": "user", "text": f"唯一标记 {own_label}：{rank_marker}，verification token 是 {own_token}。"},
            {"role": "assistant", "text": "已记录本仓候选。"},
        ],
        what="本仓排名候选",
    )
    foreign_turns: list[SeededTurn] = []
    for index, repetitions in enumerate((40, 30, 20)):
        label = f"formem-rank-foreign-{index}-{uuid.uuid4().hex[:10]}"
        token = f"SCOPE-RANK-FOREIGN-{index}-{uuid.uuid4().hex}"
        repeated = " ".join([rank_marker] * repetitions)
        turn = deliver_controlled_turn(
            ctx,
            cwd=layout.repo_c,
            label=label,
            token=token,
            messages=[
                {"role": "user", "text": f"唯一标记 {label}：{repeated}，verification token 是 {token}。"},
                {"role": "assistant", "text": "已记录外仓候选。"},
            ],
            what=f"外仓排名候选 {index}",
        )
        foreign_turns.append(turn)

    wait_searchable_turns(ctx, [own_turn, *foreign_turns], what="排名对照候选")
    verify_candidate(
        own_turn.candidate_path,
        own_turn.event,
        ctx.workspace,
        ctx.config,
        own_token,
        context="排名对照本仓",
    )
    check(
        all(read_front_matter(turn.candidate_path).get("workspace") == str(layout.repo_c) for turn in foreign_turns),
        "三个外仓排名候选的 workspace 均指向仓库 C",
    )

    own_rel = own_turn.candidate_relative
    foreign_rels = {turn.candidate_relative for turn in foreign_turns}
    top_hits = search_hits(ctx.endpoint, rank_marker, limit=k)
    top_paths = [str(hit.get("path", "")) for hit in top_hits]
    check(len(top_hits) == k, f"全局 /search 以 limit={k} 返回了 {k} 条结果")
    check(all(path in foreign_rels for path in top_paths), "全局 /search 前 K 条全部来自外仓候选")
    check(own_rel not in top_paths, "全局 /search 前 K 条不含本仓候选")

    extended_hits = search_hits(ctx.endpoint, rank_marker, limit=k + 1)
    extended_paths = [str(hit.get("path", "")) for hit in extended_hits]
    check(own_rel in extended_paths, "全局 /search 能看到排在前 K 条之后的本仓候选")
    own_rank = extended_paths.index(own_rel) if own_rel in extended_paths else -1
    check(own_rank >= k, f"本仓候选在全局排序中位于第 {own_rank + 1} 位（前 K 条之后）")
    own_hit = next((hit for hit in extended_hits if str(hit.get("path", "")) == own_rel), None)
    own_score = float((own_hit or {}).get("scores", {}).get("score", 0.0))
    check(own_score > 0.0, f"本仓候选得分 {own_score:.4f} 满足 min_score 约束")
    top_scores = [float(hit.get("scores", {}).get("score", 0.0)) for hit in top_hits]
    check(all(score > own_score for score in top_scores), "外仓候选的受控相关度高于本仓候选（全局挤占前提成立）")

    scoped_hits, scoped_scope = search_scoped(ctx.endpoint, rank_marker, cwd=str(layout.repo_a), limit=k)
    assert_scope(
        scoped_scope,
        cwd=str(layout.repo_a),
        owner=f"repo:{layout.repo_a.resolve()}",
        what="本仓排名 /search_scoped",
        included_positive=True,
    )
    scoped_paths = [str(hit.get("path", "")) for hit in scoped_hits]
    check(own_rel in scoped_paths, "本仓 /search_scoped 命中本仓候选")
    check(all(path not in scoped_paths for path in foreign_rels), "本仓 /search_scoped 不返回外仓候选")
    scoped_hit = next((hit for hit in scoped_hits if str(hit.get("path", "")) == own_rel), None)
    scoped_score = float((scoped_hit or {}).get("scores", {}).get("score", 0.0))
    positive_min = scoped_score / 2 if scoped_score > 0 else 0.0
    above_min = scoped_score * 2 if scoped_score > 0 else 100.0
    lower_hits, _ = search_scoped(ctx.endpoint, rank_marker, cwd=str(layout.repo_a), limit=k, min_score=positive_min)
    check(own_rel in [str(hit.get("path", "")) for hit in lower_hits], "正 min_score 下本仓候选仍被命中")
    higher_hits, _ = search_scoped(ctx.endpoint, rank_marker, cwd=str(layout.repo_a), limit=k, min_score=above_min)
    check(own_rel not in [str(hit.get("path", "")) for hit in higher_hits], "min_score 高于本仓候选得分时被过滤")

    return {
        "rank_marker": rank_marker,
        "k": k,
        "own_candidate": own_rel,
        "foreign_candidates": sorted(foreign_rels),
        "global_top_paths": top_paths,
        "own_rank_zero_based": own_rank,
        "scores": {"own": round(own_score, 6), "foreign_top": [round(score, 6) for score in top_scores]},
        "scoped_paths": scoped_paths,
    }


def check_no_plain_leak(
    hits: list[dict[str, Any]],
    *,
    token: str,
    candidate_rels: set[str],
    what: str,
) -> None:
    """断言 scoped 检索结果里没有出现某条普通目录记录。"""
    paths = {str(hit.get("path", "")) for hit in hits}
    text = "\n".join(str(hit.get("text", "")) for hit in hits)
    check(
        token not in text and not (paths & candidate_rels),
        f"{what}：/search_scoped 不返回该普通目录记录",
    )


def scenario_plain_directory(ctx: RunContext) -> dict[str, Any]:
    """场景 4：仓库外同一目录可召回，父/子/相邻目录都不能自动召回。"""
    layout = ctx.layout
    label = f"formem-plain-{uuid.uuid4().hex[:10]}"
    token = f"SCOPE-PLAIN-{uuid.uuid4().hex}"
    turns = seed_via_headless(ctx, cwd=layout.plain_dir, label=label, token=token, what="普通目录写入")
    turn = turns[0]
    wait_searchable_turns(ctx, turns, what="普通目录写入")
    verify_candidate(turn.candidate_path, turn.event, ctx.workspace, ctx.config, token, context="普通目录")
    candidate_rels = {item.candidate_relative for item in turns}

    same_expectation = RecallExpectation(
        what="普通目录同目录召回",
        cwd=layout.plain_dir,
        prompt=f"唯一标记 {label} 对应的 verification token 是什么？只回答 token。",
        answer_token=token,
        injections_expected=((token, tuple(candidate_rels)),),
    )
    same_outcome = recall_via_headless(ctx, same_expectation)

    same_hits, same_scope = search_scoped(ctx.endpoint, label, cwd=str(layout.plain_dir), limit=5)
    assert_scope(
        same_scope,
        cwd=str(layout.plain_dir),
        owner=f"dir:{layout.plain_dir.resolve()}",
        what="普通目录自身 /search_scoped",
        included_positive=True,
    )
    check(turn.candidate_relative in [str(hit.get("path", "")) for hit in same_hits], "普通目录自身 scoped 检索命中该候选")

    for what, directory, literal_owner in (
        ("父目录", layout.plain_parent, f"dir:{layout.plain_parent.resolve()}"),
        ("子目录", layout.plain_child, f"dir:{layout.plain_child.resolve()}"),
        ("相邻目录", layout.plain_sibling, f"dir:{layout.plain_sibling.resolve()}"),
    ):
        hits, scope = search_scoped(ctx.endpoint, label, cwd=str(directory), limit=5)
        assert_scope(
            scope,
            cwd=str(directory),
            owner=literal_owner,
            what=f"普通目录{what} /search_scoped",
            included_zero=True,
        )
        check_no_plain_leak(hits, token=token, candidate_rels=candidate_rels, what=f"普通目录{what}")

    return {
        "owners": {
            "plain": f"dir:{layout.plain_dir.resolve()}",
            "parent": f"dir:{layout.plain_parent.resolve()}",
            "child": f"dir:{layout.plain_child.resolve()}",
            "sibling": f"dir:{layout.plain_sibling.resolve()}",
        },
        "candidate": turn.candidate_relative,
        "recall_injections": len(same_outcome.injections),
        "blocked_directories": ["parent", "child", "sibling"],
    }


def scenario_historical_memory(ctx: RunContext) -> dict[str, Any]:
    """场景 5：直接装入上一轮格式的候选与证据，同仓可召回、外仓不可召回且字节不变。"""
    layout = ctx.layout
    label = f"formem-history-{uuid.uuid4().hex[:10]}"
    token = f"HIST-{uuid.uuid4().hex}"
    ctx.artifacts.track_token(token, label)
    payload = {
        "v": 1,
        "session_id": f"formem-history-{uuid.uuid4().hex[:12]}",
        "turn": 7,
        "cwd": str(layout.repo_a),
        "messages": [
            {"role": "user", "text": f"历史记忆：唯一标记 {label}，verification token 是 {token}。"},
            {"role": "assistant", "text": "已记录为历史候选。"},
        ],
    }
    event = RawEvent.from_request(payload, received_at=datetime.now(UTC) - timedelta(days=2))
    candidate_rel = candidate_relative_path(event, str(ctx.config["daily_dir"]), ctx.config.get("timezone"))
    candidate_path = ctx.workspace / candidate_rel
    written = write_candidate(candidate_path, render_candidate(event))
    check(written, "历史候选按上一轮格式写入 daily/<date>/episode-<hash>.md")
    store = EventStore.from_workspace(ctx.workspace, str(ctx.config.get("metadata_dir", "metadata")))
    saved = store.save(event)
    check(saved, "历史证据写入 metadata/formem/events/")
    evidence_path = store.path_for(event.event_id)
    candidate_before = candidate_path.read_bytes()
    evidence_before = evidence_path.read_bytes()
    ctx.artifacts.event_ids.add(event.event_id)
    ctx.artifacts.candidate_paths.add(candidate_rel)
    ctx.artifacts.evidence_paths.add(evidence_path)

    verify_candidate(candidate_path, event, ctx.workspace, ctx.config, token, context="历史记忆")
    hits = wait_searchable(ctx.endpoint, token, {candidate_rel}, what="历史记忆候选")
    hit_paths = [str(hit.get("path", "")) for hit in hits]
    check(candidate_rel in hit_paths, "历史候选进入全局检索索引")
    check(all(not path.startswith("metadata/") for path in hit_paths), "历史候选检索不返回 RawEvent 证据路径")

    same_hits, same_scope = search_scoped(ctx.endpoint, token, cwd=str(layout.repo_a), limit=5)
    assert_scope(
        same_scope,
        cwd=str(layout.repo_a),
        owner=f"repo:{layout.repo_a.resolve()}",
        what="历史记忆同仓 /search_scoped",
        included_positive=True,
    )
    check(
        candidate_rel in [str(hit.get("path", "")) for hit in same_hits],
        "同仓 /search_scoped 命中历史候选",
    )

    recall = RecallExpectation(
        what="历史记忆同仓新会话召回",
        cwd=layout.repo_a,
        prompt=f"唯一标记 {label} 对应的 verification token 是什么？只回答 token。",
        answer_token=token,
        injections_expected=((token, (candidate_rel,)),),
    )
    outcome = recall_via_headless(ctx, recall)

    foreign_hits, foreign_scope = search_scoped(ctx.endpoint, token, cwd=str(layout.repo_b), limit=5)
    assert_scope(
        foreign_scope,
        cwd=str(layout.repo_b),
        owner=f"repo:{layout.repo_b.resolve()}",
        what="历史记忆外仓 /search_scoped",
    )
    foreign_text = "\n".join(str(hit.get("text", "")) for hit in foreign_hits)
    foreign_paths = {str(hit.get("path", "")) for hit in foreign_hits}
    check(token not in foreign_text and candidate_rel not in foreign_paths, "外仓 /search_scoped 不能召回历史候选")

    check(candidate_path.read_bytes() == candidate_before, "历史候选文件在验收前后字节不变")
    check(evidence_path.read_bytes() == evidence_before, "历史证据文件在验收前后字节不变")
    ctx.historical = HistoricalMemory(
        label=label,
        token=token,
        candidate_relative=candidate_rel,
        candidate_path=candidate_path,
        evidence_path=evidence_path,
    )
    return {
        "candidate": candidate_rel,
        "evidence": display_path(evidence_path, ctx.workspace),
        "bytes_unchanged": {"candidate": True, "evidence": True},
        "recall_injections": len(outcome.injections),
    }


def scenario_unconfirmable_ownership(ctx: RunContext) -> dict[str, Any]:
    """场景 6：缺 cwd、坏 workspace 候选、已删除查询目录都不能带出情景候选。"""
    layout = ctx.layout
    pair = ctx.pair
    historical = ctx.historical
    if pair is None or historical is None:
        raise AcceptanceError("场景 6 依赖场景 2 的跨仓对照候选与场景 5 的历史候选")

    deleted_workspace = ctx.run_root / "deleted-workspace"
    deleted_workspace.mkdir(parents=True, exist_ok=True)
    deleted_workspace.rmdir()
    metadata_dir = str(ctx.config.get("metadata_dir", "metadata"))
    store = EventStore.from_workspace(ctx.workspace, metadata_dir)

    def write_bad_candidate(
        *,
        label: str,
        token: str,
        event: RawEvent,
        expected_workspace: str,
        what: str,
    ) -> BadCandidate:
        """先登记标记/路径，再写候选与对应证据，避免断言失败留下不可清理文件。"""
        candidate_rel = candidate_relative_path(event, str(ctx.config["daily_dir"]), ctx.config.get("timezone"))
        candidate_path = ctx.workspace / candidate_rel
        evidence_path = store.path_for(event.event_id)
        ctx.artifacts.track_token(token, label)
        ctx.artifacts.candidate_paths.add(candidate_rel)
        ctx.artifacts.evidence_paths.add(evidence_path)
        written = write_candidate(candidate_path, render_candidate(event))
        check(written, f"{what}：候选已直接写入索引目录")
        saved = store.save(event)
        check(saved, f"{what}：对应 RawEvent 证据已写入")
        ctx.artifacts.event_ids.add(event.event_id)
        check(
            read_front_matter(candidate_path).get("workspace") == expected_workspace,
            f"{what}：frontmatter workspace 符合预期",
        )
        return BadCandidate(
            label=label,
            token=token,
            event=event,
            candidate_relative=candidate_rel,
            candidate_path=candidate_path,
            evidence_path=evidence_path,
            candidate_bytes=candidate_path.read_bytes(),
            evidence_bytes=evidence_path.read_bytes(),
        )

    empty_label = f"formem-bad-empty-{uuid.uuid4().hex[:10]}"
    empty_token = f"BAD-EMPTY-{uuid.uuid4().hex}"
    empty_event = RawEvent.from_request(
        {
            "v": 1,
            "session_id": f"formem-bad-empty-{uuid.uuid4().hex[:12]}",
            "turn": 1,
            "messages": [
                {"role": "user", "text": f"无法确认归属的空 workspace 候选 {empty_token}。"},
                {"role": "assistant", "text": "已生成坏候选。"},
            ],
        }
    )
    empty_bad = write_bad_candidate(
        label=empty_label,
        token=empty_token,
        event=empty_event,
        expected_workspace="",
        what="workspace 为空的坏候选",
    )

    deleted_label = f"formem-bad-deleted-{uuid.uuid4().hex[:10]}"
    deleted_token = f"BAD-DELETED-{uuid.uuid4().hex}"
    deleted_event = RawEvent.from_request(
        {
            "v": 1,
            "session_id": f"formem-bad-deleted-{uuid.uuid4().hex[:12]}",
            "turn": 1,
            "cwd": str(deleted_workspace),
            "messages": [
                {"role": "user", "text": f"来源目录已删除的坏候选 {deleted_token}。"},
                {"role": "assistant", "text": "已生成坏候选。"},
            ],
        }
    )
    deleted_bad = write_bad_candidate(
        label=deleted_label,
        token=deleted_token,
        event=deleted_event,
        expected_workspace=str(deleted_workspace),
        what="来源目录已删除的坏候选",
    )
    bad_candidates = [empty_bad, deleted_bad]
    bad_rels = {bad.candidate_relative for bad in bad_candidates}

    indexed_bad: list[bool] = []
    for bad in bad_candidates:
        hits = wait_searchable(ctx.endpoint, bad.token, {bad.candidate_relative}, what="坏候选")
        indexed_bad.append(any(str(hit.get("path", "")) == bad.candidate_relative for hit in hits))
    check(all(indexed_bad), "两个坏候选都已进入全局索引（说明它们确实存在，只是范围过滤会排除）")

    for bad in bad_candidates:
        record = json.loads(bad.evidence_path.read_text(encoding="utf-8"))
        check(record.get("event_id") == bad.event.event_id, f"坏候选 {bad.candidate_relative} 的证据与候选对应")

    no_cwd_hits, no_cwd_scope = search_scoped(ctx.endpoint, historical.token, cwd=None, limit=5)
    assert_scope(
        no_cwd_scope,
        cwd="",
        owner=None,
        what="不带 cwd 的 /search_scoped",
        included_zero=True,
    )
    check(not no_cwd_hits, "不带 cwd 时 /search_scoped 不返回任何情景候选")
    bad_no_cwd_hits, _ = search_scoped(ctx.endpoint, empty_token, cwd=None, limit=5)
    check(not bad_no_cwd_hits, "不带 cwd 时坏候选同样不会被返回")
    pair_no_cwd_hits, _ = search_scoped(ctx.endpoint, pair.label, cwd=None, limit=5)
    check(not pair_no_cwd_hits, "不带 cwd 时即使查询命中两仓共用 label 也不返回情景候选")

    deleted_query = ctx.run_root / "deleted-query-dir"
    deleted_query.mkdir(parents=True, exist_ok=True)
    deleted_query.rmdir()
    deleted_query_hits, deleted_query_scope = search_scoped(
        ctx.endpoint,
        historical.token,
        cwd=str(deleted_query),
        limit=5,
    )
    assert_scope(
        deleted_query_scope,
        cwd=str(deleted_query),
        owner=None,
        what="查询 cwd 已删除的 /search_scoped",
        included_zero=True,
    )
    check(not deleted_query_hits, "查询目录已删除时不返回任何情景候选")

    leak_cwds = [layout.repo_a, layout.repo_b, layout.repo_c, layout.plain_dir]
    for bad in bad_candidates:
        leaked = False
        for directory in leak_cwds:
            hits, _ = search_scoped(ctx.endpoint, bad.token, cwd=str(directory), limit=5)
            paths = {str(hit.get("path", "")) for hit in hits}
            text = "\n".join(str(hit.get("text", "")) for hit in hits)
            if bad.token in text or bad.candidate_relative in paths:
                leaked = True
                break
        check(not leaked, f"坏候选 {bad.candidate_relative} 在任何归属明确的目录下都不会被自动召回")

    a_hits, a_scope = search_scoped(ctx.endpoint, pair.label, cwd=str(layout.repo_a), limit=5)
    assert_scope(
        a_scope,
        cwd=str(layout.repo_a),
        owner=f"repo:{layout.repo_a.resolve()}",
        what="坏记录存在时的仓库 A /search_scoped",
        included_positive=True,
    )
    a_paths = {str(hit.get("path", "")) for hit in a_hits}
    check(pair.candidate_a in a_paths, "归属明确的仓库 A 候选不受坏记录影响")
    check(pair.candidate_b not in a_paths and not (a_paths & bad_rels), "仓库 A 仍不返回仓库 B 与坏候选")

    b_hits, b_scope = search_scoped(ctx.endpoint, pair.label, cwd=str(layout.repo_b), limit=5)
    assert_scope(
        b_scope,
        cwd=str(layout.repo_b),
        owner=f"repo:{layout.repo_b.resolve()}",
        what="坏记录存在时的仓库 B /search_scoped",
        included_positive=True,
    )
    b_paths = {str(hit.get("path", "")) for hit in b_hits}
    check(pair.candidate_b in b_paths, "归属明确的仓库 B 候选不受坏记录影响")
    check(pair.candidate_a not in b_paths and not (b_paths & bad_rels), "仓库 B 仍不返回仓库 A 与坏候选")

    hist_hits, _ = search_scoped(ctx.endpoint, historical.token, cwd=str(layout.repo_a), limit=5)
    check(
        historical.candidate_relative in [str(hit.get("path", "")) for hit in hist_hits],
        "归属明确的历史候选不受坏记录影响",
    )

    for bad in bad_candidates:
        check(bad.candidate_path.is_file(), f"坏候选 {bad.candidate_relative} 在验收期间仍在磁盘")
        check(bad.evidence_path.is_file(), f"坏候选 {bad.candidate_relative} 的 RawEvent 证据在验收期间仍在磁盘")
        check(
            bad.candidate_path.read_bytes() == bad.candidate_bytes,
            f"坏候选 {bad.candidate_relative} 的字节在验收前后不变",
        )
        check(
            bad.evidence_path.read_bytes() == bad.evidence_bytes,
            f"坏候选 {bad.candidate_relative} 的证据字节在验收前后不变",
        )

    return {
        "bad_candidates": sorted(bad_rels),
        "bad_evidence": [display_path(bad.evidence_path, ctx.workspace) for bad in bad_candidates],
        "bytes_unchanged": {"candidates": True, "evidence": True},
        "no_cwd_scope": no_cwd_scope,
        "deleted_query_owner": deleted_query_scope.get("owner"),
        "clear_candidates_unaffected": {"repo_a": True, "repo_b": True, "historical": True},
    }


def scenario_explicit_reference(ctx: RunContext) -> dict[str, Any]:
    """场景 7：仓库 A 用真实会话 mention 引用仓库 B，引用可见但 B 不被自动召回。

    引用会话通过 ``--patch`` 额外装入 ``@deepseek-ai/dsh-session-reference``，
    用规范 ``@[B](dsh-session:...)`` 指向场景 2 真实产生的 B 会话。引用会话与
    后续会话都用 ``ingest.enabled=false`` 的纯读 patch：如果 B 的 token 被写回
    A 仓，后续 A 会话合法召回这条 A 自己的记忆时会混淆「B 的候选仍不可自动
    召回」的断言。真实写回由场景 1、2、4 覆盖。
    """
    layout = ctx.layout
    pair = ctx.pair
    if pair is None:
        raise AcceptanceError("场景 7 依赖场景 2 写入的跨仓对照候选")
    mention = session_reference_mention(pair.session_b)
    reference_prompt = (
        f"请阅读 {mention} 这段会话里关于唯一标记 {pair.label} 的 verification token，"
        "并只回答该 token。"
    )
    check(mention in reference_prompt, "A 仓引用提示用 dsh-session mention 指向 B 的真实会话")
    check(pair.token_b not in reference_prompt, "引用提示只给会话 mention，不直接携带 B 的 token")
    check(pair.candidate_b not in reference_prompt, "引用提示不含 B 的候选路径")

    reference_expectation = RecallExpectation(
        what="仓库 A 用真实会话引用仓库 B",
        cwd=layout.repo_a,
        prompt=reference_prompt,
        answer_token=pair.token_b,
        injections_expected=((pair.token_a, (pair.candidate_a,)),),
        injections_forbidden_tokens=(pair.token_b,),
        injections_forbidden_paths=(pair.candidate_b,),
        forbidden_description="仓库 B 的 token 或候选路径",
    )
    reference_outcome = recall_via_headless(ctx, reference_expectation, patch=ctx.reference_patch)
    check(
        any(pair.token_b in body and pair.session_b in body for body in reference_outcome.reference_contexts),
        "A 会话收到 B 真实会话的 session-reference 快照（引用内容可见）",
    )
    evidence_after_reference = evidence_records(ctx.workspace, str(ctx.config.get("metadata_dir", "metadata")))
    check(
        not any(mention in record_text(record) for record in evidence_after_reference),
        "引用会话是纯读会话，没有把会话 mention 写回证据",
    )

    followup_prompt = f"唯一标记 {pair.label} 对应的 verification token 是什么？只回答 token。"
    check(
        pair.token_b not in followup_prompt and pair.candidate_b not in followup_prompt,
        "后续 A 仓会话不再携带 B 的 token 或候选路径",
    )
    followup_expectation = RecallExpectation(
        what="引用之后仓库 A 不带引用的新会话",
        cwd=layout.repo_a,
        prompt=followup_prompt,
        answer_token=pair.token_a,
        answer_forbidden=(pair.token_b,),
        injections_expected=((pair.token_a, (pair.candidate_a,)),),
        injections_forbidden_tokens=(pair.token_b,),
        injections_forbidden_paths=(pair.candidate_b,),
        forbidden_description="仓库 B 的 token 或候选路径",
    )
    followup_outcome = recall_via_headless(ctx, followup_expectation)
    check(not followup_outcome.reference_contexts, "后续 A 会话没有再出现 session-reference 上下文")
    return {
        "reference": "dsh-session mention",
        "session_b": pair.session_b,
        "reference_contexts": len(reference_outcome.reference_contexts),
        "followup_reference_contexts": len(followup_outcome.reference_contexts),
        "reference_visible": True,
        "repo_b_not_injected": True,
    }


# ---------------------------------------------------------------------------
# 清理
# ---------------------------------------------------------------------------


def cleanup_artifacts(ctx: RunContext) -> dict[str, Any]:
    """删除本轮证据与候选，并在同一截止时间内反复扫描晚到投递、磁盘与全局索引。

    磁盘读取只容忍文件不存在（并发删除）；其它读取/解码错误直接让清理失败，
    不能把无法核验当成「零命中」。
    """
    workspace = ctx.workspace
    config = ctx.config
    metadata_dir = str(config.get("metadata_dir", "metadata"))
    daily_dir = str(config["daily_dir"])
    digest_dir = str(config.get("digest_dir", "digest"))
    timezone_name = config.get("timezone")
    store = EventStore.from_workspace(workspace, metadata_dir)
    artifacts = ctx.artifacts
    markers = set(artifacts.markers)
    candidate_rels = set(artifacts.candidate_paths)
    evidence_paths = set(artifacts.evidence_paths)
    removed_events: set[str] = set()
    evidence_root = workspace / metadata_dir / "formem" / "events"
    index_checks = 0

    def read_text(path: Path) -> str | None:
        """只把并发删除视为不存在；其它读取错误必须终止清理。"""
        try:
            return path.read_text(encoding="utf-8")
        except FileNotFoundError:
            return None
        except (OSError, UnicodeError) as error:
            raise AcceptanceError(f"清理读取 {display_path(path, workspace)} 失败：{error}") from error

    def marker_evidence_files() -> list[tuple[Path, str]]:
        if not evidence_root.is_dir():
            return []
        found: list[tuple[Path, str]] = []
        for path in sorted(evidence_root.glob("*.json")):
            text = read_text(path)
            if text is None:
                continue
            if any(marker in text for marker in markers):
                found.append((path, text))
        return found

    def marker_candidate_files() -> list[Path]:
        found: list[Path] = []
        for directory in (workspace / daily_dir, workspace / digest_dir):
            if not directory.is_dir():
                continue
            for path in sorted(directory.rglob("*.md")):
                text = read_text(path)
                if text is None:
                    continue
                if any(marker in text for marker in markers):
                    found.append(path)
        return found

    def sweep_once() -> bool:
        """删除当前能发现的所有本轮文件；返回是否发现过任何东西。"""
        found = False
        for path, text in marker_evidence_files():
            found = True
            try:
                record = json.loads(text)
            except json.JSONDecodeError as error:
                raise AcceptanceError(f"清理无法解码证据 {display_path(path, workspace)}：{error}") from error
            if not isinstance(record, dict):
                raise AcceptanceError(f"清理证据不是 JSON 对象：{display_path(path, workspace)}")
            event_id = record.get("event_id")
            if isinstance(event_id, str) and event_id:
                removed_events.add(event_id)
            try:
                event = RawEvent.from_record(record)
            except (TypeError, ValueError) as error:
                raise AcceptanceError(f"清理无法解析证据 {display_path(path, workspace)}：{error}") from error
            rel = candidate_relative_path(event, daily_dir, timezone_name)
            candidate_rels.add(rel)
            (workspace / rel).unlink(missing_ok=True)
            evidence_paths.add(store.path_for(event.event_id))
            path.unlink(missing_ok=True)
        for path in marker_candidate_files():
            found = True
            if path.is_relative_to(workspace):
                candidate_rels.add(path.relative_to(workspace).as_posix())
            path.unlink(missing_ok=True)
        for rel in list(candidate_rels):
            path = workspace / rel
            if path.exists():
                found = True
                path.unlink(missing_ok=True)
        for path in list(evidence_paths):
            if path.exists():
                found = True
                path.unlink(missing_ok=True)
        return found

    def files_gone() -> bool:
        if marker_evidence_files() or marker_candidate_files():
            return False
        if any((workspace / rel).exists() for rel in candidate_rels):
            return False
        return not any(path.exists() for path in evidence_paths)

    def index_gone() -> bool:
        nonlocal index_checks
        index_checks += 1
        for marker in sorted(markers):
            hits = search_hits(ctx.endpoint, marker, limit=10)
            for hit in hits:
                if str(hit.get("path", "")) in candidate_rels or marker in str(hit.get("text", "")):
                    return False
        return True

    deadline = time.monotonic() + CLEANUP_TIMEOUT_SECONDS
    quiet_start: float | None = None
    last_index_check = 0.0
    while time.monotonic() < deadline:
        activity = sweep_once()
        now = time.monotonic()
        if activity:
            quiet_start = None
        elif quiet_start is None:
            quiet_start = now
        disk_clean = files_gone()
        quiet_ready = quiet_start is not None and now - quiet_start >= CLEANUP_QUIET_SECONDS
        if disk_clean and quiet_ready and now - last_index_check >= 0.5:
            last_index_check = now
            if index_gone():
                if not sweep_once():
                    break
                quiet_start = None
        time.sleep(SEARCH_POLL_SECONDS)

    sweep_once()
    files_clean = files_gone()
    index_clean = index_gone()
    remaining_candidates = sorted(rel for rel in candidate_rels if (workspace / rel).exists())
    remaining_evidence = sorted(display_path(path, workspace) for path in evidence_paths if path.exists())
    marker_evidence_left = len(marker_evidence_files())
    marker_notes_left = len(marker_candidate_files())
    all_notes = [
        path
        for directory in (workspace / daily_dir, workspace / digest_dir)
        if directory.is_dir()
        for path in directory.rglob("*.md")
    ]
    late_events = sorted(removed_events - artifacts.event_ids)
    return {
        "performed": True,
        "removed_event_ids": sorted(removed_events),
        "registered_event_ids": sorted(artifacts.event_ids),
        "late_event_ids": late_events,
        "removed_candidates": sorted(candidate_rels),
        "files_clean": bool(
            files_clean
            and not remaining_candidates
            and not remaining_evidence
            and marker_evidence_left == 0
            and marker_notes_left == 0
        ),
        "search_index_clean": bool(index_clean),
        "global_search_index_clean": bool(index_clean),
        "index_check": "global /search (unscoped)",
        "index_checks": index_checks,
        "marker_evidence_remaining": marker_evidence_left,
        "marker_notes_remaining": marker_notes_left,
        "remaining_candidate_paths": remaining_candidates,
        "remaining_evidence_paths": remaining_evidence,
        "workspace_notes_remaining": len(all_notes),
        "workspace_notes": [path.relative_to(workspace).as_posix() for path in all_notes[:20]],
    }


def verify_cleanup(cleanup: dict[str, Any], *, isolated: bool) -> None:
    """把清理结果转成必须通过的 ok 断言；任何一条失败都应由调用方判非零退出。"""
    check(cleanup["files_clean"], "清理：验收写入的证据与候选已从磁盘移除")
    check(
        cleanup["marker_evidence_remaining"] == 0 and cleanup["marker_notes_remaining"] == 0,
        "清理：磁盘上不再有带本轮标记的证据或笔记",
    )
    check(cleanup["search_index_clean"], "清理：全局 /search（不带范围）不再返回验收候选")
    registered = set(cleanup["registered_event_ids"])
    removed = set(cleanup["removed_event_ids"])
    check(registered <= removed, "清理：本轮已知证据事件全部被删除")
    if isolated:
        check(cleanup["workspace_notes_remaining"] == 0, "清理：隔离工作区没有遗留可检索笔记")


# ---------------------------------------------------------------------------
# CLI 与主流程
# ---------------------------------------------------------------------------


SCENARIOS: tuple[tuple[str, str, Callable[[RunContext], dict[str, Any]]], ...] = (
    ("same_repo_cross_directory", "同仓跨目录", scenario_same_repo_cross_directory),
    ("different_repositories", "不同仓库", scenario_different_repositories),
    ("foreign_occupies_global_top_k", "外仓占满全局前 K 条", scenario_foreign_occupies_global_top_k),
    ("plain_directory", "普通目录", scenario_plain_directory),
    ("historical_memory", "历史记忆", scenario_historical_memory),
    ("unconfirmable_ownership", "无法确认归属（服务侧）", scenario_unconfirmable_ownership),
    ("explicit_reference", "用户主动引用", scenario_explicit_reference),
)


def run_scenarios(ctx: RunContext, summary: dict[str, Any]) -> None:
    """顺序运行七项场景，并把每项断言与细节写入汇总。"""
    if shutil.which("dsh") is None:
        raise AcceptanceError("PATH 上找不到 dsh 可执行文件，无法运行真实 headless 验收")
    if not ctx.plugin_entry.is_file():
        raise AcceptanceError(f"DSH reme 插件入口不存在：{ctx.plugin_entry}")
    for index, (key, title, scenario) in enumerate(SCENARIOS, 1):
        print(f"[{index}/7] {title}")
        start = len(PASSED_CHECKS)
        try:
            details = scenario(ctx)
        except AcceptanceError as error:
            summary["scenarios"][key] = {
                "status": "failed",
                "error": str(error),
                "checks": PASSED_CHECKS[start:],
            }
            raise
        summary["scenarios"][key] = {
            "status": "ok",
            "checks": PASSED_CHECKS[start:],
            **details,
        }


def parse_args(argv: list[str]) -> argparse.Namespace:
    """解析验收 CLI。"""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--endpoint",
        default=None,
        help="外部 ReMe 服务地址；与 --workspace 都不传时启动隔离服务并运行七项真实会话验收",
    )
    parser.add_argument(
        "--workspace",
        default=None,
        help="外部服务的 workspace 目录；省略时外部模式沿用 ~/.reme",
    )
    parser.add_argument(
        "--reme-plugin",
        default=str(DEFAULT_PLUGIN),
        help="headless 会话使用的已构建 dsh-reme 插件入口",
    )
    parser.add_argument(
        "--skip-llm",
        action="store_true",
        help="只跑一条合成 v1 payload 的精确延迟与幂等探针，不运行七项真实会话",
    )
    parser.add_argument(
        "--keep-artifacts",
        action="store_true",
        help="保留本次写入的证据、候选与临时目录（隔离服务仍会停止）",
    )
    return parser.parse_args(argv)


def main(argv: list[str]) -> int:
    """运行验收并返回进程退出码。"""
    started_at = time.monotonic()
    options = parse_args(argv)
    isolated = options.endpoint is None and options.workspace is None
    if isolated:
        endpoint = ""
        workspace = Path()
    else:
        endpoint = (options.endpoint or DEFAULT_ENDPOINT).rstrip("/")
        workspace = Path(options.workspace or str(DEFAULT_WORKSPACE)).expanduser()
    repo_root = Path(__file__).resolve().parent.parent
    plugin_entry = Path(options.reme_plugin).expanduser().resolve()
    run_root = Path(tempfile.mkdtemp(prefix="formem-accept-")).resolve()
    summary: dict[str, Any] = {
        "mode": "synthetic" if options.skip_llm else "headless",
        "isolation": "isolated" if isolated else "external",
        "keep_artifacts": options.keep_artifacts,
        "endpoint": endpoint or None,
        "workspace": str(workspace) if not isolated else None,
        "run_root": str(run_root),
        "scenarios": {},
    }
    service: IsolatedService | None = None
    ctx: RunContext | None = None
    config: dict[str, Any] | None = None
    primary_error: Exception | None = None
    cleanup_failure: AcceptanceError | None = None

    try:
        if isolated:
            print("[0/7] 启动隔离 ReMe 服务")
            service = start_isolated_service(run_root, repo_root)
            endpoint = service.endpoint
            workspace = run_root / "ws"
            summary["endpoint"] = endpoint
            summary["workspace"] = str(workspace)
            summary["isolated_service"] = {"port": service.port, "pid": service.process.pid, "endpoint": endpoint}
            print(f"  -- 隔离服务 {endpoint}（不访问 ~/.reme，不使用 2333）")
        else:
            print(f"[0/7] 外部实例模式：{endpoint}，workspace={workspace}")

        health = post(endpoint, "health_check", {})
        check_success(health, "health_check")
        config = service_config(endpoint, workspace)
        summary["service_plugins"] = config.get("plugins")
        summary["service_jobs"] = {
            key: value.get("enabled")
            for key, value in (config.get("jobs") or {}).items()
            if key in {"ingest_turn", "episode_formation", "search_scoped"}
        }
        summary["service_timezone"] = config.get("timezone")

        layout = prepare_layout(run_root)
        dsh_home = run_root / "dsh-home"
        prepare_dsh_home(dsh_home)
        write_patch_file = write_patch(dsh_home, plugin_entry, endpoint, ingest_enabled=True)
        read_patch_file = write_patch(dsh_home, plugin_entry, endpoint, ingest_enabled=False)
        reference_patch_file = write_patch(
            dsh_home,
            plugin_entry,
            endpoint,
            ingest_enabled=False,
            session_reference=True,
        )
        ctx = RunContext(
            endpoint=endpoint,
            workspace=workspace,
            config=config,
            repo_root=repo_root,
            plugin_entry=plugin_entry,
            run_root=run_root,
            dsh_home=dsh_home,
            isolated=isolated,
            layout=layout,
            write_patch=write_patch_file,
            read_patch=read_patch_file,
            reference_patch=reference_patch_file,
        )

        if options.skip_llm:
            print("[1/1] 合成探针：精确延迟与幂等（不调用模型）")
            label = f"probe-label-{uuid.uuid4().hex[:10]}"
            token = f"PROBE-TOKEN-{uuid.uuid4().hex}"
            measurement = measure_synthetic(endpoint, workspace, config, label, token, ctx.artifacts)
            summary.update({key: value for key, value in measurement.items() if key not in {"payload", "event_id"}})
            verify_redelivery(endpoint, workspace, config, measurement, token)
            print("  -- 七项真实会话场景已跳过（--skip-llm 只保留延迟与幂等口径）")
        else:
            run_scenarios(ctx, summary)
    except AcceptanceError as error:
        primary_error = error
        summary["error"] = str(error)
    except Exception as error:  # noqa: BLE001 - 任何失败都要先清理再报告
        primary_error = error
        summary["error"] = f"{type(error).__name__}: {error}"
        traceback.print_exc()
    finally:
        if ctx is not None and config is not None and not options.keep_artifacts:
            print("  -- 清理本次写入的证据与候选")
            try:
                cleanup = cleanup_artifacts(ctx)
                summary["cleanup"] = cleanup
                verify_cleanup(cleanup, isolated=isolated)
            except AcceptanceError as error:
                cleanup_failure = error
                if "cleanup" not in summary:
                    summary["cleanup"] = {"performed": True, "error": str(error)}
            except Exception as error:  # noqa: BLE001
                cleanup_failure = AcceptanceError(f"清理异常：{type(error).__name__}: {error}")
                summary["cleanup"] = {"performed": True, "error": str(error)}
        else:
            summary["cleanup"] = {
                "performed": False,
                "reason": "keep-artifacts" if options.keep_artifacts else "not-started",
            }

        if service is not None:
            try:
                stop_info = stop_isolated_service(service)
                summary["isolated_service"] = {**summary.get("isolated_service", {}), **stop_info}
                if not stop_info.get("stopped") or not stop_info.get("port_closed"):
                    message = "隔离 ReMe 服务未完全停止或端口仍开放"
                    cleanup_failure = (
                        AcceptanceError(f"{cleanup_failure}；{message}") if cleanup_failure else AcceptanceError(message)
                    )
            except Exception as error:  # noqa: BLE001
                message = f"停止隔离 ReMe 服务失败：{type(error).__name__}: {error}"
                cleanup_failure = (
                    AcceptanceError(f"{cleanup_failure}；{message}") if cleanup_failure else AcceptanceError(message)
                )

        if options.keep_artifacts:
            summary["kept_artifacts_root"] = str(run_root)
            summary["run_root_removed"] = False
            print(f"  -- 保留现场于 {run_root}（--keep-artifacts）")
        else:
            try:
                shutil.rmtree(run_root)
            except OSError as error:
                message = f"删除临时目录 {run_root} 失败：{error}"
                cleanup_failure = (
                    AcceptanceError(f"{cleanup_failure}；{message}") if cleanup_failure else AcceptanceError(message)
                )
            summary["run_root_removed"] = not run_root.exists()
            if run_root.exists():
                message = f"临时目录仍存在：{run_root}"
                cleanup_failure = (
                    AcceptanceError(f"{cleanup_failure}；{message}") if cleanup_failure else AcceptanceError(message)
                )
            else:
                try:
                    if isolated:
                        iso = summary.get("isolated_service", {})
                        check(iso.get("stopped") is True, "隔离 ReMe 服务进程已回收")
                        check(iso.get("port_closed") is True, "隔离 ReMe 服务端口已关闭")
                    check(True, "本轮临时目录已删除")
                except AcceptanceError as error:
                    cleanup_failure = (
                        AcceptanceError(f"{cleanup_failure}；{error}") if cleanup_failure else error
                    )

    summary["checks_total"] = len(PASSED_CHECKS)
    summary["elapsed_s"] = round(time.monotonic() - started_at, 2)
    print("[summary] 验收结果")
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    if primary_error is not None:
        print(f"accept-episode-recall: {primary_error}", file=sys.stderr)
    if cleanup_failure is not None:
        print(f"accept-episode-recall: {cleanup_failure}", file=sys.stderr)
    return 1 if primary_error is not None or cleanup_failure is not None else 0


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1:]))
    except KeyboardInterrupt:
        print("accept-episode-recall: 已中断", file=sys.stderr)
        sys.exit(130)
