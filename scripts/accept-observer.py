#!/usr/bin/env python3
"""Observe 验收：隔离 ReMe 服务 + 回环模型端点，跑 Loop 6 的服务端场景。

默认只使用本机回环模型端点与合成证据：不读真实记忆、不调用真实模型、不碰
`~/.reme` 与 2333 端口。`--real-model` 才调用 DeepSeek 并记录真实语义结果；
`--with-dsh` 另起一次真实 DSH headless 会话，验证「DSH 投递轨迹 → formem 形成情景 →
范围检索召回」的端到端路径。

场景对应合同
`docs/plans/20261214-memory-intelligence/3-observer-episode-formation.md`：

1. 旧配置零调用与项目隔离（服务 A）
2. 首启起点、历史预览/确认、重启沿用（服务 B）
3. 「同意」指向对象正确/错误两种情形
4. 部分覆盖、索引就绪前后的召回切换
5. 模型失败有界、坏引用不发布、原视图不受影响
6. 轨迹证据不进索引、模型出站只带本批同项目证据
7. 用量与费用（缺单价不记零、配置后可按公式复算）
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "scripts"))

from observer_probe import ObserverEndpoint, Reply, deepseek_component, observer_component

from formem.state import StateStore
from formem.usage import UsageLedger

PROXY_BYPASS = "localhost,127.0.0.1,::1"
RESERVED_PORTS = {2333, 9090, 3080}
SERVICE_START_TIMEOUT_SECONDS = 120
DEEPSEEK_KEY = Path("/run/user/1000/agenix/deepseek-api-key")
DEEPSEEK_MODEL = "deepseek-v4-pro"
PROBE_MODEL = "probe-observer"


class RecordingProxy:
    """Forward chat-completions to the real endpoint while keeping the raw exchange."""

    def __init__(self) -> None:
        self.requests: list[dict[str, Any]] = []
        self.responses: list[dict[str, Any]] = []
        self._server: ThreadingHTTPServer | None = None
        self._thread: Thread | None = None

    def start(self) -> RecordingProxy:
        """Bind an ephemeral port and forward every POST to DeepSeek."""
        import http.client

        proxy = self
        key = DEEPSEEK_KEY.read_text(encoding="utf-8").strip()

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                length = int(self.headers.get("content-length", "0"))
                body = self.rfile.read(length)
                try:
                    proxy.requests.append(json.loads(body.decode("utf-8")))
                except json.JSONDecodeError:
                    proxy.requests.append({"raw": body.decode("utf-8", "replace")})
                connection = http.client.HTTPSConnection("api.deepseek.com", timeout=180)
                connection.request(
                    "POST",
                    "/v1/chat/completions",
                    body=body,
                    headers={"content-type": "application/json", "authorization": f"Bearer {key}"},
                )
                upstream = connection.getresponse()
                payload = upstream.read()
                connection.close()
                try:
                    proxy.responses.append(json.loads(payload.decode("utf-8")))
                except json.JSONDecodeError:
                    proxy.responses.append({"raw": payload.decode("utf-8", "replace")})
                self.send_response(upstream.status)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, format: str, *args: Any) -> None:
                del format, args

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._thread = Thread(target=self._server.serve_forever, name="deepseek-proxy", daemon=True)
        self._thread.start()
        return self

    @property
    def base_url(self) -> str:
        """The base URL the model component should call."""
        assert self._server is not None, "start the proxy first"
        return f"http://127.0.0.1:{int(self._server.server_address[1])}/v1"

    def raw_report(self) -> list[dict[str, Any]]:
        """What the model actually returned, including payloads that failed to parse."""
        report: list[dict[str, Any]] = []
        for response in self.responses:
            entry: dict[str, Any] = {"response": response}
            choices = response.get("choices") if isinstance(response, dict) else None
            if isinstance(choices, list) and choices and isinstance(choices[0], dict):
                message = choices[0].get("message")
                if isinstance(message, dict):
                    entry["content"] = message.get("content")
                    entry["finish_reason"] = choices[0].get("finish_reason")
                    calls = message.get("tool_calls")
                    if isinstance(calls, list):
                        entry["tool_arguments"] = [
                            call.get("function", {}).get("arguments")
                            for call in calls
                            if isinstance(call, dict) and isinstance(call.get("function"), dict)
                        ]
            report.append(entry)
        return report

    def raw_decisions(self) -> list[dict[str, Any]]:
        """Every decision the model itself returned, before formem's checks."""
        decisions: list[dict[str, Any]] = []
        for response in self.responses:
            choices = response.get("choices") if isinstance(response, dict) else None
            if not isinstance(choices, list) or not choices:
                continue
            message = choices[0].get("message") if isinstance(choices[0], dict) else None
            calls = message.get("tool_calls") if isinstance(message, dict) else None
            if not isinstance(calls, list):
                continue
            for call in calls:
                function = call.get("function") if isinstance(call, dict) else None
                if not isinstance(function, dict):
                    continue
                try:
                    arguments = json.loads(function.get("arguments", "{}"))
                except json.JSONDecodeError:
                    continue
                for decision in arguments.get("decisions", []) if isinstance(arguments, dict) else []:
                    if isinstance(decision, dict):
                        decisions.append(decision)
        return decisions

    @property
    def port(self) -> int:
        """The bound port, so cleanup can prove it was released."""
        assert self._server is not None, "start the proxy first"
        return int(self._server.server_address[1])

    def close(self) -> None:
        """Stop forwarding and release the port."""
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None


class AcceptanceError(RuntimeError):
    """One acceptance assertion failed."""


class RealSemanticError(AcceptanceError):
    """The real model was run but did not meet the fixed semantic expectation."""

    def __init__(self, message: str, *, details: dict[str, Any]) -> None:
        super().__init__(message)
        self.details = details


_CHECKS = 0


def check(condition: bool, message: str) -> None:
    """Fail loudly on the first unmet assertion, counting the ones that pass."""
    global _CHECKS
    if not condition:
        raise AcceptanceError(message)
    _CHECKS += 1
    print(f"  ok  {message}", flush=True)


def wait_for[T](probe: Callable[[], T | None], *, timeout: float, what: str) -> T:
    """Poll a local probe until it returns a truthy value."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = probe()
        if value:
            assert value is not None
            return value
        time.sleep(0.2)
    raise AcceptanceError(f"等待超时：{what}")


# ---------------------------------------------------------------------------
# 隔离服务
# ---------------------------------------------------------------------------


@dataclass
class Service:
    """One isolated ReMe process and its endpoint."""

    endpoint: str
    port: int
    process: subprocess.Popen[bytes]
    log_path: Path
    log_handle: Any


@dataclass
class Run:
    """Everything a scenario needs about the current run."""

    root: Path
    workspace: Path
    probe: ObserverEndpoint
    repo_a: Path
    repo_b: Path
    repo_c: Path
    services: list[Service] = field(default_factory=list)
    real_proxy: RecordingProxy | None = None
    checks: int = 0


def free_port() -> int:
    """Pick an ephemeral local port, avoiding the real service and mihomo."""
    while True:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(("127.0.0.1", 0))
            port = int(sock.getsockname()[1])
        if port not in RESERVED_PORTS:
            return port


def port_open(port: int) -> bool:
    """Whether 127.0.0.1:port still accepts connections."""
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.25):
            return True
    except OSError:
        return False


def service_python() -> str:
    """Use the repo virtualenv so acceptance runs the same code as the tests."""
    candidate = REPO_ROOT / ".venv" / "bin" / "python"
    return str(candidate) if candidate.is_file() else sys.executable


def post(endpoint: str, job: str, body: dict[str, Any], timeout: float = 30.0) -> dict[str, Any]:
    """POST one job and return the ReMe envelope."""
    request = urllib.request.Request(
        f"{endpoint}/{job}",
        data=json.dumps(body).encode("utf-8"),
        headers={"content-type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as error:
        raise AcceptanceError(f"{job} 调用失败：{error}") from error
    if not isinstance(payload, dict):
        raise AcceptanceError(f"{job} 返回了非对象响应")
    return payload


def answer(response: dict[str, Any], what: str) -> dict[str, Any]:
    """Read a successful job's answer object."""
    if response.get("success") is not True:
        raise AcceptanceError(f"{what} 失败：{response.get('answer')}")
    value = response.get("answer")
    if not isinstance(value, dict):
        raise AcceptanceError(f"{what} 的 answer 不是对象")
    return value


def service_config(
    run: Run,
    *,
    observer_enabled: bool,
    pricing: dict[str, Any] | None = None,
    max_attempts: int = 2,
) -> dict[str, Any]:
    """Build the isolated service configuration for one phase."""
    jobs: dict[str, Any] = {
        "episode_formation": {"enabled": True, "poll_interval": 0.2},
        "observer_formation": {
            "enabled": observer_enabled,
            "poll_interval": 0.2,
            "max_events": 4,
            "max_attempts": max_attempts,
            "retry_cooldown": 1.0,
            "model_timeout": 60.0,
        },
    }
    if pricing is not None:
        jobs["observer_formation"]["pricing"] = pricing
    return {
        "extends": "default",
        "plugins": ["formem"],
        "jobs": jobs,
        "components": {"as_llm": {"observer": observer_component(run.probe.base_url, model=PROBE_MODEL)}},
    }


def _both_indexed(endpoint: str, run: Run, formed: Path, residual: str) -> list[dict[str, Any]]:
    """Wait until the episode and its residual note are both recallable."""
    hits = search_scoped(endpoint, "日志级别 缓存 cache LOG_LEVEL", run.repo_a)
    formed_hit = any(hit_path(hit).endswith(formed.name) for hit in hits)
    residual_hit = any(hit_path(hit).endswith(Path(residual).name) for hit in hits)
    return hits if formed_hit and residual_hit else []


def start_service_with_config(run: Run, config: dict[str, Any], *, workspace: Path | None = None) -> Service:
    """Start one isolated ReMe from an explicit configuration object."""
    config_path = run.root / f"reme-{int(time.time() * 1000)}-custom.yaml"
    config_path.write_text(json.dumps(config, ensure_ascii=False), encoding="utf-8")
    return _run_service(run, config_path, workspace=workspace)


def start_service(run: Run, *, observer_enabled: bool, pricing: dict[str, Any] | None = None) -> Service:
    """Start one isolated ReMe using the run's workspace and wait for health."""
    config_path = run.root / f"reme-{int(time.time() * 1000)}.yaml"
    config_path.write_text(
        json.dumps(service_config(run, observer_enabled=observer_enabled, pricing=pricing), ensure_ascii=False),
        encoding="utf-8",
    )
    return _run_service(run, config_path)


def _run_service(run: Run, config_path: Path, *, workspace: Path | None = None) -> Service:
    """Launch one service process for an already written configuration file."""
    port = free_port()
    endpoint = f"http://127.0.0.1:{port}"
    log_path = run.root / f"reme-{port}.log"
    log_handle = log_path.open("wb")
    env = {**os.environ, "NO_PROXY": PROXY_BYPASS, "no_proxy": PROXY_BYPASS}
    command = [
        service_python(),
        "-m",
        "reme.reme",
        "start",
        f"config={config_path}",
        f"workspace_dir={workspace or run.workspace}",
        f"service.port={port}",
        "service.web_enabled=false",
        "service.mcp_enabled=false",
        "log_to_console=true" if os.environ.get("FORMEM_ACCEPT_DEBUG") else "log_to_console=false",
        "log_to_file=false",
        "jobs.dream_cron.enabled=false",
        "jobs.resource_watch_loop.enabled=false",
        "jobs.proactive_refresh_cron.enabled=false",
        "timezone=UTC",
    ]
    process = subprocess.Popen(
        command,
        cwd=REPO_ROOT,
        env=env,
        stdout=log_handle,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    service = Service(endpoint=endpoint, port=port, process=process, log_path=log_path, log_handle=log_handle)
    run.services.append(service)
    deadline = time.monotonic() + SERVICE_START_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        if process.poll() is not None:
            break
        try:
            if post(endpoint, "health_check", {}).get("success") is True:
                effective = answer(post(endpoint, "app_config", {}), "app_config")
                expected = (workspace or run.workspace).resolve()
                check(
                    Path(str(effective.get("workspace_dir"))).resolve() == expected,
                    f"隔离服务使用临时 workspace（{service.endpoint}）",
                )
                return service
        except AcceptanceError:
            pass
        time.sleep(0.25)
    tail = log_path.read_text(encoding="utf-8", errors="replace")[-1500:]
    raise AcceptanceError(f"隔离服务未就绪：{tail}")


def stop_service(service: Service) -> dict[str, Any]:
    """Stop one service's process group and confirm the port is free."""
    if service.process.poll() is None:
        try:
            os.killpg(service.process.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            service.process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(service.process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            service.process.wait(timeout=5)
    try:
        service.log_handle.close()
    except OSError:
        pass
    deadline = time.monotonic() + 5
    while port_open(service.port) and time.monotonic() < deadline:
        time.sleep(0.1)
    return {"endpoint": service.endpoint, "stopped": service.process.poll() is not None, "port_closed": not port_open(service.port)}


# ---------------------------------------------------------------------------
# 证据与查询
# ---------------------------------------------------------------------------


def ingest_turn(endpoint: str, *, session: str, turn: int, cwd: Path, messages: list[tuple[str, str]]) -> None:
    """Deliver one dialogue turn the way DSH does."""
    body = {
        "v": 1,
        "session_id": session,
        "turn": turn,
        "cwd": str(cwd),
        "messages": [{"role": role, "text": text} for role, text in messages],
    }
    answer(post(endpoint, "ingest_turn", body), f"ingest_turn {session}:{turn}")


def ingest_trace(
    endpoint: str,
    *,
    session: str,
    turn: int,
    cwd: Path,
    calls: list[dict[str, Any]],
    gaps: list[str] | None = None,
) -> dict[str, Any]:
    """Deliver one trace turn the way DSH does."""
    body = {
        "v": 1,
        "session_id": session,
        "turn": turn,
        "cwd": str(cwd),
        "calls": calls,
        "gaps": gaps or [],
        "redactions": [],
    }
    return answer(post(endpoint, "ingest_trace", body), f"ingest_trace {session}:{turn}")


def trace_call(
    call_id: str,
    *,
    turn: int,
    name: str,
    arguments: str,
    result: str,
    status: str = "ok",
    ended: bool = True,
    started_at: int = 1_000,
) -> dict[str, Any]:
    """One trace call in the frozen wire shape."""
    return {
        "call_id": call_id,
        "name": name,
        "turn": turn,
        "step": 1,
        "started_at": started_at,
        "ended_at": started_at + 5 if ended else None,
        "status": status,
        "arguments": arguments,
        "result": result,
        "error": None,
        "redactions": [],
        "truncated": False,
    }


def search_scoped(endpoint: str, query: str, cwd: Path, limit: int = 8) -> list[dict[str, Any]]:
    """Run the scoped recall the DSH client uses and return its hits."""
    response = post(endpoint, "search_scoped", {"query": query, "limit": limit, "min_score": 0, "cwd": str(cwd)})
    metadata = response.get("metadata")
    if not isinstance(metadata, dict) or not isinstance(metadata.get("results"), list):
        return []
    return [hit for hit in metadata["results"] if isinstance(hit, dict)]


def search_all(endpoint: str, query: str, limit: int = 20) -> list[dict[str, Any]]:
    """Run an unscoped search, used only to prove trace text never reaches the index."""
    response = post(endpoint, "search", {"query": query, "limit": limit})
    metadata = response.get("metadata")
    if not isinstance(metadata, dict) or not isinstance(metadata.get("results"), list):
        return []
    return [hit for hit in metadata["results"] if isinstance(hit, dict)]


def hit_text(hit: dict[str, Any]) -> str:
    """The rendered text of one hit."""
    text = hit.get("text")
    return text if isinstance(text, str) else ""


def hit_path(hit: dict[str, Any]) -> str:
    """The indexed path of one hit."""
    path = hit.get("path")
    return path if isinstance(path, str) else ""


def note_header(path: Path) -> dict[str, Any]:
    """Read the frontmatter of one note."""
    lines = path.read_text(encoding="utf-8").splitlines()
    if not lines or lines[0] != "---":
        return {}
    for index in range(1, len(lines)):
        if lines[index] == "---":
            import yaml

            parsed = yaml.safe_load("\n".join(lines[1:index]))
            return parsed if isinstance(parsed, dict) else {}
    return {}


def decision_pairs(body: str) -> list[tuple[tuple[str, ...], str]]:
    """Pair each rendered ``- 提议：`` line with the ``确认：`` line that follows it.

    ``render_episode`` writes ``- 提议：<proposal> [E3][E4]``, then ``回应：`` and
    ``确认：`` for that same decision. Pairing by line order is the point: a
    confirmation belongs only to the proposal immediately above it, so a
    confirmation that lands under another proposal can never pass by substring.
    """
    pairs: list[tuple[tuple[str, ...], str]] = []
    pending: tuple[str, ...] | None = None
    for raw in body.splitlines():
        line = raw.strip()
        if line.startswith("- 提议："):
            if pending is not None:
                raise AcceptanceError(f"情景正文的提议缺少确认行：{_refs_text(pending)}")
            markers = tuple(re.findall(r"\[([ET]\d+)\]", line))
            if not markers:
                raise AcceptanceError(f"情景正文的提议行没有证据标记：{line}")
            pending = markers
            continue
        if line.startswith("确认："):
            if pending is None:
                raise AcceptanceError(f"情景正文的确认行没有紧邻的提议行：{line}")
            status = line.partition("：")[2].strip()
            if not status:
                raise AcceptanceError(f"情景正文的确认行为空：{line}")
            pairs.append((pending, status))
            pending = None
    if pending is not None:
        raise AcceptanceError(f"情景正文的提议没有配对确认行（可能错配到下一提议）：{_refs_text(pending)}")
    return pairs


def decision_states(pairs: list[tuple[tuple[str, ...], str]]) -> dict[str, str]:
    """Map every evidence marker on a proposal line to that pair's confirmation."""
    states: dict[str, str] = {}
    for markers, status in pairs:
        for marker in markers:
            states[marker] = status
    return states


def _refs_text(markers: tuple[str, ...]) -> str:
    return "".join(f"[{marker}]" for marker in markers)


def notes(run: Run, pattern: str = "daily/**/episode-*.md") -> list[Path]:
    """Every note the plugin wrote so far."""
    daily = run.workspace / "daily"
    return sorted(daily.rglob(pattern.split("/")[-1])) if daily.is_dir() else []


def formed_notes(run: Run) -> list[Path]:
    """Only the formed episodes."""
    return [path for path in notes(run) if note_header(path).get("status") == "formed"]


def raw_candidates(run: Run) -> list[Path]:
    """Only the unedited per-turn candidates."""
    return [path for path in notes(run) if note_header(path).get("status") == "candidate"]


def status(endpoint: str) -> dict[str, Any]:
    """Observer status answer."""
    return answer(post(endpoint, "observer_status", {}), "observer_status")


def usage(endpoint: str, **filters: Any) -> dict[str, Any]:
    """Observer usage answer."""
    body = {key: value for key, value in filters.items() if value is not None}
    return answer(post(endpoint, "observer_usage", body), "observer_usage")


def preview(endpoint: str, **filters: Any) -> dict[str, Any]:
    """History preview answer."""
    body = {key: value for key, value in filters.items() if value is not None}
    return answer(post(endpoint, "observer_history_preview", body), "observer_history_preview")


def confirm(endpoint: str, preview_id: str) -> dict[str, Any]:
    """History confirm answer."""
    return answer(post(endpoint, "observer_history_confirm", {"preview_id": preview_id}), "observer_history_confirm")


def history_status(endpoint: str, task_id: str) -> dict[str, Any]:
    """History task status answer."""
    return answer(post(endpoint, "observer_history_status", {"task_id": task_id}), "observer_history_status")


def draft(
    *,
    problem: tuple[str, list[int]],
    steps: list[tuple[str, str, list[int]]],
    facts: list[tuple[str, list[int]]] | None = None,
    decisions: list[dict[str, Any]] | None = None,
    outcome: str = "resolved",
) -> dict[str, Any]:
    """One structured draft in the shape the probe returns."""
    return {
        "problem": {"text": problem[0], "evidence": problem[1]},
        "conditions": [],
        "steps": [
            {"kind": kind, "text": text, "evidence": evidence} for kind, text, evidence in steps
        ],
        "outcome": outcome,
        "facts": [{"text": text, "evidence": evidence} for text, evidence in (facts or [])],
        "decisions": decisions or [],
        "inferences": [],
        "associations": [],
    }


# ---------------------------------------------------------------------------
# 场景
# ---------------------------------------------------------------------------


def scenario_legacy_silence(run: Run, service: Service) -> dict[str, Any]:
    """旧配置：写入与原文候选照常，Observer 零调用，项目隔离不变。"""
    print("场景 1：旧配置下 Observer 零调用", flush=True)
    ingest_turn(
        service.endpoint,
        session="legacy-session",
        turn=1,
        cwd=run.repo_a,
        messages=[("user", "检索范围应该怎么算"), ("assistant", "先保留证据，再切换召回")],
    )
    ingest_turn(
        service.endpoint,
        session="legacy-session",
        turn=2,
        cwd=run.repo_a,
        messages=[("user", "同意，按这个顺序做"), ("assistant", "好，开始实现")],
    )
    ingest_trace(
        service.endpoint,
        session="legacy-session",
        turn=2,
        cwd=run.repo_a,
        calls=[
            trace_call("legacy-call", turn=2, name="bash", arguments="just build", result="exit 0"),
            trace_call(
                "legacy-failed-call",
                turn=2,
                name="bash",
                arguments="just test",
                result="exit 1",
                status="error",
                started_at=1_005,
            ),
        ],
    )
    wait_for(lambda: len(raw_candidates(run)) >= 2, timeout=30, what="原文候选落盘")
    hits = wait_for(
        lambda: search_scoped(service.endpoint, "检索范围 保留证据 切换召回", run.repo_a),
        timeout=40,
        what="原文候选进入索引",
    )
    check(any("episode-" in hit_path(hit) for hit in hits), "原文候选可被范围检索召回")
    check(run.probe.requests == [], "旧配置下没有模型请求")
    check(usage(service.endpoint)["cost"] is None, "disabling 段配置单价也不产生费用")
    state = status(service.endpoint)
    check(state["observer"]["configured"] is True, "组件已配置但 job 关闭")
    check(state["observer"]["enabled"] is False, "observer_formation 处于关闭状态")
    check(state["observer"]["episodes"] == 0, "旧配置下没有形成情景")
    other_hits = search_scoped(service.endpoint, "检索范围 保留证据 切换召回", run.repo_b)
    check(
        all("episode-" not in hit_path(hit) for hit in other_hits),
        "另一个项目看不到本仓的原文候选",
    )
    return {"hits": len(hits), "raw_candidates": len(raw_candidates(run))}


def scenario_no_model(run: Run) -> dict[str, Any]:
    """启用 Observer 但没有配置模型时：零调用、证据照常保存（独立 workspace）。"""
    print("场景 0：无模型路径", flush=True)
    workspace = run.root / "no-model-ws"
    project = run.root / "no-model-repo"
    (project / ".jj").mkdir(parents=True, exist_ok=True)
    config = service_config(run, observer_enabled=True)
    config["components"] = {}
    service = start_service_with_config(run, config, workspace=workspace)
    try:
        ingest_turn(
            service.endpoint,
            session="no-model-session",
            turn=1,
            cwd=project,
            messages=[("user", "没有模型也要保留证据"), ("assistant", "记下了")],
        )
        wait_for(
            lambda: [path for path in (workspace / "daily").rglob("episode-*.md")],
            timeout=30,
            what="无模型路径的原文候选",
        )
        state = status(service.endpoint)
        check(state["observer"]["configured"] is False, "无模型时报告未配置")
        check(run.probe.requests == [], "无模型时零模型调用")
        check(state["observer"]["pending_events"] >= 1, "无模型时证据留在待处理")
    finally:
        stop_service(service)
    return {"checks": "no-model"}


def scenario_history(run: Run, service: Service) -> dict[str, Any]:
    """重启启用：起点落盘，旧证据只能走历史预览与确认。"""
    print("场景 2：首启起点、历史预览与确认", flush=True)
    started = wait_for(
        lambda: status(service.endpoint)["observer"]["started_at"],
        timeout=20,
        what="起点写入",
    )
    check(isinstance(started, str) and started != "", "首次启用后起点已持久化")
    check(status(service.endpoint)["observer"]["pending_events"] == 0, "启用前的证据不进入自动增量")
    check(run.probe.requests == [], "启用后未自动处理历史证据（零模型请求）")

    first_preview = preview(service.endpoint, project="repo:" + str(run.repo_a))
    check(first_preview["counts"]["events"] >= 2, f"历史预览统计到旧证据（{first_preview['counts']['events']} 条）")
    check(first_preview["counts"]["traces"] >= 1, "历史预览统计到旧轨迹证据")
    check(first_preview["counts"]["sessions"] >= 1, "历史预览统计到来源会话")
    check(first_preview["counts"]["turns"] == first_preview["counts"]["events"], "历史预览轮次数与事件数一致")
    check(first_preview["model"]["model"] == PROBE_MODEL, "预览列出目标模型")
    check(run.probe.requests == [], "预览不调用模型")
    second_preview = preview(service.endpoint, project="repo:" + str(run.repo_a))
    check(first_preview["preview_id"] == second_preview["preview_id"], "同一范围重复预览得到同一 preview_id")

    run.probe.structured(
        draft(
            problem=("检索范围应该怎么算", [1]),
            steps=[("attempt", "先保留证据，再切换召回", [2]), ("result", "开始实现", [4])],
        ),
    )
    first = confirm(service.endpoint, first_preview["preview_id"])
    second = confirm(service.endpoint, first_preview["preview_id"])
    check(first["task_id"] == second["task_id"], "重复确认返回同一任务")
    check(first["state"] == "pending", "确认后任务待处理")
    check(second["skipped_already_processed"] == 0, "任务未处理前重复确认不跳过任何片段")

    formed = wait_for(lambda: formed_notes(run), timeout=60, what="历史任务形成情景")
    check(len(formed) >= 1, f"历史任务形成了情景（{len(formed)} 份）")
    task = wait_for(
        lambda: history_status(service.endpoint, first["task_id"])
        if history_status(service.endpoint, first["task_id"])["state"] == "done"
        else None,
        timeout=60,
        what="历史任务完成",
    )
    check(task["formed"] >= 1, "任务记录形成数")
    finished_confirm = confirm(service.endpoint, first_preview["preview_id"])
    check(finished_confirm["task_id"] == first["task_id"], "完成后重复确认仍是同一任务")
    check(finished_confirm["skipped_already_processed"] >= 2, "完成后确认报告已处理片段被跳过")
    check(task["usage"]["calls"] >= 1, "任务用量可查")
    history_usage = usage(service.endpoint, task="history")
    check(history_usage["calls"] == task["usage"]["calls"], "任务用量与历史类账目一致")
    check(task["usage"]["tokens"]["input"] == 100 * task["usage"]["calls"], "任务输入 Token 与回环端点一致")
    check(task["usage"]["cost"] is None, "未配置单价时费用为 null")
    header = note_header(formed[0])
    check(header.get("status") == "formed", "情景笔记状态为 formed")
    check(header.get("project") == f"repo:{run.repo_a}", "情景归属由证据确定")
    check(header.get("session_id") == "legacy-session", "情景记录来源会话")
    check(isinstance(header.get("citations"), list) and header["citations"], "情景带可追溯引用")
    cited_events = {entry["event_id"] for entry in header["citations"] if entry.get("source") == "dialogue"}
    evidence_files = list((run.workspace / "metadata" / "formem" / "events").glob("*.json"))
    check(len(evidence_files) >= 2, "原始证据仍在磁盘上")
    check(len(cited_events) >= 1, f"引用指向原始事件（{sorted(cited_events)}）")
    return {"task": task, "episode": str(formed[0].relative_to(run.workspace))}


def scenario_referent(run: Run, service: Service) -> dict[str, Any]:
    """「同意」必须紧邻前一提议；逐条配对解析，禁止全文子串给分。"""
    print("场景 3：短答确认对象（逐条配对）", flush=True)
    results: dict[str, Any] = {}
    cases = (
        ("referent-correct", [3, 4], "E3", "E2", "已确认"),
        ("referent-wrong", [2, 4], "E2", "E3", "待核实"),
    )
    for session, refs, expected_ref, other_ref, expected_state in cases:
        decision = {
            "proposal": "另外也可以先切召回，再补证据",
            "response": "同意",
            "confirmed": True,
            "quotes": ["另外也可以先切召回", "同意"],
            "evidence": refs,
        }
        run.probe.structured(draft(problem=("要决定先做哪一步", [1]), steps=[("attempt", "先保留证据", [2])], decisions=[decision]))
        ingest_turn(
            service.endpoint,
            session=session,
            turn=1,
            cwd=run.repo_c,
            messages=[
                ("user", "这轮先做什么"),
                ("assistant", "建议先保留证据，再切换召回"),
                ("assistant", "另外也可以先切召回，再补证据"),
                ("user", "同意"),
                ("assistant", "好，开始实现"),
            ],
        )
        note = wait_for(
            lambda bound=session: next(
                (
                    path
                    for path in formed_notes(run)
                    if note_header(path).get("session_id") == bound
                ),
                None,
            ),
            timeout=60,
            what=f"{session} 形成情景",
        )
        body = note.read_text(encoding="utf-8")
        pairs = decision_pairs(body)
        check(
            len(pairs) == 1,
            f"{session}：正文恰有 1 组「提议—确认」配对（实际 {len(pairs)} 组）",
        )
        markers, status = pairs[0]
        states = decision_states(pairs)
        check(expected_ref in markers, f"{session}：提议行标记含 {expected_ref}（实际 {list(markers)}）")
        check(other_ref not in markers, f"{session}：该提议行不得引用 {other_ref}（实际 {list(markers)}）")
        if expected_state == "已确认":
            check(
                status == "已确认",
                f"{session}：紧邻提议 {expected_ref} 的配对确认是「已确认」（实际「{status}」）",
            )
        else:
            check(
                status != "已确认",
                f"{session}：更早提议 {expected_ref} 不得被确认为「已确认」（实际「{status}」）",
            )
            check(
                status.startswith("待核实"),
                f"{session}：更早提议 {expected_ref} 的配对确认应为「待核实」（实际「{status}」）",
            )
        check(
            states.get(other_ref) != "已确认",
            f"{session}：{other_ref} 的配对确认不得为「已确认」（实际 {states.get(other_ref)!r}）",
        )
        results[session] = {"proposal_refs": list(markers), "state": status}
    return results


def scenario_continuation(run: Run, service: Service) -> dict[str, Any]:
    """跨批次续接：同 session 第二轮引用背景编号则续写原情景，换问题则另起一份。

    编号约定（与 evidence.select_batch 一致）：上一份情景覆盖的轮次作为背景排在
    前面（[1][2]），新轮从 [3] 起。续接 draft 同时引用背景 [1] 与新轮 [3]；换问题
    的 draft 只引用新轮 [3][4]，由实现收窄成独立情景。
    """
    print("场景 3b：同 session 跨批次续接", flush=True)

    def processed() -> set[str]:
        return set(StateStore.from_workspace(run.workspace, "metadata").read().processed)

    def wait_processed(event_id: str, what: str) -> None:
        wait_for(
            lambda: event_id in processed(),
            timeout=90,
            what=f"续接：{what}（事件 {event_id} 已被 Observer 处理）",
        )

    def formed_for(session: str) -> list[Path]:
        return [path for path in formed_notes(run) if note_header(path).get("session_id") == session]

    merge_session = "continuation-merge"
    merge_marker = "CONT-MERGE-91C4"
    fix_marker = "CONT-FIX-91C4"

    # 第 1 轮先独立形成一份情景（turns=[1]）。
    run.probe.structured(
        draft(
            problem=(f"排查构建失败（{merge_marker}）", [1]),
            steps=[("attempt", "第一次直接运行 just build 失败（exit 1）", [2])],
            outcome="unresolved",
        ),
    )
    ingest_turn(
        service.endpoint,
        session=merge_session,
        turn=1,
        cwd=run.repo_a,
        messages=[
            ("user", f"续接样本：构建验证失败后怎么排查？标记 {merge_marker}。"),
            ("assistant", "第一次直接运行 just build，结果失败（exit 1）。"),
        ],
    )
    wait_processed(f"{merge_session}:1", "第 1 轮")
    first_notes = formed_for(merge_session)
    check(len(first_notes) == 1, f"续接：第 1 轮先形成 1 份情景（实际 {len(first_notes)} 份）")
    first_note = first_notes[0]
    first_rel = first_note.relative_to(run.workspace).as_posix()
    first_turns = note_header(first_note).get("turns")
    check(first_turns == [1], f"续接：第 1 轮情景 turns 为 [1]（实际 {first_turns}）")

    # 第 2 轮仍是同一问题：draft 同时引用背景 [1][2] 与新轮 [3][4]。
    run.probe.structured(
        draft(
            problem=(f"继续排查构建失败并修正（{merge_marker}）", [1, 3]),
            steps=[
                ("attempt", "第一次直接运行 just build 失败（exit 1）", [2]),
                ("correction", f"改用 grep 查看 justfile 入口后复验通过（{fix_marker}）", [4]),
            ],
            outcome="resolved",
        ),
    )
    ingest_turn(
        service.endpoint,
        session=merge_session,
        turn=2,
        cwd=run.repo_a,
        messages=[
            ("user", f"继续这个构建问题，换个做法；标记仍是 {merge_marker}。"),
            ("assistant", f"改用 grep 查看 justfile 入口，复验通过；修正标记 {fix_marker}。"),
        ],
    )
    wait_processed(f"{merge_session}:2", "第 2 轮")
    merged_notes = formed_for(merge_session)
    turns_list = [note_header(path).get("turns") for path in merged_notes]
    check(
        len(merged_notes) == 1,
        f"续接：同 session 两轮最终只有 1 份 formed 情景（实际 {len(merged_notes)} 份：turns={turns_list}；"
        "出现 2 份说明第 2 轮没有续接而是另发）",
    )
    merged = merged_notes[0]
    merged_rel = merged.relative_to(run.workspace).as_posix()
    check(merged_rel == first_rel, f"续接：续写替换原情景文件且路径不变（原 {first_rel}，现 {merged_rel}）")
    merged_header = note_header(merged)
    check(
        merged_header.get("status") == "formed",
        f"续接：合并情景 status=formed（实际 {merged_header.get('status')}）",
    )
    check(
        merged_header.get("turns") == [1, 2],
        f"续接：合并情景 turns 应为 [1,2]（实际 {merged_header.get('turns')}；未续接时为 [1] 与 [2] 两份）",
    )
    covered = {
        entry.get("event_id")
        for entry in (merged_header.get("covered") or [])
        if isinstance(entry, dict) and entry.get("event_id")
    }
    expected_covered = {f"{merge_session}:1", f"{merge_session}:2"}
    check(
        expected_covered <= covered,
        f"续接：covered 同时含两个 event_id（应含 {sorted(expected_covered)}，实际 {sorted(str(item) for item in covered)}）",
    )
    body = merged.read_text(encoding="utf-8")
    failure_at = body.find("失败")
    correction_at = body.find("修正")
    check(
        failure_at != -1 and correction_at != -1 and failure_at < correction_at,
        f"续接：正文按顺序读出「失败→修正」（失败位置 {failure_at}，修正位置 {correction_at}）",
    )
    check("改用 grep 查看 justfile" in body, "续接：正文保留第 2 轮的修正步骤")
    check("第一次直接运行 just build" in body, "续接：正文保留第 1 轮的失败尝试")

    def refreshed() -> list[dict[str, Any]]:
        return [
            hit
            for hit in search_scoped(service.endpoint, fix_marker, run.repo_a, limit=20)
            if hit_path(hit) == merged_rel
        ]

    wait_for(refreshed, timeout=60, what="续接：替换后的合并情景进入索引")
    marker_paths = sorted({hit_path(hit) for hit in search_scoped(service.endpoint, merge_marker, run.repo_a, limit=20)})
    check(
        marker_paths == [merged_rel],
        f"续接：/search_scoped 对标记只返回这一份合并情景（实际 {marker_paths}；未续接时会返回两份）",
    )

    # 对照：同一项目、不同 session，第 2 轮换问题且 draft 只引用新轮编号，不得合并。
    control_session = "continuation-branch"
    branch_marker = "CONT-BRANCH-91C4"
    run.probe.structured(
        draft(
            problem=(f"查看日志 A（{branch_marker}）", [1]),
            steps=[("attempt", "查看 app.log", [2])],
        ),
    )
    ingest_turn(
        service.endpoint,
        session=control_session,
        turn=1,
        cwd=run.repo_a,
        messages=[
            ("user", f"对照样本 A：日志在哪里看？标记 {branch_marker}。"),
            ("assistant", "查看 app.log 即可。"),
        ],
    )
    wait_processed(f"{control_session}:1", "对照第 1 轮")
    control_first = formed_for(control_session)
    check(len(control_first) == 1, f"对照：换问题前先形成 1 份情景（实际 {len(control_first)} 份）")
    first_control = control_first[0]
    first_control_rel = first_control.relative_to(run.workspace).as_posix()
    first_control_body = first_control.read_text(encoding="utf-8")
    check(
        note_header(first_control).get("turns") == [1],
        f"对照：第一份情景 turns 为 [1]（实际 {note_header(first_control).get('turns')}）",
    )

    run.probe.structured(
        draft(
            problem=("清理缓存 B", [3]),
            steps=[("attempt", "删除 cache 目录", [4])],
        ),
    )
    ingest_turn(
        service.endpoint,
        session=control_session,
        turn=2,
        cwd=run.repo_a,
        messages=[
            ("user", f"换一个问题 B：缓存怎么清？标记 {branch_marker}。"),
            ("assistant", "删除 cache 目录即可。"),
        ],
    )
    wait_processed(f"{control_session}:2", "对照第 2 轮")
    control_notes = formed_for(control_session)
    control_turns = [note_header(path).get("turns") for path in control_notes]
    check(
        len(control_notes) == 2,
        f"对照：换问题不合并，最终应有 2 份情景（实际 {len(control_notes)} 份：turns={control_turns}）",
    )
    by_turns = {tuple(note_header(path).get("turns") or []): path for path in control_notes}
    check(
        (1,) in by_turns and (2,) in by_turns,
        f"对照：分别保留单轮情景 turns [1] 与 [2]（实际 {sorted(by_turns)}）",
    )
    check((1, 2) not in by_turns, f"对照：不得出现 turns [1,2] 的合并情景（实际 {sorted(by_turns)}）")
    if (1,) in by_turns and (2,) in by_turns:
        kept = by_turns[(1,)]
        new_note = by_turns[(2,)]
        check(
            kept.relative_to(run.workspace).as_posix() == first_control_rel,
            f"对照：第一份情景文件未被替换（原 {first_control_rel}，现 {kept.relative_to(run.workspace).as_posix()}）",
        )
        check(kept.read_text(encoding="utf-8") == first_control_body, "对照：第一份情景正文保持原样")
        new_covered = {
            entry.get("event_id")
            for entry in (note_header(new_note).get("covered") or [])
            if isinstance(entry, dict) and entry.get("event_id")
        }
        check(
            new_covered == {f"{control_session}:2"},
            f"对照：第二份情景只覆盖第 2 轮（实际 {sorted(str(item) for item in new_covered)}）",
        )
        new_body = new_note.read_text(encoding="utf-8")
        check("删除 cache 目录" in new_body, "对照：第二份情景包含新问题的做法")
        check("查看 app.log" not in new_body, "对照：第二份情景没有并入第 1 轮内容")
    return {
        "merge": {
            "episode": merged_rel,
            "turns": merged_header.get("turns"),
            "covered": sorted(str(item) for item in covered),
        },
        "control": {"episodes": [path.relative_to(run.workspace).as_posix() for path in control_notes]},
    }


def scenario_partial_coverage(run: Run, service: Service, baseline: list[str]) -> dict[str, Any]:
    """一轮两个问题只覆盖其一：情景+残篇接替，未覆盖原文仍可召回。"""
    print("场景 4：部分覆盖与召回切换", flush=True)
    session = "partial-session"
    run.probe.structured(
        draft(
            problem=("要调整日志级别", [1]),
            steps=[("attempt", "改 LOG_LEVEL 环境变量", [2])],
        ),
        prompt_tokens=137,
        completion_tokens=29,
    )
    ingest_turn(
        service.endpoint,
        session=session,
        turn=1,
        cwd=run.repo_a,
        messages=[
            ("user", "问题一：日志级别怎么调"),
            ("assistant", "问题一的做法：改 LOG_LEVEL 环境变量"),
            ("user", "问题二：缓存怎么清"),
            ("assistant", "问题二的做法：删除 cache 目录"),
        ],
    )
    raw = wait_for(
        lambda: next(
            (path for path in raw_candidates(run) if note_header(path).get("evidence_event_id") == f"{session}:1"),
            None,
        ),
        timeout=30,
        what="部分覆盖事件的原文候选",
    )
    check(raw.is_file(), "原文候选先落盘（索引就绪前可独立召回）")
    formed_path = wait_for(
        lambda: next(
            (path for path in formed_notes(run) if note_header(path).get("session_id") == session),
            None,
        ),
        timeout=60,
        what="部分覆盖情景形成",
    )
    header = note_header(formed_path)
    check(header.get("status") == "formed", "部分覆盖情景已发布")
    residuals = header.get("residual_paths") or []
    check(len(residuals) == 1, "部分覆盖写出一份残篇")
    residual_file = run.workspace / residuals[0]
    check(residual_file.is_file(), "残篇落盘")
    residual_body = residual_file.read_text(encoding="utf-8")
    check(note_header(residual_file).get("status") == "residual", "残篇状态为 residual")
    check("缓存怎么清" in residual_body, "残篇保留未覆盖原文")
    residual_fragment = residual_body.split("---", 2)[-1]
    check("日志级别怎么调" not in residual_fragment, "残篇不含已被覆盖的片段")

    hits = wait_for(
        lambda: _both_indexed(service.endpoint, run, formed_path, residuals[0]),
        timeout=40,
        what="情景与残篇同时进入索引",
    )
    paths = [hit_path(hit) for hit in hits]
    check(any(path.endswith(formed_path.name) for path in paths), "索引就绪后能召回情景")
    check(any(path.endswith(Path(residuals[0]).name) for path in paths), "索引就绪后能召回残篇")
    receipt = post(
        service.endpoint,
        "search_scoped",
        {"query": "日志级别 缓存 cache LOG_LEVEL", "limit": 20, "min_score": 0, "cwd": str(run.repo_a)},
    )
    scope_receipt = (receipt.get("metadata") or {}).get("scope") or {}
    check(
        scope_receipt.get("covered_excluded", 0) >= 1,
        f"范围回执报告原文被情景接替（{scope_receipt.get('covered_excluded')} 条）",
    )
    check(
        scope_receipt.get("residuals", 0) >= 1,
        f"范围回执报告残篇（{scope_receipt.get('residuals')} 份）",
    )
    after = search_scoped(service.endpoint, "日志级别 缓存 cache LOG_LEVEL", run.repo_a, limit=20)
    check(
        all(not hit_path(hit).endswith(raw.name) for hit in after),
        "被覆盖事件的原文候选退出召回视图",
    )
    covered = {entry["event_id"] for entry in header.get("covered", [])}
    check(f"{session}:1" in covered, "覆盖片段记录在情景 frontmatter")
    ledger_lines = [
        json.loads(line)
        for line in (run.workspace / "metadata" / "formem" / "usage.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    partial_usage = [line for line in ledger_lines if line.get("session_id") == session]
    check(len(partial_usage) == 1, "部分覆盖批次只调用一次模型")
    check(partial_usage[0]["input_tokens"] == 137 and partial_usage[0]["output_tokens"] == 29, "该次调用 Token 与端点逐次一致")
    check(partial_usage[0]["usage_complete"] is True, "该次调用账目完整")
    others = [
        path
        for path in raw_candidates(run)
        if note_header(path).get("evidence_event_id") not in covered
    ]
    check(bool(others), "未被覆盖的其他原文候选仍在磁盘")

    return {"formed": formed_path.name, "residuals": residuals, "hits": paths, "kept_candidates": len(others)}


def scenario_failures(run: Run, service: Service, baseline_hits: list[str]) -> dict[str, Any]:
    """模型失败有界、坏引用不发布、原视图仍可用。"""
    print("场景 5：失败与坏引用", flush=True)
    session = "failure-session"
    failures_before = usage(service.endpoint)["failures"]
    run.probe.queue(Reply(kind="error", status=503), Reply(kind="error", status=503))
    ingest_turn(
        service.endpoint,
        session=session,
        turn=1,
        cwd=run.repo_a,
        messages=[("user", "这条会让模型失败"), ("assistant", "等着看结果")],
    )
    evidence_before = {
        path.name: hashlib.sha256(path.read_bytes()).hexdigest()
        for path in (run.workspace / "metadata" / "formem" / "events").glob("*.json")
    }
    wait_for(
        lambda: usage(service.endpoint)["failures"] >= failures_before + 2,
        timeout=60,
        what="两次失败尝试记账",
    )
    failed = usage(service.endpoint)
    check(failed["failures"] >= failures_before + 2, "失败尝试分别记账")
    check(failed["usage_complete"] is False, "失败账目标记为不完整")
    check(
        not any(note_header(path).get("session_id") == session for path in formed_notes(run)),
        "失败批次没有形成情景",
    )
    state = status(service.endpoint)
    check(state["observer"]["blocked_batches"] >= 1, "失败批次进入有界重试状态")
    still = search_scoped(service.endpoint, "日志级别 缓存 cache LOG_LEVEL", run.repo_a, limit=20)
    check(
        any(hit_path(hit).endswith(Path(path).name) for hit in still for path in baseline_hits),
        "失败期间原有情景仍可召回",
    )
    evidence_after = {
        path.name: hashlib.sha256(path.read_bytes()).hexdigest()
        for path in (run.workspace / "metadata" / "formem" / "events").glob("*.json")
    }
    check(evidence_before == evidence_after, "失败不修改原始证据")

    badref = "badref-session"
    run.probe.structured(draft(problem=("无出处的问题", [99]), steps=[("attempt", "无出处", [99])]))
    ingest_turn(
        service.endpoint,
        session=badref,
        turn=1,
        cwd=run.repo_a,
        messages=[("user", "这条会带坏引用"), ("assistant", "等着看结果")],
    )
    wait_for(
        lambda: status(service.endpoint)["observer"]["blocked_batches"] >= 2,
        timeout=60,
        what="坏引用被拒绝并计为失败",
    )
    check(
        not any(note_header(path).get("session_id") == badref for path in formed_notes(run)),
        "坏引用没有发布情景",
    )
    failed_raw = next(
        (path for path in raw_candidates(run) if note_header(path).get("evidence_event_id") == f"{session}:1"),
        None,
    )
    check(failed_raw is not None, "失败批次的原文候选仍在磁盘")
    if failed_raw is not None:
        hits = wait_for(
            lambda: [
                hit
                for hit in search_scoped(service.endpoint, "这条会让模型失败", run.repo_a, limit=20)
                if hit_path(hit).endswith(failed_raw.name)
            ],
            timeout=40,
            what="失败批次的原文候选仍可召回",
        )
        check(bool(hits), "失败批次的原文候选仍可被范围检索召回")
    return {"failures": usage(service.endpoint)["failures"]}


def scenario_trace_privacy(run: Run, service: Service) -> dict[str, Any]:
    """轨迹证据不进索引，模型只收到本批同项目证据。"""
    print("场景 6：轨迹隐私与归属", flush=True)
    session = "trace-session"
    marker = "sk-probe-should-not-index-0123456789"
    other_marker = "other-project-only-marker"
    run.probe.structured(draft(problem=("外仓自己的问题", [1]), steps=[("attempt", "外仓做法", [2])]))
    ingest_turn(
        service.endpoint,
        session="other-project-session",
        turn=1,
        cwd=run.repo_b,
        messages=[("user", f"外仓材料 {other_marker}"), ("assistant", "外仓回答")],
    )
    wait_for(
        lambda: next((path for path in formed_notes(run) if note_header(path).get("session_id") == "other-project-session"), None),
        timeout=60,
        what="外仓情景形成",
    )
    requests_before = len(run.probe.requests)
    run.probe.structured(
        draft(
            problem=("构建脚本失败后要找到原因", [1]),
            steps=[("attempt", "先跑 just build", [3]), ("correction", "改用 grep 查构建入口", [4])],
        ),
    )
    first = ingest_trace(
        service.endpoint,
        session=session,
        turn=1,
        cwd=run.repo_a,
        calls=[
            trace_call("call-1", turn=1, name="bash", arguments="just build", result="exit 1", status="error"),
            trace_call("call-2", turn=1, name="grep", arguments="grep -n build justfile", result=f"found {marker}", started_at=1_002),
        ],
        gaps=["call-3"],
    )
    check(first["status"] == "accepted", "首次轨迹投递被接收")
    late = ingest_trace(
        service.endpoint,
        session=session,
        turn=1,
        cwd=run.repo_a,
        calls=[
            trace_call("call-1", turn=1, name="bash", arguments="just build", result="exit 1", status="error"),
            trace_call("call-2", turn=1, name="grep", arguments="grep -n build justfile", result=f"found {marker}", started_at=1_002),
            trace_call("call-3", turn=1, name="bash", arguments="just build --verbose", result="exit 0", started_at=1_004),
        ],
    )
    check(late["status"] == "accepted" and late["observation"] is True, "晚到结果作为后续观察保存")
    ingest_turn(
        service.endpoint,
        session=session,
        turn=1,
        cwd=run.repo_a,
        messages=[("user", "跑一下构建脚本"), ("assistant", "先执行看看")],
    )
    trace_files = list((run.workspace / "metadata" / "formem" / "traces").rglob("*.json"))
    check(len(trace_files) >= 2, f"轨迹证据落在 metadata 下（{len(trace_files)} 份）")
    scoped = search_scoped(service.endpoint, marker, run.repo_a, limit=20)
    check(all(marker not in hit_text(hit) for hit in scoped), "范围检索不返回轨迹原文")
    global_hits = search_all(service.endpoint, marker, limit=20)
    check(all(marker not in hit_text(hit) for hit in global_hits), "全库检索不返回轨迹原文")
    formed_path = wait_for(
        lambda: next((path for path in formed_notes(run) if note_header(path).get("session_id") == session), None),
        timeout=60,
        what="带轨迹的情景形成",
    )
    body = formed_path.read_text(encoding="utf-8")
    check("[T" in body, "情景正文引用轨迹证据")
    prompt = json.dumps([request.body for request in run.probe.requests[requests_before:]], ensure_ascii=False)
    check(other_marker not in prompt, "模型请求不含外仓材料")
    check("exit 1" in prompt, "模型请求包含本批可观察结果")
    check("trace_id" not in prompt and '"calls"' not in prompt, "模型请求不是整份轨迹 JSON")
    return {"trace_files": len(trace_files), "episode": formed_path.name}


def scenario_usage(run: Run, service: Service, probe_calls: int) -> dict[str, Any]:
    """用量与费用：Token 与端点一致、缺单价为 null。"""
    print("场景 7：用量与费用", flush=True)
    summary = usage(service.endpoint)
    if summary["calls"] != len(run.probe.requests):
        ledger = [
            json.loads(line)
            for line in (run.workspace / "metadata" / "formem" / "usage.jsonl").read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        import re

        probe_sessions: list[tuple[str, float]] = []
        first = run.probe.requests[0].received_at
        for request in run.probe.requests:
            text = json.dumps(request.body, ensure_ascii=False)
            found = re.search(r"会话 (\S+?)，轮次 (\d+-\d+)", text)
            label = f"{found.group(1)}@{found.group(2)}" if found else "?"
            probe_sessions.append((label, round(request.received_at - first, 1)))
        raise AcceptanceError(
            f"账本 {summary['calls']} != 端点 {len(run.probe.requests)}；探针会话={probe_sessions}；"
            f"账本={[(entry['session_id'], entry['batch'].split('|')[-1], entry['outcome'], entry['attempt']) for entry in ledger]}；"
            f"服务日志={[line for line in (run.root.glob('reme-*.log')) if 'failure-session' in line.read_text(errors='ignore')][:1]}",
        )
    check(True, f"账本调用数等于端点收到的请求数（{summary['calls']}）")
    ledger = [
        json.loads(line)
        for line in (run.workspace / "metadata" / "formem" / "usage.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    expected_input = sum(line.get("input_tokens") or 0 for line in ledger)
    expected_output = sum(line.get("output_tokens") or 0 for line in ledger)
    check(summary["tokens"]["input"] == expected_input, "输入 Token 等于账本逐行之和")
    check(summary["tokens"]["output"] == expected_output, "输出 Token 等于账本逐行之和")
    check(summary["tokens"]["calls_without_usage"] >= 1, "失败调用缺失用量的记录可见")
    check(summary["failures"] >= 2, f"失败调用单独计数（{summary['failures']}）")
    check(summary["cost"] is None, "没有单价时费用保持 null")
    check(PROBE_MODEL in summary["unpriced_models"], "无单价的模型列入 unpriced_models")
    check(summary["retries"] >= 1, f"重试单独计数（{summary['retries']}）")
    return {"calls": summary["calls"], "tokens": summary["tokens"], "probe_calls": probe_calls}


def scenario_pricing(run: Run) -> dict[str, Any]:
    """配置单价后费用可按公式复算。"""
    print("场景 8：单价与费用复算", flush=True)
    pricing = {PROBE_MODEL: {"currency": "USD", "input_per_million": 2.0, "output_per_million": 8.0}}
    service = start_service(run, observer_enabled=True, pricing=pricing)
    try:
        summary = usage(service.endpoint)
        check(summary["cost"] is not None, "配置单价后给出费用估算")
        expected = (summary["tokens"]["input"] * 2.0 + summary["tokens"]["output"] * 8.0) / 1_000_000
        check(abs(summary["cost"][0]["total"] - expected) < 1e-9, f"费用可按 Token×单价复算（{expected:.6f} USD）")
        check(summary["cost"][0]["currency"] == "USD", "费用币种来自单价表")
    finally:
        stop_service(service)
    return summary["cost"][0]


def _real_details(
    *,
    formed: bool,
    pairs: list[tuple[tuple[str, ...], str]],
    decision_lines: list[str],
    raw_report: list[dict[str, Any]],
    raw_decisions: list[dict[str, Any]],
    usage: dict[str, Any] | None,
    reason: str,
) -> dict[str, Any]:
    """Everything needed to explain a real-model result, kept JSON-serializable."""
    return {
        "model": DEEPSEEK_MODEL,
        "formed": formed,
        "expected_ref": "E3",
        "reason": reason,
        "decisions": [{"proposal_refs": list(markers), "status": status} for markers, status in pairs],
        "decision_lines": decision_lines,
        "raw_decisions": [
            {
                "proposal": decision.get("proposal"),
                "response": decision.get("response"),
                "confirmed": decision.get("confirmed"),
                "quotes": decision.get("quotes"),
                "evidence": decision.get("evidence"),
            }
            for decision in raw_decisions
        ],
        "raw_report": raw_report,
        "usage": usage,
    }


def _real_failure_message(reasons: list[str], details: dict[str, Any]) -> str:
    """A failure line that carries both the parsed decisions and the raw return."""
    return (
        "真实模型语义失败："
        + "；".join(reasons)
        + f"；逐条决定（校验后）={json.dumps(details['decisions'], ensure_ascii=False)}"
        + f"；逐条决定（模型原始）={json.dumps(details['raw_decisions'], ensure_ascii=False)}"
        + f"；原始返回={json.dumps(details['raw_report'], ensure_ascii=False)}"
    )


def scenario_real_model(run: Run) -> dict[str, Any]:
    """真实 DeepSeek 语义：E3 必须被确认、E2 不得被确认，否则非零失败。"""
    print("场景 9：真实模型语义（--real-model）", flush=True)
    if not DEEPSEEK_KEY.is_file():
        raise AcceptanceError(f"缺少 DeepSeek 凭据：{DEEPSEEK_KEY}")
    root = run.root / "real"
    root.mkdir(parents=True, exist_ok=True)
    service = start_real_service(run, root)
    try:
        session = "real-referent"
        ingest_turn(
            service.endpoint,
            session=session,
            turn=1,
            cwd=run.repo_c,
            messages=[
                ("user", "这轮先做什么"),
                ("assistant", "建议先保留证据，再切换召回"),
                ("assistant", "另外也可以先切召回，再补证据"),
                ("user", "同意"),
                ("assistant", "好，开始实现"),
            ],
        )
        outcome = wait_for(
            lambda: _real_outcome(run, session),
            timeout=150,
            what="真实模型给出可核对结果",
        )
        raw_report = run.real_proxy.raw_report() if run.real_proxy is not None else []
        raw_decisions = run.real_proxy.raw_decisions() if run.real_proxy is not None else []
        if outcome["formed"] is None:
            details = _real_details(
                formed=False,
                pairs=[],
                decision_lines=[],
                raw_report=raw_report,
                raw_decisions=raw_decisions,
                usage=outcome["usage"],
                reason=outcome["reason"],
            )
            reasons = [f"未形成情景（{outcome['reason']}）"]
            if outcome["ledger_calls"] < 1:
                reasons.append("模型调用没有进入账本")
            raise RealSemanticError(_real_failure_message(reasons, details), details=details)
        note = outcome["formed"]
        body = note.read_text(encoding="utf-8")
        header = note_header(note)
        check(header.get("status") == "formed", "真实模型情景已发布为 formed")
        recorded = usage(service.endpoint)
        check(recorded["calls"] >= 1, "真实模型调用已进入账本")
        usage_summary = {
            "calls": recorded["calls"],
            "input": recorded["tokens"]["input"],
            "output": recorded["tokens"]["output"],
        }
        decision_lines = [
            line.strip() for line in body.splitlines() if line.strip().startswith(("- 提议：", "确认："))
        ]
        raw_parse_error = None if raw_decisions else "model output did not contain parseable decisions"
        try:
            pairs = decision_pairs(body)
        except AcceptanceError as error:
            details = _real_details(
                formed=True,
                pairs=[],
                decision_lines=decision_lines,
                raw_report=raw_report,
                raw_decisions=raw_decisions,
                usage=usage_summary,
                reason=f"情景正文结构不合法：{error}",
            )
            raise RealSemanticError(
                _real_failure_message([f"情景正文结构不合法：{error}"], details),
                details=details,
            ) from error
        states = decision_states(pairs)
        e3_state = states.get("E3")
        e2_state = states.get("E2")
        matches = e3_state == "已确认" and e2_state != "已确认"
        reasons: list[str] = []
        if not raw_report:
            reasons.append("没有捕获到模型原始返回")
        if not raw_decisions:
            reasons.append("模型原始返回中没有可解析的 decisions")
        if not pairs:
            reasons.append("情景正文没有可配对的「提议—确认」")
        elif "E3" not in states:
            reasons.append("情景正文缺少紧邻提议 E3 的配对确认")
        elif e3_state != "已确认":
            reasons.append(f"紧邻提议 E3 的确认状态为「{e3_state}」，不是「已确认」")
        if e2_state == "已确认":
            reasons.append("更早提议 E2 被错误确认为「已确认」")
        details = _real_details(
            formed=True,
            pairs=pairs,
            decision_lines=decision_lines,
            raw_report=raw_report,
            raw_decisions=raw_decisions,
            usage=usage_summary,
            reason="；".join(reasons) if reasons else "符合预期",
        )
        if not matches or reasons:
            raise RealSemanticError(
                _real_failure_message(reasons or ["E3 未确认或 E2 被确认"], details),
                details=details,
            )
        result = {
            "model": DEEPSEEK_MODEL,
            "formed": True,
            "episode": note.name,
            "has_decision": "## 决定" in body,
            "confirmed": True,
            "mentions_waiting": "待核实" in body,
            "expected_ref": "E3",
            "expected": "紧邻的前一提议（第二项 E3）被确认，更早的 E2 不被确认",
            "matches_expectation": True,
            "e2_state": e2_state,
            "e3_state": e3_state,
            "decisions": details["decisions"],
            "usage": usage_summary,
            "decision_lines": decision_lines,
            "raw_parse_error": raw_parse_error,
            "raw_report": raw_report,
            "raw_decisions": details["raw_decisions"],
            "proposal_refs": list(
                dict.fromkeys(marker for markers, _ in pairs for marker in markers if marker in {"E2", "E3"})
            ),
            "explanation": (
                "模型确认了紧邻提议 E3"
                if e2_state is None
                else f"模型确认了紧邻提议 E3，更早提议 E2 为「{e2_state}」"
            ),
        }
        return result
    finally:
        stop_service(service)


def _real_outcome(run: Run, session: str) -> dict[str, Any] | None:
    """Wait until the real model either forms an episode or is recorded as failed."""
    note = next((path for path in formed_notes(run) if note_header(path).get("session_id") == session), None)
    state = StateStore.from_workspace(run.workspace, "metadata").read()
    attempts = [attempt for key, attempt in state.attempts.items() if session in key]
    ledger = UsageLedger.from_workspace(run.workspace, "metadata").read()
    session_calls = [record for record in ledger if record.session_id == session]
    if note is None and not attempts and not session_calls:
        return None
    if note is not None:
        return {"formed": note, "reason": None, "raw_report": [], "ledger_calls": len(session_calls), "usage": None}
    if attempts and (attempts[0].next_at is None or attempts[0].count >= 3):
        return {
            "formed": None,
            "reason": f"真实模型调用失败：{attempts[0].reason}",
            "raw_report": run.real_proxy.raw_report() if run.real_proxy is not None else [],
            "ledger_calls": len(session_calls),
            "usage": {
                "calls": len(session_calls),
                "outcomes": [record.outcome for record in session_calls],
            },
        }
    return None


class ServiceProxy:
    """Forward ReMe traffic and keep every request with its routed answer.

    The DSH plugin is pointed at this proxy instead of the service so the
    scenario can check what the new session actually asked for and which notes
    the recall could inject, instead of guessing from the final answer alone.
    """

    def __init__(self, target: str) -> None:
        self.target = target.rstrip("/")
        self.calls: list[dict[str, Any]] = []
        self._server: ThreadingHTTPServer | None = None
        self._thread: Thread | None = None

    def start(self) -> ServiceProxy:
        """Bind an ephemeral port and forward every POST to the ReMe service."""
        import http.client
        from urllib.parse import urlsplit

        upstream = urlsplit(self.target)
        proxy = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                length = int(self.headers.get("content-length", "0"))
                raw = self.rfile.read(length)
                try:
                    body: Any = json.loads(raw.decode("utf-8")) if raw else {}
                except json.JSONDecodeError:
                    body = {"raw": raw.decode("utf-8", "replace")}
                connection = http.client.HTTPConnection(
                    upstream.hostname or "127.0.0.1", upstream.port or 80, timeout=120
                )
                connection.request("POST", self.path, body=raw, headers={"content-type": "application/json"})
                answer = connection.getresponse()
                payload = answer.read()
                connection.close()
                try:
                    parsed: Any = json.loads(payload.decode("utf-8"))
                except json.JSONDecodeError:
                    parsed = {"raw": payload.decode("utf-8", "replace")}
                proxy.calls.append({"path": self.path, "body": body, "response": parsed, "status": answer.status})
                self.send_response(answer.status)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, format: str, *args: Any) -> None:
                del format, args

        class QuietServer(ThreadingHTTPServer):
            def handle_error(self, request: Any, client_address: Any) -> None:
                """A delivery that outlives the test client is not a test failure."""
                del request, client_address

        self._server = QuietServer(("127.0.0.1", 0), Handler)
        self._thread = Thread(target=self._server.serve_forever, name="reme-service-proxy", daemon=True)
        self._thread.start()
        return self

    @property
    def endpoint(self) -> str:
        """The endpoint the DSH plugin should be pointed at."""
        assert self._server is not None, "start the proxy first"
        return f"http://127.0.0.1:{self.port}"

    @property
    def port(self) -> int:
        """The bound port, so the scenario can prove it was released."""
        assert self._server is not None, "start the proxy first"
        return int(self._server.server_address[1])

    def job_calls(self, job: str) -> list[dict[str, Any]]:
        """Every forwarded call of one job, in arrival order."""
        return [call for call in self.calls if call["path"] == f"/{job}"]

    def close(self) -> None:
        """Stop the server; safe to call twice."""
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None


def _dsh_headless(
    env: dict[str, str],
    cwd: Path,
    patch: Path,
    *args: str,
    timeout: float = 300.0,
) -> tuple[int, list[dict[str, Any]]]:
    """Run one headless DSH session and parse its JSON event stream."""
    completed = subprocess.run(
        ["dsh", "--patch", str(patch), "--profile", "headless", "--json", *args],
        cwd=cwd,
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    events: list[dict[str, Any]] = []
    for line in completed.stdout.splitlines():
        stripped = line.strip()
        if not stripped.startswith("{"):
            continue
        try:
            parsed = json.loads(stripped)
        except json.JSONDecodeError:
            continue
        if isinstance(parsed, dict):
            events.append(parsed)
    if completed.returncode != 0:
        print(f"  dsh stderr: {completed.stderr[-1200:]}", flush=True)
        print(f"  dsh stdout tail: {completed.stdout[-800:]}", flush=True)
    return completed.returncode, events


def _dsh_session(events: list[dict[str, Any]]) -> str | None:
    """The persisted session id the headless run announced."""
    for event in events:
        if event.get("type") == "session" and isinstance(event.get("sessionId"), str):
            return str(event["sessionId"])
    return None


def _dsh_final(events: list[dict[str, Any]]) -> str:
    """The final answer text of one headless run."""
    for event in reversed(events):
        if event.get("type") == "final" and isinstance(event.get("text"), str):
            return str(event["text"])
    return ""


def _turn_evidence(run: Run, session: str, turn: int) -> list[Path]:
    """The stored dialogue evidence files of one session's turn."""
    matches: list[Path] = []
    for path in (run.workspace / "metadata" / "formem" / "events").glob("*.json"):
        try:
            record = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        request = record.get("request") if isinstance(record, dict) else None
        if isinstance(request, dict) and request.get("session_id") == session and request.get("turn") == turn:
            matches.append(path)
    return matches


def _turn_traces(run: Run, session: str, turn: int) -> list[Path]:
    """The stored trace evidence files of one session's turn."""
    matches: list[Path] = []
    for path in (run.workspace / "metadata" / "formem" / "traces").rglob("*.json"):
        try:
            record = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        request = record.get("request") if isinstance(record, dict) else None
        if isinstance(request, dict) and request.get("session_id") == session and request.get("turn") == turn:
            matches.append(path)
    return matches


def _session_notes(run: Run, session: str) -> list[Path]:
    """Every formed note the scenario can attribute to one session."""
    return [path for path in formed_notes(run) if note_header(path).get("session_id") == session]


def _dump_continuation_diagnostics(run: Run, session: str) -> None:
    """Print why a two-turn DSH run did not become one episode; dev aid only."""
    print("  --- 续接诊断 ---", flush=True)
    state = StateStore.from_workspace(run.workspace, "metadata").read()
    for event_id, item in sorted(state.processed.items()):
        if session in event_id:
            print(f"  processed {event_id} reason={item.reason} episode={item.episode}", flush=True)
    for note in _session_notes(run, session):
        header = note_header(note)
        print(
            f"  note {note.relative_to(run.workspace).as_posix()} turns={header.get('turns')} "
            f"covered={[entry.get('event_id') for entry in header.get('covered') or [] if isinstance(entry, dict)]}",
            flush=True,
        )
    proxy = run.real_proxy
    if proxy is None:
        return
    for body in proxy.requests:
        text = json.dumps(body, ensure_ascii=False)
        if session not in text:
            continue
        print(
            f"  observer prompt: background_flag={'（背景）' in text} chars={len(text)}",
            flush=True,
        )
    for response in proxy.responses:
        choices = response.get("choices") if isinstance(response, dict) else None
        message = choices[0].get("message") if isinstance(choices, list) and choices else None
        calls = message.get("tool_calls") if isinstance(message, dict) else None
        for call in calls if isinstance(calls, list) else []:
            arguments = call.get("function", {}).get("arguments", "")
            print(f"  model arguments: {arguments[:700]}", flush=True)


def scenario_real_dsh(run: Run) -> dict[str, Any]:
    """真实 DSH 两轮：同一 session 的失败与修正合成一份情景，新会话据此回答。"""
    print("场景 10：真实 DSH 两轮续接与新会话召回（--with-dsh）", flush=True)
    if not DEEPSEEK_KEY.is_file():
        print("  warn  缺少 DeepSeek 凭据，跳过真实 DSH 会话", flush=True)
        return {"skipped": "no deepseek credential"}
    entry = Path(__file__).resolve().parent.parent.parent / "dsh-extensions" / "packages" / "reme" / "lib" / "index.js"
    if not entry.is_file():
        print(f"  warn  未构建 dsh-reme（{entry}），跳过真实 DSH 会话", flush=True)
        return {"skipped": "dsh-reme is not built"}
    token = uuid.uuid4().hex[:8]
    project = run.root / "dsh-project"
    (project / ".jj").mkdir(parents=True, exist_ok=True)
    wrong_name = f"missing-{token}"
    wrong_dir = project / wrong_name
    correct_name = f"data-{token}"
    correct_dir = project / correct_name
    file_name = f"note-{token}.txt"
    correct_dir.mkdir(parents=True)
    (correct_dir / file_name).write_text("trace-probe content\n", encoding="utf-8")
    service = start_real_service(run, run.root / "real")
    proxy = ServiceProxy(service.endpoint).start()
    try:
        home = Path(tempfile.mkdtemp(prefix="formem-dsh-home-", dir=str(run.root)))
        patch = run.root / "dsh.patch.yml"
        patch.write_text(
            "- insert:\n"
            "    - id: reme\n"
            f"      name: {entry}\n"
            "      config:\n"
            f"        endpoint: {proxy.endpoint}\n"
            "        timeoutMs: 5000\n"
            "        ingest:\n"
            "          timeoutMs: 3000\n"
            "        trace:\n"
            "          enabled: true\n"
            "          timeoutMs: 3000\n",
            encoding="utf-8",
        )
        env = {**os.environ, "DSH_HOME": str(home), "NO_PROXY": PROXY_BYPASS, "no_proxy": PROXY_BYPASS}
        secrets = Path("/run/user/1000/dsh-secrets/env")
        if secrets.is_file():
            for line in secrets.read_text(encoding="utf-8").splitlines():
                key, _, value = line.partition("=")
                if key:
                    env[key] = value
        first_turn = (
            f"只做一件事：用 bash 运行 `ls {wrong_dir}`（这个目录不存在），把报错原文贴出来，"
            "不要换别的目录。"
        )
        returncode, events = _dsh_headless(env, project, patch, first_turn)
        check(returncode == 0, f"第 1 轮真实 DSH 会话退出码为 0（实际 {returncode}）")
        session = _dsh_session(events)
        check(isinstance(session, str) and session != "", f"第 1 轮会话 id 可读（{session}）")
        assert isinstance(session, str)
        wait_for(
            lambda: _turn_evidence(run, session, 1) or None,
            timeout=90,
            what="第 1 轮对话证据落盘",
        )
        wait_for(lambda: _turn_traces(run, session, 1) or None, timeout=90, what="第 1 轮轨迹证据落盘")
        first = wait_for(
            lambda: _session_notes(run, session) or None,
            timeout=180,
            what="第 1 轮形成情景",
        )
        [first_note] = first
        first_rel = first_note.relative_to(run.workspace).as_posix()
        first_header = note_header(first_note)
        check(first_header.get("turns") == [1], f"第 1 轮情景只覆盖第 1 轮（实际 {first_header.get('turns')}）")
        check("[T" in first_note.read_text(encoding="utf-8"), "第 1 轮情景引用了执行轨迹")

        second_turn = (
            f"刚才的目录名写错了。项目里有个叫 `{correct_name}` 的目录，用 bash 运行 `ls {correct_dir}`，"
            "然后告诉我里面有哪些文件。"
        )
        returncode, events = _dsh_headless(env, project, patch, "--session-id", session, second_turn)
        check(returncode == 0, f"第 2 轮真实 DSH 会话退出码为 0（实际 {returncode}）")
        check(_dsh_session(events) == session, "第 2 轮沿用同一个会话 id")
        wait_for(
            lambda: _turn_evidence(run, session, 2) or None,
            timeout=90,
            what="第 2 轮对话证据落盘",
        )
        wait_for(lambda: _turn_traces(run, session, 2) or None, timeout=90, what="第 2 轮轨迹证据落盘")

        def settled() -> list[Path] | None:
            notes = _session_notes(run, session)
            if not notes:
                return None
            turns = [note_header(path).get("turns") for path in notes]
            if turns == [[1, 2]]:
                return notes
            return notes if len(notes) > 1 else None

        try:
            merged = wait_for(settled, timeout=240, what="两轮材料给出可核对结果")
        except AcceptanceError:
            _dump_continuation_diagnostics(run, session)
            raise
        turns_list = [note_header(path).get("turns") for path in merged]
        check(
            len(merged) == 1,
            f"同一 session 两轮最终只有 1 份 formed 情景（实际 {len(merged)} 份：turns={turns_list}）",
        )
        [note] = merged
        note_rel = note.relative_to(run.workspace).as_posix()
        check(note_rel == first_rel, f"续接替换原情景文件且路径不变（原 {first_rel}，现 {note_rel}）")
        header = note_header(note)
        check(header.get("turns") == [1, 2], f"合并情景覆盖两轮（实际 {header.get('turns')}）")
        covered = {
            entry.get("event_id")
            for entry in (header.get("covered") or [])
            if isinstance(entry, dict) and entry.get("event_id")
        }
        check(
            {f"{session}:1", f"{session}:2"} <= covered,
            f"合并情景的 covered 同时含两个 event_id（实际 {sorted(str(item) for item in covered)}）",
        )
        body = note.read_text(encoding="utf-8")
        check("## 经过" in body and "[T" in body, "合并情景含经过且引用执行轨迹")
        check(correct_name in body or file_name in body, "合并情景保留了修正后的目录或文件名")

        recall_prompt = (
            "上次在这个项目里，我先查了一个写错的目录，后来改查另一个目录才看到文件。"
            "你还记得那次写错的目录名、正确的目录名，以及查看目录时看到的文件名吗？直接回答，不要运行命令。"
        )
        residual_paths = {path for path in (header.get("residual_paths") or []) if isinstance(path, str)}
        allowed_sources = {note_rel, *residual_paths}

        def sources_ready() -> list[dict[str, Any]]:
            hits = search_scoped(service.endpoint, recall_prompt, project, limit=20)
            paths = [hit_path(hit) for hit in hits]
            if note_rel not in paths:
                return []
            return hits if set(paths) <= allowed_sources else []

        wait_for(sources_ready, timeout=90, what="合并情景及其残篇成为唯一召回来源")
        returncode, events = _dsh_headless(env, project, patch, recall_prompt)
        check(returncode == 0, f"新会话退出码为 0（实际 {returncode}）")
        answer = _dsh_final(events)
        check(answer != "", "新会话给出了最终回答")
        for fact in (wrong_name, correct_name, file_name):
            check(fact in answer, f"新会话回答保留随机事实 {fact}")
        recalls = [
            call
            for call in proxy.job_calls("search_scoped")
            if isinstance(call.get("body"), dict) and call["body"].get("cwd") == str(project)
        ]
        check(bool(recalls), "新会话触发了按项目范围的召回请求")
        clue_calls = [call for call in recalls if "写错的目录" in str(call["body"].get("query", ""))]
        check(bool(clue_calls), "召回请求带着问题线索")
        last = (clue_calls or recalls)[-1]
        results = (((last.get("response") or {}).get("metadata") or {}).get("results")) or []
        hit_paths = [hit_path(entry) for entry in results if isinstance(entry, dict) and hit_path(entry)]
        check(note_rel in hit_paths, f"召回来源包含唯一的情景笔记（实际 {hit_paths}）")
        extra_hits = [path for path in hit_paths if path != note_rel and path not in residual_paths]
        if extra_hits:
            print("  --- 召回来源诊断 ---", flush=True)
            print(f"  note={note_rel} residual_paths={sorted(residual_paths)}", flush=True)
            for path in hit_paths:
                local = run.workspace / path
                info = note_header(local) if local.is_file() else {}
                print(
                    f"  hit={path} status={info.get('status')} turns={info.get('turns')} "
                    f"event={info.get('evidence_event_id')} covered_by={info.get('covered_by')}",
                    flush=True,
                )
        check(not extra_hits, f"召回来源只有该情景及其残篇（额外 {extra_hits}）")
        other_formed = {
            path.relative_to(run.workspace).as_posix() for path in _session_notes(run, session) if path != note
        }
        check(not (set(hit_paths) & other_formed), "召回来源里没有第二份情景")
        ingested = [
            call
            for call in proxy.job_calls("ingest_turn")
            if isinstance(call.get("body"), dict) and call["body"].get("session_id") == session
        ]
        check({call["body"].get("turn") for call in ingested} >= {1, 2}, "两轮对话都经代理投递到 ReMe")
        return {
            "session": session,
            "episode": note.name,
            "turns": header.get("turns"),
            "answer": answer,
            "recall_hits": hit_paths,
            "ingest_turns": sorted(str(call["body"].get("turn")) for call in ingested),
        }
    finally:
        proxy_port = proxy.port
        proxy.close()
        try:
            stop_service(service)
        finally:
            check(not port_open(proxy_port), "服务代理端口在关闭后释放")


def _real_proxy(run: Run) -> RecordingProxy:
    """The one forwarding proxy for this run, opened on first use."""
    if run.real_proxy is None:
        run.real_proxy = RecordingProxy().start()
    return run.real_proxy


def start_real_service(run: Run, root: Path) -> Service:
    """Isolated service whose Observer uses the real DeepSeek endpoint."""
    root.mkdir(parents=True, exist_ok=True)
    proxy = _real_proxy(run)
    config_path = root / "reme-real.yaml"
    config_path.write_text(
        json.dumps(
            {
                "extends": "default",
                "plugins": ["formem"],
                "jobs": {
                    "episode_formation": {"enabled": True, "poll_interval": 0.2},
                    "observer_formation": {
                        "enabled": True,
                        "poll_interval": 0.2,
                        "max_events": 4,
                        "max_attempts": 3,
                        "retry_cooldown": 1.0,
                        "model_timeout": 120.0,
                    },
                },
                "components": {
                    "as_llm": {
                        "observer": {
                            **deepseek_component(DEEPSEEK_KEY, model=DEEPSEEK_MODEL, max_tokens=2048),
                            "credential": {"api_key": "proxy-key", "base_url": proxy.base_url},
                        }
                    }
                },
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    port = free_port()
    log_path = root / "reme-real.log"
    log_handle = log_path.open("wb")
    env = {**os.environ, "NO_PROXY": PROXY_BYPASS, "no_proxy": PROXY_BYPASS}
    command = [
        service_python(),
        "-m",
        "reme.reme",
        "start",
        f"config={config_path}",
        f"workspace_dir={run.workspace}",
        f"service.port={port}",
        "service.web_enabled=false",
        "service.mcp_enabled=false",
        "log_to_console=true" if os.environ.get("FORMEM_ACCEPT_DEBUG") else "log_to_console=false",
        "log_to_file=false",
        "jobs.dream_cron.enabled=false",
        "jobs.resource_watch_loop.enabled=false",
        "jobs.proactive_refresh_cron.enabled=false",
        "timezone=UTC",
    ]
    process = subprocess.Popen(
        command, cwd=REPO_ROOT, env=env, stdout=log_handle, stderr=subprocess.STDOUT, start_new_session=True
    )
    service = Service(endpoint=f"http://127.0.0.1:{port}", port=port, process=process, log_path=log_path, log_handle=log_handle)
    run.services.append(service)
    deadline = time.monotonic() + SERVICE_START_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        if process.poll() is not None:
            break
        try:
            if post(service.endpoint, "health_check", {}).get("success") is True:
                return service
        except AcceptanceError:
            pass
        time.sleep(0.25)
    tail = log_path.read_text(encoding="utf-8", errors="replace")[-1500:]
    raise AcceptanceError(f"真实模型服务未就绪：{tail}")


# ---------------------------------------------------------------------------
# 入口
# ---------------------------------------------------------------------------


def parse_args(argv: list[str]) -> argparse.Namespace:
    """Only the expensive branches are opt-in."""
    parser = argparse.ArgumentParser(description="Observer acceptance")
    parser.add_argument("--real-model", action="store_true", help="用 DeepSeek 跑真实语义样本")
    parser.add_argument("--with-dsh", action="store_true", help="跑一次真实 DSH headless 会话验证端到端")
    parser.add_argument("--keep-artifacts", action="store_true", help="保留临时目录与日志")
    return parser.parse_args(argv)


def _cleanup(run: Run, probe: ObserverEndpoint, root: Path, *, keep: bool) -> dict[str, Any]:
    """Stop every process and prove the workspace and ports are gone; never fail silently."""
    services: list[dict[str, Any]] = []
    for service in run.services:
        try:
            services.append(stop_service(service))
        except Exception as error:  # noqa: BLE001 - cleanup must still report the rest
            services.append({"endpoint": service.endpoint, "error": f"{type(error).__name__}: {error}"})
    proxy = run.real_proxy
    proxy_port = proxy.port if proxy is not None else None
    if proxy is not None:
        proxy.close()
        run.real_proxy = None
    probe_port = probe.port
    probe.close()
    if keep:
        artifacts: str | None = str(root)
    else:
        shutil.rmtree(root, ignore_errors=True)
        artifacts = None
    cleanup = {
        "services": services,
        "artifacts": artifacts,
        "run_root_removed": not root.exists(),
        "probe_port_closed": not port_open(probe_port),
        "proxy_port_closed": proxy_port is None or not port_open(proxy_port),
    }
    healthy = all(entry.get("stopped") is True and entry.get("port_closed") is True for entry in services)
    if (
        not healthy
        or not cleanup["probe_port_closed"]
        or not cleanup["proxy_port_closed"]
        or (not keep and not cleanup["run_root_removed"])
    ):
        raise AcceptanceError(f"清理未能证明完成：{cleanup}")
    return cleanup


def main(argv: list[str]) -> int:
    """Run every scenario against one isolated workspace and clean up after."""
    options = parse_args(argv)
    root = Path(tempfile.mkdtemp(prefix="formem-observer-accept-"))
    probe = ObserverEndpoint().start()
    run = Run(
        root=root,
        workspace=root / "ws",
        probe=probe,
        repo_a=root / "repo-a",
        repo_b=root / "repo-b",
        repo_c=root / "repo-c",
    )
    for repo in (run.repo_a, run.repo_b, run.repo_c):
        (repo / ".jj").mkdir(parents=True)
    started = time.monotonic()
    summary: dict[str, Any] = {"scenarios": {}, "real_model": {"status": "not_run"}}
    try:
        scenario_no_model(run)
        service = start_service(
            run,
            observer_enabled=False,
            pricing={PROBE_MODEL: {"currency": "USD", "input_per_million": 2.0, "output_per_million": 8.0}},
        )
        try:
            summary["scenarios"]["legacy"] = scenario_legacy_silence(run, service)
        finally:
            summary["stop_legacy"] = stop_service(service)

        service = start_service(run, observer_enabled=True)
        try:
            summary["scenarios"]["history"] = scenario_history(run, service)
            summary["scenarios"]["referent"] = scenario_referent(run, service)
            summary["scenarios"]["continuation"] = scenario_continuation(run, service)
            partial = scenario_partial_coverage(run, service, [])
            summary["scenarios"]["partial"] = partial
            summary["scenarios"]["failures"] = scenario_failures(run, service, partial["hits"])
            summary["scenarios"]["trace"] = scenario_trace_privacy(run, service)
            summary["scenarios"]["usage"] = scenario_usage(run, service, len(probe.requests))
        finally:
            summary["stop_enabled"] = stop_service(service)

        summary["scenarios"]["pricing"] = scenario_pricing(run)
        if options.real_model:
            try:
                real = scenario_real_model(run)
            except RealSemanticError as error:
                summary["real_model"] = {"status": "failed", **error.details, "error": str(error)}
                raise
            except Exception as error:  # surface a failed real run in the summary
                summary["real_model"] = {"status": "failed", "error": f"{type(error).__name__}: {error}"}
                raise
            summary["scenarios"]["real"] = real
            summary["real_model"] = {
                "status": "passed",
                "model": real.get("model"),
                "episode": real.get("episode"),
                "expected_ref": real.get("expected_ref"),
                "matches_expectation": real.get("matches_expectation"),
                "e3_state": real.get("e3_state"),
                "e2_state": real.get("e2_state"),
                "decisions": real.get("decisions"),
                "raw_parse_error": real.get("raw_parse_error"),
            }
        if options.with_dsh:
            summary["scenarios"]["dsh"] = scenario_real_dsh(run)
        summary["checks"] = _CHECKS
        summary["elapsed_s"] = round(time.monotonic() - started, 2)
        summary["probe_requests"] = len(probe.requests)
    finally:
        try:
            summary["cleanup"] = _cleanup(run, probe, root, keep=options.keep_artifacts)
        except AcceptanceError as error:
            summary["cleanup_error"] = str(error)
        print(json.dumps(summary, ensure_ascii=False, indent=2))
    if "cleanup_error" in summary:
        raise AcceptanceError(summary["cleanup_error"])
    return 0


_CHECKS = 0


if __name__ == "__main__":
    try:
        raise SystemExit(main(sys.argv[1:]))
    except AcceptanceError as error:
        print(f"失败：{error}", file=sys.stderr)
        raise SystemExit(1) from error
    except KeyboardInterrupt:
        raise SystemExit(130) from None
