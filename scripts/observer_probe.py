"""Loopback model endpoint used by ``scripts/accept-observer.py``.

The Observer calls a named OpenAI-compatible model. For controlled acceptance
this module serves that protocol on 127.0.0.1: it records exactly what left the
process, returns whatever structured payload the scenario wants, and can fail or
delay on purpose. Real semantic runs swap the endpoint for the DeepSeek API; the
component configuration shape stays the same.

Nothing here reads user memory or real credentials.
"""

from __future__ import annotations

import json
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Self

DEFAULT_MODEL = "probe-observer"


@dataclass
class Reply:
    """One canned answer for the next model request."""

    kind: str = "structured"
    payload: dict[str, Any] | None = None
    status: int = 200
    text: str = ""
    delay: float = 0.0
    prompt_tokens: int = 100
    completion_tokens: int = 20
    cache_hit_tokens: int = 0
    usage: bool = True


@dataclass
class RequestRecord:
    """One request the endpoint received, with the prompt it carried."""

    body: dict[str, Any]
    received_at: float


@dataclass
class ObserverEndpoint:
    """A thread-hosted chat-completions double with a scripted reply queue."""

    host: str = "127.0.0.1"
    replies: deque[Reply] = field(default_factory=deque)
    requests: list[RequestRecord] = field(default_factory=list)
    allow_extra: bool = False
    _server: ThreadingHTTPServer | None = field(default=None, init=False, repr=False)
    _thread: threading.Thread | None = field(default=None, init=False, repr=False)

    def start(self) -> Self:
        """Bind an ephemeral port and serve in a background thread."""
        endpoint = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                length = int(self.headers.get("content-length", "0"))
                raw = self.rfile.read(length)
                try:
                    body = json.loads(raw.decode("utf-8"))
                except json.JSONDecodeError:
                    body = {"raw": raw.decode("utf-8", "replace")}
                with _LOCK:
                    endpoint.requests.append(RequestRecord(body=body, received_at=time.monotonic()))
                    reply = endpoint.replies.popleft() if endpoint.replies else Reply(kind="text")
                if reply.delay:
                    time.sleep(reply.delay)
                if reply.kind == "error":
                    self._send(reply.status, {"error": {"message": "probe failure", "type": "probe_error"}})
                    return
                self._send(200, endpoint._completion(reply, body))

            def log_message(self, format: str, *args: Any) -> None:
                """Keep the acceptance output clean."""
                del format, args

            def _send(self, status: int, payload: dict[str, Any]) -> None:
                encoded = json.dumps(payload).encode("utf-8")
                self.send_response(status)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)

        self._server = ThreadingHTTPServer((self.host, 0), Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, name="observer-probe", daemon=True)
        self._thread.start()
        return self

    @property
    def port(self) -> int:
        """The bound port, for building the component's ``base_url``."""
        assert self._server is not None, "start the endpoint first"
        return int(self._server.server_address[1])

    @property
    def base_url(self) -> str:
        """The OpenAI-compatible base URL the model component should be given."""
        return f"http://{self.host}:{self.port}/v1"

    def queue(self, *replies: Reply) -> None:
        """Script the next answers in order."""
        self.replies.extend(replies)

    def structured(self, payload: dict[str, Any], **overrides: Any) -> Reply:
        """Queue one valid structured answer."""
        reply = Reply(kind="structured", payload=payload, **overrides)
        self.replies.append(reply)
        return reply

    def close(self) -> None:
        """Stop the server; safe to call twice."""
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None

    def __enter__(self) -> Self:
        return self.start()

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    def _completion(self, reply: Reply, body: dict[str, Any]) -> dict[str, Any]:
        model = str(body.get("model", DEFAULT_MODEL))
        message: dict[str, Any]
        if reply.kind == "structured":
            message = {
                "role": "assistant",
                "content": None,
                "tool_calls": [
                    {
                        "id": "probe-call",
                        "type": "function",
                        "function": {
                            "name": "generate_structured_output",
                            "arguments": json.dumps(reply.payload or {}, ensure_ascii=False),
                        },
                    },
                ],
            }
        elif reply.kind == "missing_field":
            message = {
                "role": "assistant",
                "content": None,
                "tool_calls": [
                    {
                        "id": "probe-call",
                        "type": "function",
                        "function": {"name": "generate_structured_output", "arguments": json.dumps({"problem": {}})},
                    },
                ],
            }
        else:
            message = {"role": "assistant", "content": reply.text or "不是结构化结果"}
        completion: dict[str, Any] = {
            "id": "probe-completion",
            "object": "chat.completion",
            "created": int(time.time()),
            "model": model,
            "choices": [{"index": 0, "finish_reason": "stop", "message": message}],
        }
        if reply.usage:
            completion["usage"] = {
                "prompt_tokens": reply.prompt_tokens,
                "completion_tokens": reply.completion_tokens,
                "total_tokens": reply.prompt_tokens + reply.completion_tokens,
                "prompt_cache_hit_tokens": reply.cache_hit_tokens,
            }
        return completion


def observer_component(
    base_url: str,
    *,
    model: str = DEFAULT_MODEL,
    max_retries: int = 0,
    max_tokens: int = 4096,
) -> dict[str, Any]:
    """The ``components.as_llm.observer`` row for one endpoint.

    ``max_retries: 0`` is deliberate: it is what makes the recorded usage an
    exact count instead of a lower bound.
    """
    return {
        "backend": "deepseek",
        "model": model,
        "stream": False,
        "max_retries": max_retries,
        # The OpenAI client retries 5xx on its own by default. That repeat is
        # invisible to the ledger, so exact accounting needs it off.
        "client_kwargs": {"max_retries": 0},
        "credential": {"api_key": "probe-key", "base_url": base_url},
        "parameters": {"thinking_enable": False, "max_tokens": max_tokens},
    }


def deepseek_component(
    key_path: Path,
    *,
    model: str,
    base_url: str = "https://api.deepseek.com",
    max_retries: int = 0,
    max_tokens: int = 4096,
) -> dict[str, Any]:
    """The same row for the real DeepSeek endpoint; the key is read at run time."""
    return {
        "backend": "deepseek",
        "model": model,
        "stream": False,
        "max_retries": max_retries,
        "client_kwargs": {"max_retries": 0},
        "credential": {"api_key": key_path.read_text(encoding="utf-8").strip(), "base_url": base_url},
        "parameters": {"thinking_enable": False, "max_tokens": max_tokens},
    }


_LOCK = threading.Lock()
