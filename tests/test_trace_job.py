"""Tests for the ``ingest_trace`` job: validation, idempotency and subsequent observations."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from reme.components.application_context import ApplicationContext

from formem.trace import TraceStore
from formem.trace_job import IngestTraceJob

START_MS = 1_700_000_000_000


def _call(**overrides: Any) -> dict[str, Any]:
    """Build one valid completed call payload."""
    call: dict[str, Any] = {
        "call_id": "call-1",
        "name": "bash",
        "turn": 7,
        "step": 2,
        "seq": 11,
        "started_at": START_MS,
        "ended_at": START_MS + 250,
        "status": "ok",
        "arguments": '{"cmd": "uv run pytest"}',
        "result": "12 passed",
        "error": None,
        "meta": {"exit_code": 0},
        "redactions": [],
        "truncated": False,
    }
    call.update(overrides)
    return call


def _pending_call(call_id: str = "call-1", **overrides: Any) -> dict[str, Any]:
    """Build one still-pending call: no observable result yet."""
    pending: dict[str, Any] = {
        "call_id": call_id,
        "ended_at": None,
        "status": "unknown",
        "result": "",
        "error": None,
        "seq": None,
        "started_at": None,
        "meta": None,
    }
    pending.update(overrides)
    return _call(**pending)


def _payload(*calls: dict[str, Any], **overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "v": 1,
        "session_id": "session-1",
        "turn": 7,
        "cwd": "/work/project",
        "calls": list(calls) if calls else [_call()],
        "gaps": [],
    }
    payload.update(overrides)
    return payload


def _store(app_context: ApplicationContext) -> TraceStore:
    return TraceStore.from_workspace(app_context.app_config.workspace_dir, app_context.app_config.metadata_dir)


def _job(app_context: ApplicationContext) -> IngestTraceJob:
    return IngestTraceJob(name="ingest_trace", app_context=app_context)


def _trace_files(app_context: ApplicationContext) -> list[str]:
    root = _store(app_context).root
    if not root.is_dir():
        return []
    workspace = Path(app_context.app_config.workspace_dir)
    return sorted(path.relative_to(workspace).as_posix() for path in root.rglob("*.json"))


async def test_valid_delivery_is_accepted_and_stored(app_context: ApplicationContext) -> None:
    payload = _payload()

    response = await _job(app_context)(**payload)

    assert response.success is True
    assert response.answer == {"trace_id": "session-1:7", "status": "accepted", "observation": False}
    records = _store(app_context).scan().records
    assert [record.trace_id for record in records] == ["session-1:7"]
    assert records[0].request_payload() == payload
    assert len(_trace_files(app_context)) == 1


async def test_duplicate_delivery_returns_duplicate_and_keeps_one_file(app_context: ApplicationContext) -> None:
    job = _job(app_context)

    first = await job(**_payload())
    second = await job(**_payload())

    assert first.success is True
    assert first.answer == {"trace_id": "session-1:7", "status": "accepted", "observation": False}
    assert second.success is True
    assert second.answer == {"trace_id": "session-1:7", "status": "duplicate", "observation": False}
    assert len(_trace_files(app_context)) == 1
    view = _store(app_context).scan().views[0]
    assert view.observations == 1
    assert view.received_at == view.observed_at


async def test_invalid_payload_is_rejected_without_storing(app_context: ApplicationContext) -> None:
    payload = _payload()
    payload["v"] = True

    response = await _job(app_context)(**payload)

    assert response.success is False
    assert str(response.answer).startswith("invalid trace payload: ")
    assert _store(app_context).scan().records == ()
    assert _trace_files(app_context) == []


async def test_observation_is_accepted_and_reported_as_an_observation(app_context: ApplicationContext) -> None:
    job = _job(app_context)
    pending = _payload(
        _pending_call("call-1", started_at=START_MS, seq=11, meta={"exit_code": 0}),
        gaps=["call-1"],
    )
    resolved = _payload(_call(result="done"))

    first = await job(**pending)
    second = await job(**resolved)

    assert first.success is True
    assert first.answer == {"trace_id": "session-1:7", "status": "accepted", "observation": False}
    assert second.success is True
    assert second.answer == {"trace_id": "session-1:7", "status": "accepted", "observation": True}
    scan = _store(app_context).scan()
    assert [record.trace_id for record in scan.records] == ["session-1:7", "session-1:7"]
    assert len(_trace_files(app_context)) == 2
    view = scan.views[0]
    assert view.observations == 2
    assert view.calls[0].result == "done"
    assert view.calls[0].ended_at == START_MS + 250
    assert view.gaps == ()
    assert view.received_at <= view.observed_at
