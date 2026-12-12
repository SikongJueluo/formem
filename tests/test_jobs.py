"""Tests for the two ReMe jobs: evidence intake and asynchronous candidate formation."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import pytest
from reme.components.application_context import ApplicationContext

import formem.candidate
from formem.candidate import candidate_relative_path
from formem.events import EventStore, RawEvent
from formem.jobs import DEFAULT_POLL_INTERVAL_SECONDS, EpisodeFormationJob, IngestTurnJob

IngestPayload = Callable[..., dict[str, Any]]
WaitUntil = Callable[..., Awaitable[None]]


def _store(app_context: ApplicationContext) -> EventStore:
    return EventStore.from_workspace(app_context.app_config.workspace_dir, app_context.app_config.metadata_dir)


def _workspace(app_context: ApplicationContext) -> Path:
    return Path(app_context.app_config.workspace_dir)


def _candidates(app_context: ApplicationContext) -> list[Path]:
    return sorted(_workspace(app_context).rglob("episode-*.md"))


def _ingest(app_context: ApplicationContext) -> IngestTurnJob:
    return IngestTurnJob(name="ingest_turn", app_context=app_context)


def _formation(app_context: ApplicationContext, **kwargs: Any) -> EpisodeFormationJob:
    return EpisodeFormationJob(
        name="episode_formation",
        app_context=app_context,
        poll_interval=0.01,
        **kwargs,
    )


def test_default_poll_interval_is_explicit() -> None:
    assert DEFAULT_POLL_INTERVAL_SECONDS == 1.0


async def test_ingest_stores_evidence_and_returns_accepted(
    app_context: ApplicationContext,
    ingest_payload: IngestPayload,
) -> None:
    response = await _ingest(app_context)(**ingest_payload())

    assert response.success is True
    assert response.answer == {"event_id": "session-1:7", "status": "accepted"}
    events = _store(app_context).scan().events
    assert [event.event_id for event in events] == ["session-1:7"]
    assert events[0].request_payload() == ingest_payload()
    assert _candidates(app_context) == []


async def test_duplicate_delivery_returns_the_same_identity(
    app_context: ApplicationContext,
    ingest_payload: IngestPayload,
) -> None:
    job = _ingest(app_context)

    first = await job(**ingest_payload())
    second = await job(**ingest_payload())

    assert second.answer == first.answer
    assert len(_store(app_context).scan().events) == 1


async def test_conflicting_delivery_is_rejected_without_replacing_evidence(
    app_context: ApplicationContext,
    ingest_payload: IngestPayload,
) -> None:
    job = _ingest(app_context)
    await job(**ingest_payload())

    response = await job(**ingest_payload(messages=[{"role": "user", "text": "不同内容"}]))

    assert response.success is False
    assert "session-1:7" in str(response.answer)
    assert _store(app_context).scan().events[0].messages[0].text == "label alpha: 把构建脚本迁到 just"


async def test_invalid_delivery_is_rejected_without_evidence(
    app_context: ApplicationContext,
    ingest_payload: IngestPayload,
) -> None:
    payload = ingest_payload()
    payload["v"] = 2

    response = await _ingest(app_context)(**payload)

    assert response.success is False
    assert _store(app_context).scan().events == ()


async def test_ingest_returns_before_the_candidate_is_formed(
    app_context: ApplicationContext,
    ingest_payload: IngestPayload,
    monkeypatch: pytest.MonkeyPatch,
    wait_until: WaitUntil,
) -> None:
    formation = _formation(app_context)
    gate = asyncio.Event()
    entered = asyncio.Event()
    real_form_pending = formation._form_pending

    async def blocked_form_pending() -> int:
        entered.set()
        await gate.wait()
        return await real_form_pending()

    monkeypatch.setattr(formation, "_form_pending", blocked_form_pending)
    await formation.start()
    try:
        await asyncio.wait_for(entered.wait(), timeout=5)

        response = await asyncio.wait_for(_ingest(app_context)(**ingest_payload()), timeout=1.0)

        assert response.success is True
        assert len(_store(app_context).scan().events) == 1
        assert _candidates(app_context) == []

        gate.set()
        await wait_until(lambda: len(_candidates(app_context)) == 1)
    finally:
        gate.set()
        await formation.close()


async def test_formation_job_forms_a_searchable_candidate(
    app_context: ApplicationContext,
    ingest_payload: IngestPayload,
    wait_until: WaitUntil,
) -> None:
    event = RawEvent.from_request(ingest_payload())
    _store(app_context).save(event)
    formation = _formation(app_context)
    await formation.start()
    try:
        await wait_until(lambda: len(_candidates(app_context)) == 1)
    finally:
        await formation.close()

    candidate = _candidates(app_context)[0]
    assert candidate.relative_to(_workspace(app_context)).as_posix() == candidate_relative_path(event, "daily")
    body = candidate.read_text(encoding="utf-8")
    assert "未验证" in body
    assert "token beta" in body


async def test_formation_job_notices_evidence_delivered_while_running(
    app_context: ApplicationContext,
    ingest_payload: IngestPayload,
    wait_until: WaitUntil,
) -> None:
    formation = _formation(app_context)
    await formation.start()
    try:
        await _ingest(app_context)(**ingest_payload())
        await wait_until(lambda: len(_candidates(app_context)) == 1)
    finally:
        await formation.close()


async def test_restarting_formation_does_not_duplicate_candidates(
    app_context: ApplicationContext,
    ingest_payload: IngestPayload,
    wait_until: WaitUntil,
) -> None:
    event = RawEvent.from_request(ingest_payload())
    _store(app_context).save(event)

    for _ in range(2):
        formation = _formation(app_context)
        await formation.start()
        try:
            await wait_until(lambda: len(_candidates(app_context)) == 1)
        finally:
            await formation.close()

    assert len(_candidates(app_context)) == 1


async def test_failed_candidate_write_keeps_evidence_and_recovers(
    app_context: ApplicationContext,
    ingest_payload: IngestPayload,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    event = RawEvent.from_request(ingest_payload())
    _store(app_context).save(event)
    formation = _formation(app_context)
    real_write_atomic = formem.candidate.write_atomic

    def failing_write_atomic(path: Path, content: str) -> None:
        raise OSError("transient disk failure")

    monkeypatch.setattr(formem.candidate, "write_atomic", failing_write_atomic)
    with pytest.raises(OSError):
        await formation._form_pending()
    assert _candidates(app_context) == []
    assert [stored.event_id for stored in _store(app_context).scan().events] == [event.event_id]

    monkeypatch.setattr(formem.candidate, "write_atomic", real_write_atomic)
    assert await formation._form_pending() == 1
    assert len(_candidates(app_context)) == 1


async def test_supervisor_retries_after_a_transient_formation_failure(
    app_context: ApplicationContext,
    ingest_payload: IngestPayload,
    monkeypatch: pytest.MonkeyPatch,
    wait_until: WaitUntil,
) -> None:
    _store(app_context).save(RawEvent.from_request(ingest_payload()))
    formation = _formation(app_context, backoff_base=0.01, backoff_cap=0.05)
    real_write_atomic = formem.candidate.write_atomic
    calls = {"count": 0}

    def flaky_write_atomic(path: Path, content: str) -> None:
        calls["count"] += 1
        if calls["count"] == 1:
            raise OSError("transient disk failure")
        real_write_atomic(path, content)

    monkeypatch.setattr(formem.candidate, "write_atomic", flaky_write_atomic)
    await formation.start()
    try:
        await wait_until(lambda: len(_candidates(app_context)) == 1, timeout=10)
    finally:
        await formation.close()

    assert calls["count"] >= 2
    assert len(_store(app_context).scan().events) == 1


async def test_unreadable_evidence_does_not_block_other_candidates(
    app_context: ApplicationContext,
    ingest_payload: IngestPayload,
    wait_until: WaitUntil,
) -> None:
    store = _store(app_context)
    store.save(RawEvent.from_request(ingest_payload()))
    store.root.mkdir(parents=True, exist_ok=True)
    (store.root / "corrupt.json").write_text("{not json", encoding="utf-8")
    formation = _formation(app_context)
    await formation.start()
    try:
        await wait_until(lambda: len(_candidates(app_context)) == 1)
    finally:
        await formation.close()
