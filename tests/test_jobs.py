"""Tests for the two ReMe jobs: evidence intake and asynchronous candidate formation."""

from __future__ import annotations

import asyncio
import threading
import time
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from reme.components.application_context import ApplicationContext

import formem.jobs
from formem.candidate import candidate_relative_path
from formem.events import EventStore, RawEvent
from formem.jobs import EpisodeFormationJob, IngestTurnJob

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


def _expected_path(app_context: ApplicationContext, event: RawEvent) -> str:
    return candidate_relative_path(event, app_context.app_config.daily_dir, app_context.app_config.timezone)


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


async def test_ingest_returns_while_candidate_formation_is_blocked(
    app_context: ApplicationContext,
    ingest_payload: IngestPayload,
    monkeypatch: pytest.MonkeyPatch,
    wait_until: WaitUntil,
) -> None:
    formation = _formation(app_context)
    gate = threading.Event()
    entered = threading.Event()
    real_write_candidate = formem.jobs.write_candidate

    def blocked_write_candidate(path: Path, content: str) -> bool:
        entered.set()
        gate.wait(timeout=10)
        return real_write_candidate(path, content)

    monkeypatch.setattr(formem.jobs, "write_candidate", blocked_write_candidate)
    await formation.start()
    try:
        await asyncio.to_thread(entered.wait, 5)

        response = await asyncio.wait_for(_ingest(app_context)(**ingest_payload()), timeout=1.0)

        assert response.success is True
        assert len(_store(app_context).scan().events) == 1
        assert _candidates(app_context) == []

        gate.set()
        await wait_until(lambda: len(_candidates(app_context)) == 1)
    finally:
        gate.set()
        await formation.close()


async def test_formation_work_never_blocks_the_event_loop(
    app_context: ApplicationContext,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    formation = _formation(app_context)
    started = threading.Event()
    release = threading.Event()
    real_scan = EventStore.scan

    def blocking_scan(store: EventStore):
        started.set()
        release.wait(timeout=10)
        return real_scan(store)

    monkeypatch.setattr(EventStore, "scan", blocking_scan)
    await formation.start()
    try:
        await asyncio.to_thread(started.wait, 5)

        began = time.monotonic()
        await asyncio.wait_for(asyncio.sleep(0.1), timeout=1.0)

        assert time.monotonic() - began < 0.5
        assert not release.is_set()
    finally:
        release.set()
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
    assert candidate.relative_to(_workspace(app_context)).as_posix() == _expected_path(app_context, event)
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


async def test_restarting_formation_does_not_rewrite_the_candidate(
    app_context: ApplicationContext,
    ingest_payload: IngestPayload,
    wait_until: WaitUntil,
) -> None:
    event = RawEvent.from_request(ingest_payload())
    _store(app_context).save(event)

    first = _formation(app_context)
    await first.start()
    try:
        await wait_until(lambda: len(_candidates(app_context)) == 1)
    finally:
        await first.close()
    candidate = _candidates(app_context)[0]
    before = candidate.read_bytes()
    before_mtime = candidate.stat().st_mtime_ns

    second = _formation(app_context)
    await second.start()
    try:
        await asyncio.sleep(0.3)
    finally:
        await second.close()

    assert len(_candidates(app_context)) == 1
    assert candidate.read_bytes() == before
    assert candidate.stat().st_mtime_ns == before_mtime


async def test_one_unwritable_candidate_does_not_block_other_events(
    app_context: ApplicationContext,
    ingest_payload: IngestPayload,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = _store(app_context)
    first = RawEvent.from_request(
        ingest_payload(turn=1),
        received_at=datetime(2026, 12, 14, 7, 0, tzinfo=UTC),
    )
    second = RawEvent.from_request(
        ingest_payload(turn=2),
        received_at=datetime(2026, 12, 14, 8, 0, tzinfo=UTC),
    )
    store.save(first)
    store.save(second)
    formation = _formation(app_context)
    first_target = _workspace(app_context) / _expected_path(app_context, first)
    real_write_candidate = formem.jobs.write_candidate

    def failing_write_candidate(path: Path, content: str) -> bool:
        if path == first_target:
            raise OSError("transient disk failure")
        return real_write_candidate(path, content)

    monkeypatch.setattr(formem.jobs, "write_candidate", failing_write_candidate)

    assert formation._form_pending() == 1
    assert len(_candidates(app_context)) == 1
    assert len(store.scan().events) == 2

    monkeypatch.setattr(formem.jobs, "write_candidate", real_write_candidate)
    assert formation._form_pending() == 1
    assert len(_candidates(app_context)) == 2


async def test_transient_write_failure_is_retried_on_the_next_poll(
    app_context: ApplicationContext,
    ingest_payload: IngestPayload,
    monkeypatch: pytest.MonkeyPatch,
    wait_until: WaitUntil,
) -> None:
    _store(app_context).save(RawEvent.from_request(ingest_payload()))
    formation = _formation(app_context)
    real_write_candidate = formem.jobs.write_candidate
    calls = {"count": 0}

    def flaky_write_candidate(path: Path, content: str) -> bool:
        calls["count"] += 1
        if calls["count"] == 1:
            raise OSError("transient disk failure")
        return real_write_candidate(path, content)

    monkeypatch.setattr(formem.jobs, "write_candidate", flaky_write_candidate)
    await formation.start()
    try:
        await wait_until(lambda: len(_candidates(app_context)) == 1, timeout=10)
    finally:
        await formation.close()

    assert calls["count"] >= 2
    assert len(_store(app_context).scan().events) == 1


async def test_supervisor_restarts_after_an_unexpected_scan_failure(
    app_context: ApplicationContext,
    ingest_payload: IngestPayload,
    monkeypatch: pytest.MonkeyPatch,
    wait_until: WaitUntil,
) -> None:
    _store(app_context).save(RawEvent.from_request(ingest_payload()))
    formation = _formation(app_context, backoff_base=0.01, backoff_cap=0.05)
    real_scan = EventStore.scan
    calls = {"count": 0}

    def flaky_scan(store: EventStore):
        calls["count"] += 1
        if calls["count"] == 1:
            raise RuntimeError("unexpected scanner bug")
        return real_scan(store)

    monkeypatch.setattr(EventStore, "scan", flaky_scan)
    await formation.start()
    try:
        await wait_until(lambda: len(_candidates(app_context)) == 1, timeout=10)
    finally:
        await formation.close()

    assert calls["count"] >= 2


async def test_unreadable_evidence_does_not_block_other_candidates(
    app_context: ApplicationContext,
    ingest_payload: IngestPayload,
    wait_until: WaitUntil,
) -> None:
    store = _store(app_context)
    store.save(RawEvent.from_request(ingest_payload()))
    (store.root / "corrupt.json").write_bytes(b"\\xff\\xfe\\x00")
    formation = _formation(app_context)
    await formation.start()
    try:
        await wait_until(lambda: len(_candidates(app_context)) == 1)
    finally:
        await formation.close()


def test_formation_skips_events_whose_candidate_already_exists(
    app_context: ApplicationContext,
    ingest_payload: IngestPayload,
) -> None:
    store = _store(app_context)
    event = RawEvent.from_request(ingest_payload())
    store.save(event)
    formation = _formation(app_context)

    assert formation._form_pending() == 1
    assert formation._form_pending() == 0
    assert len(_candidates(app_context)) == 1


async def test_evidence_receipt_time_drives_the_candidate_day(
    app_context: ApplicationContext,
    ingest_payload: IngestPayload,
    wait_until: WaitUntil,
) -> None:
    received_at = datetime.now(UTC) + timedelta(seconds=1)
    event = RawEvent.from_request(ingest_payload(), received_at=received_at)
    _store(app_context).save(event)
    formation = _formation(app_context)
    await formation.start()
    try:
        await wait_until(lambda: len(_candidates(app_context)) == 1)
    finally:
        await formation.close()

    assert _candidates(app_context)[0].relative_to(_workspace(app_context)).as_posix() == _expected_path(
        app_context,
        event,
    )
