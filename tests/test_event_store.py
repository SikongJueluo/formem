"""Tests for RawEvent evidence storage: atomic files, idempotency, conflicts, scanning."""

from __future__ import annotations

import json
import threading
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from reme.components.application_context import ApplicationContext

from formem.events import EventConflictError, EventStore, RawEvent

IngestPayload = Callable[..., dict[str, Any]]


def _store(app_context: ApplicationContext) -> EventStore:
    return EventStore.from_workspace(app_context.app_config.workspace_dir, app_context.app_config.metadata_dir)


def _event(ingest_payload: IngestPayload, *, received_at: datetime | None = None) -> RawEvent:
    return RawEvent.from_request(ingest_payload(), received_at=received_at)


def test_save_creates_one_evidence_file(app_context: ApplicationContext, ingest_payload: IngestPayload) -> None:
    store = _store(app_context)
    event = _event(ingest_payload, received_at=datetime(2026, 12, 14, 6, 5, 4, tzinfo=UTC))

    assert store.save(event) is True

    path = store.path_for(event.event_id)
    assert path.parent.name == "events"
    assert path.parent.parent.name == "formem"
    record = json.loads(path.read_text(encoding="utf-8"))
    assert record["schema_version"] == 1
    assert record["event_id"] == "session-1:7"
    assert record["request"] == ingest_payload()
    assert datetime.fromisoformat(record["received_at"]) == event.received_at


def test_evidence_is_stored_outside_the_indexed_daily_directory(
    app_context: ApplicationContext,
    ingest_payload: IngestPayload,
) -> None:
    store = _store(app_context)
    workspace = Path(app_context.app_config.workspace_dir)
    event = _event(ingest_payload)

    store.save(event)

    path = store.path_for(event.event_id)
    assert path.is_relative_to(workspace / "metadata")
    assert not path.is_relative_to(workspace / app_context.app_config.daily_dir)


def test_identical_redelivery_keeps_one_file(
    app_context: ApplicationContext,
    ingest_payload: IngestPayload,
) -> None:
    store = _store(app_context)
    first = RawEvent.from_request(ingest_payload(), received_at=datetime(2026, 12, 14, tzinfo=UTC))
    store.save(first)
    path = store.path_for(first.event_id)
    before = path.read_text(encoding="utf-8")

    assert store.save(RawEvent.from_request(ingest_payload())) is False

    assert path.read_text(encoding="utf-8") == before
    assert len(store.scan().events) == 1


def test_conflicting_redelivery_is_rejected_and_original_evidence_is_untouched(
    app_context: ApplicationContext,
    ingest_payload: IngestPayload,
) -> None:
    store = _store(app_context)
    original = _event(ingest_payload)
    store.save(original)
    path = store.path_for(original.event_id)
    before = path.read_text(encoding="utf-8")
    conflicting = RawEvent.from_request(
        ingest_payload(messages=[{"role": "user", "text": "完全不同的一轮对话"}]),
    )

    with pytest.raises(EventConflictError):
        store.save(conflicting)

    assert path.read_text(encoding="utf-8") == before
    assert store.scan().events[0].messages[0].text == original.messages[0].text


def test_concurrent_conflicting_writers_cannot_replace_evidence(
    app_context: ApplicationContext,
    ingest_payload: IngestPayload,
) -> None:
    store = _store(app_context)
    first = RawEvent.from_request(ingest_payload(cwd="/work/a"))
    second = RawEvent.from_request(ingest_payload(cwd="/work/b"))
    barrier = threading.Barrier(2)
    outcomes: dict[str, object] = {}
    lock = threading.Lock()

    def save(event: RawEvent) -> None:
        barrier.wait(timeout=5)
        try:
            outcome: object = store.save(event)
        except EventConflictError as error:
            outcome = error
        with lock:
            outcomes[str(event.cwd)] = outcome

    threads = [threading.Thread(target=save, args=(event,)) for event in (first, second)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=5)

    assert list(outcomes.values()).count(True) == 1
    assert sum(isinstance(outcome, EventConflictError) for outcome in outcomes.values()) == 1
    stored = store.scan().events
    assert len(stored) == 1
    winner = next(cwd for cwd, outcome in outcomes.items() if outcome is True)
    assert stored[0].cwd == winner


def test_scan_orders_by_receipt_and_reports_unreadable_files(
    app_context: ApplicationContext,
    ingest_payload: IngestPayload,
) -> None:
    store = _store(app_context)
    later = RawEvent.from_request(
        ingest_payload(turn=2),
        received_at=datetime(2026, 12, 14, 8, 0, tzinfo=UTC),
    )
    earlier = RawEvent.from_request(
        ingest_payload(turn=1),
        received_at=datetime(2026, 12, 14, 7, 0, tzinfo=UTC),
    )
    store.save(later)
    store.save(earlier)
    corrupt_json = store.root / "corrupt.json"
    corrupt_json.write_text("{not json", encoding="utf-8")
    (store.root / "not-utf8.json").write_bytes(b"\\xff\\xfe\\x00")
    invalid_role = store.root / "invalid-role.json"
    invalid_role.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "event_id": "session-1:9",
                "received_at": "2026-12-14T09:00:00+00:00",
                "request": {"v": 1, "session_id": "session-1", "turn": 9, "messages": [{"role": ["user"]}]},
            },
        ),
        encoding="utf-8",
    )

    result = store.scan()

    assert [event.turn for event in result.events] == [1, 2]
    assert {invalid.path.name for invalid in result.invalid} == {
        "corrupt.json",
        "not-utf8.json",
        "invalid-role.json",
    }
    assert all(invalid.reason for invalid in result.invalid)


def test_scan_of_missing_evidence_directory_is_empty(tmp_path: Path) -> None:
    result = EventStore.from_workspace(tmp_path, "metadata").scan()

    assert result.events == ()
    assert result.invalid == ()
