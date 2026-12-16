"""Tests for the Observer bookkeeping that must survive a restart."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from formem.state import (
    InvalidObserverState,
    ObserverState,
    Preview,
    StateStore,
    ensure_started,
)

NOW = datetime(2026, 12, 16, 3, 0, tzinfo=UTC)


def _store(tmp_path: Path) -> StateStore:
    return StateStore.from_workspace(tmp_path, "metadata")


def _preview(**overrides: object) -> Preview:
    fields: dict[str, object] = {
        "created_at": NOW,
        "project": "repo:/work",
        "sessions": ("session-1",),
        "since": None,
        "until": None,
        "event_ids": ("session-1:1",),
        "trace_ids": (),
        "model": "deepseek-v4-pro",
    }
    fields.update(overrides)
    return Preview.create(**fields)  # type: ignore[arg-type]


def test_missing_state_reads_as_a_fresh_record(tmp_path: Path) -> None:
    state = _store(tmp_path).read()

    assert state.enabled_at is None
    assert state.processed == {}


def test_state_round_trips_through_the_store(tmp_path: Path) -> None:
    store = _store(tmp_path)
    with store.mutate() as state:
        ensure_started(state, NOW)
        state.mark_processed(("session-1:3",), reason="formed", at=NOW, episode="daily/x.md")
        state.last_turn["session-1"] = 3
        state.add_preview(_preview())

    reloaded = store.read()

    assert reloaded.enabled_at == NOW
    assert reloaded.processed["session-1:3"].episode == "daily/x.md"
    assert reloaded.last_turn == {"session-1": 3}
    assert len(reloaded.previews) == 1


def test_the_start_point_is_set_only_once(tmp_path: Path) -> None:
    store = _store(tmp_path)

    with store.mutate() as state:
        assert ensure_started(state, NOW) is True
    later = NOW + timedelta(hours=1)
    with store.mutate() as state:
        assert ensure_started(state, later) is False

    assert store.read().enabled_at == NOW


def test_failed_attempts_are_bounded_and_cooled_down(tmp_path: Path) -> None:
    store = _store(tmp_path)

    with store.mutate() as state:
        assert state.note_attempt("batch", now=NOW, max_attempts=2, cooldown=60, reason="timeout") is True
        assert state.retry_blocked("batch", now=NOW + timedelta(seconds=30)) is True
        assert state.retry_blocked("batch", now=NOW + timedelta(seconds=61)) is False
        assert state.note_attempt("batch", now=NOW + timedelta(seconds=61), max_attempts=2, cooldown=60, reason="timeout") is False
        assert state.retry_blocked("batch", now=NOW + timedelta(hours=2)) is True


def test_a_confirmed_preview_deduplicates_by_selection(tmp_path: Path) -> None:
    store = _store(tmp_path)
    first = _preview()
    same = _preview()
    other = _preview(event_ids=("session-1:2",))

    with store.mutate() as state:
        stored = state.add_preview(first)
        assert state.add_preview(same).preview_id == stored.preview_id
        assert state.add_preview(other).preview_id != stored.preview_id


def test_a_corrupt_state_file_is_reported_not_silently_replaced(tmp_path: Path) -> None:
    path = tmp_path / "metadata" / "formem" / "observer-state.json"
    path.parent.mkdir(parents=True)
    path.write_text("{not json", encoding="utf-8")

    with pytest.raises(InvalidObserverState):
        _store(tmp_path).read()


def test_unknown_schema_version_is_rejected(tmp_path: Path) -> None:
    path = tmp_path / "metadata" / "formem" / "observer-state.json"
    path.parent.mkdir(parents=True)
    path.write_text('{"schema_version": 99}', encoding="utf-8")

    with pytest.raises(InvalidObserverState):
        _store(tmp_path).read()


def test_state_defaults_are_not_shared_between_instances() -> None:
    first = ObserverState()
    first.last_turn["session-1"] = 3

    assert ObserverState().last_turn == {}
