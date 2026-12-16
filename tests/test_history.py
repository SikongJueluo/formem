"""Tests for explicit history selection."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from formem.events import RawEvent
from formem.history import InvalidHistorySelection, estimate_batches, normalize_project, select_history
from formem.trace import TraceView

NOW = datetime(2026, 12, 16, 3, 0, tzinfo=UTC)


def _repo(root: Path) -> str:
    (root / ".jj").mkdir(parents=True, exist_ok=True)
    return str(root)


def _event(cwd: str, *, session_id: str = "session-1", turn: int, minutes: int) -> RawEvent:
    return RawEvent.from_request(
        {"v": 1, "session_id": session_id, "turn": turn, "cwd": cwd, "messages": [{"role": "user", "text": f"turn {turn}"}]},
        received_at=NOW + timedelta(minutes=minutes),
    )


def _trace(session_id: str, turn: int) -> TraceView:
    return TraceView(
        trace_id=f"{session_id}:{turn}",
        session_id=session_id,
        turn=turn,
        cwd=None,
        calls=(),
        gaps=(),
        observations=1,
        received_at=NOW,
        observed_at=NOW,
        conflicts=(),
    )


def test_only_unprocessed_evidence_inside_the_scope_is_selected(tmp_path: Path) -> None:
    own = _repo(tmp_path / "own")
    other = _repo(tmp_path / "other")
    events = [
        _event(own, turn=1, minutes=0),
        _event(own, turn=2, minutes=1),
        _event(other, turn=3, minutes=2),
        _event(own, turn=4, minutes=3),
    ]

    selection = select_history(events, [_trace("session-1", 2)], project=own, processed={"session-1:4"})

    assert selection.event_ids == ("session-1:1", "session-1:2")
    assert [view.turn for view in selection.traces] == [2]
    assert selection.counts(2) == {
        "events": 2,
        "turns": 2,
        "traces": 1,
        "sessions": 1,
        "batches": 1,
        "batch_basis": "按每批最多 2 轮的本地估算",
    }


def test_sessions_and_time_window_narrow_the_selection(tmp_path: Path) -> None:
    own = _repo(tmp_path / "own")
    events = [
        _event(own, session_id="a", turn=1, minutes=0),
        _event(own, session_id="b", turn=2, minutes=5),
        _event(own, session_id="a", turn=3, minutes=10),
    ]

    selection = select_history(
        events,
        [],
        project=own,
        sessions=("a",),
        since=NOW + timedelta(minutes=2),
        until=NOW + timedelta(minutes=11),
    )

    assert selection.event_ids == ("a:3",)


def test_unowned_evidence_is_never_included(tmp_path: Path) -> None:
    own = _repo(tmp_path / "own")
    events = [_event(own, turn=1, minutes=0), _event(str(tmp_path / "missing"), turn=2, minutes=1)]

    selection = select_history(events, [], project=None)

    assert selection.event_ids == ("session-1:1",)
    assert selection.project is None


def test_an_unconfirmable_project_is_an_error(tmp_path: Path) -> None:
    with pytest.raises(InvalidHistorySelection):
        normalize_project(str(tmp_path / "gone"))


def test_ownership_keys_pass_through_unchanged(tmp_path: Path) -> None:
    own = _repo(tmp_path / "own")

    assert normalize_project(own) == f"repo:{own}"
    assert normalize_project("repo:/already/a/key") == "repo:/already/a/key"
    assert normalize_project(None) is None


def test_batch_estimate_groups_per_session() -> None:
    events = [
        RawEvent.from_request(
            {"v": 1, "session_id": session, "turn": turn, "cwd": "/w", "messages": [{"role": "user", "text": "x"}]},
        )
        for session, turn in (("a", 1), ("a", 2), ("a", 3), ("b", 4))
    ]

    assert estimate_batches(events, 2) == 3
