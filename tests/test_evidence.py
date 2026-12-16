"""Tests for evidence batching and numbering."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

from formem.events import RawEvent
from formem.evidence import CALL, DIALOGUE, build_batch, select_batch
from formem.trace import TraceCall, TraceView

START = datetime(2026, 12, 16, 3, 0, tzinfo=UTC)


def repo(tmp_path: Path) -> str:
    """A real directory that resolves to one repository owner."""
    root = tmp_path / "project"
    (root / ".jj").mkdir(parents=True, exist_ok=True)
    return str(root)


def make_event(
    cwd: str,
    *,
    session_id: str = "session-1",
    turn: int = 3,
    messages: tuple[tuple[str, str], ...] = (("user", "先看构建脚本"), ("assistant", "它在 justfile 里")),
    received_at: datetime | None = None,
) -> RawEvent:
    """Build one stored-shape RawEvent without touching a workspace."""
    body = {
        "v": 1,
        "session_id": session_id,
        "turn": turn,
        "cwd": cwd,
        "messages": [{"role": role, "text": text} for role, text in messages],
    }
    return RawEvent.from_request(body, received_at=received_at or START + timedelta(minutes=turn))


def make_trace(session_id: str, turn: int, *calls: tuple[str, str, str, str], cwd: str | None = None) -> TraceView:
    """A merged trace view holding (call_id, name, status, result) tuples in order."""
    return TraceView(
        trace_id=f"{session_id}:{turn}",
        session_id=session_id,
        turn=turn,
        cwd=cwd,
        calls=tuple(
            TraceCall(
                call_id=call_id,
                name=name,
                turn=turn,
                step=1,
                seq=None,
                started_at=None,
                ended_at=1 if status != "unknown" else None,
                status=status,
                arguments="{}",
                result=result,
                error=None,
                meta=None,
                redactions=(),
                truncated=False,
            )
            for call_id, name, status, result in calls
        ),
        gaps=(),
        observations=1,
        received_at=START,
        observed_at=START,
        conflicts=(),
    )


def test_batch_numbers_messages_then_calls_of_each_turn(tmp_path: Path) -> None:
    cwd = repo(tmp_path)
    first = make_event(cwd, turn=3)
    second = make_event(cwd, turn=4, messages=(("user", "再跑一次"),))
    trace = make_trace("session-1", 3, ("call-1", "bash", "error", "exit 1"), cwd=cwd)
    batch = build_batch("repo:" + cwd, [first, second], {("session-1", 3): trace})

    assert [fragment.token for fragment in batch.fragments] == ["E1", "E2", "T3", "E4"]
    assert batch.fragments[2].kind == CALL
    assert batch.fragments[2].status == "error"
    assert batch.fragments[3].kind == DIALOGUE
    assert batch.resolve(3) is batch.fragments[2]
    assert batch.resolve(99) is None
    assert batch.turns == (3, 4)


def test_select_batch_starts_at_the_oldest_unprocessed_turn(tmp_path: Path) -> None:
    cwd = repo(tmp_path)
    events = [make_event(cwd, turn=turn) for turn in (3, 4, 5)]

    batch = select_batch(events, [], processed={"session-1:3"}, since=START)

    assert batch is not None
    assert batch.turns == (4, 5)
    assert batch.project == "repo:" + cwd


def test_select_batch_leaves_unknown_ownership_pending(tmp_path: Path) -> None:
    known = repo(tmp_path)

    batch = select_batch(
        [make_event(str(tmp_path / "missing"), turn=3), make_event(known, turn=4)],
        [],
        processed=set(),
    )

    assert batch is not None
    assert batch.project == "repo:" + known
    assert batch.turns == (4,)


def test_select_batch_respects_the_enable_watermark_and_length(tmp_path: Path) -> None:
    cwd = repo(tmp_path)
    events = [make_event(cwd, turn=turn) for turn in range(1, 9)]

    batch = select_batch(events, [], processed=set(), since=START + timedelta(minutes=2), max_events=3)

    assert batch is not None
    assert batch.turns == (3, 4, 5)


def test_select_batch_does_not_mix_sessions_or_files(tmp_path: Path) -> None:
    cwd = repo(tmp_path)
    other = tmp_path / "other"
    other.mkdir()
    events = [
        make_event(cwd, session_id="a", turn=3, received_at=START),
        make_event(str(other), session_id="a", turn=4, received_at=START + timedelta(minutes=1)),
        make_event(cwd, session_id="b", turn=5, received_at=START + timedelta(minutes=2)),
    ]

    batch = select_batch(events, [], processed=set())

    assert batch is not None
    assert batch.session_id == "a"
    assert batch.turns == (3,)


def test_a_trace_from_another_project_is_omitted(tmp_path: Path) -> None:
    own = repo(tmp_path)
    foreign = tmp_path / "foreign"
    (foreign / ".jj").mkdir(parents=True)
    event = make_event(own, turn=3)
    trace = make_trace("session-1", 3, ("call-1", "bash", "ok", "leaked"), cwd=str(foreign))
    batch = build_batch("repo:" + own, [event], {("session-1", 3): trace})

    assert batch.traces == ()
    assert batch.omitted_traces == ("session-1:3",)
    assert all(fragment.kind == DIALOGUE for fragment in batch.fragments)


def test_select_batch_prepends_the_previous_episode_as_background(tmp_path: Path) -> None:
    cwd = repo(tmp_path)
    first = make_event(cwd, turn=1)
    second = make_event(cwd, turn=2, messages=(("user", "换成正确目录"),))
    episode = "daily/2026-12-16/episode-abc.md"

    batch = select_batch(
        [first, second],
        [],
        processed={first.event_id},
        since=START,
        episode_of={first.event_id: episode},
    )

    assert batch is not None
    assert batch.turns == (1, 2)
    assert batch.continues is True
    assert batch.prior_episode == episode
    assert [event.event_id for event in batch.prior_events] == [first.event_id]
    assert [event.event_id for event in batch.new_events] == [second.event_id]
    assert [fragment.token for fragment in batch.fragments] == ["E1", "E2", "E3"]
    assert [fragment.prior for fragment in batch.fragments] == [True, True, False]


def test_a_missing_turn_breaks_the_background_chain(tmp_path: Path) -> None:
    cwd = repo(tmp_path)
    first = make_event(cwd, turn=1)
    third = make_event(cwd, turn=3)
    episode = "daily/2026-12-16/episode-abc.md"

    batch = select_batch(
        [first, third],
        [],
        processed={first.event_id},
        since=START,
        episode_of={first.event_id: episode},
    )

    assert batch is not None
    assert batch.turns == (3,)
    assert batch.continues is False
    assert batch.prior_episode is None


def test_background_from_two_episodes_is_not_mixed(tmp_path: Path) -> None:
    cwd = repo(tmp_path)
    first = make_event(cwd, turn=1)
    second = make_event(cwd, turn=2)
    third = make_event(cwd, turn=3)

    batch = select_batch(
        [first, second, third],
        [],
        processed={first.event_id, second.event_id},
        since=START,
        episode_of={
            first.event_id: "daily/2026-12-16/episode-one.md",
            second.event_id: "daily/2026-12-16/episode-two.md",
        },
    )

    assert batch is not None
    assert batch.turns == (3,)
    assert batch.continues is False


def test_background_from_another_project_is_not_attached(tmp_path: Path) -> None:
    own = repo(tmp_path)
    foreign = tmp_path / "foreign"
    (foreign / ".jj").mkdir(parents=True)
    first = make_event(str(foreign), turn=1)
    second = make_event(own, turn=2)

    batch = select_batch(
        [first, second],
        [],
        processed={first.event_id},
        since=START,
        episode_of={first.event_id: "daily/2026-12-16/episode-abc.md"},
    )

    assert batch is not None
    assert batch.turns == (2,)
    assert batch.continues is False


def test_history_selection_never_attaches_background(tmp_path: Path) -> None:
    cwd = repo(tmp_path)
    first = make_event(cwd, turn=1)
    second = make_event(cwd, turn=2)

    batch = select_batch(
        [first, second],
        [],
        processed={first.event_id},
        since=START,
        episode_of={first.event_id: "daily/2026-12-16/episode-abc.md"},
        with_context=False,
    )

    assert batch is not None
    assert batch.turns == (2,)
    assert batch.continues is False
