"""History selection: explicit, materialized, and never enlarged after preview.

A preview answers "what would be processed if I confirmed this" without calling
a model or reserving anything. Confirming pins that exact set of evidence, so a
record that arrives later cannot join a task the user already agreed to.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime

from .events import RawEvent
from .scope import owner_of
from .trace import TraceView


class InvalidHistorySelection(ValueError):
    """The requested history scope cannot be interpreted."""


@dataclass(frozen=True)
class MaterialSelection:
    """Everything one history scope currently covers, pinned by id."""

    project: str | None
    sessions: tuple[str, ...]
    since: datetime | None
    until: datetime | None
    events: tuple[RawEvent, ...]
    traces: tuple[TraceView, ...]

    @property
    def event_ids(self) -> tuple[str, ...]:
        """The selected evidence, in receipt order."""
        return tuple(event.event_id for event in self.events)

    def counts(self, max_events: int) -> dict[str, int | str]:
        """Local statistics only; nothing here sends or reserves anything."""
        return {
            "events": len(self.events),
            "turns": len(self.events),
            "traces": len(self.traces),
            "sessions": len({event.session_id for event in self.events}),
            "batches": estimate_batches(self.events, max_events),
            "batch_basis": f"按每批最多 {max_events} 轮的本地估算",
        }


def normalize_project(project: str | None) -> str | None:
    """Accept an ownership key or an absolute directory and return the key."""
    if project is None:
        return None
    if project.startswith(("repo:", "dir:")):
        return project
    owner = owner_of(project)
    if owner is None:
        raise InvalidHistorySelection(f"cannot confirm the project of {project!r}")
    return owner


def select_history(
    events: Sequence[RawEvent],
    traces: Sequence[TraceView],
    *,
    project: str | None = None,
    sessions: Iterable[str] = (),
    since: datetime | None = None,
    until: datetime | None = None,
    processed: Iterable[str] = (),
) -> MaterialSelection:
    """Select the unprocessed evidence inside one explicit scope."""
    owner = normalize_project(project)
    wanted_sessions = set(sessions)
    done = set(processed)
    selected: list[RawEvent] = []
    for event in sorted(events, key=lambda item: (item.received_at, item.session_id, item.turn)):
        if event.event_id in done:
            continue
        if owner is not None and owner_of(event.cwd) != owner:
            continue
        if owner is None and owner_of(event.cwd) is None:
            continue
        if wanted_sessions and event.session_id not in wanted_sessions:
            continue
        if since is not None and event.received_at < since:
            continue
        if until is not None and event.received_at > until:
            continue
        selected.append(event)
    turns = {(event.session_id, event.turn) for event in selected}
    selected_traces = tuple(view for view in traces if (view.session_id, view.turn) in turns)
    return MaterialSelection(
        project=owner,
        sessions=tuple(sorted({event.session_id for event in selected})),
        since=since,
        until=until,
        events=tuple(selected),
        traces=selected_traces,
    )


def estimate_batches(events: Sequence[RawEvent], max_events: int) -> int:
    """How many batches the selection would take at the configured batch size."""
    if max_events <= 0:
        raise ValueError("max_events must be positive")
    per_session: dict[str, int] = {}
    for event in events:
        per_session[event.session_id] = per_session.get(event.session_id, 0) + 1
    return sum(math.ceil(count / max_events) for count in per_session.values())
