"""Evidence batches: the numbered fragments one Observer call may reference.

A batch is the unit the Observer reasons over: consecutive turns of one session
inside one project, with the dialogue messages and the recorded tool calls put
in a stable order. Numbering is what the model is allowed to cite; the batch
also resolves a returned number back to the original evidence, so every claim
can be checked against what actually happened.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime

from .events import RawEvent
from .scope import owner_of
from .trace import TraceView

DIALOGUE = "dialogue"
CALL = "call"


@dataclass(frozen=True)
class Fragment:
    """One numbered piece of evidence: a dialogue line or one tool call."""

    number: int
    kind: str
    turn: int
    text: str
    role: str | None = None
    event_id: str | None = None
    call_id: str | None = None
    name: str | None = None
    status: str | None = None
    arguments: str | None = None
    result: str | None = None
    index: int | None = None
    truncated: bool = False
    redactions: tuple[str, ...] = ()

    @property
    def token(self) -> str:
        """The marker used in the published episode for this fragment."""
        return f"{'E' if self.kind == DIALOGUE else 'T'}{self.number}"

    @property
    def speaker(self) -> str:
        """Who produced the fragment, for the provenance check."""
        if self.kind == DIALOGUE:
            return self.role or ""
        return self.name or ""


@dataclass(frozen=True)
class EvidenceBatch:
    """One project's worth of consecutive evidence from a single session."""

    project: str
    session_id: str
    cwd: str | None
    events: tuple[RawEvent, ...]
    traces: tuple[TraceView, ...]
    fragments: tuple[Fragment, ...]
    omitted_traces: tuple[str, ...] = ()

    @property
    def key(self) -> str:
        """Stable identity of this batch, used for progress and idempotency."""
        turns = ",".join(str(event.turn) for event in self.events)
        return f"{self.project}|{self.session_id}|{turns}"

    @property
    def turns(self) -> tuple[int, ...]:
        """The turns this batch covers, in order."""
        return tuple(event.turn for event in self.events)

    def resolve(self, number: int) -> Fragment | None:
        """Return the fragment a model citation points at, or ``None``."""
        if 1 <= number <= len(self.fragments):
            return self.fragments[number - 1]
        return None


def select_batch(
    events: Sequence[RawEvent],
    traces: Sequence[TraceView],
    *,
    processed: Iterable[str],
    since: datetime | None = None,
    max_events: int = 6,
) -> EvidenceBatch | None:
    """Pick the oldest still-unprocessed run of turns of one session and project.

    Evidence whose project cannot be confirmed is never batched: it stays
    pending instead of being attributed to whatever project happens to be
    nearby. Turns already processed are skipped, so a restart continues with
    new material instead of forming the same episode twice.
    """
    done = set(processed)
    turns_with_traces = {(view.session_id, view.turn): view for view in traces}
    ordered = sorted(events, key=lambda event: (event.received_at, event.session_id, event.turn))
    for start, first in enumerate(ordered):
        if first.event_id in done:
            continue
        if since is not None and first.received_at <= since:
            continue
        project = owner_of(first.cwd)
        if project is None:
            continue
        selected = [first]
        for candidate in ordered[start + 1 :]:
            if len(selected) >= max_events:
                break
            if candidate.session_id != first.session_id:
                continue
            if candidate.event_id in done:
                break
            if owner_of(candidate.cwd) != project:
                break
            if candidate.turn <= selected[-1].turn:
                continue
            selected.append(candidate)
        return build_batch(project, selected, turns_with_traces)
    return None


def build_batch(
    project: str,
    events: Sequence[RawEvent],
    turns_with_traces: dict[tuple[str, int], TraceView],
) -> EvidenceBatch:
    """Number one batch's fragments: each turn's messages, then its calls.

    A trace whose own project cannot be confirmed to match the batch is left
    out and named, so a call recorded elsewhere can never enter this batch's
    prompt even when it shares the session id and turn.
    """
    fragments: list[Fragment] = []
    used_traces: list[TraceView] = []
    omitted: list[str] = []
    for event in events:
        for index, message in enumerate(event.messages):
            fragments.append(
                Fragment(
                    number=len(fragments) + 1,
                    kind=DIALOGUE,
                    turn=event.turn,
                    text=message.text,
                    role=message.role,
                    event_id=event.event_id,
                    index=index,
                ),
            )
        view = turns_with_traces.get((event.session_id, event.turn))
        if view is None:
            continue
        if owner_of(getattr(view, "cwd", None)) != project:
            omitted.append(view.trace_id)
            continue
        used_traces.append(view)
        for call in view.calls:
            fragments.append(_call_fragment(len(fragments) + 1, event.turn, call))
    return EvidenceBatch(
        project=project,
        session_id=events[0].session_id,
        cwd=events[0].cwd,
        events=tuple(events),
        traces=tuple(used_traces),
        fragments=tuple(fragments),
        omitted_traces=tuple(omitted),
    )


def _call_fragment(number: int, turn: int, call: object) -> Fragment:
    """Describe one recorded call without interpreting its success."""
    name = str(getattr(call, "name", "") or "")
    status = str(getattr(call, "status", "") or "")
    arguments = str(getattr(call, "arguments", "") or "")
    result = str(getattr(call, "result", "") or "")
    return Fragment(
        number=number,
        kind=CALL,
        turn=turn,
        text=f"{name} {arguments} -> {result}".strip(),
        call_id=str(getattr(call, "call_id", "") or ""),
        name=name,
        status=status,
        arguments=arguments,
        result=result,
        truncated=bool(getattr(call, "truncated", False)),
        redactions=tuple(getattr(call, "redactions", ()) or ()),
    )
