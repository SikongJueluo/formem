"""Evidence batches: the numbered fragments one Observer call may reference.

A batch is the unit the Observer reasons over: consecutive turns of one session
inside one project, with the dialogue messages and the recorded tool calls put
in a stable order. Numbering is what the model is allowed to cite; the batch
also resolves a returned number back to the original evidence, so every claim
can be checked against what actually happened.

An incremental batch may also carry the turns of the session's previous episode
as background evidence. The new material can then be read as a continuation of
that problem instead of a detached second episode, while the background keeps
its separate provenance: only the new turns are new experience.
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
    prior: bool = False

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
    prior_episode: str | None = None
    prior_event_ids: tuple[str, ...] = ()

    @property
    def key(self) -> str:
        """Stable identity of this batch, used for progress and idempotency."""
        turns = ",".join(str(event.turn) for event in self.events)
        return f"{self.project}|{self.session_id}|{turns}"

    @property
    def turns(self) -> tuple[int, ...]:
        """The turns this batch covers, in order."""
        return tuple(event.turn for event in self.events)

    @property
    def continues(self) -> bool:
        """Whether this batch carries an earlier episode as background."""
        return self.prior_episode is not None

    @property
    def prior_events(self) -> tuple[RawEvent, ...]:
        """The earlier turns that were already formed into an episode."""
        prior = set(self.prior_event_ids)
        return tuple(event for event in self.events if event.event_id in prior)

    @property
    def new_events(self) -> tuple[RawEvent, ...]:
        """The turns this call is allowed to treat as new experience."""
        prior = set(self.prior_event_ids)
        return tuple(event for event in self.events if event.event_id not in prior)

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
    episode_of: dict[str, str] | None = None,
    with_context: bool = True,
) -> EvidenceBatch | None:
    """Pick the oldest still-unprocessed run of turns of one session and project.

    Evidence whose project cannot be confirmed is never batched: it stays
    pending instead of being attributed to whatever project happens to be
    nearby. Turns already processed are skipped, so a restart continues with
    new material instead of forming the same episode twice.

    When ``episode_of`` maps already processed events to the episode they were
    formed into, the immediately preceding turns of the same session are
    attached as background. That lets a later turn extend the same episode
    instead of starting a detached one; the numbering and the provenance stay
    explicit, and a gap or another episode breaks the chain.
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
        prior = (
            _prior_run(first, ordered, done, episode_of or {}, project, max_events) if with_context else ()
        )
        selected = [first]
        for candidate in ordered[start + 1 :]:
            if len(prior) + len(selected) >= max_events:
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
        prior_ids = tuple(event.event_id for event in prior)
        return build_batch(
            project,
            (*prior, *selected),
            turns_with_traces,
            prior_event_ids=prior_ids,
            prior_episode=(episode_of or {}).get(prior_ids[-1]) if prior_ids else None,
        )
    return None


def _prior_run(
    first: RawEvent,
    ordered: Sequence[RawEvent],
    done: set[str],
    episode_of: dict[str, str],
    project: str,
    max_events: int,
) -> tuple[RawEvent, ...]:
    """The contiguous processed turns directly before ``first``, newest last.

    Only turns that were formed into one episode qualify, and only while the
    turn numbers stay contiguous. A missing turn, a turn from another project,
    or a turn from another episode ends the chain instead of guessing.
    """
    room = max_events - 1
    if room <= 0:
        return ()
    candidates = sorted(
        (
            event
            for event in ordered
            if event.session_id == first.session_id
            and event.turn < first.turn
            and event.event_id in done
            and event.event_id in episode_of
            and owner_of(event.cwd) == project
        ),
        key=lambda event: event.turn,
    )
    chain: list[RawEvent] = []
    expected = first.turn - 1
    for event in reversed(candidates):
        if len(chain) >= room or event.turn != expected:
            break
        chain.append(event)
        expected -= 1
    chain.reverse()
    if not chain:
        return ()
    episode = episode_of[chain[-1].event_id]
    if any(episode_of[event.event_id] != episode for event in chain):
        return ()
    return tuple(chain)


def build_batch(
    project: str,
    events: Sequence[RawEvent],
    turns_with_traces: dict[tuple[str, int], TraceView],
    *,
    prior_event_ids: tuple[str, ...] = (),
    prior_episode: str | None = None,
) -> EvidenceBatch:
    """Number one batch's fragments: each turn's messages, then its calls.

    A trace whose own project cannot be confirmed to match the batch is left
    out and named, so a call recorded elsewhere can never enter this batch's
    prompt even when it shares the session id and turn. Fragments of turns that
    already belong to an earlier episode are marked as background.
    """
    prior = set(prior_event_ids)
    fragments: list[Fragment] = []
    used_traces: list[TraceView] = []
    omitted: list[str] = []
    for event in events:
        background = event.event_id in prior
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
                    prior=background,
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
            fragments.append(_call_fragment(len(fragments) + 1, event.turn, call, prior=background))
    return EvidenceBatch(
        project=project,
        session_id=events[0].session_id,
        cwd=events[0].cwd,
        events=tuple(events),
        traces=tuple(used_traces),
        fragments=tuple(fragments),
        omitted_traces=tuple(omitted),
        prior_episode=prior_episode,
        prior_event_ids=prior_event_ids,
    )


def _call_fragment(number: int, turn: int, call: object, *, prior: bool = False) -> Fragment:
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
        prior=prior,
    )
