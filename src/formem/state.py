"""Observer bookkeeping: the enable watermark, bounded retries, and history tasks.

One small JSON file holds everything the formation loop must survive a restart
with: the first-enable start point, which evidence already produced a decision,
how many attempts a batch has used, and the explicitly confirmed history tasks.
It is rewritten atomically under a process-wide lock, because served status
queries read it while the background loop writes it.
"""

from __future__ import annotations

import hashlib
import json
import threading
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from .atomic import replace_atomic

STATE_FILE = "formem/observer-state.json"
STATE_SCHEMA_VERSION = 1
_MAX_PREVIEWS = 20
_LOCK = threading.Lock()


class InvalidObserverState(ValueError):
    """The bookkeeping file cannot be read back as observer state."""


@dataclass
class Attempt:
    """How many model attempts one batch has already spent."""

    count: int = 0
    next_at: datetime | None = None
    reason: str | None = None
    call_id: str | None = None


@dataclass
class Preview:
    """One explicit history selection, materialized so later evidence cannot join it."""

    preview_id: str
    created_at: datetime
    project: str | None
    sessions: tuple[str, ...]
    since: datetime | None
    until: datetime | None
    event_ids: tuple[str, ...]
    trace_ids: tuple[str, ...]
    model: str | None
    trace_records: tuple[str, ...] = ()

    @classmethod
    def create(
        cls,
        *,
        created_at: datetime,
        project: str | None,
        sessions: tuple[str, ...],
        since: datetime | None,
        until: datetime | None,
        event_ids: tuple[str, ...],
        trace_ids: tuple[str, ...],
        model: str | None,
        trace_records: tuple[str, ...] = (),
    ) -> Preview:
        """Derive a stable id from the selection itself, so repeats deduplicate."""
        digest = hashlib.sha256(
            json.dumps(
                {
                    "project": project,
                    "sessions": list(sessions),
                    "since": _iso(since),
                    "until": _iso(until),
                    "events": list(event_ids),
                    "traces": list(trace_ids),
                    "trace_records": list(trace_records),
                    "model": model,
                },
                ensure_ascii=False,
                sort_keys=True,
            ).encode(),
        ).hexdigest()[:16]
        return cls(
            preview_id=digest,
            created_at=created_at,
            project=project,
            sessions=sessions,
            since=since,
            until=until,
            event_ids=event_ids,
            trace_ids=trace_ids,
            model=model,
            trace_records=trace_records,
        )


@dataclass
class HistoryTask:
    """One confirmed history selection and how far it has progressed."""

    task_id: str
    created_at: datetime
    selection: Preview
    state: str = "pending"
    remaining: tuple[str, ...] = ()
    processed: int = 0
    formed: int = 0
    failed: int = 0
    skipped: int = 0
    last_error: str | None = None


@dataclass
class ProcessedEvent:
    """What happened to one event that the Observer has already decided about."""

    reason: str
    at: datetime
    episode: str | None = None


@dataclass
class ObserverState:
    """Everything a restart must inherit, in one mutable record."""

    enabled_at: datetime | None = None
    processed: dict[str, ProcessedEvent] = field(default_factory=dict)
    attempts: dict[str, Attempt] = field(default_factory=dict)
    last_turn: dict[str, int] = field(default_factory=dict)
    formed: dict[str, dict[str, Any]] = field(default_factory=dict)
    previews: dict[str, Preview] = field(default_factory=dict)
    tasks: dict[str, HistoryTask] = field(default_factory=dict)

    def note_attempt(
        self,
        batch_key: str,
        *,
        now: datetime,
        max_attempts: int,
        cooldown: float,
        reason: str,
        call_id: str | None = None,
    ) -> bool:
        """Record one failed attempt; return whether another try is still allowed."""
        attempt = self.attempts.setdefault(batch_key, Attempt())
        attempt.count += 1
        attempt.reason = reason
        attempt.call_id = call_id
        if attempt.count >= max_attempts:
            attempt.next_at = None
            return False
        attempt.next_at = now + timedelta(seconds=cooldown)
        return True

    def retry_blocked(self, batch_key: str, *, now: datetime) -> bool:
        """True while a failed batch is waiting out its cooldown or is out of attempts."""
        attempt = self.attempts.get(batch_key)
        if attempt is None:
            return False
        if attempt.next_at is None:
            return True
        return now < attempt.next_at

    def clear_attempts(self, batch_key: str) -> None:
        """Forget a batch's failures once it has been decided."""
        self.attempts.pop(batch_key, None)

    def mark_processed(
        self,
        event_ids: tuple[str, ...],
        *,
        reason: str,
        at: datetime,
        episode: str | None = None,
    ) -> None:
        """Remember that these events need no further automatic processing."""
        for event_id in event_ids:
            self.processed[event_id] = ProcessedEvent(reason=reason, at=at, episode=episode)

    def add_preview(self, preview: Preview) -> Preview:
        """Keep the newest previews bounded; an existing identical preview wins."""
        existing = self.previews.get(preview.preview_id)
        if existing is not None:
            return existing
        self.previews[preview.preview_id] = preview
        if len(self.previews) > _MAX_PREVIEWS:
            ordered = sorted(self.previews.values(), key=lambda item: item.created_at)
            for stale in ordered[: len(self.previews) - _MAX_PREVIEWS]:
                del self.previews[stale.preview_id]
        return preview

    def add_task(self, task: HistoryTask) -> HistoryTask:
        """Return the existing task for the same selection, or store the new one."""
        existing = self.tasks.get(task.task_id)
        if existing is not None:
            return existing
        self.tasks[task.task_id] = task
        return task

    def to_record(self) -> dict[str, Any]:
        """The persisted shape; every timestamp keeps a timezone."""
        return {
            "schema_version": STATE_SCHEMA_VERSION,
            "enabled_at": _iso(self.enabled_at),
            "processed": {
                event_id: {"reason": item.reason, "at": _iso(item.at), "episode": item.episode}
                for event_id, item in sorted(self.processed.items())
            },
            "attempts": {
                key: {
                    "count": item.count,
                    "next_at": _iso(item.next_at),
                    "reason": item.reason,
                    "call_id": item.call_id,
                }
                for key, item in sorted(self.attempts.items())
            },
            "last_turn": dict(sorted(self.last_turn.items())),
            "formed": dict(sorted(self.formed.items())),
            "previews": {key: _preview_record(item) for key, item in sorted(self.previews.items())},
            "tasks": {key: _task_record(item) for key, item in sorted(self.tasks.items())},
        }

    @classmethod
    def from_record(cls, record: Mapping[str, Any]) -> ObserverState:
        """Rebuild state, rejecting a file this module cannot interpret."""
        if record.get("schema_version") != STATE_SCHEMA_VERSION:
            raise InvalidObserverState("unsupported observer state schema version")
        try:
            return cls(
                enabled_at=_optional_time(record.get("enabled_at")),
                processed={key: _processed(value) for key, value in _mapping(record.get("processed")).items()},
                attempts={key: _attempt(value) for key, value in _mapping(record.get("attempts")).items()},
                last_turn={key: _count(value) for key, value in _mapping(record.get("last_turn")).items()},
                formed={key: dict(value) for key, value in _mapping(record.get("formed")).items()},
                previews={key: _preview(value) for key, value in _mapping(record.get("previews")).items()},
                tasks={key: _task(value) for key, value in _mapping(record.get("tasks")).items()},
            )
        except (TypeError, ValueError) as error:
            raise InvalidObserverState(str(error)) from error


class StateStore:
    """One workspace's observer state file, guarded against concurrent rewrites."""

    def __init__(self, path: Path) -> None:
        self.path = Path(path)

    @classmethod
    def from_workspace(cls, workspace: str | Path, metadata_dir: str) -> StateStore:
        """Point at one workspace's state file."""
        return cls(Path(workspace) / metadata_dir / STATE_FILE)

    def read(self) -> ObserverState:
        """Read the state, or a fresh one when the file does not exist yet."""
        with _LOCK:
            return self._read_locked()

    @contextmanager
    def mutate(self) -> Iterator[ObserverState]:
        """Load, hand out, and save state while holding the lock for the whole change."""
        with _LOCK:
            state = self._read_locked()
            yield state
            replace_atomic(self.path, json.dumps(state.to_record(), ensure_ascii=False, indent=2) + "\n")

    def _read_locked(self) -> ObserverState:
        if not self.path.is_file():
            return ObserverState()
        raw = self.path.read_text(encoding="utf-8")
        try:
            record = json.loads(raw)
        except json.JSONDecodeError as error:
            raise InvalidObserverState(f"observer state is not valid JSON: {error}") from error
        if not isinstance(record, Mapping):
            raise InvalidObserverState("observer state must be a JSON object")
        return ObserverState.from_record(record)


def ensure_started(state: ObserverState, now: datetime) -> bool:
    """Set the first-enable watermark once; return whether this call set it."""
    if state.enabled_at is not None:
        return False
    state.enabled_at = now
    return True


def _preview_record(preview: Preview) -> dict[str, Any]:
    return {
        "preview_id": preview.preview_id,
        "created_at": _iso(preview.created_at),
        "project": preview.project,
        "sessions": list(preview.sessions),
        "since": _iso(preview.since),
        "until": _iso(preview.until),
        "event_ids": list(preview.event_ids),
        "trace_ids": list(preview.trace_ids),
        "trace_records": list(preview.trace_records),
        "model": preview.model,
    }


def _task_record(task: HistoryTask) -> dict[str, Any]:
    return {
        "task_id": task.task_id,
        "created_at": _iso(task.created_at),
        "state": task.state,
        "remaining": list(task.remaining),
        "processed": task.processed,
        "formed": task.formed,
        "failed": task.failed,
        "skipped": task.skipped,
        "last_error": task.last_error,
        "selection": _preview_record(task.selection),
    }


def _preview(value: Any) -> Preview:
    record = _mapping_entry(value)
    return Preview(
        preview_id=_text(record, "preview_id"),
        created_at=_time(record.get("created_at")),
        project=_optional_text(record.get("project")),
        sessions=tuple(_texts(record.get("sessions"))),
        since=_optional_time(record.get("since")),
        until=_optional_time(record.get("until")),
        event_ids=tuple(_texts(record.get("event_ids"))),
        trace_ids=tuple(_texts(record.get("trace_ids"))),
        model=_optional_text(record.get("model")),
        trace_records=tuple(_texts(record.get("trace_records"))),
    )


def _task(value: Any) -> HistoryTask:
    record = _mapping_entry(value)
    return HistoryTask(
        task_id=_text(record, "task_id"),
        created_at=_time(record.get("created_at")),
        selection=_preview(record.get("selection")),
        state=_text(record, "state"),
        remaining=tuple(_texts(record.get("remaining"))),
        processed=_count(record.get("processed")),
        formed=_count(record.get("formed")),
        failed=_count(record.get("failed")),
        skipped=_count(record.get("skipped")),
        last_error=_optional_text(record.get("last_error")),
    )


def _processed(value: Any) -> ProcessedEvent:
    record = _mapping_entry(value)
    return ProcessedEvent(
        reason=_text(record, "reason"),
        at=_time(record.get("at")),
        episode=_optional_text(record.get("episode")),
    )


def _attempt(value: Any) -> Attempt:
    record = _mapping_entry(value)
    return Attempt(
        count=_count(record.get("count")),
        next_at=_optional_time(record.get("next_at")),
        reason=_optional_text(record.get("reason")),
        call_id=_optional_text(record.get("call_id")),
    )


def _mapping(value: Any) -> Mapping[str, Any]:
    if value is None:
        return {}
    if not isinstance(value, Mapping):
        raise TypeError("expected a JSON object")
    return value


def _mapping_entry(value: Any) -> Mapping[str, Any]:
    return _mapping(value)


def _text(record: Mapping[str, Any], key: str) -> str:
    value = record.get(key)
    if not isinstance(value, str) or not value:
        raise TypeError(f"'{key}' must be a non-empty string")
    return value


def _optional_text(value: Any) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise TypeError("expected a string or null")
    return value


def _texts(value: Any) -> tuple[str, ...]:
    if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
        raise TypeError("expected a list of strings")
    return tuple(value)


def _count(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise TypeError("expected a non-negative integer")
    return value


def _time(value: Any) -> datetime:
    if not isinstance(value, str):
        raise TypeError("expected an ISO timestamp")
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        raise TypeError("timestamp must include a timezone")
    return parsed


def _optional_time(value: Any) -> datetime | None:
    return None if value is None else _time(value)


def _iso(value: datetime | None) -> str | None:
    return None if value is None else value.astimezone(UTC).isoformat()
