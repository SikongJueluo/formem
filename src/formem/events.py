"""Evidence layer: the DSH v1 ingest payload stored as an immutable RawEvent.

A RawEvent is the unedited record of one finished turn: the exact ``v1``
request body ReMe received plus the receipt time. Evidence never takes part in
retrieval; it is the replayable source for every derived memory view.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .atomic import create_atomic

RAW_EVENT_SCHEMA_VERSION = 1
INGEST_PROTOCOL_VERSION = 1
_EVENT_ID_SEPARATOR = ":"
_ROLES = frozenset({"user", "assistant"})
_EVENT_DIR = "formem/events"

Body = Mapping[str, Any]


class InvalidIngestPayload(ValueError):
    """The request body is not a well-formed v1 ``ingest_turn`` payload."""


class EventConflictError(RuntimeError):
    """One event id arrived again with different content; evidence is never replaced."""


@dataclass(frozen=True)
class Message:
    """One user or assistant text line of the turn, exactly as delivered."""

    role: str
    text: str


@dataclass(frozen=True)
class RawEvent:
    """One immutable turn's evidence."""

    event_id: str
    session_id: str
    turn: int
    cwd: str | None
    messages: tuple[Message, ...]
    received_at: datetime

    @classmethod
    def from_request(cls, body: Body, *, received_at: datetime | None = None) -> RawEvent:
        """Validate one v1 request body and derive its event identity.

        Non-v1 envelope fields are ignored: only the five protocol fields are
        evidence. Raises :class:`InvalidIngestPayload` when the body cannot be
        accepted.
        """
        version = body.get("v")
        if isinstance(version, bool) or version != INGEST_PROTOCOL_VERSION:
            raise InvalidIngestPayload(f"'v' must be {INGEST_PROTOCOL_VERSION}")

        session_id = _required_text(body, "session_id")
        if _EVENT_ID_SEPARATOR in session_id:
            raise InvalidIngestPayload(f"'session_id' must not contain {_EVENT_ID_SEPARATOR!r}")

        turn = body.get("turn")
        if isinstance(turn, bool) or not isinstance(turn, int) or turn < 0:
            raise InvalidIngestPayload("'turn' must be a non-negative integer")

        cwd = body.get("cwd")
        if cwd is not None and (not isinstance(cwd, str) or not cwd.strip()):
            raise InvalidIngestPayload("'cwd' must be a non-empty string when present")

        messages = _parse_messages(body.get("messages"))
        return cls(
            event_id=f"{session_id}{_EVENT_ID_SEPARATOR}{turn}",
            session_id=session_id,
            turn=turn,
            cwd=None if cwd is None else str(cwd),
            messages=messages,
            received_at=received_at or datetime.now(UTC),
        )

    @classmethod
    def from_record(cls, record: Body) -> RawEvent:
        """Rebuild evidence from one stored record, rejecting inconsistent records."""
        if record.get("schema_version") != RAW_EVENT_SCHEMA_VERSION:
            raise InvalidIngestPayload("unsupported raw event schema version")
        received_at = _parse_received_at(record.get("received_at"))
        request = record.get("request")
        if not isinstance(request, Mapping):
            raise InvalidIngestPayload("raw event record has no request mapping")
        event = cls.from_request(request, received_at=received_at)
        if record.get("event_id") != event.event_id:
            raise InvalidIngestPayload("raw event record event_id does not match its request")
        return event

    def request_payload(self) -> dict[str, Any]:
        """The canonical v1 request body carried by this event."""
        payload: dict[str, Any] = {
            "v": INGEST_PROTOCOL_VERSION,
            "session_id": self.session_id,
            "turn": self.turn,
        }
        if self.cwd is not None:
            payload["cwd"] = self.cwd
        payload["messages"] = [{"role": message.role, "text": message.text} for message in self.messages]
        return payload

    def to_record(self) -> dict[str, Any]:
        """The persisted record: evidence body plus receipt metadata."""
        return {
            "schema_version": RAW_EVENT_SCHEMA_VERSION,
            "event_id": self.event_id,
            "received_at": self.received_at.isoformat(),
            "request": self.request_payload(),
        }


@dataclass(frozen=True)
class InvalidRawEvent:
    """One stored evidence file that could not be read back."""

    path: Path
    reason: str


@dataclass(frozen=True)
class ScanResult:
    """All readable evidence plus the files that failed to parse."""

    events: tuple[RawEvent, ...]
    invalid: tuple[InvalidRawEvent, ...]


class EventStore:
    """Content-addressed RawEvent files under ``<workspace>/<metadata_dir>``.

    Evidence lives outside the watched/indexed memory directories, so it never
    reaches ``/search``; the filename is derived from the event id so repeated
    processing never creates a second copy.
    """

    def __init__(self, root: Path) -> None:
        self.root = Path(root)

    @classmethod
    def from_workspace(cls, workspace: str | Path, metadata_dir: str) -> EventStore:
        """Point at the evidence directory of one ReMe workspace."""
        return cls(Path(workspace) / metadata_dir / _EVENT_DIR)

    def path_for(self, event_id: str) -> Path:
        """Stable evidence path for one event id."""
        digest = hashlib.sha256(event_id.encode("utf-8")).hexdigest()
        return self.root / f"{digest}.json"

    def save(self, event: RawEvent) -> bool:
        """Persist evidence; return True when new, False when already stored identically.

        The first writer wins: publishing is an exclusive atomic create, so a
        concurrent writer never overwrites evidence. Raises
        :class:`EventConflictError` when the event id already holds a different
        payload; the original file is left untouched.
        """
        path = self.path_for(event.event_id)
        record = json.dumps(event.to_record(), ensure_ascii=False, indent=2) + "\n"
        if create_atomic(path, record):
            return True
        stored = RawEvent.from_record(_read_record(path))
        if stored.request_payload() == event.request_payload():
            return False
        raise EventConflictError(f"event {event.event_id} already has different evidence")

    def scan(self) -> ScanResult:
        """Read every stored event, oldest receipt first, reporting unreadable files."""
        events: list[RawEvent] = []
        invalid: list[InvalidRawEvent] = []
        if self.root.is_dir():
            for path in sorted(self.root.glob("*.json")):
                try:
                    events.append(RawEvent.from_record(_read_record(path)))
                except Exception as error:  # noqa: BLE001 - one bad file must not hide the rest
                    invalid.append(InvalidRawEvent(path=path, reason=f"{type(error).__name__}: {error}"))
        events.sort(key=lambda event: event.received_at)
        return ScanResult(events=tuple(events), invalid=tuple(invalid))


def _required_text(body: Body, key: str) -> str:
    value = body.get(key)
    if not isinstance(value, str) or not value.strip():
        raise InvalidIngestPayload(f"'{key}' must be a non-empty string")
    return value


def _parse_messages(value: Any) -> tuple[Message, ...]:
    if not isinstance(value, list) or not value:
        raise InvalidIngestPayload("'messages' must be a non-empty list")
    messages: list[Message] = []
    for item in value:
        if not isinstance(item, Mapping):
            raise InvalidIngestPayload("'messages' entries must be objects")
        role = item.get("role")
        if not isinstance(role, str) or role not in _ROLES:
            raise InvalidIngestPayload("'messages' entries must have role 'user' or 'assistant'")
        message_text = item.get("text")
        if not isinstance(message_text, str) or not message_text.strip():
            raise InvalidIngestPayload("'messages' entries must have non-blank text")
        messages.append(Message(role=role, text=message_text))
    if not any(message.role == "user" for message in messages):
        raise InvalidIngestPayload("'messages' must contain at least one user message")
    return tuple(messages)


def _parse_received_at(value: Any) -> datetime:
    if not isinstance(value, str):
        raise InvalidIngestPayload("raw event record has no received_at")
    try:
        received_at = datetime.fromisoformat(value)
    except ValueError as error:
        raise InvalidIngestPayload(f"invalid received_at: {error}") from error
    if received_at.tzinfo is None:
        raise InvalidIngestPayload("received_at must include a timezone")
    return received_at


def _read_record(path: Path) -> Body:
    record = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(record, Mapping):
        raise InvalidIngestPayload("raw event record must be a mapping")
    return record
