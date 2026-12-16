"""Execution-trace evidence: the DSH v1 ``/ingest_trace`` payload, stored immutably.

A trace record is the unedited, redacted description of the observable tool
calls of one turn. It is evidence: never indexed, never rewritten. Repeated
deliveries of the same content store one file; a later delivery of the same
``(session_id, turn)`` with different content becomes an additional observation,
and readers merge by ``call_id`` keeping the earliest visible result.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from .atomic import create_atomic

TRACE_PROTOCOL_VERSION = 1
TRACE_SCHEMA_VERSION = 1
_STATUSES = frozenset({"ok", "error", "unknown"})
_TRACE_DIR = "formem/traces"
_EVENT_ID_SEPARATOR = ":"

Body = Mapping[str, Any]
SaveOutcome = Literal["new", "duplicate", "observed"]


class InvalidTracePayload(ValueError):
    """The request body is not a well-formed v1 ``/ingest_trace`` payload."""


class TraceConflictError(RuntimeError):
    """A stored trace file disagrees with the payload that claims its identity."""


TraceError = dict[str, Any]


def _parse_error(value: Any) -> TraceError:
    """Read the structured failure a tool reported, rejecting an unusable shape."""
    if not isinstance(value, Mapping):
        raise InvalidTracePayload("call error must be an object or null")
    error: TraceError = {"name": _required_text(value, "name"), "code": _required_text(value, "code")}
    reason = value.get("reason")
    if reason is not None:
        if not isinstance(reason, str):
            raise InvalidTracePayload("call error reason must be a string or null")
        error["reason"] = reason
    return error


@dataclass(frozen=True)
class TraceCall:
    """One observable tool call of a turn."""

    call_id: str
    name: str
    turn: int
    step: int
    seq: int | None
    started_at: int | None
    ended_at: int | None
    status: str
    arguments: str
    result: str
    error: TraceError | None
    meta: Any | None
    redactions: tuple[str, ...]
    truncated: bool

    @property
    def observed(self) -> bool:
        """Whether a result was visible when this record was delivered."""
        return self.ended_at is not None

    def to_record(self) -> dict[str, Any]:
        """The persisted shape."""
        return {
            "call_id": self.call_id,
            "name": self.name,
            "turn": self.turn,
            "step": self.step,
            "seq": self.seq,
            "started_at": self.started_at,
            "ended_at": self.ended_at,
            "status": self.status,
            "arguments": self.arguments,
            "result": self.result,
            "error": self.error,
            "meta": self.meta,
            "redactions": list(self.redactions),
            "truncated": self.truncated,
        }

    @classmethod
    def from_record(cls, record: Mapping[str, Any]) -> TraceCall:
        """Rebuild one call, rejecting a record this module cannot interpret."""
        if "error" not in record:
            raise InvalidTracePayload("call entry has no 'error' field (null when the call succeeded)")
        raw_error = record.get("error")
        return cls(
            call_id=_required_text(record, "call_id"),
            name=_required_text(record, "name"),
            turn=_index(record, "turn"),
            step=_index(record, "step"),
            seq=_optional_index(record, "seq"),
            started_at=_optional_index(record, "started_at"),
            ended_at=_optional_index(record, "ended_at"),
            status=_status(record),
            arguments=_text(record, "arguments"),
            result=_text(record, "result"),
            error=None if raw_error is None else _parse_error(raw_error),
            meta=_parse_meta(record.get("meta")),
            redactions=_texts(record, "redactions"),
            truncated=_flag(record, "truncated"),
        )


@dataclass(frozen=True)
class TraceRecord:
    """One immutable delivery of one turn's trace."""

    trace_id: str
    session_id: str
    turn: int
    cwd: str | None
    calls: tuple[TraceCall, ...]
    gaps: tuple[str, ...]
    received_at: datetime

    @classmethod
    def from_request(cls, body: Body, *, received_at: datetime | None = None) -> TraceRecord:
        """Validate one v1 body and derive its trace identity."""
        version = body.get("v")
        if isinstance(version, bool) or not isinstance(version, int) or version != TRACE_PROTOCOL_VERSION:
            raise InvalidTracePayload(f"'v' must be the integer {TRACE_PROTOCOL_VERSION}")
        session_id = _required_text(body, "session_id")
        if _EVENT_ID_SEPARATOR in session_id:
            raise InvalidTracePayload(f"'session_id' must not contain {_EVENT_ID_SEPARATOR!r}")
        turn = _index(body, "turn")
        cwd = body.get("cwd")
        if cwd is not None and (not isinstance(cwd, str) or not cwd.strip()):
            raise InvalidTracePayload("'cwd' must be a non-empty string when present")
        calls = _parse_calls(body.get("calls"))
        if "gaps" not in body:
            raise InvalidTracePayload("'gaps' is required (use [] when every call has a result)")
        gaps = _parse_gaps(body.get("gaps"))
        return cls(
            trace_id=f"{session_id}{_EVENT_ID_SEPARATOR}{turn}",
            session_id=session_id,
            turn=turn,
            cwd=None if cwd is None else str(cwd),
            calls=calls,
            gaps=gaps,
            received_at=received_at or datetime.now(UTC),
        )

    @classmethod
    def from_record(cls, record: Body) -> TraceRecord:
        """Rebuild one stored record, rejecting inconsistent files."""
        if record.get("schema_version") != TRACE_SCHEMA_VERSION:
            raise InvalidTracePayload("unsupported trace schema version")
        received_at = _parse_time(record.get("received_at"))
        request = record.get("request")
        if not isinstance(request, Mapping):
            raise InvalidTracePayload("trace record has no request mapping")
        stored = cls.from_request(request, received_at=received_at)
        if record.get("trace_id") != stored.trace_id:
            raise InvalidTracePayload("trace record trace_id does not match its request")
        return stored

    def request_payload(self) -> dict[str, Any]:
        """The canonical v1 request body carried by this record."""
        payload: dict[str, Any] = {
            "v": TRACE_PROTOCOL_VERSION,
            "session_id": self.session_id,
            "turn": self.turn,
        }
        if self.cwd is not None:
            payload["cwd"] = self.cwd
        payload["calls"] = [call.to_record() for call in self.calls]
        payload["gaps"] = list(self.gaps)
        return payload

    def to_record(self) -> dict[str, Any]:
        """The persisted record: evidence body plus receipt metadata."""
        return {
            "schema_version": TRACE_SCHEMA_VERSION,
            "trace_id": self.trace_id,
            "received_at": self.received_at.isoformat(),
            "request": self.request_payload(),
        }

    def content_digest(self) -> str:
        """Content identity: two deliveries of the same trace share this digest."""
        payload = self.request_payload()
        canonical = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(canonical.encode()).hexdigest()


@dataclass(frozen=True)
class TraceView:
    """One ``(session_id, turn)`` merged from every delivery seen so far."""

    trace_id: str
    session_id: str
    turn: int
    cwd: str | None
    calls: tuple[TraceCall, ...]
    gaps: tuple[str, ...]
    observations: int
    received_at: datetime
    observed_at: datetime
    conflicts: tuple[str, ...]


@dataclass(frozen=True)
class InvalidTrace:
    """One stored trace file that could not be read back."""

    path: Path
    reason: str


@dataclass(frozen=True)
class TraceScan:
    """Every readable delivery plus the merged views and the unreadable files."""

    records: tuple[TraceRecord, ...]
    views: tuple[TraceView, ...]
    invalid: tuple[InvalidTrace, ...]


class TraceStore:
    """Immutable trace deliveries under ``<workspace>/<metadata_dir>/formem/traces``.

    Layout: ``traces/<group digest>/<content digest>.json`` so duplicate content
    lands on the same path and one group's deliveries stay together.
    """

    def __init__(self, root: Path) -> None:
        self.root = Path(root)

    @classmethod
    def from_workspace(cls, workspace: str | Path, metadata_dir: str) -> TraceStore:
        """Point at the trace directory of one ReMe workspace."""
        return cls(Path(workspace) / metadata_dir / _TRACE_DIR)

    def path_for(self, record: TraceRecord) -> Path:
        """Stable path for one delivery: group by trace id, name by content."""
        group = hashlib.sha256(record.trace_id.encode()).hexdigest()[:16]
        return self.root / group / f"{record.content_digest()}.json"

    def save(self, record: TraceRecord) -> SaveOutcome:
        """Persist one delivery and report whether it is new, repeated or a later observation."""
        path = self.path_for(record)
        group = path.parent
        existing = sorted(group.glob("*.json")) if group.is_dir() else []
        text = json.dumps(record.to_record(), ensure_ascii=False, indent=2) + "\n"
        if create_atomic(path, text):
            return "observed" if existing else "new"
        stored = TraceRecord.from_record(_read_record(path))
        if stored.content_digest() != record.content_digest():
            raise TraceConflictError(f"trace {record.trace_id} holds different content at one path")
        return "duplicate"

    def scan(self) -> TraceScan:
        """Read every delivery, oldest first, merging views and isolating bad files."""
        records: list[TraceRecord] = []
        invalid: list[InvalidTrace] = []
        if self.root.is_dir():
            for path in sorted(self.root.rglob("*.json")):
                try:
                    records.append(TraceRecord.from_record(_read_record(path)))
                except Exception as error:  # noqa: BLE001 - one bad file must not hide the rest
                    invalid.append(InvalidTrace(path=path, reason=f"{type(error).__name__}: {error}"))
        records.sort(key=lambda record: (record.received_at, record.trace_id))
        return TraceScan(
            records=tuple(records),
            views=merge_records(records),
            invalid=tuple(invalid),
        )


def merge_records(records: list[TraceRecord]) -> tuple[TraceView, ...]:
    """Merge deliveries per ``(session_id, turn)`` keeping the earliest visible result."""
    groups: dict[str, list[TraceRecord]] = {}
    for record in records:
        groups.setdefault(record.trace_id, []).append(record)
    views: list[TraceView] = []
    for trace_id, group in groups.items():
        ordered = sorted(group, key=lambda item: item.received_at)
        merged, conflicts = _merge_calls(ordered)
        resolved = {call.call_id for call in merged if call.observed}
        unobserved = [call.call_id for call in merged if not call.observed]
        earliest = [gap for gap in ordered[0].gaps if gap not in resolved]
        views.append(
            TraceView(
                trace_id=trace_id,
                session_id=ordered[0].session_id,
                turn=ordered[0].turn,
                cwd=ordered[0].cwd,
                calls=merged,
                gaps=tuple(dict.fromkeys((*earliest, *unobserved))),
                observations=len(ordered),
                received_at=ordered[0].received_at,
                observed_at=ordered[-1].received_at,
                conflicts=conflicts,
            ),
        )
    views.sort(key=lambda view: (view.received_at, view.session_id, view.turn))
    return tuple(views)


def _merge_calls(records: list[TraceRecord]) -> tuple[tuple[TraceCall, ...], tuple[str, ...]]:
    """First delivery wins for identity and arguments; the earliest result wins for outcome."""
    order: list[str] = []
    merged: dict[str, TraceCall] = {}
    conflicts: list[str] = []
    for record in records:
        for call in record.calls:
            current = merged.get(call.call_id)
            if current is None:
                order.append(call.call_id)
                merged[call.call_id] = call
                continue
            redactions = tuple(dict.fromkeys((*current.redactions, *call.redactions)))
            if not current.observed and call.observed:
                merged[call.call_id] = _with_outcome(current, call, redactions)
                continue
            identity_changed = (current.name, current.arguments, current.turn, current.step) != (
                call.name,
                call.arguments,
                call.turn,
                call.step,
            )
            outcome_changed = current.observed and call.observed and _outcome(current) != _outcome(call)
            if (identity_changed or outcome_changed) and call.call_id not in conflicts:
                conflicts.append(call.call_id)
            merged[call.call_id] = _with_identity(current, redactions)
    return tuple(merged[call_id] for call_id in order), tuple(conflicts)


def _with_identity(call: TraceCall, redactions: tuple[str, ...]) -> TraceCall:
    return TraceCall(
        call_id=call.call_id,
        name=call.name,
        turn=call.turn,
        step=call.step,
        seq=call.seq,
        started_at=call.started_at,
        ended_at=call.ended_at,
        status=call.status,
        arguments=call.arguments,
        result=call.result,
        error=call.error,
        meta=call.meta,
        redactions=redactions,
        truncated=call.truncated,
    )


def _with_outcome(earliest: TraceCall, later: TraceCall, redactions: tuple[str, ...]) -> TraceCall:
    return TraceCall(
        call_id=earliest.call_id,
        name=earliest.name,
        turn=earliest.turn,
        step=earliest.step,
        seq=earliest.seq,
        started_at=earliest.started_at,
        ended_at=later.ended_at,
        status=later.status,
        arguments=earliest.arguments,
        result=later.result,
        error=later.error,
        meta=earliest.meta,
        redactions=redactions,
        truncated=earliest.truncated,
    )


def _outcome(call: TraceCall) -> tuple[Any, ...]:
    return (call.status, call.result, json.dumps(call.error, sort_keys=True) if call.error is not None else None)


def _parse_calls(value: Any) -> tuple[TraceCall, ...]:
    if not isinstance(value, list) or not value:
        raise InvalidTracePayload("'calls' must be a non-empty list")
    calls: list[TraceCall] = []
    seen: set[str] = set()
    for item in value:
        if not isinstance(item, Mapping):
            raise InvalidTracePayload("'calls' entries must be objects")
        call = TraceCall.from_record(item)
        if call.call_id in seen:
            raise InvalidTracePayload(f"'calls' contains call_id {call.call_id!r} twice")
        seen.add(call.call_id)
        calls.append(call)
    return tuple(calls)


def _parse_gaps(value: Any) -> tuple[str, ...]:
    """Gaps name calls without a visible result, including ones the sender dropped."""
    if not isinstance(value, list) or not all(isinstance(item, str) and item for item in value):
        raise InvalidTracePayload("'gaps' must be a list of call ids")
    return tuple(dict.fromkeys(value))


def _parse_meta(value: Any) -> Any:
    """Keep meta only when it can travel as JSON, so one bad call cannot break a scan."""
    if value is None:
        return None
    try:
        json.dumps(value)
    except (TypeError, ValueError) as error:
        raise InvalidTracePayload(f"'meta' must be JSON serializable: {error}") from error
    return value


def _required_text(record: Mapping[str, Any], key: str) -> str:
    value = record.get(key)
    if not isinstance(value, str) or not value.strip():
        raise InvalidTracePayload(f"'{key}' must be a non-empty string")
    return value


def _text(record: Mapping[str, Any], key: str) -> str:
    value = record.get(key)
    if not isinstance(value, str):
        raise InvalidTracePayload(f"'{key}' must be a string")
    return value


def _texts(record: Mapping[str, Any], key: str) -> tuple[str, ...]:
    value = record.get(key)
    if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
        raise InvalidTracePayload(f"'{key}' must be a list of strings")
    return tuple(value)


def _index(record: Mapping[str, Any], key: str) -> int:
    value = record.get(key)
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise InvalidTracePayload(f"'{key}' must be a non-negative integer")
    return value


def _optional_index(record: Mapping[str, Any], key: str) -> int | None:
    value = record.get(key)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise InvalidTracePayload(f"'{key}' must be a non-negative integer or null")
    return value


def _status(record: Mapping[str, Any]) -> str:
    value = record.get("status")
    if not isinstance(value, str) or value not in _STATUSES:
        raise InvalidTracePayload("'status' must be one of ok, error, unknown")
    return value


def _flag(record: Mapping[str, Any], key: str) -> bool:
    value = record.get(key)
    if not isinstance(value, bool):
        raise InvalidTracePayload(f"'{key}' must be a boolean")
    return value


def _parse_time(value: Any) -> datetime:
    if not isinstance(value, str):
        raise InvalidTracePayload("trace record has no received_at")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as error:
        raise InvalidTracePayload(f"invalid received_at: {error}") from error
    if parsed.tzinfo is None:
        raise InvalidTracePayload("received_at must include a timezone")
    return parsed


def _read_record(path: Path) -> Body:
    record = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(record, Mapping):
        raise InvalidTracePayload("trace record must be a mapping")
    return record
