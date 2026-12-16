"""Tests for the execution-trace evidence layer: v1 validation, storage, scanning and merging."""

from __future__ import annotations

import json
import threading
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from formem.trace import (
    InvalidTrace,
    InvalidTracePayload,
    TraceCall,
    TraceRecord,
    TraceScan,
    TraceStore,
    TraceView,
)

START = datetime(2026, 12, 16, 3, 0, tzinfo=UTC)
START_MS = 1_700_000_000_000


def _at(minutes: int) -> datetime:
    return START + timedelta(minutes=minutes)


def _call(**overrides: Any) -> dict[str, Any]:
    """Build one valid completed call payload."""
    call: dict[str, Any] = {
        "call_id": "call-1",
        "name": "bash",
        "turn": 7,
        "step": 2,
        "seq": 11,
        "started_at": START_MS,
        "ended_at": START_MS + 250,
        "status": "ok",
        "arguments": '{"cmd": "uv run pytest"}',
        "result": "12 passed",
        "error": None,
        "meta": {"exit_code": 0},
        "redactions": [],
        "truncated": False,
    }
    call.update(overrides)
    return call


def _pending_call(call_id: str = "call-1", **overrides: Any) -> dict[str, Any]:
    """Build one still-pending call: no observable result yet."""
    pending: dict[str, Any] = {
        "call_id": call_id,
        "ended_at": None,
        "status": "unknown",
        "result": "",
        "error": None,
        "seq": None,
        "started_at": None,
        "meta": None,
    }
    pending.update(overrides)
    return _call(**pending)


def _payload(*calls: dict[str, Any], **overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "v": 1,
        "session_id": "session-1",
        "turn": 7,
        "cwd": "/work/project",
        "calls": list(calls) if calls else [_call()],
        "gaps": [],
    }
    payload.update(overrides)
    return payload


def _store(tmp_path: Path) -> TraceStore:
    return TraceStore.from_workspace(tmp_path, "metadata")


def _json_files(store: TraceStore) -> list[Path]:
    return sorted(store.root.rglob("*.json"))


def test_valid_payload_builds_and_round_trips_a_trace_record() -> None:
    payload = _payload()
    received_at = _at(0)

    record = TraceRecord.from_request(payload, received_at=received_at)

    assert record.trace_id == "session-1:7"
    assert (record.session_id, record.turn, record.cwd) == ("session-1", 7, "/work/project")
    assert record.received_at == received_at
    assert record.gaps == ()
    assert len(record.calls) == 1
    call = record.calls[0]
    assert isinstance(call, TraceCall)
    assert (call.call_id, call.name, call.turn, call.step) == ("call-1", "bash", 7, 2)
    assert (call.seq, call.started_at, call.ended_at) == (11, START_MS, START_MS + 250)
    assert (call.status, call.arguments, call.result) == ("ok", '{"cmd": "uv run pytest"}', "12 passed")
    assert call.error is None
    assert call.meta == {"exit_code": 0}
    assert call.redactions == ()
    assert call.truncated is False
    assert record.request_payload() == payload

    stored = record.to_record()
    assert stored["schema_version"] == 1
    assert stored["trace_id"] == "session-1:7"
    assert stored["received_at"] == received_at.isoformat()
    assert stored["request"] == payload
    assert TraceRecord.from_record(stored) == record


def test_optional_fields_may_be_absent_or_null() -> None:
    absent = _call(call_id="call-absent", status="unknown", result="")
    for key in ("seq", "started_at", "ended_at", "meta"):
        absent.pop(key)
    explicit = _call(
        call_id="call-explicit",
        seq=None,
        started_at=None,
        ended_at=None,
        meta=None,
        status="unknown",
        result="",
    )
    payload = _payload(absent, explicit, cwd=None, gaps=["call-absent", "call-explicit"])

    record = TraceRecord.from_request(payload)

    assert record.cwd is None
    assert record.gaps == ("call-absent", "call-explicit")
    for call in record.calls:
        assert call.seq is None
        assert call.started_at is None
        assert call.ended_at is None
        assert call.meta is None
        assert call.status == "unknown"
        assert call.result == ""
    assert TraceRecord.from_record(record.to_record()) == record


def test_error_reason_may_be_null_and_is_treated_as_absent() -> None:
    error = {"name": "ToolError", "code": "E_BROKEN", "reason": None}
    record = TraceRecord.from_request(_payload(_call(status="error", result="", error=error)))

    call = record.calls[0]
    assert isinstance(call.error, dict)
    assert call.error["name"] == "ToolError"
    assert call.error["code"] == "E_BROKEN"
    assert call.error.get("reason") is None
    assert TraceRecord.from_record(record.to_record()) == record


def test_error_object_is_stored_as_a_mapping() -> None:
    error = {"name": "ToolError", "code": "E_BROKEN", "reason": "exit status 1"}
    record = TraceRecord.from_request(_payload(_call(status="error", result="", error=error)))

    call = record.calls[0]
    assert isinstance(call.error, dict)
    assert call.error == error
    assert TraceRecord.from_record(record.to_record()) == record


def test_unknown_fields_are_ignored_and_not_written_back(tmp_path: Path) -> None:
    error = {"name": "ToolError", "code": "E_BROKEN", "reason": "exit status 1"}
    clean_call = _call(status="error", result="", error=error)
    clean = _payload(clean_call)
    dirty_call = {**clean_call, "extra": "ignored", "error": {**error, "detail": "ignored"}}
    dirty = {**clean, "metadata": {"transport": "http"}, "extra": "ignored"}
    dirty["calls"] = [dirty_call]

    record = TraceRecord.from_request(dirty)

    assert record.request_payload() == clean
    assert record.to_record()["request"] == clean

    store = _store(tmp_path)
    assert store.save(record) == "new"
    stored = json.loads(store.path_for(record).read_text(encoding="utf-8"))
    assert stored["request"] == clean
    assert "ignored" not in json.dumps(stored)

    stored["extra"] = "ignored"
    assert TraceRecord.from_record(stored) == record


@pytest.mark.parametrize("field", ["v", "session_id", "turn", "calls", "gaps"])
def test_missing_required_top_level_field_is_rejected(field: str) -> None:
    payload = _payload()
    payload.pop(field)

    with pytest.raises(InvalidTracePayload):
        TraceRecord.from_request(payload)


@pytest.mark.parametrize(
    "field",
    [
        "call_id",
        "name",
        "turn",
        "step",
        "status",
        "arguments",
        "result",
        "error",
        "redactions",
        "truncated",
    ],
)
def test_missing_required_call_field_is_rejected(field: str) -> None:
    call = _call()
    call.pop(field)

    with pytest.raises(InvalidTracePayload):
        TraceRecord.from_request(_payload(call))


@pytest.mark.parametrize("version", [True, False, 2, 1.0, "1", None])
def test_version_must_be_exactly_one(version: Any) -> None:
    with pytest.raises(InvalidTracePayload):
        TraceRecord.from_request(_payload(v=version))


@pytest.mark.parametrize("session_id", ["", "   ", 123, "a:b", ":x", "x:"])
def test_session_id_must_be_a_non_empty_string_without_colon(session_id: Any) -> None:
    with pytest.raises(InvalidTracePayload):
        TraceRecord.from_request(_payload(session_id=session_id))


@pytest.mark.parametrize("turn", [-1, True, "7", 1.5])
def test_turn_must_be_a_non_negative_integer(turn: Any) -> None:
    with pytest.raises(InvalidTracePayload):
        TraceRecord.from_request(_payload(turn=turn))


@pytest.mark.parametrize("calls", [[], "calls", None, [1]])
def test_calls_must_be_a_non_empty_list_of_objects(calls: Any) -> None:
    with pytest.raises(InvalidTracePayload):
        TraceRecord.from_request(_payload(calls=calls))


@pytest.mark.parametrize("status", ["cancelled", "OK", 1, None])
def test_call_status_must_be_known(status: Any) -> None:
    with pytest.raises(InvalidTracePayload):
        TraceRecord.from_request(_payload(_call(status=status)))


@pytest.mark.parametrize(
    "error",
    [
        "boom",
        ["boom"],
        {"name": "ToolError"},
        {"code": "E_BROKEN"},
        {"name": "", "code": "E_BROKEN"},
        {"name": "ToolError", "code": ""},
        {"name": 1, "code": "E_BROKEN"},
        {"name": "ToolError", "code": 2},
        {"name": "ToolError", "code": "E_BROKEN", "reason": 42},
    ],
)
def test_malformed_error_shape_is_rejected(error: Any) -> None:
    with pytest.raises(InvalidTracePayload):
        TraceRecord.from_request(_payload(_call(error=error)))


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("call_id", ""),
        ("call_id", "   "),
        ("call_id", 1),
        ("name", ""),
        ("name", "   "),
        ("name", 1),
    ],
)
def test_call_identity_fields_must_be_non_empty_strings(field: str, value: Any) -> None:
    with pytest.raises(InvalidTracePayload):
        TraceRecord.from_request(_payload(_call(**{field: value})))


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("arguments", None),
        ("arguments", 1),
        ("arguments", {"cmd": "x"}),
        ("result", None),
        ("result", 1),
        ("result", ["done"]),
    ],
)
def test_call_text_fields_must_be_strings(field: str, value: Any) -> None:
    with pytest.raises(InvalidTracePayload):
        TraceRecord.from_request(_payload(_call(**{field: value})))


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("turn", -1),
        ("turn", True),
        ("turn", "7"),
        ("turn", 1.5),
        ("step", -1),
        ("step", False),
        ("step", "2"),
        ("seq", -1),
        ("seq", True),
        ("seq", "11"),
        ("seq", 1.5),
        ("started_at", -1),
        ("started_at", True),
        ("started_at", "100"),
        ("ended_at", -1),
        ("ended_at", False),
        ("ended_at", "200"),
    ],
)
def test_call_index_fields_must_be_non_negative_integers(field: str, value: Any) -> None:
    with pytest.raises(InvalidTracePayload):
        TraceRecord.from_request(_payload(_call(**{field: value})))


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("redactions", "api_key"),
        ("redactions", [1]),
        ("redactions", None),
        ("truncated", 1),
        ("truncated", "false"),
        ("truncated", None),
    ],
)
def test_redactions_and_truncated_shapes(field: str, value: Any) -> None:
    with pytest.raises(InvalidTracePayload):
        TraceRecord.from_request(_payload(_call(**{field: value})))


def test_redactions_and_truncation_are_preserved() -> None:
    record = TraceRecord.from_request(
        _payload(_call(redactions=["api_key", "bearer"], truncated=True, result="[truncated]")),
    )

    call = record.calls[0]
    assert call.redactions == ("api_key", "bearer")
    assert call.truncated is True
    assert TraceRecord.from_record(record.to_record()) == record


@pytest.mark.parametrize("cwd", ["", "   ", 3, ["/work"]])
def test_cwd_must_be_a_non_empty_string_when_present(cwd: Any) -> None:
    with pytest.raises(InvalidTracePayload):
        TraceRecord.from_request(_payload(cwd=cwd))


@pytest.mark.parametrize("gaps", ["call-1", [1], [None], None])
def test_gaps_must_be_a_list_of_strings(gaps: Any) -> None:
    with pytest.raises(InvalidTracePayload):
        TraceRecord.from_request(_payload(gaps=gaps))


def test_gaps_may_name_calls_outside_the_payload() -> None:
    payload = _payload(gaps=["call-dropped"])

    record = TraceRecord.from_request(payload)

    assert record.gaps == ("call-dropped",)
    assert record.request_payload()["gaps"] == ["call-dropped"]
    assert TraceRecord.from_record(record.to_record()) == record


def test_duplicate_call_ids_within_a_payload_are_rejected() -> None:
    calls = [_call(call_id="call-1"), _call(call_id="call-1", name="read")]

    with pytest.raises(InvalidTracePayload):
        TraceRecord.from_request(_payload(*calls))


@pytest.mark.parametrize("meta", [object(), {1, 2}])
def test_non_json_meta_is_rejected(meta: Any) -> None:
    with pytest.raises(InvalidTracePayload):
        TraceRecord.from_request(_payload(_call(meta=meta)))


def test_from_record_rejects_wrong_schema_version() -> None:
    stored = TraceRecord.from_request(_payload()).to_record()
    stored["schema_version"] = 2

    with pytest.raises(InvalidTracePayload):
        TraceRecord.from_record(stored)


def test_from_record_rejects_mismatched_trace_id() -> None:
    stored = TraceRecord.from_request(_payload()).to_record()
    stored["trace_id"] = "session-1:999"

    with pytest.raises(InvalidTracePayload):
        TraceRecord.from_record(stored)


def test_store_lives_under_metadata_formem_traces(tmp_path: Path) -> None:
    store = _store(tmp_path)
    assert store.root == tmp_path / "metadata" / "formem" / "traces"
    record = TraceRecord.from_request(_payload(), received_at=_at(0))
    path = store.path_for(record)

    assert path.is_relative_to(store.root)
    assert path.suffix == ".json"
    assert store.save(record) == "new"
    assert path.is_file()
    assert not path.is_relative_to(tmp_path / "daily")

    redelivered = TraceRecord.from_request(_payload(), received_at=_at(5))
    assert store.path_for(redelivered) == path
    changed = TraceRecord.from_request(_payload(_call(result="different")), received_at=_at(5))
    assert store.path_for(changed) != path


def test_identical_redelivery_is_duplicate_and_keeps_one_file(tmp_path: Path) -> None:
    store = _store(tmp_path)
    first = TraceRecord.from_request(_payload(), received_at=_at(0))
    assert store.save(first) == "new"
    path = store.path_for(first)
    before = path.read_bytes()

    second = TraceRecord.from_request(_payload(), received_at=_at(5))

    assert store.save(second) == "duplicate"
    assert path.read_bytes() == before
    assert _json_files(store) == [path]
    scan = store.scan()
    assert len(scan.records) == 1
    assert scan.records[0].received_at == _at(0)
    view = scan.views[0]
    assert isinstance(view, TraceView)
    assert (view.received_at, view.observed_at, view.observations) == (_at(0), _at(0), 1)


def test_observed_delivery_adds_a_file_and_keeps_evidence_immutable(tmp_path: Path) -> None:
    store = _store(tmp_path)
    first = TraceRecord.from_request(
        _payload(_pending_call("call-1", started_at=START_MS), gaps=["call-1"]),
        received_at=_at(0),
    )
    assert store.save(first) == "new"
    first_path = store.path_for(first)
    before = first_path.read_bytes()

    second = TraceRecord.from_request(
        _payload(_call(result="done", ended_at=START_MS + 250)),
        received_at=_at(5),
    )
    assert store.save(second) == "observed"

    assert first_path.read_bytes() == before
    assert _json_files(store) == sorted([first_path, store.path_for(second)])
    scan = store.scan()
    assert [record.received_at for record in scan.records] == [_at(0), _at(5)]
    assert scan.records[0].calls[0].ended_at is None
    view = scan.views[0]
    assert (view.received_at, view.observed_at, view.observations) == (_at(0), _at(5), 2)
    assert view.calls[0].result == "done"
    assert view.calls[0].ended_at == START_MS + 250
    assert view.gaps == ()

    third = TraceRecord.from_request(
        _payload(_call(result="done", ended_at=START_MS + 250)),
        received_at=_at(6),
    )
    assert store.save(third) == "duplicate"
    assert len(_json_files(store)) == 2


def test_concurrent_observations_never_overwrite_each_other(tmp_path: Path) -> None:
    store = _store(tmp_path)
    records = [
        TraceRecord.from_request(_payload(_call(result="first")), received_at=_at(0)),
        TraceRecord.from_request(_payload(_call(result="second")), received_at=_at(1)),
    ]
    barrier = threading.Barrier(2)
    outcomes: dict[str, str] = {}
    lock = threading.Lock()

    def save(record: TraceRecord) -> None:
        barrier.wait(timeout=5)
        outcome = store.save(record)
        with lock:
            outcomes[record.calls[0].result] = outcome

    threads = [threading.Thread(target=save, args=(record,)) for record in records]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=5)

    assert set(outcomes.values()) <= {"new", "observed"}
    files = _json_files(store)
    assert len(files) == 2
    contents = [path.read_text(encoding="utf-8") for path in files]
    assert any('"first"' in content for content in contents)
    assert any('"second"' in content for content in contents)
    view = store.scan().views[0]
    assert (view.observations, view.conflicts) == (2, ("call-1",))


def test_scan_orders_records_by_receipt_and_groups_views(tmp_path: Path) -> None:
    store = _store(tmp_path)
    later_turn = TraceRecord.from_request(_payload(_call(turn=2), turn=2), received_at=_at(10))
    earlier_turn = TraceRecord.from_request(_payload(_call(turn=1), turn=1), received_at=_at(0))
    later_observation = TraceRecord.from_request(
        _payload(_call(turn=2, result="later"), turn=2),
        received_at=_at(20),
    )
    store.save(later_turn)
    store.save(earlier_turn)
    store.save(later_observation)

    scan = store.scan()

    assert [record.trace_id for record in scan.records] == ["session-1:1", "session-1:2", "session-1:2"]
    assert [record.received_at for record in scan.records] == [_at(0), _at(10), _at(20)]
    assert [view.trace_id for view in scan.views] == ["session-1:1", "session-1:2"]
    assert (scan.views[1].received_at, scan.views[1].observed_at, scan.views[1].observations) == (
        _at(10),
        _at(20),
        2,
    )


def test_scan_of_missing_trace_directory_is_empty(tmp_path: Path) -> None:
    store = TraceStore.from_workspace(tmp_path, "metadata")

    assert store.scan() == TraceScan(records=(), views=(), invalid=())


def test_unreadable_trace_files_are_isolated_into_invalid(tmp_path: Path) -> None:
    store = _store(tmp_path)
    valid = TraceRecord.from_request(_payload(), received_at=_at(0))
    assert store.save(valid) == "new"
    valid_path = store.path_for(valid)

    (store.root / "corrupt.json").write_text("{not json", encoding="utf-8")
    (store.root / "not-utf8.json").write_bytes(b"\xff\xfe\x00")
    wrong_schema = valid.to_record()
    wrong_schema["schema_version"] = 2
    (valid_path.parent / "wrong-schema.json").write_text(json.dumps(wrong_schema), encoding="utf-8")
    wrong_id = valid.to_record()
    wrong_id["trace_id"] = "session-1:999"
    (valid_path.parent / "wrong-id.json").write_text(json.dumps(wrong_id), encoding="utf-8")
    empty_calls = valid.to_record()
    empty_calls["request"]["calls"] = []
    (valid_path.parent / "empty-calls.json").write_text(json.dumps(empty_calls), encoding="utf-8")

    scan = store.scan()

    assert [record.trace_id for record in scan.records] == ["session-1:7"]
    assert [view.trace_id for view in scan.views] == ["session-1:7"]
    assert {entry.path.name for entry in scan.invalid} == {
        "corrupt.json",
        "not-utf8.json",
        "wrong-schema.json",
        "wrong-id.json",
        "empty-calls.json",
    }
    assert all(isinstance(entry, InvalidTrace) for entry in scan.invalid)
    assert all(entry.reason for entry in scan.invalid)


def test_parallel_calls_keep_their_observed_order_across_deliveries(tmp_path: Path) -> None:
    store = _store(tmp_path)
    parallel = (("call-b", "bash", "b"), ("call-a", "read", "a"), ("call-c", "grep", "c"))
    pending = _payload(
        *(
            _pending_call(call_id, name=name, started_at=START_MS, meta={"exit_code": 0})
            for call_id, name, _ in parallel
        ),
        gaps=[call_id for call_id, _, _ in parallel],
    )
    resolved = _payload(
        *(
            _call(call_id=call_id, name=name, seq=None, started_at=START_MS, result=result)
            for call_id, name, result in parallel
        ),
    )
    assert store.save(TraceRecord.from_request(pending, received_at=_at(0))) == "new"
    assert store.save(TraceRecord.from_request(resolved, received_at=_at(5))) == "observed"

    view = store.scan().views[0]

    assert [call.call_id for call in view.calls] == ["call-b", "call-a", "call-c"]
    assert [call.result for call in view.calls] == ["b", "a", "c"]
    assert (view.observations, view.gaps, view.conflicts) == (2, (), ())


def test_late_result_merges_earliest_visible_result_and_advances_times(tmp_path: Path) -> None:
    store = _store(tmp_path)
    first = TraceRecord.from_request(
        _payload(
            _pending_call("call-1", started_at=START_MS, seq=11, meta={"exit_code": 0}),
            gaps=["call-1"],
        ),
        received_at=_at(0),
    )
    second = TraceRecord.from_request(_payload(_call(result="done")), received_at=_at(5))
    assert store.save(first) == "new"
    assert store.save(second) == "observed"

    view = store.scan().views[0]

    assert (view.received_at, view.observed_at, view.observations) == (_at(0), _at(5), 2)
    call = view.calls[0]
    assert (call.name, call.arguments, call.started_at) == (
        "bash",
        '{"cmd": "uv run pytest"}',
        START_MS,
    )
    assert (call.status, call.result, call.error, call.ended_at) == ("ok", "done", None, START_MS + 250)
    assert (view.gaps, view.conflicts) == ((), ())


def test_conflicting_observations_keep_the_earliest_result_and_mark_conflict(tmp_path: Path) -> None:
    store = _store(tmp_path)
    first = TraceRecord.from_request(
        _payload(_call(result="first", ended_at=START_MS + 200)),
        received_at=_at(0),
    )
    assert store.save(first) == "new"
    first_path = store.path_for(first)
    before = first_path.read_bytes()

    second = TraceRecord.from_request(
        _payload(
            _call(
                result="second",
                ended_at=START_MS + 300,
                status="error",
                error={"name": "ToolError", "code": "E_BROKEN", "reason": "boom"},
            ),
        ),
        received_at=_at(5),
    )
    assert store.save(second) == "observed"

    view = store.scan().views[0]
    assert view.conflicts == ("call-1",)
    call = view.calls[0]
    assert (call.status, call.result, call.error, call.ended_at) == ("ok", "first", None, START_MS + 200)
    assert (call.name, call.arguments, call.started_at) == (
        "bash",
        '{"cmd": "uv run pytest"}',
        START_MS,
    )
    assert (view.received_at, view.observed_at, view.observations) == (_at(0), _at(5), 2)
    assert view.gaps == ()
    assert first_path.read_bytes() == before
    assert store.scan().records[0].calls[0].result == "first"


def test_earliest_identity_fields_are_kept(tmp_path: Path) -> None:
    store = _store(tmp_path)
    first = TraceRecord.from_request(
        _payload(_call(name="bash", arguments='{"cmd": "old"}', started_at=START_MS, result="same")),
        received_at=_at(0),
    )
    second = TraceRecord.from_request(
        _payload(_call(name="shell", arguments='{"cmd": "new"}', started_at=START_MS + 50, result="same")),
        received_at=_at(5),
    )
    assert store.save(first) == "new"
    assert store.save(second) == "observed"

    view = store.scan().views[0]

    call = view.calls[0]
    assert (call.name, call.arguments, call.started_at) == ("bash", '{"cmd": "old"}', START_MS)
    assert (call.result, call.ended_at) == ("same", START_MS + 250)
    assert (view.observations, view.gaps) == (2, ())


def test_ended_at_alone_decides_whether_a_call_is_a_gap(tmp_path: Path) -> None:
    store = _store(tmp_path)
    failed_without_end = _call(
        call_id="call-error",
        status="error",
        ended_at=None,
        result="",
        error={"name": "ToolError", "code": "E1"},
    )
    unknown_with_end = _call(call_id="call-unknown", status="unknown", result="", ended_at=START_MS + 10)
    record = TraceRecord.from_request(
        _payload(failed_without_end, unknown_with_end, gaps=["call-error", "call-unknown"]),
        received_at=_at(0),
    )
    assert store.save(record) == "new"

    view = store.scan().views[0]

    assert view.gaps == ("call-error",)


def test_gaps_reflect_calls_without_observable_results(tmp_path: Path) -> None:
    store = _store(tmp_path)
    first = TraceRecord.from_request(
        _payload(
            _pending_call("call-a", started_at=START_MS, seq=1, meta={"exit_code": 0}),
            gaps=["call-a"],
        ),
        received_at=_at(0),
    )
    second = TraceRecord.from_request(
        _payload(
            _call(call_id="call-a", started_at=START_MS, seq=1, result="done"),
            _pending_call("call-b", started_at=START_MS + 10, seq=2, meta={"exit_code": 0}),
            _pending_call("call-c", started_at=START_MS + 20, seq=3, meta={"exit_code": 0}),
        ),
        received_at=_at(5),
    )
    assert store.save(first) == "new"
    assert store.save(second) == "observed"

    view = store.scan().views[0]

    assert [call.call_id for call in view.calls] == ["call-a", "call-b", "call-c"]
    assert view.gaps == ("call-b", "call-c")
    assert (view.received_at, view.observed_at, view.observations) == (_at(0), _at(5), 2)
    assert view.conflicts == ()


def test_gaps_keep_dropped_call_ids_from_the_earliest_record(tmp_path: Path) -> None:
    store = _store(tmp_path)
    first = TraceRecord.from_request(
        _payload(
            _pending_call("call-a", started_at=START_MS, seq=1, meta={"exit_code": 0}),
            gaps=["call-dropped", "call-a"],
        ),
        received_at=_at(0),
    )
    second = TraceRecord.from_request(
        _payload(
            _call(call_id="call-a", started_at=START_MS, seq=1, result="done"),
            _pending_call("call-b", started_at=START_MS + 10, seq=2, meta={"exit_code": 0}),
        ),
        received_at=_at(5),
    )
    assert store.save(first) == "new"
    assert store.save(second) == "observed"

    view = store.scan().views[0]

    assert [call.call_id for call in view.calls] == ["call-a", "call-b"]
    assert view.gaps == ("call-dropped", "call-b")
    assert view.observations == 2
