"""Tests for the DSH v1 ingest payload contract and RawEvent shape."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest

from formem.events import InvalidIngestPayload, RawEvent

IngestPayload = Callable[..., dict[str, Any]]


def test_valid_payload_derives_stable_event_id(ingest_payload: IngestPayload) -> None:
    event = RawEvent.from_request(ingest_payload())

    assert event.event_id == "session-1:7"
    assert event.session_id == "session-1"
    assert event.turn == 7
    assert event.cwd == "/work/project"
    assert [(m.role, m.text) for m in event.messages] == [
        ("user", "label alpha: 把构建脚本迁到 just"),
        ("assistant", "token beta: 迁移完成，入口在 justfile"),
    ]


def test_payload_without_cwd_is_valid(ingest_payload: IngestPayload) -> None:
    payload = ingest_payload()
    del payload["cwd"]

    event = RawEvent.from_request(payload)

    assert event.cwd is None
    assert "cwd" not in event.request_payload()


def test_user_only_turn_is_valid(ingest_payload: IngestPayload) -> None:
    payload = ingest_payload(messages=[{"role": "user", "text": "只有用户文本"}])

    event = RawEvent.from_request(payload)

    assert [m.role for m in event.messages] == ["user"]


def test_envelope_extras_are_not_evidence(ingest_payload: IngestPayload) -> None:
    payload = ingest_payload()
    payload["metadata"] = {"transport": "http"}
    payload["extra_field"] = 1

    event = RawEvent.from_request(payload)

    assert event.request_payload() == ingest_payload()


@pytest.mark.parametrize(
    "mutate",
    [
        pytest.param(lambda p: p.pop("v"), id="missing-version"),
        pytest.param(lambda p: p.update(v=2), id="unknown-version"),
        pytest.param(lambda p: p.update(v=True), id="boolean-version"),
        pytest.param(lambda p: p.update(v="1"), id="string-version"),
        pytest.param(lambda p: p.pop("session_id"), id="missing-session"),
        pytest.param(lambda p: p.update(session_id=""), id="empty-session"),
        pytest.param(lambda p: p.update(session_id=123), id="numeric-session"),
        pytest.param(lambda p: p.update(session_id="a:b"), id="colon-session"),
        pytest.param(lambda p: p.pop("turn"), id="missing-turn"),
        pytest.param(lambda p: p.update(turn="7"), id="string-turn"),
        pytest.param(lambda p: p.update(turn=True), id="boolean-turn"),
        pytest.param(lambda p: p.update(turn=-1), id="negative-turn"),
        pytest.param(lambda p: p.pop("messages"), id="missing-messages"),
        pytest.param(lambda p: p.update(messages=[]), id="empty-messages"),
        pytest.param(lambda p: p.update(messages="not-a-list"), id="non-list-messages"),
        pytest.param(
            lambda p: p.update(messages=[{"role": "system", "text": "x"}]),
            id="unknown-role",
        ),
        pytest.param(
            lambda p: p.update(messages=[{"role": "user", "text": ""}]),
            id="empty-text",
        ),
        pytest.param(
            lambda p: p.update(messages=[{"role": "user", "text": 1}]),
            id="non-string-text",
        ),
        pytest.param(
            lambda p: p.update(messages=[{"role": "assistant", "text": "only assistant"}]),
            id="no-user-text",
        ),
        pytest.param(
            lambda p: p.update(messages=[{"role": "user", "text": "\n\t "}]),
            id="blank-text",
        ),
        pytest.param(
            lambda p: p.update(messages=[{"role": ["user"], "text": "x"}]),
            id="unhashable-role",
        ),
        pytest.param(lambda p: p.update(cwd=""), id="empty-cwd"),
        pytest.param(lambda p: p.update(cwd=3), id="non-string-cwd"),
    ],
)
def test_invalid_payload_is_rejected(ingest_payload: IngestPayload, mutate: Callable[[dict], None]) -> None:
    payload = ingest_payload()
    mutate(payload)

    with pytest.raises(InvalidIngestPayload):
        RawEvent.from_request(payload)


def test_record_round_trip_preserves_the_request(ingest_payload: IngestPayload) -> None:
    event = RawEvent.from_request(ingest_payload())

    restored = RawEvent.from_record(event.to_record())

    assert restored == event
    assert restored.request_payload() == ingest_payload()
