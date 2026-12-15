"""Tests for the EpisodeCandidate projection: stable path, frontmatter, body, no overwrite."""

from __future__ import annotations

import hashlib
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import yaml

from formem.candidate import (
    UNVERIFIED_NOTICE,
    candidate_relative_path,
    read_front_matter,
    render_candidate,
    write_candidate,
)
from formem.events import RawEvent

IngestPayload = Callable[..., dict[str, Any]]


def _event(ingest_payload: IngestPayload, *, received_at: datetime | None = None) -> RawEvent:
    return RawEvent.from_request(ingest_payload(), received_at=received_at)


def test_candidate_path_is_deterministic_and_date_partitioned(ingest_payload: IngestPayload) -> None:
    event = _event(ingest_payload, received_at=datetime(2026, 12, 14, 6, 5, 4, tzinfo=UTC))
    digest = hashlib.sha256(b"session-1:7").hexdigest()[:16]

    assert candidate_relative_path(event, "daily") == f"daily/2026-12-14/episode-{digest}.md"
    assert candidate_relative_path(event, "daily") == candidate_relative_path(event, "daily")


def test_candidate_day_follows_the_application_timezone(ingest_payload: IngestPayload) -> None:
    event = _event(ingest_payload, received_at=datetime(2026, 12, 13, 18, 30, tzinfo=UTC))

    assert candidate_relative_path(event, "daily", "Asia/Shanghai").startswith("daily/2026-12-14/")
    assert candidate_relative_path(event, "daily").startswith("daily/2026-12-13/")


def test_render_candidate_carries_provenance_and_original_text(ingest_payload: IngestPayload) -> None:
    received_at = datetime(2026, 12, 14, 6, 5, 4, tzinfo=UTC)
    event = _event(ingest_payload, received_at=received_at)

    document = render_candidate(event)
    _, front_matter_text, body = document.split("---", 2)
    front_matter = yaml.safe_load(front_matter_text)

    assert front_matter["kind"] == "episode"
    assert front_matter["status"] == "candidate"
    assert front_matter["schema_version"] == 1
    assert front_matter["occurred_at"] == received_at.isoformat()
    assert front_matter["workspace"] == "/work/project"
    assert front_matter["evidence_event_id"] == "session-1:7"
    assert front_matter["name"]
    assert front_matter["description"]
    assert UNVERIFIED_NOTICE in body
    assert "label alpha" in body
    assert "token beta" in body
    assert body.index("label alpha") < body.index("token beta")


def test_candidate_without_cwd_records_empty_workspace(ingest_payload: IngestPayload) -> None:
    payload = ingest_payload()
    del payload["cwd"]

    document = render_candidate(RawEvent.from_request(payload))
    front_matter = yaml.safe_load(document.split("---", 2)[1])

    assert front_matter["workspace"] == ""


def test_write_candidate_never_overwrites(tmp_path: Path) -> None:
    path = tmp_path / "daily" / "2026-12-14" / "episode-abc123456789.md"

    assert write_candidate(path, "first") is True
    assert write_candidate(path, "second") is False

    assert path.read_text(encoding="utf-8") == "first"


def test_candidate_keeps_every_message_in_turn_order(ingest_payload: IngestPayload) -> None:
    event = RawEvent.from_request(
        ingest_payload(
            messages=[
                {"role": "user", "text": "第一句用户请求"},
                {"role": "assistant", "text": "第一句助手回答"},
                {"role": "user", "text": "第二句用户追问"},
                {"role": "assistant", "text": "第二句助手回答"},
            ],
        ),
    )

    body = render_candidate(event).split("---", 2)[2]

    positions = [body.index(text) for text in ("第一句用户请求", "第一句助手回答", "第二句用户追问", "第二句助手回答")]
    assert positions == sorted(positions)


def test_header_survives_text_that_could_look_like_the_closing_delimiter(
    ingest_payload: IngestPayload,
) -> None:
    """ReMe ends the header at any line that strips to "---", so no field may wrap."""
    payload = ingest_payload(
        messages=[
            {"role": "user", "text": "x" * 80 + " ---\nB-MARKER"},
            {"role": "assistant", "text": "ok"},
        ],
    )
    rendered = render_candidate(RawEvent.from_request(payload))

    lines = rendered.splitlines()
    assert lines[0] == "---"
    closing = next(index for index, line in enumerate(lines[1:], start=1) if line.strip() == "---")
    header = yaml.safe_load("\n".join(lines[1:closing]))

    assert header["kind"] == "episode"
    assert header["workspace"] == "/work/project"
    assert header["description"] == "x" * 80 + " ---"


def test_read_front_matter_reads_the_block_formem_writes(tmp_path: Path, ingest_payload: IngestPayload) -> None:
    path = tmp_path / "daily" / "2026-12-14" / "episode-deadbeef.md"
    path.parent.mkdir(parents=True)
    path.write_text(render_candidate(RawEvent.from_request(ingest_payload())), encoding="utf-8")

    header = read_front_matter(path)

    assert header["kind"] == "episode"
    assert header["workspace"] == "/work/project"
    assert header["evidence_event_id"] == "session-1:7"


def test_read_front_matter_tolerates_a_missing_or_unterminated_header(tmp_path: Path) -> None:
    missing = tmp_path / "missing.md"
    unterminated = tmp_path / "unterminated.md"
    unterminated.write_text("---\nkind: episode\n", encoding="utf-8")

    assert read_front_matter(missing) == {}
    assert read_front_matter(unterminated) == {}
