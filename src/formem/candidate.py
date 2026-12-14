"""Projection layer: one RawEvent rendered as a searchable EpisodeCandidate.

The candidate is an unverified, deliberately dumb projection: the turn's texts
in their original order with an explicit warning. It is published once with an
exclusive atomic create, so repeated formation stays idempotent.
"""

from __future__ import annotations

import hashlib
from datetime import UTC
from pathlib import Path
from zoneinfo import ZoneInfo

import yaml

from .atomic import create_atomic
from .events import RawEvent

CANDIDATE_SCHEMA_VERSION = 1
UNVERIFIED_NOTICE = "未验证候选：以下内容直接从一轮对话抄录，尚未经过提炼或核实。"
_ROLE_LABELS = {"user": "用户", "assistant": "助手"}
_DESCRIPTION_LIMIT = 160


def candidate_relative_path(event: RawEvent, daily_dir: str, timezone_name: str | None = None) -> str:
    """Stable workspace-relative candidate path under the indexed daily directory.

    The day partition follows the ReMe application timezone (like its own daily
    notes) so candidates stay alongside the day a reader would browse.
    """
    tzinfo = ZoneInfo(timezone_name) if timezone_name else UTC
    day = event.received_at.astimezone(tzinfo).date().isoformat()
    digest = hashlib.sha256(event.event_id.encode("utf-8")).hexdigest()[:16]
    return f"{daily_dir.strip('/')}/{day}/episode-{digest}.md"


def render_candidate(event: RawEvent) -> str:
    """Render one candidate Markdown document."""
    front_matter = {
        "name": f"Episode {event.session_id} turn {event.turn}",
        "description": _describe(event),
        "kind": "episode",
        "status": "candidate",
        "occurred_at": event.received_at.isoformat(),
        "workspace": event.cwd or "",
        "evidence_event_id": event.event_id,
        "schema_version": CANDIDATE_SCHEMA_VERSION,
    }
    parts = [UNVERIFIED_NOTICE, ""]
    for message in event.messages:
        parts.extend([f"**{_ROLE_LABELS[message.role]}**", "", message.text, ""])
    body = "\n".join(parts).rstrip()
    header = yaml.safe_dump(front_matter, allow_unicode=True, sort_keys=False)
    return f"---\n{header}---\n\n{body}\n"


def write_candidate(path: Path, content: str) -> bool:
    """Publish the candidate once; return False when a candidate already exists."""
    return create_atomic(path, content)


def _describe(event: RawEvent) -> str:
    """First user line of the turn, clipped for frontmatter display."""
    for message in event.messages:
        if message.role == "user":
            first_line = message.text.splitlines()[0].strip()
            return first_line[:_DESCRIPTION_LIMIT]
    return ""
