"""Project ownership and per-fragment recall for episode memory.

A session and an episode belong to the same project when both directories resolve
to the same owner: the repository root for a directory inside a repository,
otherwise the directory itself. Unknown ownership is never shared, so an episode
whose source directory cannot be confirmed is left out of automatic recall
instead of being recalled everywhere.

A formed episode may cover only part of the turns it was built from. It takes
over the automatic recall of exactly the fragments it cites, and only once its
own note and every residual note are visible in the index; until then the raw
candidate keeps being recalled.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

EPISODE_KIND = "episode"
STATUS_CANDIDATE = "candidate"
STATUS_FORMED = "formed"
STATUS_RESIDUAL = "residual"
REPO_MARKERS = (".git", ".jj")
_CANDIDATE_NAME = re.compile(r"episode-[0-9a-f]{12}(?:[0-9a-f]{4})?\.md")


def owner_of(path: str | None) -> str | None:
    """Return the ownership key of one directory, or ``None`` when it cannot be confirmed.

    A repository is the nearest ancestor holding a ``.git`` or ``.jj`` entry,
    which is a directory for an ordinary checkout and a file for a worktree or
    submodule. A directory that exists outside every repository owns only
    itself. A relative path, a missing directory, or a path the platform cannot
    resolve yields no owner, so an unusable record cannot claim the service's
    own checkout.
    """
    if not path:
        return None
    try:
        directory = Path(path).expanduser()
        if not directory.is_absolute():
            return None
        directory = directory.resolve(strict=True)
    except (OSError, RuntimeError, ValueError):
        return None
    if not directory.is_dir():
        return None
    for ancestor in (directory, *directory.parents):
        if any((ancestor / marker).exists() for marker in REPO_MARKERS):
            return f"repo:{ancestor}"
    return f"dir:{directory}"


def is_candidate_layout(path: str, daily_dir: str) -> bool:
    """Recognise current and legacy filenames when the index lost the kind.

    ReMe can truncate a wrapped header before the kind and workspace fields.
    """
    prefix = f"{daily_dir.strip('/')}/"
    if not path.startswith(prefix):
        return False
    parts = path[len(prefix) :].split("/")
    if len(parts) != 2:
        return False
    day, name = parts
    if _CANDIDATE_NAME.fullmatch(name) is None:
        return False
    try:
        return date.fromisoformat(day).isoformat() == day
    except ValueError:
        return False


@dataclass(frozen=True)
class IndexedNote:
    """The episode facts ownership and recall switching need from one indexed note."""

    path: str
    kind: str
    workspace: str
    status: str = ""
    evidence_event_id: str | None = None
    covered_events: tuple[str, ...] = field(default=())
    residual_paths: tuple[str, ...] = field(default=())

    def is_raw_candidate(self) -> bool:
        """Whether this note is the unedited projection of one stored turn."""
        return self.status in ("", STATUS_CANDIDATE) and self.evidence_event_id is not None


@dataclass(frozen=True)
class RecallScope:
    """Which indexed notes one query may see, plus the receipt describing why."""

    owner: str | None
    paths: tuple[str, ...]
    episodes: int
    included: int
    covered_excluded: int = 0
    residuals: int = 0

    def receipt(self, cwd: str) -> dict[str, object]:
        """The metadata a client needs to confirm the query was scope-filtered."""
        return {
            "applied": True,
            "cwd": cwd,
            "owner": self.owner,
            "episodes": self.episodes,
            "included": self.included,
            "covered_excluded": self.covered_excluded,
            "residuals": self.residuals,
        }


def scope_notes(notes: list[IndexedNote], cwd: str) -> RecallScope:
    """Select the notes one automatic recall from ``cwd`` may return.

    Non-episode notes keep their previous workspace-wide recall. Episode notes
    are admitted only when both the query and their recorded workspace resolve
    to the same owner. A raw candidate leaves the recall view once a formed
    episode of the same project covers its event and every residual note that
    episode references is already indexed.
    """
    owner = owner_of(cwd)
    indexed = {note.path for note in notes}
    visible = [note for note in notes if note.kind != EPISODE_KIND or (owner is not None and owner_of(note.workspace) == owner)]
    covered = _covered_events(visible, indexed)
    allowed: list[str] = []
    episodes = sum(1 for note in notes if note.kind == EPISODE_KIND)
    included = 0
    covered_excluded = 0
    residuals = 0
    for note in visible:
        if note.kind != EPISODE_KIND:
            allowed.append(note.path)
            continue
        if note.is_raw_candidate() and note.evidence_event_id in covered:
            covered_excluded += 1
            continue
        if note.status == STATUS_RESIDUAL:
            residuals += 1
        allowed.append(note.path)
        included += 1
    return RecallScope(
        owner=owner,
        paths=tuple(allowed),
        episodes=episodes,
        included=included,
        covered_excluded=covered_excluded,
        residuals=residuals,
    )


def _covered_events(visible: list[IndexedNote], indexed: set[str]) -> set[str]:
    """Events whose raw candidate a complete, indexable episode now replaces."""
    events: set[str] = set()
    for note in visible:
        if note.status != STATUS_FORMED or not note.covered_events:
            continue
        if all(path in indexed for path in note.residual_paths):
            events.update(note.covered_events)
    return events


def covered_event_ids(covered: Any) -> tuple[str, ...]:
    """Read the ``covered`` frontmatter list into the event ids it pins."""
    if not isinstance(covered, list):
        return ()
    event_ids: list[str] = []
    for entry in covered:
        if isinstance(entry, Mapping):
            event_id = entry.get("event_id")
            if isinstance(event_id, str) and event_id:
                event_ids.append(event_id)
    return tuple(dict.fromkeys(event_ids))


def text_paths(value: Any) -> tuple[str, ...]:
    """Read a frontmatter list of workspace-relative paths."""
    if not isinstance(value, list):
        return ()
    return tuple(item for item in value if isinstance(item, str) and item)
