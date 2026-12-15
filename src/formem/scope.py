"""Project ownership for episode recall.

A session and an episode candidate belong to the same project when both
directories resolve to the same owner: the repository root for a directory
inside a repository, otherwise the directory itself. Unknown ownership is never
shared, so an episode candidate whose source directory cannot be confirmed is
left out of automatic recall instead of being recalled everywhere.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date
from pathlib import Path

EPISODE_KIND = "episode"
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
    """The candidate facts ownership needs from one indexed note."""

    path: str
    kind: str
    workspace: str


@dataclass(frozen=True)
class RecallScope:
    """Which indexed notes one query may see, plus the receipt describing why."""

    owner: str | None
    paths: tuple[str, ...]
    episodes: int
    included: int

    def receipt(self, cwd: str) -> dict[str, object]:
        """The metadata a client needs to confirm the query was scope-filtered."""
        return {
            "applied": True,
            "cwd": cwd,
            "owner": self.owner,
            "episodes": self.episodes,
            "included": self.included,
        }


def scope_notes(notes: list[IndexedNote], cwd: str) -> RecallScope:
    """Select the notes one automatic recall from ``cwd`` may return.

    Non-episode notes keep their previous workspace-wide recall. Episode
    candidates are admitted only when both the query and their recorded
    workspace resolve to the same owner, so a repository shares its candidates
    across every subdirectory and plugin while unrelated directories never
    share them.
    """
    owner = owner_of(cwd)
    allowed: list[str] = []
    episodes = 0
    included = 0
    for note in notes:
        if note.kind != EPISODE_KIND:
            allowed.append(note.path)
            continue
        episodes += 1
        if owner is None or owner_of(note.workspace) != owner:
            continue
        allowed.append(note.path)
        included += 1
    return RecallScope(owner=owner, paths=tuple(allowed), episodes=episodes, included=included)
