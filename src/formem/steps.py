"""Scoped search step: restrict episode recall before the shared search ranks.

ReMe's ``/search`` ranks every indexed chunk together and truncates afterwards,
so filtering its result would already have dropped the requesting project's
candidates behind other projects'. This step runs ahead of the regular
``search_step`` in the same job and publishes the admissible paths as a search
filter, which the file store applies while it is still selecting candidates.
"""

from __future__ import annotations

from pathlib import Path

from reme.schema import FileNode
from reme.steps.base_step import BaseStep

from .candidate import read_front_matter
from .scope import (
    EPISODE_KIND,
    IndexedNote,
    covered_event_ids,
    is_candidate_layout,
    scope_notes,
    text_paths,
)


class SearchScopeStep(BaseStep):
    """Publish the ownership-filtered path allowlist for this query."""

    async def execute(self):
        context = self.context
        assert context is not None
        nodes = await self.file_store.get_nodes()
        daily_dir = str(self.config_value("daily_dir"))
        notes = [_note(node, workspace_root=self.workspace_path, daily_dir=daily_dir) for node in nodes]
        cwd = _text(context.get("cwd"))
        scope = scope_notes(notes, cwd)
        context["search_filter"] = {"paths": list(scope.paths)}
        context.response.metadata["scope"] = scope.receipt(cwd)
        self.logger.info(
            f"[{self.name}] scope owner={scope.owner} episodes={scope.episodes} "
            f"included={scope.included} covered_excluded={scope.covered_excluded} paths={len(scope.paths)}",
        )


def _text(value: object) -> str:
    """Read one optional request field as text."""
    return value if isinstance(value, str) else ""


def _note(node: FileNode, *, workspace_root: Path, daily_dir: str) -> IndexedNote:
    """Recover incomplete episode headers before using the filename as a last resort."""
    extra = node.front_matter.model_extra or {}
    kind = _text(extra.get("kind")).strip()
    workspace = _text(extra.get("workspace"))
    status = _text(extra.get("status")).strip()
    evidence_event_id = _text(extra.get("evidence_event_id")).strip() or None
    covered = covered_event_ids(extra.get("covered"))
    residuals = text_paths(extra.get("residual_paths"))
    truncated = (not kind and Path(node.path).name.startswith("episode-")) or (
        kind == EPISODE_KIND and (not workspace or not status)
    )
    if truncated:
        header = read_front_matter(workspace_root / node.path)
        kind = kind or _text(header.get("kind")).strip()
        workspace = workspace or _text(header.get("workspace"))
        status = status or _text(header.get("status")).strip()
        evidence_event_id = evidence_event_id or (_text(header.get("evidence_event_id")).strip() or None)
        covered = covered or covered_event_ids(header.get("covered"))
        residuals = residuals or text_paths(header.get("residual_paths"))
        if not kind and is_candidate_layout(node.path, daily_dir):
            kind = EPISODE_KIND
    return IndexedNote(
        path=node.path,
        kind=kind,
        workspace=workspace,
        status=status,
        evidence_event_id=evidence_event_id,
        covered_events=covered,
        residual_paths=residuals,
    )
