"""Tests for the scope step that must run ahead of the shared search step."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from reme.components.application_context import ApplicationContext
from reme.components.file_chunker.markdown_file_chunker import MarkdownFileChunker
from reme.components.file_store import BaseFileStore
from reme.components.runtime_context import RuntimeContext
from reme.enumeration import LinkScopeEnum
from reme.schema import FileChunk, FileFrontMatter, FileNode

from formem.scope import EPISODE_KIND
from formem.steps import SearchScopeStep


class _NodeStore(BaseFileStore):
    """File store double that only serves the nodes the scope step reads."""

    def __init__(self, nodes: list[FileNode]) -> None:
        super().__init__()
        self._nodes = nodes

    async def get_nodes(self, paths: list[str] | None = None) -> list[FileNode]:
        del paths
        return list(self._nodes)

    async def upsert(self, files: list[tuple[FileNode, list[FileChunk]]]) -> None:
        raise AssertionError("the scope step must not write")

    async def delete(self, path: str | list[str]) -> None:
        raise AssertionError("the scope step must not write")

    async def clear(self) -> None:
        raise AssertionError("the scope step must not write")

    async def get_outlinks(self, path: str, scope: LinkScopeEnum = LinkScopeEnum.REAL) -> list[Any]:
        raise AssertionError("the scope step must not read links")

    async def get_inlinks(self, path: str, scope: LinkScopeEnum = LinkScopeEnum.REAL) -> list[Any]:
        raise AssertionError("the scope step must not read links")

    async def vector_search(self, query: str, limit: int, search_filter: dict) -> list[FileChunk]:
        raise AssertionError("the scope step must not search")

    async def keyword_search(self, query: str, limit: int, search_filter: dict) -> list[FileChunk]:
        raise AssertionError("the scope step must not search")


def _node(path: str, **front_matter: Any) -> FileNode:
    return FileNode(path=path, st_mtime=1.0, front_matter=FileFrontMatter(**front_matter))


def _candidate_file(workspace: Path, path: str, workspace_dir: Path) -> None:
    """Write one candidate the way the plugin does, for header recovery."""
    target = workspace / path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(
        "---\n"
        "name: Episode session-1 turn 1\n"
        "description: probe\n"
        "kind: episode\n"
        "status: candidate\n"
        f"workspace: {workspace_dir}\n"
        "evidence_event_id: session-1:1\n"
        "schema_version: 1\n"
        "---\n\nbody\n",
        encoding="utf-8",
    )


def _formed_file(workspace: Path, path: str, workspace_dir: Path, residuals: tuple[str, ...] = ()) -> None:
    """Write one formed episode with the coverage the recall switch reads."""
    target = workspace / path
    target.parent.mkdir(parents=True, exist_ok=True)
    residual_lines = "".join(f"  - {item}\n" for item in residuals)
    target.write_text(
        "---\n"
        "name: Episode session-1 turns 1-2\n"
        "description: probe\n"
        "kind: episode\n"
        "status: formed\n"
        f"workspace: {workspace_dir}\n"
        "schema_version: 2\n"
        "covered:\n"
        "  - event_id: session-1:1\n"
        "    messages: [0, 1]\n"
        f"residual_paths:\n{residual_lines}"
        "---\n\nbody\n",
        encoding="utf-8",
    )


def _repos(tmp_path: Path) -> tuple[Path, Path]:
    own = tmp_path / "formem"
    (own / ".git").mkdir(parents=True)
    other = tmp_path / "dsh-extensions"
    (other / ".git").mkdir(parents=True)
    return own, other


async def _run(
    app_context: ApplicationContext,
    *,
    cwd: object,
    nodes: list[FileNode],
) -> RuntimeContext:
    context = RuntimeContext(query="where is the build script?", cwd=cwd)
    step = SearchScopeStep(name="search_scope", app_context=app_context, file_store=_NodeStore(nodes))
    await step(context)
    return context


async def test_scope_step_publishes_the_admissible_paths(tmp_path: Path, app_context: ApplicationContext) -> None:
    own, other = _repos(tmp_path)
    (own / "packages").mkdir()
    context = await _run(
        app_context,
        cwd=str(own / "packages"),
        nodes=[
            _node("daily/2026-12-14/episode-own.md", kind="episode", workspace=str(own)),
            _node("daily/2026-12-14/episode-other.md", kind="episode", workspace=str(other)),
            _node("digest/wiki/global.md", name="global note"),
        ],
    )

    assert context["search_filter"] == {
        "paths": ["daily/2026-12-14/episode-own.md", "digest/wiki/global.md"],
    }
    assert context.response.metadata["scope"] == {
        "applied": True,
        "cwd": str(own / "packages"),
        "owner": f"repo:{own}",
        "episodes": 2,
        "included": 1,
        "covered_excluded": 0,
        "residuals": 0,
    }
    assert context.response.success is True


async def test_scope_step_without_a_directory_admits_only_non_episode_notes(
    tmp_path: Path,
    app_context: ApplicationContext,
) -> None:
    context = await _run(
        app_context,
        cwd=None,
        nodes=[
            _node("daily/2026-12-14/episode-own.md", kind="episode", workspace=str(tmp_path)),
            _node("digest/wiki/global.md", name="global note"),
        ],
    )

    assert context["search_filter"] == {"paths": ["digest/wiki/global.md"]}
    assert context.response.metadata["scope"] == {
        "applied": True,
        "cwd": "",
        "owner": None,
        "episodes": 1,
        "included": 0,
        "covered_excluded": 0,
        "residuals": 0,
    }


async def test_scope_step_leaves_an_empty_allowlist_empty(
    tmp_path: Path,
    app_context: ApplicationContext,
) -> None:
    context = await _run(app_context, cwd=str(tmp_path), nodes=[])

    assert context["search_filter"] == {"paths": []}


async def test_candidate_with_a_truncated_header_is_still_scoped(
    tmp_path: Path,
    app_context: ApplicationContext,
) -> None:
    own, other = _repos(tmp_path)
    path = "daily/2026-12-14/episode-0dfc098f0d91.md"
    _candidate_file(Path(app_context.app_config.workspace_dir), path, other)

    from_other = await _run(app_context, cwd=str(other), nodes=[_node(path)])
    from_own = await _run(app_context, cwd=str(own), nodes=[_node(path)])

    assert from_other["search_filter"] == {"paths": [path]}
    assert from_other.response.metadata["scope"]["included"] == 1
    assert from_own["search_filter"] == {"paths": []}
    assert from_own.response.metadata["scope"]["episodes"] == 1


async def test_candidate_without_a_recoverable_workspace_is_never_recalled(
    tmp_path: Path,
    app_context: ApplicationContext,
) -> None:
    own, _ = _repos(tmp_path)
    path = "daily/2026-12-14/episode-0dfc098f0d913b5a.md"

    context = await _run(app_context, cwd=str(own), nodes=[_node(path)])

    assert context["search_filter"] == {"paths": []}
    assert context.response.metadata["scope"]["episodes"] == 1


async def test_candidate_layout_identity_does_not_need_the_kind_marker(
    tmp_path: Path,
    app_context: ApplicationContext,
) -> None:
    own, _ = _repos(tmp_path)
    path = "daily/2026-12-14/episode-0123456789abcdef.md"
    _candidate_file(Path(app_context.app_config.workspace_dir), path, own)

    context = await _run(app_context, cwd=str(own), nodes=[_node(path, status="candidate")])

    assert context["search_filter"] == {"paths": [path]}
    assert context.response.metadata["scope"]["episodes"] == 1


async def test_blank_kind_never_makes_a_candidate_global(
    tmp_path: Path,
    app_context: ApplicationContext,
) -> None:
    own, other = _repos(tmp_path)
    path = "daily/2026-12-14/episode-1234567890abcdef.md"
    nodes = [
        _node(path, kind=" ", workspace=str(other)),
        _node("daily/2026-12-14/episode-0123456789ab.md", kind=" "),
    ]
    for cwd in (str(own), None):
        context = await _run(app_context, cwd=cwd, nodes=nodes)
        assert context["search_filter"] == {"paths": []}

    context = await _run(app_context, cwd=str(other), nodes=nodes)
    assert context["search_filter"] == {"paths": [path]}


async def test_wrapped_headers_keep_notes_global_and_episodes_local(
    tmp_path: Path,
    app_context: ApplicationContext,
) -> None:
    own, other = _repos(tmp_path)
    daily = tmp_path / "daily/2026-12-14"
    daily.mkdir(parents=True)
    chunker = MarkdownFileChunker(app_context=app_context)
    nodes = []
    for name, kind in [
        ("episode-abcdef012345.md", "note"),
        ("episode-abcdef0123456789.md", "note"),
        ("episode-other.md", "episode"),
        ("episode-0123456789ab.md", "episode"),
    ]:
        path = daily / name
        path.write_text(
            f"---\ndescription: {'x' * 80}\n  ---\nkind: {kind}\nworkspace: {other}\n---\n\nbody\n",
            encoding="utf-8",
        )
        node, _ = await chunker.chunk(path)
        nodes.append(node)

    for cwd in (str(own), None):
        context = await _run(app_context, cwd=cwd, nodes=nodes)
        assert context["search_filter"] == {
            "paths": ["daily/2026-12-14/episode-abcdef012345.md", "daily/2026-12-14/episode-abcdef0123456789.md"],
        }
    local = await _run(app_context, cwd=str(other), nodes=nodes)
    assert local["search_filter"] == {"paths": [node.path for node in nodes]}
    assert local.response.metadata["scope"]["included"] == 2


async def test_explicit_notes_keep_global_recall_even_with_episode_filenames(
    tmp_path: Path,
    app_context: ApplicationContext,
) -> None:
    own, other = _repos(tmp_path)
    paths = [
        "daily/2026-12-14/notes.md",
        "daily/2026-12-14/episode-notes.md",
        "daily/2026-12-14/episode-1234567890abcdef.md",
    ]
    nodes = [_node(path, kind="note") for path in paths]
    nodes.append(_node("daily/2026-12-14/episode-other.md", kind="episode", workspace=str(other)))

    for cwd in (str(own), None):
        context = await _run(app_context, cwd=cwd, nodes=nodes)
        assert context["search_filter"] == {"paths": paths}
        assert context.response.metadata["scope"]["episodes"] == 1


async def test_untagged_daily_note_is_shared_but_unattributed_candidates_are_not(
    app_context: ApplicationContext,
) -> None:
    note = "daily/2026-12-14/episode-notes.md"
    context = await _run(
        app_context,
        cwd=None,
        nodes=[
            _node(note),
            _node("daily/2026-12-14/episode-0123456789ab.md"),
            _node("daily/2026-12-14/episode-1234567890abcdef.md"),
        ],
    )

    assert context["search_filter"] == {"paths": [note]}
    assert context.response.metadata["scope"]["episodes"] == 2


async def test_non_candidate_note_at_another_path_stays_global(
    tmp_path: Path,
    app_context: ApplicationContext,
) -> None:
    own, _ = _repos(tmp_path)

    context = await _run(
        app_context,
        cwd=str(own),
        nodes=[_node("digest/2026-12-14/episode-notes.md", name="a digest note")],
    )

    assert context["search_filter"] == {"paths": ["digest/2026-12-14/episode-notes.md"]}
    assert context.response.metadata["scope"]["episodes"] == 0


async def test_unusable_workspaces_do_not_fail_the_query(
    tmp_path: Path,
    app_context: ApplicationContext,
) -> None:
    own, _ = _repos(tmp_path)
    context = await _run(
        app_context,
        cwd=str(own),
        nodes=[
            _node("daily/2026-12-14/episode-good.md", kind=EPISODE_KIND, workspace=str(own)),
            _node("daily/2026-12-14/episode-relative.md", kind="episode", workspace="."),
            _node("daily/2026-12-14/episode-nul.md", kind="episode", workspace="/tmp/x\0y"),
            _node("daily/2026-12-14/episode-long.md", kind="episode", workspace="/tmp/" + "a" * 5000),
            _node("daily/2026-12-14/episode-user.md", kind="episode", workspace="~no-such-user/never"),
        ],
    )

    assert context["search_filter"] == {"paths": ["daily/2026-12-14/episode-good.md"]}
    assert context.response.metadata["scope"] == {
        "applied": True,
        "cwd": str(own),
        "owner": f"repo:{own}",
        "episodes": 5,
        "included": 1,
        "covered_excluded": 0,
        "residuals": 0,
    }


async def test_a_formed_episode_hides_the_raw_candidate_it_covers(
    tmp_path: Path,
    app_context: ApplicationContext,
) -> None:
    own, _ = _repos(tmp_path)
    _formed_file(Path(app_context.app_config.workspace_dir), "daily/2026-12-14/episode-formed00000000.md", own)
    context = await _run(
        app_context,
        cwd=str(own),
        nodes=[
            _node("daily/2026-12-14/episode-raw000000000000.md", kind="episode", workspace=str(own), status="candidate", evidence_event_id="session-1:1"),
            _node("daily/2026-12-14/episode-formed00000000.md", kind="episode", workspace=str(own), status="formed", covered=[{"event_id": "session-1:1"}]),
        ],
    )

    assert context["search_filter"] == {"paths": ["daily/2026-12-14/episode-formed00000000.md"]}
    assert context.response.metadata["scope"]["covered_excluded"] == 1


async def test_a_partial_episode_keeps_the_raw_candidate_until_its_residual_is_indexed(
    tmp_path: Path,
    app_context: ApplicationContext,
) -> None:
    own, _ = _repos(tmp_path)
    residual = "daily/2026-12-14/episode-rest000000000.md"
    _formed_file(Path(app_context.app_config.workspace_dir), "daily/2026-12-14/episode-formed00000000.md", own, residuals=(residual,))
    nodes = [
        _node("daily/2026-12-14/episode-raw000000000000.md", kind="episode", workspace=str(own), status="candidate", evidence_event_id="session-1:1"),
        _node("daily/2026-12-14/episode-formed00000000.md", kind="episode", workspace=str(own)),
        _node(residual, kind="episode", workspace=str(own), status="residual", evidence_event_id="session-1:1"),
    ]

    context = await _run(app_context, cwd=str(own), nodes=nodes)

    assert context["search_filter"] == {
        "paths": ["daily/2026-12-14/episode-formed00000000.md", residual],
    }
    assert context.response.metadata["scope"]["covered_excluded"] == 1
    assert context.response.metadata["scope"]["residuals"] == 1


async def test_an_unindexed_residual_keeps_the_raw_candidate_recallable(
    tmp_path: Path,
    app_context: ApplicationContext,
) -> None:
    own, _ = _repos(tmp_path)
    _formed_file(Path(app_context.app_config.workspace_dir), "daily/2026-12-14/episode-formed00000000.md", own, residuals=("daily/2026-12-14/episode-rest000000000.md",))
    context = await _run(
        app_context,
        cwd=str(own),
        nodes=[
            _node("daily/2026-12-14/episode-raw000000000000.md", kind="episode", workspace=str(own), status="candidate", evidence_event_id="session-1:1"),
            _node("daily/2026-12-14/episode-formed00000000.md", kind="episode", workspace=str(own)),
        ],
    )

    assert context["search_filter"] == {
        "paths": [
            "daily/2026-12-14/episode-raw000000000000.md",
            "daily/2026-12-14/episode-formed00000000.md",
        ],
    }
    assert context.response.metadata["scope"]["covered_excluded"] == 0
