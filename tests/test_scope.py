"""Tests for project ownership and the episode-recall scope selection."""

from __future__ import annotations

from pathlib import Path

from formem.scope import IndexedNote, is_candidate_layout, owner_of, scope_notes


def _repo(root: Path) -> Path:
    """Create a repository at ``root`` and return a nested plugin directory."""
    (root / ".git").mkdir(parents=True)
    plugin = root / "packages" / "reme"
    plugin.mkdir(parents=True)
    return plugin


def _note(
    path: str,
    *,
    kind: str = "episode",
    workspace: str = "",
    status: str = "",
    evidence_event_id: str | None = None,
    covered: tuple[str, ...] = (),
    residuals: tuple[str, ...] = (),
) -> IndexedNote:
    return IndexedNote(
        path=path,
        kind=kind,
        workspace=workspace,
        status=status,
        evidence_event_id=evidence_event_id,
        covered_events=covered,
        residual_paths=residuals,
    )


def test_repository_owns_its_root_and_every_subdirectory(tmp_path: Path) -> None:
    plugin = _repo(tmp_path / "formem")

    assert owner_of(str(tmp_path / "formem")) == owner_of(str(plugin))
    assert owner_of(str(plugin)) == f"repo:{tmp_path / 'formem'}"


def test_nearest_repository_marker_wins(tmp_path: Path) -> None:
    outer = tmp_path / "outer"
    (outer / ".git").mkdir(parents=True)
    nested = _repo(outer / "vendor" / "inner")

    assert owner_of(str(outer)) == f"repo:{outer}"
    assert owner_of(str(nested)) == f"repo:{outer / 'vendor' / 'inner'}"


def test_jj_and_git_worktree_markers_are_repositories(tmp_path: Path) -> None:
    jj_repo = tmp_path / "jj-only"
    (jj_repo / ".jj").mkdir(parents=True)
    worktree = tmp_path / "worktree"
    worktree.mkdir()
    (worktree / ".git").write_text("gitdir: /elsewhere\n", encoding="utf-8")

    assert owner_of(str(jj_repo)) == f"repo:{jj_repo}"
    assert owner_of(str(worktree)) == f"repo:{worktree}"


def test_directory_outside_a_repository_owns_only_itself(tmp_path: Path) -> None:
    parent = tmp_path / "notes"
    child = parent / "child"
    child.mkdir(parents=True)

    assert owner_of(str(parent)) == f"dir:{parent}"
    assert owner_of(str(child)) == f"dir:{child}"
    assert owner_of(str(child)) != owner_of(str(parent))


def test_unknown_ownership_is_never_shared(tmp_path: Path) -> None:
    missing = tmp_path / "deleted"
    file_path = tmp_path / "note.md"
    file_path.write_text("x", encoding="utf-8")

    assert owner_of(None) is None
    assert owner_of("") is None
    assert owner_of(str(missing)) is None
    assert owner_of(str(file_path)) is None


def test_same_project_shares_candidates_across_plugins(tmp_path: Path) -> None:
    plugin = _repo(tmp_path / "formem")
    notes = [
        _note("daily/a.md", workspace=str(tmp_path / "formem")),
        _note("daily/b.md", workspace=str(plugin)),
    ]

    scope = scope_notes(notes, str(plugin))

    assert scope.paths == ("daily/a.md", "daily/b.md")
    assert (scope.episodes, scope.included) == (2, 2)


def test_other_projects_are_excluded_before_ranking(tmp_path: Path) -> None:
    own = _repo(tmp_path / "formem")
    other = _repo(tmp_path / "dsh-extensions")
    notes = [
        _note("daily/other.md", workspace=str(other)),
        _note("daily/own.md", workspace=str(own)),
    ]

    scope = scope_notes(notes, str(own))

    assert scope.paths == ("daily/own.md",)
    assert (scope.episodes, scope.included) == (2, 1)
    assert scope.receipt(str(own)) == {
        "applied": True,
        "cwd": str(own),
        "owner": f"repo:{tmp_path / 'formem'}",
        "episodes": 2,
        "included": 1,
        "covered_excluded": 0,
        "residuals": 0,
    }


def test_plain_directory_scope_matches_only_the_same_directory(tmp_path: Path) -> None:
    home = tmp_path / "scratch"
    sibling = tmp_path / "scratch-2"
    home.mkdir()
    sibling.mkdir()
    notes = [
        _note("daily/same.md", workspace=str(home)),
        _note("daily/sibling.md", workspace=str(sibling)),
    ]

    assert scope_notes(notes, str(home)).paths == ("daily/same.md",)
    assert scope_notes(notes, str(sibling)).paths == ("daily/sibling.md",)


def test_missing_query_directory_drops_every_episode(tmp_path: Path) -> None:
    repo = _repo(tmp_path / "formem")
    notes = [_note("daily/own.md", workspace=str(repo))]

    scope = scope_notes(notes, "")

    assert scope.paths == ()
    assert scope.owner is None
    assert (scope.episodes, scope.included) == (1, 0)
    assert scope.receipt("")["applied"] is True


def test_candidate_without_a_confirmable_workspace_is_skipped(tmp_path: Path) -> None:
    repo = _repo(tmp_path / "formem")
    notes = [
        _note("daily/no-workspace.md"),
        _note("daily/deleted.md", workspace=str(tmp_path / "gone")),
    ]

    assert scope_notes(notes, str(repo)).paths == ()


def test_non_episode_notes_keep_their_workspace_wide_recall(tmp_path: Path) -> None:
    repo = _repo(tmp_path / "formem")
    notes = [
        _note("digest/wiki/global.md", kind=""),
        _note("digest/wiki/global-2.md", kind="note", workspace=str(tmp_path / "elsewhere")),
    ]

    scope = scope_notes(notes, str(repo))

    assert scope.paths == ("digest/wiki/global.md", "digest/wiki/global-2.md")
    assert (scope.episodes, scope.included) == (0, 0)


def test_relative_and_unusable_paths_have_no_owner(tmp_path: Path) -> None:
    (tmp_path / "src").mkdir()

    assert owner_of(".") is None
    assert owner_of("src") is None
    assert owner_of("missing-dir/..") is None
    assert owner_of("/tmp/x\0y") is None
    assert owner_of("/tmp/" + "a" * 5000) is None
    assert owner_of("~no-such-user-1946832/never") is None


def test_candidate_layout_recognises_only_dated_episode_notes() -> None:
    assert is_candidate_layout("daily/2026-12-14/episode-0dfc098f0d913b5a.md", "daily")
    assert is_candidate_layout("daily/2026-12-14/episode-0dfc098f0d91.md", "daily")
    assert not is_candidate_layout("daily/2026-12-14/episode-notes.md", "daily")
    assert not is_candidate_layout("daily/2026-12-14/episode-0dfc098f0d913.md", "daily")
    assert not is_candidate_layout("daily/2026-12-14/episode-zzzzzzzzzzzz.md", "daily")
    assert not is_candidate_layout("daily/20261214/episode-0dfc098f0d91.md", "daily")
    assert not is_candidate_layout("daily/2026-12-14/note.md", "daily")
    assert not is_candidate_layout("daily/not-a-date/episode-x.md", "daily")
    assert not is_candidate_layout("daily/2026-12-14/nested/episode-x.md", "daily")
    assert not is_candidate_layout("digest/2026-12-14/episode-x.md", "daily")
    assert not is_candidate_layout("daily/2026-12-14/episode-x.txt", "daily")


def test_a_complete_episode_takes_over_the_raw_candidate(tmp_path: Path) -> None:
    repo = _repo(tmp_path / "formem")
    notes = [
        _note("daily/1/episode-raw000000000000.md", workspace=str(repo), status="candidate", evidence_event_id="session-1:3"),
        _note(
            "daily/1/episode-formed00000000.md",
            workspace=str(repo),
            status="formed",
            covered=("session-1:3",),
        ),
    ]

    scope = scope_notes(notes, str(repo))

    assert scope.paths == ("daily/1/episode-formed00000000.md",)
    assert scope.covered_excluded == 1


def test_the_raw_candidate_stays_until_its_residual_note_is_indexed(tmp_path: Path) -> None:
    repo = _repo(tmp_path / "formem")
    formed = "daily/1/episode-formed00000000.md"
    notes = [
        _note("daily/1/episode-raw000000000000.md", workspace=str(repo), status="candidate", evidence_event_id="session-1:3"),
        _note(formed, workspace=str(repo), status="formed", covered=("session-1:3",), residuals=("daily/1/episode-rest000000000.md",)),
    ]

    scope = scope_notes(notes, str(repo))

    assert scope.paths == ("daily/1/episode-raw000000000000.md", formed)
    assert scope.covered_excluded == 0


def test_the_residual_note_completes_the_handover(tmp_path: Path) -> None:
    repo = _repo(tmp_path / "formem")
    formed = "daily/1/episode-formed00000000.md"
    residual = "daily/1/episode-rest000000000.md"
    notes = [
        _note("daily/1/episode-raw000000000000.md", workspace=str(repo), status="candidate", evidence_event_id="session-1:3"),
        _note(formed, workspace=str(repo), status="formed", covered=("session-1:3",), residuals=(residual,)),
        _note(residual, workspace=str(repo), status="residual", evidence_event_id="session-1:3"),
    ]

    scope = scope_notes(notes, str(repo))

    assert scope.paths == (formed, residual)
    assert scope.covered_excluded == 1
    assert scope.residuals == 1


def test_another_projects_episode_cannot_hide_this_projects_candidate(tmp_path: Path) -> None:
    own = _repo(tmp_path / "formem")
    other = _repo(tmp_path / "dsh-extensions")
    notes = [
        _note("daily/1/episode-raw000000000000.md", workspace=str(own), status="candidate", evidence_event_id="session-1:3"),
        _note("daily/1/episode-other00000000.md", workspace=str(other), status="formed", covered=("session-1:3",)),
    ]

    scope = scope_notes(notes, str(own))

    assert scope.paths == ("daily/1/episode-raw000000000000.md",)
    assert scope.covered_excluded == 0


def test_an_episode_only_hides_the_events_it_covers(tmp_path: Path) -> None:
    repo = _repo(tmp_path / "formem")
    notes = [
        _note("daily/1/episode-raw-one000000000.md", workspace=str(repo), status="candidate", evidence_event_id="session-1:3"),
        _note("daily/1/episode-raw-two000000000.md", workspace=str(repo), status="candidate", evidence_event_id="session-1:4"),
        _note("daily/1/episode-formed00000000.md", workspace=str(repo), status="formed", covered=("session-1:3",)),
    ]

    scope = scope_notes(notes, str(repo))

    assert scope.paths == ("daily/1/episode-raw-two000000000.md", "daily/1/episode-formed00000000.md")
    assert scope.covered_excluded == 1
