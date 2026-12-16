"""Tests for the Observer loop: one batch per tick, a fake named model, real files."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from reme.components.application_context import ApplicationContext

from formem.candidate import read_front_matter
from formem.events import EventStore, RawEvent
from formem.observer import ObserverFormationJob, observer_model
from formem.observer_api import (
    ObserverHistoryConfirmJob,
    ObserverHistoryPreviewJob,
    ObserverHistoryStatusJob,
    ObserverStatusJob,
    ObserverUsageJob,
)
from formem.state import StateStore
from formem.trace import TraceStore
from formem.usage import UsageLedger

NOW = datetime.now(UTC)


class FakeModel:
    """A named model double: records requests, returns or raises what the test says."""

    max_retries = 0

    def __init__(self, payload: dict[str, Any] | None = None, error: Exception | None = None) -> None:
        self.payload = payload
        self.error = error
        self.requests: list[list[Any]] = []
        self.client = SimpleNamespace(max_retries=0)

    async def generate_structured_output(self, messages: list[Any], schema: dict[str, Any], **kwargs: Any) -> Any:
        del schema
        self.requests.append(messages)
        assert kwargs["tool_choice"].mode == "generate_structured_output"
        if self.error is not None:
            raise self.error
        return SimpleNamespace(
            content=self.payload,
            usage=SimpleNamespace(
                input_tokens=100,
                output_tokens=20,
                cache_input_tokens=0,
                cache_creation_input_tokens=0,
            ),
        )


def _context(tmp_path: Path, *, configured: bool = True) -> ApplicationContext:
    components = {"as_llm": {"observer": {"backend": "deepseek", "model": "fake-model"}}} if configured else {}
    return ApplicationContext(
        workspace_dir=str(tmp_path),
        metadata_dir="metadata",
        daily_dir="daily",
        timezone="Asia/Shanghai",
        components=components,
    )


def _repo(tmp_path: Path) -> Path:
    repo = tmp_path / "project"
    (repo / ".jj").mkdir(parents=True, exist_ok=True)
    return repo


def _job(context: ApplicationContext, model: FakeModel, **overrides: Any) -> ObserverFormationJob:
    settings: dict[str, Any] = {
        "poll_interval": 0.01,
        "max_events": 4,
        "max_attempts": 2,
        "retry_cooldown": 60.0,
    }
    settings.update(overrides)
    job = ObserverFormationJob(name="observer_formation", app_context=context, **settings)
    job.observer = SimpleNamespace(model=model)  # type: ignore[assignment]
    return job


def _save(
    context: ApplicationContext,
    repo: Path,
    *,
    turn: int,
    messages: list[tuple[str, str]],
    old: bool = False,
) -> None:
    event = RawEvent.from_request(
        {
            "v": 1,
            "session_id": "session-1",
            "turn": turn,
            "cwd": str(repo),
            "messages": [{"role": role, "text": text} for role, text in messages],
        },
        received_at=NOW - timedelta(minutes=2) if old else NOW + timedelta(minutes=1),
    )
    store = EventStore.from_workspace(context.app_config.workspace_dir, context.app_config.metadata_dir)
    store.save(event)


def _draft() -> dict[str, Any]:
    return {
        "problem": {"text": "要让新会话能回忆一段经历", "evidence": [1]},
        "conditions": [],
        "steps": [{"kind": "attempt", "text": "先保留证据", "evidence": [2]}],
        "outcome": "resolved",
        "facts": [{"text": "成功能被追溯到依据", "evidence": [2]}],
        "decisions": [],
        "inferences": [],
        "associations": [],
    }


def _episodes(context: ApplicationContext) -> list[Path]:
    return sorted(Path(context.app_config.workspace_dir).rglob("episode-*.md"))


def _answer(response: Any) -> dict[str, Any]:
    """Narrow a ReMe response envelope to its JSON answer for assertions."""
    answer = response.answer
    assert isinstance(answer, dict), f"expected a mapping answer, got {type(answer).__name__}"
    return answer


def _usage(context: ApplicationContext) -> list[Any]:
    return list(UsageLedger.from_workspace(context.app_config.workspace_dir, context.app_config.metadata_dir).read())


def test_no_observer_component_means_no_model_call(tmp_path: Path) -> None:
    context = _context(tmp_path, configured=False)
    _save(context, _repo(tmp_path), turn=1, messages=[("user", "先看构建脚本"), ("assistant", "在 justfile")], old=True)

    assert observer_model(context.app_config) is None


async def test_an_unconfigured_observer_skips_everything(tmp_path: Path) -> None:
    context = _context(tmp_path, configured=False)
    model = FakeModel(_draft())
    job = _job(context, model)
    _save(context, _repo(tmp_path), turn=1, messages=[("user", "先看构建脚本"), ("assistant", "在 justfile")], old=True)

    assert await job.tick() == 0
    assert model.requests == []
    assert _episodes(context) == []


async def test_the_first_tick_only_records_the_start_point(tmp_path: Path) -> None:
    context = _context(tmp_path)
    model = FakeModel(_draft())
    job = _job(context, model)
    _save(context, _repo(tmp_path), turn=1, messages=[("user", "旧材料"), ("assistant", "旧回答")], old=True)

    assert await job.tick() == 0
    state = StateStore.from_workspace(context.app_config.workspace_dir, context.app_config.metadata_dir).read()
    assert state.enabled_at is not None
    assert model.requests == []


async def test_a_new_episode_is_published_with_its_usage(tmp_path: Path) -> None:
    context = _context(tmp_path)
    model = FakeModel(_draft())
    job = _job(context, model)
    repo = _repo(tmp_path)
    await job.tick()
    _save(context, repo, turn=1, messages=[("user", "先看构建脚本"), ("assistant", "它在 justfile 里")])

    assert await job.tick() == 1

    assert len(model.requests) == 1
    episodes = _episodes(context)
    assert len(episodes) == 1
    header = read_front_matter(episodes[0])
    assert header["status"] == "formed"
    assert header["project"] == f"repo:{repo}"
    assert header["turns"] == [1]
    records = _usage(context)
    assert len(records) == 1
    assert records[0].task == "incremental"
    assert records[0].outcome == "success"
    assert records[0].usage_complete is True
    assert records[0].input_tokens == 100


async def test_a_published_batch_is_not_formed_twice(tmp_path: Path) -> None:
    context = _context(tmp_path)
    model = FakeModel(_draft())
    job = _job(context, model)
    repo = _repo(tmp_path)
    await job.tick()
    _save(context, repo, turn=1, messages=[("user", "先看构建脚本"), ("assistant", "它在 justfile 里")])
    await job.tick()

    assert await job.tick() == 0

    assert len(model.requests) == 1
    assert len(_episodes(context)) == 1


async def test_an_out_of_batch_citation_is_dropped_not_retried(tmp_path: Path) -> None:
    context = _context(tmp_path)
    draft = _draft()
    draft["facts"] = [{"text": "凭常识推断的结论", "evidence": [99]}]
    model = FakeModel(draft)
    job = _job(context, model)
    repo = _repo(tmp_path)
    await job.tick()
    _save(context, repo, turn=1, messages=[("user", "先看构建脚本"), ("assistant", "它在 justfile 里")])

    assert await job.tick() == 1

    assert len(model.requests) == 1
    header = read_front_matter(_episodes(context)[0])
    assert header["status"] == "formed"
    state = StateStore.from_workspace(context.app_config.workspace_dir, context.app_config.metadata_dir).read()
    assert state.formed
    rejected = next(iter(state.formed.values()))["rejected"]
    assert rejected == 2  # the out-of-batch citation and the claim it left unsourced


async def test_a_model_failure_is_bounded_and_keeps_the_evidence(tmp_path: Path) -> None:
    context = _context(tmp_path)
    model = FakeModel(error=RuntimeError("provider timeout"))
    job = _job(context, model)
    repo = _repo(tmp_path)
    await job.tick()
    _save(context, repo, turn=1, messages=[("user", "先看构建脚本"), ("assistant", "它在 justfile 里")])

    assert await job.tick() == 0

    records = _usage(context)
    assert records[0].outcome == "error"
    assert records[0].usage_complete is False
    assert _episodes(context) == []
    assert await job.tick() == 0
    assert len(model.requests) == 1


async def test_a_draft_without_evidence_is_not_published(tmp_path: Path) -> None:
    context = _context(tmp_path)
    draft = _draft()
    draft["problem"] = {"text": "无出处的问题", "evidence": [99]}
    model = FakeModel(draft)
    job = _job(context, model)
    repo = _repo(tmp_path)
    await job.tick()
    _save(context, repo, turn=1, messages=[("user", "先看构建脚本"), ("assistant", "它在 justfile 里")])

    assert await job.tick() == 0

    assert _episodes(context) == []
    state = StateStore.from_workspace(context.app_config.workspace_dir, context.app_config.metadata_dir).read()
    assert state.attempts


async def test_status_reports_availability_backlog_and_usage(tmp_path: Path) -> None:
    context = _context(tmp_path)
    model = FakeModel(_draft())
    job = _job(context, model)
    repo = _repo(tmp_path)
    await job.tick()
    _save(context, repo, turn=1, messages=[("user", "先看构建脚本"), ("assistant", "它在 justfile 里")])

    response = await ObserverStatusJob(name="observer_status", app_context=context)()

    observer = _answer(response)["observer"]
    assert observer["configured"] is True
    assert observer["enabled"] is False
    assert observer["started_at"] is not None
    assert observer["pending_events"] == 1
    assert observer["episodes"] == 0
    assert _answer(response)["usage"]["calls"] == 0


async def test_usage_query_keeps_unknown_cost_unknown(tmp_path: Path) -> None:
    context = _context(tmp_path)
    model = FakeModel(_draft())
    job = _job(context, model)
    repo = _repo(tmp_path)
    await job.tick()
    _save(context, repo, turn=1, messages=[("user", "先看构建脚本"), ("assistant", "它在 justfile 里")])
    await job.tick()

    response = await ObserverUsageJob(name="observer_usage", app_context=context)()

    assert _answer(response)["calls"] == 1
    assert _answer(response)["tokens"]["input"] == 100
    assert _answer(response)["cost"] is None
    assert _answer(response)["unpriced_models"] == ["fake-model"]


async def test_history_preview_reserves_nothing_and_confirm_deduplicates(tmp_path: Path) -> None:
    context = _context(tmp_path)
    model = FakeModel(_draft())
    job = _job(context, model)
    repo = _repo(tmp_path)
    _save(context, repo, turn=1, messages=[("user", "旧问题"), ("assistant", "旧回答"), ("user", "同意")], old=True)
    await job.tick()
    assert model.requests == []

    preview = await ObserverHistoryPreviewJob(name="observer_history_preview", app_context=context)(project=str(repo))
    assert _answer(preview)["counts"]["events"] == 1
    assert _answer(preview)["model"] == {"provider": "deepseek", "model": "fake-model"}
    assert _usage(context) == []

    confirm = ObserverHistoryConfirmJob(name="observer_history_confirm", app_context=context)
    first = await confirm(preview_id=_answer(preview)["preview_id"])
    second = await confirm(preview_id=_answer(preview)["preview_id"])
    assert _answer(first)["task_id"] == _answer(second)["task_id"]
    assert _answer(first)["state"] == "pending"

    assert await job.tick() == 1
    status = await ObserverHistoryStatusJob(name="observer_history_status", app_context=context)(task_id=_answer(first)["task_id"])
    assert _answer(status)["state"] == "done"
    assert _answer(status)["formed"] == 1
    assert _answer(status)["usage"]["calls"] == 1
    assert _usage(context)[0].task == "history"
    assert _usage(context)[0].task_id == _answer(first)["task_id"]


async def test_a_retry_is_accounted_separately_from_the_first_attempt(tmp_path: Path) -> None:
    context = _context(tmp_path)
    model = FakeModel(error=RuntimeError("provider unavailable"))
    job = _job(context, model, retry_cooldown=0.0)
    repo = _repo(tmp_path)
    await job.tick()
    _save(context, repo, turn=1, messages=[("user", "先看构建脚本"), ("assistant", "它在 justfile 里")])

    await job.tick()
    await job.tick()

    records = _usage(context)
    assert len(records) == 2
    assert [record.attempt for record in records] == [0, 1]
    assert records[1].retry_of == records[0].call_id
    assert all(record.usage_complete is False for record in records)


async def test_history_confirm_requires_a_model(tmp_path: Path) -> None:
    context = _context(tmp_path, configured=False)
    repo = _repo(tmp_path)
    _save(context, repo, turn=1, messages=[("user", "旧问题"), ("assistant", "旧回答")], old=True)
    preview = await ObserverHistoryPreviewJob(name="observer_history_preview", app_context=context)(project=str(repo))

    response = await ObserverHistoryConfirmJob(name="observer_history_confirm", app_context=context)(
        preview_id=_answer(preview)["preview_id"],
    )

    assert response.success is False
    assert "model" in str(response.answer)


async def test_history_confirm_rejects_an_unknown_preview(tmp_path: Path) -> None:
    context = _context(tmp_path)

    response = await ObserverHistoryConfirmJob(name="observer_history_confirm", app_context=context)(preview_id="nope")

    assert response.success is False


def test_episode_paths_are_file_backed_json_ready(tmp_path: Path) -> None:
    """The state file is plain JSON so a restart can be inspected by hand."""
    context = _context(tmp_path)
    store = StateStore.from_workspace(context.app_config.workspace_dir, context.app_config.metadata_dir)
    with store.mutate() as state:
        state.enabled_at = NOW
    record = json.loads(store.path.read_text(encoding="utf-8"))
    assert record["schema_version"] == 1
    assert record["enabled_at"] == NOW.isoformat()


async def test_a_client_with_hidden_retries_makes_the_usage_incomplete(tmp_path: Path) -> None:
    context = _context(tmp_path)
    model = FakeModel(_draft())
    model.client = SimpleNamespace(max_retries=2)
    job = _job(context, model)
    repo = _repo(tmp_path)
    await job.tick()
    _save(context, repo, turn=1, messages=[("user", "先看构建脚本"), ("assistant", "它在 justfile 里")])

    assert await job.tick() == 1

    records = _usage(context)
    assert records[0].usage_complete is False


async def test_a_publish_failure_is_retried_and_bounded(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    context = _context(tmp_path)
    model = FakeModel(_draft())
    job = _job(context, model, retry_cooldown=0.0)
    repo = _repo(tmp_path)
    await job.tick()
    _save(context, repo, turn=1, messages=[("user", "先看构建脚本"), ("assistant", "它在 justfile 里")])

    def fail(*args: Any, **kwargs: Any) -> Any:
        del args, kwargs
        raise OSError("disk full")

    monkeypatch.setattr(job, "_publish", fail)
    assert await job.tick() == 0
    assert await job.tick() == 0

    assert len(model.requests) == 2
    state = StateStore.from_workspace(context.app_config.workspace_dir, context.app_config.metadata_dir).read()
    attempt = state.attempts[next(iter(state.attempts))]
    assert attempt.count == 2
    assert attempt.next_at is None
    assert _episodes(context) == []


def _prompt_text(model: FakeModel) -> str:
    """All user-visible text the fake model received."""
    parts: list[str] = []
    for messages in model.requests:
        for message in messages:
            for block in getattr(message, "content", []):
                text = getattr(block, "text", None)
                if isinstance(text, str):
                    parts.append(text)
    return "\n".join(parts)


async def test_history_pins_the_trace_observations_seen_at_preview(tmp_path: Path) -> None:
    context = _context(tmp_path)
    model = FakeModel(_draft())
    job = _job(context, model)
    repo = _repo(tmp_path)
    await job.tick()
    _save(context, repo, turn=1, messages=[("user", "构建怎么跑"), ("assistant", "先执行 just build")], old=True)
    traces = TraceStore.from_workspace(context.app_config.workspace_dir, context.app_config.metadata_dir)
    first = _trace_record("session-1", 1, "first-result", repo)
    traces.save(first)

    preview = await ObserverHistoryPreviewJob(name="observer_history_preview", app_context=context)(project=str(repo))
    assert _answer(preview)["counts"]["traces"] == 1
    confirmed = await ObserverHistoryConfirmJob(name="observer_history_confirm", app_context=context)(
        preview_id=_answer(preview)["preview_id"],
    )
    assert _answer(confirmed)["state"] == "pending"
    traces.save(_trace_record("session-1", 1, "late-result", repo))

    assert await job.tick() == 1

    prompt = _prompt_text(model)
    assert "first-result" in prompt
    assert "late-result" not in prompt


def _trace_record(session: str, turn: int, result: str, repo: Path):
    """One trace delivery whose single call carries a distinctive result."""
    from formem.trace import TraceCall, TraceRecord

    return TraceRecord(
        trace_id=f"{session}:{turn}",
        session_id=session,
        turn=turn,
        cwd=str(repo),
        calls=(
            TraceCall(
                call_id="call-1",
                name="bash",
                turn=turn,
                step=1,
                seq=2,
                started_at=1,
                ended_at=2,
                status="ok",
                arguments="just build",
                result=result,
                error=None,
                meta=None,
                redactions=(),
                truncated=False,
            ),
        ),
        gaps=(),
        received_at=NOW,
    )


async def test_a_history_task_without_traces_ignores_later_traces(tmp_path: Path) -> None:
    context = _context(tmp_path)
    model = FakeModel(_draft())
    job = _job(context, model)
    repo = _repo(tmp_path)
    await job.tick()
    _save(context, repo, turn=1, messages=[("user", "构建怎么跑"), ("assistant", "先执行 just build")], old=True)

    preview = await ObserverHistoryPreviewJob(name="observer_history_preview", app_context=context)(project=str(repo))
    assert _answer(preview)["counts"]["traces"] == 0
    confirmed = await ObserverHistoryConfirmJob(name="observer_history_confirm", app_context=context)(
        preview_id=_answer(preview)["preview_id"],
    )
    assert _answer(confirmed)["state"] == "pending"
    traces = TraceStore.from_workspace(context.app_config.workspace_dir, context.app_config.metadata_dir)
    traces.save(_trace_record("session-1", 1, "arrived-after-preview", repo))

    assert await job.tick() == 1

    prompt = _prompt_text(model)
    assert "arrived-after-preview" not in prompt


def _turns_of(path: Path) -> list[int]:
    turns = read_front_matter(path).get("turns") or []
    return [int(turn) for turn in turns]


def _covered_of(path: Path) -> set[str]:
    covered = read_front_matter(path).get("covered") or []
    return {entry["event_id"] for entry in covered if isinstance(entry, dict) and entry.get("event_id")}


async def _form_first_turn(context: ApplicationContext, repo: Path) -> Path:
    """Drive two ticks so turn 1 is formed by the automatic loop."""
    model = FakeModel(_draft())
    job = _job(context, model)
    _save(context, repo, turn=1, messages=[("user", "查一下目录"), ("assistant", "先看错目录")])
    assert await job.tick() == 0
    assert await job.tick() == 1
    [note] = _episodes(context)
    return note


async def test_a_later_turn_extends_the_previous_episode(tmp_path: Path) -> None:
    context = _context(tmp_path)
    repo = _repo(tmp_path)
    note = await _form_first_turn(context, repo)
    assert _turns_of(note) == [1]

    model = FakeModel(
        {
            "problem": {"text": "要在正确目录里找到随机文件", "evidence": [1, 3]},
            "conditions": [],
            "steps": [
                {"kind": "attempt", "text": "先查错目录", "evidence": [2]},
                {"kind": "observation", "text": "换成正确目录后找到文件", "evidence": [4]},
            ],
            "outcome": "resolved",
            "facts": [],
            "decisions": [],
            "inferences": [],
            "associations": [],
        }
    )
    job = _job(context, model)
    _save(context, repo, turn=2, messages=[("user", "换正确目录再看看"), ("assistant", "找到文件了")])

    assert await job.tick() == 1

    [extended] = _episodes(context)
    assert extended == note, "the continuation replaces the same note"
    assert _turns_of(extended) == [1, 2]
    assert _covered_of(extended) == {"session-1:1", "session-1:2"}
    body = extended.read_text(encoding="utf-8")
    assert "先查错目录" in body
    assert "换成正确目录后找到文件" in body
    assert "[E1]" in body and "[E4]" in body
    prompt = "\n".join(
        block.text
        for message in model.requests[-1]
        for block in getattr(message, "content", [])
        if hasattr(block, "text")
    )
    assert "背景" in prompt


async def test_an_unrelated_later_turn_gets_its_own_episode(tmp_path: Path) -> None:
    context = _context(tmp_path)
    repo = _repo(tmp_path)
    first = await _form_first_turn(context, repo)
    before = first.read_text(encoding="utf-8")

    model = FakeModel(
        {
            "problem": {"text": "缓存怎么清", "evidence": [3]},
            "conditions": [],
            "steps": [{"kind": "attempt", "text": "删除 cache 目录", "evidence": [4]}],
            "outcome": "resolved",
            "facts": [],
            "decisions": [],
            "inferences": [],
            "associations": [],
        }
    )
    job = _job(context, model)
    _save(context, repo, turn=2, messages=[("user", "换个问题：缓存怎么清"), ("assistant", "删除 cache 目录")])

    assert await job.tick() == 1

    notes = _episodes(context)
    assert len(notes) == 2, "a different question must not be merged into the earlier episode"
    assert first.read_text(encoding="utf-8") == before, "the earlier episode stays untouched"
    unrelated = next(note for note in notes if note != first)
    assert _turns_of(unrelated) == [2]
    assert _covered_of(unrelated) == {"session-1:2"}
    unrelated_body = unrelated.read_text(encoding="utf-8")
    assert "删除 cache 目录" in unrelated_body
    assert "查一下目录" not in unrelated_body


async def test_a_failed_continuation_residual_keeps_the_previous_episode(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    context = _context(tmp_path)
    repo = _repo(tmp_path)
    note = await _form_first_turn(context, repo)
    before = note.read_text(encoding="utf-8")
    model = FakeModel(
        {
            "problem": {"text": "要在正确目录里找到随机文件", "evidence": [1, 3]},
            "conditions": [],
            "steps": [{"kind": "attempt", "text": "先查错目录", "evidence": [2]}],
            "outcome": "resolved",
            "facts": [],
            "decisions": [],
            "inferences": [],
            "associations": [],
        }
    )
    job = _job(context, model, retry_cooldown=0.0)
    _save(context, repo, turn=2, messages=[("user", "换正确目录再看看"), ("assistant", "找到文件了")])

    import formem.observer as observer_module

    real_create = observer_module.create_atomic
    failing = {"now": True}

    def guarded(path: Path, content: str) -> bool:
        if failing["now"]:
            raise OSError("disk full")
        return real_create(path, content)

    monkeypatch.setattr(observer_module, "create_atomic", guarded)
    assert await job.tick() == 0

    assert note.read_text(encoding="utf-8") == before
    assert _episodes(context) == [note]
    state = StateStore.from_workspace(context.app_config.workspace_dir, context.app_config.metadata_dir).read()
    assert next(iter(state.attempts.values())).count == 1

    failing["now"] = False
    assert await job.tick() == 1
    formed = [path for path in _episodes(context) if read_front_matter(path).get("status") == "formed"]
    assert formed == [note]
    assert _turns_of(note) == [1, 2]


async def test_a_failed_residual_write_does_not_publish_a_new_episode(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    context = _context(tmp_path)
    repo = _repo(tmp_path)
    model = FakeModel(
        {
            "problem": {"text": "查一下目录", "evidence": [1]},
            "conditions": [],
            "steps": [{"kind": "attempt", "text": "先看目录", "evidence": [1]}],
            "outcome": "insufficient",
            "facts": [],
            "decisions": [],
            "inferences": [],
            "associations": [],
        }
    )
    job = _job(context, model, retry_cooldown=0.0)
    await job.tick()
    _save(context, repo, turn=1, messages=[("user", "查一下目录"), ("assistant", "先看错目录")])

    import formem.observer as observer_module

    real_create = observer_module.create_atomic
    failing = {"now": True}

    def fail_residual_only(path: Path, content: str) -> bool:
        if failing["now"] and "status: residual" in content:
            raise OSError("disk full")
        return real_create(path, content)

    monkeypatch.setattr(observer_module, "create_atomic", fail_residual_only)
    assert await job.tick() == 0

    assert [path for path in _episodes(context) if read_front_matter(path).get("status") == "formed"] == []
    state = StateStore.from_workspace(context.app_config.workspace_dir, context.app_config.metadata_dir).read()
    assert next(iter(state.attempts.values())).count == 1

    failing["now"] = False
    assert await job.tick() == 1
    notes = _episodes(context)
    formed = [path for path in notes if read_front_matter(path).get("status") == "formed"]
    assert len(formed) == 1
    assert len(notes) == 2, "the retry publishes the formed note and its residual"
