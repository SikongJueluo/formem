"""Observer: form traceable episodes from dialogue and execution evidence.

The job is the only writer of episodes. It selects evidence that belongs to one
project and one session, asks the named ReMe model for a structured draft once
per batch, checks every citation against the evidence that was sent, and only
then publishes. Model failures are bounded, accounted, and never touch the
evidence or the existing recall view.
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from agentscope.message import TextBlock, UserMsg
from agentscope.tool import ToolChoice
from reme.components.as_llm import BaseAsLLM
from reme.components.job import BackgroundJob
from reme.schema import Response

from .atomic import create_atomic
from .episode import (
    EPISODE_SCHEMA,
    InvalidEpisode,
    episode_path,
    render_episode,
    render_residual,
    residual_path,
    uncovered,
    validate_episode,
)
from .events import EventStore, RawEvent
from .evidence import EvidenceBatch, Fragment, select_batch
from .state import HistoryTask, ObserverState, StateStore, ensure_started
from .trace import TraceRecord, TraceStore, TraceView, merge_records
from .usage import UsageLedger, UsageRecord

DEFAULT_POLL_INTERVAL_SECONDS = 5.0
DEFAULT_MAX_EVENTS = 6
DEFAULT_MAX_ATTEMPTS = 3
DEFAULT_RETRY_COOLDOWN_SECONDS = 300.0
DEFAULT_MODEL_TIMEOUT_SECONDS = 180.0
DEFAULT_MAX_PROMPT_FRAGMENT_CHARS = 1_500
DEFAULT_MAX_PROMPT_CHARS = 24_000
_MAX_SKIPPED_IN_SELECTION = 8


@dataclass(frozen=True)
class ModelBinding:
    """The named model the Observer is allowed to call, taken from configuration."""

    provider: str
    model: str


@dataclass(frozen=True)
class ModelRun:
    """One model call attempt, successful or not, with whatever usage was observed."""

    payload: Mapping[str, Any] | None
    error: str | None
    usage: Any | None
    usage_complete: bool
    started_at: datetime
    finished_at: datetime
    latency_ms: int
    outcome: str
    call_id: str


def observer_model(app_config: Any) -> ModelBinding | None:
    """Read ``components.as_llm.observer``; absent or incomplete means never call a model."""
    components = getattr(app_config, "components", None) or {}
    group = components.get("as_llm") if isinstance(components, Mapping) else None
    if not isinstance(group, Mapping):
        return None
    entry = group.get("observer")
    if entry is None:
        return None
    backend = getattr(entry, "backend", "") or ""
    model = getattr(entry, "model", "") or ""
    if not backend or not model:
        return None
    return ModelBinding(provider=str(backend), model=str(model))


def observer_configured(app_config: Any) -> bool:
    """Whether a usable Observer model is configured for this application."""
    return observer_model(app_config) is not None


def render_prompt(batch: EvidenceBatch, *, max_fragment_chars: int, max_chars: int) -> str:
    """The one user message: scope, rules, and numbered evidence only."""
    lines = [
        "你在整理一段跨越若干轮的实际经历，供以后遇到类似问题时回忆。",
        "",
        "规则：",
        "- 只能依据下面编号的证据；不得引用列表外的编号，不得用常识补全。",
        "- 事实、推断、联想分开写；证据里没有出现过的“预期”不要补。",
        "- 用户短答（如「同意」）必须结合上下文判断它在回应哪一条提议；指代不明时把 confirmed 记为 false。",
        "- quotes 只放证据里能原文找到的片段；每个字段的 evidence 都要引用编号。",
        "- 工具调用成功只说明这次调用成功，不要据此断言任务已经成功。",
        "- 标注「已截断」「已脱敏」「结果缺失」的材料不要臆测其内容。",
        f"- 本批范围：项目 {batch.project}，会话 {batch.session_id}，轮次 {batch.turns[0]}-{batch.turns[-1]}。",
        "",
        "证据：",
    ]
    if batch.omitted_traces:
        lines.append(f"- 另有 {len(batch.omitted_traces)} 份轨迹因归属无法确认，未纳入本批。")
    total = sum(len(line) + 1 for line in lines)
    gaps = [call_id for view in batch.traces for call_id in view.gaps]
    if gaps:
        lines.append(f"- 本批有 {len(gaps)} 个调用没有可观察结果：{'、'.join(gaps)}；不要推断它们的结果。")
    total = sum(len(line) + 1 for line in lines)
    for fragment in batch.fragments:
        rendered = f"- {_fragment_line(fragment, max_fragment_chars)}"
        if total + len(rendered) + 1 > max_chars:
            lines.append("- （其余证据因长度限制省略）")
            break
        lines.append(rendered)
        total += len(rendered) + 1
    return "\n".join(lines)


class ObserverFormationJob(BackgroundJob):
    """Background loop: one batch per tick, evidence first and model second."""

    def __init__(
        self,
        poll_interval: float = DEFAULT_POLL_INTERVAL_SECONDS,
        max_events: int = DEFAULT_MAX_EVENTS,
        max_attempts: int = DEFAULT_MAX_ATTEMPTS,
        retry_cooldown: float = DEFAULT_RETRY_COOLDOWN_SECONDS,
        model_timeout: float = DEFAULT_MODEL_TIMEOUT_SECONDS,
        max_prompt_fragment_chars: int = DEFAULT_MAX_PROMPT_FRAGMENT_CHARS,
        max_prompt_chars: int = DEFAULT_MAX_PROMPT_CHARS,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        if poll_interval <= 0:
            raise ValueError("poll_interval must be positive")
        if max_events <= 0:
            raise ValueError("max_events must be positive")
        if max_attempts <= 0:
            raise ValueError("max_attempts must be positive")
        self.poll_interval = poll_interval
        self.max_events = max_events
        self.max_attempts = max_attempts
        self.retry_cooldown = retry_cooldown
        self.model_timeout = model_timeout
        self.max_prompt_fragment_chars = max_prompt_fragment_chars
        self.max_prompt_chars = max_prompt_chars
        self.observer = self.bind("observer", BaseAsLLM, optional=True)

    async def __call__(self, **kwargs: Any) -> Response:
        stop_event = self._stop_event
        if not isinstance(stop_event, asyncio.Event):
            raise TypeError("observer formation requires the asyncio background supervisor")
        formed = 0
        while not stop_event.is_set():
            try:
                formed += await self.tick()
            except asyncio.CancelledError:
                raise
            except Exception:
                self.logger.exception(f"[{self.name}] observer tick failed")
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=self.poll_interval)
            except TimeoutError:
                continue
        return Response(answer={"formed": formed})

    async def tick(self) -> int:
        """Run one scheduling unit: history first, then new evidence; return episodes formed."""
        config = self._app_config()
        binding = observer_model(config)
        workspace = Path(config.workspace_dir)
        events, traces, records = await asyncio.to_thread(self._scan, workspace, config.metadata_dir)
        state_store = StateStore.from_workspace(workspace, config.metadata_dir)
        state = await asyncio.to_thread(state_store.read)
        if state.enabled_at is None:
            await asyncio.to_thread(self._record_start_point, state_store)
            self.logger.info(f"[{self.name}] observer start point recorded; earlier evidence stays for history")
            return 0
        if binding is None:
            return 0
        if await self._process_history(config, binding, state, events, traces, records, state_store):
            return 1
        if await self._process_incremental(config, binding, state, events, traces, state_store):
            return 1
        return 0

    def _scan(
        self,
        workspace: Path,
        metadata_dir: str,
    ) -> tuple[tuple[RawEvent, ...], tuple[TraceView, ...], tuple[TraceRecord, ...]]:
        """Read both evidence stores off the event loop."""
        events = EventStore.from_workspace(workspace, metadata_dir).scan()
        for invalid in events.invalid:
            self.logger.error(f"[{self.name}] skipping unreadable raw event {invalid.path}: {invalid.reason}")
        traces = TraceStore.from_workspace(workspace, metadata_dir).scan()
        for invalid in traces.invalid:
            self.logger.error(f"[{self.name}] skipping unreadable trace {invalid.path}: {invalid.reason}")
        return events.events, traces.views, traces.records

    def _record_start_point(self, state_store: StateStore) -> None:
        with state_store.mutate() as current:
            ensure_started(current, _now())

    async def _process_incremental(
        self,
        config: Any,
        binding: ModelBinding,
        state: ObserverState,
        events: Sequence[RawEvent],
        traces: Sequence[TraceView],
        state_store: StateStore,
    ) -> bool:
        batch = self._select_incremental(state, events, traces)
        if batch is None:
            return False
        return await self._run_batch(config, binding, batch, state_store, task=None)

    def _select_incremental(
        self,
        state: ObserverState,
        events: Sequence[RawEvent],
        traces: Sequence[TraceView],
    ) -> EvidenceBatch | None:
        skip = set(state.processed)
        now = _now()
        for _ in range(_MAX_SKIPPED_IN_SELECTION):
            batch = select_batch(events, traces, processed=skip, since=state.enabled_at, max_events=self.max_events)
            if batch is None:
                return None
            if not state.retry_blocked(batch.key, now=now):
                return batch
            skip.update(event.event_id for event in batch.events)
        return None

    async def _process_history(
        self,
        config: Any,
        binding: ModelBinding,
        state: ObserverState,
        events: Sequence[RawEvent],
        traces: Sequence[TraceView],
        records: Sequence[TraceRecord],
        state_store: StateStore,
    ) -> bool:
        task = _open_task(state)
        if task is None:
            return False
        remaining = set(task.remaining)
        selected = [event for event in events if event.event_id in remaining]
        pinned = set(task.selection.trace_records)
        snapshots = [record for record in records if record.content_digest() in pinned]
        history_traces = merge_records(snapshots) if pinned else ()
        batch = select_batch(
            selected,
            history_traces,
            processed=state.processed,
            since=None,
            max_events=self.max_events,
        )
        if batch is None:
            await asyncio.to_thread(self._settle_task, state_store, task, existing={event.event_id for event in selected})
            return False
        return await self._run_batch(config, binding, batch, state_store, task=task)

    def _settle_task(self, state_store: StateStore, task: HistoryTask, *, existing: set[str]) -> None:
        """Finish a task whose evidence is gone, and keep a live one waiting for the next tick."""
        with state_store.mutate() as current:
            migrated = current.tasks[task.task_id]
            missing = tuple(event_id for event_id in migrated.remaining if event_id not in existing)
            if not existing:
                migrated.remaining = ()
                migrated.failed += len(missing)
                migrated.state = "done"
                migrated.last_error = "selected evidence no longer exists" if missing else None
                return
            migrated.last_error = "no selectable batch yet"

    async def _run_batch(
        self,
        config: Any,
        binding: ModelBinding,
        batch: EvidenceBatch,
        state_store: StateStore,
        *,
        task: HistoryTask | None,
    ) -> bool:
        state = await asyncio.to_thread(state_store.read)
        previous = state.attempts.get(batch.key)
        attempt = 0 if previous is None else previous.count
        retry_of = None if previous is None else previous.call_id
        run = await self._call_model(binding, batch)
        await asyncio.to_thread(self._account, config, batch, binding, run, task, attempt, retry_of)
        if run.payload is None:
            self.logger.warning(f"[{self.name}] model call failed batch={batch.key}: {run.error}")
            await asyncio.to_thread(
                self._note_failure,
                state_store,
                batch,
                run.error or "model call failed",
                task,
                run.call_id,
            )
            return False
        try:
            content = validate_episode(run.payload, batch)
        except InvalidEpisode as error:
            await asyncio.to_thread(self._note_failure, state_store, batch, f"invalid episode: {error}", task, run.call_id)
            return False
        if not _publishable(content):
            await asyncio.to_thread(self._mark_insufficient, state_store, batch, task)
            self.logger.info(f"[{self.name}] batch had no publishable episode batch={batch.key}")
            return False
        try:
            formed_path, residuals, created = await asyncio.to_thread(
                self._publish,
                config,
                batch,
                content,
                binding,
                run.call_id,
            )
        except OSError as error:
            self.logger.error(f"[{self.name}] publish failed batch={batch.key}: {error}")
            await asyncio.to_thread(
                self._note_failure,
                state_store,
                batch,
                f"publish failed: {error}",
                task,
                run.call_id,
            )
            return False
        await asyncio.to_thread(
            self._mark_formed,
            state_store,
            batch,
            task,
            formed_path,
            residuals,
            created,
            run.call_id,
            len(content.rejected),
        )
        for reason in content.rejected:
            self.logger.info(f"[{self.name}] dropped claim: {reason}")
        self.logger.info(
            f"[{self.name}] formed episode path={formed_path} created={created} "
            f"batch={batch.key} residuals={len(residuals)}",
        )
        return True

    def _mark_insufficient(self, state_store: StateStore, batch: EvidenceBatch, task: HistoryTask | None) -> None:
        with state_store.mutate() as state:
            state.mark_processed(tuple(event.event_id for event in batch.events), reason="insufficient", at=_now())
            state.clear_attempts(batch.key)
            state.last_turn[batch.session_id] = max(state.last_turn.get(batch.session_id, 0), batch.turns[-1])
            _advance_task(state, task, batch, formed=False)

    def _mark_formed(
        self,
        state_store: StateStore,
        batch: EvidenceBatch,
        task: HistoryTask | None,
        formed_path: str,
        residuals: tuple[str, ...],
        created: bool,
        usage_id: str,
        rejected: int,
    ) -> None:
        with state_store.mutate() as state:
            state.mark_processed(
                tuple(event.event_id for event in batch.events),
                reason="formed",
                at=_now(),
                episode=formed_path,
            )
            state.clear_attempts(batch.key)
            state.last_turn[batch.session_id] = max(state.last_turn.get(batch.session_id, 0), batch.turns[-1])
            state.formed[batch.key] = {
                "episode": formed_path,
                "residuals": list(residuals),
                "rejected": rejected,
                "usage_id": usage_id,
                "created": created,
            }
            _advance_task(state, task, batch, formed=True)

    def _note_failure(
        self,
        state_store: StateStore,
        batch: EvidenceBatch,
        reason: str,
        task: HistoryTask | None,
        call_id: str | None,
    ) -> None:
        with state_store.mutate() as state:
            retryable = state.note_attempt(
                batch.key,
                now=_now(),
                max_attempts=self.max_attempts,
                cooldown=self.retry_cooldown,
                reason=reason,
                call_id=call_id,
            )
            if task is not None:
                current = state.tasks[task.task_id]
                current.last_error = reason
                if not retryable:
                    current.remaining = tuple(
                        item for item in current.remaining if item not in {event.event_id for event in batch.events}
                    )
                    current.failed += len(batch.events)
                    current.state = "done" if not current.remaining else "running"

    async def _call_model(self, binding: ModelBinding, batch: EvidenceBatch) -> ModelRun:
        call_id = uuid.uuid4().hex
        started_at = _now()
        clock = time.monotonic()
        prompt = render_prompt(
            batch,
            max_fragment_chars=self.max_prompt_fragment_chars,
            max_chars=self.max_prompt_chars,
        )
        try:
            model = self.observer.model  # type: ignore[union-attr]
            response = await asyncio.wait_for(
                model.generate_structured_output(
                    [UserMsg(name="observer", content=[TextBlock(text=prompt)])],
                    EPISODE_SCHEMA,
                    tool_choice=ToolChoice(mode="generate_structured_output"),
                ),
                timeout=self.model_timeout,
            )
        except asyncio.CancelledError:
            raise
        except Exception as error:  # noqa: BLE001 - a provider failure must not kill the job
            return ModelRun(
                payload=None,
                error=f"{type(error).__name__}: {error}",
                usage=None,
                usage_complete=False,
                started_at=started_at,
                finished_at=_now(),
                latency_ms=int((time.monotonic() - clock) * 1000),
                outcome="error",
                call_id=call_id,
            )
        payload = getattr(response, "content", None)
        usage = getattr(response, "usage", None)
        client_retries = getattr(getattr(model, "client", None), "max_retries", None)
        usage_complete = usage is not None and getattr(model, "max_retries", 1) == 0 and client_retries == 0
        return ModelRun(
            payload=payload if isinstance(payload, Mapping) else None,
            error=None if isinstance(payload, Mapping) else "the model returned no structured object",
            usage=usage,
            usage_complete=usage_complete,
            started_at=started_at,
            finished_at=_now(),
            latency_ms=int((time.monotonic() - clock) * 1000),
            outcome="success" if isinstance(payload, Mapping) else "invalid",
            call_id=call_id,
        )

    def _account(
        self,
        config: Any,
        batch: EvidenceBatch,
        binding: ModelBinding,
        run: ModelRun,
        task: HistoryTask | None,
        attempt: int,
        retry_of: str | None,
    ) -> None:
        usage = run.usage
        ledger = UsageLedger.from_workspace(config.workspace_dir, config.metadata_dir)
        ledger.append(
            UsageRecord(
                call_id=run.call_id,
                task="history" if task is not None else "incremental",
                task_id=task.task_id if task is not None else None,
                batch=batch.key,
                project=batch.project,
                session_id=batch.session_id,
                model=binding.model,
                provider=binding.provider,
                started_at=run.started_at,
                finished_at=run.finished_at,
                latency_ms=run.latency_ms,
                outcome=run.outcome,
                error=run.error,
                attempt=attempt,
                retry_of=retry_of,
                input_tokens=getattr(usage, "input_tokens", None),
                output_tokens=getattr(usage, "output_tokens", None),
                cache_input_tokens=getattr(usage, "cache_input_tokens", None),
                cache_creation_input_tokens=getattr(usage, "cache_creation_input_tokens", None),
                usage_complete=run.usage_complete,
            ),
        )

    def _publish(
        self,
        config: Any,
        batch: EvidenceBatch,
        content: Any,
        binding: ModelBinding,
        usage_id: str,
    ) -> tuple[str, tuple[str, ...], bool]:
        workspace = Path(config.workspace_dir)
        formed_rel = episode_path(batch, config.daily_dir, config.timezone)
        remaining = uncovered(content, batch)
        residuals = tuple(
            residual_path(batch, event, config.daily_dir, config.timezone)
            for event in batch.events
            if event.event_id in remaining
        )
        rendered = render_episode(
            content,
            batch,
            model=binding.model,
            usage_id=usage_id,
            residual_paths=residuals,
        )
        created = create_atomic(workspace / formed_rel, rendered)
        for event, residual_rel in zip(
            [event for event in batch.events if event.event_id in remaining],
            residuals,
        ):
            text = render_residual(event, remaining[event.event_id], project=batch.project, formed_path=formed_rel)
            create_atomic(workspace / residual_rel, text)
        return formed_rel, residuals, created

    def _app_config(self) -> Any:
        if self.app_context is None:
            raise RuntimeError(f"job '{self.name}' requires an application context")
        return self.app_context.app_config


def _open_task(state: ObserverState) -> HistoryTask | None:
    for task in sorted(state.tasks.values(), key=lambda item: item.created_at):
        if task.state in ("pending", "running") and task.remaining:
            return task
    return None


def _advance_task(state: ObserverState, task: HistoryTask | None, batch: EvidenceBatch, *, formed: bool) -> None:
    if task is None:
        return
    current = state.tasks[task.task_id]
    done = {event.event_id for event in batch.events}
    current.remaining = tuple(event_id for event_id in current.remaining if event_id not in done)
    current.processed += len(done)
    current.formed += 1 if formed else 0
    current.skipped += 0 if formed else 1
    current.state = "done" if not current.remaining else "running"


def _publishable(content: Any) -> bool:
    """An episode needs a problem plus at least one sourced claim or step."""
    return bool(content.steps or content.facts or content.decisions or content.conditions)


def _fragment_line(fragment: Fragment, limit: int) -> str:
    header = f"[{fragment.number}] 第{fragment.turn}轮"
    flags = []
    if fragment.truncated:
        flags.append("已截断")
    if fragment.redactions:
        flags.append(f"已脱敏:{','.join(fragment.redactions)}")
    suffix = f"（{'；'.join(flags)}）" if flags else ""
    if fragment.kind == "dialogue":
        body = f"{fragment.role}：{_clip(fragment.text, limit)}"
    else:
        body = (
            f"调用 {fragment.name}（{fragment.status}）；参数：{_clip(fragment.arguments or '', limit)}；"
            f"结果：{_clip(fragment.result or '', limit)}"
        )
    return f"{header} {body}{suffix}"


def _clip(text: str, limit: int) -> str:
    if limit <= 0:
        return ""
    return text if len(text) <= limit else text[: limit - 1] + "…"


def _now() -> datetime:
    return datetime.now(UTC)


def pending_events(state: ObserverState, events: Sequence[RawEvent]) -> tuple[RawEvent, ...]:
    """Evidence the automatic loop could still pick up: after the start point and unprocessed."""
    if state.enabled_at is None:
        return ()
    return tuple(
        event
        for event in events
        if event.event_id not in state.processed and event.received_at > state.enabled_at
    )
