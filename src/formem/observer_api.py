"""Served Observer endpoints: status, usage, and the three history operations.

Every endpoint is read-mostly: status and usage only read files, preview only
counts local evidence and stores its own selection, confirm creates one task,
and the status of a task is read back from the same bookkeeping the background
loop advances. No endpoint calls a model or returns raw evidence.
"""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from reme.components.job import BaseJob
from reme.schema import Response

from .candidate import read_front_matter
from .events import EventStore
from .history import InvalidHistorySelection, select_history
from .observer import observer_model, pending_events
from .scope import owner_of
from .state import HistoryTask, Preview, StateStore
from .trace import TraceStore
from .usage import UsageLedger, parse_prices, summarize


class ObserverStatusJob(BaseJob):
    """Report availability, the start point, the backlog, episodes, and usage."""

    async def __call__(self, **body: Any) -> Response:
        config = self._app_config()
        binding = observer_model(config)
        state_store = StateStore.from_workspace(config.workspace_dir, config.metadata_dir)
        state = state_store.read()
        events = EventStore.from_workspace(config.workspace_dir, config.metadata_dir).scan().events
        pending = pending_events(state, events)
        usage = summarize(
            UsageLedger.from_workspace(config.workspace_dir, config.metadata_dir).read(),
            prices=parse_prices(_pricing(config)),
        )
        return Response(
            answer={
                "observer": {
                    "configured": binding is not None,
                    "enabled": _job_enabled(config, "observer_formation"),
                    "model": None if binding is None else {"provider": binding.provider, "model": binding.model},
                    "started_at": _iso(state.enabled_at),
                    "pending_events": len(pending),
                    "unowned_events": sum(1 for event in pending if owner_of(event.cwd) is None),
                    "processed_events": len(state.processed),
                    "episodes": _count_episodes(config),
                    "blocked_batches": sum(1 for attempt in state.attempts.values() if attempt.next_at is None),
                },
                "usage": usage.response(),
                "history": {
                    "open_tasks": sum(1 for task in state.tasks.values() if task.state in ("pending", "running")),
                    "tasks": [_task_summary(task) for task in sorted(state.tasks.values(), key=lambda item: item.created_at)],
                },
            },
        )

    def _app_config(self) -> Any:
        if self.app_context is None:
            raise RuntimeError(f"job '{self.name}' requires an application context")
        return self.app_context.app_config


class ObserverUsageJob(BaseJob):
    """Aggregate the ledger over an explicit filter; unknown cost is never zero."""

    async def __call__(self, **body: Any) -> Response:
        try:
            since = _optional_time(body.get("since"))
            until = _optional_time(body.get("until"))
        except ValueError as error:
            return Response(success=False, answer=f"invalid time filter: {error}")
        config = self._app_config()
        records = UsageLedger.from_workspace(config.workspace_dir, config.metadata_dir).read()
        summary = summarize(
            records,
            project=_optional_text(body.get("project")),
            task=_optional_text(body.get("task")),
            model=_optional_text(body.get("model")),
            since=since,
            until=until,
            prices=parse_prices(_pricing(config)),
        )
        return Response(answer=summary.response())

    def _app_config(self) -> Any:
        if self.app_context is None:
            raise RuntimeError(f"job '{self.name}' requires an application context")
        return self.app_context.app_config


class ObserverHistoryPreviewJob(BaseJob):
    """Count what one explicit scope would cover; reserve nothing and call no model."""

    async def __call__(self, **body: Any) -> Response:
        config = self._app_config()
        try:
            since = _optional_time(body.get("since"))
            until = _optional_time(body.get("until"))
            session_id = _optional_text(body.get("session_id"))
            trace_scan = TraceStore.from_workspace(config.workspace_dir, config.metadata_dir).scan()
            selection = select_history(
                EventStore.from_workspace(config.workspace_dir, config.metadata_dir).scan().events,
                trace_scan.views,
                project=_optional_text(body.get("project")),
                sessions=(session_id,) if session_id else (),
                since=since,
                until=until,
                processed=StateStore.from_workspace(config.workspace_dir, config.metadata_dir).read().processed,
            )
        except (InvalidHistorySelection, ValueError) as error:
            return Response(success=False, answer=f"invalid history scope: {error}")
        binding = observer_model(config)
        state_store = StateStore.from_workspace(config.workspace_dir, config.metadata_dir)
        selected_turns = {(event.session_id, event.turn) for event in selection.events}
        pinned = tuple(
            record.content_digest() for record in trace_scan.records if (record.session_id, record.turn) in selected_turns
        )
        preview = Preview.create(
            created_at=datetime.now(UTC),
            project=selection.project,
            sessions=selection.sessions,
            since=selection.since,
            until=selection.until,
            event_ids=selection.event_ids,
            trace_ids=tuple(view.trace_id for view in selection.traces),
            model=None if binding is None else binding.model,
            trace_records=pinned,
        )
        with state_store.mutate() as state:
            preview = state.add_preview(preview)
        return Response(
            answer={
                "preview_id": preview.preview_id,
                "scope": {
                    "project": selection.project,
                    "sessions": list(selection.sessions),
                    "since": _iso(selection.since),
                    "until": _iso(selection.until),
                },
                "counts": selection.counts(_max_events(config)),
                "model": None if binding is None else {"provider": binding.provider, "model": binding.model},
                "empty": not selection.events or binding is None,
            },
        )

    def _app_config(self) -> Any:
        if self.app_context is None:
            raise RuntimeError(f"job '{self.name}' requires an application context")
        return self.app_context.app_config


class ObserverHistoryConfirmJob(BaseJob):
    """Turn one stored preview into a task, skipping material already processed."""

    async def __call__(self, **body: Any) -> Response:
        preview_id = _optional_text(body.get("preview_id"))
        if not preview_id:
            return Response(success=False, answer="'preview_id' is required")
        config = self._app_config()
        if observer_model(config) is None:
            return Response(success=False, answer="no observer model is configured")
        state_store = StateStore.from_workspace(config.workspace_dir, config.metadata_dir)
        with state_store.mutate() as state:
            preview = state.previews.get(preview_id)
            if preview is None:
                return Response(success=False, answer=f"unknown preview '{preview_id}'")
            remaining = tuple(event_id for event_id in preview.event_ids if event_id not in state.processed)
            task_id = hashlib.sha256(f"task|{preview.preview_id}".encode()).hexdigest()[:16]
            task = state.add_task(
                HistoryTask(
                    task_id=task_id,
                    created_at=datetime.now(UTC),
                    selection=preview,
                    state="pending" if remaining else "done",
                    remaining=remaining,
                ),
            )
        return Response(
            answer={
                "task_id": task.task_id,
                "state": task.state,
                "remaining": len(task.remaining),
                "skipped_already_processed": len(preview.event_ids) - len(remaining),
            },
        )

    def _app_config(self) -> Any:
        if self.app_context is None:
            raise RuntimeError(f"job '{self.name}' requires an application context")
        return self.app_context.app_config


class ObserverHistoryStatusJob(BaseJob):
    """Return one task's progress plus the usage attributed to it."""

    async def __call__(self, **body: Any) -> Response:
        task_id = _optional_text(body.get("task_id"))
        if not task_id:
            return Response(success=False, answer="'task_id' is required")
        config = self._app_config()
        state = StateStore.from_workspace(config.workspace_dir, config.metadata_dir).read()
        task = state.tasks.get(task_id)
        if task is None:
            return Response(success=False, answer=f"unknown task '{task_id}'")
        records = tuple(
            record
            for record in UsageLedger.from_workspace(config.workspace_dir, config.metadata_dir).read()
            if record.task_id == task_id
        )
        summary = summarize(records, prices=parse_prices(_pricing(config)))
        return Response(answer={**_task_summary(task), "usage": summary.response()})

    def _app_config(self) -> Any:
        if self.app_context is None:
            raise RuntimeError(f"job '{self.name}' requires an application context")
        return self.app_context.app_config


def _task_summary(task: HistoryTask) -> dict[str, Any]:
    return {
        "task_id": task.task_id,
        "state": task.state,
        "created_at": _iso(task.created_at),
        "selected": len(task.selection.event_ids),
        "remaining": len(task.remaining),
        "processed": task.processed,
        "formed": task.formed,
        "failed": task.failed,
        "skipped": task.skipped,
        "last_error": task.last_error,
        "scope": {
            "project": task.selection.project,
            "sessions": list(task.selection.sessions),
            "since": _iso(task.selection.since),
            "until": _iso(task.selection.until),
        },
    }


def _count_episodes(config: Any) -> int:
    daily = Path(config.workspace_dir) / config.daily_dir
    if not daily.is_dir():
        return 0
    count = 0
    for path in daily.rglob("episode-*.md"):
        header = read_front_matter(path)
        if header.get("kind") == "episode" and header.get("status") == "formed":
            count += 1
    return count


def _job_enabled(config: Any, name: str) -> bool:
    job = (getattr(config, "jobs", None) or {}).get(name)
    return bool(getattr(job, "enabled", False)) if job is not None else False


def _pricing(config: Any) -> Any:
    job = (getattr(config, "jobs", None) or {}).get("observer_formation")
    return getattr(job, "pricing", None) if job is not None else None


def _max_events(config: Any) -> int:
    job = (getattr(config, "jobs", None) or {}).get("observer_formation")
    value = getattr(job, "max_events", 6) if job is not None else 6
    return int(value) if isinstance(value, int) and value > 0 else 6


def _optional_text(value: Any) -> str | None:
    return value if isinstance(value, str) and value.strip() else None


def _optional_time(value: Any) -> datetime | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise TypeError("time filters must be ISO timestamps")
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        raise ValueError("time filters must include a timezone")
    return parsed


def _iso(value: datetime | None) -> str | None:
    return None if value is None else value.astimezone(UTC).isoformat()
