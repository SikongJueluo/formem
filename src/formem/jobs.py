"""ReMe jobs: synchronous evidence intake and asynchronous candidate formation."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from reme.components.job import BackgroundJob, BaseJob
from reme.schema import Response

from .candidate import candidate_relative_path, render_candidate, write_candidate
from .events import EventConflictError, EventStore, InvalidIngestPayload, RawEvent

DEFAULT_POLL_INTERVAL_SECONDS = 1.0


class IngestTurnJob(BaseJob):
    """``POST /ingest_turn``: validate one v1 payload and persist its evidence.

    Returns as soon as the RawEvent is durably stored. Candidate formation is
    a separate background concern, so ``status=accepted`` never implies that
    the turn is already searchable.
    """

    async def __call__(self, **body: Any) -> Response:
        try:
            event = RawEvent.from_request(body)
        except InvalidIngestPayload as error:
            self.logger.warning(f"[{self.name}] rejected ingest payload: {error}")
            return Response(success=False, answer=f"invalid ingest payload: {error}")

        store = self._event_store()
        try:
            created = store.save(event)
        except EventConflictError as error:
            self.logger.warning(f"[{self.name}] rejected conflicting evidence: {error}")
            return Response(success=False, answer=str(error))

        self.logger.info(
            f"[{self.name}] raw event {'stored' if created else 'already stored'} event_id={event.event_id}",
        )
        return Response(answer={"event_id": event.event_id, "status": "accepted"})

    def _event_store(self) -> EventStore:
        config = self._app_config()
        return EventStore.from_workspace(config.workspace_dir, config.metadata_dir)

    def _app_config(self):
        if self.app_context is None:
            raise RuntimeError(f"job '{self.name}' requires an application context")
        return self.app_context.app_config


class EpisodeFormationJob(BackgroundJob):
    """Background loop: form at most one EpisodeCandidate per stored RawEvent.

    Every stored event is retried until its candidate file exists; failures
    leave the evidence intact and are retried by the native supervisor or the
    next poll, including after a service restart.
    """

    def __init__(self, poll_interval: float = DEFAULT_POLL_INTERVAL_SECONDS, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        if poll_interval <= 0:
            raise ValueError("poll_interval must be positive")
        self.poll_interval = poll_interval
        self._reported_invalid: set[Path] = set()

    async def __call__(self, **kwargs: Any) -> Response:
        stop_event = self._stop_event
        if not isinstance(stop_event, asyncio.Event):
            raise TypeError("episode formation requires the asyncio background supervisor")
        formed = 0
        while not stop_event.is_set():
            formed += await self._form_pending()
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=self.poll_interval)
            except TimeoutError:
                continue
        return Response(answer={"formed": formed})

    async def _form_pending(self) -> int:
        """Form every candidate that is still missing; return how many were written."""
        config = self._app_config()
        store = EventStore.from_workspace(config.workspace_dir, config.metadata_dir)
        workspace = Path(config.workspace_dir)
        scan = store.scan()
        for invalid in scan.invalid:
            if invalid.path not in self._reported_invalid:
                self._reported_invalid.add(invalid.path)
                self.logger.error(f"[{self.name}] skipping unreadable raw event {invalid.path}: {invalid.reason}")
        formed = 0
        for event in scan.events:
            target = workspace / candidate_relative_path(event, config.daily_dir)
            if not write_candidate(target, render_candidate(event)):
                continue
            formed += 1
            lag = (datetime.now(UTC) - event.received_at).total_seconds()
            self.logger.info(
                f"[{self.name}] formed candidate path={target} evidence={event.event_id} lag={lag:.3f}s",
            )
        return formed

    def _app_config(self):
        if self.app_context is None:
            raise RuntimeError(f"job '{self.name}' requires an application context")
        return self.app_context.app_config
