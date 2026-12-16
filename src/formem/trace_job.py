"""ReMe job: accept one v1 execution-trace delivery and persist it as evidence."""

from __future__ import annotations

from typing import Any

from reme.components.job import BaseJob
from reme.schema import Response

from .trace import InvalidTracePayload, TraceConflictError, TraceRecord, TraceStore


class IngestTraceJob(BaseJob):
    """``POST /ingest_trace``: store one turn's trace, independently of dialogue.

    Returns as soon as the record is durably stored. ``status=accepted`` never
    implies that the turn formed an episode; ``status=duplicate`` means this
    exact delivery was already present and nothing was written.
    """

    async def __call__(self, **body: Any) -> Response:
        try:
            record = TraceRecord.from_request(body)
        except InvalidTracePayload as error:
            self.logger.warning(f"[{self.name}] rejected trace payload: {error}")
            return Response(success=False, answer=f"invalid trace payload: {error}")

        try:
            outcome = self._trace_store().save(record)
        except TraceConflictError as error:
            self.logger.warning(f"[{self.name}] rejected conflicting trace: {error}")
            return Response(success=False, answer=str(error))

        self.logger.info(
            f"[{self.name}] trace {outcome} trace_id={record.trace_id} calls={len(record.calls)}",
        )
        return Response(
            answer={
                "trace_id": record.trace_id,
                "status": "duplicate" if outcome == "duplicate" else "accepted",
                "observation": outcome == "observed",
            },
        )

    def _trace_store(self) -> TraceStore:
        config = self._app_config()
        return TraceStore.from_workspace(config.workspace_dir, config.metadata_dir)

    def _app_config(self):
        if self.app_context is None:
            raise RuntimeError(f"job '{self.name}' requires an application context")
        return self.app_context.app_config
