"""Shared fixtures for the formem test suite."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import pytest
from reme.components.application_context import ApplicationContext


@pytest.fixture
def app_context(tmp_path: Path) -> ApplicationContext:
    """A ReMe application context rooted in an empty temporary workspace."""
    return ApplicationContext(
        workspace_dir=str(tmp_path),
        metadata_dir="metadata",
        daily_dir="daily",
    )


@pytest.fixture
def ingest_payload() -> Callable[..., dict[str, Any]]:
    """Build one valid DSH v1 /ingest_turn request body."""

    def build(**overrides: Any) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "v": 1,
            "session_id": "session-1",
            "turn": 7,
            "cwd": "/work/project",
            "messages": [
                {"role": "user", "text": "label alpha: 把构建脚本迁到 just"},
                {"role": "assistant", "text": "token beta: 迁移完成，入口在 justfile"},
            ],
        }
        payload.update(overrides)
        return payload

    return build


@pytest.fixture
def wait_until() -> Callable[..., Awaitable[None]]:
    """Poll a predicate from async tests until it is true."""

    async def _wait(predicate: Callable[[], bool], *, timeout: float = 5.0) -> None:
        deadline = asyncio.get_running_loop().time() + timeout
        while not predicate():
            if asyncio.get_running_loop().time() > deadline:
                raise AssertionError("condition was not met before the timeout")
            await asyncio.sleep(0.02)

    return _wait
