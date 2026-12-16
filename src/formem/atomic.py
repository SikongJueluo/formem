"""Crash-safe, non-overwriting file publishing."""

from __future__ import annotations

import os
import tempfile
from pathlib import Path


def create_atomic(path: Path, content: str) -> bool:
    """Publish ``content`` at ``path`` unless it already exists.

    The temporary file is fully written and fsynced before ``link(2)`` publishes
    it, so readers never observe a partial file and two writers can never both
    create (or replace) the same path. Returns ``True`` when this call created
    the file, ``False`` when it already existed.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    handle, temporary = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    published = False
    try:
        with os.fdopen(handle, "w", encoding="utf-8") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        try:
            os.link(temporary, path)
        except FileExistsError:
            return False
        published = True
        return True
    finally:
        Path(temporary).unlink(missing_ok=True)
        if published:
            _fsync_directory(path.parent)


def _fsync_directory(directory: Path) -> None:
    """Make the new directory entry durable across a crash."""
    descriptor = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def replace_atomic(path: Path, content: str) -> None:
    """Replace ``path`` with ``content`` atomically, for state that is rewritten in place.

    The reader either sees the previous complete file or the new complete file,
    never a partial write. Unlike :func:`create_atomic` this call is meant for
    single-writer bookkeeping, not for evidence.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    handle, temporary = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(handle, "w", encoding="utf-8") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        Path(temporary).unlink(missing_ok=True)
    _fsync_directory(path.parent)
