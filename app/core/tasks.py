"""Tâches de fond : référence gardée (sinon le GC peut les tuer) et échec loggé."""

from __future__ import annotations

import asyncio
from collections.abc import Coroutine
from typing import Any

from app.logging_config import get_logger

log = get_logger(__name__)

_running: set[asyncio.Task] = set()


def spawn(coro: Coroutine[Any, Any, Any], name: str) -> asyncio.Task:
    """Lance `coro` sans l'attendre. Une exception est loggée, jamais perdue."""
    task = asyncio.create_task(coro, name=name)
    _running.add(task)
    task.add_done_callback(_finished)
    return task


def _finished(task: asyncio.Task) -> None:
    _running.discard(task)
    if not task.cancelled() and (exc := task.exception()):
        log.error("background task %s failed: %r", task.get_name(), exc, exc_info=exc)
