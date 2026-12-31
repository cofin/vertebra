"""Shared native asyncio helpers for Vertebra's test suite."""

import asyncio
from typing import NoReturn

__all__ = (
    "sleep_forever",
    "wait_all_tasks_blocked",
)


async def sleep_forever() -> NoReturn:
    """Suspend the current task indefinitely until cancelled."""
    await asyncio.Event().wait()
    msg = "sleep_forever() returned unexpectedly"
    raise AssertionError(msg)


async def wait_all_tasks_blocked(*, max_yields: int = 10_000) -> None:
    """Yield until every other task on the running loop is blocked awaiting a future."""
    await asyncio.sleep(0)
    current = asyncio.current_task()
    for _ in range(max_yields):
        for task in asyncio.all_tasks():
            if task is current or task.done():
                continue
            waiter = getattr(task, "_fut_waiter", None)
            if waiter is None or waiter.done():
                await asyncio.sleep(0)
                break
        else:
            return
