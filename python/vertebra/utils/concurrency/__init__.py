"""Unified asyncio event-loop discovery, thread-pool bridging, portals, and structured concurrency."""

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.utils.concurrency._loops import (
        LOOP_BACKEND_CHOICES,
        LoopBackend,
        LoopBackendSpec,
        create_event_loop,
        create_runner,
        register_loop_backend,
        resolve_loop_backend,
        run_async,
        running_loop_or_none,
        should_start_eagerly,
        unregister_loop_backend,
    )
    from vertebra.utils.concurrency._pool import (
        AsyncLoopShardedResource,
        CapacityLimiter,
        SyncLoopShardedResource,
        SyncPool,
        async_,
        is_free_threaded,
        run_,
        run_sync,
    )
    from vertebra.utils.concurrency._portal import (
        Portal,
        PortalProvider,
    )
    from vertebra.utils.concurrency._tasks import (
        BrokenResourceError,
        CancelScope,
        ChannelStatistics,
        ClosedResourceError,
        EndOfStream,
        MemoryReceiveStream,
        MemorySendStream,
        MoveOnScope,
        TaskGroup,
        WouldBlock,
        checkpoint,
        create_memory_channel,
        current_task_id,
        fail_after,
        move_on_after,
        shield_cleanup,
    )

__all__ = (
    "LOOP_BACKEND_CHOICES",
    "AsyncLoopShardedResource",
    "BrokenResourceError",
    "CancelScope",
    "CapacityLimiter",
    "ChannelStatistics",
    "ClosedResourceError",
    "EndOfStream",
    "LoopBackend",
    "LoopBackendSpec",
    "MemoryReceiveStream",
    "MemorySendStream",
    "MoveOnScope",
    "Portal",
    "PortalProvider",
    "SyncLoopShardedResource",
    "SyncPool",
    "TaskGroup",
    "WouldBlock",
    "async_",
    "checkpoint",
    "create_event_loop",
    "create_memory_channel",
    "create_runner",
    "current_task_id",
    "fail_after",
    "is_free_threaded",
    "move_on_after",
    "register_loop_backend",
    "resolve_loop_backend",
    "run_",
    "run_async",
    "run_sync",
    "running_loop_or_none",
    "shield_cleanup",
    "should_start_eagerly",
    "unregister_loop_backend",
)

_LOOP_EXPORTS = (
    "LOOP_BACKEND_CHOICES",
    "LoopBackend",
    "LoopBackendSpec",
    "create_event_loop",
    "create_runner",
    "register_loop_backend",
    "resolve_loop_backend",
    "run_async",
    "running_loop_or_none",
    "should_start_eagerly",
    "unregister_loop_backend",
)
_POOL_EXPORTS = (
    "AsyncLoopShardedResource",
    "CapacityLimiter",
    "SyncLoopShardedResource",
    "SyncPool",
    "async_",
    "is_free_threaded",
    "run_",
    "run_sync",
)
_PORTAL_EXPORTS = ("Portal", "PortalProvider")
_TASK_EXPORTS = (
    "BrokenResourceError",
    "CancelScope",
    "ChannelStatistics",
    "ClosedResourceError",
    "EndOfStream",
    "MemoryReceiveStream",
    "MemorySendStream",
    "MoveOnScope",
    "TaskGroup",
    "WouldBlock",
    "checkpoint",
    "create_memory_channel",
    "current_task_id",
    "fail_after",
    "move_on_after",
    "shield_cleanup",
)

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    **{symbol: ("vertebra.utils.concurrency._loops", symbol) for symbol in _LOOP_EXPORTS},
    **{symbol: ("vertebra.utils.concurrency._pool", symbol) for symbol in _POOL_EXPORTS},
    **{symbol: ("vertebra.utils.concurrency._portal", symbol) for symbol in _PORTAL_EXPORTS},
    **{symbol: ("vertebra.utils.concurrency._tasks", symbol) for symbol in _TASK_EXPORTS},
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _LAZY_EXPORTS)
