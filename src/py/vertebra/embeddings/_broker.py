"""Single-instance EmbeddingBroker with token-budgeted length-sorted batching and 3.14t/3.15t subprocess quarantine."""

import asyncio
import contextlib
import logging
import os
import sys
import threading
import uuid
import weakref
from collections import deque
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any, cast

import msgspec

from vertebra._vertebra import VectorBatchView, VectorView
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.concurrency import is_free_threaded
from vertebra.utils.module_loader import ensure_module, import_optional
from vertebra.utils.serializers import decode_json, encode_json

__all__ = (
    "BackendFactory",
    "BackendInferenceCallable",
    "EmbeddingBroker",
    "EmbeddingBrokerConfig",
)

BackendInferenceCallable = Callable[[list[str], int], list[list[float]]]
_logger = logging.getLogger(__name__)


class EmbeddingBrokerConfig(msgspec.Struct, frozen=True, gc=False):
    """Configuration for the `EmbeddingBroker` micro-batcher and subprocess quarantine."""

    max_batch_requests: int = 64
    max_batch_tokens: int = 16_384
    max_pending_requests: int = 1024
    coalesce_window_ms: float = 1.0
    bulk_chunk_size: int = 128
    isolate_gil_subprocess: bool = True
    outlier_length_ratio: float = 4.0


class BackendFactory(msgspec.Struct, frozen=True, kw_only=True):
    """Importable factory that builds an embedding inference callable.

    The quarantined sidecar receives this value over its JSON pipe and imports ``target`` itself,
    so the factory must be importable in a fresh interpreter.
    """

    target: str
    """``"package.module:qualname"`` of a callable returning a ``BackendInferenceCallable``."""
    options: dict[str, Any] = msgspec.field(default_factory=dict)
    """Keyword arguments passed to the target callable."""

    def build(self) -> BackendInferenceCallable:
        """Import ``target`` and call it with ``options``.

        Raises:
            ImproperConfigurationError: When ``target`` is not ``module:qualname``.
            MissingDependencyError: When the target module cannot be imported.
        """
        module_name, _, qualname = self.target.partition(":")
        if not module_name or not qualname:
            msg = f"BackendFactory target must be 'module:qualname', got {self.target!r}"
            raise ImproperConfigurationError(msg)
        resolved: Any = ensure_module(module_name)
        for attr in qualname.split("."):
            resolved = getattr(resolved, attr)
        return cast("BackendInferenceCallable", resolved(**self.options))


class EmbeddingBroker:
    """Single-instance embedding broker coordinating token-budgeted, length-sorted micro-batches."""

    def __init__(
        self,
        backend_fn: BackendInferenceCallable | None = None,
        *,
        dimensions: int = 768,
        config: EmbeddingBrokerConfig | None = None,
        backend_factory: BackendFactory | None = None,
    ) -> None:
        """Initialize the embedding broker with a backend callable or factory, dimensions, and batching config.

        Args:
            backend_fn: In-process inference callable ``(texts, dimensions) -> rows``.
            dimensions: Output embedding dimensionality.
            config: Micro-batching and subprocess quarantine settings.
            backend_factory: Importable factory used to build the backend in-process or in the sidecar.

        Raises:
            ImproperConfigurationError: When neither ``backend_fn`` nor ``backend_factory`` is provided.
        """
        if backend_fn is None and backend_factory is None:
            msg = "EmbeddingBroker requires backend_fn or backend_factory"
            raise ImproperConfigurationError(msg)
        self._has_custom_backend = backend_fn is not None
        self._backend_fn: BackendInferenceCallable | None = backend_fn
        self._backend_factory = backend_factory
        self._dimensions = dimensions
        self._config = config or EmbeddingBrokerConfig()
        self._loop_states: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, _BrokerLoopState] = (
            weakref.WeakKeyDictionary()
        )
        self._loop_states_lock = threading.Lock()
        self._reap_tasks: set[asyncio.Task[None]] = set()

    @property
    def dimensions(self) -> int:
        """Return the broker's output vector dimensionality."""
        return self._dimensions

    @property
    def config(self) -> EmbeddingBrokerConfig:
        """Return the broker's `EmbeddingBrokerConfig`."""
        return self._config

    @property
    def backend_factory(self) -> BackendFactory | None:
        """Return the factory used for in-process and sidecar inference."""
        return self._backend_factory

    def should_quarantine_subprocess(self) -> bool:
        """Return True when running on free-threaded 3.14t/3.15t with subprocess GIL quarantine enabled."""
        return self._config.isolate_gil_subprocess and is_free_threaded() and not self._has_custom_backend

    async def submit_single(self, text: str) -> VectorView:
        """Submit a singular query/document for token-budgeted, length-sorted micro-batching."""
        if self.should_quarantine_subprocess():
            batch = await self.submit_batch_in_subprocess([text])
            return batch[0]

        loop = asyncio.get_running_loop()
        state = self._state_for_loop(loop)
        if len(state.pending) >= self._config.max_pending_requests:
            msg = f"EmbeddingBroker pending queue exceeded max_pending_requests ({self._config.max_pending_requests})"
            raise RuntimeError(msg)

        fut: asyncio.Future[VectorView] = loop.create_future()
        est_tokens = max(1, len(text) // 4)
        state.pending.append(
            _QueuedBrokerRequest(
                text=text,
                estimated_tokens=est_tokens,
                future=fut,
            )
        )
        if state.flush_task is None or state.flush_task.done():
            state.wakeup_event = asyncio.Event()
            state.flush_task = loop.create_task(self._flush_loop(loop, state))
        if len(state.pending) >= self._config.max_batch_requests and state.wakeup_event is not None:
            state.wakeup_event.set()
        return await fut

    async def submit_batch(self, texts: Sequence[str]) -> VectorBatchView:
        """Submit a bulk sequence of texts with chunked length-sorting and interactive query preemption."""
        text_list = list(texts)
        if not text_list:
            raise ValueError("texts must not be empty")
        if self.should_quarantine_subprocess():
            return await self.submit_batch_in_subprocess(text_list)

        state = self._state_for_loop()
        chunk_size = max(1, self._config.bulk_chunk_size)
        all_rows: list[list[float]] = [[] for _ in range(len(text_list))]
        for offset in range(0, len(text_list), chunk_size):
            if state.pending:
                await self._drain_pending_once(state)
            await asyncio.sleep(0)
            if state.pending:
                await self._drain_pending_once(state)

            chunk_texts = text_list[offset : offset + chunk_size]
            chunk_rows = await asyncio.to_thread(self._execute_length_sorted_rows, chunk_texts)
            for rel_idx, row in enumerate(chunk_rows):
                all_rows[offset + rel_idx] = row
            await asyncio.sleep(0)
            if state.pending:
                if state.wakeup_event is not None:
                    state.wakeup_event.set()
                await self._drain_pending_once(state)

        return VectorBatchView.from_f32_rows(all_rows, normalize=True)

    async def submit_batch_in_subprocess(self, texts: Sequence[str]) -> VectorBatchView:
        """Execute batch inference in a quarantined subprocess and return a zero-copy SHM `VectorBatchView`.

        Raises:
            ValueError: When ``texts`` is empty.
            ImproperConfigurationError: When no ``backend_factory`` is configured.
            RuntimeError: When the sidecar terminates unexpectedly or reports an error.
        """
        text_list = list(texts)
        if not text_list:
            raise ValueError("texts must not be empty")
        if self._backend_factory is None:
            msg = "Subprocess inference requires a backend_factory"
            raise ImproperConfigurationError(msg)
        loop = asyncio.get_running_loop()
        state = self._state_for_loop(loop)
        async with state.subprocess_lock:
            proc = await self._ensure_subprocess(state)
            shm_name = f"/vtb-qvec-{os.getpid()}-{uuid.uuid4().hex[:10]}"
            shm_names_to_cleanup = {shm_name}
            req = _SubprocessRpcRequest(
                shm_name=shm_name,
                texts=text_list,
                dimensions=self._dimensions,
                factory=self._backend_factory,
            )
            reap_scheduled = False
            try:
                if proc.stdin is None or proc.stdout is None:
                    await self._reset_subprocess(state)
                    raise RuntimeError("Quarantined embedding subprocess stdio pipes are unavailable")
                payload_line = encode_json(req) + "\n"
                try:
                    proc.stdin.write(payload_line.encode("utf-8"))
                    await proc.stdin.drain()
                    raw_line = await proc.stdout.readline()
                except Exception:
                    await self._reset_subprocess(state)
                    raise
                except BaseException:
                    state.subprocess = None
                    self._terminate_process_nowait(proc)
                    reap_scheduled = self._schedule_reap_and_cleanup(loop, proc, list(shm_names_to_cleanup))
                    raise
                if not raw_line:
                    await self._reset_subprocess(state)
                    raise RuntimeError("Quarantined embedding subprocess terminated unexpectedly")
                try:
                    resp = decode_json(raw_line, type=_SubprocessRpcResponse)
                except Exception:
                    await self._reset_subprocess(state)
                    raise
                except BaseException:
                    state.subprocess = None
                    self._terminate_process_nowait(proc)
                    reap_scheduled = self._schedule_reap_and_cleanup(loop, proc, list(shm_names_to_cleanup))
                    raise
                if resp.shm_name:
                    shm_names_to_cleanup.add(resp.shm_name)
                if resp.error:
                    raise RuntimeError(f"Quarantined embedding subprocess error: {resp.error}")
                return VectorBatchView.open_shm(resp.shm_name)
            finally:
                if not reap_scheduled:
                    for segment_name in shm_names_to_cleanup:
                        _unlink_shm_segment(segment_name)

    async def close(self) -> None:
        """Terminate the active event loop's sidecar subprocess and prune closed foreign loops.

        Closed foreign loops are pruned eagerly here and on subsequent ``_state_for_loop`` lookups.
        """
        loop = asyncio.get_running_loop()
        with self._loop_states_lock:
            closed_loops = [
                existing for existing in list(self._loop_states) if existing.is_closed() and existing is not loop
            ]
            for closed_loop in closed_loops:
                closed_state = self._loop_states.pop(closed_loop, None)
                if closed_state is not None:
                    closed_state.closed = True
                    if closed_state.wakeup_event is not None:
                        closed_state.wakeup_event.set()
                    self._terminate_process_nowait(closed_state.subprocess)
            state = self._loop_states.pop(loop, None)
        if state is not None:
            state.closed = True
            if state.wakeup_event is not None:
                state.wakeup_event.set()
            flush_task = state.flush_task
            if flush_task is not None and not flush_task.done():
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await flush_task
            while state.pending:
                item = state.pending.popleft()
                if not item.future.done():
                    item.future.cancel()
            async with state.subprocess_lock:
                proc = state.subprocess
                if proc is not None:
                    if proc.stdin is not None:
                        with contextlib.suppress(Exception):
                            proc.stdin.close()
                    try:
                        await asyncio.wait_for(proc.wait(), timeout=3.0)
                    except TimeoutError:
                        with contextlib.suppress(ProcessLookupError, OSError):
                            proc.kill()
                        with contextlib.suppress(Exception):
                            await proc.wait()
                    state.subprocess = None
        loop_reap_tasks = [task for task in list(self._reap_tasks) if task.get_loop() is loop]
        if loop_reap_tasks:
            await asyncio.gather(*loop_reap_tasks, return_exceptions=True)

    @staticmethod
    def _terminate_process_nowait(proc: asyncio.subprocess.Process | None) -> None:
        """Close stdin and kill a sidecar subprocess without awaiting inside cancelled or foreign-loop paths."""
        if proc is None:
            return
        if proc.stdin is not None:
            with contextlib.suppress(Exception):
                proc.stdin.close()
        if proc.returncode is None:
            with contextlib.suppress(ProcessLookupError, OSError):
                proc.kill()

    @staticmethod
    def _terminate_state_ref(state_ref: "weakref.ref[_BrokerLoopState]") -> None:
        """Best-effort finalizer terminating any sidecar held by a garbage-collected loop state."""
        state = state_ref()
        if state is not None:
            EmbeddingBroker._terminate_process_nowait(state.subprocess)
            state.subprocess = None

    def _schedule_reap_and_cleanup(
        self,
        loop: asyncio.AbstractEventLoop,
        proc: asyncio.subprocess.Process,
        shm_names: list[str],
    ) -> bool:
        """Schedule background process reaping and post-exit POSIX shared-memory cleanup on an open event loop."""
        if loop.is_closed():
            return False

        async def _reap() -> None:
            try:
                if proc.returncode is None:
                    with contextlib.suppress(Exception):
                        await asyncio.wait_for(proc.wait(), timeout=5.0)
            finally:
                for segment_name in shm_names:
                    _unlink_shm_segment(segment_name)

        task = loop.create_task(_reap())
        self._reap_tasks.add(task)
        task.add_done_callback(self._reap_tasks.discard)
        return True

    def _state_for_loop(self, loop: asyncio.AbstractEventLoop | None = None) -> "_BrokerLoopState":
        """Return or create the per-event-loop state bucket while pruning closed loops."""
        target_loop = loop or asyncio.get_running_loop()
        with self._loop_states_lock:
            closed_loops = [
                existing for existing in list(self._loop_states) if existing.is_closed() and existing is not target_loop
            ]
            for closed_loop in closed_loops:
                closed_state = self._loop_states.pop(closed_loop, None)
                if closed_state is not None:
                    closed_state.closed = True
                    if closed_state.wakeup_event is not None:
                        closed_state.wakeup_event.set()
                    self._terminate_process_nowait(closed_state.subprocess)
            state = self._loop_states.get(target_loop)
            if state is None:
                state = _BrokerLoopState(
                    pending=deque(),
                    subprocess_lock=asyncio.Lock(),
                )
                self._loop_states[target_loop] = state
                weakref.finalize(target_loop, self._terminate_state_ref, weakref.ref(state))
            return state

    async def _reset_subprocess(self, state: "_BrokerLoopState") -> None:
        """Terminate and clear a broken or exited sidecar subprocess for the active loop."""
        proc = state.subprocess
        state.subprocess = None
        if proc is None:
            return
        if proc.stdin is not None:
            with contextlib.suppress(Exception):
                proc.stdin.close()
        if proc.returncode is None:
            with contextlib.suppress(ProcessLookupError, OSError):
                proc.kill()
            with contextlib.suppress(Exception):
                await proc.wait()

    async def _flush_loop(self, loop: asyncio.AbstractEventLoop, state: "_BrokerLoopState") -> None:
        """Wait for the coalesce window and drain pending singular requests on the owning loop."""
        try:
            wakeup = state.wakeup_event
            if wakeup is None:
                wakeup = asyncio.Event()
                state.wakeup_event = wakeup
            if self._config.coalesce_window_ms > 0.0 and not state.closed:
                wakeup.clear()
                if len(state.pending) < self._config.max_batch_requests:
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(
                            wakeup.wait(),
                            timeout=self._config.coalesce_window_ms / 1000.0,
                        )
            if state.closed:
                while state.pending:
                    item = state.pending.popleft()
                    if not item.future.done():
                        item.future.cancel()
                return
            while state.pending and not state.closed:
                await self._drain_pending_once(state)
        except asyncio.CancelledError:
            while state.pending:
                item = state.pending.popleft()
                if not item.future.done():
                    item.future.cancel()
            raise
        finally:
            if state.pending and not state.closed and not loop.is_closed():
                state.flush_task = loop.create_task(self._flush_loop(loop, state))
            elif state.flush_task is asyncio.current_task():
                state.flush_task = None
                state.wakeup_event = None

    async def _drain_pending_once(self, state: "_BrokerLoopState") -> None:
        """Drain one token-budgeted batch of singular requests and resolve their futures."""
        if not state.pending:
            return
        batch_items: list[_QueuedBrokerRequest] = []
        token_sum = 0
        while state.pending and len(batch_items) < self._config.max_batch_requests:
            nxt = state.pending[0]
            if batch_items and token_sum + nxt.estimated_tokens > self._config.max_batch_tokens:
                break
            token_sum += nxt.estimated_tokens
            batch_items.append(state.pending.popleft())

        try:
            rows = await asyncio.to_thread(
                self._execute_length_sorted_rows,
                [item.text for item in batch_items],
            )
            batch_view = VectorBatchView.from_f32_rows(rows, normalize=True)
            for idx, item in enumerate(batch_items):
                if not item.future.done():
                    item.future.set_result(batch_view[idx])
        except Exception as exc:
            _logger.debug("Embedding batch execution failed; propagating to futures", exc_info=True)
            for item in batch_items:
                if not item.future.done():
                    item.future.set_exception(exc)

    def _execute_length_sorted_rows(self, texts: list[str]) -> list[list[float]]:
        """Sort texts by token count, split length outliers into sub-batches, and scatter back to caller order."""
        n = len(texts)
        if n == 1:
            return self._resolve_backend()(texts, self._dimensions)

        token_lengths = [max(1, len(t) // 4) for t in texts]
        sorted_indices = sorted(range(n), key=lambda i: token_lengths[i])
        scattered_rows: list[list[float]] = [[] for _ in range(n)]

        sub_indices: list[int] = []
        sub_token_sum = 0
        sub_min_len = 0

        for orig_idx in sorted_indices:
            t_len = token_lengths[orig_idx]
            exceeds_budget = bool(sub_indices and (sub_token_sum + t_len > self._config.max_batch_tokens))
            exceeds_ratio = bool(
                sub_indices and sub_min_len > 0 and (t_len / sub_min_len) > self._config.outlier_length_ratio
            )
            if exceeds_budget or exceeds_ratio:
                self._run_sub_batch(texts, sub_indices, scattered_rows)
                sub_indices = [orig_idx]
                sub_token_sum = t_len
                sub_min_len = t_len
            else:
                if not sub_indices:
                    sub_min_len = t_len
                sub_indices.append(orig_idx)
                sub_token_sum += t_len

        if sub_indices:
            self._run_sub_batch(texts, sub_indices, scattered_rows)

        return scattered_rows

    def _run_sub_batch(
        self,
        all_texts: list[str],
        sub_indices: list[int],
        scattered_rows: list[list[float]],
    ) -> None:
        """Execute backend inference on a length-homogeneous sub-batch and scatter outputs."""
        sub_texts = [all_texts[i] for i in sub_indices]
        sub_outputs = self._resolve_backend()(sub_texts, self._dimensions)
        for out_pos, orig_idx in enumerate(sub_indices):
            scattered_rows[orig_idx] = sub_outputs[out_pos]

    @staticmethod
    def _build_sidecar_env() -> dict[str, str]:
        """Build subprocess environment with deduplicated PYTHONPATH entries."""
        env = dict(os.environ)
        path_entries: list[str] = []
        seen: set[str] = set()
        for raw_entry in env.get("PYTHONPATH", "").split(os.pathsep):
            if raw_entry and raw_entry not in seen:
                seen.add(raw_entry)
                path_entries.append(raw_entry)
        for sys_entry in sys.path:
            resolved_path = Path(sys_entry).resolve() if sys_entry else Path.cwd()
            resolved = str(resolved_path)
            if resolved_path.is_dir() and resolved not in seen:
                seen.add(resolved)
                path_entries.append(resolved)
        if path_entries:
            env["PYTHONPATH"] = os.pathsep.join(path_entries)
        return env

    async def _ensure_subprocess(self, state: "_BrokerLoopState") -> asyncio.subprocess.Process:
        """Spawn the sidecar subprocess worker for ``state`` if not already running."""
        if state.subprocess is not None and state.subprocess.returncode is None:
            return state.subprocess
        env = await asyncio.to_thread(self._build_sidecar_env)
        state.subprocess = await asyncio.create_subprocess_exec(
            sys.executable,
            "-c",
            "from vertebra.embeddings._broker import _run_sidecar_worker_main; _run_sidecar_worker_main()",
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            env=env,
        )
        return state.subprocess

    def _resolve_backend(self) -> BackendInferenceCallable:
        """Return the in-process backend, building it from ``backend_factory`` on first use."""
        if self._backend_fn is None:
            self._backend_fn = cast("BackendFactory", self._backend_factory).build()
        return self._backend_fn


class _QueuedBrokerRequest(msgspec.Struct):
    """Pending singular embedding request queued in `EmbeddingBroker`."""

    text: str
    estimated_tokens: int
    future: asyncio.Future[VectorView]


class _SubprocessRpcRequest(msgspec.Struct, frozen=True):
    """Line-delimited JSON request sent to the quarantined sidecar worker."""

    shm_name: str
    texts: list[str]
    dimensions: int
    factory: BackendFactory


class _SubprocessRpcResponse(msgspec.Struct, frozen=True, gc=False):
    """Line-delimited JSON response returned by the quarantined sidecar worker."""

    shm_name: str
    count: int
    dimensions: int
    error: str | None = None


class _BrokerLoopState(msgspec.Struct, weakref=True):
    """Per-event-loop queue, flush task, lock, and sidecar process state for `EmbeddingBroker`."""

    pending: deque[_QueuedBrokerRequest]
    subprocess_lock: asyncio.Lock
    wakeup_event: asyncio.Event | None = None
    closed: bool = False
    flush_task: asyncio.Task[None] | None = None
    subprocess: asyncio.subprocess.Process | None = None


def _unlink_shm_segment(shm_name: str) -> None:
    """Best-effort `shm_unlink` of a POSIX named embedding slab segment.

    Unlinks by segment name rather than through a `/dev/shm` path so cleanup also works on macOS,
    which keeps POSIX shared memory in a kernel namespace with no filesystem mount. `_posixshmem`
    is imported here rather than at module import because it does not exist on Windows, where
    named mappings vanish with their last handle and there is nothing to unlink.

    Args:
        shm_name: Segment name with or without the leading `/`.
    """
    clean_name = shm_name.lstrip("/")
    if not clean_name:
        return
    posixshmem = import_optional("_posixshmem")
    if posixshmem is None:
        return
    with contextlib.suppress(OSError):
        posixshmem.shm_unlink(f"/{clean_name}")


def _run_sidecar_worker_main() -> None:
    """Entrypoint for the quarantined subprocess worker reading JSON requests and writing SHM VectorSlabs."""
    backends: dict[tuple[str, str], BackendInferenceCallable] = {}
    for raw_line in sys.stdin:
        stripped = raw_line.strip()
        if not stripped:
            continue
        try:
            req = decode_json(stripped.encode("utf-8"), type=_SubprocessRpcRequest)
            cache_key = (req.factory.target, encode_json(req.factory.options))
            backend = backends.get(cache_key)
            if backend is None:
                backend = req.factory.build()
                backends[cache_key] = backend
            rows = backend(req.texts, req.dimensions)
            batch = VectorBatchView.create_shm(req.shm_name, rows, normalize=True)
            resp = _SubprocessRpcResponse(
                shm_name=batch.shm_name or req.shm_name,
                count=batch.count,
                dimensions=batch.dimensions,
                error=None,
            )
        except Exception as exc:
            _logger.debug("Embedding subprocess RPC handler raised exception", exc_info=True)
            resp = _SubprocessRpcResponse(
                shm_name="",
                count=0,
                dimensions=0,
                error=str(exc),
            )
        sys.stdout.write(encode_json(resp) + "\n")
        sys.stdout.flush()


if __name__ == "__main__":
    _run_sidecar_worker_main()
