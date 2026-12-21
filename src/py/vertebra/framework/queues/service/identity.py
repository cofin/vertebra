"""Reserve and release task identities across local and durable backends."""

import asyncio
import inspect
import logging
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any, Literal, Protocol, runtime_checkable

import msgspec

from vertebra.framework.di.core import inspect_callable_bindings, unwrap_optional_type
from vertebra.framework.queues.backends.sql import _SqlQueueBackendBase
from vertebra.framework.queues.base import (
    QueueReserveIdentityCapable,
    QueueResetIdentityCapable,
    TaskEnvelope,
    UniqueBy,
    UniqueUntil,
)
from vertebra.framework.queues.events import TaskExecutionContext

if TYPE_CHECKING:
    from vertebra.framework.queues.service.core import QueueService

__all__ = (
    "_ClaimIdCapable",
    "_TaskInspectionMeta",
    "build_payload_signature",
    "check_local_identity_sync",
    "get_task_inspection_meta",
    "record_identity_sync",
    "release_terminal_identity",
    "reserve_identity_async",
    "reserve_identity_sync",
    "reset_backend_identity_async",
    "resolve_existing_owner_async",
    "resolve_existing_owner_sync",
    "rollback_reservation_async",
    "rollback_reservation_sync",
)

_logger = logging.getLogger(__name__)


def check_local_identity_sync(
    service: "QueueService",
    envelope: TaskEnvelope,
    *,
    unique_by: UniqueBy | None,
    unique_until: UniqueUntil,
) -> TaskEnvelope | None:
    """Find a local owner under the requested uniqueness policy."""
    key = envelope.idempotency_key
    if key is None:
        return None
    with service._identity_lock:
        owner = service._forever_identities.get(key)
        if owner is not None or (unique_by is None and unique_until != "forever"):
            return owner
        return service._active_identities.get(key)


def reserve_identity_sync(
    service: "QueueService",
    envelope: TaskEnvelope,
    *,
    unique_by: UniqueBy | None,
    unique_until: UniqueUntil,
) -> tuple[TaskEnvelope | None, bool]:
    """Return the current owner and whether this call acquired a new backend reservation."""
    existing = check_local_identity_sync(service, envelope, unique_by=unique_by, unique_until=unique_until)
    if existing is not None:
        return existing, False
    key = envelope.idempotency_key
    if key is None or (unique_by is None and unique_until != "forever"):
        return None, False
    reserve_sync_fn: Callable[..., Any] | None = getattr(service._backend, "reserve_identity_sync", None)
    if callable(reserve_sync_fn):
        if isinstance(service._backend, _SqlQueueBackendBase):
            acquired = bool(reserve_sync_fn(key, envelope.task_id, task_name=envelope.task_name))
        else:
            acquired = bool(reserve_sync_fn(key, envelope.task_id, ttl_seconds=None))
        if not acquired:
            return resolve_existing_owner_sync(service, key, envelope), False
        return None, True
    reserve_fn: Callable[..., Any] | None = getattr(service._backend, "reserve_identity", None)
    if callable(reserve_fn) and not inspect.iscoroutinefunction(reserve_fn):
        acquired = bool(reserve_fn(key, envelope.task_id, ttl_seconds=None))
        if not acquired:
            return resolve_existing_owner_sync(service, key, envelope), False
        return None, True
    store = getattr(service._backend, "sync_store", None) or getattr(service._backend, "store", None)
    store_reserve: Callable[..., Any] | None = getattr(store, "reserve_identity", None) if store is not None else None
    if callable(store_reserve) and not inspect.iscoroutinefunction(store_reserve):
        existing_res = store_reserve(key, job_id=envelope.task_id, task_name=envelope.task_name, ttl_seconds=None)
        acquired = existing_res is None or existing_res is True
        if not acquired:
            owner_id = getattr(existing_res, "job_id", None)
            if isinstance(owner_id, str) and owner_id:
                return msgspec.structs.replace(envelope, task_id=owner_id), False
            return resolve_existing_owner_sync(service, key, envelope), False
        return None, True
    return None, False


async def reserve_identity_async(
    service: "QueueService",
    envelope: TaskEnvelope,
    *,
    unique_by: UniqueBy | None,
    unique_until: UniqueUntil,
) -> tuple[TaskEnvelope | None, bool]:
    """Return the current owner and whether this call acquired a new backend reservation."""
    existing = check_local_identity_sync(service, envelope, unique_by=unique_by, unique_until=unique_until)
    if existing is not None:
        return existing, False
    key = envelope.idempotency_key
    if key is None or (unique_by is None and unique_until != "forever"):
        return None, False
    backend = service._backend
    try:
        if isinstance(backend, _SqlQueueBackendBase):
            acquired = await backend.reserve_identity(key, envelope.task_id, task_name=envelope.task_name)
        elif isinstance(backend, QueueReserveIdentityCapable):
            acquired = await backend.reserve_identity(key, envelope.task_id, ttl_seconds=None)
        else:
            return None, False
    except asyncio.CancelledError:
        await reset_backend_identity_async(service, key, envelope.task_id)
        raise
    if not acquired:
        return await resolve_existing_owner_async(service, key, envelope), False
    return None, True


def resolve_existing_owner_sync(service: "QueueService", key: str, envelope: TaskEnvelope) -> TaskEnvelope:
    """Use the stored owner ID when another producer holds the reservation."""
    with service._identity_lock:
        cached = service._forever_identities.get(key) or service._active_identities.get(key)
    if cached is not None:
        return cached
    store = getattr(service._backend, "sync_store", None) or getattr(service._backend, "store", None)
    get_res = getattr(store, "get_reservation", None) if store is not None else None
    if callable(get_res) and not inspect.iscoroutinefunction(get_res):
        owner_id = getattr(get_res(key), "job_id", None)
        if isinstance(owner_id, str) and owner_id:
            return msgspec.structs.replace(envelope, task_id=owner_id)
    return envelope


async def resolve_existing_owner_async(service: "QueueService", key: str, envelope: TaskEnvelope) -> TaskEnvelope:
    """Use the stored owner ID when another producer holds the reservation."""
    with service._identity_lock:
        cached = service._forever_identities.get(key) or service._active_identities.get(key)
    if cached is not None:
        return cached
    store = getattr(service._backend, "store", None)
    get_res = getattr(service._backend, "get_reservation", None) or (
        getattr(store, "get_reservation", None) if store is not None else None
    )
    if callable(get_res):
        res = get_res(key)
        if inspect.isawaitable(res):
            res = await res
        owner_id = getattr(res, "job_id", None)
        if isinstance(owner_id, str) and owner_id:
            return msgspec.structs.replace(envelope, task_id=owner_id)
    return envelope


def rollback_reservation_sync(service: "QueueService", key: str, task_id: str) -> None:
    """Release a failed enqueue's reservation only if the task still owns it."""
    try:
        reset = getattr(service._backend, "reset_identity_sync", None)
        if callable(reset):
            reset(key, expected_task_id=task_id)
            return
        release = getattr(service._backend, "release_identity_sync", None)
        if callable(release):
            release(key, owner_id=task_id)
            return
        store = getattr(service._backend, "sync_store", None) or getattr(service._backend, "store", None)
        reset = getattr(store, "reset_identity", None)
        if callable(reset) and not inspect.iscoroutinefunction(reset):
            reset(key, expected_job_id=task_id)
            return
        release = getattr(store, "release_identity", None)
        if callable(release) and not inspect.iscoroutinefunction(release):
            release(key, job_id=task_id)
    except Exception:
        _logger.exception("Failed to roll back identity %r for task %r", key, task_id)


async def rollback_reservation_async(service: "QueueService", key: str, task_id: str) -> None:
    """Release a failed enqueue's reservation only if the task still owns it."""
    await reset_backend_identity_async(service, key, task_id)


def record_identity_sync(
    service: "QueueService",
    envelope: TaskEnvelope,
    *,
    unique_by: UniqueBy | None,
    unique_until: UniqueUntil,
) -> None:
    """Cache the owner and remember when to release its reservation."""
    key = envelope.idempotency_key
    if key is None or (unique_by is None and unique_until != "forever"):
        return
    with service._identity_lock:
        if unique_until == "forever":
            service._forever_identities[key] = envelope
        else:
            service._active_identities[key] = envelope
        service._unique_policies[envelope.task_id] = (key, unique_until)


async def release_terminal_identity(
    service: "QueueService",
    task_id: str,
    *,
    envelope: TaskEnvelope | None = None,
) -> None:
    """Release a completed task's reservation unless its policy keeps the key forever."""
    with service._identity_lock:
        policy = service._unique_policies.pop(task_id, None)
        if policy is not None:
            key, unique_until = policy
        elif envelope is not None and envelope.idempotency_key is not None:
            tdef = service._tasks.get(envelope.task_name)
            unique_until = tdef.unique_until if tdef is not None else "terminal"
            key = envelope.idempotency_key
        else:
            return
        if unique_until == "forever":
            return
        owner = service._active_identities.get(key)
        if owner is not None and owner.task_id == task_id:
            del service._active_identities[key]
    await reset_backend_identity_async(service, key, task_id)


async def reset_backend_identity_async(service: "QueueService", key: str, task_id: str) -> None:
    """Ask the backend to remove the key only if it still belongs to this task."""
    if isinstance(service._backend, QueueResetIdentityCapable):
        try:
            await service._backend.reset_identity(key, expected_task_id=task_id)
        except Exception:
            _logger.exception(
                "Failed to reset terminal identity %r for task %r",
                key,
                task_id,
            )
        return
    release_fn: Callable[..., Any] | None = getattr(service._backend, "release_identity", None)
    if callable(release_fn):
        try:
            await release_fn(key, owner_id=task_id)
        except Exception:
            _logger.exception(
                "Failed to release terminal identity %r for task %r",
                key,
                task_id,
            )


class _TaskInspectionMeta(msgspec.Struct, frozen=True, kw_only=True):
    """Cached DI parameter, payload signature, and callable binding metadata for a task callable."""

    di_params: frozenset[str]
    payload_sig: inspect.Signature
    has_positional_special: bool
    bindings: tuple[Any, ...]
    runtime_context_params: tuple[tuple[str, Literal["envelope", "context"]], ...]
    has_di_or_context: bool


def get_task_inspection_meta(
    service: "QueueService",
    fn: Callable[..., Any],
    di_plugins: Sequence[Any] = (),
) -> _TaskInspectionMeta:
    """Return cached DI parameter, payload signature, and callable binding metadata for ``fn``."""
    cache_key = (fn, tuple(id(plugin) for plugin in di_plugins))
    with service._di_lock:
        cached = service._task_inspection_cache.get(cache_key)
        if isinstance(cached, _TaskInspectionMeta):
            return cached
    bindings = tuple(inspect_callable_bindings(fn, di_plugins=di_plugins))
    di_params_set: set[str] = set()
    runtime_ctx_params: list[tuple[str, Literal["envelope", "context"]]] = []
    for binding in bindings:
        if binding.is_variadic:
            continue
        candidate = unwrap_optional_type(binding.annotation)
        if candidate is TaskEnvelope:
            di_params_set.add(binding.name)
            runtime_ctx_params.append((binding.name, "envelope"))
        elif candidate is TaskExecutionContext or binding.name == "_task_context":
            di_params_set.add(binding.name)
            runtime_ctx_params.append((binding.name, "context"))
        elif binding.marker is not None:
            di_params_set.add(binding.name)
    di_params = frozenset(di_params_set)
    payload_sig = build_payload_signature(fn, di_params)
    has_positional_special = any(
        p.kind in {inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.POSITIONAL_ONLY}
        for p in payload_sig.parameters.values()
    )
    meta = _TaskInspectionMeta(
        di_params=di_params,
        payload_sig=payload_sig,
        has_positional_special=has_positional_special,
        bindings=bindings,
        runtime_context_params=tuple(runtime_ctx_params),
        has_di_or_context=bool(di_params),
    )
    with service._di_lock:
        service._task_inspection_cache[cache_key] = meta
    return meta


def build_payload_signature(fn: Callable[..., Any], di_params: frozenset[str]) -> inspect.Signature:
    """Exclude injected arguments from payload binding and argument-based uniqueness."""
    sig = inspect.signature(fn)
    params = [param for name, param in sig.parameters.items() if name not in di_params]
    return sig.replace(parameters=params)


@runtime_checkable
class _ClaimIdCapable(Protocol):
    """Backend exposing a worker claim identifier."""

    @property
    def claim_id(self) -> str | None: ...
