"""Unit tests for the Django Vertebra TaskBackend and vertebra_worker command."""

import asyncio
import gc
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast

import pytest
from django.core.management import call_command
from django.core.management.base import BaseCommand
from django.tasks import TaskResultStatus, task, task_backends

import vertebra.extensions.django.tasks as tasks_mod
from tests.unit.extensions.django._isolation import ensure_django_configured
from vertebra.di import DIContext, DIRegistry, NamedDependency, Provider
from vertebra.extensions.django import TaskBackend
from vertebra.extensions.django.management.commands.vertebra_worker import Command as VertebraWorkerCommand
from vertebra.extensions.django.tasks import (
    _ALIAS_REFCOUNTS,
    _SHARED_RESULTS,
    DEFAULT_MAX_ALIASES,
    _TaskRecord,
    clear_shared_results,
)

ensure_django_configured()


class MultiplierService:
    def calc(self, x: int, y: int) -> int:
        return x * y


@task
def compute_sum_task(a: int, b: int) -> int:
    return a + b


_UNSET_MULTIPLIER_SERVICE: MultiplierService = cast("MultiplierService", None)


@task
async def async_mult_task(
    a: int,
    b: int,
    service: NamedDependency[MultiplierService] = _UNSET_MULTIPLIER_SERVICE,
) -> int:
    return service.calc(a, b)


def _module_level_burst_job(tag: str) -> str:
    return f"done:{tag}"


def test_django_tasks_backend_and_worker_command() -> None:
    """Verify Django 6.0+ TaskBackend and vertebra_worker management command."""
    res = compute_sum_task.enqueue(15, 25)
    assert res.status == TaskResultStatus.READY

    call_command("vertebra_worker", "--once")

    updated = compute_sum_task.get_result(res.id)
    assert updated.status == TaskResultStatus.SUCCESSFUL
    assert updated.return_value == 40

    default_backend = cast("TaskBackend", task_backends["default"])
    previous_registry = default_backend._di_registry
    di_registry = DIRegistry("django-worker", [Provider.value(MultiplierService(), key="service")])
    default_backend._di_registry = di_registry
    try:
        res_async = asyncio.run(async_mult_task.aenqueue(6, 7))
        assert res_async.status == TaskResultStatus.READY

        call_command("vertebra_worker", "--once")

        updated_async = async_mult_task.get_result(res_async.id)
        assert updated_async.status == TaskResultStatus.SUCCESSFUL
        assert cast("Any", updated_async.return_value) == 42
    finally:
        default_backend._di_registry = previous_registry


@pytest.mark.parametrize("provide_app_context", [False, True])
async def test_django_task_backend_di_options_and_arun_next(provide_app_context: bool) -> None:
    """TaskBackend forwards di_registry and app_di_context options to QueueService and resolves task DI."""
    registry = DIRegistry("django-backend", [Provider.value(MultiplierService(), key="service")])
    registry.freeze()
    app_ctx = DIContext(registry, "app") if provide_app_context else None
    options: dict[str, Any] = {"di_registry": registry}
    if app_ctx is not None:
        options["app_di_context"] = app_ctx

    backend = TaskBackend(alias=f"di-test-{provide_app_context}", params={"OPTIONS": options})
    assert backend.di_registry is registry
    assert backend.app_di_context is app_ctx
    assert backend.queue_service.di_registry is registry
    assert backend.queue_service.app_di_context is app_ctx

    @backend.task("multiply_di")
    async def multiply_di(x: int, y: int, service: NamedDependency[MultiplierService]) -> int:
        return service.calc(x, y)

    if app_ctx is not None:
        async with app_ctx:
            await backend.aenqueue("multiply_di", 5, 9)
            result = await backend.arun_next()
            assert result == 45
    else:
        await backend.aenqueue("multiply_di", 5, 9)
        result = await backend.arun_next()
        assert result == 45
        await backend.queue_service.close()


def test_django_worker_command_inherits_base_command() -> None:
    """Vertebra worker Command inherits from Django BaseCommand when Django is installed."""
    assert issubclass(VertebraWorkerCommand, BaseCommand)
    cmd = VertebraWorkerCommand()
    assert isinstance(cmd, BaseCommand)


def test_django_task_backend_lru_cap_persistence_and_burst_queue_filtering() -> None:
    """TaskBackend bounds in-memory results with LRU, persists to result_store, and --burst skips mismatched queues."""
    persisted: dict[str, Any] = {}

    class _ResultStore:
        def store_result(self, task_id: str, record: Any) -> None:
            persisted[task_id] = record

        def get_result(self, task_id: str) -> Any:
            return persisted.get(task_id)

    backend = TaskBackend(
        alias="lru-burst-test",
        params={"OPTIONS": {"MAX_RESULTS": 2, "result_store": _ResultStore()}},
    )

    @backend.task("echo")
    def echo(val: str) -> str:
        return val

    r1 = backend.enqueue("echo", "one")
    r2 = backend.enqueue("echo", "two")
    r3 = backend.enqueue("echo", "three")
    assert len(backend._results) == 2
    assert r1.id not in backend._results
    assert backend.get_result(r1.id).id == r1.id
    assert {r2.id, r3.id} <= set(backend._results)

    burst_backend = TaskBackend(alias="burst-filter-test", params={"QUEUES": ["emails", "billing"]})
    burst_backend.task("job")(_module_level_burst_job)

    other_task = SimpleNamespace(
        module_path="job",
        func=_module_level_burst_job,
        queue_name="billing",
        priority=1,
        run_after=None,
        takes_context=False,
    )
    target_task = SimpleNamespace(
        module_path="job",
        func=_module_level_burst_job,
        queue_name="emails",
        priority=9,
        run_after=None,
        takes_context=False,
    )
    res_other = burst_backend.enqueue(other_task, "bill-1")
    res_target = burst_backend.enqueue(target_task, "mail-1")
    assert burst_backend.get_task_priority(res_target.id) == 9
    assert burst_backend.get_task_queue_name(res_target.id) == "emails"

    cmd = VertebraWorkerCommand()
    asyncio.run(
        cmd._run_async(
            backend=burst_backend,
            queues=["emails"],
            explicit_queues=True,
            concurrency=1,
            once=False,
            burst=True,
            di_registry=DIRegistry("django-burst", ()),
        )
    )
    assert burst_backend.get_result(res_target.id).status == TaskResultStatus.SUCCESSFUL
    assert burst_backend.get_result(res_target.id).return_value == "done:mail-1"
    assert burst_backend.get_result(res_other.id).status == TaskResultStatus.READY


@pytest.mark.parametrize("option_key", ["MAX_ALIASES", "max_aliases", None])
def test_django_task_backend_bounds_dynamic_aliases_and_preserves_default(option_key: str | None) -> None:
    """TaskBackend bounds _SHARED_RESULTS alias keys via LRU without dropping active default results."""
    clear_shared_results()
    default_backend = TaskBackend(alias="default")
    default_backend.task("echo")(lambda val: val)
    default_res = default_backend.enqueue("echo", "keep-default")

    limit = 4 if option_key is not None else DEFAULT_MAX_ALIASES
    total = 10 if option_key is not None else DEFAULT_MAX_ALIASES + 5
    options = {option_key: limit} if option_key is not None else {}

    dynamic_backends: list[TaskBackend] = []
    try:
        for idx in range(total):
            backend = TaskBackend(alias=f"dyn-{option_key or 'default-cap'}-{idx}", params={"OPTIONS": options})
            assert backend.max_aliases == limit
            backend.task("echo")(lambda val: val)
            backend.enqueue("echo", f"v-{idx}")
            dynamic_backends.append(backend)

        assert len(_SHARED_RESULTS) <= limit
        assert "default" in _SHARED_RESULTS
        assert default_backend.get_result(default_res.id).id == default_res.id
    finally:
        for backend in dynamic_backends:
            backend.close()
        default_backend.close()
        clear_shared_results()


@pytest.mark.parametrize("cleanup_mode", ["close", "gc"])
def test_django_task_backend_evicts_closed_or_dropped_dynamic_aliases(cleanup_mode: str) -> None:
    """Closing or garbage-collecting the last dynamic TaskBackend evicts its alias while preserving default."""
    clear_shared_results()
    default_backend = TaskBackend(alias="default")
    default_backend.task("echo")(lambda val: val)
    default_res = default_backend.enqueue("echo", "persist-default")
    default_backend.close()
    del default_backend
    gc.collect()
    assert "default" in _SHARED_RESULTS
    assert TaskBackend(alias="default").get_result(default_res.id).id == default_res.id

    primary = TaskBackend(alias="dyn-cleanup-shared")
    secondary = TaskBackend(alias="dyn-cleanup-shared")
    primary.task("echo")(lambda val: val)
    shared_res = primary.enqueue("echo", "shared-val")
    primary.close()
    assert "dyn-cleanup-shared" in _SHARED_RESULTS
    assert secondary.get_result(shared_res.id).id == shared_res.id

    if cleanup_mode == "close":
        secondary.close()
        secondary.close()
    else:
        del primary
        del secondary
        gc.collect()

    assert "dyn-cleanup-shared" not in _SHARED_RESULTS
    assert "dyn-cleanup-shared" not in _ALIAS_REFCOUNTS
    assert "default" in _SHARED_RESULTS

    isolated = TaskBackend(alias="dyn-clear-target")
    isolated.task("echo")(lambda val: val)
    isolated.enqueue("echo", "one")
    assert "dyn-clear-target" in _SHARED_RESULTS
    clear_shared_results("dyn-clear-target")
    assert "dyn-clear-target" not in _SHARED_RESULTS
    isolated.close()
    clear_shared_results()
    assert len(_SHARED_RESULTS) == 0


@pytest.mark.parametrize(
    "operation",
    [
        "task",
        "enqueue",
        "aenqueue",
        "run_next",
        "arun_next",
        "update_task_running",
        "update_task_success",
        "update_task_failed",
        "_store_record",
    ],
)
def test_django_task_backend_rejects_writes_after_close(operation: str) -> None:
    """Calling mutating/write operations after close() raises RuntimeError without recreating alias buckets."""
    clear_shared_results()
    alias = f"dyn-closed-{operation}"
    backend = TaskBackend(alias=alias)
    backend.task("echo")(lambda val: val)
    res = backend.enqueue("echo", "before-close")
    assert alias in _SHARED_RESULTS

    backend.close()
    assert alias not in _SHARED_RESULTS
    assert alias not in _ALIAS_REFCOUNTS

    try:
        with pytest.raises(RuntimeError, match="is closed"):
            if operation == "task":
                backend.task("after-close")
            elif operation == "enqueue":
                backend.enqueue("echo", "after-close")
            elif operation == "aenqueue":
                asyncio.run(backend.aenqueue("echo", "after-close"))
            elif operation == "run_next":
                backend.run_next()
            elif operation == "arun_next":
                asyncio.run(backend.arun_next())
            elif operation == "update_task_running":
                backend.update_task_running(res.id)
            elif operation == "update_task_success":
                backend.update_task_success(res.id, result="late")
            elif operation == "update_task_failed":
                backend.update_task_failed(res.id, error=ValueError("late"), traceback_str="tb")
            else:
                backend._store_record(
                    _TaskRecord(
                        task=compute_sum_task,
                        id="rec-after-close",
                        status=TaskResultStatus.READY,
                        enqueued_at=datetime.now(UTC),
                        backend=alias,
                    )
                )
        assert alias not in _SHARED_RESULTS
        assert alias not in _ALIAS_REFCOUNTS
    finally:
        clear_shared_results()


async def test_django_tasks_cached_module_load_and_shared_sync_bridge(monkeypatch: pytest.MonkeyPatch) -> None:
    """TaskBackend caches _ensure_django_tasks() once and executes run_next() via run_coro_sync inside a loop."""
    monkeypatch.setattr(tasks_mod, "_DJANGO_TASKS_MODULES", None)
    real_ensure = cast("Any", tasks_mod).ensure_module
    ensure_calls: list[str] = []

    def _counting_ensure(name: str, *, package: str | None = None) -> Any:
        ensure_calls.append(name)
        return real_ensure(name, package=package)

    monkeypatch.setattr(tasks_mod, "ensure_module", _counting_ensure)

    first = tasks_mod._ensure_django_tasks()
    second = tasks_mod._ensure_django_tasks()
    assert first is second
    assert len(ensure_calls) == 3

    backend = TaskBackend(alias="bridge_test", params={"OPTIONS": {"BACKEND_URL": "memory://"}})
    try:

        @backend.task("bridge.echo")
        def _echo(val: int) -> int:
            return val * 2

        res = await backend.aenqueue("bridge.echo", 21)
        assert backend.run_next() == 42
        finished = backend.get_result(res.id)
        assert finished.return_value == 42
    finally:
        backend.close()
        clear_shared_results("bridge_test")
