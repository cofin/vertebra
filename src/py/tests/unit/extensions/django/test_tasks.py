"""Unit tests for the Django Vertebra TaskBackend and vertebra_worker command."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any, cast

import django
import pytest
from django.conf import settings
from django.core.management import call_command
from django.core.management.base import BaseCommand
from django.tasks import TaskResultStatus, task, task_backends

from vertebra.extensions.django import TaskBackend
from vertebra.extensions.django.management.commands.vertebra_worker import Command as VertebraWorkerCommand
from vertebra.framework.di import DIContext, DIRegistry, NamedDependency, Provider

if not settings.configured:
    settings.configure(
        INSTALLED_APPS=[
            "vertebra.extensions.django",
        ],
        TASKS={
            "default": {
                "BACKEND": "vertebra.extensions.django.tasks.TaskBackend",
            }
        },
    )
    django.setup()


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
    di_registry = DIRegistry([Provider.value(MultiplierService(), key="service")])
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


@pytest.mark.anyio
@pytest.mark.parametrize("provide_app_context", [False, True])
async def test_django_task_backend_di_options_and_arun_next(provide_app_context: bool) -> None:
    """TaskBackend forwards di_registry and app_di_context options to QueueService and resolves task DI."""
    registry = DIRegistry([Provider.value(MultiplierService(), key="service")])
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
            di_registry=DIRegistry(),
        )
    )
    assert burst_backend.get_result(res_target.id).status == TaskResultStatus.SUCCESSFUL
    assert burst_backend.get_result(res_target.id).return_value == "done:mail-1"
    assert burst_backend.get_result(res_other.id).status == TaskResultStatus.READY
