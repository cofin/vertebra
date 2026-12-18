"""Unit tests for the ``vtb queues`` CLI group and native ``Vertebra`` lifespan/DI in worker execution."""

import asyncio
import json
import sys
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest
from click.testing import CliRunner

from vertebra import Vertebra
from vertebra.cli import cli
from vertebra.cli.queues import queues
from vertebra.cli.workers import execute_worker_cli
from vertebra.framework.di import Provider, TypeDependency
from vertebra.framework.queues import (
    QueueBackendSettings,
    QueueConfig,
    QueuePlugin,
    QueueService,
    TaskRetryPolicy,
    task,
)
from vertebra.server.lanes import WorkerRunner


class _WorkerBannerService:
    """App-scoped DI dependency injected into worker tasks."""

    def __init__(self, label: str) -> None:
        self.label = label


def _register_module_app(
    monkeypatch: pytest.MonkeyPatch,
    module_name: str,
    app_obj: Any,
    *,
    attr: str = "app",
) -> str:
    mod = ModuleType(module_name)
    setattr(mod, attr, app_obj)
    monkeypatch.setitem(sys.modules, module_name, mod)
    return f"{module_name}:{attr}"


@pytest.mark.parametrize("removed_cmd", ["dlq", "replay-dlq"])
def test_vtb_queues_removed_dlq_commands(removed_cmd: str) -> None:
    """Verify ``dlq`` and ``replay-dlq`` were folded into ``list --dlq`` and ``retry --dlq``."""
    assert removed_cmd not in queues.commands
    runner = CliRunner()
    res = runner.invoke(cli, ["queues", removed_cmd, "--help"])
    assert res.exit_code != 0


def test_vtb_queues_cli_status_list_inspect_cancel_retry_dlq_replay_and_purge(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify all ``vtb queues`` management commands end-to-end and close QueueService after each command."""
    db_file = tmp_path / "cli_queues.db"
    queue_cfg = QueueConfig(backend=QueueBackendSettings(kind="sqlite", dsn=f"sqlite:///{db_file}"))
    close_calls = 0

    @task(lane="io", queue="emails", retry_policy=TaskRetryPolicy(max_retries=1, initial_backoff_seconds=0.0))
    async def send_mail(recipient: str) -> str:
        if recipient == "bad@example.com":
            msg = "smtp rejected"
            raise RuntimeError(msg)
        return f"sent:{recipient}"

    class _TrackingQueueService(QueueService):
        async def close(self) -> None:
            nonlocal close_calls
            close_calls += 1
            await super().close()

    def _build_service() -> QueueService:
        svc = _TrackingQueueService(queue_cfg)
        svc.register(send_mail)
        return svc

    def _create_app() -> Vertebra:
        return Vertebra(plugins=[QueuePlugin(queue_service=_build_service(), auto_register_tasks=False)])

    app_spec = _register_module_app(monkeypatch, "_test_vtb_queues_cli_app", _create_app)

    async def _seed() -> tuple[str, str, str]:
        seed_service = QueueService(queue_cfg)
        seed_service.register(send_mail)
        try:
            e_ok = await seed_service.enqueue("send_mail", "ok@example.com")
            e_fail = await seed_service.enqueue("send_mail", "bad@example.com")
            e_cancel = await seed_service.enqueue("send_mail", "later@example.com")
            assert await seed_service.run_next() == "sent:ok@example.com"
            with pytest.raises(RuntimeError, match="smtp rejected"):
                await seed_service.run_next()
            return e_ok.task_id, e_fail.task_id, e_cancel.task_id
        finally:
            await seed_service.close()

    ok_id, fail_id, cancel_id = asyncio.run(_seed())
    runner = CliRunner()

    status_res = runner.invoke(cli, ["--app", app_spec, "queues", "status", "--json"])
    assert status_res.exit_code == 0, status_res.output
    status_data = json.loads(status_res.output)
    assert status_data["completed"] == 1
    assert status_data["dead_letter"] == 1
    assert status_data["ready"] == 1
    assert status_data["dlq"] == 1
    assert status_data["total"] == 3
    assert close_calls == 1

    list_res = runner.invoke(cli, ["queues", "list", "--app", app_spec, "--status", "completed", "--json"])
    assert list_res.exit_code == 0, list_res.output
    list_data = json.loads(list_res.output)
    assert list_data["total"] == 1
    assert list_data["items"][0]["task_id"] == ok_id
    assert close_calls == 2

    inspect_res = runner.invoke(cli, ["queues", "inspect", ok_id, "--app", app_spec, "--events", "--json"])
    assert inspect_res.exit_code == 0, inspect_res.output
    inspect_data = json.loads(inspect_res.output)
    assert inspect_data["task"]["status"] == "completed"
    assert inspect_data["result"]["result"] == "sent:ok@example.com"
    assert len(inspect_data["events"]) >= 2
    assert close_calls == 3

    cancel_res = runner.invoke(cli, ["queues", "cancel", cancel_id, "--app", app_spec, "--json"])
    assert cancel_res.exit_code == 0, cancel_res.output
    assert json.loads(cancel_res.output) == {"task_id": cancel_id, "cancelled": True}
    assert close_calls == 4

    retry_res = runner.invoke(cli, ["queues", "retry", cancel_id, "--app", app_spec, "--json"])
    assert retry_res.exit_code == 0, retry_res.output
    assert json.loads(retry_res.output)["task_id"] == cancel_id
    assert close_calls == 5

    dlq_conflict = runner.invoke(
        cli,
        ["queues", "list", "--dlq", "--status", "completed", "--app", app_spec],
    )
    assert dlq_conflict.exit_code != 0
    assert "--status cannot be combined with --dlq" in dlq_conflict.output
    assert close_calls == 5

    dlq_res = runner.invoke(cli, ["queues", "list", "--dlq", "--app", app_spec, "--json"])
    assert dlq_res.exit_code == 0, dlq_res.output
    dlq_items = json.loads(dlq_res.output)
    assert len(dlq_items) == 1
    dlq_id = dlq_items[0]["dlq_id"]
    assert dlq_items[0]["envelope"]["task_id"] == fail_id
    assert close_calls == 6

    replay_res = runner.invoke(cli, ["queues", "retry", dlq_id, "--dlq", "--app", app_spec, "--json"])
    assert replay_res.exit_code == 0, replay_res.output
    assert json.loads(replay_res.output)["task_id"] == fail_id
    assert close_calls == 7

    purge_res = runner.invoke(cli, ["queues", "purge", "--app", app_spec, "--older-than", "0", "--json"])
    assert purge_res.exit_code == 0, purge_res.output
    assert json.loads(purge_res.output)["purged"] == 1
    assert close_calls == 8

    missing_res = runner.invoke(cli, ["queues", "inspect", "nonexistent-task", "--app", app_spec])
    assert missing_res.exit_code != 0
    assert close_calls == 9


def test_vtb_workers_run_enters_native_vertebra_lifespan_and_forwards_di(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``execute_worker_cli`` runs native ``Vertebra`` startup/shutdown hooks and forwards DI."""
    lifecycle: list[str] = []
    processed: list[str] = []

    async def on_startup() -> None:
        lifecycle.append("startup")

    async def on_shutdown() -> None:
        lifecycle.append("shutdown")

    @task(lane="io")
    async def banner_job(user: str, svc: TypeDependency[_WorkerBannerService]) -> str:
        rendered = f"{svc.label}:{user}"
        processed.append(rendered)
        return rendered

    plugin = QueuePlugin(
        QueueConfig(backend_url="memory://"),
        tasks=[banner_job],
        auto_register_tasks=False,
        run_app_lifespan=True,
    )
    app = Vertebra(
        dependencies={
            _WorkerBannerService: Provider.value(
                _WorkerBannerService("worker-di"),
                key=_WorkerBannerService,
                scope="app",
            )
        },
        on_startup=[on_startup],
        on_shutdown=[on_shutdown],
        plugins=[plugin],
    )
    asyncio.run(plugin.service.enqueue("banner_job", "alice"))
    app_spec = _register_module_app(monkeypatch, "_test_vtb_workers_lifespan_app", app)

    async def _run_one_batch(self: WorkerRunner, **_kwargs: Any) -> None:
        assert self.di_registry is app.dependency_registry
        assert self.app_di_context is app.dependency_context
        assert lifecycle == ["startup"]
        await self.process_once()

    monkeypatch.setattr(WorkerRunner, "run", _run_one_batch)

    exit_code = execute_worker_cli(
        app_spec,
        queues="io",
        concurrency="2",
        run_until_stopped=True,
    )
    assert exit_code == 0
    assert processed == ["worker-di:alice"]
    assert lifecycle == ["startup", "shutdown"]


def test_vtb_workers_run_respects_run_app_lifespan_false(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``QueuePlugin(run_app_lifespan=False)`` skips native ``Vertebra`` startup/shutdown in workers."""
    lifecycle: list[str] = []

    async def on_startup() -> None:
        lifecycle.append("startup")

    async def on_shutdown() -> None:
        lifecycle.append("shutdown")

    plugin = QueuePlugin(
        QueueConfig(backend_url="memory://"),
        auto_register_tasks=False,
        run_app_lifespan=False,
    )
    app = Vertebra(
        on_startup=[on_startup],
        on_shutdown=[on_shutdown],
        plugins=[plugin],
    )
    app_spec = _register_module_app(monkeypatch, "_test_vtb_workers_no_lifespan_app", app)

    exit_code = execute_worker_cli(
        app_spec,
        queues="io",
        concurrency="1",
        run_until_stopped=False,
    )
    assert exit_code == 0
    assert lifecycle == []
