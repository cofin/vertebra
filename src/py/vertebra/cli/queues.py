"""CLI commands for queue inspection, control, DLQ replay, purging, and worker execution (vtb queues)."""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any

import click
import msgspec

from vertebra.cli.plugin_registry import resolve_cli_app_path
from vertebra.cli.workers import execute_worker_cli
from vertebra.server.lanes import WorkerRunner
from vertebra.utils.module_loader import import_app
from vertebra.utils.serializers import decode_json, format_json

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from vertebra.framework.queues.service import QueueService

__all__ = (
    "queues",
    "queues_cancel",
    "queues_dlq",
    "queues_inspect",
    "queues_list",
    "queues_purge",
    "queues_replay_dlq",
    "queues_retry",
    "queues_run",
    "queues_status",
)


@click.group("queues")
@click.option("--app", "app_path", default=None, help="Application import path in MODULE:ATTR format.")
def queues(app_path: str | None) -> None:
    """Inspect, control, replay, purge, and run background task queues."""
    ctx = click.get_current_context()
    if app_path and isinstance(ctx.obj, dict):
        ctx.obj["queues_app_path"] = app_path


@queues.command("status")
@click.option("--app", "app_path", default=None, help="Application import path in MODULE:ATTR format.")
@click.option("--queue", "queue_name", default=None, help="Optional logical queue filter.")
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit queue statistics as JSON.")
def queues_status(
    app_path: str | None,
    queue_name: str | None,
    as_json: bool,
) -> None:
    """Display queue counts across lifecycle states and dead-letter storage."""
    stats = _run_queue_action(app_path, lambda service: service.get_statistics(queue=queue_name))
    if as_json:
        click.echo(format_json(stats))
        return
    click.echo(
        f"total={stats.total} ready={stats.ready} scheduled={stats.scheduled} "
        f"running={stats.running} completed={stats.completed} failed={stats.failed} "
        f"dead_letter={stats.dead_letter} cancelled={stats.cancelled} expired={stats.expired} dlq={stats.dlq}"
    )


@queues.command("list")
@click.option("--app", "app_path", default=None, help="Application import path in MODULE:ATTR format.")
@click.option("--status", "status_filter", default=None, help="Filter tasks by lifecycle status.")
@click.option("--queue", "queue_name", default=None, help="Filter tasks by logical queue name.")
@click.option("--lane", "lane_name", default=None, help="Filter tasks by execution lane (cpu, io, agent).")
@click.option("--task-name", "task_name", default=None, help="Filter tasks by registered task name.")
@click.option("--key", "key_filter", default=None, help="Filter tasks by idempotency or uniqueness key.")
@click.option("--limit", type=int, default=50, show_default=True, help="Maximum number of tasks to list.")
@click.option("--offset", type=int, default=0, show_default=True, help="Pagination offset.")
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit task listing as JSON.")
def queues_list(
    app_path: str | None,
    status_filter: str | None,
    queue_name: str | None,
    lane_name: str | None,
    task_name: str | None,
    key_filter: str | None,
    limit: int,
    offset: int,
    as_json: bool,
) -> None:
    """List queued, running, and terminal tasks with optional filtering."""
    page = _run_queue_action(
        app_path,
        lambda service: service.list_tasks(
            status=status_filter,
            queue=queue_name,
            lane=lane_name,
            task_name=task_name,
            key=key_filter,
            limit=limit,
            offset=offset,
        ),
    )
    if as_json:
        click.echo(format_json(page))
        return
    if not page.items:
        click.echo("No tasks found.")
        return
    click.echo(f"Tasks ({len(page.items)} of {page.total}):")
    for item in page.items:
        queue_label = item.queue or item.lane
        click.echo(f"  {item.task_id}  {item.task_name}  status={item.status}  lane={item.lane}  queue={queue_label}")


@queues.command("inspect")
@click.argument("task_id")
@click.option("--app", "app_path", default=None, help="Application import path in MODULE:ATTR format.")
@click.option("--events", "include_events", is_flag=True, default=False, help="Include recorded lifecycle events.")
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit task details as JSON.")
def queues_inspect(
    task_id: str,
    app_path: str | None,
    include_events: bool,
    as_json: bool,
) -> None:
    """Inspect a single task record, its result, and optional lifecycle events."""

    async def _fetch(service: QueueService) -> tuple[Any, Any, list[Any]]:
        rec = await service.get_task(task_id)
        res = await service.get_result(task_id)
        evts = await service.list_events(task_id) if include_events else []
        return rec, res, evts

    record, result_rec, events = _run_queue_action(app_path, _fetch)
    if record is None and result_rec is None:
        msg = f"Task {task_id!r} not found"
        raise click.ClickException(msg)

    payload: dict[str, Any] = {
        "task": record,
        "result": result_rec,
    }
    if include_events:
        payload["events"] = events

    if as_json:
        click.echo(format_json(payload))
        return
    if record is not None:
        click.echo(f"task_id: {record.task_id}")
        click.echo(f"task_name: {record.task_name}")
        click.echo(f"status: {record.status}")
        click.echo(f"lane: {record.lane}")
        if record.queue is not None:
            click.echo(f"queue: {record.queue}")
        click.echo(f"attempt: {record.attempt}/{record.max_retries}")
        if record.error is not None:
            click.echo(f"error: {record.error}")
    if result_rec is not None:
        click.echo(f"result: {result_rec.result!r}")
    if include_events:
        click.echo(f"events: {len(events)}")


@queues.command("cancel")
@click.argument("task_id")
@click.option("--app", "app_path", default=None, help="Application import path in MODULE:ATTR format.")
@click.option(
    "--include-running",
    is_flag=True,
    default=False,
    help="Also signal cancellation for currently running tasks.",
)
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit cancellation result as JSON.")
def queues_cancel(
    task_id: str,
    app_path: str | None,
    include_running: bool,
    as_json: bool,
) -> None:
    """Cancel a pending, scheduled, or optionally running task."""
    cancelled = _run_queue_action(
        app_path,
        lambda service: service.cancel_task(task_id, include_running=include_running),
    )
    if as_json:
        click.echo(format_json({"task_id": task_id, "cancelled": cancelled}))
        return
    if cancelled:
        click.echo(f"Cancelled task {task_id}")
    else:
        click.echo(f"Task {task_id} could not be cancelled")


@queues.command("retry")
@click.argument("task_id")
@click.option("--app", "app_path", default=None, help="Application import path in MODULE:ATTR format.")
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit re-enqueued envelope as JSON.")
def queues_retry(
    task_id: str,
    app_path: str | None,
    as_json: bool,
) -> None:
    """Retry a dead-lettered, failed, cancelled, or expired task."""
    replayed = _run_queue_action(app_path, lambda service: service.retry_task(task_id))
    if replayed is None:
        msg = f"Task {task_id!r} could not be retried"
        raise click.ClickException(msg)
    if as_json:
        click.echo(format_json(msgspec.structs.asdict(replayed)))
        return
    click.echo(f"Retried task {replayed.task_id} ({replayed.task_name}) on lane {replayed.lane}")


@queues.command("dlq")
@click.option("--app", "app_path", default=None, help="Application import path in MODULE:ATTR format.")
@click.option("--limit", type=int, default=100, show_default=True, help="Maximum dead-letter entries to list.")
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit dead-letter entries as JSON.")
def queues_dlq(
    app_path: str | None,
    limit: int,
    as_json: bool,
) -> None:
    """List dead-letter queue entries."""
    entries = _run_queue_action(app_path, lambda service: service.list_dlq(limit=limit))
    if as_json:
        click.echo(format_json([_dlq_entry_dict(entry) for entry in entries]))
        return
    if not entries:
        click.echo("Dead-letter queue is empty.")
        return
    for entry in entries:
        click.echo(
            f"  {entry.dlq_id}  task={entry.envelope.task_id}  name={entry.envelope.task_name}  "
            f"error={entry.error_type}: {entry.error_message}"
        )


@queues.command("replay-dlq")
@click.argument("dlq_id")
@click.option("--app", "app_path", default=None, help="Application import path in MODULE:ATTR format.")
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit replayed envelope as JSON.")
def queues_replay_dlq(
    dlq_id: str,
    app_path: str | None,
    as_json: bool,
) -> None:
    """Replay a dead-letter queue entry back onto its active lane."""
    replayed = _run_queue_action(app_path, lambda service: service.replay_dlq(dlq_id))
    if replayed is None:
        msg = f"DLQ entry {dlq_id!r} not found"
        raise click.ClickException(msg)
    if as_json:
        click.echo(format_json(msgspec.structs.asdict(replayed)))
        return
    click.echo(f"Replayed DLQ entry {dlq_id} -> task {replayed.task_id} ({replayed.task_name})")


@queues.command("purge")
@click.option("--app", "app_path", default=None, help="Application import path in MODULE:ATTR format.")
@click.option(
    "--older-than",
    "older_than_seconds",
    type=float,
    default=None,
    help="Purge terminal tasks older than this many seconds.",
)
@click.option("--limit", type=int, default=None, help="Maximum number of terminal tasks to purge.")
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit purge count as JSON.")
def queues_purge(
    app_path: str | None,
    older_than_seconds: float | None,
    limit: int | None,
    as_json: bool,
) -> None:
    """Purge terminal task records from queue storage."""
    purged = _run_queue_action(
        app_path,
        lambda service: service.purge_terminal(older_than_seconds=older_than_seconds, limit=limit),
    )
    if as_json:
        click.echo(format_json({"purged": purged}))
        return
    click.echo(f"Purged {purged} terminal task(s)")


@queues.command("run")
@click.argument("app", required=False, default=None)
@click.option("--queues", "lane_queues", default="default", help="Comma-separated queue lane names.")
@click.option("--concurrency", default="10", help="Comma-separated per-lane concurrency limits.")
@click.option("--drain-timeout", "drain_timeout_s", type=float, default=30.0, help="Graceful drain timeout in seconds.")
@click.option("--oneshot", "oneshot_job", default=None, help="Execute a single registered background job and exit.")
@click.option("--payload", "payload_json", default=None, help="Optional JSON payload passed to --oneshot job.")
@click.option("--health-probe-host", default=None, help="Host address for the worker HTTP health probe server.")
@click.option("--health-probe-port", type=click.IntRange(0, 65535), default=None, help="Port for worker health probe.")
def queues_run(
    app: str | None,
    lane_queues: str,
    concurrency: str,
    drain_timeout_s: float,
    oneshot_job: str | None,
    payload_json: str | None,
    health_probe_host: str | None,
    health_probe_port: int | None,
) -> None:
    """Run admission-controlled background worker lanes for APP."""
    resolved_app = _resolve_app_spec(click.get_current_context(), app)
    parsed_payload: Any = None
    if payload_json is not None:
        try:
            parsed_payload = decode_json(payload_json.encode("utf-8"))
        except msgspec.DecodeError as exc:
            msg = f"Invalid JSON passed to --payload: {exc}"
            raise click.ClickException(msg) from exc

    health_probe: tuple[str, int] | None = None
    if health_probe_port is not None:
        health_probe = (health_probe_host or "127.0.0.1", health_probe_port)
    elif health_probe_host is not None:
        health_probe = (health_probe_host, 8000)

    exit_code = execute_worker_cli(
        resolved_app,
        queues=lane_queues,
        concurrency=concurrency,
        drain_timeout_s=drain_timeout_s,
        run_until_stopped=oneshot_job is None,
        oneshot_job=oneshot_job,
        payload=parsed_payload,
        health_probe=health_probe,
    )
    if exit_code != 0:
        sys.exit(exit_code)


def _resolve_app_spec(ctx: click.Context, explicit_app: str | None) -> str:
    candidate = explicit_app
    if not candidate and ctx.parent is not None:
        candidate = ctx.parent.params.get("app_path")
    if not candidate and isinstance(ctx.obj, dict):
        candidate = ctx.obj.get("queues_app_path")
    if not candidate:
        root = ctx.find_root()
        candidate = root.params.get("app_path")
    return resolve_cli_app_path(candidate)


def _load_queue_service(ctx: click.Context, explicit_app: str | None) -> QueueService:
    cwd_str = str(Path.cwd().resolve())
    if cwd_str not in sys.path:
        sys.path.insert(0, cwd_str)
    app_spec = _resolve_app_spec(ctx, explicit_app)
    app = import_app(app_spec)
    return WorkerRunner.resolve_queue_service(app)


def _run_queue_action[T](
    app_path: str | None,
    action: Callable[[QueueService], Awaitable[T]],
) -> T:
    service = _load_queue_service(click.get_current_context(), app_path)

    async def _runner() -> T:
        try:
            return await action(service)
        finally:
            await service.close()

    return asyncio.run(_runner())


def _dlq_entry_dict(entry: Any) -> dict[str, Any]:
    return {
        "dlq_id": entry.dlq_id,
        "envelope": msgspec.structs.asdict(entry.envelope),
        "error_type": entry.error_type,
        "error_message": entry.error_message,
        "failed_at": entry.failed_at,
    }
