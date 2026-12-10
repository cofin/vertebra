"""CLI commands for queue inspection, control, DLQ replay, and purging (vtb queues)."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any

import click
import msgspec

from vertebra.cli.plugin_registry import VertebraEnv, VertebraGroup, app_options
from vertebra.server.lanes import WorkerRunner
from vertebra.utils.serializers import format_json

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
    "queues_status",
)


@click.group("queues", cls=VertebraGroup)
def queues() -> None:
    """Inspect, control, replay, and purge background task queues."""


@queues.command("status")
@app_options
@click.option("--queue", "queue_name", default=None, help="Optional logical queue filter.")
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit queue statistics as JSON.")
def queues_status(
    env: VertebraEnv,
    queue_name: str | None,
    as_json: bool,
) -> None:
    """Display queue counts across lifecycle states and dead-letter storage."""
    stats = _run_queue_action(env.app, lambda service: service.get_statistics(queue=queue_name))
    if as_json:
        click.echo(format_json(stats))
        return
    click.echo(
        f"total={stats.total} ready={stats.ready} scheduled={stats.scheduled} "
        f"running={stats.running} completed={stats.completed} failed={stats.failed} "
        f"dead_letter={stats.dead_letter} cancelled={stats.cancelled} expired={stats.expired} dlq={stats.dlq}"
    )


@queues.command("list")
@app_options
@click.option("--status", "status_filter", default=None, help="Filter tasks by lifecycle status.")
@click.option("--queue", "queue_name", default=None, help="Filter tasks by logical queue name.")
@click.option("--lane", "lane_name", default=None, help="Filter tasks by execution lane (cpu, io, agent).")
@click.option("--task-name", "task_name", default=None, help="Filter tasks by registered task name.")
@click.option("--key", "key_filter", default=None, help="Filter tasks by idempotency or uniqueness key.")
@click.option("--limit", type=int, default=50, show_default=True, help="Maximum number of tasks to list.")
@click.option("--offset", type=int, default=0, show_default=True, help="Pagination offset.")
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit task listing as JSON.")
def queues_list(
    env: VertebraEnv,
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
        env.app,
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
@app_options
@click.option("--events", "include_events", is_flag=True, default=False, help="Include recorded lifecycle events.")
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit task details as JSON.")
def queues_inspect(
    task_id: str,
    env: VertebraEnv,
    include_events: bool,
    as_json: bool,
) -> None:
    """Inspect a single task record, its result, and optional lifecycle events."""

    async def _fetch(service: QueueService) -> tuple[Any, Any, list[Any]]:
        rec = await service.get_task(task_id)
        res = await service.get_result(task_id)
        evts = await service.list_events(task_id) if include_events else []
        return rec, res, evts

    record, result_rec, events = _run_queue_action(env.app, _fetch)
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
@app_options
@click.option(
    "--include-running",
    is_flag=True,
    default=False,
    help="Also signal cancellation for currently running tasks.",
)
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit cancellation result as JSON.")
def queues_cancel(
    task_id: str,
    env: VertebraEnv,
    include_running: bool,
    as_json: bool,
) -> None:
    """Cancel a pending, scheduled, or optionally running task."""
    cancelled = _run_queue_action(
        env.app,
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
@app_options
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit re-enqueued envelope as JSON.")
def queues_retry(
    task_id: str,
    env: VertebraEnv,
    as_json: bool,
) -> None:
    """Retry a dead-lettered, failed, cancelled, or expired task."""
    replayed = _run_queue_action(env.app, lambda service: service.retry_task(task_id))
    if replayed is None:
        msg = f"Task {task_id!r} could not be retried"
        raise click.ClickException(msg)
    if as_json:
        click.echo(format_json(msgspec.structs.asdict(replayed)))
        return
    click.echo(f"Retried task {replayed.task_id} ({replayed.task_name}) on lane {replayed.lane}")


@queues.command("dlq")
@app_options
@click.option("--limit", type=int, default=100, show_default=True, help="Maximum dead-letter entries to list.")
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit dead-letter entries as JSON.")
def queues_dlq(
    env: VertebraEnv,
    limit: int,
    as_json: bool,
) -> None:
    """List dead-letter queue entries."""
    entries = _run_queue_action(env.app, lambda service: service.list_dlq(limit=limit))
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
@app_options
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit replayed envelope as JSON.")
def queues_replay_dlq(
    dlq_id: str,
    env: VertebraEnv,
    as_json: bool,
) -> None:
    """Replay a dead-letter queue entry back onto its active lane."""
    replayed = _run_queue_action(env.app, lambda service: service.replay_dlq(dlq_id))
    if replayed is None:
        msg = f"DLQ entry {dlq_id!r} not found"
        raise click.ClickException(msg)
    if as_json:
        click.echo(format_json(msgspec.structs.asdict(replayed)))
        return
    click.echo(f"Replayed DLQ entry {dlq_id} -> task {replayed.task_id} ({replayed.task_name})")


@queues.command("purge")
@app_options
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
    env: VertebraEnv,
    older_than_seconds: float | None,
    limit: int | None,
    as_json: bool,
) -> None:
    """Purge terminal task records from queue storage."""
    purged = _run_queue_action(
        env.app,
        lambda service: service.purge_terminal(older_than_seconds=older_than_seconds, limit=limit),
    )
    if as_json:
        click.echo(format_json({"purged": purged}))
        return
    click.echo(f"Purged {purged} terminal task(s)")


def _run_queue_action[T](
    app: Any,
    action: Callable[[QueueService], Awaitable[T]],
) -> T:
    service = WorkerRunner.resolve_queue_service(app)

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
