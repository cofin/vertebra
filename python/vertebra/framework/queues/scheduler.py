"""Distributed cron and interval schedule parser and lease-elected scheduler."""

import asyncio
import contextlib
import functools
import inspect
import random
import uuid
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta, tzinfo
from typing import TYPE_CHECKING, Any, Final
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import msgspec

from vertebra.framework.queues.base import TaskDef

if TYPE_CHECKING:
    from vertebra.framework.queues.service import QueueService
    from vertebra.framework.queues.tasks import ScheduleConfig, Task

__all__ = (
    "CRON_ALIASES",
    "CronExpression",
    "CronScheduler",
)

CRON_ALIASES: Final[dict[str, str]] = {
    "@yearly": "0 0 1 1 *",
    "@annually": "0 0 1 1 *",
    "@monthly": "0 0 1 * *",
    "@weekly": "0 0 * * 0",
    "@daily": "0 0 * * *",
    "@midnight": "0 0 * * *",
    "@hourly": "0 * * * *",
}

_MONTH_NAMES: Final[dict[str, int]] = {
    "JAN": 1,
    "FEB": 2,
    "MAR": 3,
    "APR": 4,
    "MAY": 5,
    "JUN": 6,
    "JUL": 7,
    "AUG": 8,
    "SEP": 9,
    "OCT": 10,
    "NOV": 11,
    "DEC": 12,
}

_DOW_NAMES: Final[dict[str, int]] = {
    "SUN": 0,
    "MON": 1,
    "TUE": 2,
    "WED": 3,
    "THU": 4,
    "FRI": 5,
    "SAT": 6,
}


class CronExpression(msgspec.Struct, frozen=True, kw_only=True, cache_hash=True):
    """Parsed 5-field cron expression representation supporting aliases and ``?`` wildcards."""

    minutes: frozenset[int]
    hours: frozenset[int]
    days_of_month: frozenset[int]
    months: frozenset[int]
    days_of_week: frozenset[int]

    @classmethod
    def parse(cls, expression: str) -> "CronExpression":
        """Parse a standard 5-field cron expression or alias (``@daily``, ``@hourly``, ``@weekly``, ``@monthly``)."""
        raw = expression.strip()
        if cls is CronExpression:
            return _parse_cron_expression(raw)
        return cls._parse_uncached(raw)

    def matches(self, dt: datetime, tz_name: str = "UTC") -> bool:
        """Evaluate if the provided datetime matches this cron expression in the target timezone."""
        if not dt.tzinfo:
            localized = dt.replace(tzinfo=UTC)
        elif tz_name in {"UTC", "Etc/UTC"}:
            localized = dt if dt.tzinfo is UTC else dt.astimezone(UTC)
        else:
            localized = dt.astimezone(_get_zoneinfo(tz_name))
        dow = localized.isoweekday() % 7
        return (
            localized.minute in self.minutes
            and localized.hour in self.hours
            and localized.day in self.days_of_month
            and localized.month in self.months
            and dow in self.days_of_week
        )

    @classmethod
    def _parse_uncached(cls, raw: str) -> "CronExpression":
        """Parse a stripped 5-field cron expression or alias without cache lookup."""
        normalized = CRON_ALIASES.get(raw.lower(), raw)
        fields = normalized.split()
        if len(fields) != 5:
            msg = f"Expected exactly 5 fields in cron expression, got {len(fields)}: {raw!r}"
            raise ValueError(msg)

        mins = cls._parse_field(fields[0], 0, 59)
        hrs = cls._parse_field(fields[1], 0, 23)
        dom = cls._parse_field(fields[2], 1, 31, allow_question=True)
        mon = cls._parse_field(fields[3], 1, 12, names=_MONTH_NAMES)
        dow = cls._parse_field(fields[4], 0, 7, is_dow=True, allow_question=True, names=_DOW_NAMES)

        return cls(
            minutes=mins,
            hours=hrs,
            days_of_month=dom,
            months=mon,
            days_of_week=dow,
        )

    @staticmethod
    def _parse_field(
        raw: str,
        min_val: int,
        max_val: int,
        *,
        is_dow: bool = False,
        allow_question: bool = False,
        names: Mapping[str, int] | None = None,
    ) -> frozenset[int]:
        """Parse a single cron field expression into a set of allowed integer values."""
        values: set[int] = set()
        parts = raw.strip().split(",")
        for part in parts:
            step = 1
            has_step = "/" in part
            if has_step:
                subparts = part.split("/", 1)
                step = int(subparts[1])
                if step <= 0:
                    msg = f"Step must be positive in cron field: {raw!r}"
                    raise ValueError(msg)
                range_expr = subparts[0]
            else:
                range_expr = part

            if range_expr == "*" or (allow_question and range_expr == "?"):
                start_val, end_val = min_val, max_val
            elif "-" in range_expr:
                start_s, end_s = range_expr.split("-", 1)
                start_val = _parse_field_token(start_s, names, raw)
                end_val = _parse_field_token(end_s, names, raw)
            elif has_step:
                start_val = _parse_field_token(range_expr, names, raw)
                if is_dow and start_val == 7:
                    start_val = 0
                end_val = 6 if is_dow else max_val
            else:
                val = _parse_field_token(range_expr, names, raw)
                if is_dow and val == 7:
                    val = 0
                if val < min_val or val > max_val:
                    msg = f"Value {val} out of bounds [{min_val}, {max_val}] in cron field: {raw!r}"
                    raise ValueError(msg)
                values.add(val)
                continue

            if start_val < min_val or end_val > max_val or start_val > end_val:
                msg = f"Range {start_val}-{end_val} out of bounds in cron field: {raw!r}"
                raise ValueError(msg)

            for v in range(start_val, end_val + 1, step):
                if is_dow and v == 7:
                    values.add(0)
                else:
                    values.add(v)

        return frozenset(values)


class CronScheduler:
    """Distributed lease-elected cron and interval job scheduler dispatching due tasks into QueueService."""

    __slots__ = (
        "_check_interval",
        "_interval_next_run",
        "_last_dispatched_slot",
        "_lease_key",
        "_lease_ttl",
        "_node_id",
        "_queue_service",
        "_schedules",
    )

    def __init__(
        self,
        queue_service: "QueueService",
        *,
        node_id: str | None = None,
        lease_key: str = "cron:leader",
        lease_ttl_seconds: float = 30.0,
    ) -> None:
        self._queue_service = queue_service
        self._node_id = node_id or uuid.uuid4().hex
        self._lease_key = lease_key
        self._lease_ttl = lease_ttl_seconds
        self._last_dispatched_slot: str | None = None
        self._schedules: dict[str, _RegisteredSchedule] = {}
        self._interval_next_run: dict[str, float] = {}

    @property
    def node_id(self) -> str:
        """Unique scheduler node identifier used for leader lease ownership."""
        return self._node_id

    def register(
        self,
        name: str,
        cron_expr: str | None,
        task_name: "str | Task[Any, Any] | TaskDef",
        *,
        kwargs: Mapping[str, Any] | None = None,
        timezone: str = "UTC",
        interval: float | int | timedelta | None = None,
        initial_delay: float | int | timedelta = 0.0,
        jitter: float | int | timedelta = 0.0,
    ) -> None:
        """Register a named cron or interval schedule dispatching ``task_name`` with optional kwargs."""
        resolved_task_name = _resolve_task_name(task_name)
        parsed_cron = CronExpression.parse(cron_expr) if cron_expr is not None else None
        interval_s = _seconds_or_none(interval)
        if cron_expr is None and interval_s is None:
            msg = f"Schedule {name!r} must specify either cron_expr or interval"
            raise ValueError(msg)
        if interval_s is not None and interval_s <= 0:
            msg = f"Schedule {name!r} interval must be positive, got {interval_s!r}"
            raise ValueError(msg)
        self._schedules[name] = _RegisteredSchedule(
            name=name,
            cron_expr=cron_expr,
            parsed_cron=parsed_cron,
            task_name=resolved_task_name,
            timezone=timezone,
            interval_seconds=interval_s,
            initial_delay_seconds=_seconds_or_none(initial_delay) or 0.0,
            jitter_seconds=_seconds_or_none(jitter) or 0.0,
            kwargs=dict(kwargs or {}),
        )
        self._interval_next_run.pop(name, None)

    def register_schedule(
        self,
        name: str,
        schedule: "ScheduleConfig",
        task_name: "str | Task[Any, Any] | TaskDef",
        *,
        kwargs: Mapping[str, Any] | None = None,
    ) -> None:
        """Register a ``ScheduleConfig`` entry dispatching ``task_name``."""
        self.register(
            name,
            schedule.cron,
            task_name,
            kwargs=kwargs,
            timezone=schedule.timezone,
            interval=schedule.interval,
            initial_delay=schedule.initial_delay,
            jitter=schedule.jitter,
        )

    def register_task(
        self,
        task_obj: "Task[Any, Any] | TaskDef",
        *,
        name: str | None = None,
        kwargs: Mapping[str, Any] | None = None,
    ) -> None:
        """Register a scheduled ``Task`` or ``TaskDef`` with this scheduler."""
        tdef = task_obj if isinstance(task_obj, TaskDef) else task_obj.__vertebra_task__
        if tdef.name not in self._queue_service.registered_tasks:
            self._queue_service.register(tdef)
        schedule_name = name or tdef.name
        cron_expr = tdef.cron.expression if tdef.cron is not None else None
        tz = tdef.cron.timezone if tdef.cron is not None else "UTC"
        self.register(
            schedule_name,
            cron_expr,
            tdef.name,
            kwargs=kwargs,
            timezone=tz,
            interval=tdef.interval_seconds,
            initial_delay=tdef.initial_delay_seconds,
            jitter=tdef.jitter_seconds,
        )

    async def tick(self, *, now: float | datetime | None = None) -> int:
        """Attempt lease-based slot election and enqueue cron and interval tasks due at ``now``."""
        if isinstance(now, (int, float)):
            now_epoch = float(now)
            current_dt = datetime.fromtimestamp(now_epoch, tz=UTC)
        elif isinstance(now, datetime):
            current_dt = now.astimezone(UTC) if now.tzinfo else now.replace(tzinfo=UTC)
            now_epoch = current_dt.timestamp()
        else:
            current_dt = datetime.now(UTC)
            now_epoch = current_dt.timestamp()

        slot_key = current_dt.strftime("%Y-%m-%dT%H:%M")
        slot_epoch = int(now_epoch // 60) * 60

        backend = self._queue_service.backend
        lease = await backend.acquire_lease(
            self._lease_key,
            self._node_id,
            self._lease_ttl,
            slot=slot_key,
        )
        if lease is None:
            return 0

        cron_already_dispatched = lease.last_slot == slot_key and self._last_dispatched_slot == slot_key
        store = getattr(backend, "store", None) or getattr(backend, "_store", None)
        enqueued_count = 0

        for sched in self._schedules.values():
            if (
                sched.parsed_cron is not None
                and not cron_already_dispatched
                and sched.parsed_cron.matches(current_dt, sched.timezone)
            ):
                if not await self._reserve_slot(store, f"{sched.name}:{slot_epoch}"):
                    continue
                idempotency_key = f"cron:{sched.name}:{slot_key}"
                delay = random.uniform(0.0, sched.jitter_seconds) if sched.jitter_seconds > 0 else None
                await self._queue_service.enqueue(
                    sched.task_name,
                    delay_seconds=delay,
                    idempotency_key=idempotency_key,
                    **sched.kwargs,
                )
                enqueued_count += 1
            if sched.interval_seconds is not None:
                enqueued_count += await self._dispatch_interval_entry(
                    entry_key=sched.name,
                    task_name=sched.task_name,
                    lane=None,
                    interval_seconds=sched.interval_seconds,
                    initial_delay_seconds=sched.initial_delay_seconds,
                    jitter_seconds=sched.jitter_seconds,
                    kwargs=sched.kwargs,
                    now_epoch=now_epoch,
                    store=store,
                )

        registered_explicit_tasks = {sched.name for sched in self._schedules.values()}
        for tdef in self._queue_service.registered_tasks.values():
            if tdef.name in registered_explicit_tasks:
                continue
            if tdef.cron is not None and not cron_already_dispatched:
                expr = CronExpression.parse(tdef.cron.expression)
                if expr.matches(current_dt, tdef.cron.timezone):
                    if not await self._reserve_slot(store, f"{tdef.name}:{slot_epoch}"):
                        continue
                    idempotency_key = f"cron:{tdef.name}:{slot_key}"
                    delay = random.uniform(0.0, tdef.jitter_seconds) if tdef.jitter_seconds > 0 else None
                    await self._queue_service.enqueue(
                        tdef.name,
                        lane=tdef.lane,
                        delay_seconds=delay,
                        idempotency_key=idempotency_key,
                    )
                    enqueued_count += 1
            if tdef.interval_seconds is not None:
                enqueued_count += await self._dispatch_interval_entry(
                    entry_key=f"task:{tdef.name}",
                    task_name=tdef.name,
                    lane=tdef.lane,
                    interval_seconds=tdef.interval_seconds,
                    initial_delay_seconds=tdef.initial_delay_seconds,
                    jitter_seconds=tdef.jitter_seconds,
                    kwargs={},
                    now_epoch=now_epoch,
                    store=store,
                )

        if not cron_already_dispatched:
            self._last_dispatched_slot = slot_key
        await backend.renew_lease(
            self._lease_key,
            self._node_id,
            self._lease_ttl,
            slot=slot_key,
        )
        return enqueued_count

    def next_tick_interval(self, default: float = 1.0) -> float:
        """Return the effective tick gating interval in seconds, clamped by shorter interval schedules."""
        interval = max(0.001, default)
        for sched in self._schedules.values():
            if sched.interval_seconds is not None and sched.interval_seconds < interval:
                interval = sched.interval_seconds
        task_interval = self._queue_service._min_task_interval_seconds
        if task_interval is not None and task_interval < interval:
            interval = task_interval
        return max(0.001, interval)

    async def run(
        self,
        stop_event: asyncio.Event,
        *,
        check_interval_seconds: float = 1.0,
    ) -> None:
        """Execute scheduled background loop until stop_event is signaled."""
        while not stop_event.is_set():
            await self._queue_service.backend.promote_scheduled()
            await self.tick()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop_event.wait(), timeout=check_interval_seconds)

    async def _reserve_slot(self, store: Any, reserve_key: str) -> bool:
        if store is not None and hasattr(store, "reserve_unique_key") and callable(store.reserve_unique_key):
            res = store.reserve_unique_key(reserve_key, ttl_seconds=self._lease_ttl * 2)
            if inspect.isawaitable(res):
                return bool(await res)
            return bool(res)
        return True

    async def _dispatch_interval_entry(
        self,
        *,
        entry_key: str,
        task_name: str,
        lane: Any,
        interval_seconds: float,
        initial_delay_seconds: float,
        jitter_seconds: float,
        kwargs: Mapping[str, Any],
        now_epoch: float,
        store: Any,
    ) -> int:
        next_due = self._interval_next_run.get(entry_key)
        if next_due is None:
            if initial_delay_seconds > 0.0:
                self._interval_next_run[entry_key] = now_epoch + initial_delay_seconds
                return 0
            next_due = now_epoch

        if now_epoch < next_due:
            return 0

        bucket = int(now_epoch // max(interval_seconds, 0.001))
        if not await self._reserve_slot(store, f"interval:{entry_key}:{bucket}"):
            return 0

        jitter_offset = random.uniform(0.0, jitter_seconds) if jitter_seconds > 0.0 else 0.0
        self._interval_next_run[entry_key] = now_epoch + interval_seconds + jitter_offset
        idempotency_key = f"interval:{entry_key}:{bucket}"
        await self._queue_service.enqueue(
            task_name,
            lane=lane,
            idempotency_key=idempotency_key,
            **kwargs,
        )
        return 1


class _RegisteredSchedule(msgspec.Struct, frozen=True, kw_only=True):
    """Internal registration model for named cron and interval schedules."""

    name: str
    cron_expr: str | None
    parsed_cron: CronExpression | None = None
    task_name: str
    timezone: str = "UTC"
    interval_seconds: float | None = None
    initial_delay_seconds: float = 0.0
    jitter_seconds: float = 0.0
    kwargs: dict[str, Any] = msgspec.field(default_factory=dict)


@functools.lru_cache(maxsize=128)
def _get_zoneinfo(tz_name: str) -> tzinfo:
    if tz_name in {"UTC", "Etc/UTC"}:
        return UTC
    try:
        return ZoneInfo(tz_name)
    except ZoneInfoNotFoundError as exc:
        msg = (
            f"Unknown timezone {tz_name!r}; ensure the IANA timezone database "
            "is available (install the 'tzdata' package on platforms without system zoneinfo)"
        )
        raise ValueError(msg) from exc


def _parse_field_token(token: str, names: Mapping[str, int] | None, raw: str) -> int:
    cleaned = token.strip()
    if names is not None:
        mapped = names.get(cleaned.upper())
        if mapped is not None:
            return mapped
    try:
        return int(cleaned)
    except ValueError as exc:
        msg = f"Invalid value {token!r} in cron field: {raw!r}"
        raise ValueError(msg) from exc


@functools.lru_cache(maxsize=512)
def _parse_cron_expression(raw: str) -> CronExpression:
    return CronExpression._parse_uncached(raw)


def _resolve_task_name(task_ref: "str | Task[Any, Any] | TaskDef") -> str:
    if isinstance(task_ref, str):
        return task_ref
    if isinstance(task_ref, TaskDef):
        return task_ref.name
    return task_ref.name


def _seconds_or_none(value: float | int | timedelta | None) -> float | None:
    if value is None:
        return None
    if isinstance(value, timedelta):
        return value.total_seconds()
    return float(value)
