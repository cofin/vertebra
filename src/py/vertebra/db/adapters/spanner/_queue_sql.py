"""Cloud Spanner queue SQL builders, dialect template rendering, and row/payload codecs."""

import base64
import re
from collections.abc import Mapping
from functools import lru_cache
from typing import Any, Final, Literal

from vertebra.db.driver.capabilities import QueueEntry
from vertebra.db.driver.sql_queue import parse_headers, parse_metadata

__all__ = (
    "_build_ack_dml",
    "_build_assign_worker_dml",
    "_build_cancel_claimed_dml",
    "_build_cancel_dml",
    "_build_cancel_pending_dml",
    "_build_claim_select",
    "_build_claim_update",
    "_build_cleanup_expired_unique_keys",
    "_build_cleanup_terminal_dml",
    "_build_cleanup_terminal_select",
    "_build_clear_scheduled_dml",
    "_build_delete_by_pk_dml",
    "_build_due_scheduled_select",
    "_build_expire_by_pk_dml",
    "_build_expire_overdue_dml",
    "_build_get_entry_by_key",
    "_build_get_job",
    "_build_get_reservation",
    "_build_heartbeat_dml",
    "_build_idempotency_lookup",
    "_build_insert_dlq",
    "_build_insert_job",
    "_build_insert_reservation",
    "_build_interrupt_task_dml",
    "_build_job_for_update",
    "_build_list_jobs",
    "_build_mark_dead_letter",
    "_build_next_due_query",
    "_build_null_heartbeat_dml",
    "_build_overdue_select",
    "_build_reap_stale_dml",
    "_build_release_dml",
    "_build_renew_claims_dml",
    "_build_replace_payload_dml",
    "_build_request_cancel_dml",
    "_build_reschedule_job",
    "_build_reservation_for_update",
    "_build_reset_identity",
    "_build_statistics_query",
    "_build_touch_heartbeat_dml",
    "_build_update_reservation",
    "_compile_spanner_pg_template",
    "_decode_payload",
    "_encode_payload",
    "_normalize_status_filter",
    "_render_spanner_sql",
    "_row_to_entry",
)

_BINARY_PAYLOAD_PREFIX: Final[str] = "vtb-b64:"
_PARAM_RE = re.compile(r"@([A-Za-z_][A-Za-z0-9_]*)")
_UNNEST_RE = re.compile(r"\bIN\s+UNNEST\((@[A-Za-z_][A-Za-z0-9_]*)\)")
_FORCE_INDEX_RE = re.compile(r"@\{FORCE_INDEX=[^}]+\}")


@lru_cache(maxsize=128)
def _compile_spanner_pg_template(template: str, pg_order: tuple[str, ...] | None = None) -> tuple[str, tuple[str, ...]]:
    """Compile a GoogleSQL query template into PostgreSQL-dialect Spanner SQL and parameter key order."""
    sql = _FORCE_INDEX_RE.sub("", template)
    sql = _UNNEST_RE.sub(r"= ANY(\1)", sql)
    sql = sql.replace("THEN RETURN", "RETURNING").replace("AS INT64)", "AS BIGINT)")
    mapping: dict[str, int] = {}
    keys: list[str] = []
    if pg_order is not None:
        for idx, name in enumerate(pg_order, start=1):
            mapping[name] = idx
            keys.append(name)

    def _replace(match: re.Match[str]) -> str:
        name = match.group(1)
        pos = mapping.get(name)
        if pos is None:
            pos = len(keys) + 1
            mapping[name] = pos
            keys.append(name)
        return f"${pos}"

    rendered = _PARAM_RE.sub(_replace, sql)
    return rendered, tuple(keys)


def _render_spanner_sql(
    template: str,
    params: dict[str, Any],
    *,
    is_pg: bool,
    pg_order: tuple[str, ...] | None = None,
) -> tuple[str, Any]:
    """Return dialect-appropriate ``(sql, params)`` from a single GoogleSQL template."""
    if not is_pg:
        return template, params
    pg_sql, key_order = _compile_spanner_pg_template(template, pg_order)
    return pg_sql, tuple(params[k] for k in key_order)


def _encode_payload(payload: bytes) -> str:
    try:
        decoded = payload.decode("utf-8")
    except UnicodeDecodeError:
        return f"{_BINARY_PAYLOAD_PREFIX}{base64.b64encode(payload).decode('ascii')}"
    if decoded.startswith(_BINARY_PAYLOAD_PREFIX):
        return f"{_BINARY_PAYLOAD_PREFIX}{base64.b64encode(payload).decode('ascii')}"
    return decoded


def _decode_payload(raw: Any) -> bytes:
    if isinstance(raw, (bytes, bytearray, memoryview)):
        return bytes(raw)
    text = str(raw)
    if text.startswith(_BINARY_PAYLOAD_PREFIX):
        return base64.b64decode(text[len(_BINARY_PAYLOAD_PREFIX) :])
    return text.encode("utf-8")


def _normalize_status_filter(status: str | None) -> str | None:
    if status is None:
        return None
    normalized = status.strip().lower()
    return {"ready": "pending", "claimed": "running", "completed": "acked"}.get(normalized, normalized)


def _row_to_entry(row: Mapping[str, Any]) -> QueueEntry:
    raw_status = str(row.get("status", "running"))
    raw_attempt = int(row.get("attempt", 1))
    effective_attempt = max(1, raw_attempt + 1) if raw_status == "pending" else max(1, raw_attempt)
    locked_s = row.get("locked_until")
    sched_s = row.get("scheduled_at")
    headers = parse_headers(row.get("headers"))
    if row.get("idempotency_key") and "idempotency_key" not in headers:
        headers["idempotency_key"] = str(row["idempotency_key"])
    if row.get("traceparent") and "traceparent" not in headers:
        headers["traceparent"] = str(row["traceparent"])
    raw_worker = row.get("worker_id")
    if raw_worker is None:
        raw_worker = row.get("consumer_name")
    raw_error = row.get("error")
    if raw_error is None:
        raw_error = row.get("last_error")
    raw_result = row.get("result")
    return QueueEntry(
        job_id=str(row["task_id"]),
        queue=str(row["lane"]),
        task_name=str(row["task_name"]),
        payload=_decode_payload(row["payload"]),
        attempt=effective_attempt,
        max_attempts=max(1, int(row.get("max_retries", 1))),
        lease_until_ms=int(float(locked_s) * 1000) if locked_s is not None else 0,
        scheduled_at_ms=int(float(sched_s) * 1000) if sched_s is not None else None,
        headers=headers,
        priority=int(row.get("priority") or 0),
        expires_at_ms=int(row["expires_at_ms"]) if row.get("expires_at_ms") is not None else None,
        completed_at_ms=int(row["completed_at_ms"]) if row.get("completed_at_ms") is not None else None,
        worker_id=str(raw_worker) if raw_worker is not None else None,
        heartbeat_at_ms=int(row["heartbeat_at_ms"]) if row.get("heartbeat_at_ms") is not None else None,
        result=_decode_payload(raw_result) if raw_result is not None else None,
        error=str(raw_error) if raw_error is not None else None,
        metadata=parse_metadata(row.get("metadata")),
    )


def _build_idempotency_lookup(table_name: str, idem_key: str, *, is_pg: bool) -> tuple[str, Any]:
    return _render_spanner_sql(
        f"SELECT task_id FROM {table_name} "
        "WHERE idempotency_key = @idempotency_key AND status IN ('pending', 'running') LIMIT 1 FOR UPDATE",
        {"idempotency_key": idem_key},
        is_pg=is_pg,
    )


def _build_insert_job(
    table_name: str,
    *,
    shard_id: int,
    task_id: str,
    task_name: str,
    lane: str,
    payload: str,
    attempt: int,
    max_retries: int,
    scheduled_at: float | None,
    enqueued_at: float,
    idempotency_key: str | None,
    traceparent: str | None,
    headers: str | None,
    priority: int,
    expires_at_ms: int | None,
    completed_at_ms: int | None,
    worker_id: str | None,
    heartbeat_at_ms: int | None,
    result: str | None,
    error: str | None,
    metadata: str | None = None,
    is_pg: bool,
) -> tuple[str, Any]:
    cols = (
        "shard_id, task_id, task_name, lane, payload, status, "
        "attempt, max_retries, scheduled_at, enqueued_at, locked_until, "
        "consumer_name, receipt_handle, idempotency_key, traceparent, headers, "
        "priority, expires_at_ms, completed_at_ms, worker_id, heartbeat_at_ms, result, error, metadata"
    )
    vals = (
        "@shard_id, @task_id, @task_name, @lane, @payload, @status, "
        "@attempt, @max_retries, @scheduled_at, @enqueued_at, @locked_until, "
        "@consumer_name, @receipt_handle, @idempotency_key, @traceparent, @headers, "
        "@priority, @expires_at_ms, @completed_at_ms, @worker_id, @heartbeat_at_ms, @result, @error, @metadata"
    )
    return _render_spanner_sql(
        f"INSERT INTO {table_name} ({cols}) VALUES ({vals})",
        {
            "shard_id": shard_id,
            "task_id": task_id,
            "task_name": task_name,
            "lane": lane,
            "payload": payload,
            "status": "pending",
            "attempt": attempt,
            "max_retries": max_retries,
            "scheduled_at": scheduled_at,
            "enqueued_at": enqueued_at,
            "locked_until": None,
            "consumer_name": worker_id,
            "receipt_handle": None,
            "idempotency_key": idempotency_key,
            "traceparent": traceparent,
            "headers": headers,
            "priority": priority,
            "expires_at_ms": expires_at_ms,
            "completed_at_ms": completed_at_ms,
            "worker_id": worker_id,
            "heartbeat_at_ms": heartbeat_at_ms,
            "result": result,
            "error": error,
            "metadata": metadata,
        },
        is_pg=is_pg,
    )


def _build_claim_select(
    table_name: str, *, lanes: list[str], now_ts: float, batch_size: int, is_pg: bool
) -> tuple[str, Any]:
    table_expr = (
        f"{table_name}@{{FORCE_INDEX=idx_vtb_spanner_queue_ready}}"
        if table_name == "vertebra_queue_jobs"
        else table_name
    )
    template = f"""
    SELECT shard_id, task_id, attempt
    FROM {table_expr}
    WHERE lane IN UNNEST(@lanes)
      AND (
          (status = 'pending' AND (scheduled_at IS NULL OR scheduled_at <= @now_ts))
          OR (status = 'running' AND locked_until <= @now_ts AND attempt < max_retries)
      )
    ORDER BY COALESCE(priority, 0) DESC, COALESCE(scheduled_at, enqueued_at) ASC, enqueued_at ASC
    LIMIT @batch_size
    FOR UPDATE
    """
    return _render_spanner_sql(template, {"lanes": lanes, "now_ts": now_ts, "batch_size": batch_size}, is_pg=is_pg)


def _build_claim_update(
    table_name: str,
    *,
    shard_id: int,
    task_id: str,
    locked_until: float,
    consumer_name: str,
    receipt_handle: str,
    is_pg: bool,
) -> tuple[str, Any]:
    template = f"""
    UPDATE {table_name}
    SET status = 'running',
        attempt = attempt + 1,
        locked_until = @locked_until,
        consumer_name = @consumer_name,
        worker_id = @consumer_name,
        receipt_handle = @receipt_handle,
        cancel_requested = FALSE
    WHERE shard_id = @shard_id AND task_id = @task_id
    THEN RETURN *
    """
    return _render_spanner_sql(
        template,
        {
            "locked_until": locked_until,
            "consumer_name": consumer_name,
            "receipt_handle": receipt_handle,
            "shard_id": shard_id,
            "task_id": task_id,
        },
        is_pg=is_pg,
    )


def _build_ack_dml(
    table_name: str,
    *,
    shard_id: int,
    task_id: str,
    attempt: int,
    cleanup: bool,
    completed_at_ms: int,
    worker_id: str | None = None,
    is_pg: bool,
) -> tuple[str, Any]:
    worker_clause = " AND consumer_name = @worker_id" if worker_id is not None else ""
    if cleanup:
        params: dict[str, Any] = {"shard_id": shard_id, "task_id": task_id, "attempt": attempt}
        pg_order: tuple[str, ...] = ("shard_id", "task_id", "attempt")
        if worker_id is not None:
            params["worker_id"] = worker_id
            pg_order = ("shard_id", "task_id", "attempt", "worker_id")
        return _render_spanner_sql(
            f"DELETE FROM {table_name} "
            f"WHERE shard_id = @shard_id AND task_id = @task_id AND attempt = @attempt AND status = 'running'{worker_clause}",
            params,
            is_pg=is_pg,
            pg_order=pg_order,
        )
    params = {"shard_id": shard_id, "task_id": task_id, "attempt": attempt, "completed_at_ms": completed_at_ms}
    pg_order = ("shard_id", "task_id", "attempt", "completed_at_ms")
    if worker_id is not None:
        params["worker_id"] = worker_id
        pg_order = ("shard_id", "task_id", "attempt", "completed_at_ms", "worker_id")
    return _render_spanner_sql(
        f"UPDATE {table_name} SET status = 'acked', locked_until = NULL, "
        "worker_id = NULL, consumer_name = NULL, cancel_requested = FALSE, completed_at_ms = @completed_at_ms "
        f"WHERE shard_id = @shard_id AND task_id = @task_id AND attempt = @attempt AND status = 'running'{worker_clause}",
        params,
        is_pg=is_pg,
        pg_order=pg_order,
    )


def _build_job_for_update(table_name: str, *, shard_id: int, task_id: str, is_pg: bool) -> tuple[str, Any]:
    return _render_spanner_sql(
        f"SELECT * FROM {table_name} WHERE shard_id = @shard_id AND task_id = @task_id FOR UPDATE",
        {"shard_id": shard_id, "task_id": task_id},
        is_pg=is_pg,
    )


def _build_insert_dlq(
    *,
    dlq_id: str,
    shard_id: int,
    task_id: str,
    task_name: str,
    lane: str,
    payload: str,
    error_type: str,
    error_message: str,
    failed_at: float,
    is_pg: bool,
) -> tuple[str, Any]:
    return _render_spanner_sql(
        "INSERT INTO vertebra_queue_dlq ("
        "dlq_id, shard_id, task_id, task_name, lane, payload, error_type, error_message, failed_at"
        ") VALUES (@dlq_id, @shard_id, @task_id, @task_name, @lane, @payload, @error_type, @error_message, @failed_at)",
        {
            "dlq_id": dlq_id,
            "shard_id": shard_id,
            "task_id": task_id,
            "task_name": task_name,
            "lane": lane,
            "payload": payload,
            "error_type": error_type,
            "error_message": error_message,
            "failed_at": failed_at,
        },
        is_pg=is_pg,
    )


def _build_mark_dead_letter(
    table_name: str,
    *,
    shard_id: int,
    task_id: str,
    attempt: int,
    last_error: str,
    completed_at_ms: int,
    worker_id: str | None = None,
    is_pg: bool,
) -> tuple[str, Any]:
    worker_clause = " AND consumer_name = @worker_id" if worker_id is not None else ""
    params: dict[str, Any] = {
        "last_error": last_error,
        "shard_id": shard_id,
        "task_id": task_id,
        "attempt": attempt,
        "completed_at_ms": completed_at_ms,
    }
    pg_order: tuple[str, ...] = ("last_error", "shard_id", "task_id", "attempt", "completed_at_ms")
    if worker_id is not None:
        params["worker_id"] = worker_id
        pg_order = ("last_error", "shard_id", "task_id", "attempt", "completed_at_ms", "worker_id")
    return _render_spanner_sql(
        f"UPDATE {table_name} SET status = 'dead_letter', locked_until = NULL, worker_id = NULL, "
        "consumer_name = NULL, receipt_handle = NULL, cancel_requested = FALSE, "
        "last_error = @last_error, error = @last_error, "
        "completed_at_ms = @completed_at_ms "
        f"WHERE shard_id = @shard_id AND task_id = @task_id AND attempt = @attempt{worker_clause}",
        params,
        is_pg=is_pg,
        pg_order=pg_order,
    )


def _build_reschedule_job(
    table_name: str,
    *,
    shard_id: int,
    task_id: str,
    attempt: int,
    scheduled_at: float,
    last_error: str,
    worker_id: str | None = None,
    is_pg: bool,
) -> tuple[str, Any]:
    worker_clause = " AND consumer_name = @worker_id" if worker_id is not None else ""
    params: dict[str, Any] = {
        "scheduled_at": scheduled_at,
        "last_error": last_error,
        "shard_id": shard_id,
        "task_id": task_id,
        "attempt": attempt,
    }
    if worker_id is not None:
        params["worker_id"] = worker_id
    return _render_spanner_sql(
        f"UPDATE {table_name} SET status = 'pending', scheduled_at = @scheduled_at, "
        "locked_until = NULL, consumer_name = NULL, worker_id = NULL, receipt_handle = NULL, "
        "cancel_requested = FALSE, last_error = @last_error, error = @last_error "
        f"WHERE shard_id = @shard_id AND task_id = @task_id AND attempt = @attempt{worker_clause}",
        params,
        is_pg=is_pg,
    )


def _build_release_dml(
    table_name: str,
    *,
    shard_id: int,
    task_id: str,
    attempt: int,
    released_attempt: int,
    scheduled_at: float | None,
    worker_id: str | None = None,
    is_pg: bool,
) -> tuple[str, Any]:
    worker_clause = " AND consumer_name = @worker_id" if worker_id is not None else ""
    params: dict[str, Any] = {
        "released_attempt": released_attempt,
        "scheduled_at": scheduled_at,
        "shard_id": shard_id,
        "task_id": task_id,
        "attempt": attempt,
    }
    if worker_id is not None:
        params["worker_id"] = worker_id
    return _render_spanner_sql(
        f"UPDATE {table_name} SET status = 'pending', attempt = @released_attempt, scheduled_at = @scheduled_at, "
        "locked_until = NULL, consumer_name = NULL, worker_id = NULL, receipt_handle = NULL, "
        "cancel_requested = FALSE "
        f"WHERE shard_id = @shard_id AND task_id = @task_id AND attempt = @attempt AND status = 'running'{worker_clause}",
        params,
        is_pg=is_pg,
    )


def _build_heartbeat_dml(
    table_name: str,
    *,
    shard_id: int,
    task_id: str,
    worker_id: str,
    locked_until: float,
    heartbeat_at_ms: int,
    is_pg: bool,
) -> tuple[str, Any]:
    return _render_spanner_sql(
        f"UPDATE {table_name} SET locked_until = @locked_until, heartbeat_at_ms = @heartbeat_at_ms "
        "WHERE shard_id = @shard_id AND task_id = @task_id AND consumer_name = @worker_id AND status = 'running'",
        {
            "locked_until": locked_until,
            "heartbeat_at_ms": heartbeat_at_ms,
            "shard_id": shard_id,
            "task_id": task_id,
            "worker_id": worker_id,
        },
        is_pg=is_pg,
        pg_order=("locked_until", "shard_id", "task_id", "worker_id", "heartbeat_at_ms"),
    )


def _build_request_cancel_dml(table_name: str, *, shard_id: int, task_id: str, is_pg: bool) -> tuple[str, Any]:
    return _render_spanner_sql(
        f"UPDATE {table_name} SET cancel_requested = TRUE "
        "WHERE shard_id = @shard_id AND task_id = @task_id AND status = 'running'",
        {"shard_id": shard_id, "task_id": task_id},
        is_pg=is_pg,
    )


def _build_renew_claims_dml(
    table_name: str,
    *,
    task_ids: list[str],
    worker_id: str,
    locked_until: float,
    heartbeat_at_ms: int,
    is_pg: bool,
) -> tuple[str, Any]:
    return _render_spanner_sql(
        f"UPDATE {table_name} SET locked_until = @locked_until, heartbeat_at_ms = @heartbeat_at_ms "
        "WHERE task_id IN UNNEST(@task_ids) AND consumer_name = @worker_id AND status = 'running' "
        "THEN RETURN task_id, cancel_requested",
        {
            "locked_until": locked_until,
            "heartbeat_at_ms": heartbeat_at_ms,
            "task_ids": task_ids,
            "worker_id": worker_id,
        },
        is_pg=is_pg,
        pg_order=("locked_until", "task_ids", "worker_id", "heartbeat_at_ms"),
    )


def _build_reap_stale_dml(table_name: str, *, now_ts: float, is_pg: bool) -> tuple[str, Any]:
    resolved_now_ms = int(now_ts * 1000)
    return _render_spanner_sql(
        f"UPDATE {table_name} "
        "SET status = CASE WHEN attempt >= max_retries THEN 'dead_letter' ELSE 'pending' END, "
        "last_error = CASE WHEN attempt >= max_retries THEN COALESCE(last_error, 'Visibility lease expired') ELSE last_error END, "
        "error = CASE WHEN attempt >= max_retries THEN COALESCE(error, last_error, 'Visibility lease expired') ELSE error END, "
        "completed_at_ms = CASE WHEN attempt >= max_retries THEN @now_ms ELSE completed_at_ms END, "
        "locked_until = NULL, consumer_name = NULL, worker_id = NULL, receipt_handle = NULL, cancel_requested = FALSE "
        "WHERE status = 'running' AND locked_until <= @now_ts",
        {"now_ts": now_ts, "now_ms": resolved_now_ms},
        is_pg=is_pg,
        pg_order=("now_ms", "now_ts"),
    )


def _build_replace_payload_dml(
    table_name: str,
    *,
    shard_id: int,
    task_id: str,
    attempt: int,
    expected: str,
    payload: str,
    is_pg: bool,
    status_scope: Literal["unfinished", "unclaimed", "claimed"] = "unfinished",
) -> tuple[str, Any]:
    pending_attempt = int(attempt) - 1
    params: dict[str, Any] = {
        "payload": payload,
        "shard_id": shard_id,
        "task_id": task_id,
        "expected": expected,
    }
    if status_scope == "unclaimed":
        predicate = "status = 'pending' AND attempt = @pending_attempt"
        params["pending_attempt"] = pending_attempt
        pg_order: tuple[str, ...] = ("payload", "shard_id", "task_id", "expected", "pending_attempt")
    elif status_scope == "claimed":
        predicate = "status = 'running' AND attempt = @claimed_attempt"
        params["claimed_attempt"] = int(attempt)
        pg_order = ("payload", "shard_id", "task_id", "expected", "claimed_attempt")
    else:
        predicate = "((status = 'pending' AND attempt = @pending_attempt) OR (status = 'running' AND attempt = @claimed_attempt))"
        params["pending_attempt"] = pending_attempt
        params["claimed_attempt"] = int(attempt)
        pg_order = ("payload", "shard_id", "task_id", "expected", "pending_attempt", "claimed_attempt")
    return _render_spanner_sql(
        f"UPDATE {table_name} SET payload = @payload "
        f"WHERE shard_id = @shard_id AND task_id = @task_id AND payload = @expected AND {predicate}",
        params,
        is_pg=is_pg,
        pg_order=pg_order,
    )


def _build_statistics_query(table_name: str, *, lane: str | None, now_ts: float, is_pg: bool) -> tuple[str, Any]:
    params: dict[str, Any] = {"now_ts": now_ts}
    where_clause = ""
    pg_order: tuple[str, ...] = ("now_ts",)
    if lane is not None:
        where_clause = " WHERE lane = @lane"
        params["lane"] = lane
        pg_order = ("now_ts", "lane")
    return _render_spanner_sql(
        f"SELECT status, COUNT(*) AS cnt, "
        "SUM(CASE WHEN status = 'pending' AND scheduled_at IS NOT NULL AND scheduled_at > @now_ts THEN 1 ELSE 0 END) AS scheduled_cnt "
        f"FROM {table_name}{where_clause} GROUP BY status",
        params,
        is_pg=is_pg,
        pg_order=pg_order,
    )


def _build_due_scheduled_select(table_name: str, *, now_ts: float, limit: int, is_pg: bool) -> tuple[str, Any]:
    return _render_spanner_sql(
        f"SELECT shard_id, task_id FROM {table_name} "
        "WHERE status = 'pending' AND scheduled_at IS NOT NULL AND scheduled_at <= @now_ts "
        "ORDER BY scheduled_at ASC LIMIT @limit FOR UPDATE",
        {"now_ts": now_ts, "limit": limit},
        is_pg=is_pg,
    )


def _build_clear_scheduled_dml(table_name: str, *, shard_id: int, task_id: str, is_pg: bool) -> tuple[str, Any]:
    return _render_spanner_sql(
        f"UPDATE {table_name} SET scheduled_at = NULL WHERE shard_id = @shard_id AND task_id = @task_id",
        {"shard_id": shard_id, "task_id": task_id},
        is_pg=is_pg,
    )


def _build_cancel_dml(
    table_name: str, *, shard_id: int, task_id: str, completed_at_ms: int, is_pg: bool
) -> tuple[str, Any]:
    return _render_spanner_sql(
        f"UPDATE {table_name} SET status = 'cancelled', locked_until = NULL, worker_id = NULL, "
        "consumer_name = NULL, completed_at_ms = @completed_at_ms "
        "WHERE shard_id = @shard_id AND task_id = @task_id AND status IN ('pending', 'running')",
        {"shard_id": shard_id, "task_id": task_id, "completed_at_ms": completed_at_ms},
        is_pg=is_pg,
        pg_order=("shard_id", "task_id", "completed_at_ms"),
    )


def _build_cancel_pending_dml(
    table_name: str, *, shard_id: int, task_id: str, completed_at_ms: int, is_pg: bool
) -> tuple[str, Any]:
    return _render_spanner_sql(
        f"UPDATE {table_name} SET status = 'cancelled', locked_until = NULL, worker_id = NULL, "
        "consumer_name = NULL, receipt_handle = NULL, cancel_requested = FALSE, "
        "completed_at_ms = @completed_at_ms "
        "WHERE shard_id = @shard_id AND task_id = @task_id AND status = 'pending'",
        {"shard_id": shard_id, "task_id": task_id, "completed_at_ms": completed_at_ms},
        is_pg=is_pg,
        pg_order=("shard_id", "task_id", "completed_at_ms"),
    )


def _build_cancel_claimed_dml(
    table_name: str,
    *,
    shard_id: int,
    task_id: str,
    attempt: int,
    completed_at_ms: int,
    error: str | None = None,
    worker_id: str | None = None,
    is_pg: bool,
) -> tuple[str, Any]:
    worker_clause = " AND consumer_name = @worker_id" if worker_id is not None else ""
    params: dict[str, Any] = {
        "shard_id": shard_id,
        "task_id": task_id,
        "attempt": attempt,
        "completed_at_ms": completed_at_ms,
    }
    pg_order_list = ["shard_id", "task_id", "attempt", "completed_at_ms"]
    error_set = ""
    if error is not None:
        params["error"] = error
        pg_order_list.append("error")
        error_set = ", error = @error, last_error = @error"
    if worker_id is not None:
        params["worker_id"] = worker_id
        pg_order_list.append("worker_id")
    return _render_spanner_sql(
        f"UPDATE {table_name} SET status = 'cancelled', locked_until = NULL, worker_id = NULL, "
        "consumer_name = NULL, receipt_handle = NULL, cancel_requested = FALSE, "
        f"completed_at_ms = @completed_at_ms{error_set} "
        f"WHERE shard_id = @shard_id AND task_id = @task_id AND attempt = @attempt AND status = 'running'{worker_clause}",
        params,
        is_pg=is_pg,
        pg_order=tuple(pg_order_list),
    )


def _build_get_job(table_name: str, *, shard_id: int, task_id: str, is_pg: bool) -> tuple[str, Any]:
    return _render_spanner_sql(
        f"SELECT * FROM {table_name} WHERE shard_id = @shard_id AND task_id = @task_id",
        {"shard_id": shard_id, "task_id": task_id},
        is_pg=is_pg,
    )


def _build_list_jobs(
    table_name: str, *, lane: str | None, status: str | None, limit: int, is_pg: bool
) -> tuple[str, Any]:
    conditions: list[str] = []
    params: dict[str, Any] = {"limit": limit}
    if lane is not None:
        conditions.append("lane = @lane")
        params["lane"] = lane
    if status is not None:
        conditions.append("status = @status")
        params["status"] = status
    where_clause = f" WHERE {' AND '.join(conditions)}" if conditions else ""
    return _render_spanner_sql(
        f"SELECT * FROM {table_name}{where_clause} ORDER BY enqueued_at ASC LIMIT @limit",
        params,
        is_pg=is_pg,
    )


def _build_cleanup_terminal_select(table_name: str, *, before_ms: int, limit: int, is_pg: bool) -> tuple[str, Any]:
    return _render_spanner_sql(
        f"SELECT shard_id, task_id FROM {table_name} "
        "WHERE status IN ('acked', 'completed', 'cancelled', 'dead_letter', 'expired') "
        "AND COALESCE(completed_at_ms, CAST(ROUND(enqueued_at * 1000) AS INT64)) < @before_ms "
        "ORDER BY COALESCE(completed_at_ms, CAST(ROUND(enqueued_at * 1000) AS INT64)) ASC "
        "LIMIT @limit FOR UPDATE",
        {"before_ms": before_ms, "limit": limit},
        is_pg=is_pg,
    )


def _build_delete_by_pk_dml(table_name: str, *, shard_id: int, task_id: str, is_pg: bool) -> tuple[str, Any]:
    return _render_spanner_sql(
        f"DELETE FROM {table_name} WHERE shard_id = @shard_id AND task_id = @task_id",
        {"shard_id": shard_id, "task_id": task_id},
        is_pg=is_pg,
    )


def _build_cleanup_terminal_dml(table_name: str, *, before_ms: int, is_pg: bool) -> tuple[str, Any]:
    return _render_spanner_sql(
        f"DELETE FROM {table_name} "
        "WHERE status IN ('acked', 'completed', 'cancelled', 'dead_letter', 'expired') "
        "AND COALESCE(completed_at_ms, CAST(ROUND(enqueued_at * 1000) AS INT64)) < @before_ms",
        {"before_ms": before_ms},
        is_pg=is_pg,
    )


def _build_cleanup_expired_unique_keys(*, before_ms: int, is_pg: bool) -> tuple[str, Any]:
    return _render_spanner_sql(
        "DELETE FROM vertebra_queue_unique_keys WHERE expires_at IS NOT NULL AND expires_at <= @before_s",
        {"before_s": before_ms / 1000.0},
        is_pg=is_pg,
    )


def _build_get_entry_by_key(table_name: str, *, key: str, lane: str | None, is_pg: bool) -> tuple[str, Any]:
    params: dict[str, Any] = {"key": key}
    lane_filter = ""
    if lane is not None:
        lane_filter = " AND j.lane = @lane"
        params["lane"] = lane
    return _render_spanner_sql(
        f"SELECT j.* FROM {table_name} j "
        "LEFT JOIN vertebra_queue_unique_keys u ON u.job_id = j.task_id "
        f"WHERE (u.unique_key = @key OR j.idempotency_key = @key){lane_filter} "
        "ORDER BY j.enqueued_at DESC LIMIT 1",
        params,
        is_pg=is_pg,
    )


def _build_reservation_for_update(*, key: str, is_pg: bool) -> tuple[str, Any]:
    return _render_spanner_sql(
        "SELECT unique_key, expires_at, job_id, task_name, created_at_ms "
        "FROM vertebra_queue_unique_keys WHERE unique_key = @key FOR UPDATE",
        {"key": key},
        is_pg=is_pg,
    )


def _build_insert_reservation(
    *, key: str, expires_at: float | None, job_id: str, task_name: str, created_at_ms: int, is_pg: bool
) -> tuple[str, Any]:
    return _render_spanner_sql(
        "INSERT INTO vertebra_queue_unique_keys (unique_key, expires_at, job_id, task_name, created_at_ms) "
        "VALUES (@key, @expires_at, @job_id, @task_name, @created_at_ms)",
        {
            "key": key,
            "expires_at": expires_at,
            "job_id": job_id,
            "task_name": task_name,
            "created_at_ms": created_at_ms,
        },
        is_pg=is_pg,
    )


def _build_update_reservation(
    *, key: str, expires_at: float | None, job_id: str, task_name: str, created_at_ms: int, is_pg: bool
) -> tuple[str, Any]:
    return _render_spanner_sql(
        "UPDATE vertebra_queue_unique_keys "
        "SET expires_at = @expires_at, job_id = @job_id, task_name = @task_name, created_at_ms = @created_at_ms "
        "WHERE unique_key = @key",
        {
            "key": key,
            "expires_at": expires_at,
            "job_id": job_id,
            "task_name": task_name,
            "created_at_ms": created_at_ms,
        },
        is_pg=is_pg,
        pg_order=("key", "expires_at", "job_id", "task_name", "created_at_ms"),
    )


def _build_get_reservation(*, key: str, now_ts: float, is_pg: bool) -> tuple[str, Any]:
    return _render_spanner_sql(
        "SELECT unique_key, job_id, task_name, created_at_ms "
        "FROM vertebra_queue_unique_keys "
        "WHERE unique_key = @key AND (expires_at IS NULL OR expires_at > @now_ts)",
        {"key": key, "now_ts": now_ts},
        is_pg=is_pg,
    )


def _build_reset_identity(*, key: str, expected_job_id: str | None, is_pg: bool) -> tuple[str, Any]:
    if expected_job_id is not None:
        return _render_spanner_sql(
            "DELETE FROM vertebra_queue_unique_keys WHERE unique_key = @key AND job_id = @expected_job_id",
            {"key": key, "expected_job_id": expected_job_id},
            is_pg=is_pg,
        )
    return _render_spanner_sql(
        "DELETE FROM vertebra_queue_unique_keys WHERE unique_key = @key",
        {"key": key},
        is_pg=is_pg,
    )


def _build_assign_worker_dml(
    table_name: str, *, shard_id: int, task_id: str, worker_id: str, attempt: int, is_pg: bool
) -> tuple[str, Any]:
    return _render_spanner_sql(
        f"UPDATE {table_name} SET worker_id = @worker_id, consumer_name = @worker_id "
        "WHERE shard_id = @shard_id AND task_id = @task_id AND attempt = @attempt AND status = 'running'",
        {"worker_id": worker_id, "shard_id": shard_id, "task_id": task_id, "attempt": attempt},
        is_pg=is_pg,
    )


def _build_touch_heartbeat_dml(
    table_name: str, *, shard_id: int, task_id: str, heartbeat_at_ms: int, is_pg: bool
) -> tuple[str, Any]:
    return _render_spanner_sql(
        f"UPDATE {table_name} SET heartbeat_at_ms = @heartbeat_at_ms "
        "WHERE shard_id = @shard_id AND task_id = @task_id AND status = 'running'",
        {"heartbeat_at_ms": heartbeat_at_ms, "shard_id": shard_id, "task_id": task_id},
        is_pg=is_pg,
    )


def _build_null_heartbeat_dml(table_name: str, *, shard_id: int, task_id: str, is_pg: bool) -> tuple[str, Any]:
    return _render_spanner_sql(
        f"UPDATE {table_name} SET heartbeat_at_ms = NULL WHERE shard_id = @shard_id AND task_id = @task_id",
        {"shard_id": shard_id, "task_id": task_id},
        is_pg=is_pg,
    )


def _build_interrupt_task_dml(
    table_name: str,
    *,
    shard_id: int,
    task_id: str,
    error: str | None,
    completed_at_ms: int,
    is_pg: bool,
) -> tuple[str, Any]:
    params: dict[str, Any] = {"shard_id": shard_id, "task_id": task_id, "completed_at_ms": completed_at_ms}
    if error is not None:
        params["error"] = error
        return _render_spanner_sql(
            f"UPDATE {table_name} SET status = 'cancelled', locked_until = NULL, worker_id = NULL, "
            "consumer_name = NULL, completed_at_ms = @completed_at_ms, error = @error, last_error = @error "
            "WHERE shard_id = @shard_id AND task_id = @task_id AND status IN ('pending', 'running')",
            params,
            is_pg=is_pg,
            pg_order=("shard_id", "task_id", "completed_at_ms", "error"),
        )
    return _render_spanner_sql(
        f"UPDATE {table_name} SET status = 'cancelled', locked_until = NULL, worker_id = NULL, "
        "consumer_name = NULL, completed_at_ms = @completed_at_ms "
        "WHERE shard_id = @shard_id AND task_id = @task_id AND status IN ('pending', 'running')",
        params,
        is_pg=is_pg,
        pg_order=("shard_id", "task_id", "completed_at_ms"),
    )


def _build_overdue_select(table_name: str, *, now_ms: int, limit: int, is_pg: bool) -> tuple[str, Any]:
    return _render_spanner_sql(
        f"SELECT shard_id, task_id FROM {table_name} "
        "WHERE status = 'pending' AND expires_at_ms IS NOT NULL AND expires_at_ms <= @now_ms "
        "ORDER BY expires_at_ms ASC LIMIT @limit FOR UPDATE",
        {"now_ms": now_ms, "limit": limit},
        is_pg=is_pg,
    )


def _build_expire_by_pk_dml(
    table_name: str, *, shard_id: int, task_id: str, now_ms: int, is_pg: bool
) -> tuple[str, Any]:
    return _render_spanner_sql(
        f"UPDATE {table_name} SET status = 'expired', locked_until = NULL, worker_id = NULL, "
        "consumer_name = NULL, completed_at_ms = @now_ms WHERE shard_id = @shard_id AND task_id = @task_id",
        {"shard_id": shard_id, "task_id": task_id, "now_ms": now_ms},
        is_pg=is_pg,
        pg_order=("shard_id", "task_id", "now_ms"),
    )


def _build_expire_overdue_dml(table_name: str, *, now_ms: int, is_pg: bool) -> tuple[str, Any]:
    return _render_spanner_sql(
        f"UPDATE {table_name} SET status = 'expired', locked_until = NULL, worker_id = NULL, "
        "consumer_name = NULL, completed_at_ms = @now_ms "
        "WHERE status = 'pending' AND expires_at_ms IS NOT NULL AND expires_at_ms <= @now_ms",
        {"now_ms": now_ms},
        is_pg=is_pg,
    )


def _build_next_due_query(table_name: str, *, lanes: list[str], now_ts: float, is_pg: bool) -> tuple[str, Any]:
    return _render_spanner_sql(
        f"SELECT MIN(scheduled_at) AS min_sched FROM {table_name} "
        "WHERE lane IN UNNEST(@lanes) AND status = 'pending' AND scheduled_at > @now_ts",
        {"lanes": lanes, "now_ts": now_ts},
        is_pg=is_pg,
    )
