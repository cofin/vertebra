"""Batched BigQuery agent analytics sink and runtime hook."""

import asyncio
import logging
import time
import uuid
from collections import deque
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any

import anyio
import msgspec

from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.schema import ToolCall, ToolResult
from vertebra.agent.core.validation import (
    require_positive_finite,
    require_positive_int,
    validate_resource_segment,
)
from vertebra.agent.gcp._transport import GcpJsonTransport
from vertebra.agent.gcp.auth import GCPAgentIdentityAuthProvider, GCPHookError
from vertebra.agent.hooks import BaseRuntimeHook, HookContext
from vertebra.agent.runtime import TurnResponse
from vertebra.agent.telemetry import AgentAuditEvent
from vertebra.telemetry.genai import (
    GEN_AI_AGENT_NAME,
    GEN_AI_TOOL_NAME,
    GEN_AI_USAGE_INPUT_TOKENS,
    GEN_AI_USAGE_OUTPUT_TOKENS,
)
from vertebra.utils.http_client import AsyncHttpClient, AsyncHttpRequester
from vertebra.utils.serializers import to_json_builtins

__all__ = (
    "BigQueryAgentAnalytics",
    "BigQueryAnalyticsRecord",
)

_LOGGER = logging.getLogger(__name__)


class BigQueryAnalyticsRecord(msgspec.Struct, frozen=True, kw_only=True):
    """Typed analytics row persisted to BigQuery ``tabledata.insertAll`` or a custom writer."""

    event_type: str
    """Normalized event category such as ``agent.run.completed`` or ``agent.tool.completed``."""
    timestamp: float
    """Unix epoch seconds when the event was recorded."""
    turn_id: str = ""
    """Conversation turn identifier associated with the event."""
    session_id: str = ""
    """Session identifier associated with the event."""
    agent_name: str = ""
    """Agent name executing the turn or tool."""
    status: str = "ok"
    """Outcome status string (``"ok"``, ``"error"``, or turn status)."""
    tool_name: str | None = None
    """Optional tool name for tool lifecycle events."""
    duration_ms: float | None = None
    """Optional execution duration in milliseconds."""
    input_tokens: int | None = None
    """Optional input token count reported for the turn."""
    output_tokens: int | None = None
    """Optional output token count reported for the turn."""
    attributes: dict[str, Any] = msgspec.field(default_factory=dict)
    """Structured event attributes serialized into the analytics row."""


class BigQueryAgentAnalytics(BaseRuntimeHook):
    """Buffer agent lifecycle events and flush batches via BigQuery ``insertAll`` or a custom writer."""

    def __init__(
        self,
        *,
        project: str,
        dataset: str,
        table: str,
        batch_size: int = 50,
        max_buffer_size: int = 1000,
        writer: Callable[[Sequence[BigQueryAnalyticsRecord]], Awaitable[None] | None] | None = None,
        auth_provider: GCPAgentIdentityAuthProvider | None = None,
        http_client: AsyncHttpClient | AsyncHttpRequester | None = None,
        endpoint_base: str = "https://bigquery.googleapis.com",
        timeout_s: float = 30.0,
    ) -> None:
        self.project: str = validate_resource_segment(project, "BigQueryAgentAnalytics.project")
        self.dataset: str = validate_resource_segment(dataset, "BigQueryAgentAnalytics.dataset")
        self.table: str = validate_resource_segment(table, "BigQueryAgentAnalytics.table")
        self.batch_size: int = require_positive_int(batch_size, "BigQueryAgentAnalytics.batch_size")
        self.max_buffer_size: int = require_positive_int(max_buffer_size, "BigQueryAgentAnalytics.max_buffer_size")
        cleaned_base = endpoint_base.strip().rstrip("/")
        if not cleaned_base:
            msg = "BigQueryAgentAnalytics.endpoint_base must not be empty"
            raise ValueError(msg)
        self.endpoint_base: str = cleaned_base
        self.writer = writer
        validated_timeout = require_positive_finite(timeout_s, "BigQueryAgentAnalytics.timeout_s")
        self._buffer: deque[_QueuedAnalyticsRow] = deque(maxlen=self.max_buffer_size)
        self._flush_lock: anyio.Lock = anyio.Lock()
        self._transport: GcpJsonTransport = GcpJsonTransport(
            auth_provider=auth_provider,
            http_client=http_client,
            timeout_s=validated_timeout,
        )

    @property
    def pending_count(self) -> int:
        """Return the number of analytics rows currently buffered."""
        return len(self._buffer)

    def record(self, event: AgentAuditEvent | BigQueryAnalyticsRecord) -> None:
        """Convert ``AgentAuditEvent`` if needed and append with a stable ``insertId`` to the bounded buffer."""
        row = _record_from_audit_event(event) if isinstance(event, AgentAuditEvent) else event
        self._buffer.append(_QueuedAnalyticsRow(insert_id=uuid.uuid4().hex, record=row))

    async def after_run(self, response: TurnResponse, ctx: HookContext) -> TurnResponse | None:
        """Record a completed turn event and auto-flush when ``batch_size`` is reached."""
        input_tokens = response.usage.input_tokens if response.usage is not None else None
        output_tokens = response.usage.output_tokens if response.usage is not None else None
        self.record(
            BigQueryAnalyticsRecord(
                event_type="agent.run.completed",
                timestamp=time.time(),
                turn_id=response.turn_id or ctx.turn_id,
                session_id=response.session_id or ctx.session_id,
                agent_name=response.agent_name or ctx.agent_name,
                status=response.status,
                input_tokens=input_tokens,
                output_tokens=output_tokens,
                attributes={
                    "tool_call_count": len(response.tool_calls),
                    "tool_result_count": len(response.tool_results),
                    "cost_usd": response.cost_usd,
                },
            )
        )
        await self._maybe_auto_flush()
        return None

    async def on_run_error(self, error: Exception, ctx: HookContext) -> TurnResponse | None:
        """Record an unhandled turn error event and auto-flush when ``batch_size`` is reached."""
        self.record(
            BigQueryAnalyticsRecord(
                event_type="agent.run.error",
                timestamp=time.time(),
                turn_id=ctx.turn_id,
                session_id=ctx.session_id,
                agent_name=ctx.agent_name,
                status="error",
                attributes={
                    "error_type": type(error).__name__,
                    "error_message": str(error),
                },
            )
        )
        await self._maybe_auto_flush()
        return None

    async def after_tool(self, call: ToolCall, result: ToolResult, ctx: HookContext) -> ToolResult | None:
        """Record a completed tool call event and auto-flush when ``batch_size`` is reached."""
        self.record(
            BigQueryAnalyticsRecord(
                event_type="agent.tool.completed",
                timestamp=time.time(),
                turn_id=ctx.turn_id,
                session_id=ctx.session_id,
                agent_name=ctx.agent_name,
                status="error" if result.is_error else "ok",
                tool_name=call.name,
                attributes={
                    "call_id": call.id,
                    "is_error": result.is_error,
                },
            )
        )
        await self._maybe_auto_flush()
        return None

    async def on_tool_error(self, call: ToolCall, error: Exception, ctx: HookContext) -> ToolResult | None:
        """Record a tool execution error event and auto-flush when ``batch_size`` is reached."""
        self.record(
            BigQueryAnalyticsRecord(
                event_type="agent.tool.error",
                timestamp=time.time(),
                turn_id=ctx.turn_id,
                session_id=ctx.session_id,
                agent_name=ctx.agent_name,
                status="error",
                tool_name=call.name,
                attributes={
                    "call_id": call.id,
                    "error_type": type(error).__name__,
                    "error_message": str(error),
                },
            )
        )
        await self._maybe_auto_flush()
        return None

    async def flush(self) -> int:
        """Atomically drain buffered rows in ``batch_size`` chunks and write them to BigQuery or custom ``writer``."""
        async with self._flush_lock:
            if not self._buffer:
                return 0
            queued = list(self._buffer)
            self._buffer.clear()

            flushed = 0
            offset = 0
            while offset < len(queued):
                chunk = queued[offset : offset + self.batch_size]
                remaining = queued[offset + self.batch_size :]
                try:
                    failed_rows = await self._write_chunk(chunk)
                except BaseException:
                    self._restore_rows([*chunk, *remaining])
                    raise
                if failed_rows:
                    self._restore_rows([*failed_rows, *remaining])
                    msg = f"BigQuery insertAll reported {len(failed_rows)} row error(s)"
                    raise GCPHookError(msg, status_code=200, service="bigquery")
                flushed += len(chunk)
                offset += self.batch_size

            return flushed

    async def aclose(self) -> None:
        """Flush any remaining buffered rows and always close owned HTTP transport."""
        try:
            await self.flush()
        finally:
            await self._transport.aclose()

    def _restore_rows(self, failed_batch: Sequence["_QueuedAnalyticsRow"]) -> None:
        combined = [*failed_batch, *self._buffer]
        if len(combined) > self.max_buffer_size:
            combined = combined[-self.max_buffer_size :]
        self._buffer.clear()
        self._buffer.extend(combined)

    async def _maybe_auto_flush(self) -> None:
        if len(self._buffer) < self.batch_size:
            return
        try:
            await self.flush()
        except (asyncio.CancelledError, anyio.get_cancelled_exc_class()):
            raise
        except Exception:
            _LOGGER.warning("BigQueryAgentAnalytics auto-flush failed; rows retained for retry", exc_info=True)

    async def _write_chunk(self, chunk: Sequence["_QueuedAnalyticsRow"]) -> list["_QueuedAnalyticsRow"]:
        if self.writer is not None:
            await maybe_await(self.writer(tuple(item.record for item in chunk)))
            return []
        url = (
            f"{self.endpoint_base}/bigquery/v2/projects/{self.project}"
            f"/datasets/{self.dataset}/tables/{self.table}/insertAll"
        )
        payload = {
            "kind": "bigquery#tableDataInsertAllRequest",
            "rows": [{"insertId": item.insert_id, "json": to_json_builtins(item.record)} for item in chunk],
        }
        decoded = await self._transport.post_json(url, payload, service="bigquery")
        insert_errors = decoded.get("insertErrors")
        if not isinstance(insert_errors, list) or not insert_errors:
            return []
        failed_indices: set[int] = set()
        for entry in insert_errors:
            if not isinstance(entry, Mapping):
                return list(chunk)
            idx = entry.get("index")
            if isinstance(idx, bool) or not isinstance(idx, int) or idx < 0 or idx >= len(chunk):
                return list(chunk)
            failed_indices.add(idx)
        return [chunk[idx] for idx in sorted(failed_indices)]


class _QueuedAnalyticsRow(msgspec.Struct, frozen=True, kw_only=True):
    """Buffered analytics row paired with a stable BigQuery ``insertId``."""

    insert_id: str
    record: BigQueryAnalyticsRecord


def _record_from_audit_event(event: AgentAuditEvent) -> BigQueryAnalyticsRecord:
    attrs = dict(event.attributes)
    if event.trace_id and "trace_id" not in attrs:
        attrs["trace_id"] = event.trace_id
    if event.span_id and "span_id" not in attrs:
        attrs["span_id"] = event.span_id
    if event.parent_span_id is not None and "parent_span_id" not in attrs:
        attrs["parent_span_id"] = event.parent_span_id

    turn_id = str(attrs.get("agent.turn_id") or attrs.get("turn_id") or "")
    session_id = str(attrs.get("agent.session_id") or attrs.get("session_id") or "")
    agent_name = str(attrs.get(GEN_AI_AGENT_NAME) or attrs.get("agent_name") or "")
    raw_tool = attrs.get(GEN_AI_TOOL_NAME) or attrs.get("tool_name")
    tool_name = str(raw_tool) if raw_tool is not None else None
    raw_in = attrs.get(GEN_AI_USAGE_INPUT_TOKENS, attrs.get("input_tokens"))
    raw_out = attrs.get(GEN_AI_USAGE_OUTPUT_TOKENS, attrs.get("output_tokens"))
    input_tokens = int(raw_in) if isinstance(raw_in, int) and not isinstance(raw_in, bool) else None
    output_tokens = int(raw_out) if isinstance(raw_out, int) and not isinstance(raw_out, bool) else None
    duration_ms = event.duration_ns / 1_000_000.0 if event.duration_ns > 0 else None

    return BigQueryAnalyticsRecord(
        event_type=event.event_type,
        timestamp=event.timestamp,
        turn_id=turn_id,
        session_id=session_id,
        agent_name=agent_name,
        status=event.status,
        tool_name=tool_name,
        duration_ms=duration_ms,
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        attributes=attrs,
    )
