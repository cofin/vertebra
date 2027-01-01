"""AgentChatController implementing SSE chat, turns, background execution, and session management.

This module provides the HTTP and SSE controller endpoints for multi-turn agent conversations,
supporting streaming chat, synchronous turns, background queued turns with Last-Event-ID replay,
human-in-the-loop confirmation gates, and owner-isolated session histories.
"""

import asyncio
import logging
import time
import uuid
from collections import deque
from collections.abc import AsyncGenerator, AsyncIterable, AsyncIterator, Mapping
from contextlib import aclosing
from typing import Any, Final, Literal
from urllib.parse import quote, unquote

import msgspec

from vertebra.agent.agents import AgentMessage
from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.schema import ToolCall
from vertebra.agent.core.sse import SseFrame, SseStreamBroker
from vertebra.agent.core.sse_cache import CacheSseStreamBroker
from vertebra.agent.core.stream_host import StreamHostMixin
from vertebra.agent.core.validation import require_positive_int
from vertebra.agent.providers.types import ServiceTier
from vertebra.agent.runtime import (
    GENERATION_OPTIONS_CONTEXT_KEY,
    AgentRuntime,
    AgentStreamFrame,
    GenerationOptions,
    TurnRequest,
    TurnResponse,
)
from vertebra.agent.sessions import ANONYMOUS_OWNER, AgentSessionStore, MemorySessionStore
from vertebra.cache import AsyncCacheStore, SyncCacheStore
from vertebra.cache.keys import resolve_relative_key_prefix
from vertebra.framework.queues.base import TaskDef
from vertebra.framework.queues.service import QueueService
from vertebra.framework.realtime.streams import HubStreamBroker, StreamBody, resolve_stream_broker
from vertebra.telemetry.genai import GenAiUsage
from vertebra.utils.serializers import decode_json, encode_json_bytes, to_json_builtins
from vertebra.utils.validation import FrozenDict

__all__ = [
    "AgentChatController",
    "ChatRequest",
    "ConfirmationDecisionRequest",
    "QueuedTurnTicket",
    "SessionHistory",
    "SessionNotFoundError",
    "TurnResult",
    "WorkflowResumeRequest",
    "agent_turn_channel",
]

_TERMINAL_EVENTS = frozenset({"done", "error", "confirmation_required"})
_PRIVATE_MESSAGE_FIELDS = ("provider_replay", "pending_agent", "pending_confirmation", "pending_approvals")
_TURN_OWNER_KEY_PREFIX: Final = "vtb:agent:turn_owner:"
_LOGGER = logging.getLogger(__name__)


def agent_turn_channel(turn_id: str, *, owner: str | None = None) -> str:
    """Build an owner-scoped channel name for an agent turn stream.

    Args:
        turn_id: Server-generated turn identifier.
        owner: Canonical caller owner key; defaults to ``"anonymous"`` when absent or blank.

    Returns:
        Percent-encoded channel topic isolating turns across callers.
    """
    resolved_owner = owner.strip() if isinstance(owner, str) and owner.strip() else ANONYMOUS_OWNER
    return f"agent:turn:{quote(resolved_owner, safe='')}:{quote(turn_id, safe='')}"


class SessionNotFoundError(Exception):
    """Raised when an agent session is not found or owner access is unauthorized."""


class ChatRequest(msgspec.Struct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Request payload for starting or continuing an agent conversation turn."""

    message: str
    """User message text for the agent turn."""
    session_id: str | None = None
    """Optional caller-selected session identifier."""
    agent_name: str | None = None
    """Optional target agent name when running against an `AgentGroup`."""
    confirmation_token: str | None = None
    """Optional approval token resuming a gated tool execution."""
    metadata: dict[str, Any] = msgspec.field(default_factory=dict)
    """Arbitrary caller metadata attached to the turn request."""
    dynamic_context: dict[str, Any] | None = None
    """Optional caller-supplied dynamic context, ignored unless `allow_client_dynamic_context=True`."""
    generation_options: GenerationOptions | None = None
    """Optional per-turn generation controls forwarded to `TurnRequest`."""
    service_tier: ServiceTier | None = None
    """Optional per-turn provider service tier forwarded to `TurnRequest`."""


class TurnResult(msgspec.Struct, frozen=True, kw_only=True):
    """Synchronous outcome of an agent turn."""

    session_id: str
    turn_id: str
    agent_name: str
    response: str
    tool_calls: tuple[ToolCall, ...] = ()
    usage: GenAiUsage | None = None
    confirmation_token: str | None = None
    status: Literal["completed", "confirmation_required", "budget_exceeded", "cancelled", "error"] = "completed"


class QueuedTurnTicket(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Response payload returned when a turn is enqueued for background processing."""

    turn_id: str
    session_id: str
    stream_url: str
    status: str = "queued"


class ConfirmationDecisionRequest(msgspec.Struct, frozen=True, gc=False, kw_only=True, forbid_unknown_fields=True):
    """Payload to approve or reject a pending human-in-the-loop confirmation ticket."""

    decision: Literal["approve", "reject"] = "approve"
    reason: str | None = None


class WorkflowResumeRequest(msgspec.Struct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Payload to resume a paused workflow run on a pending interrupt."""

    interrupt_id: str
    """Identifier of the pending workflow interrupt to resolve."""
    response: Any = None
    """Caller response payload validated against the interrupt schema."""


class SessionHistory(msgspec.Struct, frozen=True, kw_only=True):
    """Conversation history for an owner-scoped agent session."""

    session_id: str
    owner: str
    messages: tuple[AgentMessage, ...] = ()


class AgentChatController(StreamHostMixin):
    """Controller providing unified HTTP, SSE, and session operations for AgentRuntime.

    Calling ``mark_native_mount()`` allows turn streams served through native Vertebra routes
    to use the ingress hub; calling ``require_python_streams()`` keeps turn streams in Python
    when a Python host also serves this controller.
    """

    def __init__(
        self,
        runtime: AgentRuntime,
        session_store: AgentSessionStore | None = None,
        *,
        base_path: str = "/agent",
        queue_service: Any = None,
        stream_broker: SseStreamBroker | None = None,
        cache_store: SyncCacheStore | AsyncCacheStore | None = None,
        turn_task_name: str = "vertebra.agent.turn",
        allow_client_dynamic_context: bool = False,
        workflow_engine: Any = None,
        max_queued_turns: int = 10_000,
    ) -> None:
        self.runtime = runtime
        self.session_store = session_store if session_store is not None else MemorySessionStore()
        self.base_path = base_path.rstrip("/")
        self.queue_service = queue_service
        self.turn_task_name = turn_task_name
        self.allow_client_dynamic_context = bool(allow_client_dynamic_context)
        self.workflow_engine = workflow_engine
        self._max_queued_turns = require_positive_int(max_queued_turns, "max_queued_turns")
        self._cache_store = cache_store
        self._configured_broker = stream_broker
        self._resolved_broker: SseStreamBroker | None = None
        self._native_mount = False
        self._python_streams = False
        self._queued_turns: dict[str, _QueuedTurn] = {}
        self._expiring_turns: deque[tuple[float, str]] = deque()
        self._background_tasks: set[asyncio.Task[None]] = set()
        if isinstance(queue_service, QueueService) and self.turn_task_name not in queue_service.registered_tasks:
            queue_service.register(TaskDef(name=self.turn_task_name, fn=self.execute_queued_turn, lane="agent"))

    @property
    def stream_broker(self) -> SseStreamBroker:
        """Broker for queued turn streams, resolved on first use inside a worker.

        A configured broker wins; a controller served only by native routes uses the
        ingress hub when its transport is ready; otherwise ``SseStreamBroker``.
        """
        broker = self._resolved_broker
        if broker is None:
            sync_cache = self._cache_store if isinstance(self._cache_store, SyncCacheStore) else None
            broker = self._resolved_broker = resolve_stream_broker(
                self._configured_broker,
                namespace="turn",
                native_mount=self._native_mount and not self._python_streams,
                cache_store=sync_cache,
            )
        return broker

    async def chat(
        self,
        request: ChatRequest,
        *,
        context: AgentContext | None = None,
    ) -> AsyncIterable[bytes]:
        """Stream conversational agent responses as Server-Sent Events."""
        context = context or AgentContext.current()
        owner = self._resolve_owner(context)
        session_id = request.session_id or f"sess_{uuid.uuid4().hex[:12]}"

        async def _generator() -> AsyncIterator[bytes]:
            async with aclosing(self._stream_turn(request, owner, session_id, context=context)) as frames:
                async for frame in frames:
                    yield frame.encode()

        return _generator()

    async def turns(
        self,
        request: ChatRequest,
        *,
        context: AgentContext | None = None,
    ) -> TurnResult:
        """Execute a complete conversational turn synchronously."""
        context = context or AgentContext.current()
        owner = self._resolve_owner(context)
        session_id = request.session_id or f"sess_{uuid.uuid4().hex[:12]}"

        async with self.session_store.lock(owner, session_id):
            turn_req = await self._load_turn(request, owner, session_id)
            response = await self.runtime.run_turn(turn_req, context=context)
            await self.session_store.save(owner, session_id, response.messages)
        await _flush_session(self.session_store, owner, session_id)

        return TurnResult(
            session_id=session_id,
            turn_id=response.turn_id,
            agent_name=response.agent_name,
            response=response.response,
            tool_calls=response.tool_calls,
            usage=response.usage,
            confirmation_token=response.confirmation_token,
            status=response.status,
        )

    async def turns_async(
        self,
        request: ChatRequest,
        *,
        context: AgentContext | None = None,
    ) -> QueuedTurnTicket:
        """Enqueue a background turn through ``queue_service`` or a local task and return its stream ticket."""
        context = context or AgentContext.current()
        owner = self._resolve_owner(context)
        session_id = request.session_id or f"sess_{uuid.uuid4().hex[:12]}"
        turn_id = f"turn_{uuid.uuid4().hex[:12]}"
        self._prune_streams()
        broker = self.stream_broker

        if self.queue_service is not None:
            owner_store = self._resolve_turn_owner_store(broker)
            shared_broker = self._is_shared_stream_broker(broker)
            if owner_store is not None:
                await self._store_turn_owner(owner_store, turn_id, owner)
            if owner_store is None or not shared_broker:
                self._record_queued_turn(turn_id, owner, schedule_expiry=True)
                broker.open_topic(turn_id, owner_id=owner)
            elif isinstance(broker, HubStreamBroker):
                broker.open_topic(turn_id, owner_id=owner)

            payload: dict[str, Any] = {
                "turn_id": turn_id,
                "session_id": session_id,
                "owner": owner,
                "request": msgspec.to_builtins(request),
                "context": _serialize_context(context),
            }
            try:
                await self.queue_service.enqueue(self.turn_task_name, payload=payload)
            except BaseException:
                self._queued_turns.pop(turn_id, None)
                if owner_store is not None:
                    await self._delete_turn_owner(owner_store, turn_id)
                raise
        else:
            queued = self._record_queued_turn(turn_id, owner)
            broker.open_topic(turn_id, owner_id=owner)

            async def _background_task() -> None:
                await self._run_turn_to_broker(
                    request,
                    owner,
                    session_id,
                    turn_id=turn_id,
                    context=context,
                    queued=queued,
                )

            task = asyncio.create_task(_background_task())
            self._background_tasks.add(task)
            task.add_done_callback(self._background_tasks.discard)

        return QueuedTurnTicket(
            turn_id=turn_id,
            session_id=session_id,
            stream_url=f"{self.base_path}/turns/{turn_id}/stream",
        )

    async def execute_queued_turn(self, payload: Mapping[str, Any] | bytes | str) -> None:
        """Execute a serialized queued turn payload and publish its SSE frames to the stream broker."""
        raw = decode_json(payload) if isinstance(payload, (bytes, str)) else payload
        if not isinstance(raw, Mapping):
            raise ValueError("Queued turn payload must be a mapping or JSON object")
        turn_id = str(raw["turn_id"])
        session_id = str(raw["session_id"])
        request = msgspec.convert(raw["request"], ChatRequest)
        context = _deserialize_context(raw.get("context"))
        owner = str(raw.get("owner") or self._resolve_owner(context))
        self._prune_streams()
        queued = self._queued_turns.get(turn_id)
        if queued is None:
            queued = self._record_queued_turn(turn_id, owner)
        self.stream_broker.open_topic(turn_id, owner_id=owner)
        await self._run_turn_to_broker(
            request,
            owner,
            session_id,
            turn_id=turn_id,
            context=context,
            queued=queued,
        )

    async def get_turn_stream(
        self,
        turn_id: str,
        last_event_id: str | None = None,
        *,
        context: AgentContext | None = None,
    ) -> StreamBody:
        """Attach an owner-scoped turn stream with Last-Event-ID replay.

        The broker replays the retained frames, or those after ``last_event_id``,
        and ends after the terminal frame on every transport.
        """
        self._prune_streams()
        owner = self._resolve_owner(context)
        broker = self.stream_broker
        queued = self._queued_turns.get(turn_id)
        if queued is not None:
            if queued.owner != owner:
                raise SessionNotFoundError(f"Turn '{turn_id}' not found")
        else:
            if self.queue_service is None or not self._is_shared_stream_broker(broker):
                raise SessionNotFoundError(f"Turn '{turn_id}' not found")
            owner_store = self._resolve_turn_owner_store(broker)
            if owner_store is None:
                raise SessionNotFoundError(f"Turn '{turn_id}' not found")
            stored_owner = await self._load_turn_owner(owner_store, turn_id)
            if stored_owner is None or stored_owner != owner:
                raise SessionNotFoundError(f"Turn '{turn_id}' not found")
        return await broker.attach_async(
            turn_id,
            owner_id=owner,
            replay="cursor" if last_event_id else "retained",
            cursor=last_event_id or "",
        )

    async def decide_confirmation(
        self,
        token: str,
        decision: ConfirmationDecisionRequest,
        *,
        context: AgentContext | None = None,
    ) -> dict[str, Any]:
        """Approve or reject a human-in-the-loop tool execution ticket."""
        context = context or AgentContext.current()
        owner = context.identity.owner_key() if context is not None else None
        if decision.decision == "approve":
            success = await self.runtime.confirmation_gate.approve(token, owner_id=owner)
        else:
            success = await self.runtime.confirmation_gate.reject(token, reason=decision.reason or "", owner_id=owner)

        if not success:
            raise SessionNotFoundError(f"Confirmation ticket '{token}' not found or owner unauthorized")

        return {"status": "ok", "decision": decision.decision, "token": token}

    async def resume_workflow(
        self,
        run_id: str,
        request: WorkflowResumeRequest,
        *,
        context: AgentContext | None = None,
    ) -> dict[str, Any]:
        """Resume a paused graph workflow run with an interrupt response payload."""
        context = context or AgentContext.current()
        if self.workflow_engine is None:
            raise SessionNotFoundError(f"Workflow run '{run_id}' not found")
        try:
            res = await self.workflow_engine.resume(
                run_id,
                request.interrupt_id,
                request.response,
                context=context,
            )
        except LookupError as err:
            raise SessionNotFoundError(f"Workflow run '{run_id}' not found") from err
        return {
            "status": "ok",
            "run_id": run_id,
            "interrupt_id": request.interrupt_id,
            "workflow_status": res.status,
            "output": to_json_builtins(res.last_output),
            "completed_nodes": list(res.completed_nodes),
            "pending_interrupts": to_json_builtins(list(res.pending_interrupts.values())),
        }

    async def aclose(self) -> None:
        """Cancel and await local background tasks and flush buffered session stores."""
        tasks = list(self._background_tasks)
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        await _flush_session(self.session_store)

    async def get_session(
        self,
        session_id: str,
        *,
        context: AgentContext | None = None,
    ) -> SessionHistory:
        """Retrieve conversation history for an owner-scoped session."""
        owner = self._resolve_owner(context)
        messages = await self.session_store.load(owner, session_id)
        if messages is None:
            raise SessionNotFoundError(f"Session '{session_id}' not found for owner '{owner}'")
        public_messages = tuple(
            msgspec.structs.replace(
                message, provider_replay=None, pending_agent=None, pending_confirmation=None, pending_approvals=()
            )
            if any(getattr(message, field) for field in _PRIVATE_MESSAGE_FIELDS)
            else message
            for message in messages
        )
        return SessionHistory(session_id=session_id, owner=owner, messages=public_messages)

    async def delete_session(
        self,
        session_id: str,
        *,
        context: AgentContext | None = None,
    ) -> None:
        """Delete conversation history for an owner-scoped session."""
        owner = self._resolve_owner(context)
        async with self.session_store.lock(owner, session_id):
            await self.session_store.delete(owner, session_id)

    async def handle_request(
        self,
        method: str,
        path: str,
        headers: Mapping[str, str],
        body: bytes,
        context: AgentContext | None = None,
    ) -> tuple[int, dict[str, str], bytes | AsyncIterable[bytes] | StreamBody]:
        """Dispatch HTTP requests to appropriate chat, turn, or session endpoints."""
        normalized_path = path.rstrip("/")
        prefix = self.base_path

        if method == "POST" and normalized_path == f"{prefix}/chat":
            try:
                raw = decode_json(body)
                req = msgspec.convert(raw, ChatRequest)
            except (msgspec.ValidationError, msgspec.DecodeError, ValueError):
                return (
                    400,
                    {"content-type": "application/json"},
                    encode_json_bytes({"error": "bad_request", "message": "Invalid chat request payload"}),
                )
            stream_iter = await self.chat(req, context=context)
            resp_headers = {
                "content-type": "text/event-stream",
                "cache-control": "no-cache",
                "connection": "keep-alive",
            }
            return 200, resp_headers, stream_iter

        if method == "POST" and normalized_path == f"{prefix}/turns":
            try:
                raw = decode_json(body)
                req = msgspec.convert(raw, ChatRequest)
            except (msgspec.ValidationError, msgspec.DecodeError, ValueError):
                return (
                    400,
                    {"content-type": "application/json"},
                    encode_json_bytes({"error": "bad_request", "message": "Invalid turn request payload"}),
                )
            result = await self.turns(req, context=context)
            resp_headers = {"content-type": "application/json"}
            return 200, resp_headers, encode_json_bytes(result)

        if method == "POST" and normalized_path == f"{prefix}/turns/async":
            try:
                raw = decode_json(body)
                req = msgspec.convert(raw, ChatRequest)
            except (msgspec.ValidationError, msgspec.DecodeError, ValueError):
                return (
                    400,
                    {"content-type": "application/json"},
                    encode_json_bytes({"error": "bad_request", "message": "Invalid queued turn request payload"}),
                )
            ticket = await self.turns_async(req, context=context)
            resp_headers = {"content-type": "application/json"}
            return 202, resp_headers, encode_json_bytes(ticket)

        if method == "GET" and normalized_path.startswith(f"{prefix}/turns/") and normalized_path.endswith("/stream"):
            parts = normalized_path[len(f"{prefix}/turns/") :].split("/")
            if len(parts) == 2 and parts[1] == "stream":
                turn_id = parts[0]
                last_event_id = headers.get("last-event-id") or headers.get("Last-Event-ID")
                try:
                    turn_stream = await self.get_turn_stream(turn_id, last_event_id=last_event_id, context=context)
                except SessionNotFoundError as err:
                    err_payload = {"error": "not_found", "message": str(err)}
                    return 404, {"content-type": "application/json"}, encode_json_bytes(err_payload)
                resp_headers = {
                    "content-type": "text/event-stream",
                    "cache-control": "no-cache",
                    "connection": "keep-alive",
                }
                return 200, resp_headers, turn_stream

        if method == "POST" and normalized_path.startswith(f"{prefix}/confirmations/"):
            token = normalized_path[len(f"{prefix}/confirmations/") :]
            try:
                raw = decode_json(body) if body else {}
                dec_req = msgspec.convert(raw, ConfirmationDecisionRequest)
            except (msgspec.ValidationError, msgspec.DecodeError, ValueError):
                return (
                    400,
                    {"content-type": "application/json"},
                    encode_json_bytes({"error": "bad_request", "message": "Invalid confirmation request payload"}),
                )
            try:
                res = await self.decide_confirmation(token, dec_req, context=context)
                return 200, {"content-type": "application/json"}, encode_json_bytes(res)
            except SessionNotFoundError as err:
                err_payload = {"error": "not_found", "message": str(err)}
                return 404, {"content-type": "application/json"}, encode_json_bytes(err_payload)

        workflows_prefix = f"{prefix}/workflows/"
        if method == "POST" and normalized_path.startswith(workflows_prefix) and normalized_path.endswith("/resume"):
            raw_run_id = normalized_path[len(workflows_prefix) : -len("/resume")]
            if raw_run_id and "/" not in raw_run_id:
                run_id = unquote(raw_run_id)
                try:
                    raw = decode_json(body)
                    resume_req = msgspec.convert(raw, WorkflowResumeRequest)
                except (msgspec.ValidationError, msgspec.DecodeError, ValueError):
                    return (
                        400,
                        {"content-type": "application/json"},
                        encode_json_bytes(
                            {"error": "bad_request", "message": "Invalid workflow resume request payload"}
                        ),
                    )
                try:
                    res = await self.resume_workflow(run_id, resume_req, context=context)
                    return 200, {"content-type": "application/json"}, encode_json_bytes(res)
                except SessionNotFoundError as err:
                    err_payload = {"error": "not_found", "message": str(err)}
                    return 404, {"content-type": "application/json"}, encode_json_bytes(err_payload)
                except ValueError as err:
                    err_payload = {"error": "bad_request", "message": str(err)}
                    return 400, {"content-type": "application/json"}, encode_json_bytes(err_payload)

        if normalized_path.startswith(f"{prefix}/sessions/"):
            session_id = normalized_path[len(f"{prefix}/sessions/") :]
            if method == "GET":
                try:
                    history = await self.get_session(session_id, context=context)
                    payload = msgspec.to_builtins(history)
                    for message in payload["messages"]:
                        for field in _PRIVATE_MESSAGE_FIELDS:
                            message.pop(field, None)
                    return 200, {"content-type": "application/json"}, encode_json_bytes(payload)
                except SessionNotFoundError as err:
                    err_payload = {"error": "not_found", "message": str(err)}
                    return 404, {"content-type": "application/json"}, encode_json_bytes(err_payload)
            if method == "DELETE":
                await self.delete_session(session_id, context=context)
                return 204, {}, b""

        return 404, {"content-type": "application/json"}, b'{"error": "not_found"}'

    @property
    def _replay_ttl_seconds(self) -> float | None:
        broker = self.stream_broker
        return broker.ttl_seconds if isinstance(broker, CacheSseStreamBroker | HubStreamBroker) else 3600.0

    async def _load_turn(
        self,
        request: ChatRequest,
        owner: str,
        session_id: str,
        turn_id: str | None = None,
    ) -> TurnRequest:
        history = await self.session_store.load(owner, session_id) or []
        return TurnRequest(
            session_id=session_id,
            turn_id=turn_id,
            message=request.message,
            agent_name=request.agent_name,
            confirmation_token=request.confirmation_token,
            history=tuple(history),
            metadata=request.metadata,
            dynamic_context=request.dynamic_context if self.allow_client_dynamic_context else None,
            generation_options=request.generation_options,
            service_tier=request.service_tier,
        )

    async def _stream_turn(
        self,
        request: ChatRequest,
        owner: str,
        session_id: str,
        *,
        turn_id: str | None = None,
        context: AgentContext | None = None,
    ) -> AsyncGenerator[SseFrame]:
        terminal: SseFrame | None = None
        async with self.session_store.lock(owner, session_id):
            turn_req = await self._load_turn(request, owner, session_id, turn_id)

            async def _persist(response: TurnResponse) -> None:
                await self.session_store.save(owner, session_id, response.messages)

            frame_idx = 0
            async with aclosing(self.runtime.stream_turn(turn_req, context=context, on_complete=_persist)) as frames:
                async for frame in frames:
                    frame_idx += 1
                    sse_frame = frame.to_sse_frame(str(frame_idx))
                    if sse_frame.event in _TERMINAL_EVENTS:
                        terminal = sse_frame
                        break
                    yield sse_frame

        await _flush_session(self.session_store, owner, session_id)
        if terminal is not None:
            yield terminal

    async def _run_turn_to_broker(
        self,
        request: ChatRequest,
        owner: str,
        session_id: str,
        *,
        turn_id: str,
        context: AgentContext | None,
        queued: "_QueuedTurn",
    ) -> None:
        broker = self.stream_broker
        frame_idx = 0
        try:
            async with aclosing(
                self._stream_turn(request, owner, session_id, turn_id=turn_id, context=context)
            ) as frames:
                async for frame in frames:
                    frame_idx += 1
                    terminal = frame.event in _TERMINAL_EVENTS
                    if terminal:
                        queued.terminal = frame
                    broker.publish(turn_id, frame, terminal=terminal)
        except (Exception, asyncio.CancelledError) as exc:
            if queued.terminal is None:
                queued.terminal = AgentStreamFrame(
                    turn_id=turn_id,
                    event_type="error",
                    agent_name=request.agent_name or "",
                    text="Agent turn was cancelled" if isinstance(exc, asyncio.CancelledError) else "Agent turn failed",
                ).to_sse_frame(str(frame_idx + 1))
                broker.publish(turn_id, queued.terminal, terminal=True)
            if isinstance(exc, asyncio.CancelledError):
                raise
            _LOGGER.warning("Agent turn %s failed (%s)", turn_id, type(exc).__name__)
        finally:
            if self._replay_ttl_seconds is not None and self._queued_turns.get(turn_id) is queued:
                queued.expires_at = time.monotonic() + self._replay_ttl_seconds
                self._expiring_turns.append((queued.expires_at, turn_id))

    def _resolve_turn_owner_store(self, broker: SseStreamBroker) -> SyncCacheStore | AsyncCacheStore | None:
        if self._cache_store is not None:
            return self._cache_store
        if isinstance(broker, CacheSseStreamBroker):
            return broker._store
        if isinstance(broker, HubStreamBroker) and broker.shared_store is not None:
            return broker.shared_store
        return None

    def _is_shared_stream_broker(self, broker: SseStreamBroker) -> bool:
        return isinstance(broker, CacheSseStreamBroker) or (
            isinstance(broker, HubStreamBroker) and (broker.shared_store is not None or self._cache_store is not None)
        )

    @staticmethod
    def _turn_owner_key(store: SyncCacheStore | AsyncCacheStore, turn_id: str) -> str:
        prefix = resolve_relative_key_prefix(store, _TURN_OWNER_KEY_PREFIX, owns_store=False)
        return f"{prefix}{turn_id}"

    async def _store_turn_owner(
        self,
        store: SyncCacheStore | AsyncCacheStore,
        turn_id: str,
        owner: str,
    ) -> None:
        key = self._turn_owner_key(store, turn_id)
        value = owner.encode("utf-8")
        ttl = self._replay_ttl_seconds
        if isinstance(store, AsyncCacheStore):
            await store.set(key, value, ttl=ttl)
            return
        if store.scheme in ("memory", "shm"):
            store.set(key, value, ttl=ttl)
            return
        await asyncio.to_thread(store.set, key, value, ttl=ttl)

    async def _delete_turn_owner(
        self,
        store: SyncCacheStore | AsyncCacheStore,
        turn_id: str,
    ) -> None:
        key = self._turn_owner_key(store, turn_id)
        if isinstance(store, AsyncCacheStore):
            await store.delete(key)
            return
        if store.scheme in ("memory", "shm"):
            store.delete(key)
            return
        await asyncio.to_thread(store.delete, key)

    async def _load_turn_owner(
        self,
        store: SyncCacheStore | AsyncCacheStore,
        turn_id: str,
    ) -> str | None:
        key = self._turn_owner_key(store, turn_id)
        if isinstance(store, AsyncCacheStore):
            raw = await store.get(key)
        elif store.scheme in ("memory", "shm"):
            raw = store.get(key)
        else:
            raw = await asyncio.to_thread(store.get, key)
        if raw is None:
            return None
        return raw.decode("utf-8")

    def _record_queued_turn(
        self,
        turn_id: str,
        owner: str,
        *,
        schedule_expiry: bool = False,
    ) -> "_QueuedTurn":
        queued = _QueuedTurn(owner=owner)
        if schedule_expiry and self._replay_ttl_seconds is not None:
            queued.expires_at = time.monotonic() + self._replay_ttl_seconds
            self._expiring_turns.append((queued.expires_at, turn_id))
        self._queued_turns[turn_id] = queued
        while len(self._queued_turns) > self._max_queued_turns:
            oldest_turn_id = next(iter(self._queued_turns))
            self._queued_turns.pop(oldest_turn_id, None)
            self.stream_broker.close_session(oldest_turn_id)
        return queued

    def _prune_streams(self) -> None:
        """Close finished turn streams whose replay window has passed, oldest deadline first."""
        expiring = self._expiring_turns
        if not expiring:
            return
        now = time.monotonic()
        while expiring and expiring[0][0] <= now:
            deadline, turn_id = expiring.popleft()
            queued = self._queued_turns.get(turn_id)
            if queued is not None and queued.expires_at == deadline:
                self._queued_turns.pop(turn_id, None)
                self.stream_broker.close_session(turn_id)

    def _resolve_owner(self, context: AgentContext | None) -> str:
        ctx = context or AgentContext.current()
        if ctx is not None:
            owner = ctx.identity.owner_key()
            if owner:
                return owner
        return ANONYMOUS_OWNER


def _serialize_context(context: AgentContext | None) -> dict[str, Any] | None:
    if context is None:
        return None
    data: dict[str, Any] = {
        "identity": msgspec.to_builtins(context.identity),
        "session_id": context.session_id,
        "turn_id": context.turn_id,
    }
    if context.metadata:
        data["metadata"] = msgspec.to_builtins(context.metadata)
    if context.meta is not None:
        data["meta"] = msgspec.to_builtins(dict(context.meta))
    return data


def _deserialize_context(raw: Any) -> AgentContext | None:
    if raw is None:
        return None
    if not isinstance(raw, Mapping):
        raise ValueError("Queued turn context must be a mapping when provided")
    raw_identity = raw.get("identity")
    identity = msgspec.convert(raw_identity, CallerIdentity) if raw_identity is not None else CallerIdentity()
    if type(identity.additional_claims) is not FrozenDict:
        identity = msgspec.structs.replace(
            identity,
            additional_claims=FrozenDict(identity.additional_claims),
        )
    raw_metadata = raw.get("metadata")
    metadata: dict[str, Any] | None = None
    if isinstance(raw_metadata, Mapping):
        metadata = dict(raw_metadata)
        gen_opts = metadata.get(GENERATION_OPTIONS_CONTEXT_KEY)
        if isinstance(gen_opts, Mapping):
            metadata[GENERATION_OPTIONS_CONTEXT_KEY] = msgspec.convert(gen_opts, GenerationOptions)
    raw_meta = raw.get("meta")
    return AgentContext(
        identity=identity,
        session_id=raw.get("session_id"),
        turn_id=raw.get("turn_id"),
        metadata=metadata,
        meta=dict(raw_meta) if isinstance(raw_meta, Mapping) else None,
    )


class _QueuedTurn(msgspec.Struct, kw_only=True):
    """Owner and lifecycle state for a process-local turn stream."""

    owner: str
    terminal: SseFrame | None = None
    expires_at: float | None = None


async def _flush_session(
    session_store: Any,
    owner: str | None = None,
    session_id: str | None = None,
) -> None:
    flush = getattr(session_store, "flush", None)
    if not callable(flush):
        return
    if session_id is not None:
        await maybe_await(flush(session_id, owner=owner))
        return
    await maybe_await(flush())
