"""Native provider stream transport shared by the model provider adapters.

Each request opens one `ProviderStream` on a pooled `AsyncHttpClient`. Rust owns the connection,
framing, and typed extraction; adapters await one `ProviderDeltaBatch` per wake and convert the
terminal `ProviderStreamSummary` into a usage delta and tool calls.
"""

import threading
from collections import OrderedDict
from collections.abc import AsyncGenerator, Callable, Hashable, Mapping
from contextlib import aclosing
from typing import TYPE_CHECKING, Any, Literal, Self, cast
from urllib.parse import urlsplit

from vertebra._vertebra import (
    AsyncHttpClient,
    AWSSigV4,
    ProviderHttpError,
    ProviderStream,
    ProviderStreamSummary,
)
from vertebra.agent.core.http import (
    RETRYABLE_PROVIDER_STATUS_CODES,
    close_http_client,
    json_headers,
    open_no_redirect_client,
    validate_optional_timeout,
)
from vertebra.agent.core.validation import require_positive_int
from vertebra.telemetry.genai import GenAiUsage
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Sequence
    from types import TracebackType

    from vertebra.agent.agents import AgentMessage
    from vertebra.agent.core.context import AgentContext
    from vertebra.agent.core.schema import Tool
    from vertebra.agent.providers.types import ServiceTier
    from vertebra.agent.runtime import GenerationOptions, ModelDelta

__all__ = (
    "DEFAULT_MAX_BUFFERED_BYTES",
    "DEFAULT_MAX_FRAME_BYTES",
    "DEFAULT_MAX_HOPS",
    "RETRYABLE_PROVIDER_STATUS_CODES",
    "BatchStreamMixin",
    "ProviderDialect",
    "ProviderHttpError",
    "ProviderTransport",
    "WireHistoryMemo",
    "normalized_origin",
    "require_tool_call_id",
    "stream_batches",
)

DEFAULT_MAX_FRAME_BYTES: int = 16_777_216
DEFAULT_MAX_BUFFERED_BYTES: int = 1_048_576
DEFAULT_MAX_HOPS: int = 16

type ProviderDialect = Literal[
    "openai_chat",
    "responses",
    "anthropic",
    "ollama_ndjson",
    "bedrock_eventstream",
    "gemini_generate_content",
    "gemini_interactions",
]


class WireHistoryMemo:
    """Reuse wire fragments for messages that are unchanged between model steps."""

    __slots__ = ("_capacity", "_entries", "_lock")

    def __init__(self, capacity: int = 256) -> None:
        if capacity < 1:
            raise ValueError("Wire history memo capacity must be at least 1")
        self._capacity = capacity
        self._entries: OrderedDict[tuple[int, Hashable], tuple[AgentMessage, Any]] = OrderedDict()
        self._lock = threading.Lock()

    def fragment[T](
        self,
        message: "AgentMessage",
        variant: Hashable,
        build: Callable[["AgentMessage"], T],
    ) -> T:
        """Return the cached fragment for this message object, building it on a miss.

        Args:
            message: Transcript message. A hit requires this exact object.
            variant: Every other input that shapes the fragment.
            build: Builder called without the lock held. Its result is treated as read-only.

        Returns:
            The fragment shared by every caller that passes the same message and variant.
        """
        key = (id(message), variant)
        with self._lock:
            entry = self._entries.get(key)
            if entry is not None and entry[0] is message:
                self._entries.move_to_end(key)
                cached: T = entry[1]
                return cached
        built = build(message)
        with self._lock:
            self._entries[key] = (message, built)
            self._entries.move_to_end(key)
            while len(self._entries) > self._capacity:
                self._entries.popitem(last=False)
        return built


class BatchStreamMixin:
    """Flatten a provider's batched delta stream into individual deltas."""

    __slots__ = ()

    if TYPE_CHECKING:

        def stream_chat_batches(
            self,
            messages: "Sequence[AgentMessage]",
            tools: "Sequence[Tool]",
            system_instruction: str,
            *,
            context: "AgentContext | None" = None,
        ) -> "AsyncGenerator[Sequence[ModelDelta]]": ...

    async def stream_chat(
        self,
        messages: "Sequence[AgentMessage]",
        tools: "Sequence[Tool]",
        system_instruction: str,
        *,
        context: "AgentContext | None" = None,
        generation_options: "GenerationOptions | None" = None,
        service_tier: "ServiceTier | None" = None,
    ) -> "AsyncIterator[ModelDelta]":
        """Stream individual deltas by flattening ``stream_chat_batches``."""
        if generation_options is not None and service_tier is not None:
            batches = cast("Any", self.stream_chat_batches)(
                messages,
                tools,
                system_instruction,
                context=context,
                generation_options=generation_options,
                service_tier=service_tier,
            )
        elif generation_options is not None:
            batches = cast("Any", self.stream_chat_batches)(
                messages,
                tools,
                system_instruction,
                context=context,
                generation_options=generation_options,
            )
        elif service_tier is not None:
            batches = cast("Any", self.stream_chat_batches)(
                messages,
                tools,
                system_instruction,
                context=context,
                service_tier=service_tier,
            )
        else:
            batches = self.stream_chat_batches(messages, tools, system_instruction, context=context)
        async with aclosing(batches):
            async for batch in batches:
                for delta in batch:
                    yield delta

    async def aclose(self) -> None:
        """Release any underlying provider resources."""

    async def __aenter__(self) -> Self:
        """Enter the async context manager and return this provider."""
        return self

    async def __aexit__(
        self,
        exc_type: "type[BaseException] | None",
        exc: "BaseException | None",
        tb: "TracebackType | None",
    ) -> None:
        """Close the provider when exiting the async context manager."""
        await self.aclose()


def normalized_origin(url: str) -> tuple[str, str, int | None] | None:
    """Return ``(scheme, host, port)`` with default HTTP/HTTPS ports normalized, or ``None`` if incomplete."""
    parsed = urlsplit(url)
    scheme = parsed.scheme.lower()
    host = (parsed.hostname or "").lower()
    if not scheme or not host:
        return None
    port = parsed.port
    if port is None:
        if scheme == "https":
            port = 443
        elif scheme == "http":
            port = 80
    return (scheme, host, port)


def require_tool_call_id(tool_call_id: str | None) -> str:
    """Return a non-blank tool call identifier or raise ``ValueError``."""
    if not isinstance(tool_call_id, str) or not tool_call_id.strip():
        raise ValueError("Tool result messages require a non-empty tool_call_id")
    return tool_call_id


class ProviderTransport:
    """Open native provider streams and keep injected clients under caller ownership."""

    def __init__(
        self,
        client: AsyncHttpClient | None = None,
        *,
        max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES,
        max_buffered_bytes: int = DEFAULT_MAX_BUFFERED_BYTES,
        timeout_s: float | None = None,
        max_hops: int = DEFAULT_MAX_HOPS,
    ) -> None:
        self._max_frame_bytes = require_positive_int(max_frame_bytes, "max_frame_bytes")
        self._max_buffered_bytes = require_positive_int(max_buffered_bytes, "max_buffered_bytes")
        self._timeout_s = validate_optional_timeout(timeout_s)
        self.max_hops = require_positive_int(max_hops, "max_hops")
        self._client = client
        self._owns_client = client is None
        self._client_lock = threading.Lock()

    @property
    def max_frame_bytes(self) -> int:
        """Maximum line or frame size in bytes."""
        return self._max_frame_bytes

    @property
    def max_buffered_bytes(self) -> int:
        """Maximum buffered response bytes per stream."""
        return self._max_buffered_bytes

    @property
    def timeout_s(self) -> float | None:
        """Default request timeout in seconds."""
        return self._timeout_s

    def open(
        self,
        url: str,
        *,
        headers: Mapping[str, str],
        payload: Mapping[str, Any],
        dialect: ProviderDialect,
        variant: str | None = None,
        aws_sigv4: AWSSigV4 | None = None,
    ) -> ProviderStream:
        """POST a JSON model request and return its native stream."""
        return self._ensure_client().provider_stream(
            url,
            headers=json_headers(headers),
            body=encode_json_bytes(payload),
            dialect=dialect,
            variant=variant,
            aws_sigv4=aws_sigv4,
            max_frame_bytes=self._max_frame_bytes,
            max_buffered_bytes=self._max_buffered_bytes,
            timeout_s=self._timeout_s,
        )

    async def request_json(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str],
        payload: Mapping[str, Any] | None = None,
        timeout_s: float | None = None,
    ) -> dict[str, Any]:
        """Send an HTTP request without following redirects and decode a JSON object response."""
        effective_timeout = self._timeout_s if timeout_s is None else validate_optional_timeout(timeout_s)
        client = self._ensure_client()
        request_headers = json_headers(headers) if payload is not None else dict(headers)
        body = encode_json_bytes(payload) if payload is not None else None
        response = await client.request(
            method,
            url,
            headers=request_headers,
            body=body,
            timeout_s=effective_timeout,
        )
        if not (200 <= response.status < 300):
            error = ProviderHttpError(response.status)
            raw_body = bytes(response.content)
            detail = raw_body[:4096].decode("utf-8", errors="replace").strip() or None
            error_obj: Any = error
            error_obj.body = raw_body
            error_obj.detail = detail
            raise error
        decoded = decode_json(response.content)
        if not isinstance(decoded, dict):
            raise ValueError("Expected JSON object response from provider")
        return decoded

    async def aclose(self) -> None:
        """Close an internally created client."""
        with self._client_lock:
            client = self._client if self._owns_client else None
            if client is not None:
                self._client = None
        close_http_client(client)

    async def __aenter__(self) -> Self:
        """Enter the async context manager and return this transport."""
        return self

    async def __aexit__(
        self,
        exc_type: "type[BaseException] | None",
        exc: "BaseException | None",
        tb: "TracebackType | None",
    ) -> None:
        """Close any owned client when exiting the async context manager."""
        await self.aclose()

    def _ensure_client(self) -> AsyncHttpClient:
        client = self._client
        if client is not None:
            return client
        with self._client_lock:
            if self._client is None:
                self._client = open_no_redirect_client()
                self._owns_client = True
            return self._client


async def stream_batches(
    stream: ProviderStream,
    incomplete: str,
    delta: "type[ModelDelta]",
    *,
    next_hop: Callable[[str], ProviderStream] | None = None,
    merge_replay: Callable[[list[dict[str, Any]]], dict[str, Any]] | None = None,
    max_hops: int = DEFAULT_MAX_HOPS,
) -> "AsyncGenerator[list[ModelDelta]]":
    """Yield one non-empty delta list per native batch and close the stream on exit.

    The first list starts with the `raw_started` marker. The last list holds the usage delta and
    then the tool calls. An incomplete summary yields the usage delta and raises
    `ValueError(incomplete)`. When `next_hop` is given, a summary that carries a continuation
    token opens the next request through it; usage is summed across hops and `merge_replay`
    joins the replay objects. `delta` is the `ModelDelta` class, passed in because the runtime
    module imports this one.
    """
    hop_usage: list[_UsageTuple | None] = []
    hop_costs: list[float | None] = []
    hop_replays: list[dict[str, Any]] = []
    hop_calls: list[ModelDelta] = []
    started = False
    current = stream
    needs_close = True
    try:
        limit = require_positive_int(max_hops, "max_hops")
        hops = 1
        while True:
            batch = await current.next_batch()
            raw_deltas = [delta(event_type=kind, text=text) for kind, text in batch.deltas]
            if batch.first and not started:
                started = True
                deltas = [delta(event_type="usage", raw_started=True), *raw_deltas]
            else:
                deltas = raw_deltas
            summary = batch.summary
            if summary is None:
                if deltas:
                    yield deltas
                continue
            replay = decode_json(summary.replay) if summary.replay is not None else None
            calls = [
                delta(
                    event_type="tool_call",
                    call_id=call.call_id,
                    tool_name=call.name,
                    arguments=decode_json(call.arguments),
                )
                for call in summary.tool_calls
            ]
            hop_usage.append(summary.usage)
            hop_costs.append(summary.cost_usd)
            if (token := summary.continuation_token) is not None and next_hop is not None:
                if hops >= limit:
                    raise ValueError(f"Provider continuation exceeded max_hops={limit}")
                if replay is not None:
                    hop_replays.append(replay)
                hop_calls.extend(calls)
                if deltas:
                    yield deltas
                hops += 1
                needs_close = False
                current.close()
                current = next_hop(token)
                needs_close = True
                continue
            if hop_replays and merge_replay is not None:
                replay = merge_replay([*hop_replays, *([replay] if replay is not None else [])])
            deltas.append(_usage_delta(delta, summary, _sum_usage(hop_usage), _sum_cost(hop_costs), replay))
            if not summary.complete:
                yield deltas
                raise ValueError(incomplete)
            deltas.extend(hop_calls)
            deltas.extend(calls)
            yield deltas
            return
    finally:
        if needs_close:
            current.close()


type _UsageTuple = tuple[int, int, int, int, int | None]


def _sum_usage(hops: list[_UsageTuple | None]) -> _UsageTuple | None:
    if not hops or any(usage is None for usage in hops):
        return None
    totals = [usage for usage in hops if usage is not None]
    cache_writes = (
        None if any(usage[4] is None for usage in totals) else sum(usage[4] for usage in totals if usage[4] is not None)
    )
    return (
        sum(usage[0] for usage in totals),
        sum(usage[1] for usage in totals),
        sum(usage[2] for usage in totals),
        sum(usage[3] for usage in totals),
        cache_writes,
    )


def _sum_cost(costs: list[float | None]) -> float | None:
    if not costs or any(cost is None for cost in costs):
        return None
    return sum(cost for cost in costs if cost is not None)


def _usage_delta(
    delta: "type[ModelDelta]",
    summary: ProviderStreamSummary,
    usage: _UsageTuple | None,
    cost_usd: float | None,
    replay: dict[str, Any] | None,
) -> "ModelDelta":
    return delta(
        event_type="usage",
        usage=GenAiUsage(
            input_tokens=usage[0],
            output_tokens=usage[1],
            thought_tokens=usage[2],
            cached_input_tokens=usage[3],
            cache_write_input_tokens=usage[4],
        )
        if usage is not None
        else None,
        response_model=summary.response_model,
        finish_reason=summary.finish_reason,
        cost_usd=cost_usd,
        provider_metadata=replay,
    )
