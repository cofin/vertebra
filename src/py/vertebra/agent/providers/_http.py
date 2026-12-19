"""Native provider stream transport shared by the model provider adapters.

Each request opens one `ProviderStream` on a pooled `AsyncHttpClient`. Rust owns the connection,
framing, and typed extraction; adapters await one `ProviderDeltaBatch` per wake and convert the
terminal `ProviderStreamSummary` into a usage delta and tool calls.
"""

import math
from collections.abc import AsyncGenerator, Callable, Mapping
from typing import TYPE_CHECKING, Any, Literal, Self
from urllib.parse import urlsplit

from vertebra._vertebra import (
    AsyncHttpClient,
    AWSSigV4,
    ProviderHttpError,
    ProviderStream,
    ProviderStreamSummary,
)
from vertebra.telemetry.genai import GenAiUsage
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from types import TracebackType

    from vertebra.agent.runtime import ModelDelta

__all__ = (
    "DEFAULT_MAX_BUFFERED_BYTES",
    "DEFAULT_MAX_FRAME_BYTES",
    "DEFAULT_MAX_HOPS",
    "RETRYABLE_PROVIDER_STATUS_CODES",
    "ProviderDialect",
    "ProviderHttpError",
    "ProviderTransport",
    "normalized_origin",
    "require_tool_call_id",
    "stream_batches",
)

DEFAULT_MAX_FRAME_BYTES: int = 16_777_216
DEFAULT_MAX_BUFFERED_BYTES: int = 1_048_576
DEFAULT_MAX_HOPS: int = 16

RETRYABLE_PROVIDER_STATUS_CODES: frozenset[int] = frozenset({408, 429, 500, 502, 503, 504, 529})
"""HTTP status codes considered retryable across native provider adapters."""

type ProviderDialect = Literal[
    "openai_chat",
    "responses",
    "anthropic",
    "ollama_ndjson",
    "bedrock_eventstream",
    "gemini_generate_content",
    "gemini_interactions",
]


def _validate_positive_int(name: str, value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"{name} must be a positive integer")
    return value


def _validate_optional_timeout(timeout_s: object) -> float | None:
    if timeout_s is None:
        return None
    if (
        isinstance(timeout_s, bool)
        or not isinstance(timeout_s, (int, float))
        or not math.isfinite(timeout_s)
        or timeout_s <= 0
    ):
        raise ValueError("timeout_s must be a finite positive number or None")
    return float(timeout_s)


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
        self._max_frame_bytes = _validate_positive_int("max_frame_bytes", max_frame_bytes)
        self._max_buffered_bytes = _validate_positive_int("max_buffered_bytes", max_buffered_bytes)
        self._timeout_s = _validate_optional_timeout(timeout_s)
        self.max_hops = _validate_positive_int("max_hops", max_hops)
        self._client = client
        self._owns_client = client is None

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
        if self._client is None:
            self._client = AsyncHttpClient(follow_redirects=False)
        return self._client.provider_stream(
            url,
            headers={"Content-Type": "application/json", **headers},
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
        effective_timeout = self._timeout_s if timeout_s is None else _validate_optional_timeout(timeout_s)
        if self._client is None:
            self._client = AsyncHttpClient(follow_redirects=False)
        request_headers = {"Content-Type": "application/json", **headers} if payload is not None else dict(headers)
        body = encode_json_bytes(payload) if payload is not None else None
        response = await self._client.request(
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
        if self._client is not None and self._owns_client:
            client, self._client = self._client, None
            client.close()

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
        limit = _validate_positive_int("max_hops", max_hops)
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
