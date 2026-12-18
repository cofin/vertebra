"""Native provider stream transport shared by the model provider adapters.

Each request opens one `ProviderStream` on a pooled `AsyncHttpClient`. Rust owns the connection,
framing, and typed extraction; adapters await one `ProviderDeltaBatch` per wake and convert the
terminal `ProviderStreamSummary` into a usage delta and tool calls.
"""

from collections.abc import AsyncGenerator, Callable, Collection, Mapping
from typing import TYPE_CHECKING, Any, Literal

from vertebra._vertebra import (
    AsyncHttpClient,
    AWSSigV4,
    HttpStatusError,
    ProviderHttpError,
    ProviderStream,
    ProviderStreamSummary,
)
from vertebra.telemetry.genai import GenAiUsage
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from vertebra.agent.runtime import ModelDelta

__all__ = (
    "RETRYABLE_PROVIDER_STATUS_CODES",
    "ProviderDialect",
    "ProviderHttpError",
    "ProviderTransport",
    "is_provider_http_status_retryable",
    "is_retryable_provider_status",
    "stream_batches",
)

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


def is_retryable_provider_status(status_code: int) -> bool:
    """Return True when ``status_code`` is in ``RETRYABLE_PROVIDER_STATUS_CODES``."""
    return not isinstance(status_code, bool) and status_code in RETRYABLE_PROVIDER_STATUS_CODES


def is_provider_http_status_retryable(
    error: BaseException,
    *,
    status_codes: Collection[int] = RETRYABLE_PROVIDER_STATUS_CODES,
) -> bool:
    """Return True when ``error`` is a ``ProviderHttpError`` or ``HttpStatusError`` with a retryable status."""
    if not isinstance(error, (ProviderHttpError, HttpStatusError)):
        return False
    status_code = error.status_code
    return not isinstance(status_code, bool) and status_code in status_codes


class ProviderTransport:
    """Open native provider streams and keep injected clients under caller ownership."""

    def __init__(self, client: AsyncHttpClient | None = None) -> None:
        self._client = client
        self._owns_client = client is None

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
        if self._client is None:
            self._client = AsyncHttpClient(follow_redirects=False)
        request_headers = {"Content-Type": "application/json", **headers} if payload is not None else dict(headers)
        body = encode_json_bytes(payload) if payload is not None else None
        response = await self._client.request(
            method,
            url,
            headers=request_headers,
            body=body,
            timeout_s=timeout_s,
        )
        if not (200 <= response.status < 300):
            raise ProviderHttpError(response.status)
        decoded = decode_json(response.content)
        if not isinstance(decoded, dict):
            raise ValueError("Expected JSON object response from provider")
        return decoded

    async def aclose(self) -> None:
        """Close an internally created client."""
        if self._client is not None and self._owns_client:
            client, self._client = self._client, None
            client.close()


async def stream_batches(
    stream: ProviderStream,
    incomplete: str,
    delta: "type[ModelDelta]",
    *,
    next_hop: Callable[[str], ProviderStream] | None = None,
    merge_replay: Callable[[list[dict[str, Any]]], dict[str, Any]] | None = None,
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
    hop_replays: list[dict[str, Any]] = []
    hop_calls: list[ModelDelta] = []
    started = False
    try:
        while True:
            batch = await stream.next_batch()
            deltas = [delta(event_type=kind, text=text) for kind, text in batch.deltas]
            if batch.first and not started:
                started = True
                deltas.insert(0, delta(event_type="usage", raw_started=True))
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
            if (token := summary.continuation_token) is not None and next_hop is not None:
                if replay is not None:
                    hop_replays.append(replay)
                hop_calls.extend(calls)
                if deltas:
                    yield deltas
                stream.close()
                stream = next_hop(token)
                continue
            if hop_replays and merge_replay is not None:
                replay = merge_replay([*hop_replays, *([replay] if replay is not None else [])])
            deltas.append(_usage_delta(delta, summary, _sum_usage(hop_usage), replay))
            if not summary.complete:
                yield deltas
                raise ValueError(incomplete)
            deltas.extend(hop_calls)
            deltas.extend(calls)
            yield deltas
            return
    finally:
        stream.close()


type _UsageTuple = tuple[int, int, int, int, int | None]


def _sum_usage(hops: list[_UsageTuple | None]) -> _UsageTuple | None:
    if any(usage is None for usage in hops):
        return None
    totals = [usage for usage in hops if usage is not None]
    writes = [usage[4] for usage in totals if usage[4] is not None]
    return (
        sum(usage[0] for usage in totals),
        sum(usage[1] for usage in totals),
        sum(usage[2] for usage in totals),
        sum(usage[3] for usage in totals),
        sum(writes) if writes else None,
    )


def _usage_delta(
    delta: "type[ModelDelta]", summary: ProviderStreamSummary, usage: _UsageTuple | None, replay: dict[str, Any] | None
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
        cost_usd=summary.cost_usd,
        provider_metadata=replay,
    )
