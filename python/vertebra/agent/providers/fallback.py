"""Pre-output failover model provider wrapping ordered fallback endpoints."""

import contextvars
import errno
import socket
import weakref
from collections.abc import AsyncGenerator, AsyncIterator, Collection, Sequence
from typing import TYPE_CHECKING, Any, cast

from vertebra._vertebra import HttpConnectError, HttpTimeoutError
from vertebra.agent.core.awaitables import aclose_quietly, provider_kwarg_caps
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.http import RETRYABLE_STATUS_CODES
from vertebra.agent.providers._http import BatchStreamMixin
from vertebra.agent.providers.types import ServiceTier
from vertebra.agent.runtime import GENERATION_OPTIONS_CONTEXT_KEY

if TYPE_CHECKING:
    from vertebra.agent.agents import AgentMessage
    from vertebra.agent.core.schema import Tool
    from vertebra.agent.runtime import BatchedModelProvider, GenerationOptions, ModelDelta, ModelProvider

__all__ = (
    "DEFAULT_FALLBACK_STATUS_CODES",
    "FallbackModelProvider",
)

DEFAULT_FALLBACK_STATUS_CODES: frozenset[int] = RETRYABLE_STATUS_CODES
"""HTTP status codes eligible for pre-delta failover, excluding request timeout 408."""

_ACTIVE_INDICES: contextvars.ContextVar[dict[weakref.ref[Any], int] | None] = contextvars.ContextVar(
    "vertebra_fallback_active_indices", default=None
)


class FallbackModelProvider(BatchStreamMixin):
    """Fail over across ordered model providers before the first non-marker delta is emitted."""

    __slots__ = ("__weakref__", "_fallback_status_codes", "_providers")

    def __init__(
        self,
        providers: "Sequence[ModelProvider | BatchedModelProvider]",
        fallback_status_codes: Collection[int] = DEFAULT_FALLBACK_STATUS_CODES,
    ) -> None:
        resolved = tuple(providers)
        if not resolved:
            raise ValueError("FallbackModelProvider requires at least one provider")
        self._providers: tuple[ModelProvider | BatchedModelProvider, ...] = resolved
        self._fallback_status_codes: frozenset[int] = frozenset(fallback_status_codes)

    @property
    def model(self) -> str:
        """Return the model identifier exposed by the currently active provider."""
        active = self._providers[self._get_active_index()]
        value = getattr(active, "model", None)
        return value if isinstance(value, str) else ""

    @property
    def provider_name(self) -> str:
        """Return the provider system identifier for the currently active provider."""
        active = self._providers[self._get_active_index()]
        value = getattr(active, "provider_name", None)
        return value if isinstance(value, str) and value else type(active).__name__

    @property
    def replay_key(self) -> str:
        """Return a replay key scoped to the active provider index so failover state stays isolated."""
        active_index = self._get_active_index()
        active = self._providers[active_index]
        base_key = getattr(active, "replay_key", None)
        if isinstance(base_key, str) and base_key:
            prefix = base_key
        else:
            raw_name = getattr(active, "provider_name", None)
            provider_name = raw_name if isinstance(raw_name, str) and raw_name else type(active).__name__
            raw_model = getattr(active, "model", None)
            model = raw_model if isinstance(raw_model, str) else ""
            prefix = f"{provider_name}:{model}"
        return f"fallback:{active_index}:{prefix}"

    async def stream_chat_batches(
        self,
        messages: "Sequence[AgentMessage]",
        tools: "Sequence[Tool]",
        system_instruction: str,
        *,
        context: AgentContext | None = None,
        generation_options: "GenerationOptions | None" = None,
        service_tier: ServiceTier | None = None,
    ) -> "AsyncGenerator[Sequence[ModelDelta]]":
        """Stream delta batches, failing over only before yielding the first non-``raw_started`` delta."""
        last_index = len(self._providers) - 1
        for idx, provider in enumerate(self._providers):
            self._set_active_index(idx)
            emitted_delta = False
            stream: AsyncIterator[Sequence[ModelDelta]] | None = None
            try:
                stream = self._open_provider_stream(
                    provider,
                    messages,
                    tools,
                    system_instruction,
                    context=context,
                    generation_options=generation_options,
                    service_tier=service_tier,
                )
                async for batch in stream:
                    if not emitted_delta and any(not delta.raw_started for delta in batch):
                        emitted_delta = True
                    yield batch
            except Exception as exc:
                can_failover = (
                    not emitted_delta and idx < last_index and _is_failover_error(exc, self._fallback_status_codes)
                )
                if not can_failover:
                    raise
            else:
                return
            finally:
                if stream is not None:
                    await aclose_quietly(stream)

    def _get_active_index(self) -> int:
        active_map = _ACTIVE_INDICES.get()
        if not active_map:
            return 0
        return active_map.get(weakref.ref(self), 0)

    def _set_active_index(self, idx: int) -> None:
        current = _ACTIVE_INDICES.get()
        self_ref = weakref.ref(self)
        if idx == 0 and (current is None or self_ref not in current):
            return
        next_map = {ref: val for ref, val in current.items() if ref() is not None} if current else {}
        if idx == 0:
            next_map.pop(self_ref, None)
        else:
            next_map[self_ref] = idx
        _ACTIVE_INDICES.set(next_map or None)

    def _clear_active_index(self) -> None:
        current = _ACTIVE_INDICES.get()
        if not current:
            return
        self_ref = weakref.ref(self)
        next_map = {ref: val for ref, val in current.items() if ref is not self_ref and ref() is not None}
        _ACTIVE_INDICES.set(next_map or None)

    async def aclose(self) -> None:
        """Close every wrapped provider quietly and clear this provider's active failover index."""
        self._clear_active_index()
        for provider in self._providers:
            await aclose_quietly(provider)

    @staticmethod
    def _open_provider_stream(
        provider: "ModelProvider | BatchedModelProvider",
        messages: "Sequence[AgentMessage]",
        tools: "Sequence[Tool]",
        system_instruction: str,
        *,
        context: AgentContext | None,
        generation_options: "GenerationOptions | None",
        service_tier: ServiceTier | None,
    ) -> "AsyncIterator[Sequence[ModelDelta]]":
        start_batches = getattr(provider, "stream_chat_batches", None)
        batched = callable(start_batches)
        target_method = start_batches if batched else cast("ModelProvider", provider).stream_chat
        accepts_context, accepts_gen_opts, accepts_service_tier = provider_kwarg_caps(target_method)
        kwargs: dict[str, Any] = {}
        if accepts_gen_opts:
            kwargs["generation_options"] = generation_options
            effective_context = context
        else:
            effective_context = _context_with_generation_options(context, generation_options)
        if accepts_context:
            kwargs["context"] = effective_context
        if accepts_service_tier:
            kwargs["service_tier"] = service_tier
        if batched:
            return cast(
                "AsyncIterator[Sequence[ModelDelta]]",
                cast("Any", target_method)(messages, tools, system_instruction, **kwargs),
            )
        delta_stream = cast(
            "AsyncIterator[ModelDelta]",
            cast("Any", target_method)(messages, tools, system_instruction, **kwargs),
        )
        return _iter_single_as_batches(delta_stream)


_NETWORK_ERRNOS: frozenset[int] = frozenset(
    code
    for name in (
        "ECONNABORTED",
        "ECONNREFUSED",
        "ECONNRESET",
        "EHOSTDOWN",
        "EHOSTUNREACH",
        "ENETDOWN",
        "ENETRESET",
        "ENETUNREACH",
        "EPIPE",
        "ESHUTDOWN",
        "ETIMEDOUT",
    )
    if isinstance((code := getattr(errno, name, None)), int)
)


def _is_failover_error(exc: Exception, status_codes: frozenset[int]) -> bool:
    if isinstance(exc, (ConnectionError, TimeoutError, socket.gaierror, HttpConnectError, HttpTimeoutError)):
        return True
    if isinstance(exc, OSError) and exc.errno in _NETWORK_ERRNOS:
        return True
    status = getattr(exc, "status_code", None)
    if status is None:
        status = getattr(exc, "code", None)
    return isinstance(status, int) and not isinstance(status, bool) and status in status_codes


def _context_with_generation_options(
    context: AgentContext | None,
    generation_options: "GenerationOptions | None",
) -> AgentContext | None:
    if generation_options is None:
        return context
    if context is None:
        return AgentContext(metadata={GENERATION_OPTIONS_CONTEXT_KEY: generation_options})
    forked = context.fork()
    forked.cancellation_token = context.cancellation_token
    forked.metadata[GENERATION_OPTIONS_CONTEXT_KEY] = generation_options
    return forked


async def _iter_single_as_batches(
    stream: "AsyncIterator[ModelDelta]",
) -> "AsyncGenerator[tuple[ModelDelta, ...]]":
    try:
        async for delta in stream:
            yield (delta,)
    finally:
        await aclose_quietly(stream)
