"""Pre-output failover model provider wrapping ordered fallback endpoints."""

import contextvars
import errno
import socket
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


class FallbackModelProvider(BatchStreamMixin):
    """Fail over across ordered model providers before the first non-marker delta is emitted."""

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
        self._active_index_var: contextvars.ContextVar[int] = contextvars.ContextVar(
            f"vertebra_fallback_active_index_{id(self)}",
            default=0,
        )

    @property
    def model(self) -> str:
        """Return the model identifier exposed by the currently active provider."""
        active = self._providers[self._active_index_var.get()]
        value = getattr(active, "model", None)
        return value if isinstance(value, str) else ""

    @property
    def provider_name(self) -> str:
        """Return the provider system identifier for the currently active provider."""
        active = self._providers[self._active_index_var.get()]
        value = getattr(active, "provider_name", None)
        return value if isinstance(value, str) and value else type(active).__name__

    @property
    def replay_key(self) -> str:
        """Return a replay key scoped to the active provider index so failover state stays isolated."""
        active_index = self._active_index_var.get()
        active = self._providers[active_index]
        base_key = getattr(active, "replay_key", None)
        prefix = base_key if isinstance(base_key, str) and base_key else f"{self.provider_name}:{self.model}"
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
            self._active_index_var.set(idx)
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

    async def aclose(self) -> None:
        """Close every wrapped provider quietly."""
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
