"""Shared stream-host mount flags, owned sync-cache lifecycle, and ASGI/SSE helpers."""

import logging
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from typing import Any, ClassVar, overload

from vertebra.agent.core.awaitables import aclose_quietly
from vertebra.cache import SyncCacheStore
from vertebra.utils.concurrency import TaskGroup

__all__ = (
    "StreamHostMixin",
    "decode_asgi_headers",
    "handle_asgi_lifespan",
    "read_asgi_body",
    "scope_raw_path",
    "send_asgi_sse_stream",
)


def scope_raw_path(scope: Mapping[str, Any]) -> str | None:
    """Extract a non-empty ASCII wire path from an ASGI/native scope, falling back to ``path``."""
    raw = scope.get("raw_path")
    decoded: str | None = None
    if isinstance(raw, bytes):
        try:
            decoded = raw.decode("ascii")
        except UnicodeDecodeError:
            decoded = None
    elif isinstance(raw, str):
        decoded = raw
    if decoded:
        return decoded
    path = scope.get("path")
    return path if isinstance(path, str) and path else None


def decode_asgi_headers(raw_headers: Any) -> list[tuple[str, str]]:
    """Decode raw ASGI header pairs or mappings into lowercase ``(name, value)`` string tuples."""
    if not raw_headers:
        return []
    if isinstance(raw_headers, Mapping):
        return [(str(k).lower(), str(v)) for k, v in raw_headers.items()]
    pairs: list[tuple[str, str]] = []
    for item in raw_headers:
        if isinstance(item, tuple) and len(item) == 2:
            raw_k, raw_v = item
            key = raw_k.decode("latin-1") if isinstance(raw_k, (bytes, bytearray)) else str(raw_k)
            val = raw_v.decode("latin-1") if isinstance(raw_v, (bytes, bytearray)) else str(raw_v)
            pairs.append((key.lower(), val))
    return pairs


@overload
async def read_asgi_body(
    receive: Callable[..., Any],
    *,
    max_bytes: None = None,
    stop_on_disconnect: bool = False,
) -> bytes: ...


@overload
async def read_asgi_body(
    receive: Callable[..., Any],
    *,
    max_bytes: int,
    stop_on_disconnect: bool = False,
) -> bytes | None: ...


async def read_asgi_body(
    receive: Callable[..., Any],
    *,
    max_bytes: int | None = None,
    stop_on_disconnect: bool = False,
) -> bytes | None:
    """Read an ASGI HTTP request body, returning ``None`` when ``max_bytes`` is exceeded."""
    chunks: list[bytes] = []
    total = 0
    while True:
        event = await receive()
        if not isinstance(event, Mapping):
            break
        if stop_on_disconnect and event.get("type") == "http.disconnect":
            break
        chunk = event.get("body") or b""
        if chunk:
            chunk_bytes = bytes(chunk)
            total += len(chunk_bytes)
            if max_bytes is not None and total > max_bytes:
                return None
            chunks.append(chunk_bytes)
        if not event.get("more_body", False):
            break
    return b"".join(chunks)


async def handle_asgi_lifespan(
    receive: Callable[..., Any],
    send: Callable[..., Any],
    *,
    on_startup: Callable[[], Awaitable[None]] | None = None,
    on_shutdown: Callable[[], Awaitable[None]] | None = None,
    log: logging.Logger | None = None,
    label: str = "ASGI",
) -> None:
    """Serve the ASGI lifespan protocol with optional startup and shutdown hooks."""
    while True:
        message = await receive()
        msg_type = message.get("type") if isinstance(message, Mapping) else None
        if msg_type == "lifespan.startup":
            if on_startup is not None:
                try:
                    await on_startup()
                except Exception as exc:
                    if log is not None:
                        log.exception("%s lifespan startup failed", label)
                    await send({"type": "lifespan.startup.failed", "message": str(exc)})
                    return
            await send({"type": "lifespan.startup.complete"})
        elif msg_type == "lifespan.shutdown":
            if on_shutdown is not None:
                try:
                    await on_shutdown()
                except Exception as exc:
                    if log is not None:
                        log.exception("%s lifespan shutdown failed", label)
                    await send({"type": "lifespan.shutdown.failed", "message": str(exc)})
                    return
            await send({"type": "lifespan.shutdown.complete"})
            return


async def send_asgi_sse_stream(
    status: int,
    raw_headers: list[tuple[bytes, bytes]],
    stream: AsyncIterator[bytes],
    receive: Callable[..., Any],
    send: Callable[..., Any],
    *,
    log: logging.Logger | None = None,
    label: str = "ASGI",
) -> None:
    """Send an ASGI SSE streaming response while ignoring intermediate ``http.request`` events."""
    await send({"type": "http.response.start", "status": status, "headers": raw_headers})
    try:
        async with TaskGroup() as tg:

            async def _watch_disconnect() -> None:
                while True:
                    try:
                        event = await receive()
                    except BaseException:
                        if log is not None:
                            log.debug("%s disconnect watcher exiting after receive exception", label, exc_info=True)
                        return
                    if isinstance(event, Mapping) and event.get("type") == "http.disconnect":
                        tg.cancel()
                        return
                    if isinstance(event, Mapping) and event.get("type") == "http.request":
                        continue
                    return

            async def _pump_stream() -> None:
                try:
                    async for chunk in stream:
                        await send({"type": "http.response.body", "body": chunk, "more_body": True})
                    await send({"type": "http.response.body", "body": b"", "more_body": False})
                finally:
                    tg.cancel()

            tg.start_soon(_watch_disconnect)
            tg.start_soon(_pump_stream)
    finally:
        await aclose_quietly(stream)


class StreamHostMixin:
    """Share native-mount flags, Python-stream pinning, and owned sync-cache lifecycle across stream hosts."""

    _native_mount: bool
    _python_streams: bool
    _owned_sync_cache: SyncCacheStore | None
    _sync_cache_key_prefix: ClassVar[str] = ""

    def mark_native_mount(self) -> None:
        """Record that a native Vertebra route serves this host, so its streams may use the ingress hub."""
        self._native_mount = True

    def require_python_streams(self) -> None:
        """Record that a Python host also serves this instance; its streams stay in Python."""
        self._python_streams = True

    def _ensure_owned_sync_cache(self, cache_url: str) -> SyncCacheStore:
        """Lazily construct and return the owned ``SyncCacheStore`` for ``cache_url``."""
        if self._owned_sync_cache is None:
            self._owned_sync_cache = SyncCacheStore(cache_url, key_prefix=self._sync_cache_key_prefix)
        return self._owned_sync_cache

    def _close_owned_sync_cache(self) -> None:
        """Close and clear the owned ``SyncCacheStore`` when present."""
        if self._owned_sync_cache is not None:
            self._owned_sync_cache.close()
            self._owned_sync_cache = None
