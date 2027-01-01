"""Server-Side Rendering (SSR) and SSG prerendering engine for Vertebra.

Provides native QuickJS isolate pools via vertebra-bundler with graceful
Node/Bun sidecar subprocess fallbacks.
"""

import asyncio
import collections
import contextlib
import html
import inspect
import logging
import os
import re
import shutil
import signal
import socket
import subprocess
import threading
import time
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import IO, TYPE_CHECKING, Any, Literal, Protocol

import msgspec

from vertebra._vertebra import AsyncHttpClient, SyncHttpClient
from vertebra.di import Provider
from vertebra.framework.frontend.assets import ResolvedAssetTags, escape_html_json
from vertebra.framework.frontend.ssr._circuit_breaker import (
    CircuitBreakerOpenError,
    CircuitState,
    SSRCircuitBreaker,
)
from vertebra.framework.frontend.ssr._ipc import (
    IPCError,
    IPCTimeoutError,
    IPCWorkerCrashError,
    SSRIPCTransport,
    StdioIPCTransport,
)
from vertebra.framework.plugins import InitPlugin
from vertebra.utils.concurrency import SyncPool
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json, encode_json

if TYPE_CHECKING:
    from vertebra.framework.config import AppConfig

__all__ = (
    "AsyncEmbeddedSSRClient",
    "AsyncSSRClient",
    "AsyncSidecarSSRClient",
    "AsyncStdioSSRClient",
    "CircuitBreakerOpenError",
    "CircuitState",
    "IPCError",
    "IPCTimeoutError",
    "IPCWorkerCrashError",
    "SSRCircuitBreaker",
    "SSRConfig",
    "SSRFrame",
    "SSRIPCTransport",
    "SSRPlugin",
    "SSRRenderTimeoutError",
    "SSRResult",
    "StdioIPCTransport",
    "SyncEmbeddedSSRClient",
    "SyncSSRClient",
    "SyncSidecarSSRClient",
    "create_async_ssr_client",
    "create_ssr_client",
    "create_sync_ssr_client",
    "prerender_routes",
    "render_page_shell",
)

logger = logging.getLogger(__name__)


class SSRRenderTimeoutError(TimeoutError):
    """Raised when a native QuickJS or sidecar SSR render exceeds its configured deadline."""


class SSRFrame(msgspec.Struct, frozen=True, kw_only=True):
    """Length-prefixed binary frame for SSR IPC communication."""

    component: str
    """Frontend component identifier being rendered."""
    props: dict[str, Any] = msgspec.field(default_factory=dict)
    """Serializable component props payload."""

    @classmethod
    def encode(cls, component: str, props: dict[str, Any] | None = None) -> bytes:
        """Encode a component name and props dictionary into a length-prefixed frame."""
        payload = encode_json({"component": component, "props": props or {}}).encode("utf-8")
        prefix = len(payload).to_bytes(4, "big")
        return prefix + payload

    @classmethod
    def decode(cls, data: bytes) -> "SSRFrame":
        """Decode a length-prefixed binary frame into an SSRFrame."""
        payload = data[4:]
        parsed = decode_json(payload)
        return cls(component=parsed.get("component", ""), props=parsed.get("props", {}))


class SSRConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Configuration for SSR execution backends and circuit breaking."""

    mode: Literal["native", "sidecar", "stdio"] = "native"
    """Execution backend mode: embedded QuickJS (``native``), HTTP ``sidecar``, or NDJSON ``stdio``."""
    entry: str = ""
    """Path to the SSR entry module or bundle."""
    bundle_path: str | None = None
    """Optional alias for the compiled SSR bundle path."""
    sidecar_port: int = 13714
    """TCP port bound by the HTTP sidecar process."""
    sidecar_command: tuple[str, ...] = ()
    """Explicit command line used to spawn the worker subprocess in ``stdio`` mode."""
    pool_size: int = 4
    """Number of embedded QuickJS isolates allocated in native mode."""
    timeout_ms: int = 1000
    """Per-render timeout in milliseconds for embedded QuickJS execution."""
    timeout: float = 2.0
    """Per-render timeout in seconds for IPC and sidecar transports."""
    fallback_to_csr: bool = True
    """Fall back to client-side rendering instead of raising when SSR fails or the circuit is open."""
    circuit_breaker_enabled: bool = True
    """Enable the thread-safe SSR circuit breaker around render calls."""
    circuit_breaker_failure_threshold: int = 3
    """Consecutive SSR failures required to trip the circuit breaker open."""
    circuit_breaker_reset_timeout: float = 30.0
    """Cooldown in seconds before an open circuit allows a half-open probe."""


class SSRResult(msgspec.Struct, frozen=True):
    """Result of an SSR render operation."""

    html: str = ""
    """Rendered HTML string returned by the SSR engine."""
    head: list[str] = msgspec.field(default_factory=list)
    """Head HTML fragments emitted by the SSR engine."""
    body: str = ""
    """Rendered body markup emitted by the SSR engine."""
    status: int = 200
    """HTTP status code associated with the rendered page."""
    fallback_csr: bool = False
    """True when the result fell back to client-side rendering."""


class SyncSSRClient(Protocol):
    """Synchronous SSR client protocol implemented by native and sidecar engines."""

    def render(self, page: dict[str, Any]) -> SSRResult: ...
    def invalidate(self, paths: list[str] | None = None) -> None: ...
    def stop(self) -> None: ...

    @staticmethod
    def from_config(config: SSRConfig) -> "SyncSSRClient | None":
        """Instantiate a SyncSSRClient from an SSRConfig."""
        return create_sync_ssr_client(
            mode=config.mode,
            entry=config.entry or config.bundle_path,
            pool_size=config.pool_size,
            timeout_ms=config.timeout_ms,
            sidecar_port=config.sidecar_port,
        )


class AsyncSSRClient(Protocol):
    """Asynchronous SSR client protocol implemented by native and sidecar engines."""

    async def render(self, page: dict[str, Any]) -> SSRResult: ...
    def invalidate(self, paths: list[str] | None = None) -> None: ...
    def stop(self) -> None: ...

    @staticmethod
    def from_config(config: SSRConfig) -> "AsyncSSRClient | None":
        """Instantiate an AsyncSSRClient from an SSRConfig."""
        return create_async_ssr_client(
            mode=config.mode,
            entry=config.entry or config.bundle_path,
            pool_size=config.pool_size,
            timeout_ms=config.timeout_ms,
            sidecar_port=config.sidecar_port,
            sidecar_command=config.sidecar_command,
            timeout=config.timeout,
        )


class SyncEmbeddedSSRClient:
    """Embedded QuickJS isolate pool in the vertebra-bundler Rust extension (sync)."""

    __slots__ = ("_pool",)

    def __init__(self, bundle_path: str, pool_size: int = 4, timeout_ms: int = 1000) -> None:
        bundler = _get_bundler()
        if bundler is None:
            msg = "vertebra.build._native native extension is required for SyncEmbeddedSSRClient"
            raise ImportError(msg)
        self._pool = bundler.SSRPool(bundle_path, pool_size, timeout_ms)

    @staticmethod
    def from_config(config: SSRConfig) -> "SyncEmbeddedSSRClient | None":
        """Instantiate a SyncEmbeddedSSRClient from an SSRConfig."""
        entry = config.entry or config.bundle_path
        if not entry:
            return None
        return SyncEmbeddedSSRClient(entry, pool_size=config.pool_size, timeout_ms=config.timeout_ms)

    def render(self, page: dict[str, Any]) -> SSRResult:
        """Render an Inertia page object via the native QuickJS pool."""
        try:
            result = self._pool.render(
                page.get("component", ""),
                encode_json(page),
            )
        except Exception as exc:
            if "timed out" in str(exc).lower():
                raise SSRRenderTimeoutError(str(exc)) from exc
            raise
        return SSRResult(
            html=result.body,
            head=list(result.head),
            body=result.body,
            status=200,
            fallback_csr=False,
        )

    def invalidate(self, paths: list[str] | None = None) -> None:
        """Invalidate cached modules in the QuickJS pool."""
        _ = paths
        self._pool.invalidate()

    def stop(self) -> None:
        """Shut down the QuickJS isolate pool."""
        self._pool.shutdown()


class AsyncEmbeddedSSRClient:
    """Embedded QuickJS isolate pool in the vertebra-bundler Rust extension (async)."""

    __slots__ = ("_sync_client",)

    def __init__(self, bundle_path: str, pool_size: int = 4, timeout_ms: int = 1000) -> None:
        self._sync_client = SyncEmbeddedSSRClient(bundle_path, pool_size=pool_size, timeout_ms=timeout_ms)

    @staticmethod
    def from_config(config: SSRConfig) -> "AsyncEmbeddedSSRClient | None":
        """Instantiate an AsyncEmbeddedSSRClient from an SSRConfig."""
        entry = config.entry or config.bundle_path
        if not entry:
            return None
        return AsyncEmbeddedSSRClient(entry, pool_size=config.pool_size, timeout_ms=config.timeout_ms)

    async def render(self, page: dict[str, Any]) -> SSRResult:
        """Render an Inertia page object asynchronously via the native QuickJS pool."""
        return await SyncPool.default().submit_async(self._sync_client.render, page)

    def invalidate(self, paths: list[str] | None = None) -> None:
        """Invalidate cached modules in the QuickJS pool."""
        self._sync_client.invalidate(paths)

    def stop(self) -> None:
        """Shut down the QuickJS isolate pool."""
        self._sync_client.stop()


class AsyncStdioSSRClient:
    """Asynchronous SSR client backed by an NDJSON ``SSRIPCTransport`` worker subprocess."""

    __slots__ = ("_timeout", "_transport")

    def __init__(
        self,
        command: Sequence[str] | None = None,
        *,
        entry: str | None = None,
        transport: SSRIPCTransport | None = None,
        timeout: float = 2.0,
        max_restarts: int = 3,
    ) -> None:
        """Initialize the stdio SSR client from an explicit transport, command, or JS entry path."""
        self._timeout: float = float(timeout)
        if transport is not None:
            self._transport: SSRIPCTransport = transport
        else:
            resolved_cmd: tuple[str, ...]
            if command:
                resolved_cmd = tuple(command)
            elif entry:
                runtime = shutil.which("bun") or shutil.which("node")
                if not runtime:
                    msg = "Node.js or Bun required for SSR stdio mode when sidecar_command is omitted"
                    raise RuntimeError(msg)
                resolved_cmd = (runtime, entry)
            else:
                msg = "AsyncStdioSSRClient requires transport, command, or entry"
                raise ValueError(msg)
            self._transport = StdioIPCTransport(
                resolved_cmd,
                default_timeout=self._timeout,
                max_restarts=max_restarts,
            )

    @property
    def transport(self) -> SSRIPCTransport:
        """Underlying NDJSON IPC transport communicating with the SSR worker."""
        return self._transport

    @staticmethod
    def from_config(config: SSRConfig) -> "AsyncStdioSSRClient | None":
        """Instantiate an ``AsyncStdioSSRClient`` from an ``SSRConfig``."""
        entry = config.entry or config.bundle_path
        if not config.sidecar_command and not entry:
            return None
        return AsyncStdioSSRClient(
            command=config.sidecar_command or None,
            entry=entry,
            timeout=config.timeout,
        )

    async def render(self, page: dict[str, Any]) -> SSRResult:
        """Render an Inertia page or fragment payload asynchronously over NDJSON stdio IPC."""
        try:
            response = await self._transport.send_request({"action": "render", "page": page}, timeout=self._timeout)
        except IPCTimeoutError as exc:
            raise SSRRenderTimeoutError(str(exc)) from exc
        body_content = str(response.get("body", response.get("html", "")))
        raw_head = response.get("head", [])
        head = [str(item) for item in raw_head] if isinstance(raw_head, list) else []
        status = int(response.get("status", 200))
        return SSRResult(
            html=body_content,
            head=head,
            body=body_content,
            status=status,
            fallback_csr=False,
        )

    def invalidate(self, paths: list[str] | None = None) -> None:
        """Record module invalidation in stdio mode (no-op for stateless worker requests)."""
        _ = paths

    def stop(self) -> None:
        """Synchronously terminate the underlying stdio subprocess when shutting down."""
        terminate_sync = getattr(self._transport, "terminate_sync", None)
        if callable(terminate_sync):
            terminate_sync()

    async def aclose(self) -> None:
        """Gracefully close the underlying stdio IPC transport."""
        await self._transport.close()


class SSRPlugin(InitPlugin):
    """Init plugin managing native QuickJS, sidecar, or stdio SSR clients, circuit breaker, and DI providers."""

    __slots__ = ("_async_mode", "_circuit_breaker", "_client", "_config", "_owns_client", "_state_key")

    def __init__(
        self,
        config: SSRConfig | None = None,
        *,
        client: AsyncSSRClient | SyncSSRClient | None = None,
        circuit_breaker: SSRCircuitBreaker | None = None,
        async_mode: bool = True,
        state_key: str = "ssr_client",
    ) -> None:
        """Initialize the SSR plugin with an SSRConfig, optional pre-built client, and circuit breaker."""
        self._config = config or SSRConfig()
        self._async_mode = async_mode
        self._state_key = state_key
        if circuit_breaker is not None:
            self._circuit_breaker: SSRCircuitBreaker | None = circuit_breaker
        elif self._config.circuit_breaker_enabled:
            self._circuit_breaker = SSRCircuitBreaker(
                failure_threshold=self._config.circuit_breaker_failure_threshold,
                reset_timeout=self._config.circuit_breaker_reset_timeout,
            )
        else:
            self._circuit_breaker = None

        if client is not None:
            self._client: AsyncSSRClient | SyncSSRClient | None = client
            self._owns_client = False
        else:
            entry = self._config.entry or self._config.bundle_path
            if entry or (self._config.mode == "stdio" and self._config.sidecar_command):
                self._client = create_ssr_client(
                    mode=self._config.mode,
                    entry=entry,
                    pool_size=self._config.pool_size,
                    timeout_ms=self._config.timeout_ms,
                    sidecar_port=self._config.sidecar_port,
                    sidecar_command=self._config.sidecar_command,
                    timeout=self._config.timeout,
                    async_mode=async_mode,
                )
                self._owns_client = self._client is not None
            else:
                self._client = None
                self._owns_client = False

    @property
    def config(self) -> SSRConfig:
        """Configured SSR backend and timeout settings."""
        return self._config

    @property
    def client(self) -> AsyncSSRClient | SyncSSRClient | None:
        """Active SSR client instance when initialized, otherwise ``None``."""
        return self._client

    @property
    def circuit_breaker(self) -> SSRCircuitBreaker | None:
        """Active ``SSRCircuitBreaker`` guarding SSR renders, or ``None`` when disabled."""
        return self._circuit_breaker

    def on_app_init(self, app_config: "AppConfig") -> "AppConfig":
        """Register SSR configuration, circuit breaker, client DI providers, and shutdown hooks."""
        app_config.state["ssr_config"] = self._config
        app_config.state["ssr_plugin"] = self
        app_config.state["ssr_circuit_breaker"] = self._circuit_breaker
        app_config.dependencies.setdefault(
            SSRConfig,
            Provider.value(self._config, key=SSRConfig, scope="app"),
        )
        if self._circuit_breaker is not None:
            for dep_key in (SSRCircuitBreaker, "ssr_circuit_breaker"):
                app_config.dependencies.setdefault(
                    dep_key, Provider.value(self._circuit_breaker, key=dep_key, scope="app")
                )
        if self._client is not None:
            app_config.state[self._state_key] = self._client
            proto_key: type[Any] = (
                AsyncSSRClient if inspect.iscoroutinefunction(getattr(self._client, "render", None)) else SyncSSRClient
            )
            for dep_key in (self._state_key, proto_key):
                app_config.dependencies.setdefault(dep_key, Provider.value(self._client, key=dep_key, scope="app"))
            if self._owns_client:
                aclose = getattr(self._client, "aclose", None)
                app_config.on_shutdown.append(aclose if inspect.iscoroutinefunction(aclose) else self._client.stop)
        return app_config


def _create_native_or_sidecar[E, S](
    *,
    mode: str,
    entry: str | None,
    pool_size: int,
    timeout_ms: int,
    sidecar_port: int,
    embedded_cls: Callable[..., E],
    sidecar_cls: Callable[..., S],
) -> E | S | None:
    if not entry:
        return None
    if mode == "native":
        try:
            client = embedded_cls(entry, pool_size, timeout_ms=timeout_ms)
        except ImportError:
            logger.warning("Native SSR (vertebra.build._native) unavailable. Falling back to sidecar mode.")
        except Exception:
            logger.exception("Native SSR init failed, falling back to sidecar")
        else:
            return client
    return sidecar_cls(entry, sidecar_port)


def create_sync_ssr_client(
    *,
    mode: str = "native",
    entry: str | None = None,
    pool_size: int = 4,
    timeout_ms: int = 1000,
    sidecar_port: int = 13714,
) -> SyncSSRClient | None:
    """Create the appropriate synchronous SSR client based on mode."""
    return _create_native_or_sidecar(
        mode=mode,
        entry=entry,
        pool_size=pool_size,
        timeout_ms=timeout_ms,
        sidecar_port=sidecar_port,
        embedded_cls=SyncEmbeddedSSRClient,
        sidecar_cls=SyncSidecarSSRClient,
    )


def create_async_ssr_client(
    *,
    mode: str = "native",
    entry: str | None = None,
    pool_size: int = 4,
    timeout_ms: int = 1000,
    sidecar_port: int = 13714,
    sidecar_command: Sequence[str] = (),
    timeout: float = 2.0,
) -> AsyncSSRClient | None:
    """Create the appropriate asynchronous SSR client based on mode."""
    if mode == "stdio":
        if not sidecar_command and not entry:
            return None
        return AsyncStdioSSRClient(command=sidecar_command or None, entry=entry, timeout=timeout)
    return _create_native_or_sidecar(
        mode=mode,
        entry=entry,
        pool_size=pool_size,
        timeout_ms=timeout_ms,
        sidecar_port=sidecar_port,
        embedded_cls=AsyncEmbeddedSSRClient,
        sidecar_cls=AsyncSidecarSSRClient,
    )


def create_ssr_client(
    *,
    mode: str = "native",
    entry: str | None = None,
    pool_size: int = 4,
    timeout_ms: int = 1000,
    sidecar_port: int = 13714,
    sidecar_command: Sequence[str] = (),
    timeout: float = 2.0,
    async_mode: bool = False,
) -> SyncSSRClient | AsyncSSRClient | None:
    """Create the appropriate SSR client based on mode and concurrency model."""
    if async_mode or mode == "stdio":
        return create_async_ssr_client(
            mode=mode,
            entry=entry,
            pool_size=pool_size,
            timeout_ms=timeout_ms,
            sidecar_port=sidecar_port,
            sidecar_command=sidecar_command,
            timeout=timeout,
        )
    return create_sync_ssr_client(
        mode=mode,
        entry=entry,
        pool_size=pool_size,
        timeout_ms=timeout_ms,
        sidecar_port=sidecar_port,
    )


def render_page_shell(
    page: dict[str, Any],
    result: SSRResult | None = None,
    root_template: str | None = None,
    *,
    asset_tags: ResolvedAssetTags | None = None,
    csp_nonce: str | None = None,
    static_props: dict[str, Any] | None = None,
) -> str:
    """Render full HTML page shell for Inertia or prerendering with XSS-safe JSON escaping."""
    head_items = list(result.head) if result else []
    if asset_tags is not None:
        head_items.extend(asset_tags.tags)
    nonce_attr = f' nonce="{html.escape(csp_nonce, quote=True)}"' if csp_nonce else ""
    if static_props is not None:
        escaped_static = escape_html_json(encode_json(static_props))
        head_items.append(
            f'<script id="vertebra-static-props" type="application/json"{nonce_attr}>{escaped_static}</script>'
        )
    body_content = result.body or result.html if result else ""
    page_json = escape_html_json(encode_json(page))
    app_div = (
        f'<div id="app">\n{body_content}\n'
        f'<script data-page="app" type="application/json"{nonce_attr}>\n{page_json}\n</script>\n</div>'
    )
    if root_template and (
        "<!--ssr-body-->" in root_template
        or "<!--inertia-->" in root_template
        or "@inertia" in root_template
        or "<body" in root_template.lower()
    ):
        rendered_html = root_template
        head_str = "\n".join(head_items)
        head_tokens = ("<!--ssr-head-->", "<!--inertia-head-->", "@inertiaHead")
        has_head_marker = any(token in rendered_html for token in head_tokens)
        for token in head_tokens:
            rendered_html = rendered_html.replace(token, head_str)
        if not has_head_marker and head_str and "</head>" in rendered_html.lower():
            rendered_html = re.sub(
                r"</head>",
                lambda match: f"{head_str}\n{match.group(0)}",
                rendered_html,
                count=1,
                flags=re.IGNORECASE,
            )
        has_inertia_marker = "<!--inertia-->" in rendered_html or "@inertia" in rendered_html
        if has_inertia_marker:
            if "<!--ssr-body-->" in rendered_html:
                rendered_html = rendered_html.replace("<!--ssr-body-->", body_content)
            replaced = False
            for token in ("<!--inertia-->", "@inertia"):
                if token in rendered_html:
                    rendered_html = rendered_html.replace(token, "" if replaced else app_div, 1)
                    replaced = True
            return rendered_html
        if "<!--ssr-body-->" in rendered_html:
            return rendered_html.replace("<!--ssr-body-->", app_div)
        if "</body>" in rendered_html.lower():
            return re.sub(
                r"</body>",
                lambda match: f"{app_div}\n{match.group(0)}",
                rendered_html,
                count=1,
                flags=re.IGNORECASE,
            )
        return re.sub(
            r"<body[^>]*>",
            lambda match: f"{match.group(0)}\n{app_div}",
            rendered_html,
            count=1,
            flags=re.IGNORECASE,
        )
    head_str = "\n".join(head_items)
    return (
        "<!DOCTYPE html>\n"
        "<html>\n"
        "<head>\n"
        '<meta charset="utf-8">\n'
        f"{head_str}\n"
        "</head>\n"
        "<body>\n"
        f"{app_div}\n"
        "</body>\n"
        "</html>"
    )


def prerender_routes(
    *,
    ssr_client: SyncSSRClient,
    routes: list[dict[str, Any]],
    outdir: Path,
    version: str = "prerendered",
    root_template: str | None = None,
) -> list[Path]:
    """Render a list of routes to static HTML files."""
    written: list[Path] = []

    for route in routes:
        route_path: str = route.get("path", "/")
        component: str = route.get("component", "")
        props: dict[str, Any] = route.get("props", {})

        page: dict[str, Any] = {
            "component": component,
            "props": {**props, "errors": {}},
            "url": route_path,
            "version": version,
        }

        try:
            result = ssr_client.render(page)
        except Exception:
            logger.exception("Failed to prerender %s", route_path)
            continue

        html = render_page_shell(page, result, root_template)

        clean_path = route_path.strip("/")
        out_path = outdir / "index.html" if not clean_path else outdir / clean_path / "index.html"

        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(html, encoding="utf-8")
        written.append(out_path)
        logger.info("Pre-rendered: %s -> %s", route_path, out_path)

    logger.info("Pre-rendered %d pages to %s", len(written), outdir)
    return written


class _BaseSidecarSSRClient:
    """Base class for Inertia SSR server managed as an external Node.js or Bun subprocess."""

    __slots__ = (
        "_entry",
        "_port",
        "_process",
        "_stderr_ring",
        "_stderr_thread",
        "_stdout_ring",
        "_stdout_thread",
        "_sync_http",
    )

    _STARTUP_TIMEOUT: float = 30.0
    _SHUTDOWN_TIMEOUT: float = 5.0
    _PIPE_RING_LIMIT: int = 100

    def __init__(self, entry: str, port: int = 13714) -> None:
        self._entry = entry
        self._port = port
        self._process: subprocess.Popen[bytes] | None = None
        self._stdout_ring: collections.deque[str] = collections.deque(maxlen=self._PIPE_RING_LIMIT)
        self._stderr_ring: collections.deque[str] = collections.deque(maxlen=self._PIPE_RING_LIMIT)
        self._stdout_thread: threading.Thread | None = None
        self._stderr_thread: threading.Thread | None = None
        self._sync_http: SyncHttpClient | None = None
        self._start()

    @property
    def stdout_lines(self) -> tuple[str, ...]:
        """Return up to the last 100 stdout lines captured from the sidecar process."""
        return tuple(self._stdout_ring)

    @property
    def stderr_lines(self) -> tuple[str, ...]:
        """Return up to the last 100 stderr lines captured from the sidecar process."""
        return tuple(self._stderr_ring)

    def invalidate(self, paths: list[str] | None = None) -> None:
        """Invalidate cached modules in sidecar mode."""
        _ = paths

    def stop(self) -> None:
        """Gracefully terminate the sidecar subprocess, close its HTTP pool and pipes, and join drain threads."""
        process = self._process
        self._process = None
        if process is None:
            self._join_drain_threads()
            self._close_sync_http()
            return

        if process.poll() is None:
            with contextlib.suppress(Exception):
                self._get_sync_http().request("POST", f"{self._base_url}/shutdown", body=b"", timeout_s=1.0)

        if process.poll() is None and self._signal_process(process, force=False):
            try:
                process.wait(timeout=self._SHUTDOWN_TIMEOUT)
            except subprocess.TimeoutExpired:
                self._signal_process(process, force=True)
                with contextlib.suppress(subprocess.TimeoutExpired):
                    process.wait(timeout=2)

        self._close_pipes(process)
        self._join_drain_threads()
        self._close_sync_http()

    @property
    def _base_url(self) -> str:
        return f"http://127.0.0.1:{self._port}"

    def _get_sync_http(self) -> SyncHttpClient:
        client = self._sync_http
        if client is None or client.closed:
            client = SyncHttpClient(timeout_s=5.0, follow_redirects=False, trust_env=False)
            self._sync_http = client
        return client

    def _close_sync_http(self) -> None:
        client = self._sync_http
        if client is not None:
            self._sync_http = None
            if not client.closed:
                with contextlib.suppress(Exception):
                    client.close()

    @staticmethod
    def _signal_process(process: subprocess.Popen[bytes], *, force: bool = False) -> bool:
        try:
            if hasattr(os, "killpg"):
                sig = getattr(signal, "SIGKILL", signal.SIGTERM) if force else signal.SIGTERM
                os.killpg(os.getpgid(process.pid), sig)
            elif force:
                process.kill()
            else:
                process.terminate()
        except (OSError, ProcessLookupError):
            return False
        return True

    @staticmethod
    def _drain_pipe(stream: IO[bytes], ring: collections.deque[str]) -> None:
        try:
            for raw_line in stream:
                ring.append(raw_line.decode("utf-8", errors="replace").rstrip("\r\n"))
        except (OSError, ValueError):
            pass

    def _join_drain_threads(self) -> None:
        threads = (self._stdout_thread, self._stderr_thread)
        self._stdout_thread = None
        self._stderr_thread = None
        for thread in threads:
            if thread is not None and thread.is_alive():
                thread.join(timeout=1.0)

    @staticmethod
    def _close_pipes(process: subprocess.Popen[bytes]) -> None:
        for stream in (process.stdin, process.stdout, process.stderr):
            if stream is not None:
                with contextlib.suppress(OSError, ValueError):
                    stream.close()

    @staticmethod
    def _parse_sidecar_response(content: bytes) -> SSRResult:
        result = decode_json(content)
        body_content = result.get("body", "")
        return SSRResult(
            html=body_content,
            head=result.get("head", []),
            body=body_content,
            status=200,
            fallback_csr=False,
        )

    def _render_sync(self, page: dict[str, Any]) -> SSRResult:
        """Render an Inertia page object synchronously via pooled HTTP POST to the sidecar."""
        data = encode_json(page, as_bytes=True)
        try:
            resp = self._get_sync_http().request(
                "POST",
                f"{self._base_url}/render",
                headers={"Content-Type": "application/json"},
                body=data,
                timeout_s=5.0,
            )
            resp.raise_for_status()
            return self._parse_sidecar_response(resp.content)
        except Exception as exc:
            msg = f"SSR sidecar render failed: {exc}"
            raise RuntimeError(msg) from exc

    def _start(self) -> None:
        runtime = shutil.which("bun") or shutil.which("node")
        if not runtime:
            msg = "Node.js or Bun required for SSR sidecar mode"
            raise RuntimeError(msg)

        env = {**os.environ, "PORT": str(self._port)}
        self._stdout_ring.clear()
        self._stderr_ring.clear()

        self._process = subprocess.Popen(
            [runtime, self._entry],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=True,
        )

        for stream, ring, attr, label in (
            (self._process.stdout, self._stdout_ring, "_stdout_thread", "stdout"),
            (self._process.stderr, self._stderr_ring, "_stderr_thread", "stderr"),
        ):
            if stream is not None:
                thread = threading.Thread(
                    target=self._drain_pipe,
                    args=(stream, ring),
                    name=f"vertebra-ssr-{label}",
                    daemon=True,
                )
                setattr(self, attr, thread)
                thread.start()

        if not self._wait_for_health():
            self.stop()
            tail = "\n".join(self._stderr_ring)
            msg = f"SSR server failed to start on port {self._port}"
            if tail:
                msg = f"{msg}\n{tail}"
            raise RuntimeError(msg)

        logger.info("SSR sidecar ready on port %d", self._port)

    def _wait_for_health(self, timeout: float | None = None) -> bool:
        if timeout is None:
            timeout = self._STARTUP_TIMEOUT
        deadline = time.monotonic() + timeout
        interval = 0.1
        while time.monotonic() < deadline:
            if self._process is not None and self._process.poll() is not None:
                return False
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(0.5)
                try:
                    s.connect(("127.0.0.1", self._port))
                except (ConnectionRefusedError, OSError):
                    pass
                else:
                    return True
            time.sleep(interval)
            interval = min(interval * 1.5, 1.0)
        return False


class SyncSidecarSSRClient(_BaseSidecarSSRClient):
    """Inertia SSR server managed as an external Node.js or Bun subprocess (sync)."""

    @staticmethod
    def from_config(config: SSRConfig) -> "SyncSidecarSSRClient | None":
        """Instantiate a SyncSidecarSSRClient from an SSRConfig."""
        entry = config.entry or config.bundle_path
        if not entry:
            return None
        return SyncSidecarSSRClient(entry, port=config.sidecar_port)

    def render(self, page: dict[str, Any]) -> SSRResult:
        """Render an Inertia page object via HTTP POST to the sidecar /render endpoint."""
        return self._render_sync(page)


class AsyncSidecarSSRClient(_BaseSidecarSSRClient):
    """Inertia SSR server managed as an external Node.js or Bun subprocess (async)."""

    __slots__ = ("_async_http",)

    def __init__(self, entry: str, port: int = 13714) -> None:
        self._async_http: AsyncHttpClient | None = None
        super().__init__(entry, port=port)

    @staticmethod
    def from_config(config: SSRConfig) -> "AsyncSidecarSSRClient | None":
        """Instantiate an AsyncSidecarSSRClient from an SSRConfig."""
        entry = config.entry or config.bundle_path
        if not entry:
            return None
        return AsyncSidecarSSRClient(entry, port=config.sidecar_port)

    async def render(self, page: dict[str, Any]) -> SSRResult:
        """Render an Inertia page object asynchronously via pooled HTTP POST to the sidecar."""
        data = encode_json(page, as_bytes=True)
        try:
            resp = await self._get_async_http().request(
                "POST",
                f"{self._base_url}/render",
                headers={"Content-Type": "application/json"},
                body=data,
                timeout_s=5.0,
            )
            resp.raise_for_status()
            return self._parse_sidecar_response(resp.content)
        except Exception as exc:
            msg = f"SSR sidecar render failed: {exc}"
            raise RuntimeError(msg) from exc

    def stop(self) -> None:
        """Close the pooled async HTTP client and stop the sidecar subprocess."""
        self._close_async_http()
        super().stop()

    async def aclose(self) -> None:
        """Close the pooled async HTTP client and terminate the sidecar subprocess off the event loop."""
        await asyncio.to_thread(self.stop)

    def _get_async_http(self) -> AsyncHttpClient:
        client = self._async_http
        if client is None or client.closed:
            client = AsyncHttpClient(timeout_s=5.0, follow_redirects=False, trust_env=False)
            self._async_http = client
        return client

    def _close_async_http(self) -> None:
        client = self._async_http
        if client is not None:
            self._async_http = None
            if not client.closed:
                with contextlib.suppress(Exception):
                    client.close()


_UNLOADED_BUNDLER: object = object()
_BUNDLER_LOCK = threading.Lock()
_bundler: Any = _UNLOADED_BUNDLER


def _get_bundler() -> Any | None:
    """Lazily import and cache ``vertebra.build._native`` on first native SSR pool creation."""
    global _bundler
    if _bundler is _UNLOADED_BUNDLER:
        with _BUNDLER_LOCK:
            if _bundler is _UNLOADED_BUNDLER:
                _bundler = import_optional("vertebra.build._native")
    return _bundler
