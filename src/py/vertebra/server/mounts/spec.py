"""Lazy import-string mount specification parsing, resolution, mount runners, and CLI composition."""

import asyncio
import concurrent.futures
import logging
import os
from collections.abc import Coroutine, Iterable, Mapping, Sequence
from contextlib import suppress
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

import msgspec

from vertebra._vertebra import (
    Request as _NativeRequest,
)
from vertebra._vertebra import (
    RequestBatch,
    drive_asgi_batch,
    submit_stream_frame,
)
from vertebra.server.loops import EventLoopPool
from vertebra.server.protocols.asgi.queues import AsgiResponse
from vertebra.server.protocols.asgi.runner import AsgiRunner
from vertebra.server.protocols.detect import InterfaceMode, detect_interface
from vertebra.server.protocols.rsgi.adapter import RsgiAdapter
from vertebra.server.protocols.wsgi.adapter import WsgiAdapter
from vertebra.server.responses import submit_response
from vertebra.server.routing.direct import attach_framework_fastpath
from vertebra.typing import ImproperConfigurationError, VertebraError
from vertebra.utils.config_tools import read_pyproject_section
from vertebra.utils.module_loader import ensure_module, import_app
from vertebra.utils.serializers import decode_json, encode_json

if TYPE_CHECKING:
    from vertebra.framework.app import Vertebra

__all__ = (
    "MOUNT_ENTRYPOINT_APP_PATH",
    "VALID_MOUNT_PROTOCOLS",
    "MountSpec",
    "WorkerStartupError",
    "_instantiate_mount_runners",
    "build_mounted_app_from_env",
    "deserialize_mount_specs",
    "load_mounts_pyproject_config",
    "merge_mount_specs",
    "parse_mount_spec",
    "resolve_mount_target",
    "serialize_mount_specs",
    "validate_mount_target_spec",
)

logger = logging.getLogger(__name__)
MOUNT_ENTRYPOINT_APP_PATH: str = "vertebra.server.mounts.spec:app"
VALID_MOUNT_PROTOCOLS: frozenset[str] = frozenset({"auto", "asgi", "wsgi", "rsgi"})
_DEFAULT_ASGI_BATCH_TIMEOUT_SECONDS: float = 30.0


class WorkerStartupError(VertebraError, RuntimeError):
    """Raised when a lazy mount import, ASGI lifespan, RSGI ``__rsgi_init__`` hook, or native WebSocket route setup fails during worker startup."""

    def __init__(self, prefix: str, phase: Literal["import", "lifespan", "rsgi_init", "websocket"]) -> None:
        self.prefix = prefix
        self.phase = phase
        super().__init__(f"Worker startup failed during {phase} for mount {prefix!r}")


class MountSpec(msgspec.Struct, frozen=True, gc=False):
    """Immutable specification for a lazy sub-application mount."""

    prefix: str
    target: str
    protocol: str = "auto"
    include_in_schema: bool = True
    inherit_state: bool = True
    inherit_before_send: bool = True


def validate_mount_target_spec(target: str, *, prefix: str = "") -> str:
    """Validate a ``module:attr`` or ``module:factory()`` mount import specification.

    Args:
        target: Import string to validate.
        prefix: Optional mount prefix included in error messages.

    Returns:
        Trimmed target string.

    Raises:
        ValueError: If the target string is empty or not in ``module:attr`` format.
    """
    cleaned = target.strip()
    location = f" for prefix {prefix!r}" if prefix else ""
    if not cleaned or ":" not in cleaned:
        msg = f"Mount target{location} must be in 'module:attr' format, got: {target!r}"
        raise ValueError(msg)
    module_path, attr_spec = cleaned.rsplit(":", 1)
    attr_spec_stripped = attr_spec.strip()
    if "(" in attr_spec_stripped or ")" in attr_spec_stripped:
        if not attr_spec_stripped.endswith("()") or "(" in attr_spec_stripped[:-2] or ")" in attr_spec_stripped[:-2]:
            msg = f"Mount factory target{location} does not accept arguments or malformed parentheses, got: {target!r}"
            raise ValueError(msg)
        attr_name = attr_spec_stripped[:-2]
    else:
        attr_name = attr_spec_stripped
    if not module_path.strip() or not attr_name.strip():
        msg = f"Mount target{location} must specify non-empty module and attribute, got: {target!r}"
        raise ValueError(msg)
    return cleaned


def resolve_mount_target(target: Any, *, prefix: str = "") -> Any:
    """Resolve a mount target, importing ``module:attr`` strings lazily and passing live objects through.

    Supports both direct attributes (``pkg.mod:app``) and zero-argument factory
    callables denoted with trailing parentheses (``pkg.mod:create_app()``).

    Args:
        target: Live application object or ``module:attr`` import specification string.
        prefix: Optional mount prefix included in error messages.

    Returns:
        Resolved application object.

    Raises:
        ValueError: If a string target is malformed or a factory target is not callable.
        ImportError: If the target module cannot be imported.
        AttributeError: If the target attribute does not exist on the imported module.
    """
    if not isinstance(target, str):
        return target
    cleaned = validate_mount_target_spec(target, prefix=prefix)
    if cleaned.endswith("()"):
        raw = import_app(cleaned[:-2], call_factory=False)
        if not callable(raw):
            location = f" for prefix {prefix!r}" if prefix else ""
            msg = f"Mount factory target{location} is not callable: {target!r}"
            raise ValueError(msg)
        return raw()
    return import_app(cleaned)


def parse_mount_spec(raw: str) -> MountSpec:
    """Parse a CLI ``PREFIX=MODULE:ATTR[@PROTOCOL]`` mount specification.

    Args:
        raw: Raw CLI mount string such as ``/legacy=pkg.wsgi:app@wsgi``.

    Returns:
        Parsed immutable ``MountSpec``.

    Raises:
        ValueError: If the syntax, target format, or protocol name is invalid.
    """
    text = raw.strip()
    if "=" not in text:
        msg = f"Mount specification must use 'PREFIX=MODULE:ATTR[@PROTOCOL]' format, got: {raw!r}"
        raise ValueError(msg)
    raw_prefix, rhs = text.split("=", 1)
    if not raw_prefix.strip():
        msg = f"Mount specification prefix cannot be empty, got: {raw!r}"
        raise ValueError(msg)
    prefix = _normalize_mount_prefix(raw_prefix)
    rhs = rhs.strip()
    protocol = "auto"
    if "@" in rhs:
        rhs, raw_protocol = rhs.rsplit("@", 1)
        protocol = raw_protocol.strip().lower()
        if protocol not in VALID_MOUNT_PROTOCOLS:
            allowed = ", ".join(sorted(VALID_MOUNT_PROTOCOLS))
            msg = f"Invalid mount protocol {raw_protocol!r} for prefix {prefix or '/'!r}; expected one of: {allowed}"
            raise ValueError(msg)
    target = validate_mount_target_spec(rhs, prefix=prefix or "/")
    return MountSpec(prefix=prefix, target=target, protocol=protocol)


def serialize_mount_specs(specs: Sequence[MountSpec]) -> str:
    """Serialize mount specifications to a JSON string for environment transport."""
    return encode_json(list(specs))


def deserialize_mount_specs(raw: str) -> tuple[MountSpec, ...]:
    """Deserialize mount specifications from a JSON string."""
    if not raw or not raw.strip():
        return ()
    decoded = decode_json(raw)
    if not isinstance(decoded, list):
        msg = f"VERTEBRA_MOUNTS must decode to a JSON list, got: {type(decoded).__name__}"
        raise ValueError(msg)
    specs: list[MountSpec] = []
    for item in decoded:
        if not isinstance(item, Mapping):
            msg = f"Each VERTEBRA_MOUNTS entry must be an object, got: {type(item).__name__}"
            raise ValueError(msg)
        prefix = _normalize_mount_prefix(str(item.get("prefix", "")))
        target = validate_mount_target_spec(str(item.get("target", "")), prefix=prefix or "/")
        protocol = str(item.get("protocol", "auto")).strip().lower() or "auto"
        if protocol not in VALID_MOUNT_PROTOCOLS:
            allowed = ", ".join(sorted(VALID_MOUNT_PROTOCOLS))
            msg = f"Invalid mount protocol {protocol!r} for prefix {prefix or '/'!r}; expected one of: {allowed}"
            raise ValueError(msg)
        specs.append(
            MountSpec(
                prefix=prefix,
                target=target,
                protocol=protocol,
                include_in_schema=bool(item.get("include_in_schema", True)),
                inherit_state=bool(item.get("inherit_state", True)),
                inherit_before_send=bool(item.get("inherit_before_send", True)),
            )
        )
    return tuple(specs)


def merge_mount_specs(
    base_specs: Sequence[MountSpec],
    override_specs: Sequence[MountSpec],
) -> tuple[MountSpec, ...]:
    """Merge mount specs preserving order while allowing override_specs to replace matching prefixes."""
    merged: dict[str, MountSpec] = {}
    for spec in base_specs:
        merged[spec.prefix] = spec
    for spec in override_specs:
        merged[spec.prefix] = spec
    return tuple(merged.values())


def load_mounts_pyproject_config(project_dir: Path | None = None) -> tuple[MountSpec, ...]:
    """Read ``[tool.vertebra.mounts]`` entries from ``pyproject.toml`` when present.

    Supports both shorthand string entries (``"/api" = "pkg.asgi:app@asgi"``) and
    table entries (``"/legacy" = { target = "pkg.wsgi:app", protocol = "wsgi" }``).

    Args:
        project_dir: Directory containing ``pyproject.toml``. Defaults to ``Path.cwd()``.

    Returns:
        Tuple of parsed ``MountSpec`` entries in declaration order.
    """
    root = project_dir if project_dir is not None else Path.cwd()
    pyproject_path = root / "pyproject.toml"
    if not pyproject_path.is_file():
        return ()
    mounts_cfg = read_pyproject_section("mounts", start_path=pyproject_path)
    if not mounts_cfg:
        return ()
    specs: list[MountSpec] = []
    for raw_prefix, entry in mounts_cfg.items():
        prefix_str = str(raw_prefix).strip()
        if isinstance(entry, str):
            specs.append(parse_mount_spec(f"{prefix_str}={entry}"))
        elif isinstance(entry, Mapping):
            prefix = _normalize_mount_prefix(prefix_str)
            raw_target = entry.get("target")
            if not isinstance(raw_target, str):
                msg = f"[tool.vertebra.mounts] entry for {prefix_str!r} must include a string 'target'"
                raise ValueError(msg)
            protocol = str(entry.get("protocol", "auto")).strip().lower() or "auto"
            if protocol not in VALID_MOUNT_PROTOCOLS:
                allowed = ", ".join(sorted(VALID_MOUNT_PROTOCOLS))
                msg = f"Invalid mount protocol {protocol!r} for prefix {prefix_str!r}; expected one of: {allowed}"
                raise ValueError(msg)
            target = validate_mount_target_spec(raw_target, prefix=prefix or "/")
            specs.append(
                MountSpec(
                    prefix=prefix,
                    target=target,
                    protocol=protocol,
                    include_in_schema=bool(entry.get("include_in_schema", True)),
                    inherit_state=bool(entry.get("inherit_state", True)),
                    inherit_before_send=bool(entry.get("inherit_before_send", True)),
                )
            )
        else:
            msg = f"Unsupported [tool.vertebra.mounts] value for {prefix_str!r}: {type(entry).__name__}"
            raise ValueError(msg)
    return tuple(specs)


def build_mounted_app_from_env(environ: Mapping[str, str] | None = None) -> "Vertebra":
    """Construct a composite ``Vertebra`` app from ``VERTEBRA_MOUNTS`` and optional ``VERTEBRA_BASE_APP``.

    When the base app is a ``Vertebra`` app, a mount spec replaces the app's own mount at the
    same prefix in place; the other mounts keep their order.

    Args:
        environ: Optional environment mapping. Defaults to ``os.environ``.

    Returns:
        Configured ``Vertebra`` app with lazy string mounts attached.
    """
    vertebra_cls: type[Vertebra] = ensure_module("vertebra.framework.app").Vertebra

    env = os.environ if environ is None else environ
    raw_mounts = env.get("VERTEBRA_MOUNTS", "").strip()
    mount_specs = deserialize_mount_specs(raw_mounts) if raw_mounts else ()
    base_app_path = env.get("VERTEBRA_BASE_APP", "").strip()

    root_app: Vertebra
    if base_app_path:
        loaded_base = import_app(base_app_path)
        if isinstance(loaded_base, vertebra_cls):
            _apply_mount_overrides(loaded_base, mount_specs)
            return loaded_base
        root_app = vertebra_cls()
        for spec in mount_specs:
            root_app.mount(
                spec.prefix or "/",
                spec.target,
                protocol=spec.protocol,
                lazy=True,
                include_in_schema=spec.include_in_schema,
                inherit_state=spec.inherit_state,
                inherit_before_send=spec.inherit_before_send,
            )
        has_root = any(spec.prefix == "" for spec in mount_specs)
        if not has_root:
            base_proto = env.get("VERTEBRA_INTERFACE", "auto").strip().lower() or "auto"
            root_app.mount("/", loaded_base, protocol=base_proto)
        return root_app

    root_app = vertebra_cls()
    for spec in mount_specs:
        root_app.mount(
            spec.prefix or "/",
            spec.target,
            protocol=spec.protocol,
            lazy=True,
            include_in_schema=spec.include_in_schema,
            inherit_state=spec.inherit_state,
            inherit_before_send=spec.inherit_before_send,
        )
    return root_app


def _apply_mount_overrides(app: "Vertebra", mount_specs: Sequence[MountSpec]) -> None:
    """Mount ``mount_specs`` on ``app``, each replacing the app's own mounts at the same prefix.

    A replaced mount keeps its position and any later mount at that prefix is dropped. Specs
    whose prefix the app does not mount are appended in order.

    Args:
        app: Base application whose declared mounts the specs override.
        mount_specs: CLI and ``pyproject.toml`` mount specs.
    """
    entries = app._mounts
    options = app._mount_options
    for spec in mount_specs:
        matches = [index for index, entry in enumerate(entries) if _normalize_mount_prefix(entry[0]) == spec.prefix]
        first_match = matches[0] if matches else None
        for index in reversed(matches):
            del entries[index]
            if index < len(options):
                del options[index]
        app.mount(
            spec.prefix or "/",
            spec.target,
            protocol=spec.protocol,
            lazy=True,
            include_in_schema=spec.include_in_schema,
            inherit_state=spec.inherit_state,
            inherit_before_send=spec.inherit_before_send,
        )
        if first_match is not None and first_match < len(entries) - 1:
            override = entries.pop()
            override_opts = options.pop()
            entries.insert(first_match, override)
            options.insert(first_match, override_opts)


def _normalize_mount_prefix(prefix: str) -> str:
    """Normalize a mount prefix so root maps to empty string and sub-paths have no trailing slash."""
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in prefix):
        msg = f"Control characters are not allowed in mount prefix {prefix!r}"
        raise ValueError(msg)
    cleaned = prefix.strip()
    if "?" in cleaned or "#" in cleaned:
        msg = f"Query strings and fragments are not allowed in mount prefix {prefix!r}"
        raise ValueError(msg)
    if not cleaned:
        return ""
    if not cleaned.startswith("/"):
        cleaned = f"/{cleaned}"
    while "//" in cleaned:
        cleaned = cleaned.replace("//", "/")
    cleaned = cleaned.rstrip("/")
    if not cleaned:
        return ""
    for segment in cleaned[1:].split("/"):
        if "{" not in segment and "}" not in segment:
            continue
        if not (segment.startswith("{") and segment.endswith("}")):
            msg = f"Invalid parameterized mount prefix segment {segment!r} in {prefix!r}"
            raise ValueError(msg)
        inner = segment[1:-1]
        if "{" in inner or "}" in inner:
            msg = f"Nested braces are not allowed in mount prefix segment {segment!r} in {prefix!r}"
            raise ValueError(msg)
        inner = inner.strip()
        if not inner:
            msg = f"Empty parameter segment in mount prefix {prefix!r}"
            raise ValueError(msg)
        if ":" in inner:
            name, param_type = inner.split(":", 1)
            if not name.strip() or not param_type.strip():
                msg = f"Invalid parameter expression {segment!r} in mount prefix {prefix!r}"
                raise ValueError(msg)
    return cleaned


def _resolve_asgi_batch_timeout() -> float | None:
    """Resolve ``VERTEBRA_ASGI_BATCH_TIMEOUT`` (seconds) for buffered sharded batches.

    Unset or empty means the 30 second default. ``0`` or ``none`` (any case) disables the
    timeout. Any other value must be a positive number of seconds.

    Raises:
        ImproperConfigurationError: When the value is negative or not a number.
    """
    raw = os.environ.get("VERTEBRA_ASGI_BATCH_TIMEOUT", "").strip()
    if not raw:
        return _DEFAULT_ASGI_BATCH_TIMEOUT_SECONDS
    if raw.lower() == "none":
        return None
    msg = f"VERTEBRA_ASGI_BATCH_TIMEOUT must be a non-negative number of seconds or 'none', got {raw!r}"
    try:
        timeout = float(raw)
    except ValueError as exc:
        raise ImproperConfigurationError(msg) from exc
    if timeout < 0:
        raise ImproperConfigurationError(msg)
    return None if timeout == 0 else timeout


def _resolve_configured_interface() -> InterfaceMode:
    """Resolve optional VERTEBRA_INTERFACE override when mount protocol is 'auto'."""
    raw = os.environ.get("VERTEBRA_INTERFACE", "auto").strip().lower()
    if raw == "asgi":
        return "asgi"
    if raw == "rsgi":
        return "rsgi"
    if raw == "wsgi":
        return "wsgi"
    return "auto"


def _consume_task_exception(task: asyncio.Task[Any]) -> None:
    """Retrieve unhandled task exceptions so cancelled or failed timed-out tasks emit zero warnings."""
    if not task.cancelled():
        with suppress(BaseException):
            task.exception()


async def _cancel_and_await_task(task: asyncio.Task[Any]) -> None:
    """Cancel a scheduled asyncio task on its owning loop and await its completion."""
    if not task.done():
        task.cancel()
        with suppress(BaseException):
            await asyncio.wait_for(asyncio.shield(task), timeout=0.25)
    if task.done() and not task.cancelled():
        with suppress(BaseException):
            task.exception()


async def _drain_loop_tick() -> None:
    """Yield one event-loop turn so queued call_soon_threadsafe cancellations run."""
    return


class _AsgiMountRunner:
    """Sharded ASGI mount runner dispatching across an ``EventLoopPool``."""

    __slots__ = ("_batch_timeout", "_inherit_before_send", "_inherit_state", "_pool", "_runner", "_ws_middlewares")

    def __init__(
        self,
        app: Any,
        pool: EventLoopPool,
        *,
        mount_prefix: str = "",
        lifespan_state: dict[str, Any] | None = None,
        batch_timeout: float | None = _DEFAULT_ASGI_BATCH_TIMEOUT_SECONDS,
    ) -> None:
        """Initialize the sharded ASGI mount runner.

        Args:
            app: ASGI 3.0 application callable.
            pool: Sharded event loop pool.
            mount_prefix: Path prefix stripped before building the ASGI scope.
            lifespan_state: Shared lifespan state dictionary.
            batch_timeout: Seconds to wait for a buffered batch before answering 504 and
                cancelling the request tasks. ``None`` waits without a timeout.
        """
        self._pool = pool
        self._batch_timeout = batch_timeout
        self._inherit_before_send = True
        self._inherit_state = True
        self._ws_middlewares: tuple[Any, ...] = ()
        self._runner = AsgiRunner(
            app,
            loop=pool.primary_loop,
            mount_prefix=mount_prefix,
            lifespan_state=lifespan_state,
        )

    @property
    def runner(self) -> AsgiRunner:
        """Return the underlying ``AsgiRunner``."""
        return self._runner

    @property
    def batch_timeout(self) -> float | None:
        """Return the batch timeout in seconds, or None when batches wait without a timeout."""
        return self._batch_timeout

    @property
    def __vertebra_fastpath_attached__(self) -> bool:
        """Return True when a zero-copy DirectRouteDispatcher wrapper is attached to the underlying runner."""
        return self._runner.__vertebra_fastpath_attached__

    def __call__(self, requests: list[Any]) -> list[AsgiResponse]:
        """Run a batch across the sharded loop pool, answering 504 for requests past ``batch_timeout``."""
        if not requests:
            return []
        tasks: list[tuple[asyncio.AbstractEventLoop, asyncio.Task[AsgiResponse]] | None] = [None] * len(requests)

        async def _run_tracked(idx: int, req: Any) -> AsgiResponse:
            task = asyncio.current_task()
            if task is not None:
                tasks[idx] = (asyncio.get_running_loop(), task)
            return await self._runner.run_single(req)

        coros: list[Coroutine[Any, Any, AsgiResponse]] = [_run_tracked(idx, req) for idx, req in enumerate(requests)]
        futures = self._pool.schedule_batch(coros)
        _done, not_done = concurrent.futures.wait(futures, timeout=self._batch_timeout)
        if not_done:
            cancel_waits: list[concurrent.futures.Future[None]] = []
            has_unstarted = False
            for idx, fut in enumerate(futures):
                if fut not in not_done:
                    continue
                fut.cancel()
                entry = tasks[idx]
                if entry is None:
                    has_unstarted = True
                    continue
                owner_loop, task = entry
                if not task.done() and not owner_loop.is_closed():
                    task.add_done_callback(_consume_task_exception)
                    with suppress(RuntimeError):
                        cancel_waits.append(asyncio.run_coroutine_threadsafe(_cancel_and_await_task(task), owner_loop))
                elif task.done() and not task.cancelled():
                    with suppress(BaseException):
                        task.exception()
            if has_unstarted:
                for loop in self._pool.loops:
                    if loop.is_running() and not loop.is_closed():
                        with suppress(RuntimeError):
                            cancel_waits.append(asyncio.run_coroutine_threadsafe(_drain_loop_tick(), loop))
            for cancel_fut in cancel_waits:
                with suppress(Exception):
                    cancel_fut.result(timeout=0.5)
        results: list[AsgiResponse] = []
        for req, fut in zip(requests, futures, strict=True):
            req_id = req.request_id
            if fut in not_done:
                results.append(
                    AsgiResponse(
                        status=504,
                        headers=[("content-type", "text/plain")],
                        body=b"Gateway Timeout",
                        request_id=req_id,
                    )
                )
                continue
            try:
                results.append(fut.result())
            except Exception:
                logger.exception("Sharded ASGI mount request failed (request_id=%d)", req_id)
                results.append(
                    AsgiResponse(
                        status=500,
                        headers=[("content-type", "text/plain")],
                        body=b"Internal Server Error",
                        request_id=req_id,
                    )
                )
        return results

    def spawn_batch(self, requests: RequestBatch | Iterable[Any]) -> None:
        """Schedule a batch across the sharded event loop pool via drive_asgi_batch."""
        if self._runner._on_chunk is None:
            if isinstance(requests, RequestBatch):
                if len(requests) == 0:
                    return
                drive_asgi_batch(
                    self._runner.dispatch_app,
                    requests,
                    loop_obj=self._pool.next_loop(),
                    root_path=self._runner.mount_prefix,
                    lifespan_state=self._runner.lifespan_state or None,
                )
                return

            req_list = requests if isinstance(requests, list | tuple) else list(requests)
            if not req_list:
                return
            if isinstance(req_list[0], _NativeRequest):
                drive_asgi_batch(
                    self._runner.dispatch_app,
                    req_list,
                    loop_obj=self._pool.next_loop(),
                    root_path=self._runner.mount_prefix,
                    lifespan_state=self._runner.lifespan_state or None,
                )
                return
            coros = [self._execute_and_submit(req) for req in req_list]
            self._pool.spawn_batch(coros)
            return

        coros = [self._execute_and_submit(req) for req in requests]
        if coros:
            self._pool.spawn_batch(coros)

    async def _execute_and_submit(self, request: Any) -> None:
        req_id = request.request_id
        await self._runner._execute_and_submit(
            request,
            req_id,
            stream_submitter=submit_stream_frame,
            unary_submitter=submit_response,
        )


def _instantiate_mount_runners(
    mounts: Sequence[tuple[str, Any, str]],
    scheduler: EventLoopPool | None = None,
    *,
    lifespan_states: dict[str, dict[str, Any]] | None = None,
) -> list[tuple[str, Any, str]]:
    """Build ``(prefix, runner_callable, resolved_protocol)`` tuples for each mount."""
    primary_loop: asyncio.AbstractEventLoop | None = scheduler.primary_loop if scheduler is not None else None
    configured_iface = _resolve_configured_interface()
    asgi_batch_timeout = _resolve_asgi_batch_timeout()
    result: list[tuple[str, Any, str]] = []
    for prefix, raw_app, protocol in mounts:
        resolved_app = resolve_mount_target(raw_app, prefix=prefix)
        resolved: str = detect_interface(resolved_app, configured=configured_iface) if protocol == "auto" else protocol
        app = attach_framework_fastpath(resolved_app, mount_prefix=prefix, protocol=resolved)
        state = lifespan_states.get(prefix) if lifespan_states is not None else None
        if resolved == "asgi":
            if scheduler is not None and scheduler.size > 1:
                runner: Any = _AsgiMountRunner(
                    app,
                    scheduler,
                    mount_prefix=prefix,
                    lifespan_state=state,
                    batch_timeout=asgi_batch_timeout,
                )
            else:
                runner = AsgiRunner(
                    app,
                    loop=primary_loop,
                    mount_prefix=prefix,
                    lifespan_state=state,
                )
            result.append((prefix, runner, "asgi"))
        elif resolved == "rsgi":
            init_fn = getattr(app, "__rsgi_init__", None)
            if callable(init_fn) and primary_loop is not None:
                try:
                    init_fn(primary_loop)
                except Exception as exc:
                    raise WorkerStartupError(prefix, "rsgi_init") from exc
            adapter = RsgiAdapter(app, mount_prefix=prefix)
            result.append((prefix, adapter, "rsgi"))
        elif resolved == "wsgi":
            wsgi_adapter = WsgiAdapter(app, mount_prefix=prefix)
            result.append((prefix, wsgi_adapter, "wsgi"))
        else:
            msg = f"Unknown mount protocol: {resolved!r}"
            raise ValueError(msg)
    return result


def __getattr__(name: str) -> Any:
    """Resolve ``vertebra.server.mounts.spec:app`` lazily from environment mount specs."""
    if name == "app":
        return build_mounted_app_from_env()
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)
