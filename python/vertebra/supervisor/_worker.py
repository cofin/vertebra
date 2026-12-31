"""Vertebra worker process entrypoint.

This module is the entry point for each Python worker process. It is
invoked by the Rust supervisor with environment variables that describe
the transport channel to connect to.

Transport modes:
    inprocess (default): Uses BatchBridge (crossbeam channels) for in-process workers.
    shm: Uses SPSC ring pairs via inherited FDs for forked workers.

Environment variables (set by supervisor):
    VERTEBRA_TRANSPORT_MODE: "inprocess" or "shm" (default: "inprocess")
    VERTEBRA_APP:            App import path (e.g. "myapp:app")
    VERTEBRA_WORKER_ID:      Integer worker index (for logging)
    VERTEBRA_NATIVE:         "1" (default) for native dispatch or "0" for ASGI/gateway mount
    VERTEBRA_INTERFACE:      "auto" (default), "asgi", "rsgi", "rsgi-sync", or "wsgi"
"""

import inspect
import logging
import os
import signal
import sys
import threading
from collections.abc import Callable, Generator
from contextlib import contextmanager
from typing import Any

from vertebra.framework.app import Vertebra
from vertebra.server.gil_audit import GilAuditReport
from vertebra.server.protocols.detect import InterfaceMode, detect_interface
from vertebra.server.responses.coercion import coerce_response
from vertebra.server.routing.paths import make_handler_id
from vertebra.server.worker import WorkerStartupError, run_worker
from vertebra.supervisor.integration import EXIT_STARTUP_FAILURE, ensure_vertebra_integration
from vertebra.telemetry.logging_setup import configure_logging_from_env
from vertebra.utils.module_loader import import_app

__all__ = ("EXIT_STARTUP_FAILURE", "main", "resolve_worker_targets")

_INTERFACE_MODES: dict[str, InterfaceMode] = {
    "asgi": "asgi",
    "rsgi": "rsgi",
    "rsgi-sync": "rsgi-sync",
    "wsgi": "wsgi",
}


def resolve_worker_targets(
    app: Any,
    *,
    native: bool = True,
    interface: str = "auto",
) -> tuple[dict[int, Callable[..., Any]], list[tuple[str, Any, str]]]:
    """Resolve native handler mapping and sub-application mounts without double-mounting Vertebra instances."""
    normalized_interface: InterfaceMode = _INTERFACE_MODES.get(interface, "auto")
    ensure_vertebra_integration(app, native=native)
    if isinstance(app, Vertebra):
        app.ensure_dev_welcome_route()
        if native:
            return dict(app._handlers), list(app.mounts)
        if not app._handlers and app.mounts and not callable(app):
            return {}, list(app.mounts)
        asgi_target = app if callable(app) else _build_app_asgi_adapter(app)
        protocol = "asgi" if normalized_interface == "auto" else normalized_interface
        return {}, [("/", asgi_target, protocol)]

    resolved_protocol = (
        "asgi"
        if not native and normalized_interface == "auto"
        else detect_interface(app, configured=normalized_interface)
    )
    return {}, [("/", app, resolved_protocol)]


def main() -> None:
    """Initialize a worker process and start the batch runner loop.

    The application is imported before logging is configured so root handlers
    installed by user code at import time win; ``configure_logging_from_env``
    then leaves them untouched. Import and startup failures log one root-cause
    traceback and exit with ``EXIT_STARTUP_FAILURE``.
    """
    if any(arg in {"-h", "--help"} for arg in sys.argv[1:]):
        sys.stdout.write("Usage: python -m vertebra.supervisor._worker\n")
        return

    transport_mode = os.environ.get("VERTEBRA_TRANSPORT_MODE", "inprocess")
    app_path = os.environ["VERTEBRA_APP"]
    worker_id = int(os.environ.get("VERTEBRA_WORKER_ID", "0"))

    logger = logging.getLogger(f"vertebra.worker.{worker_id}")

    os.environ.setdefault("VERTEBRA_SERVER_ACTIVE", "1")
    before_extensions = GilAuditReport.snapshot_loaded_extensions()

    raw_native = os.environ.get("VERTEBRA_NATIVE", "1").strip().lower()
    native = raw_native not in {"0", "false", "no", "off"}
    interface = os.environ.get("VERTEBRA_INTERFACE", "auto").strip().lower()
    try:
        app = import_app(app_path)
        handlers, mounts = resolve_worker_targets(app, native=native, interface=interface)
    except Exception as exc:
        configure_logging_from_env(preserve_user_handlers=True)
        detail = str(exc)
        logger.exception(
            "Worker startup failed during import of %r: %s",
            app_path,
            detail,
            exc_info=(type(exc), exc, exc.__traceback__),
        )
        sys.exit(EXIT_STARTUP_FAILURE)

    configure_logging_from_env(preserve_user_handlers=True)
    logger.info("starting, app=%r, mode=%s", app_path, transport_mode)

    stop_event = threading.Event()
    try:
        with _stop_on_signals(stop_event):
            run_worker(
                handlers,
                mounts=mounts,
                app_obj=app,
                batch_timeout_ms=100,
                before_extensions=before_extensions,
                stop_event=stop_event,
            )
    except WorkerStartupError as exc:
        cause = exc.__cause__ if exc.__cause__ is not None else exc
        logger.exception(
            "Worker startup failed (%s for %r): %s",
            exc.phase,
            exc.prefix,
            cause,
            exc_info=(type(cause), cause, cause.__traceback__),
        )
        sys.exit(EXIT_STARTUP_FAILURE)


@contextmanager
def _stop_on_signals(stop_event: threading.Event) -> Generator[None]:
    """Set ``stop_event`` on ``SIGTERM`` or ``SIGINT`` so the worker drains and runs shutdown hooks.

    The previous handlers are restored on exit.
    """

    def _request_stop(_signum: int, _frame: object) -> None:
        stop_event.set()

    previous = {signum: signal.signal(signum, _request_stop) for signum in (signal.SIGTERM, signal.SIGINT)}
    try:
        yield
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, handler)


def _build_app_asgi_adapter(app: Vertebra) -> Callable[..., Any]:
    """Wrap a native Vertebra container in an ASGI 3.0 callable when VERTEBRA_NATIVE=0."""
    route_map: dict[tuple[str, str], tuple[Callable[..., Any], bool]] = {
        (route.method.upper(), route.path): (route.handler, "body" in inspect.signature(route.handler).parameters)
        for route in app.routes
    }
    welcome_id = make_handler_id("GET", "/")
    if ("GET", "/") not in route_map and welcome_id in app._handlers:
        welcome_handler = app._handlers[welcome_id]
        route_map[("GET", "/")] = (welcome_handler, "body" in inspect.signature(welcome_handler).parameters)

    async def _asgi_adapter(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope.get("type") != "http":
            return
        method = str(scope.get("method", "GET")).upper()
        path = str(scope.get("path", "/"))
        entry = route_map.get((method, path))
        if entry is None:
            await send(
                {
                    "type": "http.response.start",
                    "status": 404,
                    "headers": [(b"content-type", b"text/plain")],
                }
            )
            await send({"type": "http.response.body", "body": b"not found", "more_body": False})
            return

        handler, accepts_body = entry
        chunks: list[bytes] = []
        while True:
            message = await receive()
            chunk = message.get("body", b"")
            if chunk:
                chunks.append(bytes(chunk))
            if not message.get("more_body", False):
                break
        body_bytes = b"".join(chunks)

        result = handler(body_bytes) if accepts_body else handler()
        if inspect.isawaitable(result):
            result = await result
        coerced = coerce_response(result, 0)
        await send(
            {
                "type": "http.response.start",
                "status": coerced.status,
                "headers": coerced.headers,
            }
        )
        await send({"type": "http.response.body", "body": coerced.body, "more_body": False})

    return _asgi_adapter


if __name__ == "__main__":
    main()
