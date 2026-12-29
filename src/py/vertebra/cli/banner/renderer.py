"""Banner renderer for Vertebra startup and shutdown."""

import importlib.metadata
import logging
import shutil
import sys
from collections.abc import Sized
from pathlib import Path
from typing import Any

import msgspec

from vertebra import __version__
from vertebra.build import BuildConfig
from vertebra.cli.theme import (
    ACCENT,
    SECONDARY,
    SUCCESS,
    SYM_ELLIPSIS,
    SYM_SUCCESS,
    Console,
    console,
    render_shutdown_blocks,
    render_startup_blocks,
)
from vertebra.utils.humanize import pluralize
from vertebra.utils.module_loader import import_optional

__all__ = (
    "LOGO_COMPACT",
    "LOGO_FULL",
    "LOGO_WIDTH_THRESHOLD",
    "StartupSummary",
    "get_logo",
    "inspect_app_summary",
    "render_banner",
    "render_shutdown",
    "render_startup_summary",
)

LOGO_FULL = """\
█░█ █▀▀ █▀█ ▀█▀ █▀▀ █▄▄ █▀█ ▄▀█
▀▄▀ ██▄ █▀▄  █  ██▄ █▄█ █▀▄ █▀█"""

LOGO_COMPACT = "▜▄▛"

LOGO_WIDTH_THRESHOLD = 80


def get_logo(width: int) -> str:
    """Select the logo variant based on terminal width."""
    if width >= LOGO_WIDTH_THRESHOLD:
        return LOGO_FULL
    return LOGO_COMPACT


_QUIET_LOG_LEVELS = frozenset({"warning", "warn", "error", "critical"})
logger = logging.getLogger(__name__)


class StartupSummary(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Resolved runtime metadata shown when a Vertebra server starts."""

    app_path: str
    url: str
    mode: str = "serve"
    topology: str = "embedded"
    workers: int = 1
    threads: int = 1
    interface: str = "native"
    loop: str = "auto"
    route_count: int | None = None
    plugins: tuple[str, ...] = ()


def inspect_app_summary(app: Any) -> tuple[int | None, tuple[str, ...]]:
    """Return the route count and plugin class names of an already-resolved application."""
    if app is None:
        return None, ()

    routes = getattr(app, "routes", None)
    handlers = getattr(app, "_handlers", None)
    sized_counts = [len(candidate) for candidate in (routes, handlers) if isinstance(candidate, Sized)]
    route_count: int | None = max(sized_counts) if sized_counts else None

    plugin_names: tuple[str, ...] = ()
    plugins = getattr(app, "plugins", None)
    if plugins is not None:
        try:
            plugin_names = tuple(type(plugin).__name__ for plugin in plugins)
        except TypeError:
            plugin_names = ()
    return route_count, plugin_names


def render_startup_summary(summary: StartupSummary, *, vc: Console | None = None) -> None:
    """Render a compact startup summary; plain text without a logo when the target is not a TTY."""
    target = vc or console
    worker_label = pluralize("worker", summary.workers, include_count=True)
    thread_label = pluralize("thread", summary.threads, include_count=True)
    runtime = f"{summary.topology} · {worker_label} · {thread_label} · {summary.interface} · loop {summary.loop}"
    details: list[str] = []
    if summary.route_count is not None:
        details.append(pluralize("route", summary.route_count, include_count=True))
    if summary.plugins:
        details.append(f"plugins: {', '.join(summary.plugins)}")

    if not target.is_tty:
        fields = [f"vertebra {summary.mode}", summary.app_path, summary.url, runtime, *details]
        target.raw(" | ".join(fields))
        return

    target.info(f"{summary.mode} → {summary.url}")
    target.step(f"app {summary.app_path}")
    target.step(runtime)
    if details:
        target.step(" · ".join(details))


def render_banner(
    *,
    mode: str = "serve",
    host: str = "127.0.0.1",
    port: int = 8000,
    workers: int = 1,
    vc: Console | None = None,
    summary: StartupSummary | None = None,
    log_level: str = "info",
) -> None:
    """Render the startup banner, staying silent for warning-or-higher log levels."""
    if log_level.strip().lower() in _QUIET_LOG_LEVELS:
        return
    target = vc or console
    if not target.is_tty:
        if summary is not None:
            render_startup_summary(summary, vc=target)
        return

    version = _get_version()
    width = shutil.get_terminal_size().columns
    logo = get_logo(width)
    py_version = f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}"
    has_rust = _detect_rust_server()
    has_frontend = _detect_frontend()

    target.blank()

    if logo == LOGO_COMPACT:
        styled_logo = target.style(logo, f"{ACCENT} bold")
        styled_name = target.style("vertebra", "bold")
        styled_ver = target.style(f"v{version}", SECONDARY)
        target.raw(f"  {styled_logo} {styled_name} {styled_ver}")
    else:
        lines = logo.splitlines()
        for i, line in enumerate(lines):
            styled_line = target.style(line, f"{ACCENT} bold")
            if i == len(lines) - 1:
                styled_ver = target.style(f"v{version}", SECONDARY)
                target.raw(f"  {styled_line}  {styled_ver}")
            else:
                target.raw(f"  {styled_line}")

    target.blank()

    if summary is not None:
        render_startup_summary(summary, vc=target)
    else:
        worker_label = pluralize("worker", workers, include_count=True)
        target.info(f"{mode} → {host}:{port} ({worker_label})")

    rust_status = target.style(SYM_SUCCESS, SUCCESS) if has_rust else target.style("—", SECONDARY)
    frontend_status = target.style(SYM_SUCCESS, SUCCESS) if has_frontend else target.style("—", SECONDARY)
    py_prefix = target.style(f"  · Python {py_version} · Rust server ", SECONDARY)
    fe_prefix = target.style(" · Frontend ", SECONDARY)
    target.raw(f"  {py_prefix}{rust_status}{fe_prefix}{frontend_status}")

    target.blank()

    render_startup_blocks(target)


def render_shutdown(*, vc: Console | None = None) -> None:
    """Render the shutdown display."""
    target = vc or console
    if not target.is_tty:
        return

    target.blank()
    target.raw(f"  {target.style(f'{SYM_ELLIPSIS} shutting down…', SECONDARY)}")

    render_shutdown_blocks(target)

    target.success("shutdown complete")
    target.blank()


def _get_version() -> str:
    """Get the vertebra-core package version."""
    try:
        return importlib.metadata.version("vertebra-core")
    except importlib.metadata.PackageNotFoundError:
        return __version__ or "dev"


def _detect_rust_server() -> bool:
    """Check if the Rust server binary is available."""
    try:
        sup_mod = import_optional("vertebra.supervisor")
        if sup_mod is None:
            return False
        sup_mod.find_server_binary()
    except (SystemExit, FileNotFoundError, OSError, RuntimeError):
        return False
    return True


def _detect_frontend() -> bool:
    """Check if a frontend build config exists."""
    try:
        config = BuildConfig.load(Path.cwd())
        return bool(config.entry)
    except Exception:
        logger.debug("Frontend build config detection failed", exc_info=True)
        return False
