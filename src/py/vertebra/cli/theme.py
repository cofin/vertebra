"""Centralized theme module for Vertebra CLI.

Single source of truth for colors, symbols, aligned tables, and styled ANSI console output.
All CLI output should go through the ``console`` singleton or ``Console``.
"""

import logging
import os
import re
import sys
import threading
from collections.abc import Callable, Sequence
from contextlib import AbstractContextManager
from typing import Any, Literal

__all__ = (
    "ACCENT",
    "ERROR",
    "MUTED",
    "SECONDARY",
    "SUCCESS",
    "SYM_BULLET",
    "SYM_ELLIPSIS",
    "SYM_ERROR",
    "SYM_INFO",
    "SYM_SUCCESS",
    "SYM_WARNING",
    "WARNING",
    "Console",
    "ContentProvider",
    "ansi_style",
    "console",
    "format_table",
    "get_shutdown_blocks",
    "get_startup_blocks",
    "register_shutdown_block",
    "register_startup_block",
    "render_shutdown_blocks",
    "render_startup_blocks",
    "strip_ansi",
)

logger = logging.getLogger(__name__)

ACCENT = "cyan"
SUCCESS = "green"
WARNING = "yellow"
ERROR = "red"
SECONDARY = "dim"
MUTED = "dim italic"

SYM_SUCCESS = "✓"
SYM_ERROR = "✗"
SYM_INFO = "▸"
SYM_WARNING = "⚠"
SYM_BULLET = "·"
SYM_ELLIPSIS = "…"

ContentProvider = Callable[[], str]

_ANSI_RESET = "\x1b[0m"
_ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")
_SPINNER_FRAMES = ("⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏")
_STYLE_CODES: dict[str, str] = {
    "bold": "1",
    "dim": "2",
    "italic": "3",
    "underline": "4",
    "black": "30",
    "red": "31",
    "green": "32",
    "yellow": "33",
    "blue": "34",
    "magenta": "35",
    "cyan": "36",
    "white": "37",
}


def strip_ansi(text: str) -> str:
    """Remove ANSI SGR escape sequences from ``text``."""
    return _ANSI_RE.sub("", text)


def ansi_style(text: str, style: str, *, color: bool = True) -> str:
    """Wrap ``text`` in ANSI SGR codes when ``color`` is enabled and ``style`` has known tokens."""
    if not color or not style:
        return text
    codes = [_STYLE_CODES[token] for token in style.split() if token in _STYLE_CODES]
    if not codes:
        return text
    return f"\x1b[{';'.join(codes)}m{text}{_ANSI_RESET}"


def format_table(
    headers: Sequence[str],
    rows: Sequence[Sequence[str]],
    *,
    title: str | None = None,
    align: Sequence[Literal["left", "right"]] | None = None,
    indent: str = "  ",
    color: bool = False,
) -> str:
    """Render an aligned plain or ANSI-styled text table without third-party dependencies."""
    col_count = len(headers)
    if col_count == 0:
        return ""
    alignments: tuple[Literal["left", "right"], ...] = (
        tuple(align) if align is not None else tuple("left" for _ in range(col_count))
    )
    normalized_rows = [tuple(str(cell) for cell in row) for row in rows]
    widths = [len(strip_ansi(str(h))) for h in headers]
    for row in normalized_rows:
        for idx in range(min(col_count, len(row))):
            widths[idx] = max(widths[idx], len(strip_ansi(row[idx])))

    def _pad(value: str, width: int, direction: Literal["left", "right"]) -> str:
        pad_len = max(0, width - len(strip_ansi(value)))
        return f"{' ' * pad_len}{value}" if direction == "right" else f"{value}{' ' * pad_len}"

    lines: list[str] = []
    if title:
        lines.append(f"{indent}{ansi_style(title, 'bold', color=color)}")

    header_cells = [
        ansi_style(_pad(str(h), widths[idx], alignments[idx]), "bold", color=color) for idx, h in enumerate(headers)
    ]
    lines.append(f"{indent}{'  '.join(header_cells)}")
    divider = "  ".join("─" * width for width in widths)
    lines.append(f"{indent}{ansi_style(divider, SECONDARY, color=color)}")

    for row in normalized_rows:
        cells = [_pad(row[idx] if idx < len(row) else "", widths[idx], alignments[idx]) for idx in range(col_count)]
        lines.append(f"{indent}{'  '.join(cells)}")

    return "\n".join(lines)


class Console:
    """Semantic zero-dependency ANSI console wrapper for Vertebra CLI output.

    All output defaults to ``sys.stderr`` (resolved dynamically to honor stream
    redirection such as Click's ``CliRunner``) to keep stdout clean for piping.
    """

    __slots__ = ("_file", "_force_terminal", "_write_lock")

    def __init__(
        self,
        *,
        file: Any = None,
        force_terminal: bool | None = None,
    ) -> None:
        self._file = file
        self._force_terminal = force_terminal
        self._write_lock = threading.Lock()

    @property
    def _stream(self) -> Any:
        return self._file if self._file is not None else sys.stderr

    @property
    def is_tty(self) -> bool:
        """Return whether the output target is an interactive terminal."""
        if self._force_terminal is not None:
            return self._force_terminal
        isatty = getattr(self._stream, "isatty", None)
        return bool(callable(isatty) and isatty())

    @property
    def no_color(self) -> bool:
        """Return whether color output is disabled via the ``NO_COLOR`` env var."""
        return os.environ.get("NO_COLOR") is not None

    @property
    def use_color(self) -> bool:
        """Return whether ANSI escape sequences should be emitted."""
        if self.no_color:
            return False
        if os.environ.get("TERM", "").strip().lower() == "dumb":
            return False
        force_color = os.environ.get("FORCE_COLOR", "").strip()
        if force_color and force_color != "0":
            return True
        return self.is_tty

    def style(self, text: str, style: str) -> str:
        """Apply ANSI styling to ``text`` when color output is active."""
        return ansi_style(text, style, color=self.use_color)

    def _write_line(self, line: str) -> None:
        with self._write_lock:
            stream = self._stream
            stream.write(f"{line}\n")
            flush = getattr(stream, "flush", None)
            if callable(flush):
                flush()

    def success(self, msg: str) -> None:
        """Print a success message in green."""
        self._write_line(f"  {self.style(SYM_SUCCESS, SUCCESS)} {msg}")

    def error(self, msg: str, *, hint: str | None = None) -> None:
        """Print an error message in red with an optional muted hint."""
        line = f"  {self.style(SYM_ERROR, ERROR)} {self.style(msg, ERROR)}"
        if hint:
            line = f"{line}\n    {self.style(hint, MUTED)}"
        self._write_line(line)

    def warning(self, msg: str) -> None:
        """Print a warning message in yellow."""
        self._write_line(f"  {self.style(SYM_WARNING, WARNING)} {msg}")

    def info(self, msg: str) -> None:
        """Print an informational message in cyan."""
        self._write_line(f"  {self.style(SYM_INFO, ACCENT)} {msg}")

    def step(self, msg: str) -> None:
        """Print a secondary step/detail message in dim style."""
        self._write_line(f"    {self.style(f'{SYM_BULLET} {msg}', SECONDARY)}")

    def blank(self) -> None:
        """Print an empty line."""
        self._write_line("")

    def raw(self, *args: Any, sep: str = " ", end: str = "\n", **_kwargs: Any) -> None:
        """Write raw text directly to the active output stream."""
        text = sep.join(str(arg) for arg in args)
        with self._write_lock:
            stream = self._stream
            stream.write(f"{text}{end}")
            flush = getattr(stream, "flush", None)
            if callable(flush):
                flush()

    def table(
        self,
        headers: Sequence[str],
        rows: Sequence[Sequence[str]],
        *,
        title: str | None = None,
        align: Sequence[Literal["left", "right"]] | None = None,
        indent: str = "  ",
    ) -> None:
        """Render an aligned table to the console stream."""
        rendered = format_table(
            headers,
            rows,
            title=title,
            align=align,
            indent=indent,
            color=self.use_color,
        )
        if rendered:
            self._write_line(rendered)

    def status(self, msg: str) -> AbstractContextManager[Any]:
        """Return a context manager showing a spinner in TTY or a static message otherwise."""
        if self.is_tty:
            return _SpinnerContext(self, msg)
        self._write_line(f"  {self.style(SYM_ELLIPSIS, ACCENT)} {msg}")
        return _NoopContext()


def register_startup_block(name: str, provider: Callable[[], Any]) -> None:
    """Register a content provider for the startup banner."""
    with _BLOCKS_LOCK:
        _STARTUP_BLOCKS.append((name, provider))


def register_shutdown_block(name: str, provider: Callable[[], Any]) -> None:
    """Register a content provider for the shutdown display."""
    with _BLOCKS_LOCK:
        _SHUTDOWN_BLOCKS.append((name, provider))


def get_startup_blocks() -> list[tuple[str, Callable[[], Any]]]:
    """Return a copy of all registered startup content providers."""
    with _BLOCKS_LOCK:
        return list(_STARTUP_BLOCKS)


def get_shutdown_blocks() -> list[tuple[str, Callable[[], Any]]]:
    """Return a copy of all registered shutdown content providers."""
    with _BLOCKS_LOCK:
        return list(_SHUTDOWN_BLOCKS)


def render_startup_blocks(vc: Console | None = None) -> None:
    """Render all registered startup content blocks."""
    target = vc or console
    for name, provider in get_startup_blocks():
        try:
            content = provider()
            if content:
                target.info(name)
                target.raw(f"    {content}")
        except Exception:
            logger.debug("Startup block %r failed to render", name, exc_info=True)
            target.step(f"{name}: failed to render")


def render_shutdown_blocks(vc: Console | None = None) -> None:
    """Render all registered shutdown content blocks."""
    target = vc or console
    for name, provider in get_shutdown_blocks():
        try:
            content = provider()
            if content:
                target.step(f"{name}: {content}")
        except Exception:
            logger.debug("Shutdown block %r failed to render", name, exc_info=True)
            target.step(f"{name}: failed to render")


class _SpinnerContext:
    """Lightweight ANSI terminal spinner context manager."""

    __slots__ = ("_console", "_msg", "_stop", "_thread")

    def __init__(self, target: Console, msg: str) -> None:
        self._console = target
        self._msg = msg
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def _run(self) -> None:
        idx = 0
        while not self._stop.is_set():
            frame = self._console.style(_SPINNER_FRAMES[idx % len(_SPINNER_FRAMES)], ACCENT)
            with self._console._write_lock:
                stream = self._console._stream
                stream.write(f"\r  {frame} {self._msg}")
                flush = getattr(stream, "flush", None)
                if callable(flush):
                    flush()
            idx += 1
            self._stop.wait(0.08)

    def __enter__(self) -> "_SpinnerContext":
        self._thread = threading.Thread(target=self._run, daemon=True, name="vertebra-cli-spinner")
        self._thread.start()
        return self

    def __exit__(self, *args: Any) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=1.0)
        clear_len = len(self._msg) + 6
        with self._console._write_lock:
            stream = self._console._stream
            stream.write(f"\r{' ' * clear_len}\r")
            flush = getattr(stream, "flush", None)
            if callable(flush):
                flush()


class _NoopContext:
    """Minimal context manager that performs no action."""

    __slots__ = ()

    def __enter__(self) -> None:
        return None

    def __exit__(self, *args: Any) -> None:
        pass


_BLOCKS_LOCK = threading.Lock()
_STARTUP_BLOCKS: list[tuple[str, Callable[[], Any]]] = []
_SHUTDOWN_BLOCKS: list[tuple[str, Callable[[], Any]]] = []
console = Console()
