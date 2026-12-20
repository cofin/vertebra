"""Tests for Vertebra CLI theme module."""

import io
from collections.abc import Callable, Generator
from typing import Any

import pytest

from vertebra.cli import theme
from vertebra.cli.theme import (
    ACCENT,
    ERROR,
    MUTED,
    SECONDARY,
    SUCCESS,
    SYM_BULLET,
    SYM_ELLIPSIS,
    SYM_ERROR,
    SYM_INFO,
    SYM_SUCCESS,
    SYM_WARNING,
    WARNING,
    Console,
    ansi_style,
    format_table,
    get_shutdown_blocks,
    get_startup_blocks,
    register_shutdown_block,
    register_startup_block,
    render_shutdown_blocks,
    render_startup_blocks,
    strip_ansi,
)


def _make_console() -> tuple[Console, io.StringIO]:
    """Create a ``Console`` that writes to a ``StringIO`` buffer."""
    buf = io.StringIO()
    vc = Console(file=buf, force_terminal=True)
    return vc, buf


@pytest.fixture(autouse=True)
def _clear_registries() -> Generator[None, None, None]:
    """Clear content registries before and after each test."""
    theme._STARTUP_BLOCKS.clear()
    theme._SHUTDOWN_BLOCKS.clear()
    yield
    theme._STARTUP_BLOCKS.clear()
    theme._SHUTDOWN_BLOCKS.clear()


@pytest.mark.parametrize(
    ("constant", "expected"),
    [
        (ACCENT, "cyan"),
        (SUCCESS, "green"),
        (WARNING, "yellow"),
        (ERROR, "red"),
        (SECONDARY, "dim"),
        (MUTED, "dim italic"),
    ],
)
def test_color_palette_constants(constant: str, expected: str) -> None:
    """Verify color palette constants match expected Rich styles."""
    assert constant == expected


@pytest.mark.parametrize(
    ("symbol", "expected"),
    [
        (SYM_SUCCESS, "✓"),
        (SYM_ERROR, "✗"),
        (SYM_INFO, "▸"),
        (SYM_WARNING, "⚠"),
        (SYM_BULLET, "·"),
        (SYM_ELLIPSIS, "…"),
    ],
)
def test_symbol_vocabulary_constants(symbol: str, expected: str) -> None:
    """Verify symbol vocabulary constants match expected glyphs."""
    assert symbol == expected


@pytest.mark.parametrize(
    ("method_name", "message", "expected_glyph"),
    [
        ("success", "build complete", "✓"),
        ("error", "something failed", "✗"),
        ("warning", "careful here", "⚠"),
        ("info", "starting server", "▸"),
        ("step", "loading config", "·"),
    ],
    ids=["success", "error", "warning", "info", "step"],
)
def test_console_level_contains_glyph(method_name: str, message: str, expected_glyph: str) -> None:
    """Verify semantic console output methods emit their expected glyph and message."""
    vc, buf = _make_console()
    getattr(vc, method_name)(message)
    output = buf.getvalue()
    assert expected_glyph in output
    assert message in output


def test_console_error_with_hint() -> None:
    """Verify ``error()`` outputs both message and hint when provided."""
    vc, buf = _make_console()
    vc.error("something failed", hint="try this instead")
    output = buf.getvalue()
    assert "✗" in output
    assert "something failed" in output
    assert "try this instead" in output


def test_console_blank_outputs_empty_line() -> None:
    """Verify ``blank()`` outputs an empty line."""
    vc, buf = _make_console()
    vc.blank()
    output = buf.getvalue()
    assert output.strip() == ""


def test_console_raw_passes_through() -> None:
    """Verify ``raw()`` passes output directly to the underlying console."""
    vc, buf = _make_console()
    vc.raw("hello world")
    output = buf.getvalue()
    assert "hello world" in output


def test_no_color_suppresses_ansi(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify ``NO_COLOR`` suppresses ANSI escape sequences."""
    monkeypatch.setenv("NO_COLOR", "1")
    buf = io.StringIO()
    vc = Console(file=buf)
    vc.success("done")
    output = buf.getvalue()
    assert "✓" in output
    assert "done" in output
    assert "\x1b[" not in output


def test_no_color_property(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify ``no_color`` is ``True`` when ``NO_COLOR`` is set."""
    monkeypatch.setenv("NO_COLOR", "1")
    vc = Console()
    assert vc.no_color is True


def test_color_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify ``no_color`` is ``False`` when ``NO_COLOR`` is unset."""
    monkeypatch.delenv("NO_COLOR", raising=False)
    monkeypatch.delenv("FORCE_COLOR", raising=False)
    vc = Console()
    assert vc.no_color is False


@pytest.mark.parametrize(
    ("register", "getter", "name", "content"),
    [
        (register_startup_block, get_startup_blocks, "test-plugin", "hello"),
        (register_shutdown_block, get_shutdown_blocks, "cleanup", "done"),
    ],
    ids=["startup", "shutdown"],
)
def test_register_block(
    register: Callable[[str, Callable[[], Any]], None],
    getter: Callable[[], list[tuple[str, Callable[[], Any]]]],
    name: str,
    content: str,
) -> None:
    """Verify registering and retrieving startup and shutdown blocks."""
    register(name, lambda: content)
    blocks = getter()
    assert len(blocks) == 1
    assert blocks[0][0] == name
    assert blocks[0][1]() == content


def test_multiple_blocks_preserve_order() -> None:
    """Verify registered startup blocks preserve insertion order."""
    register_startup_block("first", lambda: "1")
    register_startup_block("second", lambda: "2")
    register_startup_block("third", lambda: "3")
    blocks = get_startup_blocks()
    assert [name for name, _ in blocks] == ["first", "second", "third"]


def test_get_returns_copy() -> None:
    """Verify ``get_startup_blocks()`` returns a shallow copy."""
    register_startup_block("a", lambda: "x")
    blocks1 = get_startup_blocks()
    blocks2 = get_startup_blocks()
    assert blocks1 is not blocks2


@pytest.mark.parametrize(
    ("register", "renderer", "name", "content"),
    [
        (register_startup_block, render_startup_blocks, "db", "PostgreSQL connected"),
        (register_shutdown_block, render_shutdown_blocks, "cache", "flushed"),
    ],
    ids=["startup", "shutdown"],
)
def test_render_blocks(
    register: Callable[[str, Callable[[], Any]], None],
    renderer: Callable[[Console | None], None],
    name: str,
    content: str,
) -> None:
    """Verify rendering startup and shutdown blocks outputs provider content."""
    register(name, lambda: content)
    vc, buf = _make_console()
    renderer(vc)
    output = buf.getvalue()
    assert name in output
    assert content in output


def test_render_handles_exception_gracefully() -> None:
    """Verify failing block providers do not raise and log a fallback step."""

    def broken() -> str:
        msg = "kaboom"
        raise RuntimeError(msg)

    register_startup_block("broken-plugin", broken)
    vc, buf = _make_console()
    render_startup_blocks(vc)
    output = buf.getvalue()
    assert "broken-plugin" in output
    assert "failed to render" in output


def test_render_skips_empty_content() -> None:
    """Verify empty block content skips rendering the block header."""
    register_startup_block("empty", lambda: "")
    vc, buf = _make_console()
    render_startup_blocks(vc)
    output = buf.getvalue()
    assert "▸" not in output


def test_status_non_tty_prints_message() -> None:
    """Verify ``status()`` prints a static message in non-TTY mode."""
    buf = io.StringIO()
    vc = Console(file=buf, force_terminal=False)
    with vc.status("building…"):
        pass
    output = buf.getvalue()
    assert "building" in output


def test_status_tty_spinner_renders_and_clears() -> None:
    """Verify ``status()`` runs and clears cleanly in TTY mode."""
    buf = io.StringIO()
    vc = Console(file=buf, force_terminal=True)
    with vc.status("compiling…"):
        pass
    output = buf.getvalue()
    assert "\r" in output


def test_force_color_and_term_dumb(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify ``FORCE_COLOR`` enables ANSI on non-TTY and ``TERM=dumb`` suppresses ANSI."""
    monkeypatch.delenv("NO_COLOR", raising=False)
    monkeypatch.delenv("TERM", raising=False)
    monkeypatch.setenv("FORCE_COLOR", "1")
    buf = io.StringIO()
    vc = Console(file=buf, force_terminal=False)
    assert vc.use_color is True
    vc.success("forced")
    assert "\x1b[" in buf.getvalue()

    monkeypatch.setenv("TERM", "dumb")
    buf2 = io.StringIO()
    vc2 = Console(file=buf2, force_terminal=True)
    assert vc2.use_color is False
    vc2.success("dumb")
    assert "\x1b[" not in buf2.getvalue()


def test_format_table_and_console_table() -> None:
    """Verify aligned table rendering accounts for ANSI sequences and right alignment."""
    rendered = format_table(
        ["Name", "Count"],
        [[ansi_style("alpha", "green", color=True), "12"], ["beta-long", "3"]],
        title="Summary",
        align=["left", "right"],
        color=False,
    )
    plain = strip_ansi(rendered)
    lines = plain.splitlines()
    assert lines[0].strip() == "Summary"
    assert "Name" in lines[1] and "Count" in lines[1]
    assert "alpha" in lines[3] and "12" in lines[3]
    assert "beta-long" in lines[4] and lines[4].endswith(" 3")

    buf = io.StringIO()
    vc = Console(file=buf, force_terminal=False)
    vc.table(["Col"], [["val"]])
    assert "Col" in buf.getvalue()
    assert "val" in buf.getvalue()


def test_theme_blocks_and_console_writes_are_thread_safe() -> None:
    """Verify concurrent registration, rendering, and console writes produce complete uncorrupted lines."""
    import threading
    from concurrent.futures import ThreadPoolExecutor

    buf = io.StringIO()
    vc = Console(file=buf, force_terminal=False)
    barrier = threading.Barrier(8)

    def _make_block(wid: int, i: int) -> Callable[[], str]:
        return lambda: f"v-{wid}-{i}"

    def _worker(worker_id: int) -> None:
        barrier.wait()
        for idx in range(25):
            register_startup_block(f"w{worker_id}-{idx}", _make_block(worker_id, idx))
            vc.info(f"msg-{worker_id}-{idx}")
        render_startup_blocks(vc)

    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = [pool.submit(_worker, wid) for wid in range(8)]
        for fut in futures:
            fut.result()

    assert len(get_startup_blocks()) == 200
    lines = [line for line in buf.getvalue().splitlines() if "msg-" in line]
    assert len(lines) == 200
    for line in lines:
        assert line.startswith(f"  {SYM_INFO} msg-")
