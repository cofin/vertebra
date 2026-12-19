"""Aligned text report formatters for the Vertebra benchmark suite."""

from typing import Any, Literal

import click

from vertebra.cli.theme import ansi_style, format_table

_RPS_GREEN_THRESHOLD = 10000
_RPS_YELLOW_THRESHOLD = 5000
_DELTA_SIGNIFICANT_PCT = 2.0


def _emit(text: str, output_console: Any = None) -> None:
    """Write rendered report text to ``output_console`` or stdout."""
    if output_console is None:
        click.echo(text)
        return
    if hasattr(output_console, "raw"):
        output_console.raw(text)
        return
    if hasattr(output_console, "print"):
        output_console.print(text)
        return
    output_console.write(f"{text}\n")


def _fmt_rps(rps: float, *, color: bool = False) -> str:
    """Format RPS with optional ANSI color coding."""
    formatted = f"{rps:,.0f}"
    if not color:
        return formatted
    if rps > _RPS_GREEN_THRESHOLD:
        return ansi_style(formatted, "green", color=True)
    if rps > _RPS_YELLOW_THRESHOLD:
        return ansi_style(formatted, "yellow", color=True)
    return ansi_style(formatted, "red", color=True)


def _fmt_ms(seconds: float) -> str:
    """Format seconds as milliseconds with 2 decimal places."""
    return f"{seconds * 1000:.2f}"


def _has_matrix_dimensions(rows: list[dict[str, Any]]) -> bool:
    """Return True when any benchmark row contains non-default matrix dimensions."""
    for row in rows:
        if row.get("adapter") not in (None, "none"):
            return True
        if row.get("protocol") not in (None, "http1"):
            return True
        if row.get("transport") not in (None, "native"):
            return True
        if row.get("broker_mode") not in (None, "none"):
            return True
        if row.get("load_mode") not in (None, "closed_loop"):
            return True
        if row.get("target_rps") is not None:
            return True
        if row.get("gil_enabled") is False:
            return True
    return False


def _fmt_delta(pct: float | None, *, color: bool = False) -> str:
    """Format a delta percentage with optional ANSI color (green=improvement, red=regression)."""
    if pct is None:
        return "-"
    formatted = f"{pct:+.1f}%"
    if not color or abs(pct) < _DELTA_SIGNIFICANT_PCT:
        return formatted
    return ansi_style(formatted, "green" if pct > 0 else "red", color=True)


def _fmt_load(load_mode: str, target_rps: float | None) -> str:
    """Format load mode and optional open-loop target RPS for table display."""
    if load_mode == "open_loop":
        if target_rps is not None:
            return f"open@{target_rps:,.0f}"
        return "open"
    return "closed"


def _fmt_gil(gil_enabled: bool | None) -> str:
    """Format GIL enabled state for table display."""
    if gil_enabled is False:
        return "off"
    if gil_enabled is True:
        return "on"
    return "-"


def _fmt_optional_rps(value: float | None) -> str:
    """Format an optional RPS figure with thousands separators or a dash."""
    if value is None:
        return "-"
    return f"{value:,.0f}"


def _fmt_optional_ms(value: float | None) -> str:
    """Format an optional millisecond latency with 2 decimal places or a dash."""
    if value is None:
        return "-"
    return f"{value:.2f}"


def print_summary_table(
    results: list[dict[str, Any]],
    *,
    show_matrix: bool | None = None,
    output_console: Any = None,
) -> None:
    """Print an aligned table summarizing both live (seconds) and stored DuckDB (ms) results."""
    include_matrix = _has_matrix_dimensions(results) if show_matrix is None else show_matrix

    headers: list[str] = ["Target", "Topology", "Scenario"]
    align: list[Literal["left", "right"]] = ["left", "left", "left"]
    if include_matrix:
        headers.extend(["Protocol", "Adapter", "Broker", "Load", "GIL"])
        align.extend(["left", "left", "left", "left", "left"])
    headers.extend(["Conc", "RPS", "Avg (ms)", "P99 (ms)", "Errors"])
    align.extend(["right", "right", "right", "right", "right"])

    table_rows: list[list[str]] = []
    for r in results:
        if "latency_mean_ms" in r:
            avg_ms = f"{r['latency_mean_ms']:.2f}"
            p99_ms = f"{r['latency_p99_ms']:.2f}"
        else:
            avg_ms = _fmt_ms(r.get("latency_mean_s", 0.0))
            p99_ms = _fmt_ms(r.get("latency_p99_s", 0.0))

        row_values: list[str] = [
            str(r.get("target", "")),
            str(r.get("topology", "unknown")),
            str(r.get("scenario", "")),
        ]
        if include_matrix:
            row_values.extend(
                [
                    str(r.get("protocol") or "http1"),
                    str(r.get("adapter") or "none"),
                    str(r.get("broker_mode") or "none"),
                    _fmt_load(str(r.get("load_mode") or "closed_loop"), r.get("target_rps")),
                    _fmt_gil(r.get("gil_enabled")),
                ]
            )
        row_values.extend(
            [
                str(r.get("concurrency", "")),
                _fmt_rps(r.get("rps", 0.0)),
                avg_ms,
                p99_ms,
                str(r.get("errors", 0)),
            ]
        )
        table_rows.append(row_values)

    rendered = format_table(headers, table_rows, title="Benchmark Results", align=align, indent="")
    _emit(rendered, output_console)


def print_comparison_table(
    rows: list[dict[str, Any]],
    current_label: str,
    baseline_label: str,
    *,
    show_matrix: bool | None = None,
    output_console: Any = None,
) -> None:
    """Print a comparison table between two benchmark runs, inverting P99 delta sign."""
    include_matrix = _has_matrix_dimensions(rows) if show_matrix is None else show_matrix

    headers: list[str] = ["Target", "Scenario"]
    align: list[Literal["left", "right"]] = ["left", "left"]
    if include_matrix:
        headers.extend(["Protocol", "Adapter", "Broker", "Load"])
        align.extend(["left", "left", "left", "left"])
    headers.extend(
        [
            "Conc",
            f"RPS ({current_label})",
            f"RPS ({baseline_label})",
            "RPS Delta",
            f"P99 ({current_label})",
            f"P99 ({baseline_label})",
            "P99 Delta",
        ]
    )
    align.extend(["right", "right", "right", "right", "right", "right", "right"])

    table_rows: list[list[str]] = []
    for r in rows:
        rps_delta = r.get("rps_delta_pct")
        p99_delta = r.get("p99_delta_pct")
        inverted_p99_delta = -p99_delta if p99_delta is not None else None

        row_values: list[str] = [
            str(r.get("target", "")),
            str(r.get("scenario", "")),
        ]
        if include_matrix:
            row_values.extend(
                [
                    str(r.get("protocol") or "http1"),
                    str(r.get("adapter") or "none"),
                    str(r.get("broker_mode") or "none"),
                    _fmt_load(str(r.get("load_mode") or "closed_loop"), r.get("target_rps")),
                ]
            )
        row_values.extend(
            [
                str(r.get("concurrency", "")),
                _fmt_optional_rps(r.get("current_rps")),
                _fmt_optional_rps(r.get("baseline_rps")),
                _fmt_delta(rps_delta),
                _fmt_optional_ms(r.get("current_p99_ms")),
                _fmt_optional_ms(r.get("baseline_p99_ms")),
                _fmt_delta(inverted_p99_delta),
            ]
        )
        table_rows.append(row_values)

    rendered = format_table(
        headers,
        table_rows,
        title=f"Comparison: {current_label} vs {baseline_label}",
        align=align,
        indent="",
    )
    _emit(rendered, output_console)


def print_runs_table(runs: list[dict[str, Any]], *, output_console: Any = None) -> None:
    """Print a table of benchmark runs."""
    headers = ["Run ID", "Branch", "SHA", "OS/Python", "Results", "Started At", "Note"]
    align: list[Literal["left", "right"]] = ["left", "left", "left", "left", "right", "left", "left"]
    table_rows = [
        [
            str(r.get("run_id", "")),
            str(r.get("git_branch", "")),
            str(r.get("git_sha", ""))[:8] if r.get("git_sha") else "",
            f"{r.get('machine_os', '')}/{r.get('python_version', '')}",
            str(r.get("result_count", 0)),
            str(r.get("started_at", "")),
            str(r.get("note", "")),
        ]
        for r in runs
    ]
    rendered = format_table(headers, table_rows, title="Benchmark Runs", align=align, indent="")
    _emit(rendered, output_console)
