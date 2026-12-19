"""Migration and code conversion CLI commands for Vertebra."""

from pathlib import Path

import click
from rich.table import Table

from vertebra.cli._convert import ConversionMode, ConversionReport, convert_path
from vertebra.cli.errors import EXIT_USER_ERROR, CLIError
from vertebra.cli.theme import console
from vertebra.utils.serializers import format_json

__all__ = ("convert",)


@click.command("convert")
@click.argument("path", type=click.Path(exists=True, path_type=Path))
@click.option(
    "--from",
    "source_framework",
    type=click.Choice(("litestar",), case_sensitive=False),
    default="litestar",
    show_default=True,
    help="Source framework to convert from.",
)
@click.option(
    "--dry-run",
    is_flag=True,
    default=False,
    help="Preview conversion without writing files (default when neither --in-place nor --output is specified).",
)
@click.option(
    "--in-place",
    "-i",
    is_flag=True,
    default=False,
    help="Rewrite converted Python files in place.",
)
@click.option(
    "--output",
    "-o",
    "output_dir",
    type=click.Path(path_type=Path),
    default=None,
    help="Write converted Python files into a separate output directory.",
)
@click.option(
    "--diff",
    "show_diff",
    is_flag=True,
    default=False,
    help="Print unified diffs for modified files.",
)
@click.option(
    "--json",
    "json_output",
    is_flag=True,
    default=False,
    help="Emit the full ConversionReport as JSON.",
)
@click.option(
    "--exclude",
    multiple=True,
    help="Glob pattern or path to exclude while scanning (repeatable).",
)
@click.option(
    "--strict",
    is_flag=True,
    default=False,
    help="Exit non-zero if any unconvertible constructs are detected.",
)
def convert(
    path: Path,
    source_framework: str,
    dry_run: bool,
    in_place: bool,
    output_dir: Path | None,
    show_diff: bool,
    json_output: bool,
    exclude: tuple[str, ...],
    strict: bool,
) -> None:
    """Convert existing application code to native Vertebra APIs."""
    _ = source_framework
    selected_modes = int(dry_run) + int(in_place) + int(output_dir is not None)
    if selected_modes > 1:
        raise CLIError(
            "Options --dry-run, --in-place, and --output are mutually exclusive.",
            exit_code=EXIT_USER_ERROR,
        )

    mode: ConversionMode
    if in_place:
        mode = "in-place"
    elif output_dir is not None:
        mode = "output"
    else:
        mode = "dry-run"

    try:
        report = convert_path(
            path,
            mode=mode,
            output_dir=output_dir,
            include_diff=show_diff,
            exclude=exclude,
        )
    except (ValueError, FileNotFoundError, OSError, SyntaxError, UnicodeDecodeError) as exc:
        raise CLIError(str(exc), exit_code=EXIT_USER_ERROR) from exc

    if json_output:
        click.echo(format_json(report))
    else:
        _render_conversion_report(report, show_diff=show_diff)

    if strict and report.unconvertible_count > 0:
        raise SystemExit(EXIT_USER_ERROR)


def _render_conversion_report(report: ConversionReport, *, show_diff: bool) -> None:
    """Render unified diffs, Rich summary, and diagnostic table for a conversion report."""
    if show_diff:
        for file_res in report.files:
            if file_res.diff:
                click.echo(file_res.diff, nl=not file_res.diff.endswith("\n"))

    console.info(
        f"Litestar conversion ({report.mode}): {report.files_scanned} scanned, "
        f"{report.files_changed} changed, {report.files_written} written, "
        f"{report.transforms_applied} transforms"
    )

    diagnostics = [diag for file_res in report.files for diag in file_res.diagnostics]
    if diagnostics:
        table = Table(title="Conversion Diagnostics", show_header=True)
        table.add_column("Severity")
        table.add_column("Code")
        table.add_column("Location")
        table.add_column("Message")
        table.add_column("Suggestion")
        for diag in diagnostics:
            table.add_row(
                diag.severity,
                diag.code,
                f"{diag.path}:{diag.line}:{diag.column}",
                diag.message,
                diag.suggestion or "",
            )
        console.raw(table)

    if report.unconvertible_count > 0:
        console.warning(
            f"Found {report.unconvertible_count} unconvertible item(s), "
            f"{report.warning_count} warning(s), {report.info_count} info note(s)"
        )
    else:
        console.success(f"Conversion complete ({report.warning_count} warning(s), {report.info_count} info note(s))")
