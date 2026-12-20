"""Enforce polyglot Python JSON and Rust LCOV coverage thresholds."""

import argparse
import json
import math
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

_EXCLUDED_RUST_CRATES: frozenset[str] = frozenset({"vertebra-test-support"})

_KNOWN_LCOV_PREFIXES: tuple[str, ...] = (
    "TN:",
    "SF:",
    "FN:",
    "FNDA:",
    "FNF:",
    "FNH:",
    "BRDA:",
    "BRF:",
    "BRH:",
    "DA:",
    "LF:",
    "LH:",
)


@dataclass(frozen=True, slots=True)
class StrictPathRule:
    """Line-coverage floor applied to a specific Python file or directory prefix."""

    path: str
    min_line: float


@dataclass(frozen=True, slots=True)
class CrateCoverage:
    """Aggregated line coverage counts for a single Rust workspace crate."""

    crate: str
    lines_hit: int
    lines_found: int

    @property
    def line_percent(self) -> float:
        """Return covered line percentage for the crate."""
        if self.lines_found == 0:
            return 0.0
        return (self.lines_hit / self.lines_found) * 100.0


@dataclass(frozen=True, slots=True)
class ThresholdReport:
    """Structured outcome of a coverage threshold evaluation."""

    passed: bool
    summary_lines: tuple[str, ...]
    failure_lines: tuple[str, ...]


def _normalize_path(raw: str) -> str:
    """Normalize path separators and strip leading './' or trailing '/'."""
    normalized = raw.replace("\\", "/").strip()
    while normalized.startswith("./"):
        normalized = normalized[2:]
    return normalized.rstrip("/")


def _matches_strict_path(file_path: str, strict_target: str) -> bool:
    """Return True when ``file_path`` matches a strict file or directory prefix."""
    norm_file = _normalize_path(file_path)
    norm_target = _normalize_path(strict_target)
    if not norm_target:
        return False
    return (
        norm_file == norm_target
        or norm_file.startswith(f"{norm_target}/")
        or norm_file.endswith(f"/{norm_target}")
        or f"/{norm_target}/" in norm_file
    )


def _require_non_negative_int(mapping: Mapping[str, object], key: str, context: str) -> int:
    """Extract a non-negative integer field from a parsed JSON mapping."""
    value = mapping.get(key)
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        msg = f"Invalid or missing integer field '{key}' in {context}"
        raise ValueError(msg)
    return value


def _require_coverage_pair(
    mapping: Mapping[str, object],
    covered_key: str,
    total_key: str,
    context: str,
) -> tuple[int, int]:
    """Extract a validated ``(covered, total)`` pair with ``0 <= covered <= total``."""
    covered = _require_non_negative_int(mapping, covered_key, context)
    total = _require_non_negative_int(mapping, total_key, context)
    if covered > total:
        msg = f"Invalid coverage counts in {context}: '{covered_key}' ({covered}) > '{total_key}' ({total})"
        raise ValueError(msg)
    return covered, total


def _validate_percentage(value: float, label: str) -> float:
    """Validate that a coverage threshold is a finite percentage in ``[0, 100]``."""
    if not math.isfinite(value) or value < 0.0 or value > 100.0:
        msg = f"{label} must be a finite number between 0 and 100, got {value}"
        raise ValueError(msg)
    return value


def _parse_percentage_arg(raw: str) -> float:
    """Parse and validate a CLI percentage threshold argument."""
    try:
        value = float(raw)
    except ValueError as exc:
        msg = f"invalid percentage value: {raw!r}"
        raise argparse.ArgumentTypeError(msg) from exc
    try:
        return _validate_percentage(value, "Threshold percentage")
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc


def parse_threshold_spec(spec: str) -> tuple[str, float]:
    """Parse a ``<target>:<percentage>`` CLI specification."""
    if ":" not in spec:
        msg = f"Invalid threshold spec '{spec}': expected '<target>:<percentage>'"
        raise ValueError(msg)
    target, raw_pct = spec.rsplit(":", 1)
    cleaned_target = target.strip()
    if not cleaned_target:
        msg = f"Invalid threshold spec '{spec}': target cannot be empty"
        raise ValueError(msg)
    try:
        pct = float(raw_pct)
    except ValueError as exc:
        msg = f"Invalid threshold percentage in '{spec}': {raw_pct!r}"
        raise ValueError(msg) from exc
    return cleaned_target, _validate_percentage(pct, f"Threshold percentage in '{spec}'")


def evaluate_python_coverage(
    json_path: Path,
    *,
    min_line: float,
    min_branch: float,
    strict_paths: Sequence[StrictPathRule] = (),
) -> ThresholdReport:
    """Evaluate global line/branch and strict-path thresholds against ``coverage.json``."""
    try:
        _validate_percentage(min_line, "min_line")
        _validate_percentage(min_branch, "min_branch")
        for rule in strict_paths:
            _validate_percentage(rule.min_line, f"Strict path '{rule.path}' threshold")
    except ValueError as exc:
        return ThresholdReport(
            passed=False,
            summary_lines=(),
            failure_lines=(str(exc),),
        )

    if not json_path.is_file():
        return ThresholdReport(
            passed=False,
            summary_lines=(),
            failure_lines=(f"Python coverage JSON file not found: {json_path}",),
        )

    try:
        payload: object = json.loads(json_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        return ThresholdReport(
            passed=False,
            summary_lines=(),
            failure_lines=(f"Failed to parse Python coverage JSON '{json_path}': {exc}",),
        )

    if not isinstance(payload, dict):
        return ThresholdReport(
            passed=False,
            summary_lines=(),
            failure_lines=(f"Malformed Python coverage JSON '{json_path}': root must be an object",),
        )

    totals = payload.get("totals")
    files = payload.get("files")
    if not isinstance(totals, dict) or not isinstance(files, dict):
        return ThresholdReport(
            passed=False,
            summary_lines=(),
            failure_lines=(f"Malformed Python coverage JSON '{json_path}': missing 'totals' or 'files' mapping",),
        )

    try:
        covered_lines, num_statements = _require_coverage_pair(totals, "covered_lines", "num_statements", "totals")
        covered_branches, num_branches = _require_coverage_pair(totals, "covered_branches", "num_branches", "totals")
    except ValueError as exc:
        return ThresholdReport(
            passed=False,
            summary_lines=(),
            failure_lines=(f"Malformed Python coverage JSON '{json_path}': {exc}",),
        )

    summary_lines: list[str] = []
    failure_lines: list[str] = []

    if num_statements == 0:
        failure_lines.append(f"Python coverage JSON '{json_path}' recorded 0 statements")
    else:
        line_pct = (covered_lines / num_statements) * 100.0
        summary_lines.append(
            f"python global line: {line_pct:.2f}% ({covered_lines}/{num_statements}, min {min_line:.2f}%)"
        )
        if line_pct < min_line:
            failure_lines.append(
                f"Python global line coverage {line_pct:.2f}% is below threshold {min_line:.2f}% "
                f"({covered_lines}/{num_statements})"
            )

    if num_branches == 0:
        if min_branch > 0.0:
            failure_lines.append(
                f"Python coverage JSON '{json_path}' recorded 0 branches while min_branch={min_branch:.2f}% "
                "(enable branch = true)"
            )
    else:
        branch_pct = (covered_branches / num_branches) * 100.0
        summary_lines.append(
            f"python global branch: {branch_pct:.2f}% ({covered_branches}/{num_branches}, min {min_branch:.2f}%)"
        )
        if branch_pct < min_branch:
            failure_lines.append(
                f"Python global branch coverage {branch_pct:.2f}% is below threshold {min_branch:.2f}% "
                f"({covered_branches}/{num_branches})"
            )

    for rule in strict_paths:
        matched_covered = 0
        matched_statements = 0
        matched_files = 0
        for file_key, file_entry in files.items():
            if not isinstance(file_key, str) or not _matches_strict_path(file_key, rule.path):
                continue
            if not isinstance(file_entry, dict):
                failure_lines.append(f"Malformed file entry for '{file_key}' in '{json_path}'")
                continue
            file_summary = file_entry.get("summary")
            if not isinstance(file_summary, dict):
                failure_lines.append(f"Missing summary for '{file_key}' in '{json_path}'")
                continue
            try:
                file_covered, file_statements = _require_coverage_pair(
                    file_summary,
                    "covered_lines",
                    "num_statements",
                    file_key,
                )
            except ValueError as exc:
                failure_lines.append(f"Malformed summary in '{json_path}': {exc}")
                continue
            matched_covered += file_covered
            matched_statements += file_statements
            matched_files += 1

        if matched_files == 0 or matched_statements == 0:
            failure_lines.append(f"Strict path '{rule.path}' matched no measurable Python files in '{json_path}'")
            continue

        path_pct = (matched_covered / matched_statements) * 100.0
        summary_lines.append(
            f"python strict {rule.path}: {path_pct:.2f}% "
            f"({matched_covered}/{matched_statements} across {matched_files} files, min {rule.min_line:.2f}%)"
        )
        if path_pct < rule.min_line:
            failure_lines.append(
                f"Python strict path '{rule.path}' line coverage {path_pct:.2f}% is below threshold "
                f"{rule.min_line:.2f}% ({matched_covered}/{matched_statements})"
            )

    return ThresholdReport(
        passed=not failure_lines,
        summary_lines=tuple(summary_lines),
        failure_lines=tuple(failure_lines),
    )


def _extract_crate_name(source_file: str) -> str | None:
    """Return the measurable Rust workspace crate name for an LCOV ``SF:`` path, or ``None`` to skip.

    Only production source files under ``src/rs/vertebra-<name>/src/...`` are included.
    Build outputs under ``src/rs/target/...``, ``vertebra-test-support``, integration
    ``tests/`` trees, nested ``tests/`` subdirectories, benches, and ``build.rs`` are skipped.
    """
    normalized = _normalize_path(source_file)
    parts = [part for part in normalized.split("/") if part]
    if not parts:
        msg = f"Cannot infer Rust crate name from empty LCOV SF path: {source_file!r}"
        raise ValueError(msg)
    for idx in range(len(parts) - 2):
        if parts[idx] != "src" or parts[idx + 1] != "rs":
            continue
        crate = parts[idx + 2]
        if crate == "target":
            return None
        if not crate.startswith("vertebra-"):
            continue
        if crate in _EXCLUDED_RUST_CRATES or idx + 4 >= len(parts) or parts[idx + 3] != "src":
            return None
        if "tests" in parts[idx + 4 : -1]:
            return None
        return crate
    return None


def _parse_non_negative_int(raw: str, label: str, line_no: int) -> int:
    """Parse a non-negative integer from an LCOV record field."""
    try:
        value = int(raw)
    except ValueError as exc:
        msg = f"Malformed LCOV {label} value {raw!r} at line {line_no}"
        raise ValueError(msg) from exc
    if value < 0:
        msg = f"Negative LCOV {label} value {value} at line {line_no}"
        raise ValueError(msg)
    return value


def parse_rust_lcov(lcov_path: Path) -> dict[str, CrateCoverage]:
    """Parse a Rust ``lcov.info`` file into deduplicated per-crate line coverage totals.

    When a record contains ``DA:`` entries, those entries are deduplicated across repeated
    ``SF:`` records and ``DA:`` lines by taking the maximum hit count per ``(file, line)``,
    without mixing in ``LF:`` or ``LH:``. Records with zero ``DA:`` lines fall back to their
    ``LF:`` and ``LH:`` pair.
    """
    if not lcov_path.is_file():
        msg = f"Rust LCOV file not found: {lcov_path}"
        raise FileNotFoundError(msg)

    raw_text = lcov_path.read_text(encoding="utf-8")
    da_by_file: dict[tuple[str, str], dict[int, int]] = {}
    summary_by_file: dict[tuple[str, str], tuple[int, int]] = {}
    current_sf: str | None = None
    record_lf: int | None = None
    record_lh: int | None = None
    record_da: dict[int, int] = {}
    record_count = 0

    for line_no, raw_line in enumerate(raw_text.splitlines(), start=1):
        line = raw_line.strip()
        if not line:
            continue
        if line == "end_of_record":
            if current_sf is None:
                msg = f"Unexpected 'end_of_record' without active SF record at line {line_no}"
                raise ValueError(msg)
            crate = _extract_crate_name(current_sf)
            norm_sf = _normalize_path(current_sf)
            if record_lf is not None and record_lh is not None and record_lh > record_lf:
                msg = f"Invalid LCOV counts for '{current_sf}' at line {line_no}: LH ({record_lh}) > LF ({record_lf})"
                raise ValueError(msg)
            if record_da:
                if crate is not None:
                    file_lines = da_by_file.setdefault((crate, norm_sf), {})
                    for da_line, hits in record_da.items():
                        previous = file_lines.get(da_line)
                        if previous is None or hits > previous:
                            file_lines[da_line] = hits
            else:
                if (record_lf is None) != (record_lh is None):
                    msg = (
                        f"Incomplete LCOV LF/LH summary for '{current_sf}' at line {line_no}: "
                        "both LF and LH are required when DA lines are absent"
                    )
                    raise ValueError(msg)
                found = record_lf if record_lf is not None else 0
                hit = record_lh if record_lh is not None else 0
                if crate is not None:
                    file_key = (crate, norm_sf)
                    prev_summary = summary_by_file.get(file_key)
                    if prev_summary is None:
                        summary_by_file[file_key] = (hit, found)
                    else:
                        summary_by_file[file_key] = (max(prev_summary[0], hit), max(prev_summary[1], found))
            record_count += 1
            current_sf = None
            record_lf = None
            record_lh = None
            record_da = {}
            continue

        if not line.startswith(_KNOWN_LCOV_PREFIXES):
            msg = f"Unrecognized LCOV directive at line {line_no}: {line!r}"
            raise ValueError(msg)

        if line.startswith("SF:"):
            if current_sf is not None:
                msg = f"Nested SF record without 'end_of_record' at line {line_no}"
                raise ValueError(msg)
            sf_value = line[3:].strip()
            if not sf_value:
                msg = f"Empty SF path at line {line_no}"
                raise ValueError(msg)
            current_sf = sf_value
            continue

        if line.startswith("DA:"):
            if current_sf is None:
                msg = f"DA directive outside SF record at line {line_no}"
                raise ValueError(msg)
            da_fields = line[3:].split(",")
            if len(da_fields) < 2:
                msg = f"Malformed DA directive at line {line_no}: {line!r}"
                raise ValueError(msg)
            da_line = _parse_non_negative_int(da_fields[0], "DA line", line_no)
            hits = _parse_non_negative_int(da_fields[1], "DA hits", line_no)
            previous = record_da.get(da_line)
            if previous is None or hits > previous:
                record_da[da_line] = hits
            continue

        if line.startswith("LF:"):
            if current_sf is None:
                msg = f"LF directive outside SF record at line {line_no}"
                raise ValueError(msg)
            record_lf = _parse_non_negative_int(line[3:], "LF", line_no)
            continue

        if line.startswith("LH:"):
            if current_sf is None:
                msg = f"LH directive outside SF record at line {line_no}"
                raise ValueError(msg)
            record_lh = _parse_non_negative_int(line[3:], "LH", line_no)
            continue

    if current_sf is not None:
        msg = f"Unterminated LCOV record for '{current_sf}': missing 'end_of_record'"
        raise ValueError(msg)

    totals: dict[str, list[int]] = {}
    for (crate, _norm_sf), file_lines in da_by_file.items():
        bucket = totals.setdefault(crate, [0, 0])
        bucket[0] += sum(1 for hits in file_lines.values() if hits > 0)
        bucket[1] += len(file_lines)
    for file_key, (hit, found) in summary_by_file.items():
        if file_key in da_by_file:
            continue
        bucket = totals.setdefault(file_key[0], [0, 0])
        bucket[0] += hit
        bucket[1] += found

    if record_count == 0 or not totals or sum(pair[1] for pair in totals.values()) == 0:
        msg = f"Rust LCOV file '{lcov_path}' contains no measurable line coverage records"
        raise ValueError(msg)

    return {
        crate: CrateCoverage(crate=crate, lines_hit=pair[0], lines_found=pair[1])
        for crate, pair in sorted(totals.items())
    }


def evaluate_rust_lcov(
    lcov_path: Path,
    *,
    min_crate_line: float,
    crate_overrides: Mapping[str, float] | None = None,
) -> ThresholdReport:
    """Evaluate per-crate Rust line coverage thresholds against ``lcov.info``."""
    overrides = crate_overrides or {}
    try:
        _validate_percentage(min_crate_line, "min_crate_line")
        for crate_name, floor in overrides.items():
            _validate_percentage(floor, f"Crate override '{crate_name}' threshold")
        crates = parse_rust_lcov(lcov_path)
    except (OSError, ValueError) as exc:
        return ThresholdReport(
            passed=False,
            summary_lines=(),
            failure_lines=(str(exc),),
        )

    if not crates or sum(stats.lines_found for stats in crates.values()) == 0:
        return ThresholdReport(
            passed=False,
            summary_lines=(),
            failure_lines=(f"Rust LCOV file '{lcov_path}' contains no measurable line coverage records",),
        )

    summary_lines: list[str] = []
    failure_lines: list[str] = [
        f"Unknown Rust crate '{crate_name}' in --crate-min-line (not present in '{lcov_path}')"
        for crate_name in sorted(overrides)
        if crate_name not in crates
    ]

    for crate_name, stats in crates.items():
        if stats.lines_found == 0:
            if crate_name in overrides and overrides[crate_name] > 0.0:
                failure_lines.append(
                    f"Rust crate '{crate_name}' recorded 0 measurable lines while threshold is "
                    f"{overrides[crate_name]:.2f}%"
                )
            continue
        floor = overrides.get(crate_name, min_crate_line)
        pct = stats.line_percent
        summary_lines.append(
            f"rust crate {crate_name}: {pct:.2f}% ({stats.lines_hit}/{stats.lines_found}, min {floor:.2f}%)"
        )
        if pct < floor:
            failure_lines.append(
                f"Rust crate '{crate_name}' line coverage {pct:.2f}% is below threshold {floor:.2f}% "
                f"({stats.lines_hit}/{stats.lines_found})"
            )

    return ThresholdReport(
        passed=not failure_lines,
        summary_lines=tuple(summary_lines),
        failure_lines=tuple(failure_lines),
    )


def build_parser() -> argparse.ArgumentParser:
    """Build the CLI argument parser for coverage threshold enforcement."""
    parser = argparse.ArgumentParser(
        description="Enforce Python JSON line/branch and Rust LCOV per-crate coverage thresholds."
    )
    parser.add_argument(
        "--python-json",
        type=Path,
        default=None,
        help="Path to coverage.py JSON report (for example coverage.json).",
    )
    parser.add_argument(
        "--min-line",
        type=_parse_percentage_arg,
        default=85.0,
        help="Minimum global Python line coverage percentage (default: 85.0).",
    )
    parser.add_argument(
        "--min-branch",
        type=_parse_percentage_arg,
        default=71.0,
        help="Minimum global Python branch coverage percentage (default: 71.0).",
    )
    parser.add_argument(
        "--strict-path",
        action="append",
        default=[],
        metavar="PATH:PCT",
        help="Repeatable strict Python file or directory line-coverage floor (for example path:90).",
    )
    parser.add_argument(
        "--rust-lcov",
        type=Path,
        default=None,
        help="Path to Rust LCOV report generated by cargo llvm-cov (for example lcov.info).",
    )
    parser.add_argument(
        "--min-crate-line",
        type=_parse_percentage_arg,
        default=70.0,
        help="Minimum Rust per-crate line coverage percentage (default: 70.0).",
    )
    parser.add_argument(
        "--crate-min-line",
        action="append",
        default=[],
        metavar="CRATE:PCT",
        help="Repeatable per-crate Rust line coverage override (for example vertebra-core:80).",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run configured Python and Rust coverage threshold checks."""
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.python_json is None and args.rust_lcov is None:
        print("Error: specify at least one of --python-json or --rust-lcov", file=sys.stderr)
        return 1

    strict_rules: list[StrictPathRule] = []
    for raw_spec in args.strict_path:
        try:
            target, pct = parse_threshold_spec(raw_spec)
        except ValueError as exc:
            print(f"Error: {exc}", file=sys.stderr)
            return 1
        strict_rules.append(StrictPathRule(path=target, min_line=pct))

    crate_overrides: dict[str, float] = {}
    for raw_override in args.crate_min_line:
        try:
            crate_name, pct = parse_threshold_spec(raw_override)
        except ValueError as exc:
            print(f"Error: {exc}", file=sys.stderr)
            return 1
        crate_overrides[crate_name] = pct

    reports: list[ThresholdReport] = []
    if args.python_json is not None:
        reports.append(
            evaluate_python_coverage(
                args.python_json,
                min_line=args.min_line,
                min_branch=args.min_branch,
                strict_paths=strict_rules,
            )
        )
    if args.rust_lcov is not None:
        reports.append(
            evaluate_rust_lcov(
                args.rust_lcov,
                min_crate_line=args.min_crate_line,
                crate_overrides=crate_overrides,
            )
        )

    for report in reports:
        for line in report.summary_lines:
            print(line)

    failures = [line for report in reports for line in report.failure_lines]
    if failures:
        for failure in failures:
            print(f"FAIL: {failure}", file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
