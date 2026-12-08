"""CLI parser and entrypoint for review setup validation, routing, and ledger checks."""

import argparse
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path

from tools.scripts.review_setup.ledger import LedgerValidator
from tools.scripts.review_setup.manifest import ReviewManifest
from tools.scripts.review_setup.router import ReviewRouter
from tools.scripts.review_setup.validator import ReviewSetupValidator

__all__: list[str] = [
    "_build_parser",
    "main",
]


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint supporting validate, route, and ledger commands."""
    parser = _build_parser()
    parsed = parser.parse_args(list(argv) if argv is not None else None)
    if parsed.subcommand is None:
        parser.print_help()
        return 0

    repo_root = Path.cwd()

    if parsed.subcommand == "validate":
        rules: frozenset[str] | None = frozenset(parsed.rules.split(",")) if parsed.rules is not None else None
        if parsed.repo_root is not None:
            repo_root = Path(parsed.repo_root).resolve()

        validator = ReviewSetupValidator(repo_root)
        issues = validator.validate(rules)
        for issue in issues:
            sys.stderr.write(issue.format() + "\n")
        return 1 if issues else 0

    if parsed.subcommand == "route":
        manifest_path = repo_root / ".agents/skills/review-core/references/areas.toml"
        if not manifest_path.exists():
            sys.stderr.write(f"ERROR: manifest not found at {manifest_path}\n")
            return 1
        manifest = ReviewManifest.from_toml(manifest_path)
        router = ReviewRouter(manifest, repo_root)

        if parsed.files:
            paths_to_route = [stripped for line in sys.stdin if (stripped := line.strip())]
        else:
            res = subprocess.run(
                ["git", "diff", "--name-only", parsed.base],
                capture_output=True,
                text=True,
                check=False,
            )
            paths_to_route = [p.strip() for p in res.stdout.splitlines() if p.strip()]

        routed = router.route(paths_to_route)
        for key, files in sorted(routed.items()):
            sys.stdout.write(f"[{key}]\n")
            for f in sorted(files):
                sys.stdout.write(f"  {f}\n")
        return 0

    if parsed.subcommand == "ledger":
        if parsed.path is None:
            sys.stderr.write("Usage: python -m tools.scripts.review_setup ledger <path>\n")
            return 1
        ledger_path = Path(parsed.path).resolve()
        manifest_path = repo_root / ".agents/skills/review-core/references/areas.toml"
        manifest_obj: ReviewManifest | None = (
            ReviewManifest.from_toml(manifest_path) if manifest_path.exists() else None
        )
        ledger_validator = LedgerValidator(repo_root, manifest_obj)
        issues = ledger_validator.validate_file(ledger_path)
        for issue in issues:
            sys.stderr.write(issue.format() + "\n")
        return 1 if issues else 0

    return 1


def _build_parser() -> argparse.ArgumentParser:
    """Build CLI argument parser for validate, route, and ledger subcommands."""
    parser = argparse.ArgumentParser(
        prog="python -m tools.scripts.review_setup",
        description="Manifest-driven structural validator, router, and finding ledger checker.",
    )
    subparsers = parser.add_subparsers(dest="subcommand")

    validate_parser = subparsers.add_parser("validate", help="Validate review setup rules.")
    validate_parser.add_argument("--rules", default=None, help="Comma-separated rule names to execute.")
    validate_parser.add_argument("--repo-root", default=None, help="Repository root directory.")

    route_parser = subparsers.add_parser("route", help="Route changed files to review areas and shards.")
    route_parser.add_argument("--base", default="origin/main", help="Git ref to diff against.")
    route_parser.add_argument(
        "--files",
        action="store_true",
        help="Read newline-delimited file paths from stdin instead of running git diff.",
    )

    ledger_parser = subparsers.add_parser("ledger", help="Validate a finding ledger file.")
    ledger_parser.add_argument("path", nargs="?", default=None, help="Path to the markdown finding ledger.")

    return parser
