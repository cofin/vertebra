"""Discovery-based release version bumper replacing hand-enumerated bumpversion entries."""

import argparse
import json
import re
import sys
import tomllib
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path

__all__ = (
    "CHANGELOG_FILES",
    "VersionChange",
    "bump_workspace_version",
    "compute_next_version",
    "discover_companion_pyprojects",
    "main",
    "read_current_version",
    "stamp_changelog_text",
)

CHANGELOG_FILES: tuple[str, ...] = ("CHANGELOG.md", "docs/changelog/index.md")
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_H2_RE = re.compile(r"^## ", re.MULTILINE)
_SEMVER_RE = re.compile(r"^(?P<major>\d+)\.(?P<minor>\d+)\.(?P<patch>\d+)(?:-(?P<pre>alpha|beta|rc)\.(?P<pre_n>\d+))?$")
_TOML_SECTION_RE = re.compile(r"^\[{1,2}(?P<header>[^\]]+)\]{1,2}[ \t]*(?:#.*)?$", re.MULTILINE)
_UNRELEASED_RE = re.compile(r"^## Unreleased[ \t]*$", re.MULTILINE)


@dataclass(frozen=True)
class VersionChange:
    """Planned or applied version update for a single workspace file."""

    path: Path
    replacements: tuple[str, ...]
    updated_text: str


def read_current_version(repo_root: Path) -> str:
    """Read ``[project].version`` from the root ``pyproject.toml``."""
    pyproject_path = repo_root / "pyproject.toml"
    data = tomllib.loads(pyproject_path.read_text(encoding="utf-8"))
    version = data.get("project", {}).get("version")
    if not isinstance(version, str) or not _SEMVER_RE.match(version):
        msg = f"Invalid or missing [project].version in {pyproject_path}: {version!r}"
        raise ValueError(msg)
    return version


def discover_companion_pyprojects(repo_root: Path) -> tuple[Path, ...]:
    """Return sorted companion ``src/rs/vertebra-*/pyproject.toml`` manifests excluding ``vertebra-http``."""
    rs_dir = repo_root / "src" / "rs"
    return tuple(
        sorted(
            path
            for path in rs_dir.glob("vertebra-*/pyproject.toml")
            if path.parent.name != "vertebra-http" and (path.parent / "Cargo.toml").is_file()
        )
    )


def compute_next_version(
    current: str,
    *,
    action: str | None = None,
    explicit_version: str | None = None,
) -> str:
    """Compute and validate the target release version from ``current``."""
    match = _SEMVER_RE.match(current)
    if match is None:
        msg = f"Current version {current!r} does not match X.Y.Z[-(alpha|beta|rc).N]"
        raise ValueError(msg)

    if explicit_version is not None:
        if _SEMVER_RE.match(explicit_version) is None:
            msg = f"Target version {explicit_version!r} does not match X.Y.Z[-(alpha|beta|rc).N]"
            raise ValueError(msg)
        return explicit_version

    major = int(match.group("major"))
    minor = int(match.group("minor"))
    patch = int(match.group("patch"))
    pre = match.group("pre")

    if action == "patch":
        return f"{major}.{minor}.{patch + 1}"
    if action == "minor":
        return f"{major}.{minor + 1}.0"
    if action == "major":
        return f"{major + 1}.0.0"
    if action == "finalize":
        if pre is None:
            msg = f"{current} is already stable; specify patch, minor, major, or --version"
            raise ValueError(msg)
        return f"{major}.{minor}.{patch}"

    msg = f"Expected action in ('patch', 'minor', 'major', 'finalize', 'show') or --version, got {action!r}"
    raise ValueError(msg)


def _replace_toml_section_version(text: str, section_name: str, old: str, new: str, *, label: str) -> str:
    """Replace ``version = "<old>"`` strictly inside ``[<section_name>]``."""
    matches = list(_TOML_SECTION_RE.finditer(text))
    for idx, sec_match in enumerate(matches):
        if sec_match.group("header").strip() != section_name:
            continue
        start = sec_match.end()
        end = matches[idx + 1].start() if idx + 1 < len(matches) else len(text)
        body = text[start:end]
        pattern = re.compile(rf'^(version[ \t]*=[ \t]*"){re.escape(old)}(")([ \t]*(?:#.*)?)$', re.MULTILINE)
        updated_body, count = pattern.subn(rf"\g<1>{new}\g<2>\g<3>", body)
        if count != 1:
            msg = f"{label}: expected 1 version={old!r} entry in [{section_name}], found {count}"
            raise ValueError(msg)
        return f"{text[:start]}{updated_body}{text[end:]}"
    msg = f"{label}: missing [{section_name}] section"
    raise ValueError(msg)


def _replace_exact_once(text: str, old: str, new: str, *, label: str) -> str:
    """Replace a single exact literal occurrence, failing when absent or ambiguous."""
    count = text.count(old)
    if count != 1:
        msg = f"{label}: expected 1 occurrence of {old!r}, found {count}"
        raise ValueError(msg)
    return text.replace(old, new, 1)


def stamp_changelog_text(
    text: str,
    new_version: str,
    release_date: str,
    *,
    label: str,
) -> tuple[str | None, str | None]:
    """Stamp ``## Unreleased`` with ``## <new_version> (<release_date>)`` when entries exist.

    Returns ``(updated_text, warning)``. When no ``## Unreleased`` heading is present, returns
    ``(None, None)``. When the section exists but contains only whitespace, returns ``(None, warning)``.
    Raises ``ValueError`` if more than one ``## Unreleased`` heading appears in the file.
    """
    matches = list(_UNRELEASED_RE.finditer(text))
    if not matches:
        return None, None
    if len(matches) > 1:
        msg = f"{label}: expected at most 1 '## Unreleased' heading, found {len(matches)}"
        raise ValueError(msg)
    match = matches[0]
    line_end = match.end()
    next_heading = _H2_RE.search(text, line_end)
    section_end = next_heading.start() if next_heading is not None else len(text)
    body = text[line_end:section_end]
    if not body.strip():
        return None, f"{label}: '## Unreleased' is empty; skipped stamping"
    stripped_body = body.lstrip("\r\n")
    updated = f"{text[:line_end]}\n\n## {new_version} ({release_date})\n\n{stripped_body}{text[section_end:]}"
    return updated, None


def _validate_release_date(release_date: str | None) -> str:
    """Return a validated ``YYYY-MM-DD`` release date string, defaulting to UTC today."""
    if release_date is None:
        return datetime.now(UTC).date().isoformat()
    if _DATE_RE.fullmatch(release_date) is None:
        msg = f"Invalid release date {release_date!r}; expected YYYY-MM-DD"
        raise ValueError(msg)
    date.fromisoformat(release_date)
    return release_date


def _plan_changes(
    repo_root: Path,
    old: str,
    new: str,
    *,
    release_date: str | None = None,
    warnings: list[str] | None = None,
) -> tuple[VersionChange, ...]:
    """Plan every workspace version and companion pin update without writing files."""
    companions = discover_companion_pyprojects(repo_root)
    companion_names = tuple(path.parent.name for path in companions)
    changes: list[VersionChange] = []

    root_pyproject = repo_root / "pyproject.toml"
    root_text = root_pyproject.read_text(encoding="utf-8")
    root_text = _replace_toml_section_version(root_text, "project", old, new, label="pyproject.toml")
    root_labels = ["[project] version"]
    for pkg_name in (*companion_names, "vertebra-server"):
        old_pin = f"{pkg_name}=={old}"
        new_pin = f"{pkg_name}=={new}"
        root_text = _replace_exact_once(root_text, old_pin, new_pin, label="pyproject.toml")
        root_labels.append(old_pin)
    changes.append(VersionChange(path=root_pyproject, replacements=tuple(root_labels), updated_text=root_text))

    server_pyproject = repo_root / "src" / "rs" / "vertebra-http" / "pyproject.toml"
    server_rel = server_pyproject.relative_to(repo_root).as_posix()
    server_text = server_pyproject.read_text(encoding="utf-8")
    server_text = _replace_toml_section_version(server_text, "project", old, new, label=server_rel)
    server_labels = ["[project] version"]
    for pkg_name in ("vertebra-core", *companion_names):
        old_pin = f"{pkg_name}=={old}"
        new_pin = f"{pkg_name}=={new}"
        server_text = _replace_exact_once(server_text, old_pin, new_pin, label=server_rel)
        server_labels.append(old_pin)
    changes.append(VersionChange(path=server_pyproject, replacements=tuple(server_labels), updated_text=server_text))

    init_path = repo_root / "src" / "py" / "vertebra" / "__init__.py"
    init_rel = init_path.relative_to(repo_root).as_posix()
    init_text = _replace_exact_once(
        init_path.read_text(encoding="utf-8"),
        f'__version__ = "{old}"',
        f'__version__ = "{new}"',
        label=init_rel,
    )
    changes.append(VersionChange(path=init_path, replacements=("__version__",), updated_text=init_text))

    cargo_path = repo_root / "src" / "rs" / "Cargo.toml"
    cargo_rel = cargo_path.relative_to(repo_root).as_posix()
    cargo_text = _replace_toml_section_version(
        cargo_path.read_text(encoding="utf-8"),
        "workspace.package",
        old,
        new,
        label=cargo_rel,
    )
    changes.append(
        VersionChange(path=cargo_path, replacements=("[workspace.package] version",), updated_text=cargo_text)
    )

    for comp_path in companions:
        comp_rel = comp_path.relative_to(repo_root).as_posix()
        comp_text = comp_path.read_text(encoding="utf-8")
        comp_text = _replace_toml_section_version(comp_text, "project", old, new, label=comp_rel)
        comp_text = _replace_exact_once(
            comp_text,
            f"vertebra-core=={old}",
            f"vertebra-core=={new}",
            label=comp_rel,
        )
        changes.append(
            VersionChange(
                path=comp_path,
                replacements=("[project] version", f"vertebra-core=={old}"),
                updated_text=comp_text,
            )
        )

    pkg_json_path = repo_root / "src" / "ts" / "vertebra-client" / "package.json"
    pkg_json_rel = pkg_json_path.relative_to(repo_root).as_posix()
    pkg_json_raw = pkg_json_path.read_text(encoding="utf-8")
    pkg_json_data = json.loads(pkg_json_raw)
    if pkg_json_data.get("version") != old:
        msg = f"{pkg_json_rel}: expected version {old!r}, found {pkg_json_data.get('version')!r}"
        raise ValueError(msg)
    pkg_json_text = _replace_exact_once(
        pkg_json_raw,
        f'"version": "{old}"',
        f'"version": "{new}"',
        label=pkg_json_rel,
    )
    changes.append(VersionChange(path=pkg_json_path, replacements=('"version"',), updated_text=pkg_json_text))

    new_match = _SEMVER_RE.match(new)
    if new_match is not None and new_match.group("pre") is None:
        stamped_date = _validate_release_date(release_date)
        for rel_changelog in CHANGELOG_FILES:
            changelog_path = repo_root / rel_changelog
            if not changelog_path.is_file():
                continue
            updated_changelog, warning = stamp_changelog_text(
                changelog_path.read_text(encoding="utf-8"),
                new,
                stamped_date,
                label=rel_changelog,
            )
            if warning is not None and warnings is not None:
                warnings.append(warning)
            if updated_changelog is not None:
                changes.append(
                    VersionChange(
                        path=changelog_path,
                        replacements=(f"## Unreleased -> ## {new} ({stamped_date})",),
                        updated_text=updated_changelog,
                    )
                )

    return tuple(changes)


def bump_workspace_version(
    repo_root: Path,
    *,
    action: str | None = None,
    explicit_version: str | None = None,
    release_date: str | None = None,
    dry_run: bool = False,
    _warnings: list[str] | None = None,
) -> tuple[str, str, tuple[VersionChange, ...]]:
    """Compute, validate, and optionally apply a workspace-wide version bump and changelog stamp."""
    current = read_current_version(repo_root)
    target = compute_next_version(current, action=action, explicit_version=explicit_version)
    if target == current:
        msg = f"Target version {target!r} matches current version"
        raise ValueError(msg)
    changes = _plan_changes(repo_root, current, target, release_date=release_date, warnings=_warnings)
    if not dry_run:
        for change in changes:
            change.path.write_text(change.updated_text, encoding="utf-8")
    return current, target, changes


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for inspecting or bumping the workspace release version."""
    parser = argparse.ArgumentParser(description="Show or bump Vertebra workspace release versions.")
    parser.add_argument(
        "action",
        nargs="?",
        choices=("show", "patch", "minor", "major", "finalize"),
        default=None,
        help="Version action to perform (omit when passing --version).",
    )
    parser.add_argument(
        "--version",
        dest="explicit_version",
        default=None,
        help="Explicit target version (X.Y.Z or X.Y.Z-(alpha|beta|rc).N).",
    )
    parser.add_argument(
        "--date",
        dest="release_date",
        default=None,
        help="Release date (YYYY-MM-DD) used when stamping '## Unreleased' changelog headings (defaults to UTC today).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print planned edits without writing files.",
    )
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=Path(__file__).resolve().parents[2],
        help="Repository root containing pyproject.toml and src/rs.",
    )
    args = parser.parse_args(list(argv) if argv is not None else None)
    repo_root = args.repo_root.resolve()

    if args.action == "show":
        if args.explicit_version is not None:
            parser.error("'show' cannot be combined with --version")
        sys.stdout.write(f"{read_current_version(repo_root)}\n")
        return 0

    if args.action is not None and args.explicit_version is not None:
        parser.error("specify either a positional action or --version, not both")
    if args.action is None and args.explicit_version is None:
        parser.error("specify one of show, patch, minor, major, finalize, or --version")

    warnings: list[str] = []
    current, target, changes = bump_workspace_version(
        repo_root,
        action=args.action,
        explicit_version=args.explicit_version,
        release_date=args.release_date,
        dry_run=args.dry_run,
        _warnings=warnings,
    )
    mode = "Would bump" if args.dry_run else "Bumped"
    total_edits = sum(len(change.replacements) for change in changes)
    sys.stdout.write(f"{mode} {current} -> {target} ({len(changes)} files, {total_edits} updates)\n")
    for change in changes:
        rel = change.path.relative_to(repo_root).as_posix()
        sys.stdout.write(f"  {rel} ({len(change.replacements)}): {', '.join(change.replacements)}\n")
    for warning in warnings:
        sys.stderr.write(f"warning: {warning}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
