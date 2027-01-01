"""Verify every published package declares the metadata PyPI renders on its project page."""

import argparse
import json
import re
import sys
import tomllib
from collections.abc import Sequence
from pathlib import Path

REQUIRED_URLS: tuple[str, ...] = ("Homepage", "Documentation", "Repository", "Issues", "Changelog")
_VERSION_RE = re.compile(r'^__version__\s*=\s*"([^"]+)"', re.MULTILINE)


def iter_package_pyprojects(repo_root: Path) -> list[Path]:
    """Return the root ``pyproject.toml`` and every native extension ``pyproject.toml``.

    Args:
        repo_root: Repository root containing ``pyproject.toml`` and ``crates``.

    Returns:
        Sorted list of package manifest paths, root first.
    """
    return [repo_root / "pyproject.toml", *sorted((repo_root / "crates").glob("vertebra-*/pyproject.toml"))]


def find_metadata_problems(pyproject_path: Path) -> list[str]:
    """Return human-readable problems with one package's PyPI-facing metadata.

    Args:
        pyproject_path: Path to a package ``pyproject.toml``.

    Returns:
        Problem descriptions, empty when the package metadata is complete.
    """
    data = tomllib.loads(pyproject_path.read_text(encoding="utf-8"))
    build_requires = data.get("build-system", {}).get("requires", [])
    project = data.get("project", {})
    problems: list[str] = []
    if "maturin>=1.12,<2" not in build_requires:
        problems.append("expected [build-system] requires to include 'maturin>=1.12,<2'")
    if not str(project.get("description", "")).strip():
        problems.append("missing [project] description")
    license_val = project.get("license")
    if not isinstance(license_val, str) or not license_val.strip():
        problems.append("expected PEP 639 SPDX string for [project] license")
    license_files = project.get("license-files")
    if license_files is not None:
        if not isinstance(license_files, list) or not license_files:
            problems.append("expected non-empty list for [project] license-files")
        else:
            problems.extend(
                f"[project] license-files pattern {pattern!r} matched no files"
                for pattern in license_files
                if not isinstance(pattern, str) or not list(pyproject_path.parent.glob(pattern))
            )
    elif (pyproject_path.parent / "LICENSE").is_file():
        problems.append("missing [project] license-files for repository LICENSE")
    if not project.get("authors"):
        problems.append("missing [project] authors")
    keywords = project.get("keywords")
    if not isinstance(keywords, list) or not keywords:
        problems.append("missing [project] keywords")
    classifiers = project.get("classifiers")
    if not classifiers:
        problems.append("missing [project] classifiers")
    else:
        if any(str(c).startswith("License ::") for c in classifiers):
            problems.append("deprecated License classifier conflicts with PEP 639 [project] license")
        if not any(str(c).startswith("Development Status ::") for c in classifiers):
            problems.append("missing Development Status classifier")

    readme = project.get("readme")
    readme_file = readme.get("file") if isinstance(readme, dict) else readme
    if not isinstance(readme_file, str) or not readme_file:
        problems.append("missing [project] readme file")
    else:
        readme_path = pyproject_path.parent / readme_file
        if not readme_path.is_file():
            problems.append(f"readme {readme_file!r} does not exist")
        elif not readme_path.read_text(encoding="utf-8").strip():
            problems.append(f"readme {readme_file!r} is empty")

    urls = project.get("urls", {})
    problems.extend(f"missing [project.urls] {key}" for key in REQUIRED_URLS if key not in urls)
    problems.extend(
        f"[project.urls] {key} is not an https URL" for key, url in urls.items() if not str(url).startswith("https://")
    )
    return problems


def find_parity_problems(repo_root: Path, *, expected_version: str | None = None) -> list[str]:
    """Return cross-package version, pin, Python floor, and extras parity problems.

    Args:
        repo_root: Repository root containing ``pyproject.toml`` and ``crates``.
        expected_version: Optional version or ``v``-prefixed release tag to enforce.

    Returns:
        Problem descriptions, empty when all manifests and workspace files agree.
    """
    root_path = repo_root / "pyproject.toml"
    root_data = tomllib.loads(root_path.read_text(encoding="utf-8"))
    root_project = root_data.get("project", {})
    cleaned_expected = (expected_version or "").strip().removeprefix("v")
    expected = cleaned_expected or str(root_project.get("version", ""))
    expected_python = root_project.get("requires-python")
    problems: list[str] = []

    for pyproject_path in iter_package_pyprojects(repo_root):
        rel = pyproject_path.relative_to(repo_root)
        data = tomllib.loads(pyproject_path.read_text(encoding="utf-8"))
        project = data.get("project", {})
        version = project.get("version")
        if version != expected:
            problems.append(f"{rel}: version {version!r} does not match expected {expected!r}")
        if project.get("requires-python") != expected_python:
            problems.append(
                f"{rel}: requires-python {project.get('requires-python')!r} does not match root {expected_python!r}"
            )
        if pyproject_path != root_path:
            pin = f"vertebra-core=={expected}"
            deps = project.get("dependencies", [])
            if pin not in deps:
                problems.append(f"{rel}: dependencies missing exact pin {pin!r} (found {deps!r})")

    server_path = repo_root / "crates" / "vertebra-http" / "pyproject.toml"
    if server_path.is_file():
        root_extras = dict(root_project.get("optional-dependencies", {}))
        root_extras.pop("server", None)
        server_data = tomllib.loads(server_path.read_text(encoding="utf-8"))
        server_extras = dict(server_data.get("project", {}).get("optional-dependencies", {}))
        if server_extras != root_extras:
            missing = sorted(set(root_extras) - set(server_extras))
            extra = sorted(set(server_extras) - set(root_extras))
            differing = sorted(k for k in set(root_extras) & set(server_extras) if root_extras[k] != server_extras[k])
            problems.append(
                "crates/vertebra-http/pyproject.toml: optional-dependencies drift from root "
                f"(missing={missing}, extra={extra}, differing={differing})"
            )

    init_path = repo_root / "python" / "vertebra" / "__init__.py"
    init_match = _VERSION_RE.search(init_path.read_text(encoding="utf-8"))
    init_version = init_match.group(1) if init_match else "<missing>"
    if init_version != expected:
        problems.append(f"python/vertebra/__init__.py: __version__ {init_version!r} does not match {expected!r}")

    cargo_path = repo_root / "Cargo.toml"
    cargo_version = tomllib.loads(cargo_path.read_text(encoding="utf-8"))["workspace"]["package"]["version"]
    if cargo_version != expected:
        problems.append(f"Cargo.toml: workspace version {cargo_version!r} does not match {expected!r}")

    ts_path = repo_root / "js" / "vertebra-client" / "package.json"
    ts_version = json.loads(ts_path.read_text(encoding="utf-8"))["version"]
    if ts_version != expected:
        problems.append(f"js/vertebra-client/package.json: version {ts_version!r} does not match {expected!r}")

    return problems


def find_workspace_metadata_problems(repo_root: Path) -> list[str]:
    """Return problems with root LICENSE, Cargo workspace inheritance, and TypeScript package metadata.

    Args:
        repo_root: Repository root containing ``LICENSE``, ``Cargo.toml``, and ``js/vertebra-client``.

    Returns:
        Problem descriptions, empty when workspace metadata is complete.
    """
    problems: list[str] = []
    if not (repo_root / "LICENSE").is_file():
        problems.append("LICENSE: missing repository root LICENSE file")

    for crate_pyproject in sorted((repo_root / "crates").glob("vertebra-*/pyproject.toml")):
        cargo_toml = crate_pyproject.parent / "Cargo.toml"
        if not cargo_toml.is_file():
            continue
        pkg = tomllib.loads(cargo_toml.read_text(encoding="utf-8")).get("package", {})
        rel = cargo_toml.relative_to(repo_root)
        for field in ("license", "repository", "documentation"):
            val = pkg.get(field)
            if not (isinstance(val, dict) and val.get("workspace") is True):
                problems.append(f"{rel}: expected [package] {field}.workspace = true")

    ts_pkg_path = repo_root / "js" / "vertebra-client" / "package.json"
    if ts_pkg_path.is_file():
        ts_pkg = json.loads(ts_pkg_path.read_text(encoding="utf-8"))
        problems.extend(
            f"js/vertebra-client/package.json: missing {field!r}"
            for field in ("license", "homepage", "repository", "bugs", "keywords")
            if not ts_pkg.get(field)
        )
    return problems


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint verifying metadata and cross-package parity for every published package."""
    parser = argparse.ArgumentParser(description="Verify PyPI-facing metadata for every published package.")
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=Path(__file__).resolve().parents[2],
        help="Repository root containing pyproject.toml and crates",
    )
    parser.add_argument(
        "--expected-version",
        default=None,
        help="Optional version or v-prefixed release tag that every package must match",
    )
    args = parser.parse_args(list(argv) if argv is not None else None)
    repo_root = args.repo_root.resolve()
    failures = 0
    for pyproject_path in iter_package_pyprojects(repo_root):
        for problem in find_metadata_problems(pyproject_path):
            sys.stderr.write(f"{pyproject_path.relative_to(repo_root)}: {problem}\n")
            failures += 1
    for problem in find_parity_problems(repo_root, expected_version=args.expected_version):
        sys.stderr.write(f"{problem}\n")
        failures += 1
    for problem in find_workspace_metadata_problems(repo_root):
        sys.stderr.write(f"{problem}\n")
        failures += 1
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
