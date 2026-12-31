"""Unit tests for the discovery-based release version bumper."""

import json
from pathlib import Path

import pytest
from tools.scripts.bump_version import (
    bump_workspace_version,
    compute_next_version,
    main,
    read_current_version,
)


def _seed_workspace(
    root: Path, version: str = "0.13.0", *, companions: tuple[str, ...] = ("postgres", "bundler")
) -> None:
    (root / "src" / "py" / "vertebra").mkdir(parents=True)
    (root / "src" / "ts" / "vertebra-client").mkdir(parents=True)
    (root / "src" / "rs" / "vertebra-http").mkdir(parents=True)

    root_extras = "\n".join(f'{name} = ["vertebra-{name}=={version}"]' for name in (*companions, "server"))
    (root / "pyproject.toml").write_text(
        f'[project]\nname = "vertebra-core"\nversion = "{version}"\n\n[project.optional-dependencies]\n{root_extras}\n',
        encoding="utf-8",
    )

    server_extras = "\n".join(f'{name} = ["vertebra-{name}=={version}"]' for name in companions)
    (root / "src" / "rs" / "vertebra-http" / "pyproject.toml").write_text(
        f'[project]\nname = "vertebra-server"\nversion = "{version}"\ndependencies = ["vertebra-core=={version}"]\n\n'
        f"[project.optional-dependencies]\n{server_extras}\n",
        encoding="utf-8",
    )

    for name in companions:
        comp_dir = root / "src" / "rs" / f"vertebra-{name}"
        comp_dir.mkdir(parents=True)
        (comp_dir / "Cargo.toml").write_text(f'[package]\nname = "vertebra-{name}"\n', encoding="utf-8")
        (comp_dir / "pyproject.toml").write_text(
            f'[project]\nname = "vertebra-{name}"\nversion = "{version}"\ndependencies = ["vertebra-core=={version}"]\n',
            encoding="utf-8",
        )

    orphan_dir = root / "src" / "rs" / "vertebra-orphan"
    orphan_dir.mkdir(parents=True)
    (orphan_dir / "pyproject.toml").write_text('[project]\nname = "vertebra-orphan"\n', encoding="utf-8")

    (root / "src" / "py" / "vertebra" / "__init__.py").write_text(
        f'__version__ = "{version}"\n',
        encoding="utf-8",
    )
    (root / "src" / "rs" / "Cargo.toml").write_text(
        f"[workspace.package] # workspace release version\n"
        f'version = "{version}" # bumped by script\n\n[workspace.dependencies]\n'
        f'tiberius = {{ version = "={version}" }}\nother = {{ version = "{version}" }}\n',
        encoding="utf-8",
    )
    (root / "src" / "ts" / "vertebra-client" / "package.json").write_text(
        json.dumps({"name": "@vertebra/client", "version": version}, indent=2) + "\n",
        encoding="utf-8",
    )


@pytest.mark.parametrize(
    ("current", "action", "explicit", "expected"),
    [
        ("0.13.0", "patch", None, "0.13.1"),
        ("0.13.0", "minor", None, "0.14.0"),
        ("0.13.0", "major", None, "1.0.0"),
        ("0.14.0-alpha.2", "finalize", None, "0.14.0"),
        ("0.14.0-rc.1", None, "0.14.0-rc.2", "0.14.0-rc.2"),
        ("0.13.0", None, "0.14.0-alpha.1", "0.14.0-alpha.1"),
    ],
)
def test_compute_next_version(current: str, action: str | None, explicit: str | None, expected: str) -> None:
    """Verify semver bump, pre-release finalization, and explicit version assignment."""
    assert compute_next_version(current, action=action, explicit_version=explicit) == expected


@pytest.mark.parametrize(
    ("current", "action", "explicit"),
    [
        ("0.13.0", "finalize", None),
        ("0.13.0", None, "not-a-version"),
        ("0.13.0", None, "0.14.0-dev.1"),
    ],
)
def test_compute_next_version_rejects_invalid_requests(
    current: str,
    action: str | None,
    explicit: str | None,
) -> None:
    """Verify invalid bump requests fail loudly with ValueError."""
    with pytest.raises(ValueError):
        compute_next_version(current, action=action, explicit_version=explicit)


def test_bump_workspace_version_dry_run_and_apply_preserves_cargo_deps(tmp_path: Path) -> None:
    """Verify dry-run writes nothing, apply updates every discovered manifest, and Cargo deps stay intact."""
    _seed_workspace(tmp_path, "0.13.0")

    current, target, changes = bump_workspace_version(tmp_path, action="minor", dry_run=True)
    assert (current, target) == ("0.13.0", "0.14.0")
    assert len(changes) == 7
    assert read_current_version(tmp_path) == "0.13.0"

    assert main(["--dry-run", "patch", "--repo-root", str(tmp_path)]) == 0
    assert read_current_version(tmp_path) == "0.13.0"

    assert main(["minor", "--repo-root", str(tmp_path)]) == 0
    assert read_current_version(tmp_path) == "0.14.0"
    assert "vertebra-postgres==0.14.0" in (tmp_path / "pyproject.toml").read_text(encoding="utf-8")
    assert "vertebra-server==0.14.0" in (tmp_path / "pyproject.toml").read_text(encoding="utf-8")
    server_text = (tmp_path / "src" / "rs" / "vertebra-http" / "pyproject.toml").read_text(encoding="utf-8")
    assert 'version = "0.14.0"' in server_text
    assert "vertebra-core==0.14.0" in server_text
    assert "vertebra-bundler==0.14.0" in server_text
    postgres_text = (tmp_path / "src" / "rs" / "vertebra-postgres" / "pyproject.toml").read_text(encoding="utf-8")
    assert 'version = "0.14.0"' in postgres_text
    assert "vertebra-core==0.14.0" in postgres_text
    bundler_text = (tmp_path / "src" / "rs" / "vertebra-bundler" / "pyproject.toml").read_text(encoding="utf-8")
    assert 'version = "0.14.0"' in bundler_text
    assert "vertebra-core==0.14.0" in bundler_text
    assert (tmp_path / "src" / "py" / "vertebra" / "__init__.py").read_text(
        encoding="utf-8"
    ) == '__version__ = "0.14.0"\n'
    cargo_text = (tmp_path / "src" / "rs" / "Cargo.toml").read_text(encoding="utf-8")
    assert 'version = "0.14.0" # bumped by script' in cargo_text
    assert 'tiberius = { version = "=0.13.0" }' in cargo_text
    assert 'other = { version = "0.13.0" }' in cargo_text
    assert (
        json.loads((tmp_path / "src" / "ts" / "vertebra-client" / "package.json").read_text(encoding="utf-8"))[
            "version"
        ]
        == "0.14.0"
    )


def test_bump_workspace_version_fails_on_missing_companion_pin(tmp_path: Path) -> None:
    """Verify missing companion pins abort before modifying any workspace files."""
    _seed_workspace(tmp_path, "0.13.0", companions=("postgres",))
    comp_path = tmp_path / "src" / "rs" / "vertebra-postgres" / "pyproject.toml"
    comp_path.write_text('[project]\nname = "vertebra-postgres"\nversion = "0.13.0"\n', encoding="utf-8")

    with pytest.raises(ValueError, match="vertebra-core==0.13.0"):
        bump_workspace_version(tmp_path, action="patch")
    assert read_current_version(tmp_path) == "0.13.0"


def test_bump_workspace_version_stamps_unreleased_changelogs_on_stable_release(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Verify stable bumps stamp populated '## Unreleased' sections with version and date."""
    _seed_workspace(tmp_path, "0.13.0")
    (tmp_path / "docs" / "changelog").mkdir(parents=True)
    root_log = tmp_path / "CHANGELOG.md"
    docs_log = tmp_path / "docs" / "changelog" / "index.md"
    sample = "# Changelog\n\n## Unreleased\n\n### Added\n\n- Added a feature.\n\n## 0.13.0\n\n- Previous release.\n"
    root_log.write_text(sample, encoding="utf-8")
    docs_log.write_text(sample, encoding="utf-8")

    assert main(["--dry-run", "minor", "--date", "2026-12-30", "--repo-root", str(tmp_path)]) == 0
    assert root_log.read_text(encoding="utf-8") == sample
    assert docs_log.read_text(encoding="utf-8") == sample

    assert main(["minor", "--date", "2026-12-30", "--repo-root", str(tmp_path)]) == 0
    expected = (
        "# Changelog\n\n## Unreleased\n\n## 0.14.0 (2026-12-30)\n\n"
        "### Added\n\n- Added a feature.\n\n## 0.13.0\n\n- Previous release.\n"
    )
    assert root_log.read_text(encoding="utf-8") == expected
    assert docs_log.read_text(encoding="utf-8") == expected
    assert capsys.readouterr().err == ""


def test_bump_workspace_version_skips_changelogs_on_prerelease_and_warns_when_empty(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Verify pre-releases keep '## Unreleased' open and empty sections emit a warning without stamping."""
    _seed_workspace(tmp_path, "0.13.0")
    root_log = tmp_path / "CHANGELOG.md"
    populated = "# Changelog\n\n## Unreleased\n\n### Fixed\n\n- Fixed a bug.\n\n## 0.13.0\n"
    root_log.write_text(populated, encoding="utf-8")

    assert main(["--version", "0.14.0-alpha.1", "--date", "2026-12-30", "--repo-root", str(tmp_path)]) == 0
    assert root_log.read_text(encoding="utf-8") == populated

    empty_log = "# Changelog\n\n## Unreleased\n\n## 0.13.0\n"
    root_log.write_text(empty_log, encoding="utf-8")
    assert main(["finalize", "--date", "2026-12-30", "--repo-root", str(tmp_path)]) == 0
    assert root_log.read_text(encoding="utf-8") == empty_log
    assert "skipped stamping" in capsys.readouterr().err


def test_bump_workspace_version_rejects_duplicate_unreleased_and_bad_date(tmp_path: Path) -> None:
    """Verify duplicate '## Unreleased' headings and malformed dates abort before writing files."""
    _seed_workspace(tmp_path, "0.13.0")
    root_log = tmp_path / "CHANGELOG.md"
    root_log.write_text("# Changelog\n\n## Unreleased\n\n- A.\n\n## Unreleased\n\n- B.\n", encoding="utf-8")

    with pytest.raises(ValueError, match="at most 1"):
        bump_workspace_version(tmp_path, action="patch", release_date="2026-12-30")
    assert read_current_version(tmp_path) == "0.13.0"

    root_log.write_text("# Changelog\n\n## Unreleased\n\n- A.\n", encoding="utf-8")
    with pytest.raises(ValueError, match="YYYY-MM-DD"):
        bump_workspace_version(tmp_path, action="patch", release_date="12/30/2026")
    assert read_current_version(tmp_path) == "0.13.0"
