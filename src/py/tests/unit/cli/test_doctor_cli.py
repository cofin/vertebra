"""Unit tests for ``FrontendDoctor`` and ``vtb doctor`` CLI command."""

from __future__ import annotations

from pathlib import Path

import pytest
from click.testing import CliRunner

from vertebra.cli import cli
from vertebra.cli.doctor import FrontendDoctor
from vertebra.utils.serializers import decode_json, encode_json


@pytest.fixture
def runner() -> CliRunner:
    """Return a Click CLI test runner."""
    return CliRunner()


def test_doctor_clean_project_passes_with_json(runner: CliRunner, tmp_path: Path) -> None:
    """Verify ``vtb doctor --json`` reports ok=True and exits 0 on a clean project."""
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "clean-app"\n', encoding="utf-8")

    res = runner.invoke(cli, ["doctor", "--project-dir", str(tmp_path), "--json"])
    assert res.exit_code == 0, res.output
    payload = decode_json(res.output.encode("utf-8"))
    assert payload["ok"] is True
    assert payload["error_count"] == 0
    assert payload["warning_count"] == 0
    assert payload["issues"] == []


def test_doctor_tauri_target_checks_valid_and_invalid(runner: CliRunner, tmp_path: Path) -> None:
    """Verify ``FrontendDoctor`` validates Tauri config and exits non-zero on invalid devUrl."""
    tauri_dir = tmp_path / "src-tauri"
    tauri_dir.mkdir()
    (tmp_path / "pyproject.toml").write_text(
        '[project]\nname = "desktop"\n\n[tool.vertebra.tauri]\nfrontend_dist = "native-dist"\n',
        encoding="utf-8",
    )
    (tauri_dir / "tauri.conf.json").write_text(
        encode_json({"build": {"frontendDist": "../native-dist", "devUrl": "http://0.0.0.0:5173"}}),
        encoding="utf-8",
    )

    bad = runner.invoke(cli, ["doctor", "--project-dir", str(tmp_path), "--json"])
    assert bad.exit_code == 1
    bad_payload = decode_json(bad.output.encode("utf-8"))
    assert bad_payload["ok"] is False
    assert any(item["check"] == "tauri_target" and item["severity"] == "error" for item in bad_payload["issues"])

    (tauri_dir / "tauri.conf.json").write_text(
        encode_json({"build": {"frontendDist": "../native-dist", "devUrl": "http://127.0.0.1:5173"}}),
        encoding="utf-8",
    )
    good = runner.invoke(cli, ["doctor", "--project-dir", str(tmp_path), "--json"])
    assert good.exit_code == 0, good.output
    good_payload = decode_json(good.output.encode("utf-8"))
    assert good_payload["ok"] is True


def test_doctor_lockfile_runtime_alignment(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify multiple lockfiles warn and missing primary runtime errors."""
    (tmp_path / "bun.lock").write_text("", encoding="utf-8")
    (tmp_path / "package-lock.json").write_text("{}", encoding="utf-8")
    monkeypatch.setattr("vertebra.cli.doctor.shutil.which", lambda _name: None)

    report = FrontendDoctor(tmp_path).run()
    checks = [(item.check, item.severity) for item in report.issues]
    assert ("lockfile_runtime_alignment", "warning") in checks
    assert ("lockfile_runtime_alignment", "error") in checks
    assert report.ok is False


def test_doctor_manifest_protected_metadata_ssr_and_codegen_checks(
    runner: CliRunner,
    tmp_path: Path,
) -> None:
    """Verify manifest, protected metadata, SSR bundle, and codegen freshness diagnostics."""
    (tmp_path / "pyproject.toml").write_text(
        (
            '[project]\nname = "diag"\n\n'
            "[tool.vertebra]\n"
            'outdir = "dist"\n'
            "codegen = true\n"
            'codegen_output = ".vertebra/generated"\n\n'
            "[tool.vertebra.ssr]\n"
            'bundle_path = "dist/ssr/entry.js"\n'
        ),
        encoding="utf-8",
    )
    (tmp_path / "dist").mkdir()
    public_dir = tmp_path / "public"
    public_dir.mkdir()
    (public_dir / ".litestar.json").write_text("{}", encoding="utf-8")
    (public_dir / "tauri.conf.json").write_text("{}", encoding="utf-8")

    res = runner.invoke(cli, ["doctor", "--project-dir", str(tmp_path), "--json"])
    assert res.exit_code == 1
    payload = decode_json(res.output.encode("utf-8"))
    by_check = {item["check"]: item["severity"] for item in payload["issues"]}
    assert by_check["manifest_presence"] == "warning"
    assert by_check["protected_metadata_exposure"] == "warning"
    assert by_check["ssr_config"] == "error"
    assert by_check["codegen_output_freshness"] == "warning"

    (tmp_path / "dist" / "manifest.json").write_text("{}", encoding="utf-8")
    ssr_dir = tmp_path / "dist" / "ssr"
    ssr_dir.mkdir()
    (ssr_dir / "entry.js").write_text("export default () => '';", encoding="utf-8")
    gen_dir = tmp_path / ".vertebra" / "generated"
    gen_dir.mkdir(parents=True)
    (gen_dir / "routes.ts").write_text("export const routes = {};", encoding="utf-8")
    (public_dir / ".litestar.json").unlink()
    (public_dir / "tauri.conf.json").unlink()

    clean = runner.invoke(cli, ["doctor", "--project-dir", str(tmp_path)])
    assert clean.exit_code == 0, clean.output


def test_doctor_out_of_tree_tauri_public_dir_reports_diagnostic_without_crashing(
    runner: CliRunner,
    tmp_path: Path,
) -> None:
    """Verify an out-of-tree [tool.vertebra.tauri].public_dir reports a warning instead of raising ValueError."""
    outside_public = tmp_path / "outside-public"
    outside_public.mkdir()
    (outside_public / ".litestar.json").write_text("{}", encoding="utf-8")

    project_dir = tmp_path / "app"
    project_dir.mkdir()
    tauri_dir = project_dir / "src-tauri"
    tauri_dir.mkdir()
    (tauri_dir / "tauri.conf.json").write_text(
        encode_json({"build": {"frontendDist": "../native-dist", "devUrl": "http://127.0.0.1:5173"}}),
        encoding="utf-8",
    )
    (project_dir / "pyproject.toml").write_text(
        (
            '[project]\nname = "out-of-tree-tauri"\n\n'
            "[tool.vertebra.tauri]\n"
            'frontend_dist = "native-dist"\n'
            'public_dir = "../outside-public"\n'
        ),
        encoding="utf-8",
    )

    res = runner.invoke(cli, ["doctor", "--project-dir", str(project_dir), "--json"])
    assert res.exit_code == 1
    payload = decode_json(res.output.encode("utf-8"))
    assert any(
        item["check"] == "protected_metadata_exposure"
        and item["severity"] == "warning"
        and "outside the project root" in item["message"]
        for item in payload["issues"]
    )
