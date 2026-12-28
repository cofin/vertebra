"""Unit tests for ``FrontendDoctor`` and ``vtb doctor`` CLI command."""

import sys
import types
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from vertebra import Vertebra
from vertebra.agent import AgentPlugin, AgentPluginConfig, MCPServer
from vertebra.agent.bots import SlackBotAdapter, SlackBotConfig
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
        and "must not escape the project" in item["message"]
        for item in payload["issues"]
    )


def test_doctor_scans_frontend_root_lockfiles_and_public_while_anchoring_outdir(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``FrontendDoctor`` scans ``frontend_root`` for lockfiles and ``public/`` while keeping ``outdir`` at project root."""
    frontend_dir = tmp_path / "frontend"
    frontend_public = frontend_dir / "public"
    frontend_public.mkdir(parents=True)
    (frontend_dir / "bun.lock").write_text("", encoding="utf-8")
    (frontend_dir / "package-lock.json").write_text("{}", encoding="utf-8")
    (frontend_public / ".litestar.json").write_text("{}", encoding="utf-8")
    (frontend_public / "tauri.conf.json").write_text("{}", encoding="utf-8")

    (tmp_path / "pyproject.toml").write_text(
        '[project]\nname = "fe-doctor"\n\n[tool.vertebra]\nfrontend_root = "frontend"\noutdir = "dist"\n',
        encoding="utf-8",
    )
    (tmp_path / "dist").mkdir()
    monkeypatch.setattr("vertebra.cli.doctor.shutil.which", lambda _name: None)

    report = FrontendDoctor(tmp_path).run()
    checks = [(item.check, item.severity) for item in report.issues]
    assert ("lockfile_runtime_alignment", "warning") in checks
    assert ("lockfile_runtime_alignment", "error") in checks
    assert ("manifest_presence", "warning") in checks

    exposure_messages = [item.message for item in report.issues if item.check == "protected_metadata_exposure"]
    assert len(exposure_messages) == 2
    assert any("frontend/public/.litestar.json" in message for message in exposure_messages)
    assert any("frontend/public/tauri.conf.json" in message for message in exposure_messages)

    (tmp_path / "dist" / "manifest.json").write_text("{}", encoding="utf-8")
    after_manifest = FrontendDoctor(tmp_path).run()
    assert all(item.check != "manifest_presence" for item in after_manifest.issues)


def test_doctor_deduplicates_public_dir_when_frontend_root_is_dot(tmp_path: Path) -> None:
    """Verify ``public/`` metadata exposure is reported once per file when ``frontend_root`` is ``"."``."""
    (tmp_path / "pyproject.toml").write_text(
        '[project]\nname = "dot-root"\n\n[tool.vertebra]\nfrontend_root = "."\n',
        encoding="utf-8",
    )
    public_dir = tmp_path / "public"
    public_dir.mkdir()
    (public_dir / ".litestar.json").write_text("{}", encoding="utf-8")

    report = FrontendDoctor(tmp_path).run()
    exposure_issues = [item for item in report.issues if item.check == "protected_metadata_exposure"]
    assert len(exposure_issues) == 1
    assert "public/.litestar.json" in exposure_issues[0].message


@pytest.mark.parametrize(
    ("frontend_root_value", "create_symlink"),
    [
        ("frontend", True),
        ("../outside", False),
    ],
    ids=["symlink_frontend_root", "escaping_frontend_root"],
)
def test_doctor_invalid_frontend_root_in_tauri_project_reports_single_build_config_error(
    runner: CliRunner,
    tmp_path: Path,
    frontend_root_value: str,
    create_symlink: bool,
) -> None:
    """Verify invalid or symlinked ``frontend_root`` in a Tauri project reports one ``build_config`` error without duplicate ``tauri_target`` errors."""
    project_dir = tmp_path / "app"
    tauri_dir = project_dir / "src-tauri"
    tauri_dir.mkdir(parents=True)
    if create_symlink:
        real_frontend = tmp_path / "external-frontend"
        real_frontend.mkdir()
        (project_dir / "frontend").symlink_to(real_frontend)

    (tauri_dir / "tauri.conf.json").write_text(
        encode_json({"build": {"frontendDist": "../native-dist", "devUrl": "http://127.0.0.1:5173"}}),
        encoding="utf-8",
    )
    (project_dir / "pyproject.toml").write_text(
        (
            '[project]\nname = "tauri-bad-fe"\n\n'
            "[tool.vertebra]\n"
            f'frontend_root = "{frontend_root_value}"\n\n'
            "[tool.vertebra.tauri]\n"
            'frontend_dist = "native-dist"\n'
        ),
        encoding="utf-8",
    )

    res = runner.invoke(cli, ["doctor", "--project-dir", str(project_dir), "--json"])
    assert res.exit_code == 1
    payload = decode_json(res.output.encode("utf-8"))
    assert payload["ok"] is False
    build_config_errors = [
        item for item in payload["issues"] if item["check"] == "build_config" and item["severity"] == "error"
    ]
    tauri_errors = [
        item for item in payload["issues"] if item["check"] == "tauri_target" and item["severity"] == "error"
    ]
    assert len(build_config_errors) == 1
    assert tauri_errors == []


def _write_polyglot_tauri_doctor_project(project_dir: Path, public_dir: str) -> None:
    (project_dir / "src" / "js").mkdir(parents=True)
    (project_dir / "src-tauri").mkdir()
    (project_dir / "src-tauri" / "tauri.conf.json").write_text(
        encode_json({"build": {"frontendDist": "../native-dist", "devUrl": "http://127.0.0.1:5173"}}),
        encoding="utf-8",
    )
    (project_dir / "pyproject.toml").write_text(
        (
            '[project]\nname = "polyglot-tauri"\n\n'
            "[tool.vertebra]\n"
            'frontend_root = "src/js"\n\n'
            "[tool.vertebra.tauri]\n"
            'frontend_dist = "native-dist"\n'
            f'public_dir = "{public_dir}"\n'
        ),
        encoding="utf-8",
    )


def test_doctor_scans_tauri_public_dir_relative_to_frontend_root(tmp_path: Path) -> None:
    """Verify the Tauri ``public_dir`` scan resolves under ``frontend_root`` like the export does."""
    _write_polyglot_tauri_doctor_project(tmp_path, "public-desktop")
    desktop_public = tmp_path / "src" / "js" / "public-desktop"
    desktop_public.mkdir()
    (desktop_public / ".litestar.json").write_text("{}", encoding="utf-8")

    report = FrontendDoctor(tmp_path).run()

    assert any(
        item.check == "protected_metadata_exposure"
        and item.severity == "warning"
        and "src/js/public-desktop/.litestar.json" in item.message
        for item in report.issues
    )


def test_doctor_warns_and_skips_rejected_tauri_public_dir(tmp_path: Path) -> None:
    """Verify a Tauri ``public_dir`` that overlaps frontend sources is reported and not scanned."""
    _write_polyglot_tauri_doctor_project(tmp_path, "src")
    frontend_src = tmp_path / "src" / "js" / "src"
    frontend_src.mkdir()
    (frontend_src / ".litestar.json").write_text("{}", encoding="utf-8")

    report = FrontendDoctor(tmp_path).run()

    exposure = [item for item in report.issues if item.check == "protected_metadata_exposure"]
    assert any(
        item.severity == "warning" and "'src'" in item.message and "dedicated directory" in item.message
        for item in exposure
    )
    assert all("src/js/src/.litestar.json" not in item.message for item in report.issues)


def test_doctor_without_app_never_imports_user_code(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb doctor`` runs only static frontend checks unless ``--app`` is explicitly supplied."""
    (tmp_path / "pyproject.toml").write_text(
        '[project]\nname = "static-only"\n\n[tool.vertebra]\napp = "exploding_doctor_app:app"\n',
        encoding="utf-8",
    )
    (tmp_path / "exploding_doctor_app.py").write_text(
        "raise RuntimeError('should not be imported without --app')\n",
        encoding="utf-8",
    )
    monkeypatch.chdir(tmp_path)

    res = runner.invoke(cli, ["doctor", "--project-dir", str(tmp_path), "--json"])
    assert res.exit_code == 0, res.output
    payload = decode_json(res.output.encode("utf-8"))
    assert payload["ok"] is True
    assert "exploding_doctor_app" not in sys.modules


def test_doctor_with_app_checks_mcp_and_bots_and_enforces_strict(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb doctor --app`` audits MCP readiness and chat bots and fails warnings under ``--strict``."""
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "agent-doctor"\n', encoding="utf-8")

    mcp_server = MCPServer("inventory")

    @mcp_server.tool()
    def check_stock(sku: str) -> dict[str, Any]:
        """Look up stock."""
        return {"sku": sku, "available": 3}

    app = Vertebra(
        plugins=[
            AgentPlugin(
                AgentPluginConfig(
                    mcp=mcp_server,
                    bots=(
                        SlackBotAdapter(
                            SlackBotConfig(
                                signing_secret="test-signing-secret",
                                bot_token="xoxb-test-token",
                            )
                        ),
                    ),
                )
            )
        ]
    )
    mod = types.ModuleType("_doctor_agent_probe_mod")
    mod.__dict__["app"] = app
    monkeypatch.setitem(sys.modules, "_doctor_agent_probe_mod", mod)

    res = runner.invoke(
        cli,
        ["doctor", "--project-dir", str(tmp_path), "--app", "_doctor_agent_probe_mod:app", "--json"],
    )
    assert res.exit_code == 0, res.output
    payload = decode_json(res.output.encode("utf-8"))
    assert payload["ok"] is True
    assert payload["error_count"] == 0

    (tmp_path / "dist").mkdir()
    warn_ok = runner.invoke(
        cli,
        ["doctor", "--project-dir", str(tmp_path), "--app", "_doctor_agent_probe_mod:app", "--json"],
    )
    assert warn_ok.exit_code == 0, warn_ok.output
    warn_payload = decode_json(warn_ok.output.encode("utf-8"))
    assert warn_payload["warning_count"] >= 1
    assert any("vtb build" in item["fix_hint"] for item in warn_payload["issues"])

    strict_fail = runner.invoke(
        cli,
        ["doctor", "--project-dir", str(tmp_path), "--app", "_doctor_agent_probe_mod:app", "--strict", "--json"],
    )
    assert strict_fail.exit_code == 1
    strict_payload = decode_json(strict_fail.output.encode("utf-8"))
    assert strict_payload["ok"] is False


def test_doctor_checks_configured_tauri_conf_path_scheme_host_and_port(tmp_path: Path) -> None:
    """FrontendDoctor validates custom conf_path, scheme, host (including localhost), and port."""
    desktop_dir = tmp_path / "desktop"
    desktop_dir.mkdir()
    conf_file = desktop_dir / "app-tauri.conf.json"
    (tmp_path / "pyproject.toml").write_text(
        (
            '[project]\nname = "custom-tauri"\n\n'
            "[tool.vertebra.tauri]\n"
            'conf_path = "desktop/app-tauri.conf.json"\n'
            'frontend_dist = "desktop-dist"\n'
            'dev_scheme = "https"\n'
            'dev_host = "127.0.0.1"\n'
            "dev_port = 8443\n"
        ),
        encoding="utf-8",
    )
    conf_file.write_text(
        encode_json({"build": {"frontendDist": "../desktop-dist", "devUrl": "https://localhost:8443"}}),
        encoding="utf-8",
    )
    good = FrontendDoctor(tmp_path).run()
    assert good.ok is True
    assert good.issues == ()

    conf_file.write_text(
        encode_json({"build": {"frontendDist": "../desktop-dist", "devUrl": "http://127.0.0.1:5173"}}),
        encoding="utf-8",
    )
    public_dir = tmp_path / "public"
    public_dir.mkdir()
    (public_dir / "app-tauri.conf.json").write_text("{}", encoding="utf-8")

    bad = FrontendDoctor(tmp_path).run()
    assert bad.ok is False
    tauri_issues = [item for item in bad.issues if item.check == "tauri_target"]
    assert len(tauri_issues) == 1
    assert "desktop/app-tauri.conf.json" in tauri_issues[0].fix_hint
    assert "https://127.0.0.1:8443" in tauri_issues[0].fix_hint
    assert any(
        item.check == "protected_metadata_exposure" and "app-tauri.conf.json" in item.message for item in bad.issues
    )


def test_doctor_lockfile_alignment_searches_hoisted_workspace_root(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FrontendDoctor detects hoisted workspace lockfiles and flags nested + root lockfile conflicts."""
    root = tmp_path / "workspace"
    app_dir = root / "apps" / "api"
    app_dir.mkdir(parents=True)
    (root / "pnpm-workspace.yaml").write_text("packages:\n  - apps/*\n", encoding="utf-8")
    (root / "pnpm-lock.yaml").write_text("", encoding="utf-8")
    monkeypatch.setattr("vertebra.cli.doctor.shutil.which", lambda _name: None)

    report = FrontendDoctor(app_dir).run()
    checks = [(item.check, item.severity) for item in report.issues]
    assert ("lockfile_runtime_alignment", "error") in checks
    assert any("pnpm" in item.message for item in report.issues if item.check == "lockfile_runtime_alignment")

    (app_dir / "bun.lock").write_text("", encoding="utf-8")
    conflict = FrontendDoctor(app_dir).run()
    conflict_checks = [(item.check, item.severity) for item in conflict.issues]
    assert ("lockfile_runtime_alignment", "warning") in conflict_checks
    assert ("lockfile_runtime_alignment", "error") in conflict_checks
