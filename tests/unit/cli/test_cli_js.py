"""Tests for the js CLI command group."""

import tomllib
from pathlib import Path
from types import SimpleNamespace

import pytest
from click.testing import CliRunner

from vertebra.build.tauri import TauriConfig, TauriTargetPlan
from vertebra.build.testrunner import JsTestSuiteOutcome
from vertebra.build.typecheck import TypecheckConfig, TypecheckResult
from vertebra.cli import cli
from vertebra.cli.js import _parse_package_name, js


@pytest.fixture
def runner() -> CliRunner:
    """Return a Click CLI test runner."""
    return CliRunner()


def test_js_group_exists(runner: CliRunner) -> None:
    """Verify the JS command group is registered."""
    result = runner.invoke(cli, ["js", "--help"])
    assert result.exit_code == 0, result.output


@pytest.mark.parametrize(
    "subcmd",
    ["add", "remove", "list", "install", "generate-types", "typecheck", "test", "exec"],
    ids=["add", "remove", "list", "install", "generate-types", "typecheck", "test", "exec"],
)
def test_js_group_has_expected_subcommands(runner: CliRunner, subcmd: str) -> None:
    """Verify the JS group has all expected frontend subcommands."""
    result = runner.invoke(cli, ["js", "--help"])
    assert result.exit_code == 0, result.output
    assert subcmd in result.output, f"Expected subcommand {subcmd!r} in js --help"


def test_js_build_subcommand_removed(runner: CliRunner) -> None:
    """Verify ``vtb js build`` is no longer a registered subcommand of ``vtb js``."""
    assert "build" not in js.commands
    result = runner.invoke(cli, ["js", "build", "--help"])
    assert result.exit_code != 0


def test_js_group_add_help(runner: CliRunner) -> None:
    """Verify ``js add --help`` displays usage."""
    result = runner.invoke(cli, ["js", "add", "--help"])
    assert result.exit_code == 0, result.output
    assert "--dev" in result.output or "-D" in result.output


def test_js_group_remove_help(runner: CliRunner) -> None:
    """Verify ``js remove --help`` displays usage."""
    result = runner.invoke(cli, ["js", "remove", "--help"])
    assert result.exit_code == 0, result.output


@pytest.mark.parametrize(
    ("spec", "expected"),
    [
        ("react", "react"),
        ("react@18", "react"),
        ("react@18.2.0", "react"),
        ("@types/react", "@types/react"),
        ("@types/react@18", "@types/react"),
    ],
)
def test_parse_package_name(spec: str, expected: str) -> None:
    """Verify package name parsing across unscoped and scoped package specs."""
    assert _parse_package_name(spec) == expected


def test_js_add_creates_dependency(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``js add`` defaults to ``[tool.vertebra.js]`` when neither namespace exists."""
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text("[project]\nname = 'test'\n", encoding="utf-8")

    monkeypatch.chdir(tmp_path)
    result = runner.invoke(cli, ["js", "add", "react@18"])
    assert result.exit_code == 0, result.output or ""
    data = tomllib.loads(pyproject.read_text(encoding="utf-8"))
    js_deps = data.get("tool", {}).get("vertebra", {}).get("js", {}).get("dependencies", [])
    assert "react@18" in js_deps


def test_js_remove_removes_dependency(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``js remove`` removes the dependency from pyproject.toml."""
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text(
        '[project]\nname = "test"\n\n[tool.vtb.js]\ndependencies = ["react@18"]\n',
        encoding="utf-8",
    )

    monkeypatch.chdir(tmp_path)
    result = runner.invoke(cli, ["js", "remove", "react"])
    assert result.exit_code == 0, result.output or ""
    data = tomllib.loads(pyproject.read_text(encoding="utf-8"))
    js_deps = data.get("tool", {}).get("vtb", {}).get("js", {}).get("dependencies", [])
    assert "react@18" not in js_deps


def test_js_install_syncs_wheel_client_without_npm_deps(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb js install`` writes .vertebra/import_map.json and .vertebra/client without NPM."""
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text('[project]\nname = "zero-npm-app"\n', encoding="utf-8")

    monkeypatch.chdir(tmp_path)
    result = runner.invoke(cli, ["js", "install"])
    assert result.exit_code == 0, result.output or ""
    assert (tmp_path / ".vertebra" / "import_map.json").is_file()
    assert (tmp_path / ".vertebra" / "client" / "index.js").is_file()
    assert (tmp_path / ".vertebra" / "client" / "index.d.ts").is_file()
    assert (tmp_path / ".vertebra" / "client" / "package.json").is_file()


def test_js_generate_types_respects_pyproject_targets_and_cli_override(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb js generate-types`` emits Valibot and other targets from pyproject.toml or --target."""
    (tmp_path / "cli_codegen_app.py").write_text(
        (
            "import msgspec\n"
            "from vertebra.framework.app import Vertebra\n\n"
            "class Book(msgspec.Struct):\n"
            "    id: int\n"
            "    title: str\n\n"
            "app = Vertebra()\n\n"
            '@app.get("/books/{book_id}")\n'
            "def get_book(book_id: int, include_meta: bool = False) -> Book:\n"
            '    return Book(id=book_id, title="Dune")\n'
        ),
        encoding="utf-8",
    )
    (tmp_path / "pyproject.toml").write_text(
        (
            '[project]\nname = "cli-codegen"\n\n'
            "[tool.vertebra]\n"
            'app = "cli_codegen_app:app"\n'
            'codegen_targets = ["valibot"]\n'
        ),
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.chdir(tmp_path)

    default_out = tmp_path / "out-config"
    res = runner.invoke(cli, ["js", "generate-types", "--output", str(default_out)])
    assert res.exit_code == 0, res.output
    assert (default_out / "schemas.valibot.ts").is_file()
    assert not (default_out / "schemas.zod.ts").exists()
    valibot_src = (default_out / "schemas.valibot.ts").read_text(encoding="utf-8")
    assert "include_meta: v.optional(v.boolean(), false)" in valibot_src

    override_out = tmp_path / "out-override"
    res_override = runner.invoke(
        cli,
        ["js", "generate-types", "-o", str(override_out), "--target", "zod", "-t", "valibot", "-t", "openapi"],
    )
    assert res_override.exit_code == 0, res_override.output
    assert (override_out / "schemas.zod.ts").is_file()
    assert (override_out / "schemas.valibot.ts").is_file()
    assert (override_out / "openapi.json").is_file()
    assert not (override_out / "service.proto").exists()

    res_bad = runner.invoke(cli, ["js", "generate-types", "--target", "invalid"])
    assert res_bad.exit_code != 0


def test_js_add_preserves_existing_vtb_and_vertebra_namespaces(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``js add`` preserves ``[tool.vtb.js]`` when ``[tool.vtb]`` exists and keeps extra keys."""
    vtb_dir = tmp_path / "vtb_proj"
    vtb_dir.mkdir()
    vtb_pyproject = vtb_dir / "pyproject.toml"
    vtb_pyproject.write_text('[project]\nname = "vtb"\n\n[tool.vtb]\nentry = "src/app.ts"\n', encoding="utf-8")
    monkeypatch.chdir(vtb_dir)
    res_vtb = runner.invoke(cli, ["js", "add", "zod@3"])
    assert res_vtb.exit_code == 0, res_vtb.output
    parsed_vtb = tomllib.loads(vtb_pyproject.read_text(encoding="utf-8"))
    assert parsed_vtb["tool"]["vtb"]["js"]["dependencies"] == ["zod@3"]
    assert "vertebra" not in parsed_vtb["tool"]

    v_dir = tmp_path / "vertebra_proj"
    v_dir.mkdir()
    v_pyproject = v_dir / "pyproject.toml"
    v_pyproject.write_text(
        '[project]\nname = "v"\n\n[tool.vertebra.js]\ntsconfig = "tsconfig.app.json"\ndependencies = ["react@18"]\n',
        encoding="utf-8",
    )
    monkeypatch.chdir(v_dir)
    res_v = runner.invoke(cli, ["js", "add", "--dev", "vitest@2"])
    assert res_v.exit_code == 0, res_v.output
    parsed_v = tomllib.loads(v_pyproject.read_text(encoding="utf-8"))
    assert parsed_v["tool"]["vertebra"]["js"]["dependencies"] == ["react@18"]
    assert parsed_v["tool"]["vertebra"]["js"]["dev-dependencies"] == ["vitest@2"]
    assert parsed_v["tool"]["vertebra"]["js"]["tsconfig"] == "tsconfig.app.json"


def test_js_install_forwards_flags_to_npm_installer(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb js install`` forwards frozen, offline, registry, no-dev, and lockfile flags."""
    captured: dict[str, object] = {}

    def fake_install(
        project_dir: Path,
        *,
        frozen: bool = False,
        offline: bool = False,
        registry_url: str | None = None,
        include_dev: bool = True,
        lockfile_path: Path | None = None,
    ) -> object:
        captured["project_dir"] = project_dir
        captured["frozen"] = frozen
        captured["offline"] = offline
        captured["registry_url"] = registry_url
        captured["include_dev"] = include_dev
        captured["lockfile_path"] = lockfile_path
        return SimpleNamespace(
            packages=["pkg"],
            from_cache_count=1,
            downloaded_count=0,
            duration_ms=12,
            lockfile_path=str(lockfile_path or project_dir / "vertebra-js.lock"),
        )

    monkeypatch.setattr("vertebra.cli.js.install_js_dependencies", fake_install)
    monkeypatch.chdir(tmp_path)
    lock_file = tmp_path / "custom.lock"
    res = runner.invoke(
        cli,
        [
            "js",
            "install",
            "--frozen",
            "--offline",
            "--registry",
            "https://registry.example.test",
            "--no-dev",
            "--lockfile",
            str(lock_file),
        ],
    )
    assert res.exit_code == 0, res.output
    assert captured == {
        "project_dir": tmp_path,
        "frozen": True,
        "offline": True,
        "registry_url": "https://registry.example.test",
        "include_dev": False,
        "lockfile_path": lock_file,
    }


@pytest.mark.parametrize(
    ("args", "expected_message"),
    [
        (
            ["--target", "tauri", "--asset-base-url", "/cdn/"],
            "--asset-base-url cannot be overridden with --target tauri",
        ),
        (
            ["--target", "frontend", "--entry", "src/main.ts"],
            "--entry, --api-base-url, and --asset-base-url require --target static or --target tauri",
        ),
        (
            ["--api-base-url", "https://api.example.com"],
            "--entry, --api-base-url, and --asset-base-url require --target static or --target tauri",
        ),
        (
            ["--target", "static", "--standalone"],
            "--target static and --target tauri cannot be combined with --standalone, --onefile, --tauri-sidecar, --archive, or --prefetch",
        ),
        (
            ["--target", "tauri", "--onefile"],
            "--target static and --target tauri cannot be combined with --standalone, --onefile, --tauri-sidecar, --archive, or --prefetch",
        ),
        (
            ["--target", "static", "--standalone", "--onefile", "--tauri-sidecar"],
            "--target static and --target tauri cannot be combined with --standalone, --onefile, --tauri-sidecar, --archive, or --prefetch",
        ),
        (
            ["--target", "tauri", "--archive", "out.tar.gz"],
            "--target static and --target tauri cannot be combined with --standalone, --onefile, --tauri-sidecar, --archive, or --prefetch",
        ),
    ],
    ids=[
        "tauri_asset_base_url",
        "frontend_entry",
        "default_target_api_base_url",
        "static_standalone",
        "tauri_onefile",
        "static_tauri_sidecar",
        "tauri_archive",
    ],
)
def test_build_spa_target_validation(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    args: list[str],
    expected_message: str,
) -> None:
    """Verify ``vtb build`` validates SPA target and packaging flag combinations."""
    monkeypatch.chdir(tmp_path)
    res = runner.invoke(cli, ["build", *args])
    assert res.exit_code != 0
    normalized_output = " ".join(res.output.split())
    assert expected_message in normalized_output


def test_build_tauri_target_delegates_to_export_tauri_spa(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb build --target tauri`` delegates to export_tauri_spa."""
    monkeypatch.chdir(tmp_path)
    captured: dict[str, object] = {}

    def fake_export(
        project_dir: Path,
        *,
        tauri_config: TauriConfig | None = None,
        entry: str | None = None,
        api_base_url: str | None = None,
    ) -> TauriTargetPlan:
        captured["project_dir"] = project_dir
        captured["tauri_config"] = tauri_config
        captured["entry"] = entry
        captured["api_base_url"] = api_base_url
        return TauriTargetPlan(
            conf_path=project_dir / "src-tauri" / "tauri.conf.json",
            frontend_dist=project_dir / "native-dist",
        )

    monkeypatch.setattr("vertebra.cli.build.export_tauri_spa", fake_export)
    res = runner.invoke(
        cli,
        ["build", "--target", "tauri", "--entry", "src/main.ts", "--api-base-url", "https://api.example.com"],
    )
    assert res.exit_code == 0, res.output
    assert captured["project_dir"] == tmp_path
    assert isinstance(captured["tauri_config"], TauriConfig)
    assert captured["entry"] == "src/main.ts"
    assert captured["api_base_url"] == "https://api.example.com"


def test_build_static_target_delegates_to_build_static(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb build --target static`` delegates to BuildOrchestrator.build_static."""
    monkeypatch.chdir(tmp_path)
    captured: dict[str, object] = {}

    class FakeOrchestrator:
        def __init__(self, project_dir: Path) -> None:
            captured["project_dir"] = project_dir

        def build_static(
            self,
            *,
            entry: str | None = None,
            api_base_url: str | None = None,
            asset_base_url: str | None = None,
        ) -> Path:
            captured["entry"] = entry
            captured["api_base_url"] = api_base_url
            captured["asset_base_url"] = asset_base_url
            return tmp_path / "dist"

    monkeypatch.setattr("vertebra.cli.build.BuildOrchestrator", FakeOrchestrator)
    res = runner.invoke(
        cli,
        [
            "build",
            "--target",
            "static",
            "--entry",
            "src/app.ts",
            "--api-base-url",
            "https://api.example.com",
            "--asset-base-url",
            "/assets/",
        ],
    )
    assert res.exit_code == 0, res.output
    assert captured == {
        "project_dir": tmp_path,
        "entry": "src/app.ts",
        "api_base_url": "https://api.example.com",
        "asset_base_url": "/assets/",
    }


def test_js_typecheck_command_streams_output_and_exit_code(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb js typecheck`` forwards flags, streams output, and propagates exit codes."""
    captured: list[TypecheckConfig] = []

    def fake_run_typecheck(project_dir: Path, config: TypecheckConfig | None = None) -> TypecheckResult:
        assert config is not None
        captured.append(config)
        return TypecheckResult(
            exit_code=0 if not config.extra_args else 2,
            stdout="src/app.ts(1,1): ok\n",
            stderr="warn: check\n" if config.extra_args else "",
            binary="/usr/local/bin/tsgo",
            tsconfig=str(project_dir / (config.tsconfig or "tsconfig.json")),
            duration_ms=42.0,
        )

    monkeypatch.setattr("vertebra.cli.js.run_typecheck", fake_run_typecheck)
    monkeypatch.chdir(tmp_path)

    ok_res = runner.invoke(
        cli,
        [
            "js",
            "typecheck",
            "-p",
            "tsconfig.app.json",
            "--tsgo-bin",
            "/bin/tsgo",
            "--tsgo-version",
            "7.0.0",
            "--offline",
        ],
    )
    assert ok_res.exit_code == 0, ok_res.output
    assert "src/app.ts(1,1): ok" in ok_res.output
    assert captured[0].tsconfig == "tsconfig.app.json"
    assert captured[0].tsgo_bin == "/bin/tsgo"
    assert captured[0].tsgo_version == "7.0.0"
    assert captured[0].offline is True

    fail_res = runner.invoke(cli, ["js", "typecheck", "--pretty", "false"])
    assert fail_res.exit_code == 2
    assert captured[1].extra_args == ("--pretty", "false")


def test_js_test_command_pass_and_fail(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb js test`` delegates options to run_js_test_suite and exits 0/1 accordingly."""
    calls: list[dict[str, object]] = []

    def fake_run_suite(
        project_dir: Path,
        *,
        paths: tuple[Path, ...] = (),
        runner: str = "auto",
        filter_pattern: str | None = None,
        timeout_ms: int = 5000,
        bail: bool = False,
    ) -> JsTestSuiteOutcome:
        calls.append(
            {
                "project_dir": project_dir,
                "paths": paths,
                "runner": runner,
                "filter_pattern": filter_pattern,
                "timeout_ms": timeout_ms,
                "bail": bail,
            }
        )
        if filter_pattern == "fail":
            fake_report = SimpleNamespace(
                files=[
                    SimpleNamespace(
                        file="app.test.ts",
                        file_error=None,
                        cases=[
                            SimpleNamespace(
                                suite="math",
                                name="fails",
                                passed=False,
                                skipped=False,
                                duration_ms=1.5,
                                error="expected 1 to be 2",
                            )
                        ],
                    )
                ]
            )
            return JsTestSuiteOutcome(
                runner="native",
                files=("app.test.ts",),
                ok=False,
                exit_code=1,
                total=1,
                passed=0,
                failed=1,
                skipped=0,
                duration_ms=2.0,
                report=fake_report,
            )
        return JsTestSuiteOutcome(
            runner="bun",
            files=("app.test.ts",),
            ok=True,
            exit_code=0,
            total=1,
            passed=1,
            failed=0,
            skipped=0,
            duration_ms=3.0,
            stdout="1 pass\n",
        )

    monkeypatch.setattr("vertebra.cli.js.run_js_test_suite", fake_run_suite)
    monkeypatch.chdir(tmp_path)

    pass_res = runner.invoke(
        cli,
        ["js", "test", "src/app.test.ts", "--runner", "bun", "-k", "ok", "--bail", "--timeout", "1500", "-v"],
    )
    assert pass_res.exit_code == 0, pass_res.output
    assert "1 pass" in pass_res.output
    assert calls[0]["runner"] == "bun"
    assert calls[0]["filter_pattern"] == "ok"
    assert calls[0]["bail"] is True
    assert calls[0]["timeout_ms"] == 1500

    fail_res = runner.invoke(cli, ["js", "test", "--runner", "native", "-k", "fail"])
    assert fail_res.exit_code == 1


def test_js_exec_delegates_to_build_exec_argv(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb js exec`` resolves argv via build_exec_argv instead of falling through deno to npx."""
    captured_argv: list[list[str]] = []

    def fake_build_exec(cmd: tuple[str, ...], *, project_dir: Path) -> list[str]:
        assert project_dir == tmp_path
        return ["/usr/bin/deno", "run", "-A", *cmd]

    def fake_run(argv: list[str], *, cwd: Path, check: bool) -> object:
        captured_argv.append(argv)
        assert cwd == tmp_path
        assert check is False
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr("vertebra.cli.js.build_exec_argv", fake_build_exec)
    monkeypatch.setattr("vertebra.cli.js.subprocess.run", fake_run)
    monkeypatch.chdir(tmp_path)

    res = runner.invoke(cli, ["js", "exec", "vite", "--version"])
    assert res.exit_code == 0, res.output
    assert captured_argv == [["/usr/bin/deno", "run", "-A", "vite", "--version"]]


def test_js_exec_runs_in_configured_frontend_root(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb js exec`` resolves binaries and runs subprocesses inside ``frontend_root``."""
    frontend_dir = tmp_path / "frontend"
    frontend_dir.mkdir()
    (tmp_path / "pyproject.toml").write_text(
        '[project]\nname = "fe-exec"\n\n[tool.vertebra]\nfrontend_root = "frontend"\n',
        encoding="utf-8",
    )
    captured_project_dirs: list[Path] = []
    captured_cwds: list[Path] = []

    def fake_build_exec(cmd: tuple[str, ...], *, project_dir: Path) -> list[str]:
        captured_project_dirs.append(project_dir)
        return ["/usr/bin/bun", "x", *cmd]

    def fake_run(argv: list[str], *, cwd: Path, check: bool) -> object:
        captured_cwds.append(cwd)
        assert argv == ["/usr/bin/bun", "x", "vite", "--version"]
        assert check is False
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr("vertebra.cli.js.build_exec_argv", fake_build_exec)
    monkeypatch.setattr("vertebra.cli.js.subprocess.run", fake_run)
    monkeypatch.chdir(tmp_path)

    res = runner.invoke(cli, ["js", "exec", "vite", "--version"])
    assert res.exit_code == 0, res.output
    assert captured_project_dirs == [frontend_dir.resolve()]
    assert captured_cwds == [frontend_dir.resolve()]


@pytest.mark.parametrize(
    ("frontend_root_value", "create_symlink", "expected_message"),
    [
        ("frontend", False, "Frontend root directory does not exist"),
        ("../outside", False, "frontend_root"),
        ("frontend", True, "symbolic links"),
    ],
    ids=["missing_dir", "escaping_path", "symlink_dir"],
)
def test_js_exec_rejects_missing_or_invalid_frontend_root(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    frontend_root_value: str,
    create_symlink: bool,
    expected_message: str,
) -> None:
    """Verify ``vtb js exec`` fails cleanly before running tools when ``frontend_root`` is missing or invalid."""
    if create_symlink:
        target = tmp_path / "real-frontend"
        target.mkdir()
        (tmp_path / "frontend").symlink_to(target)

    (tmp_path / "pyproject.toml").write_text(
        f'[project]\nname = "fe-exec-err"\n\n[tool.vertebra]\nfrontend_root = "{frontend_root_value}"\n',
        encoding="utf-8",
    )

    def fail_build_exec(_cmd: tuple[str, ...], *, project_dir: Path) -> list[str]:
        raise AssertionError(f"build_exec_argv must not be called (got {project_dir})")

    def fail_run(*_args: object, **_kwargs: object) -> object:
        raise AssertionError("subprocess.run must not be called")

    monkeypatch.setattr("vertebra.cli.js.build_exec_argv", fail_build_exec)
    monkeypatch.setattr("vertebra.cli.js.subprocess.run", fail_run)
    monkeypatch.chdir(tmp_path)

    res = runner.invoke(cli, ["js", "exec", "vite", "--version"])
    assert res.exit_code != 0
    assert "Command not found" not in res.output
    assert expected_message.lower() in res.output.lower()
    if frontend_root_value == "frontend" and not create_symlink:
        assert str((tmp_path / "frontend").resolve()) in res.output.replace("\n", "")


def test_js_generate_types_emits_inertia_and_asyncapi_targets_end_to_end(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb js generate-types --target inertia --target asyncapi`` emits all Inertia and AsyncAPI artifacts."""
    (tmp_path / "cli_inertia_asyncapi_app.py").write_text(
        (
            "import msgspec\n"
            "from vertebra import Vertebra\n"
            "from vertebra.framework.routing.router import Route\n"
            "from vertebra.framework.asyncapi import AsyncAPIConfig, AsyncAPIPlugin, AsyncServerDef\n"
            "from vertebra.framework.frontend.inertia import InertiaConfig, InertiaPlugin\n\n"
            "class EventPayload(msgspec.Struct):\n"
            "    topic: str\n\n"
            "class PageData(msgspec.Struct):\n"
            "    title: str\n\n"
            "app = Vertebra(\n"
            "    plugins=[\n"
            '        InertiaPlugin(InertiaConfig(enabled=True, static_props={"brand": "Vertebra"})),\n'
            "        AsyncAPIPlugin(\n"
            '            AsyncAPIConfig(title="Realtime Feed", version="1.0.0"),\n'
            '            servers={"prod": AsyncServerDef(host="rt.example.com", protocol="wss", pathname="/ws")},\n'
            "        ),\n"
            "    ]\n"
            ")\n\n"
            '@app.get("/dashboard", name="dashboard.index", opt={"component": "Dashboard/Index"})\n'
            "def dashboard() -> PageData:\n"
            '    return PageData(title="Overview")\n\n'
            "async def feed_ws(data: EventPayload) -> EventPayload:\n"
            "    return data\n\n"
            'app.add_route(Route(method="WEBSOCKET", path="/ws/feed", handler=feed_ws, name="feed_ws"))\n'
        ),
        encoding="utf-8",
    )
    (tmp_path / "pyproject.toml").write_text(
        ('[project]\nname = "cli-inertia-asyncapi"\n\n[tool.vertebra]\napp = "cli_inertia_asyncapi_app:app"\n'),
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.chdir(tmp_path)

    out_dir = tmp_path / "generated"
    res = runner.invoke(
        cli,
        ["js", "generate-types", "--target", "inertia", "--target", "asyncapi", "--output", str(out_dir)],
    )
    assert res.exit_code == 0, res.output

    for filename in ("inertia-pages.json", "page-props.ts", "inertia.d.ts", "asyncapi.json", "channels.ts"):
        assert (out_dir / filename).is_file(), f"Missing generated artifact: {filename}"

    assert "Dashboard/Index" in (out_dir / "inertia-pages.json").read_text(encoding="utf-8")
    assert '"Dashboard/Index":' in (out_dir / "page-props.ts").read_text(encoding="utf-8")
    assert 'declare module "@inertiajs/core"' in (out_dir / "inertia.d.ts").read_text(encoding="utf-8")
    assert '"title": "Realtime Feed"' in (out_dir / "asyncapi.json").read_text(encoding="utf-8")
    assert 'export const WS_SERVER_URL = "wss://rt.example.com/ws";' in (out_dir / "channels.ts").read_text(
        encoding="utf-8"
    )


def test_js_add_and_remove_handle_multiline_dependencies_arrays(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify multiline TOML dependency arrays are stripped cleanly without leaving stray elements or brackets."""
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text(
        (
            '[project]\nname = "multiline-js"\n\n'
            "[tool.vertebra.js]\n"
            'tsconfig = "tsconfig.app.json"\n'
            "dependencies = [\n"
            '  "react@19",\n'
            '  "pkg[bracket]@1.0",\n'
            "]\n"
            "dev-dependencies = [\n"
            '  "vitest@3",\n'
            "]\n"
            'tsgo_version = "7.0.0"\n'
        ),
        encoding="utf-8",
    )
    monkeypatch.chdir(tmp_path)

    add_res = runner.invoke(cli, ["js", "add", "zod@3"])
    assert add_res.exit_code == 0, add_res.output
    parsed_after_add = tomllib.loads(pyproject.read_text(encoding="utf-8"))
    js_after_add = parsed_after_add["tool"]["vertebra"]["js"]
    assert js_after_add["dependencies"] == ["react@19", "pkg[bracket]@1.0", "zod@3"]
    assert js_after_add["dev-dependencies"] == ["vitest@3"]
    assert js_after_add["tsconfig"] == "tsconfig.app.json"
    assert js_after_add["tsgo_version"] == "7.0.0"

    remove_res = runner.invoke(cli, ["js", "remove", "react"])
    assert remove_res.exit_code == 0, remove_res.output
    parsed_after_remove = tomllib.loads(pyproject.read_text(encoding="utf-8"))
    js_after_remove = parsed_after_remove["tool"]["vertebra"]["js"]
    assert js_after_remove["dependencies"] == ["pkg[bracket]@1.0", "zod@3"]
    assert js_after_remove["dev-dependencies"] == ["vitest@3"]
    assert js_after_remove["tsconfig"] == "tsconfig.app.json"
    assert js_after_remove["tsgo_version"] == "7.0.0"


def test_js_add_atomic_write_preserves_pyproject_on_crash(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb js add`` leaves pyproject.toml intact and removes stray temp files on write crash."""
    pyproject = tmp_path / "pyproject.toml"
    original = '[project]\nname = "atomic-js"\n\n[tool.vertebra.js]\ndependencies = ["react@19"]\n'
    pyproject.write_text(original, encoding="utf-8")
    monkeypatch.chdir(tmp_path)

    def _fail_replace(_self: Path, _target: object) -> Path:
        msg = "simulated crash"
        raise OSError(msg)

    monkeypatch.setattr(Path, "replace", _fail_replace)
    res = runner.invoke(cli, ["js", "add", "zod@3"])
    assert res.exit_code != 0
    assert pyproject.read_text(encoding="utf-8") == original
    assert list(tmp_path.glob("*.tmp")) == []
