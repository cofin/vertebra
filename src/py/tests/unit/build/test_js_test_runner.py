"""Tests for JS/TS test discovery and runner dispatch in vertebra.build.testrunner."""

import os
import sys
from pathlib import Path
from typing import Any, cast
from unittest.mock import patch

import pytest

from vertebra.build import (
    JsTestSuiteOutcome,
    discover_js_test_files,
    run_js_test_suite,
)
from vertebra.utils.serializers import decode_json, encode_json


def _make_fake_runner(path: Path, body: str) -> Path:
    path.write_text(f"#!{sys.executable}\n{body}", encoding="utf-8")
    path.chmod(0o755)
    return path


def test_discover_js_test_files_finds_ts_tsx_and_prunes_ignored_dirs(tmp_path: Path) -> None:
    """Verify test discovery matches *.test.ts(x) and *.spec.ts(x) while skipping ignored trees."""
    (tmp_path / "src").mkdir()
    a_test = tmp_path / "src" / "math.test.ts"
    b_test = tmp_path / "src" / "button.test.tsx"
    c_spec = tmp_path / "src" / "router.spec.ts"
    d_spec = tmp_path / "src" / "card.spec.tsx"
    non_test = tmp_path / "src" / "helper.ts"
    for item in (a_test, b_test, c_spec, d_spec, non_test):
        item.write_text("export {};\n", encoding="utf-8")

    for ignored in ("node_modules", "dist", ".vertebra", ".git", ".venv"):
        ignored_dir = tmp_path / ignored
        ignored_dir.mkdir()
        (ignored_dir / "ignored.test.ts").write_text("export {};\n", encoding="utf-8")

    discovered = discover_js_test_files(tmp_path)
    assert discovered == sorted([a_test.resolve(), b_test.resolve(), c_spec.resolve(), d_spec.resolve()])

    explicit = discover_js_test_files(tmp_path, [Path("src/math.test.ts")])
    assert explicit == [a_test.resolve()]

    with pytest.raises(FileNotFoundError, match="not found"):
        discover_js_test_files(tmp_path, ["src/missing.test.ts"])


def test_run_js_test_suite_native_executes_pass_fail_filter_and_client_alias(tmp_path: Path) -> None:
    """Verify native runner executes real QuickJS tests with filtering and @vertebra/client alias resolution."""
    pytest.importorskip("vertebra.build._native")
    src = tmp_path / "src"
    src.mkdir()
    (src / "sample.test.ts").write_text(
        """\
import * as routerMod from "@vertebra/client/router";

describe("math and sdk", () => {
  it("adds numbers", () => {
    const sum: number = 2 + 3;
    expect(sum).toBe(5);
  });

  it("checks client helper", () => {
    expect(typeof routerMod).toBe("object");
  });

  it("fails deliberately", () => {
    expect(1).toBe(2);
  });
});
""",
        encoding="utf-8",
    )

    filtered = run_js_test_suite(tmp_path, runner="native", filter_pattern="adds numbers")
    assert isinstance(filtered, JsTestSuiteOutcome)
    assert filtered.runner == "native"
    assert filtered.ok is True
    assert filtered.exit_code == 0
    assert filtered.passed == 1
    assert filtered.failed == 0

    sdk_filtered = run_js_test_suite(tmp_path, runner="native", filter_pattern="checks client helper")
    assert sdk_filtered.ok is True
    assert sdk_filtered.passed == 1

    full = run_js_test_suite(tmp_path, runner="native")
    assert full.ok is False
    assert full.exit_code == 1
    assert full.passed == 2
    assert full.failed == 1
    assert full.report is not None


def test_run_js_test_suite_dispatches_bun_and_node_runners(tmp_path: Path) -> None:
    """Verify bun and node runner dispatch builds proper CLI flags and captures exit code and output."""
    test_file = tmp_path / "app.test.ts"
    test_file.write_text("export {};\n", encoding="utf-8")

    fake_bun = _make_fake_runner(
        tmp_path / "fake-bun",
        "import json, sys\nprint(json.dumps(sys.argv[1:]))\nsys.exit(0)\n",
    )
    fake_node = _make_fake_runner(
        tmp_path / "fake-node",
        "import json, sys\nprint(json.dumps(sys.argv[1:]))\nsys.exit(1)\n",
    )

    with patch("shutil.which", side_effect=lambda name: str(fake_bun) if name == "bun" else None):
        bun_out = run_js_test_suite(
            tmp_path,
            runner="bun",
            filter_pattern="smoke",
            timeout_ms=2500,
            bail=True,
        )
    assert bun_out.runner == "bun"
    assert bun_out.ok is True
    assert bun_out.exit_code == 0
    assert '"test"' in bun_out.stdout
    assert '"--test-name-pattern"' in bun_out.stdout
    assert '"smoke"' in bun_out.stdout
    assert '"--timeout"' in bun_out.stdout
    assert '"2500"' in bun_out.stdout
    assert '"--bail"' in bun_out.stdout

    with patch("shutil.which", side_effect=lambda name: str(fake_node) if name == "node" else None):
        node_out = run_js_test_suite(tmp_path, runner="node", filter_pattern="unit")
    assert node_out.runner == "node"
    assert node_out.ok is False
    assert node_out.exit_code == 1
    assert '"--test"' in node_out.stdout
    assert '"--test-name-pattern"' in node_out.stdout
    assert '"unit"' in node_out.stdout


def test_run_js_test_suite_validates_runner_and_empty_discovery(tmp_path: Path) -> None:
    """Verify unknown runner raises ValueError and empty directories return an ok empty outcome."""
    with pytest.raises(ValueError, match="Unknown JS test runner"):
        run_js_test_suite(tmp_path, runner=cast("Any", "deno"))

    empty = run_js_test_suite(tmp_path, runner="auto")
    assert empty.ok is True
    assert empty.files == ()
    assert empty.total == 0


def test_discover_js_test_files_respects_frontend_root_and_explicit_fallbacks(tmp_path: Path) -> None:
    """Verify default discovery scans only frontend_root while explicit paths resolve frontend then project_dir."""
    (tmp_path / "pyproject.toml").write_text(
        '[tool.vertebra]\nfrontend_root = "frontend"\n',
        encoding="utf-8",
    )
    stray = tmp_path / "stray.test.ts"
    stray.write_text("export {};\n", encoding="utf-8")

    assert discover_js_test_files(tmp_path) == []
    assert discover_js_test_files(tmp_path, ["stray.test.ts"]) == [stray.resolve()]

    fe_src = tmp_path / "frontend" / "src"
    fe_src.mkdir(parents=True)
    fe_test = fe_src / "app.test.ts"
    fe_test.write_text("export {};\n", encoding="utf-8")

    assert discover_js_test_files(tmp_path) == [fe_test.resolve()]
    assert discover_js_test_files(tmp_path, ["src/app.test.ts"]) == [fe_test.resolve()]
    assert discover_js_test_files(tmp_path, ["frontend/src/app.test.ts"]) == [fe_test.resolve()]
    assert discover_js_test_files(tmp_path, ["src"]) == [fe_test.resolve()]
    assert discover_js_test_files(tmp_path, ["stray.test.ts"]) == [stray.resolve()]

    with pytest.raises(FileNotFoundError, match="not found"):
        discover_js_test_files(tmp_path, ["src/missing.test.ts"])


@pytest.mark.parametrize(
    ("runner_kind", "create_frontend_dir"),
    [
        ("bun", True),
        ("bun", False),
        ("node", True),
        ("node", False),
    ],
)
def test_run_js_test_suite_subprocess_cwd_tracks_frontend_root(
    tmp_path: Path,
    runner_kind: str,
    create_frontend_dir: bool,
) -> None:
    """Verify bun and node runners receive cwd=frontend_root when present and project_dir when absent."""
    (tmp_path / "pyproject.toml").write_text(
        '[tool.vertebra]\nfrontend_root = "frontend"\n',
        encoding="utf-8",
    )
    frontend = tmp_path / "frontend"
    if create_frontend_dir:
        frontend.mkdir()
        test_file = frontend / "app.test.ts"
        explicit_paths: tuple[str, ...] = ()
        expected_cwd = frontend.resolve()
    else:
        test_file = tmp_path / "root.test.ts"
        explicit_paths = ("root.test.ts",)
        expected_cwd = tmp_path.resolve()
    test_file.write_text("export {};\n", encoding="utf-8")

    fake_bin = _make_fake_runner(
        tmp_path / f"fake-{runner_kind}",
        "import json, os, sys\nprint(json.dumps({'cwd': os.getcwd(), 'argv': sys.argv[1:]}))\nsys.exit(0)\n",
    )
    with patch("shutil.which", side_effect=lambda name: str(fake_bin) if name == runner_kind else None):
        outcome = run_js_test_suite(
            tmp_path,
            paths=explicit_paths,
            runner=cast("Any", runner_kind),
        )

    assert outcome.ok is True
    payload = decode_json(outcome.stdout)
    assert Path(payload["cwd"]).resolve() == expected_cwd
    assert str(test_file.resolve()) in payload["argv"]


@pytest.mark.parametrize(
    ("runner_kind", "frontend_subpath", "caller_node_path"),
    [
        ("bun", "", None),
        ("bun", "", f"/custom/a{os.pathsep}/custom/b"),
        ("bun", "frontend", None),
        ("bun", "frontend", f"/custom/a{os.pathsep}/custom/b"),
        ("node", "", None),
        ("node", "", f"/custom/a{os.pathsep}/custom/b"),
        ("node", "frontend", None),
        ("node", "frontend", f"/custom/a{os.pathsep}/custom/b"),
    ],
)
def test_run_js_test_suite_subprocess_injects_frontend_node_modules_into_node_path(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    runner_kind: str,
    frontend_subpath: str,
    caller_node_path: str | None,
) -> None:
    """Verify bun and node runners prepend <frontend_root>/node_modules to child NODE_PATH without mutating os.environ."""
    if caller_node_path is None:
        monkeypatch.delenv("NODE_PATH", raising=False)
    else:
        monkeypatch.setenv("NODE_PATH", caller_node_path)

    if frontend_subpath:
        (tmp_path / "pyproject.toml").write_text(
            f'[tool.vertebra]\nfrontend_root = "{frontend_subpath}"\n',
            encoding="utf-8",
        )
        frontend_root = (tmp_path / frontend_subpath).resolve()
    else:
        frontend_root = tmp_path.resolve()

    node_modules = frontend_root / "node_modules"
    node_modules.mkdir(parents=True)
    test_file = frontend_root / "app.test.ts"
    test_file.write_text("export {};\n", encoding="utf-8")

    fake_bin = _make_fake_runner(
        tmp_path / f"fake-{runner_kind}-env",
        "import json, os, sys\nprint(json.dumps({'node_path': os.environ.get('NODE_PATH')}))\nsys.exit(0)\n",
    )
    with patch("shutil.which", side_effect=lambda name: str(fake_bin) if name == runner_kind else None):
        outcome = run_js_test_suite(
            tmp_path,
            runner=cast("Any", runner_kind),
        )

    assert outcome.ok is True
    payload = decode_json(outcome.stdout)
    expected_parts = [str(node_modules)]
    if caller_node_path:
        expected_parts.extend(caller_node_path.split(os.pathsep))
    assert payload["node_path"] == os.pathsep.join(expected_parts)
    assert os.environ.get("NODE_PATH") == caller_node_path


@pytest.mark.parametrize("create_frontend_dir", [True, False])
def test_run_js_test_suite_native_frontend_root_cwd_and_project_client_aliases(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    create_frontend_dir: bool,
) -> None:
    """Verify native runner uses frontend_root cwd with fallback while resolving .vertebra/client at project_dir."""
    bundler_mod = pytest.importorskip("vertebra.build._native")
    (tmp_path / "pyproject.toml").write_text(
        '[tool.vertebra]\nfrontend_root = "frontend"\n',
        encoding="utf-8",
    )
    project_client = tmp_path / ".vertebra" / "client"
    project_client.mkdir(parents=True)
    (project_client / "package.json").write_text(
        encode_json({"name": "@vertebra/client", "exports": {".": {"import": "./index.js"}}}),
        encoding="utf-8",
    )
    (project_client / "index.js").write_text('export const CLIENT_ORIGIN = "project-root";\n', encoding="utf-8")

    frontend = tmp_path / "frontend"
    test_source = """\
import { CLIENT_ORIGIN } from "@vertebra/client";

describe("frontend root client resolution", () => {
  it("loads @vertebra/client from project_dir/.vertebra/client", () => {
    expect(CLIENT_ORIGIN).toBe("project-root");
  });
});
"""
    if create_frontend_dir:
        (frontend / "src").mkdir(parents=True)
        decoy_client = frontend / ".vertebra" / "client"
        decoy_client.mkdir(parents=True)
        (decoy_client / "package.json").write_text(
            encode_json({"name": "@vertebra/client", "exports": {".": {"import": "./index.js"}}}),
            encoding="utf-8",
        )
        (decoy_client / "index.js").write_text('export const CLIENT_ORIGIN = "wrong-frontend";\n', encoding="utf-8")
        (frontend / "src" / "client.test.ts").write_text(test_source, encoding="utf-8")
        explicit_paths: tuple[str, ...] = ()
        expected_cwd = frontend.resolve()
    else:
        (tmp_path / "client.test.ts").write_text(test_source, encoding="utf-8")
        explicit_paths = ("client.test.ts",)
        expected_cwd = tmp_path.resolve()

    recorded_roots: list[str] = []
    real_run_js_tests = bundler_mod.run_js_tests

    def _spy_run_js_tests(files: list[str], root_dir: str, **kwargs: Any) -> Any:
        recorded_roots.append(root_dir)
        return real_run_js_tests(files, root_dir, **kwargs)

    monkeypatch.setattr(bundler_mod, "run_js_tests", _spy_run_js_tests)
    outcome = run_js_test_suite(tmp_path, paths=explicit_paths, runner="native")
    assert outcome.ok is True
    assert outcome.passed == 1
    assert recorded_roots == [str(expected_cwd)]


@pytest.mark.parametrize("kind", ["escaping", "symlink"])
def test_js_test_runner_rejects_invalid_frontend_root(tmp_path: Path, kind: str) -> None:
    """Verify escaping or symlinked frontend_root raises ValueError across JS test runner helpers."""
    project = tmp_path / "proj"
    project.mkdir()
    if kind == "escaping":
        (project / "pyproject.toml").write_text(
            '[tool.vertebra]\nfrontend_root = "../outside"\n',
            encoding="utf-8",
        )
    else:
        outside = tmp_path / "outside"
        outside.mkdir()
        (project / "frontend").symlink_to(outside, target_is_directory=True)
        (project / "pyproject.toml").write_text(
            '[tool.vertebra]\nfrontend_root = "frontend"\n',
            encoding="utf-8",
        )

    with pytest.raises(ValueError):
        discover_js_test_files(project)
    with pytest.raises(ValueError):
        run_js_test_suite(project, runner="auto")
