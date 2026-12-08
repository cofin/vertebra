"""Tests for JS/TS test discovery and runner dispatch in vertebra.build._test_runner."""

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
    pytest.importorskip("vertebra._bundler")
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
