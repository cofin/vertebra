"""Isolation tests ensuring unit and support suites never leak os.environ or cwd state."""

import ast
import os
from pathlib import Path

import pytest
from click.testing import CliRunner

from tests._support.sql_adapters.spanner import in_process_spanner_wire_server
from tests.unit.cli import test_cli_js as cli_js_tests
from tests.unit.extensions.broker import test_lease_broker as lease_broker_tests

_TESTS_ROOT = Path(__file__).resolve().parents[1]
_MUTATING_ENVIRON_METHODS = frozenset({"pop", "popitem", "clear", "update", "setdefault"})
_AUDITED_RELATIVE_PATHS = (
    "unit/extensions/broker/test_lease_broker.py",
    "_support/sql_adapters/spanner.py",
    "unit/server/test_runtime_tuning.py",
    "unit/extensions/litestar/test_plugin.py",
    "unit/cli/test_cli_js.py",
)


def _is_os_attr(node: ast.AST, attr_name: str) -> bool:
    """Return whether ``node`` represents ``os.<attr_name>``."""
    return (
        isinstance(node, ast.Attribute)
        and node.attr == attr_name
        and isinstance(node.value, ast.Name)
        and node.value.id == "os"
    )


def _is_os_environ_subscript(node: ast.AST) -> bool:
    """Return whether ``node`` represents ``os.environ[...]``."""
    return isinstance(node, ast.Subscript) and _is_os_attr(node.value, "environ")


def _find_direct_env_or_cwd_mutations(source_path: Path) -> list[str]:
    """Return human-readable violation strings for direct os.environ mutations or os.chdir calls."""
    tree = ast.parse(source_path.read_text(encoding="utf-8"), filename=str(source_path))
    violations: list[str] = []

    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            if _is_os_attr(node.func, "chdir"):
                violations.append(f"line {node.lineno}: direct os.chdir() call")
            elif (
                isinstance(node.func, ast.Attribute)
                and node.func.attr in _MUTATING_ENVIRON_METHODS
                and _is_os_attr(node.func.value, "environ")
            ):
                violations.append(f"line {node.lineno}: direct os.environ.{node.func.attr}() call")
        elif isinstance(node, ast.Assign):
            violations.extend(
                f"line {node.lineno}: direct os.environ[...] assignment"
                for target in node.targets
                if _is_os_environ_subscript(target)
            )
        elif isinstance(node, (ast.AnnAssign, ast.AugAssign)):
            if _is_os_environ_subscript(node.target):
                violations.append(f"line {node.lineno}: direct os.environ[...] assignment")
        elif isinstance(node, ast.Delete):
            violations.extend(
                f"line {node.lineno}: direct del os.environ[...]"
                for target in node.targets
                if _is_os_environ_subscript(target)
            )

    return violations


def test_lease_broker_from_env_restores_preexisting_env_vars(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify broker env test preserves pre-existing VERTEBRA_BROKER_SHM_FD and SIZE values."""
    monkeypatch.setenv("VERTEBRA_BROKER_SHM_FD", "42")
    monkeypatch.setenv("VERTEBRA_BROKER_SHM_SIZE", "8192")

    with pytest.MonkeyPatch.context() as inner_mp:
        lease_broker_tests.test_native_lease_broker_from_env_fd_inheritance(inner_mp)
        assert "VERTEBRA_BROKER_SHM_FD" not in os.environ
        assert "VERTEBRA_BROKER_SHM_SIZE" not in os.environ

    assert os.environ.get("VERTEBRA_BROKER_SHM_FD") == "42"
    assert os.environ.get("VERTEBRA_BROKER_SHM_SIZE") == "8192"


def test_spanner_wire_server_restores_proxy_env_on_exception(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify in_process_spanner_wire_server restores NO_PROXY and no_proxy even when body raises."""
    monkeypatch.setenv("NO_PROXY", "internal.example")
    monkeypatch.setenv("no_proxy", "")
    monkeypatch.delenv("no_proxy", raising=False)

    with pytest.raises(RuntimeError, match="forced-spanner-failure"), in_process_spanner_wire_server():
        assert os.environ.get("NO_PROXY") == "127.0.0.1,localhost"
        assert os.environ.get("no_proxy") == "127.0.0.1,localhost"
        msg = "forced-spanner-failure"
        raise RuntimeError(msg)

    assert os.environ.get("NO_PROXY") == "internal.example"
    assert "no_proxy" not in os.environ


def test_cli_js_cwd_restored_after_normal_and_failing_runs(tmp_path: Path) -> None:
    """Verify monkeypatch.chdir in test_cli_js restores os.getcwd() on both success and failure."""
    original_cwd = os.getcwd()
    runner = CliRunner()

    with pytest.MonkeyPatch.context() as inner_mp:
        cli_js_tests.test_js_add_creates_dependency(runner, tmp_path, inner_mp)
    assert os.getcwd() == original_cwd

    with pytest.raises(RuntimeError, match="forced-cwd-failure"), pytest.MonkeyPatch.context() as inner_mp:
        inner_mp.chdir(tmp_path)
        assert Path(os.getcwd()).resolve() == tmp_path.resolve()
        msg = "forced-cwd-failure"
        raise RuntimeError(msg)
    assert os.getcwd() == original_cwd


@pytest.mark.parametrize("relative_path", _AUDITED_RELATIVE_PATHS)
def test_flagged_unit_files_have_no_direct_env_or_cwd_mutations(relative_path: str) -> None:
    """Verify audited unit and support files perform zero direct os.environ mutations or os.chdir calls."""
    target_path = _TESTS_ROOT / relative_path
    assert target_path.is_file(), f"Missing audited file: {target_path}"
    violations = _find_direct_env_or_cwd_mutations(target_path)
    assert violations == [], f"Direct env/cwd mutations found in {relative_path}: {violations}"
