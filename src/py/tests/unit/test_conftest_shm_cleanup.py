"""Tests for role-scoped shared-memory cleanup and native asyncio fixtures in tests.conftest."""

import ast
import asyncio
import threading
from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from tests import conftest as tests_conftest
from tests.unit.shm_test_support import bind_shm_name_sink, reset_shm_name_sink, unique_shm_name

_SAMPLE_SHM_NAMES = (
    "test-aaaa1111",
    "test-aaaa1111.lock",
    "test-bbbb2222",
    "vtb-live-1",
    "my-vertebra-seg",
)


def _touch_entries(root: Path, names: tuple[str, ...]) -> None:
    """Create empty files under root for each name."""
    for name in names:
        (root / name).touch()


def test_worker_sweep_keeps_segments_it_did_not_issue(tmp_path: Path) -> None:
    """Worker post-test sweep removes only segments matching issued names."""
    _touch_entries(tmp_path, _SAMPLE_SHM_NAMES)

    patterns = tests_conftest._post_test_patterns(["test-aaaa1111"], is_worker=True)
    removed = tests_conftest._sweep_shm(tmp_path, patterns)

    assert removed == 2
    assert not (tmp_path / "test-aaaa1111").exists()
    assert not (tmp_path / "test-aaaa1111.lock").exists()
    assert (tmp_path / "test-bbbb2222").exists()
    assert (tmp_path / "vtb-live-1").exists()
    assert (tmp_path / "my-vertebra-seg").exists()


def test_worker_without_issued_names_sweeps_nothing(tmp_path: Path) -> None:
    """Worker with no issued shm_name returns no patterns and removes nothing."""
    _touch_entries(tmp_path, _SAMPLE_SHM_NAMES)

    patterns = tests_conftest._post_test_patterns([], is_worker=True)
    removed = tests_conftest._sweep_shm(tmp_path, patterns)

    assert patterns == ()
    assert removed == 0
    for name in _SAMPLE_SHM_NAMES:
        assert (tmp_path / name).exists()


def test_controller_sweep_uses_broad_patterns(tmp_path: Path) -> None:
    """Controller post-test sweep uses broad patterns and preserves unrelated files."""
    _touch_entries(tmp_path, (*_SAMPLE_SHM_NAMES, "unrelated"))

    patterns = tests_conftest._post_test_patterns([], is_worker=False)
    removed = tests_conftest._sweep_shm(tmp_path, patterns)

    assert patterns == tests_conftest._BROAD_SHM_PATTERNS
    assert removed == len(_SAMPLE_SHM_NAMES)
    assert [entry.name for entry in tmp_path.iterdir()] == ["unrelated"]


def test_is_xdist_worker_reads_environment() -> None:
    """Detect pytest-xdist workers from the provided environment mapping."""
    assert tests_conftest._is_xdist_worker({"PYTEST_XDIST_WORKER": "gw0"}) is True
    assert tests_conftest._is_xdist_worker({}) is False


def test_sweep_missing_root_returns_zero(tmp_path: Path) -> None:
    """Sweeping a missing directory returns zero without raising."""
    missing_root = tmp_path / "absent"

    removed = tests_conftest._sweep_shm(missing_root, tests_conftest._BROAD_SHM_PATTERNS)

    assert removed == 0


def test_shm_name_is_recorded_for_cleanup(shm_name: str, _issued_shm_names: list[str]) -> None:
    """Requesting shm_name records the generated name in _issued_shm_names."""
    assert _issued_shm_names == [shm_name]


def test_worker_sweep_normalizes_leading_slash_posix_names(tmp_path: Path) -> None:
    """Worker patterns strip leading slashes so Path.glob sweeps POSIX /vtb-* names without raising."""
    _touch_entries(tmp_path, ("vtb-vec-abcdef123456", "vtb-other-999999999999"))

    patterns = tests_conftest._post_test_patterns(["/vtb-vec-abcdef123456", "/"], is_worker=True)
    removed = tests_conftest._sweep_shm(tmp_path, patterns)

    assert patterns == ("vtb-vec-abcdef123456*",)
    assert removed == 1
    assert not (tmp_path / "vtb-vec-abcdef123456").exists()
    assert (tmp_path / "vtb-other-999999999999").exists()


def test_unique_shm_name_enforces_uniqueness_and_macos_length_cap() -> None:
    """unique_shm_name produces distinct /vtb-* names within 31 bytes and rejects over-length tags."""
    names = [unique_shm_name("shorttag") for _ in range(50)]
    assert len(set(names)) == 50
    for name in names:
        assert name.startswith("/vtb-shorttag-")
        assert len(name.encode()) <= 31

    max_len_name = unique_shm_name("a" * 13)
    assert len(max_len_name.encode()) == 31

    with pytest.raises(ValueError, match="31-byte"):
        unique_shm_name("a" * 14)


def test_unique_shm_name_contextvar_sink_and_non_dev_shm_fallback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    _issued_shm_names: list[str],
) -> None:
    """Autouse sink records unique_shm_name calls and _teardown_shm unlinks directly when /dev/shm is absent."""
    auto_name = unique_shm_name("vec")
    assert auto_name in _issued_shm_names

    isolated_sink: list[str] = []
    token = bind_shm_name_sink(isolated_sink)
    try:
        tracked_ok = unique_shm_name("ok")
        tracked_err = unique_shm_name("err")
    finally:
        reset_shm_name_sink(token)

    assert isolated_sink == [tracked_ok, tracked_err]

    unlinked: list[str] = []

    def _fake_unlink(name: str) -> None:
        unlinked.append(name)
        if name == tracked_err:
            raise OSError("simulated unlink error")

    monkeypatch.setattr(tests_conftest, "unlink_shm", _fake_unlink)
    missing_root = tmp_path / "no-dev-shm"
    removed = tests_conftest._teardown_shm(isolated_sink, root=missing_root, is_worker=True)

    assert unlinked == [tracked_ok, tracked_err]
    assert removed == 1


def test_unique_shm_name_tracks_names_created_in_raw_threads(_issued_shm_names: list[str]) -> None:
    """Names created from raw threading.Thread workers are recorded in the active sink and restored on reset."""
    isolated_sink: list[str] = []
    created: list[str] = []
    token = bind_shm_name_sink(isolated_sink)
    try:
        worker = threading.Thread(target=lambda: created.append(unique_shm_name("thr")))
        worker.start()
        worker.join(timeout=5.0)
        assert not worker.is_alive()
    finally:
        reset_shm_name_sink(token)

    assert len(created) == 1
    assert isolated_sink == created

    outer_created: list[str] = []
    outer_worker = threading.Thread(target=lambda: outer_created.append(unique_shm_name("out")))
    outer_worker.start()
    outer_worker.join(timeout=5.0)
    assert not outer_worker.is_alive()
    assert outer_created[0] in _issued_shm_names
    assert outer_created[0] not in isolated_sink


_SHM_CREATOR_METHODS = frozenset({"create_named", "open_or_create_named", "write_ipc_to_shm", "create_shm"})


def _is_vtb_literal(value: str) -> bool:
    """Return True when ``value`` is a ``vtb-*`` shared-memory literal with or without a leading slash."""
    return value.lstrip("/").startswith("vtb-")


def _literal_vtb_name(node: ast.AST, const_bindings: dict[str, str]) -> str | None:
    """Return a hardcoded ``vtb-*`` literal string (with or without leading ``/``) if resolvable."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str) and _is_vtb_literal(node.value):
        return node.value
    if isinstance(node, ast.Name) and node.id in const_bindings:
        return const_bindings[node.id]
    return None


def _collect_hardcoded_shm_calls(path: Path) -> list[str]:
    """Return violation descriptions for any hardcoded /vtb-* literal passed to real SHM creators."""
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    violations: list[str] = []

    def _scan_scope(stmts: list[ast.stmt], inherited: dict[str, str]) -> None:
        bindings = dict(inherited)
        for stmt in stmts:
            if (
                isinstance(stmt, ast.Assign)
                and isinstance(stmt.value, ast.Constant)
                and isinstance(stmt.value.value, str)
            ):
                for target in stmt.targets:
                    if isinstance(target, ast.Name):
                        if _is_vtb_literal(stmt.value.value):
                            bindings[target.id] = stmt.value.value
                        else:
                            bindings.pop(target.id, None)
            elif (
                isinstance(stmt, ast.AnnAssign)
                and isinstance(stmt.target, ast.Name)
                and isinstance(stmt.value, ast.Constant)
                and isinstance(stmt.value.value, str)
            ):
                if _is_vtb_literal(stmt.value.value):
                    bindings[stmt.target.id] = stmt.value.value
                else:
                    bindings.pop(stmt.target.id, None)

            if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                _scan_scope(stmt.body, bindings)
                continue

            for node in ast.walk(stmt):
                if not isinstance(node, ast.Call):
                    continue
                func_name = (
                    node.func.attr
                    if isinstance(node.func, ast.Attribute)
                    else (node.func.id if isinstance(node.func, ast.Name) else None)
                )
                if func_name in _SHM_CREATOR_METHODS:
                    arg_node = (
                        node.args[0]
                        if node.args
                        else next((kw.value for kw in node.keywords if kw.arg in {"name", "shm_name"}), None)
                    )
                    if arg_node is not None and (literal := _literal_vtb_name(arg_node, bindings)) is not None:
                        violations.append(f"{path}:{node.lineno}: {func_name}({literal!r})")
                elif func_name == "BrokerConfig":
                    shm_kw = next((kw.value for kw in node.keywords if kw.arg == "shm_name"), None)
                    if shm_kw is not None and (literal := _literal_vtb_name(shm_kw, bindings)) is not None:
                        violations.append(f"{path}:{node.lineno}: BrokerConfig(shm_name={literal!r})")

    _scan_scope(tree.body, {})
    return violations


@pytest.mark.parametrize(
    "snippet",
    [
        'create_named("/vtb-fixed")\n',
        'create_named("vtb-fixed")\n',
        'NAME = "vtb-bound"\nopen_or_create_named(NAME)\n',
        'NAME: str = "vtb-ann"\nBrokerConfig(shm_name=NAME)\n',
    ],
)
def test_collect_hardcoded_shm_calls_flags_vtb_with_and_without_leading_slash(
    tmp_path: Path,
    snippet: str,
) -> None:
    """AST audit catches hardcoded vtb-* literals with or without a leading slash."""
    sample = tmp_path / "sample_shm.py"
    sample.write_text(snippet, encoding="utf-8")
    violations = _collect_hardcoded_shm_calls(sample)
    assert len(violations) == 1


def test_no_hardcoded_vtb_shm_literals_in_test_suite() -> None:
    """Static AST audit ensures no test passes a hardcoded vtb-* literal to a real SHM creator."""
    tests_root = Path(__file__).resolve().parent.parent
    violations: list[str] = []
    for py_file in sorted(tests_root.rglob("*.py")):
        violations.extend(_collect_hardcoded_shm_calls(py_file))
    assert violations == []


@pytest.fixture
async def _async_coro_loop() -> asyncio.AbstractEventLoop:
    """Return the running loop inside an async coroutine fixture."""
    await asyncio.sleep(0)
    return asyncio.get_running_loop()


@pytest.fixture
async def _async_gen_loop(
    _async_coro_loop: asyncio.AbstractEventLoop,
) -> AsyncIterator[tuple[asyncio.AbstractEventLoop, list[str]]]:
    """Yield the running loop and record LIFO teardown on the same loop."""
    events: list[str] = ["setup"]
    loop = asyncio.get_running_loop()
    assert loop is _async_coro_loop
    try:
        yield loop, events
    finally:
        assert asyncio.get_running_loop() is loop
        events.append("teardown")


async def test_builtin_asyncio_runner_shares_loop_across_fixtures_and_test(
    _async_coro_loop: asyncio.AbstractEventLoop,
    _async_gen_loop: tuple[asyncio.AbstractEventLoop, list[str]],
) -> None:
    """Async coroutine fixtures, async generator fixtures, and async tests share one event loop."""
    gen_loop, events = _async_gen_loop
    current_loop = asyncio.get_running_loop()
    assert current_loop is _async_coro_loop
    assert current_loop is gen_loop
    assert events == ["setup"]
