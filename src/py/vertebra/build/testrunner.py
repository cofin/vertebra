"""JavaScript and TypeScript test discovery and multi-runner dispatch."""

import os
import shutil
import subprocess
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, Literal

import msgspec

from vertebra.build.config import BuildConfig
from vertebra.build.executor import build_node_path_env
from vertebra.build.import_map import ImportMapGenerator, load_client_subpaths
from vertebra.utils.module_loader import ensure_module

__all__ = (
    "JsTestRunnerKind",
    "JsTestSuiteOutcome",
    "discover_js_test_files",
    "run_js_test_suite",
)

type JsTestRunnerKind = Literal["auto", "native", "bun", "node"]
type _ResolvedRunner = Literal["native", "bun", "node"]

_VALID_RUNNERS: frozenset[str] = frozenset({"auto", "native", "bun", "node"})
_SKIP_DIRS: frozenset[str] = frozenset({"node_modules", "dist", ".vertebra", ".git", ".venv"})
_TEST_SUFFIXES: tuple[str, ...] = (".test.ts", ".test.tsx", ".spec.ts", ".spec.tsx")


class JsTestSuiteOutcome(msgspec.Struct, frozen=True):
    """Structured result from executing a JavaScript/TypeScript test suite."""

    runner: _ResolvedRunner
    """Concrete runner backend that executed the suite (``"native"``, ``"bun"``, or ``"node"``)."""

    files: tuple[str, ...]
    """Sorted test file paths supplied to the runner."""

    ok: bool
    """Whether the test run succeeded without failures."""

    exit_code: int
    """Exit status code (0 on pass, non-zero on failure)."""

    total: int = 0
    """Total number of executed test cases when reported by the backend."""

    passed: int = 0
    """Number of passing test cases when reported by the backend."""

    failed: int = 0
    """Number of failing test cases when reported by the backend."""

    skipped: int = 0
    """Number of skipped test cases when reported by the backend."""

    duration_ms: float = 0.0
    """Wall-clock execution time in milliseconds."""

    stdout: str = ""
    """Captured standard output from subprocess runners."""

    stderr: str = ""
    """Captured standard error from subprocess runners."""

    report: Any = None
    """Underlying ``JsTestReport`` object when executed by the embedded native runner."""


def discover_js_test_files(
    project_dir: Path,
    paths: Sequence[Path | str] = (),
    *,
    frontend_root: Path | None = None,
) -> list[Path]:
    """Discover ``*.test.ts(x)`` and ``*.spec.ts(x)`` test files within *project_dir* or *paths*.

    Skips ``node_modules``, ``dist``, ``.vertebra``, ``.git``, and ``.venv`` directories.

    Args:
        project_dir: Project root directory.
        paths: Optional explicit files or subdirectories to search instead of the full project.
        frontend_root: Optional pre-resolved frontend root directory avoiding a second config load.

    Returns:
        Sorted list of unique resolved test file paths.

    Raises:
        FileNotFoundError: If an explicit entry in *paths* does not exist.
    """
    root = project_dir.resolve()
    resolved_frontend = (
        frontend_root if frontend_root is not None else BuildConfig.load(root).resolve_frontend_root(root)
    )
    found: set[Path] = set()

    if paths:
        for raw in paths:
            candidate = Path(raw)
            if candidate.is_absolute():
                resolved = candidate.resolve()
                missing_target = candidate
            else:
                fe_candidate = resolved_frontend / candidate
                resolved = fe_candidate.resolve()
                missing_target = fe_candidate
                if not resolved.exists() and resolved_frontend != root:
                    root_candidate = root / candidate
                    root_resolved = root_candidate.resolve()
                    if root_resolved.exists():
                        resolved = root_resolved
            if not resolved.exists():
                msg = f"JavaScript test path not found: {missing_target}"
                raise FileNotFoundError(msg)
            if resolved.is_file():
                found.add(resolved)
            elif resolved.is_dir():
                _walk_test_files(resolved, found)
    elif resolved_frontend.is_dir():
        _walk_test_files(resolved_frontend, found)

    return sorted(found)


def run_js_test_suite(
    project_dir: Path,
    *,
    paths: Sequence[Path | str] = (),
    runner: JsTestRunnerKind = "auto",
    filter_pattern: str | None = None,
    timeout_ms: int = 5000,
    bail: bool = False,
    threads: int | None = None,
) -> JsTestSuiteOutcome:
    """Discover and execute JavaScript/TypeScript tests using native, Bun, or Node runners.

    Args:
        project_dir: Project root directory.
        paths: Optional explicit test files or directories.
        runner: Runner selection (``"auto"``, ``"native"``, ``"bun"``, or ``"node"``).
        filter_pattern: Optional substring or pattern filtering test case names.
        timeout_ms: Per-test timeout in milliseconds.
        bail: Stop after the first failing test when supported.
        threads: Optional worker thread count for the embedded native runner.

    Returns:
        ``JsTestSuiteOutcome`` describing the completed run.

    Raises:
        ValueError: If *runner* is not one of ``auto``, ``native``, ``bun``, or ``node``.
        RuntimeError: If the requested runner backend is unavailable.
    """
    if runner not in _VALID_RUNNERS:
        valid = ", ".join(sorted(_VALID_RUNNERS))
        msg = f"Unknown JS test runner {runner!r}; expected one of: {valid}"
        raise ValueError(msg)

    root = project_dir.resolve()
    frontend_root = BuildConfig.load(root).resolve_frontend_root(root)
    runner_cwd = frontend_root if frontend_root.is_dir() else root
    test_files = discover_js_test_files(root, paths, frontend_root=frontend_root)
    resolved_runner, backend = _resolve_runner_backend(runner)

    file_strs = tuple(str(path) for path in test_files)
    if not test_files:
        return JsTestSuiteOutcome(
            runner=resolved_runner,
            files=(),
            ok=True,
            exit_code=0,
        )

    if resolved_runner == "native":
        aliases = _resolve_client_aliases(root)
        report = backend.run_js_tests(
            list(file_strs),
            str(runner_cwd),
            aliases=aliases or None,
            filter=filter_pattern,
            timeout_ms=timeout_ms,
            bail=bail,
            threads=threads,
        )
        ok = bool(report.ok)
        return JsTestSuiteOutcome(
            runner="native",
            files=file_strs,
            ok=ok,
            exit_code=0 if ok else 1,
            total=int(report.total),
            passed=int(report.passed),
            failed=int(report.failed),
            skipped=int(report.skipped),
            duration_ms=float(report.duration_ms),
            report=report,
        )

    env = build_node_path_env(frontend_root)
    if resolved_runner == "bun":
        argv = [str(backend), "test"]
        if filter_pattern:
            argv.extend(["--test-name-pattern", filter_pattern])
        if timeout_ms > 0:
            argv.extend(["--timeout", str(timeout_ms)])
        if bail:
            argv.append("--bail")
        argv.extend(file_strs)
        return _run_subprocess_runner("bun", argv, runner_cwd, file_strs, env=env)

    argv = [str(backend), "--test"]
    if filter_pattern:
        argv.extend(["--test-name-pattern", filter_pattern])
    argv.extend(file_strs)
    return _run_subprocess_runner("node", argv, runner_cwd, file_strs, env=env)


def _walk_test_files(directory: Path, output: set[Path]) -> None:
    """Walk *directory* collecting matching JS/TS test files while pruning ignored folders."""
    for current_root, dirnames, filenames in os.walk(directory):
        dirnames[:] = sorted(name for name in dirnames if name not in _SKIP_DIRS)
        root_path = Path(current_root)
        for filename in filenames:
            if filename.endswith(_TEST_SUFFIXES):
                output.add((root_path / filename).resolve())


def _resolve_runner_backend(runner: JsTestRunnerKind) -> tuple[_ResolvedRunner, Any]:
    """Resolve the active runner kind and either the bundler module or executable path."""
    if runner == "native":
        mod = ensure_module("vertebra.build._native", package="vertebra-core[bundler]", extra="bundler")
        return "native", mod

    if runner == "bun":
        bun_bin = shutil.which("bun")
        if not bun_bin:
            raise RuntimeError("Bun test runner requested, but 'bun' was not found on PATH")
        return "bun", bun_bin

    if runner == "node":
        node_bin = shutil.which("node")
        if not node_bin:
            raise RuntimeError("Node test runner requested, but 'node' was not found on PATH")
        return "node", node_bin

    try:
        mod = ensure_module("vertebra.build._native", package="vertebra-core[bundler]", extra="bundler")
        if hasattr(mod, "run_js_tests"):
            return "native", mod
    except ImportError:
        pass

    bun_bin = shutil.which("bun")
    if bun_bin:
        return "bun", bun_bin

    node_bin = shutil.which("node")
    if node_bin:
        return "node", node_bin

    msg = "No JavaScript test runner available (install vertebra-core[bundler], bun, or node)"
    raise RuntimeError(msg)


def _resolve_client_aliases(project_dir: Path) -> dict[str, str]:
    """Resolve ``@vertebra/client`` subpath aliases for embedded QuickJS test execution."""
    synced_client = project_dir / ".vertebra" / "client"
    client_dir: Path | None = None
    if (synced_client / "package.json").is_file():
        client_dir = synced_client
    else:
        bundle_dir = Path(__file__).resolve().parents[1] / "server" / "_js" / "bundle"
        if bundle_dir.is_dir():
            client_dir = bundle_dir
        else:
            client_dir = ImportMapGenerator.sync_wheel_client(project_dir / ".vertebra")

    if client_dir is None:
        return {}

    pkg_json = client_dir / "package.json"
    subpaths = load_client_subpaths(pkg_json if pkg_json.is_file() else None)
    return {
        "@vertebra/client" + ("" if subpath == "." else subpath.removeprefix(".")): str(client_dir / rel_js)
        for subpath, rel_js, _ in subpaths
        if (client_dir / rel_js).is_file()
    }


def _run_subprocess_runner(
    runner: Literal["bun", "node"],
    argv: list[str],
    cwd: Path,
    files: tuple[str, ...],
    env: Mapping[str, str] | None = None,
) -> JsTestSuiteOutcome:
    """Execute an external JS test runner subprocess and capture its outcome."""
    start = time.perf_counter()
    completed = subprocess.run(
        argv,
        cwd=cwd,
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=300,
    )
    duration_ms = (time.perf_counter() - start) * 1000.0
    ok = completed.returncode == 0
    return JsTestSuiteOutcome(
        runner=runner,
        files=files,
        ok=ok,
        exit_code=completed.returncode,
        duration_ms=duration_ms,
        stdout=completed.stdout,
        stderr=completed.stderr,
    )
