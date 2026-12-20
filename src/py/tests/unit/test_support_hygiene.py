"""Static AST hygiene gate and cross-package protocol checks for ``tests._support``."""

import ast
from pathlib import Path

import pytest

from tests._support import assert_conforms_protocol
from tests._support.broker import (
    AsyncRecordingBroker,
    BlockingSyncLeaseSource,
    CancelBrokerDouble,
    EventLoopAsyncBroker,
    FakeRedisStreamClient,
    InMemoryAsyncNotificationSource,
    NoQuarantineBroker,
    RecordingBroker,
    StatefulAsyncQueueStore,
)
from tests._support.sql import (
    ConformingAsyncChangeSource,
    ConformingNotificationSource,
    RecordingAsyncConn,
    RecordingAsyncNativeDriver,
    RecordingSyncConn,
    RecordingSyncNativeDriver,
)
from vertebra.db.driver import AsyncDatabaseDriver, SyncDatabaseDriver
from vertebra.db.driver.capabilities import AsyncChangeSource, AsyncNotificationSource, AsyncQueueStore
from vertebra.extensions.broker import AsyncBrokerLeaseSource, SyncBrokerLeaseSource
from vertebra.framework.queues.backends.resp import AsyncRESPStreamClient
from vertebra.utils.module_loader import ensure_module

TESTS_ROOT = Path(__file__).resolve().parents[1]
SUPPORT_ROOT = TESTS_ROOT / "_support"
POSTGRES_DOUBLES_PREFIX = "tests.unit.db.adapters.postgres._doubles"


def _module_name_for_path(path: Path) -> str:
    """Convert a Python file path under ``src/py/tests`` into its dotted ``tests.*`` module name."""
    rel = path.relative_to(TESTS_ROOT)
    parts = ["tests", *rel.with_suffix("").parts]
    if parts[-1] == "__init__":
        parts = parts[:-1]
    return ".".join(parts)


def _package_parts_for_path(path: Path) -> list[str]:
    """Return the enclosing package path segments for resolving relative imports."""
    rel = path.relative_to(TESTS_ROOT)
    return ["tests", *rel.parent.parts]


def _resolve_import_from(path: Path, node: ast.ImportFrom) -> str:
    """Resolve an ``ast.ImportFrom`` node's module path against ``path``."""
    if node.level == 0:
        return node.module or ""
    pkg_parts = _package_parts_for_path(path)
    ascend = node.level - 1
    base_parts = pkg_parts[: len(pkg_parts) - ascend] if ascend > 0 else pkg_parts
    if node.module:
        return ".".join([*base_parts, node.module])
    return ".".join(base_parts)


def _is_exempt_postgres_doubles(target: str) -> bool:
    """Return whether ``target`` lies within the out-of-scope PostgreSQL wire harness package."""
    return target == POSTGRES_DOUBLES_PREFIX or target.startswith(f"{POSTGRES_DOUBLES_PREFIX}.")


def _is_stale_test_import(target: str) -> bool:
    """Return whether ``target`` references retired ``tests.unit.conftest`` or legacy ``*_doubles`` modules."""
    if not target or _is_exempt_postgres_doubles(target):
        return False
    if target == "tests.unit.conftest" or target.startswith("tests.unit.conftest."):
        return True
    return any(segment.endswith("_doubles") for segment in target.split("."))


def _is_allowed_native_extension(module_path: str) -> bool:
    """Return whether ``module_path`` is an allowlisted Vertebra PyO3 native extension module."""
    parts = module_path.split(".")
    if parts == ["vertebra", "_vertebra"]:
        return True
    if len(parts) >= 3 and parts[0] == "vertebra" and parts[-1] == "_native":
        return all(not segment.startswith("_") for segment in parts[1:-1])
    return False


def _has_private_vertebra_segment(module_path: str) -> bool:
    """Return whether a ``vertebra.*`` module path traverses a non-allowlisted private segment."""
    if module_path != "vertebra" and not module_path.startswith("vertebra."):
        return False
    if _is_allowed_native_extension(module_path):
        return False
    return any(segment.startswith("_") for segment in module_path.split(".")[1:])


def test_zero_legacy_doubles_files_remain_under_tests() -> None:
    """Assert all 20 legacy ``*_doubles.py`` files are retired while ``postgres/_doubles/`` stays intact."""
    remaining = sorted(
        path.relative_to(TESTS_ROOT).as_posix()
        for path in TESTS_ROOT.rglob("*.py")
        if path.name.endswith("_doubles.py")
    )
    assert remaining == [], f"Retired *_doubles.py modules must not exist under src/py/tests: {remaining}"
    assert not (TESTS_ROOT / "unit" / "conftest.py").exists()
    assert (TESTS_ROOT / "unit" / "db" / "adapters" / "postgres" / "_doubles" / "__init__.py").is_file()


def test_zero_stale_doubles_or_unit_conftest_imports() -> None:
    """Assert no test module imports ``tests.unit.conftest`` or retired ``*_doubles`` modules."""
    violations: list[str] = []
    for path in sorted(TESTS_ROOT.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        rel = path.relative_to(TESTS_ROOT).as_posix()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                violations.extend(
                    f"{rel}:{node.lineno}: import {alias.name}"
                    for alias in node.names
                    if _is_stale_test_import(alias.name)
                )
            elif isinstance(node, ast.ImportFrom):
                resolved = _resolve_import_from(path, node)
                if _is_stale_test_import(resolved):
                    violations.append(f"{rel}:{node.lineno}: from {resolved} import ...")
                    continue
                violations.extend(
                    f"{rel}:{node.lineno}: from {resolved} import {alias.name}"
                    for alias in node.names
                    if _is_stale_test_import(f"{resolved}.{alias.name}" if resolved else alias.name)
                )
    assert violations == [], "Stale test imports found:\n" + "\n".join(violations)


def test_support_modules_import_cleanly_and_only_use_public_vertebra_imports() -> None:
    """Assert every ``_support`` module imports cleanly and avoids private Python production imports."""
    support_files = sorted(SUPPORT_ROOT.rglob("*.py"))
    assert support_files, "Expected test support modules under src/py/tests/_support"

    violations: list[str] = []
    for path in support_files:
        module_name = _module_name_for_path(path)
        imported = ensure_module(module_name)
        assert imported.__name__ == module_name

        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        rel = path.relative_to(TESTS_ROOT).as_posix()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                violations.extend(
                    f"{rel}:{node.lineno}: import {alias.name}"
                    for alias in node.names
                    if _has_private_vertebra_segment(alias.name)
                )
            elif isinstance(node, ast.ImportFrom):
                resolved = _resolve_import_from(path, node)
                if resolved != "vertebra" and not resolved.startswith("vertebra."):
                    continue
                if _has_private_vertebra_segment(resolved):
                    violations.append(f"{rel}:{node.lineno}: from {resolved} import ...")
                    continue
                violations.extend(
                    f"{rel}:{node.lineno}: from {resolved} import {alias.name}"
                    for alias in node.names
                    if alias.name.startswith("_") and not _is_allowed_native_extension(f"{resolved}.{alias.name}")
                )

    assert violations == [], "Private vertebra imports in _support:\n" + "\n".join(violations)


def test_cross_package_support_doubles_conform_to_public_protocols() -> None:
    """Verify broker, queue, notification, change-source, and SQL driver doubles satisfy public protocols."""
    assert_conforms_protocol(RecordingBroker(), SyncBrokerLeaseSource)
    assert_conforms_protocol(BlockingSyncLeaseSource(), SyncBrokerLeaseSource)
    assert_conforms_protocol(AsyncRecordingBroker(), AsyncBrokerLeaseSource)
    assert_conforms_protocol(CancelBrokerDouble(), AsyncBrokerLeaseSource)
    assert_conforms_protocol(EventLoopAsyncBroker(), AsyncBrokerLeaseSource)
    assert_conforms_protocol(FakeRedisStreamClient(), AsyncRESPStreamClient)
    assert_conforms_protocol(InMemoryAsyncNotificationSource(), AsyncNotificationSource)
    assert_conforms_protocol(StatefulAsyncQueueStore(), AsyncQueueStore)

    assert_conforms_protocol(ConformingNotificationSource(), AsyncNotificationSource)
    assert_conforms_protocol(ConformingAsyncChangeSource(), AsyncChangeSource)
    assert_conforms_protocol(RecordingSyncNativeDriver(), SyncDatabaseDriver)
    assert_conforms_protocol(RecordingSyncConn(), SyncDatabaseDriver)
    assert_conforms_protocol(RecordingAsyncNativeDriver(), AsyncDatabaseDriver)
    assert_conforms_protocol(RecordingAsyncConn(), AsyncDatabaseDriver)

    with pytest.raises(AssertionError, match="SyncBrokerLeaseSource"):
        assert_conforms_protocol(NoQuarantineBroker(), SyncBrokerLeaseSource)
    with pytest.raises(AssertionError, match="AsyncBrokerLeaseSource"):
        assert_conforms_protocol(NoQuarantineBroker(), AsyncBrokerLeaseSource)
