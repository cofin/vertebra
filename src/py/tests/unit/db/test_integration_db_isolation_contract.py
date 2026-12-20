"""Contract tests verifying xdist isolation across integration database test suites."""

import ast
import re
from pathlib import Path
from typing import Any

import pytest
from msgspec import structs

from tests._identifiers import make_unique_identifier
from tests.integration.db.test_driver_conformance import (
    ENGINE_SPECS,
    EngineConformanceSpec,
    _drop_conformance_tables_async,
    _drop_conformance_tables_sync,
)
from vertebra.db import DatabaseError
from vertebra.db.adapters.oracle import AsyncOracleDriver, SyncOracleDriver
from vertebra.db.adapters.spanner import AsyncSpannerDriver, SyncSpannerDriver
from vertebra.db.adapters.sybase import AsyncSybaseDriver, SyncSybaseDriver

_INTEGRATION_DB_DIR = Path(__file__).resolve().parents[2] / "integration" / "db"
_FLAGGED_FILES: tuple[str, ...] = (
    "test_driver_conformance.py",
    "test_oracle_native.py",
    "test_mssql_native.py",
    "test_mysql_native.py",
    "test_db2_native.py",
    "test_sybase_native.py",
)
_FORBIDDEN_LITERAL_PATTERN = re.compile(
    r"(?:vtb_conformance_(?:items|types)|vtb_ora_|vtb_aq_|vtb_live_)",
    re.IGNORECASE,
)
_ALLOWED_SPEC_FIELD_DEFAULTS = frozenset({"items_table", "types_table"})
_DEFAULT_AQ_PREFIX = "VTB_AQ_"


def _collect_docstring_node_ids(tree: ast.AST) -> set[int]:
    """Return AST node ids of module, class, function, and attribute docstrings."""
    docstring_ids: set[int] = set()
    for node in ast.walk(tree):
        body = getattr(node, "body", None)
        if not isinstance(body, list) or not body:
            continue
        for idx, stmt in enumerate(body):
            if (
                isinstance(stmt, ast.Expr)
                and isinstance(stmt.value, ast.Constant)
                and isinstance(stmt.value.value, str)
                and (idx == 0 or isinstance(body[idx - 1], ast.AnnAssign))
            ):
                docstring_ids.add(id(stmt.value))
    return docstring_ids


def _collect_allowed_spec_default_ids(tree: ast.AST) -> set[int]:
    """Return AST node ids for `EngineConformanceSpec` field defaults `items_table` and `types_table`."""
    allowed_ids: set[int] = set()
    for node in ast.walk(tree):
        if not isinstance(node, ast.ClassDef) or node.name != "EngineConformanceSpec":
            continue
        for stmt in node.body:
            if (
                isinstance(stmt, ast.AnnAssign)
                and isinstance(stmt.target, ast.Name)
                and stmt.target.id in _ALLOWED_SPEC_FIELD_DEFAULTS
                and stmt.value is not None
            ):
                allowed_ids.add(id(stmt.value))
    return allowed_ids


def _collect_allowed_aq_prefix_ids(tree: ast.AST) -> set[int]:
    """Return AST node ids where the default ``VTB_AQ_`` prefix is paired with a dynamic queue suffix or kwarg."""
    allowed_ids: set[int] = set()
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.keyword)
            and node.arg == "queue_prefix"
            and isinstance(node.value, ast.Constant)
            and node.value.value == _DEFAULT_AQ_PREFIX
        ):
            allowed_ids.add(id(node.value))
        elif (
            isinstance(node, ast.JoinedStr)
            and len(node.values) >= 2
            and isinstance(node.values[0], ast.Constant)
            and node.values[0].value == _DEFAULT_AQ_PREFIX
            and isinstance(node.values[1], ast.FormattedValue)
            and not isinstance(node.values[1].value, ast.Constant)
        ):
            allowed_ids.add(id(node.values[0]))
    return allowed_ids


def _find_forbidden_object_literals(source: str, filename: str) -> list[str]:
    """Return hardcoded DDL/DML table, proc, or AQ queue literal violations in ``source``."""
    tree = ast.parse(source, filename=filename)
    ignored_ids = (
        _collect_docstring_node_ids(tree)
        | _collect_allowed_spec_default_ids(tree)
        | _collect_allowed_aq_prefix_ids(tree)
    )
    violations: list[str] = []
    for node in ast.walk(tree):
        if id(node) in ignored_ids:
            continue
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            match = _FORBIDDEN_LITERAL_PATTERN.search(node.value)
            if match is not None:
                violations.append(f"{filename}:{node.lineno}: matched {match.group(0)!r} in {node.value!r}")
    return violations


@pytest.mark.parametrize("filename", _FLAGGED_FILES)
def test_integration_db_files_contain_no_hardcoded_object_literals(filename: str) -> None:
    """All 6 flagged integration DB suites contain zero hardcoded DDL/DML table, proc, or AQ queue names."""
    source_path = _INTEGRATION_DB_DIR / filename
    source = source_path.read_text(encoding="utf-8")
    assert _find_forbidden_object_literals(source, filename) == []


@pytest.mark.parametrize(
    ("snippet", "expect_violation"),
    [
        ('OracleNotifyConfig(queue_prefix="VTB_AQ_")\n', False),
        ('qname = f"VTB_AQ_{suffix}"\n', False),
        ('qname = "VTB_AQ_NATIVE_Q"\n', True),
        ('qname = "VTB_AQ_"\n', True),
        ("qname = f\"VTB_AQ_{'STATIC'}\"\n", True),
        ('qname = f"VTB_AQ_STATIC_{suffix}"\n', True),
    ],
)
def test_aq_prefix_contract_allows_default_prefix_only_with_dynamic_name(
    snippet: str,
    expect_violation: bool,
) -> None:
    """Default ``VTB_AQ_`` is permitted for ``queue_prefix`` and dynamic f-strings, not static queue names."""
    violations = _find_forbidden_object_literals(snippet, "sample.py")
    assert bool(violations) is expect_violation


@pytest.mark.parametrize("spec", ENGINE_SPECS, ids=[s.engine for s in ENGINE_SPECS])
def test_engine_conformance_spec_renders_unique_ddl_templates(spec: EngineConformanceSpec) -> None:
    """Every `EngineConformanceSpec` renders unique table names into both DDL templates and stays frozen."""
    items_table = make_unique_identifier("vtb_gw0", "ci", max_len=30)
    types_table = make_unique_identifier("vtb_gw0", "ct", max_len=30)
    cloned = structs.replace(spec, items_table=items_table, types_table=types_table)

    items_ddl = cloned.render_items_ddl()
    types_ddl = cloned.render_types_ddl()

    assert items_table in items_ddl
    assert types_table in types_ddl
    assert "{table}" not in items_ddl
    assert "{table}" not in types_ddl
    assert "vtb_conformance_items" not in items_ddl
    assert "vtb_conformance_types" not in types_ddl

    if cloned.duplicate_or_constraint_sql is not None:
        template_sql, _ = cloned.duplicate_or_constraint_sql
        rendered_sql = template_sql.format(table=items_table)
        assert items_table in rendered_sql
        assert "vtb_conformance_items" not in rendered_sql

    cloned_any: Any = cloned
    with pytest.raises(AttributeError):
        cloned_any.items_table = "mutated"


def test_drop_conformance_tables_sync_uses_dialect_statements_and_suppresses_errors() -> None:
    """Sync teardown uses dialect-specific drop statements and suppresses missing-table errors."""
    spec = structs.replace(
        ENGINE_SPECS[0],
        items_table="vtb_gw1_ci_a1b2c3",
        types_table="vtb_gw1_ct_d4e5f6",
    )

    class _FakeOracle(SyncOracleDriver):
        def __init__(self) -> None:
            self.statements: list[str] = []

        def execute(self, sql: str, *_args: Any, **_kwargs: Any) -> int:
            self.statements.append(sql)
            raise DatabaseError("missing table")

    class _FakeSybase(SyncSybaseDriver):
        def __init__(self) -> None:
            self.statements: list[str] = []

        def execute(self, sql: str, *_args: Any, **_kwargs: Any) -> int:
            self.statements.append(sql)
            return 0

    class _FakeSpanner(SyncSpannerDriver):
        def __init__(self) -> None:
            self.ddl_batches: list[list[str]] = []

        def update_ddl(self, statements: Any, *_args: Any, **_kwargs: Any) -> str:
            self.ddl_batches.append(list(statements))
            raise DatabaseError("missing table")

    oracle_drv = _FakeOracle()
    _drop_conformance_tables_sync(oracle_drv, spec)
    assert oracle_drv.statements == [
        "DROP TABLE IF EXISTS vtb_gw1_ci_a1b2c3 PURGE",
        "DROP TABLE IF EXISTS vtb_gw1_ct_d4e5f6 PURGE",
    ]

    sybase_drv = _FakeSybase()
    _drop_conformance_tables_sync(sybase_drv, spec)
    assert sybase_drv.statements == [
        "IF OBJECT_ID('vtb_gw1_ci_a1b2c3') IS NOT NULL DROP TABLE vtb_gw1_ci_a1b2c3",
        "IF OBJECT_ID('vtb_gw1_ct_d4e5f6') IS NOT NULL DROP TABLE vtb_gw1_ct_d4e5f6",
    ]

    spanner_drv = _FakeSpanner()
    _drop_conformance_tables_sync(spanner_drv, spec)
    assert spanner_drv.ddl_batches == [
        [
            "DROP TABLE IF EXISTS vtb_gw1_ci_a1b2c3",
            "DROP TABLE IF EXISTS vtb_gw1_ct_d4e5f6",
        ]
    ]


async def test_drop_conformance_tables_async_uses_dialect_statements_and_suppresses_errors() -> None:
    """Async teardown uses dialect-specific drop statements and suppresses missing-table errors."""
    spec = structs.replace(
        ENGINE_SPECS[0],
        items_table="vtb_gw2_ci_112233",
        types_table="vtb_gw2_ct_445566",
    )

    class _FakeAsyncOracle(AsyncOracleDriver):
        def __init__(self) -> None:
            self.statements: list[str] = []

        async def execute(self, sql: str, *_args: Any, **_kwargs: Any) -> int:
            self.statements.append(sql)
            raise DatabaseError("missing table")

    class _FakeAsyncSybase(AsyncSybaseDriver):
        def __init__(self) -> None:
            self.statements: list[str] = []

        async def execute(self, sql: str, *_args: Any, **_kwargs: Any) -> int:
            self.statements.append(sql)
            return 0

    class _FakeAsyncSpanner(AsyncSpannerDriver):
        def __init__(self) -> None:
            self.ddl_batches: list[list[str]] = []

        async def update_ddl(self, statements: Any, *_args: Any, **_kwargs: Any) -> str:
            self.ddl_batches.append(list(statements))
            raise DatabaseError("missing table")

    oracle_drv = _FakeAsyncOracle()
    await _drop_conformance_tables_async(oracle_drv, spec)
    assert oracle_drv.statements == [
        "DROP TABLE IF EXISTS vtb_gw2_ci_112233 PURGE",
        "DROP TABLE IF EXISTS vtb_gw2_ct_445566 PURGE",
    ]

    sybase_drv = _FakeAsyncSybase()
    await _drop_conformance_tables_async(sybase_drv, spec)
    assert sybase_drv.statements == [
        "IF OBJECT_ID('vtb_gw2_ci_112233') IS NOT NULL DROP TABLE vtb_gw2_ci_112233",
        "IF OBJECT_ID('vtb_gw2_ct_445566') IS NOT NULL DROP TABLE vtb_gw2_ct_445566",
    ]

    spanner_drv = _FakeAsyncSpanner()
    await _drop_conformance_tables_async(spanner_drv, spec)
    assert spanner_drv.ddl_batches == [
        [
            "DROP TABLE IF EXISTS vtb_gw2_ci_112233",
            "DROP TABLE IF EXISTS vtb_gw2_ct_445566",
        ]
    ]
