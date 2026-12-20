"""Contract tests verifying xdist isolation across integration/extensions suites."""

import ast
from pathlib import Path

_EXTENSIONS_DIR = Path(__file__).resolve().parents[2] / "integration" / "extensions"
_DJANGO_MSSQL_PATH = _EXTENSIONS_DIR / "test_django_mssql_live.py"
_DB2_SYBASE_PATH = _EXTENSIONS_DIR / "test_db2_sybase_extensions_live.py"
_MP_POOL_PATH = _EXTENSIONS_DIR / "test_multiprocess_pool_sharing.py"
_GCP_EMULATORS_PATH = _EXTENSIONS_DIR / "test_gcp_emulators_live.py"


def _is_django_setup_call(node: ast.AST) -> bool:
    """Return True when ``node`` is a ``django.setup(...)`` call."""
    return (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "setup"
        and isinstance(node.func.value, ast.Name)
        and node.func.value.id == "django"
    )


def _is_not_settings_configured(test: ast.expr) -> bool:
    """Return True when ``test`` matches ``not settings.configured``."""
    return (
        isinstance(test, ast.UnaryOp)
        and isinstance(test.op, ast.Not)
        and isinstance(test.operand, ast.Attribute)
        and test.operand.attr == "configured"
        and isinstance(test.operand.value, ast.Name)
        and test.operand.value.id == "settings"
    )


def _collect_django_setup_guard_status(tree: ast.AST) -> list[bool]:
    """Return a list of booleans indicating whether each ``django.setup()`` call is guarded."""
    results: list[bool] = []

    def _walk(node: ast.AST, *, guarded: bool) -> None:
        if _is_django_setup_call(node):
            results.append(guarded)
            return
        if isinstance(node, ast.If):
            _walk(node.test, guarded=guarded)
            body_guarded = guarded or _is_not_settings_configured(node.test)
            for stmt in node.body:
                _walk(stmt, guarded=body_guarded)
            for stmt in node.orelse:
                _walk(stmt, guarded=guarded)
            return
        for child in ast.iter_child_nodes(node):
            _walk(child, guarded=guarded)

    _walk(tree, guarded=False)
    return results


def _has_functools_cache_decorator(tree: ast.AST) -> bool:
    """Return True if any function in ``tree`` is decorated with ``@functools.cache`` or ``@cache``."""
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            for dec in node.decorator_list:
                if isinstance(dec, ast.Name) and dec.id == "cache":
                    return True
                if isinstance(dec, ast.Attribute) and dec.attr == "cache":
                    return True
    return False


def _uses_override_settings(tree: ast.AST) -> bool:
    """Return True if ``tree`` calls ``override_settings(...)``."""
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            if isinstance(node.func, ast.Name) and node.func.id == "override_settings":
                return True
            if isinstance(node.func, ast.Attribute) and node.func.attr == "override_settings":
                return True
    return False


def _imports_unit_private_helper(tree: ast.AST) -> bool:
    """Return True if ``tree`` imports any private helper from ``tests.unit``."""
    return any(
        isinstance(node, ast.ImportFrom)
        and node.module
        and node.module.startswith("tests.unit")
        and "._" in node.module
        for node in ast.walk(tree)
    )


def test_django_mssql_and_db2_sybase_have_no_static_tables_or_cached_models() -> None:
    """Verify ``test_django_mssql_live.py`` and ``test_db2_sybase_extensions_live.py`` isolate all DB objects."""
    django_src = _DJANGO_MSSQL_PATH.read_text(encoding="utf-8")
    django_tree = ast.parse(django_src)
    for forbidden in ("vtb_dj_mssql_", "idx_vtb_dj_mssql_", "vtb_dj_alt_schema"):
        assert forbidden not in django_src, f"Hardcoded identifier {forbidden!r} remains in {_DJANGO_MSSQL_PATH.name}"
    assert not _has_functools_cache_decorator(django_tree)
    assert "unique_table_name" in django_src

    db2_src = _DB2_SYBASE_PATH.read_text(encoding="utf-8")
    for forbidden in (
        "vtb_ext_db2_events",
        "vtb_ext_db2_sessions",
        "vtb_ext_db2_parent_",
        "vtb_ext_db2_child_",
        "VTB_EXT_DB2_SPEC_",
        "vtb_ext_syb_events",
        "vtb_ext_syb_sessions",
        "vtb_ext_syb_spec_",
    ):
        assert forbidden not in db2_src, f"Hardcoded identifier {forbidden!r} remains in {_DB2_SYBASE_PATH.name}"
    assert "unique_table_name" in db2_src


def test_multiprocess_pool_sharing_isolates_tables_and_bind_key() -> None:
    """Verify ``test_multiprocess_pool_sharing.py`` generates unique table names and ``bind_key`` values."""
    src = _MP_POOL_PATH.read_text(encoding="utf-8")
    for forbidden in (
        'bind_key="shared"',
        "bind_key='shared'",
        "mp_postgres_work_log",
        "mp_mysql_work_log",
        "CREATE TABLE work_log",
        "INSERT INTO work_log",
        "FROM work_log",
    ):
        assert forbidden not in src, f"Hardcoded literal {forbidden!r} remains in {_MP_POOL_PATH.name}"
    assert "unique_table_name" in src


def test_integration_django_files_guard_setup_and_use_override_settings() -> None:
    """Verify live Django integration suites guard ``django.setup()`` and scope settings with ``override_settings``."""
    for path in (_DJANGO_MSSQL_PATH, _GCP_EMULATORS_PATH):
        src = path.read_text(encoding="utf-8")
        tree = ast.parse(src)
        guard_statuses = _collect_django_setup_guard_status(tree)
        assert guard_statuses, f"Expected at least one guarded django.setup() call in {path.name}"
        assert all(guard_statuses), f"Unguarded django.setup() call found in {path.name}"
        assert _uses_override_settings(tree), f"Expected override_settings usage in {path.name}"
        assert not _imports_unit_private_helper(tree), f"Unexpected private unit import in {path.name}"

    gcp_src = _GCP_EMULATORS_PATH.read_text(encoding="utf-8")
    assert "unique_table_name" in gcp_src
    assert "uuid.uuid4()" not in gcp_src
