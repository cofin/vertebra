"""Tests for idempotent unit Django bootstrap and per-test settings isolation."""

import ast
from pathlib import Path
from typing import Any, cast

import pytest
from django.apps import apps
from django.conf import settings
from django.db import connections
from django.utils.connection import ConnectionDoesNotExist

from tests.unit.extensions.django._isolation import ensure_django_configured, isolated_django_settings

_TESTS_UNIT_ROOT = Path(__file__).resolve().parents[2]
_MIGRATED_UNIT_FILES: tuple[Path, ...] = (
    _TESTS_UNIT_ROOT / "extensions" / "django" / "test_bigquery_backend.py",
    _TESTS_UNIT_ROOT / "extensions" / "django" / "test_duckdb_backend.py",
    _TESTS_UNIT_ROOT / "extensions" / "django" / "test_mssql_backend.py",
    _TESTS_UNIT_ROOT / "extensions" / "django" / "test_orm.py",
    _TESTS_UNIT_ROOT / "extensions" / "django" / "test_plugin.py",
    _TESTS_UNIT_ROOT / "extensions" / "django" / "test_spanner_backend.py",
    _TESTS_UNIT_ROOT / "extensions" / "django" / "test_tasks.py",
    _TESTS_UNIT_ROOT / "agent" / "mcp" / "test_routes.py",
    _TESTS_UNIT_ROOT / "cli" / "test_plugin_registry.py",
)


def test_ensure_django_configured_is_idempotent() -> None:
    """Calling ensure_django_configured multiple times succeeds without RuntimeError."""
    ensure_django_configured()
    ensure_django_configured(SECRET_KEY="ignored-second-call")

    assert settings.configured is True
    assert apps.ready is True
    assert "vertebra.extensions.django" in settings.INSTALLED_APPS
    assert settings.TASKS["default"]["BACKEND"] == "vertebra.extensions.django.tasks.TaskBackend"


def test_isolated_django_settings_restores_databases_and_connections_on_exception() -> None:
    """Overriding DATABASES restores prior settings and resets connection cache even after an exception."""
    ensure_django_configured()
    original_databases = dict(settings.DATABASES)
    original_default_name = original_databases["default"]["NAME"]
    _ = connections["default"]

    overridden_databases = {
        "default": {
            "ENGINE": "django.db.backends.sqlite3",
            "NAME": "file:vtb_isolated_default?mode=memory&cache=shared",
        },
        "ephemeral_alias": {
            "ENGINE": "django.db.backends.sqlite3",
            "NAME": ":memory:",
        },
    }

    with pytest.raises(RuntimeError, match="boom"), isolated_django_settings(DATABASES=overridden_databases):
        assert settings.DATABASES["default"]["NAME"] == "file:vtb_isolated_default?mode=memory&cache=shared"
        assert connections["default"].settings_dict["NAME"] == "file:vtb_isolated_default?mode=memory&cache=shared"
        assert connections["ephemeral_alias"].settings_dict["NAME"] == ":memory:"
        msg = "boom"
        raise RuntimeError(msg)

    assert settings.DATABASES["default"]["NAME"] == original_default_name
    assert "ephemeral_alias" not in settings.DATABASES
    assert not hasattr(cast("Any", connections)._connections, "ephemeral_alias")
    assert connections["default"].settings_dict["NAME"] == original_default_name
    with pytest.raises(ConnectionDoesNotExist):
        _ = connections["ephemeral_alias"]


def test_isolated_django_settings_restores_non_db_settings_on_exit_and_exception() -> None:
    """Non-database setting overrides roll back cleanly on both normal exit and raised errors."""
    ensure_django_configured()
    original_use_tz = settings.USE_TZ

    with isolated_django_settings(USE_TZ=not original_use_tz, STATIC_URL="/custom-static/"):
        assert settings.USE_TZ is (not original_use_tz)
        assert settings.STATIC_URL == "/custom-static/"

    assert settings.USE_TZ is original_use_tz

    with pytest.raises(ValueError, match="rollback"), isolated_django_settings(USE_TZ=not original_use_tz):
        assert settings.USE_TZ is (not original_use_tz)
        msg = "rollback"
        raise ValueError(msg)

    assert settings.USE_TZ is original_use_tz


def test_migrated_unit_files_have_no_direct_django_configure_or_setup_calls() -> None:
    """All 9 migrated unit files delegate bootstrap to _isolation.py instead of raw configure/setup calls."""
    violations: list[str] = []
    for path in _MIGRATED_UNIT_FILES:
        assert path.exists(), f"Expected migrated file missing: {path}"
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute):
                continue
            attr = node.func.attr
            target = node.func.value
            if isinstance(target, ast.Name):
                if attr == "configure" and "settings" in target.id:
                    violations.append(f"{path.name}:{node.lineno}: {target.id}.configure()")
                elif attr == "setup" and target.id == "django":
                    violations.append(f"{path.name}:{node.lineno}: django.setup()")

    assert violations == []
