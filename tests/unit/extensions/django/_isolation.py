"""Idempotent Django test bootstrap and per-test settings isolation helpers."""

import contextlib
import warnings
from collections.abc import Iterable, Iterator, Mapping
from typing import Any, cast

import django
from django.apps import apps
from django.conf import settings
from django.db import connections
from django.test import override_settings

DEFAULT_DJANGO_SETTINGS: dict[str, Any] = {
    "SECRET_KEY": "vertebra-unit-test-secret-key",
    "INSTALLED_APPS": [
        "vertebra.extensions.django",
    ],
    "DATABASES": {
        "default": {
            "ENGINE": "django.db.backends.sqlite3",
            "NAME": ":memory:",
        }
    },
    "TASKS": {
        "default": {
            "BACKEND": "vertebra.extensions.django.tasks.TaskBackend",
        }
    },
    "USE_TZ": True,
}


def ensure_django_configured(**defaults: Any) -> None:
    """Configure Django settings and initialize the app registry once per worker process.

    Args:
        **defaults: Optional setting overrides merged over ``DEFAULT_DJANGO_SETTINGS``
            when ``django.conf.settings`` has not yet been configured.
    """
    if not settings.configured:
        merged: dict[str, Any] = {
            **DEFAULT_DJANGO_SETTINGS,
            "INSTALLED_APPS": list(DEFAULT_DJANGO_SETTINGS["INSTALLED_APPS"]),
            "DATABASES": {alias: dict(cfg) for alias, cfg in DEFAULT_DJANGO_SETTINGS["DATABASES"].items()},
            "TASKS": {alias: dict(cfg) for alias, cfg in DEFAULT_DJANGO_SETTINGS["TASKS"].items()},
            **defaults,
        }
        settings.configure(**merged)
    if not apps.ready:
        django.setup()


def _reset_django_connections(aliases: Iterable[str] = ()) -> None:
    """Close and evict cached Django database connections and settings cache."""
    cached_aliases: set[str] = set(aliases)
    if "settings" in connections.__dict__:
        cached_aliases.update(connections.__dict__["settings"].keys())
    conn_handler = cast("Any", connections)
    conn_store = conn_handler._connections
    for alias in cached_aliases:
        conn = getattr(conn_store, alias, None)
        if conn is not None:
            with contextlib.suppress(Exception):
                conn.close()
            delattr(conn_store, alias)
    conn_handler._settings = None
    connections.__dict__.pop("settings", None)


@contextlib.contextmanager
def isolated_django_settings(**overrides: Any) -> Iterator[None]:
    """Apply temporary Django settings overrides and restore connections on exit.

    Args:
        **overrides: Setting key/value pairs forwarded to ``django.test.override_settings``.

    Yields:
        None while the temporary settings override is active.
    """
    ensure_django_configured()
    databases_overridden = "DATABASES" in overrides
    override_aliases: set[str] = set()
    if databases_overridden and isinstance(overrides["DATABASES"], Mapping):
        override_aliases.update(overrides["DATABASES"].keys())
    try:
        with warnings.catch_warnings():
            if databases_overridden:
                warnings.filterwarnings(
                    "ignore",
                    message=r"Overriding setting DATABASES can lead to unexpected behavior\.",
                    category=UserWarning,
                )
            with override_settings(**overrides):
                if databases_overridden:
                    _reset_django_connections(override_aliases)
                try:
                    yield
                finally:
                    if databases_overridden:
                        _reset_django_connections(override_aliases)
    finally:
        if databases_overridden:
            _reset_django_connections(override_aliases)
