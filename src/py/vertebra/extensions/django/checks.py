"""Lightweight Django system checks for Vertebra configuration."""

from __future__ import annotations

import threading
from collections.abc import Mapping
from typing import Any

from vertebra.utils.module_loader import import_optional

__all__ = (
    "check_vertebra_settings",
    "register_django_checks",
)

_HIGH_WSGI_THREAD_THRESHOLD: int = 16
_REGISTER_LOCK = threading.Lock()
_REGISTERED = False


def check_vertebra_settings(app_configs: Any = None, **kwargs: Any) -> list[Any]:
    """Emit warnings for risky thread-pool/connection-age or CORS combinations in Django settings."""
    _ = (app_configs, kwargs)
    checks_mod = import_optional("django.core.checks")
    django_conf = import_optional("django.conf")
    if checks_mod is None or django_conf is None:
        return []
    settings = getattr(django_conf, "settings", None)
    if settings is None or not getattr(settings, "configured", False):
        return []

    warnings_out: list[Any] = []
    warning_cls = checks_mod.Warning

    raw_threads = getattr(settings, "VERTEBRA_WSGI_THREADS", None)
    if raw_threads is None:
        vertebra_cfg = getattr(settings, "VERTEBRA", None)
        if isinstance(vertebra_cfg, Mapping):
            raw_threads = vertebra_cfg.get("wsgi_threads")
        else:
            raw_threads = getattr(vertebra_cfg, "wsgi_threads", None)

    wsgi_threads = 0
    if isinstance(raw_threads, int) and not isinstance(raw_threads, bool):
        wsgi_threads = raw_threads

    databases = getattr(settings, "DATABASES", None)
    if wsgi_threads > _HIGH_WSGI_THREAD_THRESHOLD and isinstance(databases, Mapping):
        for alias, db_cfg in databases.items():
            if not isinstance(db_cfg, Mapping):
                continue
            conn_max_age = db_cfg.get("CONN_MAX_AGE", 0)
            is_persistent = conn_max_age is None or (
                isinstance(conn_max_age, (int, float)) and not isinstance(conn_max_age, bool) and conn_max_age > 0
            )
            if is_persistent:
                warnings_out.append(
                    warning_cls(
                        f"Database alias {alias!r} sets persistent CONN_MAX_AGE={conn_max_age!r} "
                        f"with VERTEBRA_WSGI_THREADS={wsgi_threads}.",
                        hint=(
                            "Set CONN_MAX_AGE=0 when using high WSGI thread counts or route through "
                            "a pooled Vertebra backend to avoid exhausting database connection limits."
                        ),
                        id="vertebra.W001",
                    )
                )

    allow_all = bool(
        getattr(settings, "CORS_ALLOW_ALL_ORIGINS", False) or getattr(settings, "CORS_ORIGIN_ALLOW_ALL", False)
    )
    allow_credentials = bool(getattr(settings, "CORS_ALLOW_CREDENTIALS", False))
    if allow_all and allow_credentials:
        warnings_out.append(
            warning_cls(
                "CORS_ALLOW_ALL_ORIGINS and CORS_ALLOW_CREDENTIALS are both enabled.",
                hint=(
                    "Specify explicit CORS_ALLOWED_ORIGINS or CORS_ALLOWED_ORIGIN_REGEXES when "
                    "CORS_ALLOW_CREDENTIALS=True; Vertebra skips wildcard credentialed CORS offload."
                ),
                id="vertebra.W002",
            )
        )

    return warnings_out


def register_django_checks() -> bool:
    """Register ``check_vertebra_settings`` with ``django.core.checks`` once when Django is installed."""
    global _REGISTERED
    checks_mod = import_optional("django.core.checks")
    if checks_mod is None:
        return False
    with _REGISTER_LOCK:
        if _REGISTERED:
            return True
        tags = getattr(checks_mod, "Tags", None)
        tag = getattr(tags, "security", "security") if tags is not None else "security"
        checks_mod.register(check_vertebra_settings, tag)
        _REGISTERED = True
        return True
