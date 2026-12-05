"""Django Cloud Spanner DatabaseWrapper over vertebra.db.dbapi with LeaseBroker."""

from __future__ import annotations

import functools
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, Self

from vertebra.db.adapters.spanner import SpannerConfig
from vertebra.db.dbapi import SyncDBAPIConnection, SyncDBAPIModule
from vertebra.extensions.django.db.backends import DatabaseWrapperMixin
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from django.db.backends.base.base import BaseDatabaseWrapper
    from django.db.backends.base.client import BaseDatabaseClient
    from django.db.backends.base.creation import BaseDatabaseCreation
    from django.db.backends.base.features import BaseDatabaseFeatures
    from django.db.backends.base.introspection import BaseDatabaseIntrospection
    from django.db.backends.base.operations import BaseDatabaseOperations
    from django.db.backends.base.schema import BaseDatabaseSchemaEditor
else:
    BaseDatabaseWrapper = ensure_module("django.db.backends.base.base", package="django").BaseDatabaseWrapper
    BaseDatabaseClient = ensure_module("django.db.backends.base.client", package="django").BaseDatabaseClient
    BaseDatabaseCreation = ensure_module("django.db.backends.base.creation", package="django").BaseDatabaseCreation
    BaseDatabaseFeatures = ensure_module("django.db.backends.base.features", package="django").BaseDatabaseFeatures
    BaseDatabaseIntrospection = ensure_module(
        "django.db.backends.base.introspection", package="django"
    ).BaseDatabaseIntrospection
    BaseDatabaseOperations = ensure_module(
        "django.db.backends.base.operations", package="django"
    ).BaseDatabaseOperations
    BaseDatabaseSchemaEditor = ensure_module(
        "django.db.backends.base.schema", package="django"
    ).BaseDatabaseSchemaEditor

__all__ = ("DatabaseWrapper", "SpannerCursorWrapper")


@functools.lru_cache(maxsize=2048)
def _format_to_spanner(sql: str) -> tuple[str, int]:
    """Translate unquoted ``%s`` placeholders to Spanner ``@p0``, ``@p1``, ... and unescape ``%%``."""
    if "%" not in sql:
        return sql, 0
    out: list[str] = []
    length = len(sql)
    idx = 0
    param_index = 0
    while idx < length:
        ch = sql[idx]
        if ch == "-" and idx + 1 < length and sql[idx + 1] == "-":
            nl = sql.find("\n", idx + 2)
            end = length if nl == -1 else nl + 1
            out.append(sql[idx:end])
            idx = end
            continue
        if ch == "#":
            nl = sql.find("\n", idx + 1)
            end = length if nl == -1 else nl + 1
            out.append(sql[idx:end])
            idx = end
            continue
        if ch == "/" and idx + 1 < length and sql[idx + 1] == "*":
            close_idx = sql.find("*/", idx + 2)
            end = length if close_idx == -1 else close_idx + 2
            out.append(sql[idx:end])
            idx = end
            continue
        if ch in ("'", '"', "`"):
            quote_ch = ch
            out.append(quote_ch)
            idx += 1
            while idx < length:
                c = sql[idx]
                if c == "\\" and quote_ch != "`" and idx + 1 < length:
                    out.append(c)
                    idx += 1
                    out.append(sql[idx])
                    idx += 1
                    continue
                if c == quote_ch:
                    out.append(c)
                    if idx + 1 < length and sql[idx + 1] == quote_ch:
                        idx += 1
                        out.append(quote_ch)
                        idx += 1
                        continue
                    idx += 1
                    break
                if c == "%" and quote_ch != "`" and idx + 1 < length and sql[idx + 1] == "%":
                    out.append("%")
                    idx += 2
                    continue
                out.append(c)
                idx += 1
            continue
        if ch == "%" and idx + 1 < length:
            nxt = sql[idx + 1]
            if nxt == "s":
                out.append(f"@p{param_index}")
                param_index += 1
                idx += 2
                continue
            if nxt == "%":
                out.append("%")
                idx += 2
                continue
        out.append(ch)
        idx += 1
    return "".join(out), param_index


def _bind_spanner_args(args: Any, count: int) -> Any:
    """Convert positional sequence arguments into ``{p0: ..., p1: ...}`` bindings."""
    if args is None:
        return ()
    if isinstance(args, Mapping) or count == 0:
        return args
    if isinstance(args, Sequence) and not isinstance(args, (str, bytes, bytearray)):
        return {f"p{i}": val for i, val in enumerate(args)}
    return args


class SpannerCursorWrapper:
    """Cursor wrapper translating Django ``%s`` placeholders to Spanner ``@p0`` named binds."""

    def __init__(self, cursor: Any) -> None:
        """Initialize cursor wrapper with underlying DBAPI cursor."""
        self.cursor = cursor

    def execute(self, query: str, args: Any = None) -> Any:
        """Execute query with translated ``@pN`` placeholders."""
        if args is None:
            return self.cursor.execute(query)
        translated, count = _format_to_spanner(query)
        return self.cursor.execute(translated, _bind_spanner_args(args, count))

    def executemany(self, query: str, args: Any) -> Any:
        """Execute multiple parameter sets with translated ``@pN`` placeholders."""
        translated, count = _format_to_spanner(query)
        bound = [_bind_spanner_args(row, count) for row in args] if count > 0 else args
        return self.cursor.executemany(translated, bound)

    def __getattr__(self, name: str) -> Any:
        """Delegate attribute lookup to underlying cursor."""
        return getattr(self.cursor, name)

    def __iter__(self) -> Any:
        """Iterate over result rows."""
        return iter(self.cursor)

    def __enter__(self) -> Self:
        """Enter cursor context."""
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Exit cursor context and close cursor."""
        self.cursor.close()


class DatabaseWrapper(DatabaseWrapperMixin, BaseDatabaseWrapper):
    """Django Cloud Spanner database wrapper backed by Vertebra native driver and LeaseBroker."""

    vendor: str = "spanner"
    display_name: str = "Cloud Spanner (Vertebra)"
    driver_scheme: str = "spanner"
    Database: Any = SyncDBAPIModule(paramstyle="named")
    SchemaEditorClass = BaseDatabaseSchemaEditor
    client_class = BaseDatabaseClient
    creation_class = BaseDatabaseCreation
    features_class = BaseDatabaseFeatures
    introspection_class = BaseDatabaseIntrospection
    ops_class = BaseDatabaseOperations

    def __init__(self, settings_dict: dict[str, Any], alias: str = "default") -> None:
        """Initialize Cloud Spanner DatabaseWrapper with settings dictionary and alias."""
        ensure_module("django_spanner.base", package="django-google-spanner")
        BaseDatabaseWrapper.__init__(self, settings_dict, alias=alias)
        DatabaseWrapperMixin.__init__(self, settings_dict, alias=alias)

    def get_connection_params(self) -> dict[str, Any]:
        """Build ``SpannerConfig`` from Django ``DATABASES`` settings, preserving the shared broker."""
        options = dict(self.settings_dict.get("OPTIONS") or {})
        dsn = str(options.get("dsn") or "")
        name = str(self.settings_dict.get("NAME") or "")
        broker = self._broker if self._share_pool else None
        if dsn:
            cfg = SpannerConfig.from_dsn(dsn, broker=broker)
        elif name.startswith("projects/"):
            cfg = SpannerConfig.from_dsn(f"spanner://{name}", broker=broker)
        else:
            project_id = str(options.get("project_id") or self.settings_dict.get("PROJECT") or "test-project")
            instance_id = str(options.get("instance_id") or self.settings_dict.get("INSTANCE") or "test-instance")
            db_name = name or str(options.get("database_id") or "test-db")
            dialect_raw = str(options.get("dialect") or self.settings_dict.get("DIALECT") or "googlesql").lower()
            database_role = options.get("database_role")
            endpoint = str(
                options.get("endpoint")
                or (
                    f"http://{self.settings_dict.get('HOST', 'localhost')}:{self.settings_dict.get('PORT', 9010)}"
                    if self.settings_dict.get("HOST") not in {"localhost", "", None} and self.settings_dict.get("PORT")
                    else "https://spanner.googleapis.com"
                )
            )
            cfg = SpannerConfig(
                project_id=project_id,
                instance_id=instance_id,
                database_id=db_name,
                dialect="spangres" if dialect_raw in {"spangres", "postgresql", "pg"} else "googlesql",
                database_role=str(database_role) if database_role is not None else None,
                endpoint=endpoint,
                broker=broker,
            )
        return {"config": cfg}

    def get_new_connection(self, conn_params: Mapping[str, Any]) -> SyncDBAPIConnection:
        """Open a native SyncDBAPIConnection using SpannerConfig."""
        cfg = conn_params["config"]
        conn = SyncDBAPIConnection(cfg)
        conn.autocommit = True
        return conn

    def create_cursor(self, name: str | None = None) -> Any:
        """Create and return a DBAPI cursor translating ``%s`` placeholders to ``@p0`` binds."""
        _ = name
        return SpannerCursorWrapper(self.connection.cursor())

    def _set_autocommit(self, autocommit: bool) -> None:
        """Set autocommit on the underlying connection."""
        with self.wrap_database_errors:
            self.connection.autocommit = autocommit

    def is_usable(self) -> bool:
        """Verify connection liveness with a ping."""
        if self.connection is None or getattr(self.connection, "closed", True):
            return False
        try:
            with self.connection.cursor() as cur:
                cur.execute("SELECT 1")
            return True
        except Exception:
            return False
