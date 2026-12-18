"""Django Cloud Spanner DatabaseWrapper over vertebra.db.dbapi with LeaseBroker."""

import functools
from collections.abc import Mapping, Sequence
from functools import cached_property
from typing import TYPE_CHECKING, Any, Final, Literal, cast
from urllib.parse import parse_qs, urlsplit, urlunsplit

from vertebra.db.adapters.spanner import SpannerConfig
from vertebra.db.dbapi import SyncDBAPIConnection, SyncDBAPIModule
from vertebra.extensions.django.db.backends import (
    DatabaseWrapperMixin,
    _FormatCursorWrapper,
    _NamedFormatCursorWrapper,
)
from vertebra.extensions.django.db.backends.spanner.introspection import SpannerIntrospection
from vertebra.extensions.django.db.backends.spanner.operations import SpannerOperations
from vertebra.extensions.django.db.backends.spanner.schema import SpannerSchemaEditor
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Iterable

    from django.db.backends.base.base import BaseDatabaseWrapper
    from django.db.backends.base.client import BaseDatabaseClient
    from django.db.backends.base.creation import BaseDatabaseCreation
    from django.db.backends.base.features import BaseDatabaseFeatures
    from django.db.backends.base.validation import BaseDatabaseValidation
else:
    BaseDatabaseWrapper = ensure_module("django.db.backends.base.base", package="django").BaseDatabaseWrapper
    BaseDatabaseClient = ensure_module("django.db.backends.base.client", package="django").BaseDatabaseClient
    BaseDatabaseCreation = ensure_module("django.db.backends.base.creation", package="django").BaseDatabaseCreation
    BaseDatabaseFeatures = ensure_module("django.db.backends.base.features", package="django").BaseDatabaseFeatures
    BaseDatabaseValidation = ensure_module(
        "django.db.backends.base.validation", package="django"
    ).BaseDatabaseValidation

__all__ = (
    "DatabaseWrapper",
    "SpangresCursorWrapper",
    "SpannerClient",
    "SpannerCreation",
    "SpannerCursorWrapper",
    "SpannerFeatures",
    "SpannerValidation",
)

_SPANGRES_DIALECT_ALIASES: Final[frozenset[str]] = frozenset({"spangres", "postgresql", "postgres", "pg"})
_SPANGRES_DSN_PREFIXES: Final[tuple[str, ...]] = ("spangres://", "spanner+spangres://", "spangres+")

_GOOGLESQL_DATA_TYPES: Final[dict[str, str]] = {
    "AutoField": "INT64",
    "BigAutoField": "INT64",
    "SmallAutoField": "INT64",
    "IntegerField": "INT64",
    "BigIntegerField": "INT64",
    "SmallIntegerField": "INT64",
    "PositiveIntegerField": "INT64",
    "PositiveBigIntegerField": "INT64",
    "PositiveSmallIntegerField": "INT64",
    "BooleanField": "BOOL",
    "CharField": "STRING(%(max_length)s)",
    "FileField": "STRING(%(max_length)s)",
    "FilePathField": "STRING(%(max_length)s)",
    "SlugField": "STRING(%(max_length)s)",
    "TextField": "STRING(MAX)",
    "BinaryField": "BYTES(MAX)",
    "DateField": "DATE",
    "DateTimeField": "TIMESTAMP",
    "TimeField": "STRING(32)",
    "DecimalField": "NUMERIC",
    "DurationField": "INT64",
    "FloatField": "FLOAT64",
    "IPAddressField": "STRING(15)",
    "GenericIPAddressField": "STRING(39)",
    "JSONField": "JSON",
    "UUIDField": "STRING(36)",
}

_SPANGRES_DATA_TYPES: Final[dict[str, str]] = {
    "AutoField": "bigint",
    "BigAutoField": "bigint",
    "SmallAutoField": "bigint",
    "IntegerField": "bigint",
    "BigIntegerField": "bigint",
    "SmallIntegerField": "bigint",
    "PositiveIntegerField": "bigint",
    "PositiveBigIntegerField": "bigint",
    "PositiveSmallIntegerField": "bigint",
    "BooleanField": "boolean",
    "CharField": "varchar(%(max_length)s)",
    "FileField": "varchar(%(max_length)s)",
    "FilePathField": "varchar(%(max_length)s)",
    "SlugField": "varchar(%(max_length)s)",
    "TextField": "text",
    "BinaryField": "bytea",
    "DateField": "date",
    "DateTimeField": "timestamptz",
    "TimeField": "varchar(32)",
    "DecimalField": "numeric",
    "DurationField": "bigint",
    "FloatField": "double precision",
    "IPAddressField": "varchar(15)",
    "GenericIPAddressField": "varchar(39)",
    "JSONField": "jsonb",
    "UUIDField": "varchar(36)",
}


class SpannerCursorWrapper(_NamedFormatCursorWrapper):
    """Cursor wrapper translating Django ``%s`` placeholders to Spanner GoogleSQL ``@p0`` named binds."""

    __slots__ = ()

    _param_prefix = "p"

    def _translate_sql(self, query: str) -> tuple[str, int]:
        return _format_to_spanner(query)


class SpangresCursorWrapper(_FormatCursorWrapper):
    """Cursor wrapper translating Django ``%s`` placeholders to 1-based Spangres ``$1`` binds."""

    __slots__ = ()

    def execute(self, query: str, args: Any = None) -> Any:
        """Execute query with ``$1, $2, ...`` placeholders and ``p1, p2, ...`` parameter bindings."""
        if args is None:
            return self.cursor.execute(query)
        translated, count = _format_to_spangres(query)
        return self.cursor.execute(translated, _bind_spangres_args(args, count))

    def executemany(self, query: str, args: Any) -> Any:
        """Execute multiple parameter sets with ``$1, $2, ...`` placeholders and ``p1, p2, ...`` bindings."""
        translated, count = _format_to_spangres(query)
        if count > 0:
            keys = _spangres_param_keys(count)
            bound = [
                dict(zip(keys, row, strict=True))
                if type(row) in (tuple, list) and len(row) == count
                else _bind_spangres_args(row, count)
                for row in args
            ]
        else:
            bound = args
        return self.cursor.executemany(translated, bound)


class SpannerClient(BaseDatabaseClient):
    """CLI client adapter invoking ``gcloud spanner`` for Cloud Spanner databases."""

    executable_name: str | None = "gcloud"

    @classmethod
    def settings_to_cmd_args_env(
        cls,
        settings_dict: dict[str, Any],
        parameters: "Iterable[str]",
    ) -> tuple[list[str], dict[str, str] | None]:
        """Build ``gcloud spanner databases execute-sql`` command arguments from settings."""
        options = dict(settings_dict.get("OPTIONS") or {})
        project_id = str(options.get("project_id") or settings_dict.get("PROJECT") or "")
        instance_id = str(options.get("instance_id") or settings_dict.get("INSTANCE") or "")
        database_id = str(settings_dict.get("NAME") or options.get("database_id") or "")
        args = [cls.executable_name or "gcloud", "spanner", "databases", "execute-sql", database_id]
        if instance_id:
            args.extend(["--instance", instance_id])
        if project_id:
            args.extend(["--project", project_id])
        args.extend(parameters)
        return args, None


class SpannerValidation(BaseDatabaseValidation):
    """Model and field validation hooks for Cloud Spanner."""


class SpannerCreation(BaseDatabaseCreation):
    """Test database lifecycle adapter for Cloud Spanner."""

    def _create_test_db(self, verbosity: int, autoclobber: bool, keepdb: bool = False) -> str:
        """Return the configured test database identifier without issuing unsupported SQL DDL."""
        _ = verbosity, autoclobber, keepdb
        test_settings = self.connection.settings_dict.get("TEST") or {}
        if test_settings.get("NAME"):
            return str(test_settings["NAME"])
        name = str(self.connection.settings_dict.get("NAME") or "spanner")
        return f"test_{name}"

    def _destroy_test_db(self, test_database_name: str, verbosity: int) -> None:
        """Close the active connection when tearing down a Cloud Spanner test database."""
        _ = test_database_name, verbosity
        self.connection.close()


class SpannerFeatures(BaseDatabaseFeatures):
    """Cloud Spanner capability flags shared across GoogleSQL and Spangres dialects."""

    uses_savepoints: bool = False
    can_rollback_ddl: bool = False
    supports_foreign_keys: bool = True
    can_return_columns_from_insert: bool = True
    can_return_rows_from_bulk_insert: bool = True
    has_native_json_field: bool = True
    supports_paramstyle_pyformat: bool = False
    requires_literal_defaults: bool = True
    supports_ignore_conflicts: bool = False
    implied_column_null: bool = True

    def __init__(self, connection: Any) -> None:
        """Initialize Cloud Spanner capability flags with dialect-specific nullability."""
        super().__init__(connection)
        self.implied_column_null = getattr(connection, "dialect", "googlesql") != "spangres"

    @cached_property
    def supports_transactions(self) -> bool:
        """Cloud Spanner supports ACID read-write DML transactions."""
        return True


class DatabaseWrapper(DatabaseWrapperMixin, BaseDatabaseWrapper):
    """Django Cloud Spanner database wrapper backed by Vertebra native driver and LeaseBroker."""

    vendor: str = "spanner"
    display_name: str = "Cloud Spanner (Vertebra)"
    driver_scheme: str = "spanner"
    Database: Any = SyncDBAPIModule(paramstyle="named")
    SchemaEditorClass = SpannerSchemaEditor
    client_class = SpannerClient
    creation_class = SpannerCreation
    features_class = SpannerFeatures
    introspection_class = SpannerIntrospection
    ops_class = SpannerOperations
    validation_class = SpannerValidation
    data_types: dict[str, Any] = dict(_GOOGLESQL_DATA_TYPES)
    operators: dict[str, str] = {
        "exact": "= %s",
        "iexact": "= UPPER(%s)",
        "contains": "LIKE %s",
        "icontains": "LIKE UPPER(%s)",
        "gt": "> %s",
        "gte": ">= %s",
        "lt": "< %s",
        "lte": "<= %s",
        "startswith": "LIKE %s",
        "endswith": "LIKE %s",
        "istartswith": "LIKE UPPER(%s)",
        "iendswith": "LIKE UPPER(%s)",
    }

    def __init__(self, settings_dict: dict[str, Any], alias: str = "default") -> None:
        """Initialize Cloud Spanner DatabaseWrapper with settings dictionary and alias."""
        BaseDatabaseWrapper.__init__(self, settings_dict, alias=alias)
        DatabaseWrapperMixin.__init__(self, settings_dict, alias=alias)
        self.data_types = dict(_SPANGRES_DATA_TYPES if self.dialect == "spangres" else _GOOGLESQL_DATA_TYPES)

    @property
    def dialect(self) -> Literal["googlesql", "spangres"]:
        """Resolve the active Cloud Spanner SQL dialect (``googlesql`` or ``spangres``)."""
        options = self.settings_dict.get("OPTIONS") or {}
        explicit = options.get("dialect") or self.settings_dict.get("DIALECT")
        if explicit is not None and str(explicit).strip():
            return "spangres" if str(explicit).strip().lower() in _SPANGRES_DIALECT_ALIASES else "googlesql"
        dsn = str(options.get("dsn") or "").strip()
        if dsn:
            lowered = dsn.lower()
            if lowered.startswith(_SPANGRES_DSN_PREFIXES):
                return "spangres"
            parsed = urlsplit(dsn)
            dialect_vals = parse_qs(parsed.query).get("dialect")
            if dialect_vals and dialect_vals[-1].strip().lower() in _SPANGRES_DIALECT_ALIASES:
                return "spangres"
        return "googlesql"

    def get_database_version(self) -> tuple[int, ...]:
        """Return the Cloud Spanner backend version tuple."""
        return (1, 0)

    def get_connection_params(self) -> dict[str, Any]:
        """Build ``SpannerConfig`` from Django ``DATABASES`` settings, preserving the shared broker."""
        options = dict(self.settings_dict.get("OPTIONS") or {})
        dsn = str(options.get("dsn") or "").strip()
        name = str(self.settings_dict.get("NAME") or "").strip()
        broker = options.get("broker") if "broker" in options else (self._broker if self._share_pool else None)

        overrides: dict[str, Any] = {
            "dialect": self.dialect,
            "broker": broker,
        }
        raw_host = self.settings_dict.get("HOST")
        host = str(raw_host).strip() if raw_host is not None else ""
        raw_port = self.settings_dict.get("PORT")
        port = str(raw_port).strip() if raw_port is not None else ""
        if options.get("endpoint"):
            overrides["endpoint"] = str(options["endpoint"])
        elif host and "://" in host:
            parsed = urlsplit(host)
            scheme = parsed.scheme.lower()
            netloc = parsed.netloc.rstrip("/")
            path = parsed.path.rstrip("/")
            if port and parsed.port is None:
                netloc = f"{netloc}:{port}"
            overrides["endpoint"] = urlunsplit((scheme, netloc, path, parsed.query, parsed.fragment))
        elif host and port:
            if ":" in host and not host.startswith("["):
                overrides["endpoint"] = f"http://[{host}]:{port}"
            else:
                overrides["endpoint"] = f"http://{host}:{port}"

        if options.get("admin_endpoint"):
            overrides["admin_endpoint"] = str(options["admin_endpoint"])
        if options.get("credentials_path"):
            overrides["credentials_path"] = str(options["credentials_path"])
        if options.get("service_account_key") is not None:
            overrides["service_account_key"] = options["service_account_key"]
        if options.get("quota_project_id"):
            overrides["quota_project_id"] = str(options["quota_project_id"])
        if options.get("impersonate_service_account"):
            overrides["impersonate_service_account"] = str(options["impersonate_service_account"])
        if options.get("access_token"):
            overrides["access_token"] = str(options["access_token"])
        if "use_gcloud_cli" in options and options["use_gcloud_cli"] is not None:
            overrides["use_gcloud_cli"] = bool(options["use_gcloud_cli"])
        if options.get("ca_pem") is not None:
            overrides["ca_pem"] = options["ca_pem"]
        if options.get("tls_profile") is not None:
            overrides["tls_profile"] = cast("Literal['compatible', 'strict']", str(options["tls_profile"]))
        if options.get("pool_size") is not None:
            overrides["pool_size"] = int(options["pool_size"])
        if options.get("database_role") is not None:
            overrides["database_role"] = str(options["database_role"])

        if dsn:
            cfg = SpannerConfig.from_dsn(dsn, **overrides)
        elif name.startswith("projects/"):
            cfg = SpannerConfig.from_dsn(f"spanner://{name}", **overrides)
        else:
            overrides["project_id"] = str(
                options.get("project_id") or self.settings_dict.get("PROJECT") or "test-project"
            )
            overrides["instance_id"] = str(
                options.get("instance_id") or self.settings_dict.get("INSTANCE") or "test-instance"
            )
            overrides["database_id"] = name or str(options.get("database_id") or "test-db")
            cfg = SpannerConfig(**overrides)
        return {"config": cfg}

    def get_new_connection(self, conn_params: "Mapping[str, Any]") -> SyncDBAPIConnection:
        """Open a native SyncDBAPIConnection using SpannerConfig."""
        cfg = conn_params["config"]
        conn = SyncDBAPIConnection(cfg)
        conn.autocommit = True
        return conn

    def create_cursor(self, name: str | None = None) -> Any:
        """Create and return a dialect-aware DBAPI cursor wrapper."""
        _ = name
        if self.connection is None:
            msg = "Database connection is not open"
            raise self.Database.InterfaceError(msg)
        if self.dialect == "spangres":
            return SpangresCursorWrapper(self.connection.cursor())
        return SpannerCursorWrapper(self.connection.cursor())


@functools.lru_cache(maxsize=2048)
def _format_to_spanner(sql: str) -> tuple[str, int]:
    """Translate unquoted ``%s`` placeholders to Spanner ``@p0``, ``@p1``, ... and unescape ``%%``."""
    if "%" not in sql:
        return sql, 0
    out: list[str] = []
    length = len(sql)
    idx = 0
    arg_index = 0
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
            is_string = quote_ch != "`"
            if is_string and sql[idx : idx + 3] == quote_ch * 3:
                delim = quote_ch * 3
                out.append(delim)
                idx += 3
                while idx < length:
                    c = sql[idx]
                    if c == "\\" and idx + 1 < length:
                        out.append(c)
                        idx += 1
                        out.append(sql[idx])
                        idx += 1
                        continue
                    if sql[idx : idx + 3] == delim:
                        out.append(delim)
                        idx += 3
                        break
                    if c == "%" and idx + 1 < length and sql[idx + 1] == "%":
                        out.append("%")
                        idx += 2
                        continue
                    out.append(c)
                    idx += 1
                continue
            out.append(quote_ch)
            idx += 1
            while idx < length:
                c = sql[idx]
                if c == "\\" and idx + 1 < length:
                    out.append(c)
                    idx += 1
                    out.append(sql[idx])
                    idx += 1
                    continue
                if c == quote_ch:
                    out.append(c)
                    if is_string and idx + 1 < length and sql[idx + 1] == quote_ch:
                        idx += 1
                        out.append(quote_ch)
                        idx += 1
                        continue
                    idx += 1
                    break
                if is_string and c == "%" and idx + 1 < length and sql[idx + 1] == "%":
                    out.append("%")
                    idx += 2
                    continue
                out.append(c)
                idx += 1
            continue
        if ch == "%" and idx + 1 < length:
            nxt = sql[idx + 1]
            if nxt == "s":
                out.append(f"@p{arg_index}")
                arg_index += 1
                idx += 2
                continue
            if nxt == "%":
                out.append("%")
                idx += 2
                continue
        out.append(ch)
        idx += 1
    return "".join(out), arg_index


@functools.lru_cache(maxsize=2048)
def _format_to_spangres(sql: str) -> tuple[str, int]:
    """Translate unquoted ``%s`` placeholders to 1-based Spangres ``$1``, ``$2``, ... and unescape ``%%``."""
    if "%" not in sql:
        return sql, 0
    out: list[str] = []
    length = len(sql)
    idx = 0
    arg_index = 0
    while idx < length:
        ch = sql[idx]
        if ch == "-" and idx + 1 < length and sql[idx + 1] == "-":
            nl = sql.find("\n", idx + 2)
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
        if ch in ("'", '"'):
            quote_ch = ch
            is_string = quote_ch == "'"
            out.append(quote_ch)
            idx += 1
            while idx < length:
                c = sql[idx]
                if c == quote_ch:
                    out.append(c)
                    if idx + 1 < length and sql[idx + 1] == quote_ch:
                        idx += 1
                        out.append(quote_ch)
                        idx += 1
                        continue
                    idx += 1
                    break
                if is_string and c == "%" and idx + 1 < length and sql[idx + 1] == "%":
                    out.append("%")
                    idx += 2
                    continue
                out.append(c)
                idx += 1
            continue
        if ch == "%" and idx + 1 < length:
            nxt = sql[idx + 1]
            if nxt == "s":
                arg_index += 1
                out.append(f"${arg_index}")
                idx += 2
                continue
            if nxt == "%":
                out.append("%")
                idx += 2
                continue
        out.append(ch)
        idx += 1
    return "".join(out), arg_index


@functools.lru_cache(maxsize=256)
def _spangres_param_keys(length: int) -> tuple[str, ...]:
    """Return cached 1-based ``("p1", "p2", ...)`` parameter name tuples for Spangres."""
    return tuple(f"p{i}" for i in range(1, length + 1))


def _bind_spangres_args(args: Any, count: int) -> Any:
    """Convert positional sequence arguments into 1-based ``{"p1": v0, "p2": v1, ...}`` bindings."""
    if args is None:
        return ()
    if isinstance(args, Mapping) or count == 0:
        return args
    if isinstance(args, Sequence) and not isinstance(args, (str, bytes, bytearray)):
        keys = _spangres_param_keys(len(args))
        return dict(zip(keys, args, strict=True))
    return args
