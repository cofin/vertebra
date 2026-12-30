"""Shared Django backend base imports, identifier quoting, introspection, and schema helpers."""

from decimal import Decimal
from typing import TYPE_CHECKING, Any, Final, Literal, cast
from urllib.parse import parse_qsl, quote, urlencode, urlsplit, urlunsplit

from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

    from django.conf import settings as django_settings
    from django.db.backends.base.base import BaseDatabaseWrapper
    from django.db.backends.base.client import BaseDatabaseClient
    from django.db.backends.base.creation import BaseDatabaseCreation
    from django.db.backends.base.features import BaseDatabaseFeatures
    from django.db.backends.base.introspection import BaseDatabaseIntrospection, FieldInfo, TableInfo
    from django.db.backends.base.operations import BaseDatabaseOperations
    from django.db.backends.base.schema import BaseDatabaseSchemaEditor
    from django.db.backends.base.validation import BaseDatabaseValidation
    from django.db.utils import NotSupportedError
else:
    django_settings = ensure_module("django.conf", package="django").settings
    BaseDatabaseWrapper = ensure_module("django.db.backends.base.base", package="django").BaseDatabaseWrapper
    BaseDatabaseClient = ensure_module("django.db.backends.base.client", package="django").BaseDatabaseClient
    BaseDatabaseCreation = ensure_module("django.db.backends.base.creation", package="django").BaseDatabaseCreation
    BaseDatabaseFeatures = ensure_module("django.db.backends.base.features", package="django").BaseDatabaseFeatures
    _introspection_mod = ensure_module("django.db.backends.base.introspection", package="django")
    BaseDatabaseIntrospection = _introspection_mod.BaseDatabaseIntrospection
    FieldInfo = _introspection_mod.FieldInfo
    TableInfo = _introspection_mod.TableInfo
    BaseDatabaseOperations = ensure_module(
        "django.db.backends.base.operations", package="django"
    ).BaseDatabaseOperations
    BaseDatabaseSchemaEditor = ensure_module(
        "django.db.backends.base.schema", package="django"
    ).BaseDatabaseSchemaEditor
    BaseDatabaseValidation = ensure_module(
        "django.db.backends.base.validation", package="django"
    ).BaseDatabaseValidation
    NotSupportedError = ensure_module("django.db.utils", package="django").NotSupportedError

__all__ = (
    "CASE_INSENSITIVE_LOOKUPS",
    "LIKE_ESCAPE_OPERATORS",
    "MAX_INT64",
    "STANDARD_OPERATORS",
    "STRING_PATTERN_LOOKUPS",
    "BaseDatabaseClient",
    "BaseDatabaseCreation",
    "BaseDatabaseFeatures",
    "BaseDatabaseIntrospection",
    "BaseDatabaseOperations",
    "BaseDatabaseSchemaEditor",
    "BaseDatabaseValidation",
    "BaseDatabaseWrapper",
    "FieldInfo",
    "NotSupportedError",
    "TableInfo",
    "build_connection_dsn",
    "build_field_info",
    "django_settings",
    "extract_primary_key_columns",
    "extract_typed_options",
    "make_constraint_entry",
    "quote_backtick",
    "quote_brackets",
    "quote_double",
    "quote_sql_literal",
    "render_lookup_cast",
)

MAX_INT64: Final[int] = 9_223_372_036_854_775_807
CASE_INSENSITIVE_LOOKUPS: Final[frozenset[str]] = frozenset({"iexact", "icontains", "istartswith", "iendswith"})
STRING_PATTERN_LOOKUPS: Final[frozenset[str]] = frozenset({"contains", "startswith", "endswith", "regex", "iregex"})

STANDARD_OPERATORS: Final[dict[str, str]] = {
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

LIKE_ESCAPE_OPERATORS: Final[dict[str, str]] = {
    **STANDARD_OPERATORS,
    "contains": r"LIKE %s ESCAPE '\'",
    "icontains": r"LIKE UPPER(%s) ESCAPE '\'",
    "startswith": r"LIKE %s ESCAPE '\'",
    "endswith": r"LIKE %s ESCAPE '\'",
    "istartswith": r"LIKE UPPER(%s) ESCAPE '\'",
    "iendswith": r"LIKE UPPER(%s) ESCAPE '\'",
}


def quote_double(name: str) -> str:
    """Double-quote an identifier while escaping embedded double quotes."""
    if len(name) >= 2 and name.startswith('"') and name.endswith('"'):
        return name
    escaped = name.replace('"', '""')
    return f'"{escaped}"'


def quote_backtick(name: str, *, allow_dotted: bool = False) -> str:
    """Backtick-quote an identifier, optionally preserving dotted ``project.dataset.table`` segments."""
    if len(name) >= 2 and name.startswith("`") and name.endswith("`"):
        return name
    if allow_dotted and "." in name:
        return ".".join(
            part
            if len(part) >= 2 and part.startswith("`") and part.endswith("`")
            else f"`{part.replace('\\', '\\\\').replace('`', '\\`')}`"
            for part in name.split(".")
        )
    escaped = name.replace("\\", "\\\\").replace("`", "\\`")
    return f"`{escaped}`"


def quote_brackets(name: str) -> str:
    """Wrap an identifier in SQL Server square brackets, escaping embedded ``]`` as ``]]``."""
    if len(name) >= 2 and name.startswith("[") and name.endswith("]"):
        return name
    escaped = name.replace("]", "]]")
    return f"[{escaped}]"


def build_field_info(
    *,
    name: str,
    type_code: Any,
    internal_size: Any = None,
    precision: Any = None,
    scale: Any = None,
    null_ok: bool = False,
    default: Any = None,
    collation: Any = None,
) -> FieldInfo:
    """Construct a Django ``FieldInfo`` namedtuple with normalized optional fields."""
    return FieldInfo(
        name=name,
        type_code=type_code,
        display_size=cast("Any", None),
        internal_size=internal_size,
        precision=precision,
        scale=scale,
        null_ok=null_ok,
        default=default,
        collation=collation,
    )


def make_constraint_entry(
    *,
    columns: list[str] | None = None,
    primary_key: bool = False,
    unique: bool = False,
    foreign_key: tuple[str, str] | None = None,
    check: bool = False,
    index: bool = False,
    orders: list[str] | None = None,
    constraint_type: Any = None,
    definition: Any = None,
    include_orders: bool = False,
    include_type: bool = False,
) -> dict[str, Any]:
    """Build a standardized Django introspection constraint dictionary."""
    entry: dict[str, Any] = {
        "columns": [] if columns is None else columns,
        "primary_key": primary_key,
        "unique": unique,
        "foreign_key": foreign_key,
        "check": check,
        "index": index,
        "definition": definition,
        "options": None,
    }
    if include_orders or orders is not None:
        entry["orders"] = [] if orders is None else orders
    if include_type or constraint_type is not None:
        entry["type"] = constraint_type
    return entry


def quote_sql_literal(value: Any, *, mode: Literal["duckdb", "googlesql", "postgres", "tsql"]) -> str:
    """Quote a Python scalar literal for DuckDB, GoogleSQL, PostgreSQL/Spangres, or T-SQL DDL."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        if mode == "tsql":
            return "1" if value else "0"
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float, Decimal)):
        return str(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        hex_data = bytes(value).hex()
        if mode == "tsql":
            return f"0x{hex_data.upper()}"
        if mode == "postgres":
            return f"'\\x{hex_data}'::bytea"
        if mode == "duckdb":
            return f"from_hex('{hex_data}')"
        return f"FROM_HEX('{hex_data}')"
    text = str(value)
    if mode == "tsql":
        return f"N'{text.replace(chr(39), chr(39) * 2)}'"
    if mode in {"postgres", "duckdb"}:
        return f"'{text.replace(chr(39), chr(39) * 2)}'"
    escaped = (
        text.replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t")
    )
    return f"'{escaped}'"


def build_connection_dsn(
    settings_dict: "Mapping[str, Any]",
    options: "Mapping[str, Any]",
    *,
    scheme: str,
    default_port: int,
    default_name: str = "",
    default_user: str = "",
    unix_socket_query: bool = False,
    extra_query_keys: tuple[str, ...] = (),
) -> str:
    """Build a URL-escaped database DSN from Django ``settings_dict`` and ``OPTIONS``."""
    explicit_dsn = options.get("dsn")
    if isinstance(explicit_dsn, str) and explicit_dsn.strip():
        dsn = explicit_dsn.strip()
    else:
        raw_host = str(settings_dict.get("HOST") or "localhost")
        is_unix = raw_host.startswith("/")
        port = int(settings_dict.get("PORT") or default_port)
        name = str(settings_dict.get("NAME") or default_name)
        user = str(settings_dict.get("USER") or default_user)
        password = str(settings_dict.get("PASSWORD") or "")
        quoted_user = quote(user, safe="")
        quoted_password = quote(password, safe="")
        quoted_name = quote(name, safe="")
        auth = f"{quoted_user}:{quoted_password}@" if (user and password) else (f"{quoted_user}@" if user else "")
        if unix_socket_query and is_unix:
            dsn = f"{scheme}://{auth}/{quoted_name}?{urlencode({'host': raw_host, 'port': str(port)})}"
        else:
            host = "localhost" if (is_unix and not unix_socket_query) else raw_host
            dsn = f"{scheme}://{auth}{host}:{port}/{quoted_name}"

    if extra_query_keys and "://" in dsn:
        extra = {key: str(val) for key in extra_query_keys if (val := options.get(key)) is not None and str(val) != ""}
        if extra:
            parts = urlsplit(dsn)
            merged = list(parse_qsl(parts.query, keep_blank_values=True))
            existing = dict(merged)
            for key, value in extra.items():
                if key not in existing:
                    merged.append((key, value))
            dsn = urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(merged), parts.fragment))
    return dsn


def extract_primary_key_columns(model: Any, *, fallback_local_fields: bool = False) -> list[str]:
    """Return ordered primary-key column names for a Django model, including ``CompositePrimaryKey``."""
    pk = model._meta.pk
    if pk is not None:
        pk_columns = getattr(pk, "columns", None)
        if pk_columns:
            return [str(col) for col in pk_columns]
        pk_fields = getattr(pk, "fields", None)
        if pk_fields:
            return [str(field.column) for field in pk_fields]
        pk_col = getattr(pk, "column", None)
        if pk_col:
            return [str(pk_col)]
    if fallback_local_fields:
        return [field.column for field in model._meta.local_fields if field.primary_key]
    return []


def render_lookup_cast(
    lookup_type: str,
    internal_type: str | None = None,
    *,
    cast_type: str | None = None,
    pg_style: bool = False,
) -> str:
    """Render SQL lookup cast expressions across Django database backends."""
    if pg_style:
        lookup = "%s"
        if internal_type in {"IPAddressField", "GenericIPAddressField", "UUIDField"}:
            lookup = "HOST(%s)" if internal_type != "UUIDField" else "%s::text"
        if lookup_type in CASE_INSENSITIVE_LOOKUPS:
            return f"UPPER({lookup}::text)"
        if lookup_type in STRING_PATTERN_LOOKUPS:
            return f"{lookup}::text"
        return lookup
    if cast_type is not None:
        cast_expr = f"CAST(%s AS {cast_type})"
        lookup = cast_expr if internal_type in {"IPAddressField", "GenericIPAddressField", "UUIDField"} else "%s"
        if lookup_type in CASE_INSENSITIVE_LOOKUPS:
            return f"UPPER({cast_expr})"
        if lookup_type in STRING_PATTERN_LOOKUPS:
            return cast_expr
        return lookup
    return "UPPER(%s)" if lookup_type in CASE_INSENSITIVE_LOOKUPS else "%s"


def extract_typed_options(
    options: "Mapping[str, Any]",
    converters: "Mapping[str, Callable[[Any], Any] | None]",
    *,
    truthy_only: frozenset[str] = frozenset(),
) -> dict[str, Any]:
    """Extract and coerce present non-None entries from ``options`` according to ``converters``."""
    out: dict[str, Any] = {}
    for key, converter in converters.items():
        if key not in options:
            continue
        raw = options[key]
        if raw is None or (key in truthy_only and not raw):
            continue
        out[key] = raw if converter is None else converter(raw)
    return out
