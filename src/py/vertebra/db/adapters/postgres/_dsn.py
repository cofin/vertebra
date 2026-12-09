"""Libpq-compatible PostgreSQL URI and conninfo DSN parsers."""

from __future__ import annotations

import posixpath
from typing import Any
from urllib.parse import unquote

import msgspec

from vertebra.typing import ImproperConfigurationError

__all__ = (
    "ParsedPostgresDSN",
    "_normalize_unix_socket_path",
    "_parse_bool",
    "_parse_float",
    "parse_libpq_conninfo",
    "parse_postgres_dsn",
    "parse_query_pairs_strict",
)


class ParsedPostgresDSN(msgspec.Struct, frozen=True):
    """Structured decomposition of either a PostgreSQL URI or libpq conninfo string."""

    scheme: str | None = None
    hosts: tuple[str, ...] = ()
    ports: tuple[int | None, ...] = ()
    user: str | None = None
    password: str | None = None
    database: str | None = None
    explicit_empty_user: bool = False
    explicit_empty_database: bool = False
    params: dict[str, str] = msgspec.field(default_factory=dict)


def parse_query_pairs_strict(query: str) -> dict[str, str]:
    """Parse URI query parameters preserving literal ``+`` characters."""
    params: dict[str, str] = {}
    if not query:
        return params
    for part in query.split("&"):
        if not part:
            continue
        if "=" in part:
            raw_key, raw_val = part.split("=", 1)
        else:
            raw_key, raw_val = part, ""
        key = _unquote_strict(raw_key, field_name="query key")
        val = _unquote_strict(raw_val, field_name="query value")
        params[key] = val
    return params


def parse_libpq_conninfo(conninfo: str) -> dict[str, str]:
    """Parse a libpq keyword=value connection string respecting single quotes and escapes."""
    params: dict[str, str] = {}
    n = len(conninfo)
    i = 0
    while i < n:
        while i < n and conninfo[i].isspace():
            i += 1
        if i >= n:
            break
        key_start = i
        while i < n and conninfo[i] not in ("=", " ", "\t", "\n", "\r"):
            i += 1
        key = conninfo[key_start:i]
        while i < n and conninfo[i].isspace():
            i += 1
        if i >= n or conninfo[i] != "=" or not key:
            raise ImproperConfigurationError(f"Malformed libpq keyword-value parameter near {conninfo[key_start:]!r}")
        i += 1
        while i < n and conninfo[i].isspace():
            i += 1
        if i < n and conninfo[i] == "'":
            i += 1
            chars: list[str] = []
            closed = False
            while i < n:
                ch = conninfo[i]
                if ch == "\\":
                    i += 1
                    if i >= n:
                        raise ImproperConfigurationError("Unterminated escape in quoted libpq conninfo value")
                    chars.append(conninfo[i])
                    i += 1
                elif ch == "'":
                    closed = True
                    i += 1
                    break
                else:
                    chars.append(ch)
                    i += 1
            if not closed:
                raise ImproperConfigurationError(f"Unterminated single-quoted value for libpq parameter {key!r}")
            params[key] = "".join(chars)
        else:
            val_start = i
            while i < n and not conninfo[i].isspace():
                if conninfo[i] == "\\" and i + 1 < n:
                    i += 2
                    continue
                i += 1
            raw_val = conninfo[val_start:i]
            params[key] = raw_val.replace("\\\\", "\\").replace("\\'", "'")
    return params


def parse_postgres_dsn(dsn: str) -> ParsedPostgresDSN:
    """Parse a ``postgresql://``/``postgres://`` URI or libpq keyword-value string."""
    stripped = dsn.strip()
    if not stripped:
        raise ImproperConfigurationError("PostgreSQL DSN cannot be empty")
    if "://" in stripped:
        scheme, remainder = stripped.split("://", 1)
        scheme_lower = scheme.lower()
        if scheme_lower not in {"postgresql", "postgres"}:
            raise ImproperConfigurationError(f"Unsupported PostgreSQL DSN scheme: {scheme!r}")
        if "?" in remainder:
            path_and_auth, query = remainder.split("?", 1)
        else:
            path_and_auth, query = remainder, ""
        params = parse_query_pairs_strict(query)
        if "/" in path_and_auth:
            authority, raw_path = path_and_auth.split("/", 1)
        else:
            authority, raw_path = path_and_auth, ""

        user: str | None = None
        password: str | None = None
        explicit_empty_user = False
        if "@" in authority:
            userinfo, host_section = authority.rsplit("@", 1)
            if ":" in userinfo:
                raw_user, raw_password = userinfo.split(":", 1)
                password = _unquote_strict(raw_password, field_name="password")
            else:
                raw_user = userinfo
            decoded_user = _unquote_strict(raw_user, field_name="user")
            if raw_user != "" or decoded_user != "":
                user = decoded_user
        else:
            host_section = authority

        host_pairs = _split_authority_hosts(host_section)
        hosts = tuple(pair[0] for pair in host_pairs)
        ports = tuple(pair[1] for pair in host_pairs)

        database: str | None = None
        if raw_path:
            decoded_db = _unquote_strict(raw_path, field_name="database")
            if decoded_db:
                database = decoded_db

        explicit_empty_database = False
        if "user" in params:
            if params["user"] == "":
                explicit_empty_user = True
            else:
                user = params["user"]
        if "password" in params:
            password = params["password"]
        db_param_key = "dbname" if "dbname" in params else ("database" if "database" in params else None)
        if db_param_key is not None:
            if params[db_param_key] == "":
                explicit_empty_database = True
            else:
                database = params[db_param_key]

        return ParsedPostgresDSN(
            scheme=scheme_lower,
            hosts=hosts,
            ports=ports,
            user=user,
            password=password,
            database=database,
            explicit_empty_user=explicit_empty_user,
            explicit_empty_database=explicit_empty_database,
            params=params,
        )

    params = parse_libpq_conninfo(stripped)
    user = params.get("user")
    explicit_empty_user = "user" in params and params["user"] == ""
    db_val = params["dbname"] if "dbname" in params else params.get("database")
    explicit_empty_database = ("dbname" in params and params["dbname"] == "") or (
        "database" in params and params["database"] == ""
    )
    kv_hosts: tuple[str, ...] = ()
    kv_ports: tuple[int | None, ...] = ()
    if "host" in params and params["host"] != "":
        kv_hosts = tuple(item for item in params["host"].split(",") if item)
    elif "hostaddr" in params and params["hostaddr"] != "":
        kv_hosts = tuple(item for item in params["hostaddr"].split(",") if item)
    if "port" in params and params["port"] != "":
        kv_ports = tuple(_parse_int(p, field_name="port", minimum=1, maximum=65535) for p in params["port"].split(","))
    return ParsedPostgresDSN(
        scheme=None,
        hosts=kv_hosts,
        ports=kv_ports,
        user=None if explicit_empty_user else user,
        password=params.get("password"),
        database=None if explicit_empty_database else db_val,
        explicit_empty_user=explicit_empty_user,
        explicit_empty_database=explicit_empty_database,
        params=params,
    )


_BOOL_TRUE = frozenset({"1", "true", "yes", "on"})
_BOOL_FALSE = frozenset({"0", "false", "no", "off"})


def _unquote_strict(raw: str, *, field_name: str) -> str:
    """Percent-decode ``raw`` as strict UTF-8 without turning ``+`` into space."""
    try:
        return unquote(raw, encoding="utf-8", errors="strict")
    except UnicodeDecodeError as exc:
        raise ImproperConfigurationError(f"Invalid UTF-8 percent-encoding in PostgreSQL {field_name}: {raw!r}") from exc


def _parse_int(value: Any, *, field_name: str, minimum: int | None = None, maximum: int | None = None) -> int:
    """Parse strict integer option rejecting booleans and out-of-range values."""
    if isinstance(value, bool):
        raise ImproperConfigurationError(f"{field_name} cannot be a boolean")
    if isinstance(value, int):
        parsed = value
    elif isinstance(value, str):
        stripped = value.strip()
        if not stripped:
            raise ImproperConfigurationError(f"{field_name} cannot be empty")
        try:
            parsed = int(stripped, 10)
        except ValueError as exc:
            raise ImproperConfigurationError(f"Invalid integer for {field_name}: {value!r}") from exc
    else:
        raise ImproperConfigurationError(f"Invalid type for {field_name}: {type(value).__name__}")
    if minimum is not None and parsed < minimum:
        raise ImproperConfigurationError(f"{field_name} must be >= {minimum}, got {parsed}")
    if maximum is not None and parsed > maximum:
        raise ImproperConfigurationError(f"{field_name} must be <= {maximum}, got {parsed}")
    return parsed


def _parse_float(value: Any, *, field_name: str, positive: bool = False) -> float:
    """Parse float duration option rejecting booleans and non-positive values when requested."""
    if isinstance(value, bool):
        raise ImproperConfigurationError(f"{field_name} cannot be a boolean")
    try:
        parsed = float(value)
    except (TypeError, ValueError) as exc:
        raise ImproperConfigurationError(f"Invalid float for {field_name}: {value!r}") from exc
    if positive and parsed <= 0.0:
        raise ImproperConfigurationError(f"{field_name} must be > 0, got {parsed}")
    return parsed


def _parse_bool(value: Any, *, field_name: str) -> bool:
    """Parse libpq boolean flag string or Python bool."""
    if isinstance(value, bool):
        return value
    if isinstance(value, int) and value in (0, 1):
        return bool(value)
    if isinstance(value, str):
        norm = value.strip().lower()
        if norm in _BOOL_TRUE:
            return True
        if norm in _BOOL_FALSE:
            return False
    raise ImproperConfigurationError(f"Invalid boolean value for {field_name}: {value!r}")


def _split_authority_hosts(host_section: str) -> list[tuple[str, int | None]]:
    """Split comma-separated URI authority hosts while preserving IPv6 brackets."""
    entries: list[str] = []
    start = 0
    in_brackets = False
    for idx, ch in enumerate(host_section):
        if ch == "[":
            in_brackets = True
        elif ch == "]":
            in_brackets = False
        elif ch == "," and not in_brackets:
            entries.append(host_section[start:idx])
            start = idx + 1
    if in_brackets:
        raise ImproperConfigurationError("Unclosed IPv6 bracket '[' in PostgreSQL URI")
    entries.append(host_section[start:])

    parsed: list[tuple[str, int | None]] = []
    for raw_entry in entries:
        if not raw_entry:
            if len(entries) == 1:
                continue
            raise ImproperConfigurationError("Empty host entry in multi-host PostgreSQL URI")
        if raw_entry.startswith("["):
            close_idx = raw_entry.find("]")
            if close_idx == -1:
                raise ImproperConfigurationError("Malformed IPv6 host in PostgreSQL URI")
            host_part = raw_entry[1:close_idx]
            rest = raw_entry[close_idx + 1 :]
            if not rest:
                parsed.append((_unquote_strict(host_part, field_name="host"), None))
            elif rest.startswith(":"):
                port_text = rest[1:]
                port_val = _parse_int(port_text, field_name="port", minimum=1, maximum=65535)
                parsed.append((_unquote_strict(host_part, field_name="host"), port_val))
            else:
                raise ImproperConfigurationError(f"Invalid authority suffix after IPv6 host: {raw_entry!r}")
        else:
            if ":" in raw_entry:
                host_part, port_text = raw_entry.rsplit(":", 1)
                if ":" in host_part:
                    raise ImproperConfigurationError(f"IPv6 host must be enclosed in brackets: {raw_entry!r}")
                port_val = _parse_int(port_text, field_name="port", minimum=1, maximum=65535)
                parsed.append((_unquote_strict(host_part, field_name="host"), port_val))
            else:
                parsed.append((_unquote_strict(raw_entry, field_name="host"), None))
    return parsed


def _normalize_unix_socket_path(directory_or_socket: str, port: int) -> str:
    """Convert a Unix socket directory or full ``.s.PGSQL.<port>`` path into canonical socket path."""
    cleaned = directory_or_socket.rstrip("/") or "/"
    basename = posixpath.basename(cleaned)
    if basename.startswith(".s.PGSQL."):
        return cleaned
    return posixpath.join(cleaned, f".s.PGSQL.{port}")
