"""Native extension loader, OIDC callback adapter, client kwargs builder, and BSON helpers for MongoDB."""

import inspect
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, Protocol, cast

from vertebra.db.adapters.mongodb.config import normalize_gssapi_canonicalize_host_name
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from vertebra.db.adapters.mongodb._native import AsyncMongoDBClient, SyncMongoDBClient
    from vertebra.db.adapters.mongodb.config import MongoDBConfig

    class _MongoDBModule(Protocol):
        """Typed view of the lazily imported ``vertebra.db.adapters.mongodb._native`` native extension module."""

        SyncMongoDBClient: type[SyncMongoDBClient]
        AsyncMongoDBClient: type[AsyncMongoDBClient]

        def encode_bson(self, doc: Mapping[str, Any]) -> bytes:
            """Encode a Python mapping into a BSON document byte buffer."""
            ...

        def decode_bson(
            self,
            data: bytes | bytearray,
            preserve_int_types: bool = ...,
            preserve_binary: bool = ...,
            uuid_representation: str = ...,
        ) -> dict[str, Any]:
            """Decode a BSON document byte buffer into a Python dictionary."""
            ...

        def bson_size(self, doc: Mapping[str, Any]) -> int:
            """Return the exact BSON wire byte length of a Python mapping."""
            ...

        def bson_type_name(self, value: Any) -> str:
            """Return the MongoDB ``$type`` alias for a Python or BSON wrapper value."""
            ...


__all__ = (
    "adapt_oidc_callback",
    "bson_size",
    "bson_type_name",
    "build_mongodb_client_kwargs",
    "decode_bson",
    "encode_bson",
    "is_mongodb_auth_error",
    "load_native_mongodb",
    "normalize_arrow_schema",
)


def load_native_mongodb() -> Any:
    """Lazily import ``vertebra.db.adapters.mongodb._native`` or raise ``MissingDependencyError``."""
    return ensure_module(
        "vertebra.db.adapters.mongodb._native",
        package="vertebra-core[mongodb]",
        extra="mongodb",
    )


def adapt_oidc_callback(config: "MongoDBConfig") -> Callable[[dict[str, Any]], Any] | None:
    """Adapt ``config.token_provider`` or ``config.oidc_callback`` into a one-argument OIDC callback.

    Args:
        config: Validated ``MongoDBConfig`` instance.

    Returns:
        A one-argument callable accepting the MongoDB OIDC context dictionary, or ``None`` when
        neither ``token_provider`` nor ``oidc_callback`` is configured.
    """
    if config.token_provider is not None:
        provider = config.token_provider

        def _from_token_provider(_context: dict[str, Any]) -> str:
            return str(provider.resolve_sync())

        return _from_token_provider

    callback = config.oidc_callback
    if callback is None:
        return None

    if _accepts_zero_positional_args_only(callback):
        zero_arg_cb = cast("Callable[[], Any]", callback)

        def _from_zero_arg(_context: dict[str, Any]) -> Any:
            return zero_arg_cb()

        return _from_zero_arg

    return cast("Callable[[dict[str, Any]], Any]", callback)


def build_mongodb_client_kwargs(config: "MongoDBConfig") -> dict[str, Any]:
    """Build native ``SyncMongoDBClient`` / ``AsyncMongoDBClient`` constructor keyword arguments.

    When ``config.token_provider`` or ``config.oidc_callback`` is set and ``auth_mechanism`` is
    omitted, ``auth_mechanism`` defaults to ``"MONGODB-OIDC"``. Always passes
    ``use_aws_rds_ca=False`` because ``MongoDBConfig`` already injects the bundled CA PEM when
    required.
    """
    oidc_callback = adapt_oidc_callback(config)
    auth_mechanism = (
        "MONGODB-OIDC" if (config.auth_mechanism is None and oidc_callback is not None) else config.auth_mechanism
    )
    return {
        "uri": config.url,
        "database": config.database,
        "app_name": config.app_name,
        "username": config.username,
        "password": config.password,
        "auth_source": config.auth_source,
        "auth_mechanism": auth_mechanism,
        "oidc_callback": oidc_callback,
        "server_selection_timeout_ms": config.server_selection_timeout_ms,
        "connect_timeout_ms": config.connect_timeout_ms,
        "socket_timeout_ms": config.socket_timeout_ms,
        "max_pool_size": config.max_pool_size,
        "min_pool_size": config.min_pool_size,
        "max_idle_time_ms": config.max_idle_time_ms,
        "retry_writes": config.retry_writes,
        "retry_reads": config.retry_reads,
        "direct_connection": config.direct_connection,
        "load_balanced": config.load_balanced,
        "tls": config.tls,
        "tls_profile": config.tls_profile,
        "tls_ca_file": config.tls_ca_file,
        "tls_ca_pem": config.tls_ca_pem,
        "tls_cert_key_file": config.tls_cert_key_file,
        "tls_allow_invalid_certificates": config.tls_allow_invalid_certificates,
        "tls_allow_invalid_hostnames": config.tls_allow_invalid_hostnames,
        "use_aws_rds_ca": False,
        "preserve_int_types": config.preserve_int_types,
        "preserve_binary": config.preserve_binary,
        "uuid_representation": config.uuid_representation,
        "gssapi_service_name": config.gssapi_service_name,
        "gssapi_service_realm": config.gssapi_service_realm,
        "gssapi_canonicalize_host_name": normalize_gssapi_canonicalize_host_name(config.gssapi_canonicalize_host_name),
    }


def normalize_arrow_schema(
    schema: Mapping[str, str] | Sequence[tuple[str, str]] | None,
) -> list[tuple[str, str]] | None:
    """Normalize an explicit Arrow schema mapping or pair sequence into ``list[tuple[str, str]]``.

    Args:
        schema: Optional mapping of ``{column_name: arrow_type}`` or sequence of
            ``(column_name, arrow_type)`` pairs.

    Returns:
        Validated list of ``(column_name, arrow_type)`` tuples, or ``None``.

    Raises:
        ImproperConfigurationError: If ``schema`` is malformed or contains non-string or blank
            field names or type descriptors.
    """
    if schema is None:
        return None
    return _normalize_arrow_schema_pairs(schema)


def is_mongodb_auth_error(exc: BaseException) -> bool:
    """Return ``True`` when ``exc`` indicates a MongoDB authentication or authorization failure."""
    for attr in ("code", "error_code"):
        code = getattr(exc, attr, None)
        if code in _MONGODB_AUTH_ERROR_CODES:
            return True
    message = str(exc).lower()
    return any(marker in message for marker in _MONGODB_AUTH_ERROR_MARKERS)


def encode_bson(document: Mapping[str, Any]) -> bytes:
    """Encode ``document`` to BSON bytes via ``vertebra.db.adapters.mongodb._native``."""
    native = cast("_MongoDBModule", load_native_mongodb())
    return native.encode_bson(document)


def decode_bson(
    data: bytes,
    *,
    preserve_int_types: bool = False,
    preserve_binary: bool = False,
    uuid_representation: str = "standard",
) -> dict[str, Any]:
    """Decode BSON ``data`` bytes into a Python dictionary via ``vertebra.db.adapters.mongodb._native``."""
    native = cast("_MongoDBModule", load_native_mongodb())
    return native.decode_bson(
        data,
        preserve_int_types=preserve_int_types,
        preserve_binary=preserve_binary,
        uuid_representation=uuid_representation,
    )


def bson_size(document: Mapping[str, Any]) -> int:
    """Return the exact BSON wire byte length of ``document`` via ``vertebra.db.adapters.mongodb._native``."""
    native = cast("_MongoDBModule", load_native_mongodb())
    return native.bson_size(document)


def bson_type_name(value: Any) -> str:
    """Return the MongoDB ``$type`` alias for ``value`` via ``vertebra.db.adapters.mongodb._native``."""
    native = cast("_MongoDBModule", load_native_mongodb())
    return native.bson_type_name(value)


_MONGODB_AUTH_ERROR_CODES: Final[frozenset[int]] = frozenset({13, 18})
_MONGODB_AUTH_ERROR_MARKERS: Final[tuple[str, ...]] = (
    "authentication failed",
    "not authorized",
    "unauthorized",
    "auth failed",
    "oidc",
    "code 18",
    "code 13",
)


def _normalize_arrow_schema_pairs(raw_schema: object) -> list[tuple[str, str]]:
    """Validate an untyped schema mapping or pair sequence into normalized string pairs."""
    pairs: list[tuple[object, object]] = []
    if isinstance(raw_schema, Mapping):
        pairs.extend(raw_schema.items())
    elif isinstance(raw_schema, Sequence) and not isinstance(raw_schema, (str, bytes, bytearray)):
        for entry in raw_schema:
            if not isinstance(entry, Sequence) or isinstance(entry, (str, bytes, bytearray)) or len(entry) != 2:
                msg = f"Arrow schema entry must be a (name, type) pair, got {entry!r}"
                raise ImproperConfigurationError(msg)
            pairs.append((entry[0], entry[1]))
    else:
        msg = f"Arrow schema must be a mapping or sequence of (name, type) pairs, got {type(raw_schema).__name__!r}"
        raise ImproperConfigurationError(msg)

    normalized: list[tuple[str, str]] = []
    for raw_name, raw_type in pairs:
        if not isinstance(raw_name, str) or not raw_name.strip():
            msg = f"Arrow schema field name must be a non-empty string, got {raw_name!r}"
            raise ImproperConfigurationError(msg)
        if not isinstance(raw_type, str) or not raw_type.strip():
            msg = f"Arrow schema field type for {raw_name!r} must be a non-empty string, got {raw_type!r}"
            raise ImproperConfigurationError(msg)
        normalized.append((raw_name, raw_type))
    return normalized


def _accepts_zero_positional_args_only(callback: Callable[..., Any]) -> bool:
    """Return ``True`` when ``callback`` declares zero positional parameters and no ``*args``."""
    try:
        sig = inspect.signature(callback)
    except (TypeError, ValueError):
        return False
    for param in sig.parameters.values():
        if param.kind == inspect.Parameter.VAR_POSITIONAL:
            return False
        if param.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD):
            return False
    return True
