"""Native extension bridge, token provider wiring, and parameter JSON encoding for Snowflake."""

from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, date, datetime, time
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Final, Protocol, cast

from vertebra.db.adapters.snowflake.auth import SnowflakeTokenProvider
from vertebra.db.adapters.snowflake.config import SnowflakeConfig
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import encode_json

if TYPE_CHECKING:
    from types import ModuleType

    from vertebra.db.adapters.snowflake._native import AsyncSnowflakeClient, SyncSnowflakeClient

    class _SnowflakeModule(Protocol):
        """Typed view of the lazily imported ``vertebra.db.adapters.snowflake._native`` native extension module."""

        SyncSnowflakeClient: type[SyncSnowflakeClient]
        AsyncSnowflakeClient: type[AsyncSnowflakeClient]


__all__ = ("SnowflakeCore",)

_EPOCH_DATE: Final[date] = date(1970, 1, 1)
_EPOCH_UTC: Final[datetime] = datetime(1970, 1, 1, 0, 0, 0, tzinfo=UTC)
_MS_PER_DAY: Final[int] = 86_400_000
_NS_PER_SECOND: Final[int] = 1_000_000_000
_NS_PER_MICROSECOND: Final[int] = 1_000
_SECONDS_PER_DAY: Final[int] = 86_400
_SNOWFLAKE_TZ_OFFSET_BIAS_MINUTES: Final[int] = 1440


class SnowflakeCore:
    """Stateless native client bridge and parameter encoding helpers for Snowflake SQL drivers."""

    @staticmethod
    def load_native_module() -> "ModuleType":
        """Lazily import ``vertebra.db.adapters.snowflake._native`` or raise ``MissingDependencyError``."""
        return cast(
            "ModuleType",
            ensure_module(
                "vertebra.db.adapters.snowflake._native",
                package="vertebra-core[snowflake]",
                extra="snowflake",
            ),
        )

    @staticmethod
    def build_token_provider(
        config: SnowflakeConfig,
        *,
        environ: Mapping[str, str] | None = None,
    ) -> SnowflakeTokenProvider | None:
        """Construct a ``SnowflakeTokenProvider`` when token, OAuth, or callback auth is configured."""
        resolved = config._resolve_dsn_defaults()
        if isinstance(resolved.token_provider, SnowflakeTokenProvider):
            return resolved.token_provider
        if resolved.token_provider is not None:
            return SnowflakeTokenProvider(
                auth_mode="callback",
                token_callback=resolved.token_provider,
                ca_pem=resolved.ca_pem,
                environ=environ,
            )
        if resolved.oauth_token_url is not None:
            return SnowflakeTokenProvider(
                auth_mode="oauth",
                oauth_token_url=resolved.oauth_token_url,
                client_id=resolved.oauth_client_id,
                client_secret=resolved.oauth_client_secret,
                oauth_scope=resolved.oauth_scope,
                oauth_timeout_s=resolved.oauth_timeout_s,
                ca_pem=resolved.ca_pem,
                environ=environ,
            )
        if resolved.token is not None:
            return SnowflakeTokenProvider(
                auth_mode="pat",
                token=resolved.token,
                ca_pem=resolved.ca_pem,
                environ=environ,
            )
        return None

    @classmethod
    def create_sync_rust_client(cls, config: SnowflakeConfig) -> "SyncSnowflakeClient":
        """Instantiate the native ``SyncSnowflakeClient`` from ``config``."""
        native_mod = cast("_SnowflakeModule", cls.load_native_module())
        account, kwargs = cls._build_client_kwargs(config)
        return native_mod.SyncSnowflakeClient(account, **kwargs)

    @classmethod
    def create_async_rust_client(cls, config: SnowflakeConfig) -> "AsyncSnowflakeClient":
        """Instantiate the native ``AsyncSnowflakeClient`` from ``config``."""
        native_mod = cast("_SnowflakeModule", cls.load_native_module())
        account, kwargs = cls._build_client_kwargs(config)
        return native_mod.AsyncSnowflakeClient(account, **kwargs)

    @classmethod
    def encode_parameters_json(
        cls,
        parameters: str | Mapping[str, Any] | Sequence[Any] | None,
    ) -> str | None:
        """Serialize positional or named Snowflake query parameters into a JSON binding array."""
        if parameters is None:
            return None
        if isinstance(parameters, str):
            return parameters or None
        if isinstance(parameters, Mapping):
            if not parameters:
                return None
            encoded_named = [cls._encode_param_descriptor(val, name=str(key)) for key, val in parameters.items()]
            return encode_json(encoded_named)
        if not isinstance(parameters, (bytes, bytearray)):
            if not parameters:
                return None
            encoded_seq = [
                cls._encode_param_descriptor(item, name=str(idx)) for idx, item in enumerate(parameters, start=1)
            ]
            return encode_json(encoded_seq)
        return None

    @classmethod
    def _build_client_kwargs(cls, config: SnowflakeConfig) -> tuple[str, dict[str, Any]]:
        """Build the exact keyword argument dictionary accepted by native Snowflake client constructors."""
        resolved = config._resolve_dsn_defaults()
        account, host = resolved.effective_account_and_host()
        static_token, callback = cls._resolve_native_auth(resolved)
        private_key_pem = resolved.load_private_key_pem()
        session_parameters_json = (
            encode_json(dict(resolved.session_parameters)) if resolved.session_parameters else None
        )

        kwargs: dict[str, Any] = {
            "user": resolved.user,
            "password": resolved.password,
            "passcode": resolved.passcode,
            "authenticator": resolved.authenticator,
            "private_key_pem": private_key_pem,
            "private_key_passphrase": resolved.private_key_passphrase,
            "token": static_token,
            "token_type": resolved.token_type,
            "token_provider": callback,
            "warehouse": resolved.warehouse,
            "role": resolved.role,
            "database": resolved.database,
            "schema": resolved.schema,
            "host": host,
            "wait_timeout_secs": resolved.wait_timeout_secs,
            "query_timeout_ms": resolved.query_timeout_ms,
            "ca_pem": resolved.ca_pem,
            "tls_profile": resolved.tls_profile,
            "user_agent": resolved.user_agent,
            "session_parameters_json": session_parameters_json,
            "max_decompressed_chunk_bytes": resolved.max_decompressed_chunk_bytes,
            "prefetch_concurrency": resolved.prefetch_concurrency,
        }
        return account, kwargs

    @classmethod
    def _resolve_native_auth(
        cls,
        config: SnowflakeConfig,
    ) -> tuple[str | None, Callable[[bool], str] | None]:
        """Resolve either a static bearer token or a refresh callback for native client creation."""
        provider = cls.build_token_provider(config)
        if provider is None:
            return None, None
        if config.token_provider is not None:
            return None, provider.make_callback()
        if provider.is_static():
            return provider.get_token(), None
        return None, provider.make_callback()

    @staticmethod
    def _encode_param_descriptor(
        value: Any,
        *,
        name: str,
    ) -> dict[str, str | None]:
        """Encode a single Python parameter value into a Snowflake JSON binding descriptor."""
        clean_name = name.lstrip(":")

        if value is None:
            return {"name": clean_name, "type": "TEXT", "value": None}

        if isinstance(value, bool):
            return {"name": clean_name, "type": "BOOLEAN", "value": "true" if value else "false"}

        if isinstance(value, (int, Decimal)):
            return {"name": clean_name, "type": "FIXED", "value": str(value)}

        if isinstance(value, float):
            return {"name": clean_name, "type": "REAL", "value": str(value)}

        if isinstance(value, datetime):
            if value.tzinfo is not None:
                utc_offset = value.utcoffset()
                offset_minutes = int(utc_offset.total_seconds() // 60) if utc_offset is not None else 0
                delta = value.astimezone(UTC) - _EPOCH_UTC
                utc_epoch_ns = (
                    delta.days * _SECONDS_PER_DAY + delta.seconds
                ) * _NS_PER_SECOND + delta.microseconds * _NS_PER_MICROSECOND
                tz_val = f"{utc_epoch_ns} {offset_minutes + _SNOWFLAKE_TZ_OFFSET_BIAS_MINUTES}"
                return {"name": clean_name, "type": "TIMESTAMP_TZ", "value": tz_val}
            delta = value.replace(tzinfo=UTC) - _EPOCH_UTC
            epoch_ns = (
                delta.days * _SECONDS_PER_DAY + delta.seconds
            ) * _NS_PER_SECOND + delta.microseconds * _NS_PER_MICROSECOND
            return {"name": clean_name, "type": "TIMESTAMP_NTZ", "value": str(epoch_ns)}

        if isinstance(value, date):
            epoch_ms = (value - _EPOCH_DATE).days * _MS_PER_DAY
            return {"name": clean_name, "type": "DATE", "value": str(epoch_ms)}

        if isinstance(value, time):
            time_ns = (
                value.hour * 3600 + value.minute * 60 + value.second
            ) * _NS_PER_SECOND + value.microsecond * _NS_PER_MICROSECOND
            return {"name": clean_name, "type": "TIME", "value": str(time_ns)}

        if isinstance(value, (bytes, bytearray, memoryview)):
            return {"name": clean_name, "type": "BINARY", "value": bytes(value).hex()}

        if isinstance(value, str):
            return {"name": clean_name, "type": "TEXT", "value": value}

        if isinstance(value, (dict, list, tuple)):
            return {"name": clean_name, "type": "TEXT", "value": encode_json(value)}

        return {"name": clean_name, "type": "TEXT", "value": str(value)}
