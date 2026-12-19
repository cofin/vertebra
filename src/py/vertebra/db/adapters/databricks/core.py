"""Native extension bridge, token provider wiring, and parameter JSON encoding for Databricks."""

import base64
from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Protocol, cast

from vertebra.db.adapters.databricks.auth import DatabricksTokenProvider
from vertebra.db.adapters.databricks.config import DatabricksConfig
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import encode_json
from vertebra.utils.type_converters import time_iso_convert

if TYPE_CHECKING:
    from types import ModuleType

    from vertebra.db.adapters.databricks._native import AsyncDatabricksClient, SyncDatabricksClient

    class _DatabricksModule(Protocol):
        """Typed view of the lazily imported ``vertebra.db.adapters.databricks._native`` native extension module."""

        SyncDatabricksClient: type[SyncDatabricksClient]
        AsyncDatabricksClient: type[AsyncDatabricksClient]


__all__ = ("DatabricksCore",)


class DatabricksCore:
    """Stateless native client bridge and parameter encoding helpers for Databricks SQL drivers."""

    @staticmethod
    def load_native_module() -> "ModuleType":
        """Lazily import ``vertebra.db.adapters.databricks._native`` or raise ``MissingDependencyError``."""
        return cast(
            "ModuleType",
            ensure_module(
                "vertebra.db.adapters.databricks._native",
                package="vertebra-core[databricks]",
                extra="databricks",
            ),
        )

    @staticmethod
    def build_token_provider(
        config: DatabricksConfig,
        *,
        environ: Mapping[str, str] | None = None,
    ) -> DatabricksTokenProvider:
        """Construct a ``DatabricksTokenProvider`` mapping ``config`` authentication fields one-to-one."""
        if isinstance(config.token_provider, DatabricksTokenProvider):
            return config.token_provider
        host, _ = config.effective_host_and_path()
        token = config.token
        if token is None and config.dsn:
            token = DatabricksConfig.from_url(config.dsn).token
        return DatabricksTokenProvider(
            host=host,
            auth_type=config.auth_type,
            token=token,
            client_id=config.client_id,
            client_secret=config.client_secret,
            oauth_scope=config.oauth_scope,
            config_file=config.config_file,
            config_profile=config.config_profile,
            cli_provider=config.cli_provider,
            cli_timeout_s=config.cli_timeout_s,
            oauth_timeout_s=config.oauth_timeout_s,
            token_callback=config.token_provider,
            ca_pem=config.ca_pem,
            environ=environ,
        )

    @classmethod
    def create_sync_rust_client(cls, config: DatabricksConfig) -> "SyncDatabricksClient":
        """Instantiate the native ``SyncDatabricksClient`` from ``config``."""
        native_mod = cast("_DatabricksModule", cls.load_native_module())
        host, http_path = config.effective_host_and_path()
        static_token, callback = cls._resolve_native_auth(config)
        if static_token is not None:
            return native_mod.SyncDatabricksClient(
                host,
                http_path,
                token=static_token,
                warehouse_id=config.warehouse_id,
                catalog=config.catalog,
                schema=config.schema,
                protocol=config.protocol,
                wait_timeout_secs=config.wait_timeout_secs,
                query_timeout_ms=config.query_timeout_ms,
                disposition=config.disposition,
                ca_pem=config.ca_pem,
                user_agent=config.user_agent,
                client_cert_pem=config.client_cert_pem,
                client_key_pem=config.client_key_pem,
                tls_profile=config.tls_profile,
            )
        return native_mod.SyncDatabricksClient(
            host,
            http_path,
            token_provider=callback,
            warehouse_id=config.warehouse_id,
            catalog=config.catalog,
            schema=config.schema,
            protocol=config.protocol,
            wait_timeout_secs=config.wait_timeout_secs,
            query_timeout_ms=config.query_timeout_ms,
            disposition=config.disposition,
            ca_pem=config.ca_pem,
            user_agent=config.user_agent,
            client_cert_pem=config.client_cert_pem,
            client_key_pem=config.client_key_pem,
            tls_profile=config.tls_profile,
        )

    @classmethod
    def create_async_rust_client(cls, config: DatabricksConfig) -> "AsyncDatabricksClient":
        """Instantiate the native ``AsyncDatabricksClient`` from ``config``."""
        native_mod = cast("_DatabricksModule", cls.load_native_module())
        host, http_path = config.effective_host_and_path()
        static_token, callback = cls._resolve_native_auth(config)
        if static_token is not None:
            return native_mod.AsyncDatabricksClient(
                host,
                http_path,
                token=static_token,
                warehouse_id=config.warehouse_id,
                catalog=config.catalog,
                schema=config.schema,
                protocol=config.protocol,
                wait_timeout_secs=config.wait_timeout_secs,
                query_timeout_ms=config.query_timeout_ms,
                disposition=config.disposition,
                ca_pem=config.ca_pem,
                user_agent=config.user_agent,
                client_cert_pem=config.client_cert_pem,
                client_key_pem=config.client_key_pem,
                tls_profile=config.tls_profile,
            )
        return native_mod.AsyncDatabricksClient(
            host,
            http_path,
            token_provider=callback,
            warehouse_id=config.warehouse_id,
            catalog=config.catalog,
            schema=config.schema,
            protocol=config.protocol,
            wait_timeout_secs=config.wait_timeout_secs,
            query_timeout_ms=config.query_timeout_ms,
            disposition=config.disposition,
            ca_pem=config.ca_pem,
            user_agent=config.user_agent,
            client_cert_pem=config.client_cert_pem,
            client_key_pem=config.client_key_pem,
            tls_profile=config.tls_profile,
        )

    @classmethod
    def encode_parameters_json(
        cls,
        parameters: str | Mapping[str, Any] | Sequence[Any] | None,
    ) -> str | None:
        """Serialize positional or named Databricks query parameters into a JSON array."""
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
            encoded_seq = [cls._encode_param_descriptor(item) for item in parameters]
            return encode_json(encoded_seq)
        return None

    @classmethod
    def _resolve_native_auth(
        cls,
        config: DatabricksConfig,
    ) -> tuple[str | None, Callable[[bool], str] | None]:
        """Resolve either a static PAT token or a refresh callback for native client creation."""
        provider = cls.build_token_provider(config)
        if config.token_provider is not None:
            return None, provider.make_callback()
        if provider.is_static():
            return provider.get_token(), None
        return None, provider.make_callback()

    @staticmethod
    def _encode_param_descriptor(
        value: Any,
        *,
        name: str | None = None,
    ) -> dict[str, str]:
        """Encode a single Python parameter value into a Databricks parameter JSON descriptor."""
        descriptor: dict[str, str] = {}
        if name is not None:
            descriptor["name"] = name.lstrip(":")

        if value is None:
            descriptor["type"] = "VOID"
            return descriptor

        if isinstance(value, bool):
            descriptor["type"] = "BOOLEAN"
            descriptor["value"] = "true" if value else "false"
            return descriptor

        if isinstance(value, int):
            descriptor["type"] = "BIGINT"
            descriptor["value"] = str(value)
            return descriptor

        if isinstance(value, float):
            descriptor["type"] = "DOUBLE"
            descriptor["value"] = str(value)
            return descriptor

        if isinstance(value, Decimal):
            descriptor["type"] = "DECIMAL"
            descriptor["value"] = str(value)
            return descriptor

        if isinstance(value, datetime):
            descriptor["type"] = "TIMESTAMP"
            descriptor["value"] = time_iso_convert(value)
            return descriptor

        if isinstance(value, date):
            descriptor["type"] = "DATE"
            descriptor["value"] = time_iso_convert(value)
            return descriptor

        if isinstance(value, (bytes, bytearray, memoryview)):
            descriptor["type"] = "BINARY"
            descriptor["value"] = base64.b64encode(bytes(value)).decode("ascii")
            return descriptor

        if isinstance(value, str):
            descriptor["type"] = "STRING"
            descriptor["value"] = value
            return descriptor

        descriptor["type"] = "STRING"
        descriptor["value"] = str(value)
        return descriptor
