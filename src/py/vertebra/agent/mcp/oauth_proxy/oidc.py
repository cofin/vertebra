"""OpenID Connect discovery and OAuth proxy configuration."""

import asyncio
import logging
import time
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING

import anyio
import msgspec

from vertebra.agent.mcp.auth import MCPAuthError
from vertebra.agent.mcp.oauth_proxy.models import (
    OIDCDiscoveryDocument,
    OIDCProxyConfig,
    RegisteredOAuthClient,
    _assert_safe_remote_url,
    _DnsResolver,
    _optional_discovered_url,
    _require_discovered_url,
)
from vertebra.agent.mcp.oauth_proxy.proxy import OAuthProxy
from vertebra.cache import AsyncCacheStore, SyncCacheStore
from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from vertebra.utils.http_client import AsyncHttpRequester

__all__ = ("OIDCProxy",)

_logger = logging.getLogger(__name__)


class OIDCProxy(OAuthProxy):
    """OAuth 2.1 proxy that discovers upstream OIDC endpoints from ``/.well-known/openid-configuration``."""

    __slots__ = ("_discovered", "_discovery_locks", "_oidc_config")

    def __init__(
        self,
        config: OIDCProxyConfig,
        *,
        client: "AsyncHttpRequester | None" = None,
        dns_resolver: _DnsResolver | None = None,
        clock: Callable[[], float] = time.time,
        preregistered_clients: Sequence[RegisteredOAuthClient] = (),
        cache_store: SyncCacheStore | AsyncCacheStore | None = None,
        cache_key_prefix: str = "vtb:oauth:",
    ) -> None:
        placeholder = config.to_proxy_config(
            authorization_endpoint=config.oidc_issuer.rstrip("/") + "/authorize",
            token_endpoint=config.oidc_issuer.rstrip("/") + "/token",
        )
        super().__init__(
            placeholder,
            client=client,
            dns_resolver=dns_resolver,
            clock=clock,
            preregistered_clients=preregistered_clients,
            cache_store=cache_store,
            cache_key_prefix=cache_key_prefix,
        )
        self._oidc_config = config
        self._discovered: OIDCDiscoveryDocument | None = None
        self._discovery_locks: dict[asyncio.AbstractEventLoop, anyio.Lock] = {}

    @property
    def oidc_config(self) -> OIDCProxyConfig:
        """Return the active ``OIDCProxyConfig``."""
        return self._oidc_config

    @property
    def discovered_metadata(self) -> OIDCDiscoveryDocument | None:
        """Return the validated OIDC discovery document once discovered, or ``None``."""
        return self._discovered

    @property
    def jwks_uri(self) -> str | None:
        """Return the discovered upstream ``jwks_uri``, or ``None`` before discovery."""
        return self._discovered.jwks_uri if self._discovered is not None else None

    def __repr__(self) -> str:
        """Render OIDC proxy summary with secrets redacted."""
        return (
            f"OIDCProxy(issuer={self._oidc_config.issuer!r}, "
            f"oidc_issuer={self._oidc_config.oidc_issuer!r}, "
            f"discovered={self._discovered is not None!r})"
        )

    @classmethod
    async def from_discovery(
        cls,
        config: OIDCProxyConfig,
        *,
        client: "AsyncHttpRequester | None" = None,
        dns_resolver: _DnsResolver | None = None,
        clock: Callable[[], float] = time.time,
        preregistered_clients: Sequence[RegisteredOAuthClient] = (),
        cache_store: SyncCacheStore | AsyncCacheStore | None = None,
        cache_key_prefix: str = "vtb:oauth:",
    ) -> "OIDCProxy":
        """Construct an ``OIDCProxy`` and immediately run OIDC Discovery 1.0."""
        proxy = cls(
            config,
            client=client,
            dns_resolver=dns_resolver,
            clock=clock,
            preregistered_clients=preregistered_clients,
            cache_store=cache_store,
            cache_key_prefix=cache_key_prefix,
        )
        await proxy.discover()
        return proxy

    async def discover(self, *, force: bool = False) -> OIDCDiscoveryDocument:
        """Fetch and validate ``{oidc_issuer}/.well-known/openid-configuration``.

        Enforces HTTPS, SSRF guards, exact OIDC Discovery 1.0 issuer equality, and valid
        HTTPS ``authorization_endpoint``, ``token_endpoint``, and ``jwks_uri`` fields.

        Raises:
            MCPAuthError: When discovery fails or the returned document violates OIDC rules.
        """
        if self._discovered is not None and not force:
            return self._discovered
        async with self._discovery_lock():
            if self._discovered is not None and not force:
                return self._discovered
            discovery_url = self._oidc_config.resolved_discovery_url()
            await _assert_safe_remote_url(
                discovery_url,
                allow_insecure_localhost=self._oidc_config.allow_insecure_localhost,
                dns_resolver=self._dns_resolver,
                enforce_os_dns=self._uses_native_client,
                label="OIDC discovery URL",
            )
            try:
                response = await self._client.request("GET", discovery_url, headers={"Accept": "application/json"})
            except Exception:
                _logger.debug("OIDC discovery fetch failed", exc_info=True)
                raise MCPAuthError("OIDC discovery endpoint request failed") from None
            if response.status != 200:
                raise MCPAuthError("OIDC discovery endpoint returned an invalid status")
            try:
                raw_doc = decode_json(response.content)
            except msgspec.DecodeError:
                raise MCPAuthError("OIDC discovery document is not valid JSON") from None
            if not isinstance(raw_doc, Mapping):
                raise MCPAuthError("OIDC discovery document must be a JSON object")
            if raw_doc.get("issuer") != self._oidc_config.oidc_issuer:
                raise MCPAuthError("OIDC discovery issuer does not match configured oidc_issuer")

            auth_ep = _require_discovered_url(
                raw_doc,
                "authorization_endpoint",
                allow_insecure_localhost=self._oidc_config.allow_insecure_localhost,
            )
            token_ep = _require_discovered_url(
                raw_doc,
                "token_endpoint",
                allow_insecure_localhost=self._oidc_config.allow_insecure_localhost,
            )
            jwks_uri = _require_discovered_url(
                raw_doc,
                "jwks_uri",
                allow_insecure_localhost=self._oidc_config.allow_insecure_localhost,
            )
            for label, endpoint_url in (
                ("authorization_endpoint", auth_ep),
                ("token_endpoint", token_ep),
                ("jwks_uri", jwks_uri),
            ):
                await _assert_safe_remote_url(
                    endpoint_url,
                    allow_insecure_localhost=self._oidc_config.allow_insecure_localhost,
                    dns_resolver=self._dns_resolver,
                    enforce_os_dns=self._uses_native_client,
                    label=f"OIDC {label}",
                )

            userinfo_ep = _optional_discovered_url(
                raw_doc,
                "userinfo_endpoint",
                allow_insecure_localhost=self._oidc_config.allow_insecure_localhost,
            )
            end_session_ep = _optional_discovered_url(
                raw_doc,
                "end_session_endpoint",
                allow_insecure_localhost=self._oidc_config.allow_insecure_localhost,
            )
            doc = OIDCDiscoveryDocument(
                issuer=self._oidc_config.oidc_issuer,
                authorization_endpoint=auth_ep,
                token_endpoint=token_ep,
                jwks_uri=jwks_uri,
                userinfo_endpoint=userinfo_ep,
                end_session_endpoint=end_session_ep,
            )
            self._config = self._oidc_config.to_proxy_config(
                authorization_endpoint=doc.authorization_endpoint,
                token_endpoint=doc.token_endpoint,
            )
            self._discovered = doc
            return doc

    async def _ensure_upstream_ready(self) -> None:
        if self._discovered is None:
            await self.discover()

    def _discovery_lock(self) -> anyio.Lock:
        loop = asyncio.get_running_loop()
        lock = self._discovery_locks.get(loop)
        if lock is None:
            for stale in [known for known in list(self._discovery_locks) if known.is_closed()]:
                self._discovery_locks.pop(stale, None)
            lock = self._discovery_locks.setdefault(loop, anyio.Lock())
        return lock
