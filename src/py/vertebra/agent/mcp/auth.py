"""Opt-in MCP HTTP authorization with application-owned issuers and credential providers."""

import asyncio
import base64
import hashlib
import logging
import math
import re
import threading
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, Literal, Protocol, runtime_checkable
from urllib.parse import quote_plus, urlencode, urlsplit, urlunsplit
from uuid import uuid4

import msgspec

from vertebra._vertebra import AsyncHttpClient
from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.cursor import decode_b64url
from vertebra.agent.core.identity import caller_identity_from_principal, extract_bearer_token
from vertebra.agent.mcp.extensions import ExtensionBinding
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION, MCPHttpResponse
from vertebra.framework.security import AuthenticatedPrincipal
from vertebra.utils.serializers import decode_json
from vertebra.utils.validation import FrozenDict, contains_control_or_whitespace, validate_https_url

if TYPE_CHECKING:
    from vertebra.agent.core.context import CallerIdentity
    from vertebra.utils.http_client import AsyncHttpRequester

__all__ = [
    "ENTERPRISE_MANAGED_AUTHORIZATION",
    "OAUTH_CLIENT_CREDENTIALS",
    "EnterpriseIdentity",
    "MCPAuthError",
    "MCPAuthPolicy",
    "MCPAuthPreview",
    "MCPTokenProvider",
    "OAuthClientRegistration",
    "OAuthServerMetadata",
    "OpaqueTokenVerifier",
    "discover_mcp_oauth_metadata",
    "extract_missing_scopes",
    "format_bearer_challenge",
    "insufficient_scope_response",
]

_logger = logging.getLogger(__name__)

OAUTH_CLIENT_CREDENTIALS: Final = "io.modelcontextprotocol/oauth-client-credentials"
ENTERPRISE_MANAGED_AUTHORIZATION: Final = "io.modelcontextprotocol/enterprise-managed-authorization"


class MCPAuthError(ValueError):
    """An OAuth profile, token verification, or exchange failed."""


class OAuthServerMetadata(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Trusted RFC 8414 metadata for a preregistered OAuth authorization server."""

    issuer: str
    token_endpoint: str
    grant_types: tuple[str, ...]
    auth_methods: tuple[str, ...]
    signing_algorithms: tuple[str, ...] = ()
    grant_profiles: tuple[str, ...] = ()
    jwks_uri: str | None = None
    authorization_endpoint: str | None = None
    registration_endpoint: str | None = None
    code_challenge_methods_supported: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        """Validate pinned OAuth endpoints and signing metadata."""
        for url in (
            self.issuer,
            self.token_endpoint,
            self.jwks_uri,
            self.authorization_endpoint,
            self.registration_endpoint,
        ):
            if url is not None:
                _https_url(url)
        if "private_key_jwt" in self.auth_methods and not any(
            alg != "none" and not alg.startswith("HS") for alg in self.signing_algorithms
        ):
            raise MCPAuthError("OAuth private_key_jwt metadata must declare an asymmetric signing algorithm")

    @classmethod
    def from_document(cls, document: Mapping[str, Any], *, issuer: str, token_endpoint: str) -> "OAuthServerMetadata":
        """Accept metadata only when its issuer and endpoint match application registration."""
        if document.get("issuer") != issuer or document.get("token_endpoint") != token_endpoint:
            raise MCPAuthError("OAuth metadata does not match the registered issuer and token endpoint")

        def strings(name: str) -> tuple[str, ...]:
            values = document.get(name, [])
            if not isinstance(values, list) or any(not isinstance(item, str) or not item for item in values):
                raise MCPAuthError("Invalid OAuth server metadata")
            return tuple(values)

        jwks = document.get("jwks_uri")
        if jwks is not None and not isinstance(jwks, str):
            raise MCPAuthError("Invalid OAuth server metadata")
        auth_endpoint = document.get("authorization_endpoint")
        if auth_endpoint is not None and not isinstance(auth_endpoint, str):
            raise MCPAuthError("Invalid OAuth server metadata")
        reg_endpoint = document.get("registration_endpoint")
        if reg_endpoint is not None and not isinstance(reg_endpoint, str):
            raise MCPAuthError("Invalid OAuth server metadata")
        return cls(
            issuer=issuer,
            token_endpoint=token_endpoint,
            auth_methods=strings("token_endpoint_auth_methods_supported"),
            grant_types=strings("grant_types_supported"),
            signing_algorithms=strings("token_endpoint_auth_signing_alg_values_supported"),
            grant_profiles=strings("authorization_grant_profiles_supported"),
            jwks_uri=jwks,
            authorization_endpoint=auth_endpoint,
            registration_endpoint=reg_endpoint,
            code_challenge_methods_supported=strings("code_challenge_methods_supported"),
        )

    def document(self) -> dict[str, Any]:
        """Produce authorization-server metadata from public application configuration."""
        document: dict[str, Any] = {
            "issuer": self.issuer,
            "token_endpoint": self.token_endpoint,
            "grant_types_supported": list(self.grant_types),
            "token_endpoint_auth_methods_supported": list(self.auth_methods),
        }
        if self.signing_algorithms:
            document["token_endpoint_auth_signing_alg_values_supported"] = list(self.signing_algorithms)
        if self.grant_profiles:
            document["authorization_grant_profiles_supported"] = list(self.grant_profiles)
        if self.jwks_uri is not None:
            document["jwks_uri"] = self.jwks_uri
        if self.authorization_endpoint is not None:
            document["authorization_endpoint"] = self.authorization_endpoint
        if self.registration_endpoint is not None:
            document["registration_endpoint"] = self.registration_endpoint
        if self.code_challenge_methods_supported:
            document["code_challenge_methods_supported"] = list(self.code_challenge_methods_supported)
        return document

    def supports(self, extension: str) -> bool:
        """Check whether metadata advertises a supported MCP OAuth profile."""
        if extension == OAUTH_CLIENT_CREDENTIALS:
            return _CLIENT_CREDENTIALS in self.grant_types and bool(
                {"private_key_jwt", "client_secret_basic"}.intersection(self.auth_methods)
            )
        return extension == ENTERPRISE_MANAGED_AUTHORIZATION and (
            _JWT_GRANT in self.grant_types and _ID_JAG_PROFILE in self.grant_profiles
        )


@runtime_checkable
class OpaqueTokenVerifier(Protocol):
    """Protocol satisfied by opaque token verifiers such as ``TokenInfoVerifier``."""

    @property
    def endpoint(self) -> str:
        """Return the remote token verification endpoint URL."""
        ...

    @property
    def audiences(self) -> tuple[str, ...] | None:
        """Return allowed audience identifiers, or ``None`` when unchecked."""
        ...

    @property
    def issuer(self) -> str | None:
        """Return the required issuer identifier, or ``None`` when unchecked."""
        ...

    @property
    def use_bearer_header(self) -> bool:
        """Return whether requests send ``GET`` with an ``Authorization: Bearer`` header."""
        ...

    async def verify_token(self, token: str) -> AuthenticatedPrincipal:
        """Verify an opaque access token and return the resolved principal."""
        ...


class MCPAuthPolicy:
    """Verify inbound access tokens and supply MCP OAuth discovery and step-up challenges.

    A token that passes verification and the scope check is accepted again without
    calling ``verify_access`` for ``verification_cache_seconds``, or until the token
    expires when that comes first. A token revoked at the issuer is therefore accepted
    for at most ``verification_cache_seconds`` after revocation. Call
    ``invalidate_verification`` to drop a token at once, or pass
    ``verification_cache_seconds=0`` to verify every request. The cache holds at most
    1024 tokens, keyed by SHA-256 digest; the token text is not retained.

    Args:
        resource: HTTPS identifier of the protected MCP resource.
        metadata: Pinned authorization-server metadata.
        verify_access: Verifier that returns the principal for an access token. A `JWKSVerifier`
            used here needs `JWKSConfig.audience` set to `resource`.
        scopes: Scopes every request must carry.
        client_credentials: Advertise the OAuth client-credentials profile.
        enterprise_managed: Advertise the enterprise-managed authorization profile.
        publish_authorization_metadata: Serve RFC 8414 metadata on the issuer origin.
        verification_cache_seconds: Lifetime of a verified token in the cache, from 0 to 300.
        clock: Source of the current Unix time.

    Raises:
        MCPAuthError: When the configuration is invalid or a profile is unavailable.
    """

    def __init__(
        self,
        *,
        resource: str,
        metadata: OAuthServerMetadata,
        verify_access: "_VerifyToken",
        scopes: tuple[str, ...] = (),
        tool_scopes: Mapping[str, Sequence[str]] | None = None,
        allowed_origins: Sequence[str] | None = None,
        client_credentials: bool = False,
        enterprise_managed: bool = False,
        publish_authorization_metadata: bool = False,
        verification_cache_seconds: float = 30.0,
        clock: Callable[[], float] = time.time,
    ) -> None:
        _https_url(resource)
        if (
            not math.isfinite(verification_cache_seconds)
            or not 0 <= verification_cache_seconds <= _VERIFICATION_CACHE_MAX_SECONDS
        ):
            raise MCPAuthError("OAuth verification cache lifetime must be between zero and 300 seconds")
        self._verification_ttl = float(verification_cache_seconds)
        self._verifications: dict[bytes, tuple[float, CallerIdentity]] = {}
        self._verifications_lock = threading.Lock()
        self.resource = resource
        self.metadata = metadata
        self.scopes = _scopes(scopes)
        normalized_tool_scopes: dict[str, tuple[str, ...]] = {}
        if tool_scopes is not None:
            for tool_name, required in tool_scopes.items():
                if not tool_name.strip():
                    raise MCPAuthError("Tool scope entries require a non-empty tool name")
                normalized_tool_scopes[tool_name] = _scopes(tuple(required))
        self._tool_scopes: FrozenDict[str, tuple[str, ...]] = FrozenDict(normalized_tool_scopes)
        self._allowed_origins: frozenset[str] | None = (
            frozenset(allowed_origins) if allowed_origins is not None else None
        )
        self._resource_metadata = _well_known(resource, _METADATA_RESOURCE)
        self._verify_access = verify_access
        self._clock = clock
        self._extensions = tuple(
            extension
            for extension, enabled in (
                (OAUTH_CLIENT_CREDENTIALS, client_credentials),
                (ENTERPRISE_MANAGED_AUTHORIZATION, enterprise_managed),
            )
            if enabled
        )
        if any(not metadata.supports(extension) for extension in self._extensions):
            raise MCPAuthError("Configured MCP authorization profile is unavailable from the registered issuer")
        if publish_authorization_metadata and urlsplit(resource).netloc != urlsplit(metadata.issuer).netloc:
            raise MCPAuthError("Publish OAuth authorization-server metadata on the configured issuer origin")
        self._publish_authorization_metadata = publish_authorization_metadata

    @property
    def resource_metadata_url(self) -> str:
        """Return the RFC 9728 protected-resource metadata URL for this policy."""
        return self._resource_metadata

    @property
    def tool_scopes(self) -> Mapping[str, tuple[str, ...]]:
        """Return immutable per-tool required scopes configured on this policy."""
        return self._tool_scopes

    @property
    def verifier(self) -> "_VerifyToken":
        """Return the token verifier configured on this policy."""
        return self._verify_access

    def required_scopes_for_tool(
        self,
        tool_name: str,
        *,
        extra_scopes: Sequence[str] = (),
    ) -> tuple[str, ...]:
        """Return deduplicated required scopes for invoking ``tool_name``."""
        combined = (*self.scopes, *self._tool_scopes.get(tool_name, ()), *extra_scopes)
        return _scopes(combined)

    def step_up_challenge(
        self,
        scopes: Sequence[str],
        *,
        origin: str | None = None,
        error_description: str | None = None,
    ) -> MCPHttpResponse:
        """Build a SEP-835 HTTP 403 ``insufficient_scope`` challenge response."""
        merged = _scopes((*self.scopes, *scopes))
        resolved_origin = self._resolve_challenge_origin(None, origin) if origin is not None else None
        return insufficient_scope_response(
            merged,
            resource_metadata=self._resource_metadata,
            origin=resolved_origin,
            error_description=error_description,
        )

    def authorize_tool_call(
        self,
        identity: "CallerIdentity",
        tool_name: str,
        *,
        required_scopes: Sequence[str] = (),
        origin: str | None = None,
    ) -> MCPHttpResponse | None:
        """Verify per-tool scopes against ``identity`` or return a SEP-835 HTTP 403 challenge."""
        needed = self.required_scopes_for_tool(tool_name, extra_scopes=required_scopes)
        if needed and not set(needed).issubset(identity.scopes):
            return self.step_up_challenge(needed, origin=origin)
        return None

    def metadata_documents(self) -> dict[str, dict[str, Any]]:
        """Return public, issuer-pinned RFC 9728 and optional RFC 8414 documents by path."""
        supported = list(
            dict.fromkeys(
                (
                    *self.scopes,
                    *(scope for scopes in self._tool_scopes.values() for scope in scopes),
                )
            )
        )
        protected_resource = {
            "resource": self.resource,
            "authorization_servers": [self.metadata.issuer],
            "scopes_supported": supported,
            "bearer_methods_supported": ["header"],
        }
        documents = {urlsplit(self._resource_metadata).path: protected_resource}
        if self._publish_authorization_metadata:
            documents[urlsplit(_well_known(self.metadata.issuer, _METADATA_SERVER)).path] = self.metadata.document()
        return documents

    def extension_bindings(self) -> tuple[ExtensionBinding, ...]:
        """Advertise only explicitly enabled and available stable HTTP auth profiles."""
        return tuple(
            ExtensionBinding(
                identifier=identifier,
                revision=_AUTH_REVISION,
                source=_AUTH_SOURCES + f"{slug}/{_AUTH_REVISION}/{slug}.mdx",
                protocol_versions=(MCP_PROTOCOL_VERSION,),
                capability_only=True,
                require_peer_opt_in=False,
            )
            for identifier in self._extensions
            for slug in (identifier.split("/", 1)[1],)
        )

    async def authorize(
        self,
        headers: Mapping[str, str],
        *,
        validated_origin: str | None = None,
    ) -> "CallerIdentity | MCPHttpResponse":
        """Return a verified connection identity or a redacted bearer challenge."""
        raw_token = extract_bearer_token(headers)
        duplicates = getattr(headers, "duplicates", ())
        origin = None if "origin" in duplicates else headers.get("origin")
        resolved_origin = self._resolve_challenge_origin(origin, validated_origin)
        if raw_token is None:
            return self._challenge(401, resolved_origin)
        if not _BEARER_TOKEN.fullmatch(raw_token):
            return self._challenge(401, resolved_origin, "invalid_token")
        ttl = self._verification_ttl
        digest = b""
        if ttl:
            digest = hashlib.sha256(raw_token.encode()).digest()
            with self._verifications_lock:
                cached = self._verifications.get(digest)
            if cached is not None and cached[0] > self._clock():
                return cached[1]
        try:
            principal = await _verified(
                self._verify_access, raw_token, issuer=self.metadata.issuer, audience=self.resource, clock=self._clock
            )
        except MCPAuthError:
            return self._challenge(401, resolved_origin, "invalid_token")
        if not set(self.scopes).issubset(principal.scopes):
            return self._challenge(403, resolved_origin, "insufficient_scope")
        identity = caller_identity_from_principal(principal)
        if ttl:
            now = self._clock()
            principal_exp = _expiry(principal)
            deadline = now + min(ttl, principal_exp - now) if principal_exp > 0.0 else now + ttl
            self._remember(digest, deadline, now, identity)
        return identity

    def invalidate_verification(self, token: str | None = None) -> None:
        """Drop cached verification results so the next request verifies again.

        Args:
            token: Access token to drop. ``None`` drops every cached token.
        """
        with self._verifications_lock:
            if token is None:
                self._verifications.clear()
            else:
                self._verifications.pop(hashlib.sha256(token.encode()).digest(), None)

    def _remember(self, digest: bytes, deadline: float, now: float, identity: "CallerIdentity") -> None:
        verifications = self._verifications
        with self._verifications_lock:
            verifications.pop(digest, None)
            if deadline <= now:
                return
            if len(verifications) >= _VERIFICATION_CACHE_CAPACITY:
                del verifications[next(iter(verifications))]
            verifications[digest] = (deadline, identity)

    def _resolve_challenge_origin(self, raw_origin: str | None, validated_origin: str | None) -> str | None:
        if validated_origin is not None:
            return validated_origin if _is_safe_cors_origin(validated_origin) else None
        if raw_origin is None or not _is_safe_cors_origin(raw_origin):
            return None
        if self._allowed_origins is not None:
            if raw_origin in self._allowed_origins:
                return raw_origin
            if "*" in self._allowed_origins:
                return "*"
            return None
        return "*"

    def _challenge(self, status: int, origin: str | None, error: str | None = None) -> MCPHttpResponse:
        if error == "insufficient_scope":
            return insufficient_scope_response(
                self.scopes,
                resource_metadata=self._resource_metadata,
                origin=origin,
            )
        fields = [f'resource_metadata="{_quote_challenge_value(self._resource_metadata)}"']
        if self.scopes:
            fields.append(f'scope="{_quote_challenge_value(" ".join(self.scopes))}"')
        if error is not None:
            fields.append(f'error="{_quote_challenge_value(error)}"')
        return _challenge_response(status, "Bearer " + ", ".join(fields), origin)


class OAuthClientRegistration(msgspec.Struct, frozen=True, kw_only=True):
    """Credentials explicitly registered with one authorization server or IdP."""

    metadata: OAuthServerMetadata
    client_id: str
    auth_method: "_AuthMethod"
    secret_provider: "_Credential | None" = None
    sign_assertion: "_SignAssertion | None" = None
    signing_algorithm: str | None = None

    def __post_init__(self) -> None:
        """Reject unavailable or incorrectly registered authentication methods."""
        if (
            not self.client_id.strip()
            or self.auth_method not in _AUTH_METHODS
            or self.auth_method not in self.metadata.auth_methods
        ):
            raise MCPAuthError("Registered OAuth client authentication method is unavailable")
        if self.auth_method == "private_key_jwt":
            algorithm = self.signing_algorithm
            if (
                self.sign_assertion is None
                or algorithm is None
                or algorithm not in self.metadata.signing_algorithms
                or algorithm == "none"
                or algorithm.startswith("HS")
            ):
                raise MCPAuthError("OAuth private_key_jwt requires an advertised asymmetric signer")
        elif self.auth_method in {"client_secret_basic", "client_secret_post"} and self.secret_provider is None:
            raise MCPAuthError("Registered OAuth client authentication requires a secret provider")

    async def authenticate(self, data: dict[str, str], headers: dict[str, str], now: float) -> None:
        """Attach credentials scoped to the metadata issuer and selected authentication method."""
        if self.auth_method == "none":
            data["client_id"] = self.client_id
            return
        if self.auth_method == "private_key_jwt" and self.sign_assertion is not None:
            try:
                assertion = await maybe_await(
                    self.sign_assertion(
                        {
                            "iss": self.client_id,
                            "sub": self.client_id,
                            "aud": self.metadata.issuer,
                            "iat": int(now),
                            "exp": int(now) + 60,
                            "jti": uuid4().hex,
                        }
                    )
                )
                header = _jwt_header(assertion)
            except Exception:
                _logger.debug("OAuth client assertion generation failed", exc_info=True)
                raise MCPAuthError("OAuth client credentials could not be obtained") from None
            if header.get("alg") != self.signing_algorithm:
                raise MCPAuthError("OAuth client credentials could not be obtained")
            data.update({"client_assertion_type": _CLIENT_ASSERTION, "client_assertion": assertion})
            return
        if self.secret_provider is None:
            raise MCPAuthError("OAuth client credentials could not be obtained")
        try:
            secret: Any = await maybe_await(self.secret_provider())
        except Exception:
            _logger.debug("OAuth client secret provider failed", exc_info=True)
            raise MCPAuthError("OAuth client credentials could not be obtained") from None
        if not isinstance(secret, str) or not secret:
            raise MCPAuthError("OAuth client credentials could not be obtained")
        if self.auth_method == "client_secret_basic":
            pair = f"{quote_plus(self.client_id)}:{quote_plus(secret)}".encode()
            headers["Authorization"] = "Basic " + base64.b64encode(pair).decode("ascii")
        else:
            data.update({"client_id": self.client_id, "client_secret": secret})


class EnterpriseIdentity(msgspec.Struct, frozen=True, kw_only=True):
    """Enterprise SSO identity and issuer-specific verification for the ID-JAG exchange."""

    registration: OAuthClientRegistration
    identity_assertion: "_Credential"
    verify_identity: "_VerifyToken"
    verify_grant: "_VerifyToken"


class MCPAuthPreview(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Non-secret description of the requested MCP authorization."""

    resource: str
    scopes: tuple[str, ...]
    issuer: str
    extension: str


async def discover_mcp_oauth_metadata(
    resource: str,
    *,
    issuer: str,
    token_endpoint: str,
    client: "AsyncHttpRequester | None" = None,
    resource_metadata_url: str | None = None,
) -> OAuthServerMetadata:
    """Discover authorization metadata without changing the preregistered credential destination.

    Pass the resource metadata URL from a Bearer challenge when the resource
    supplies one. The discovery client must be configured without credentials and must not
    follow redirects; without one, a native client is used for the call.
    """
    for url in (resource, issuer, token_endpoint):
        _https_url(url)
    resource_parts = urlsplit(resource)
    root = urlunsplit((resource_parts.scheme, resource_parts.netloc, "", "", ""))
    urls: tuple[str, ...] = (_well_known(resource, _METADATA_RESOURCE), root + _METADATA_RESOURCE)
    if resource_metadata_url is not None:
        _https_url(resource_metadata_url)
        if urlsplit(resource_metadata_url).netloc != resource_parts.netloc:
            raise MCPAuthError("OAuth resource metadata must match the registered resource origin")
        urls = (resource_metadata_url,)
    requester = _requester(client)
    protected = await _get_metadata(requester, *urls)
    authorization_servers = protected.get("authorization_servers")
    if (
        protected.get("resource") != resource
        or not isinstance(authorization_servers, list)
        or issuer not in authorization_servers
    ):
        raise MCPAuthError("OAuth metadata does not match the registered resource and issuer")
    document = await _get_metadata(
        requester,
        _well_known(issuer, _METADATA_SERVER),
        _well_known(issuer, _METADATA_OIDC),
        issuer.rstrip("/") + _METADATA_OIDC,
    )
    return OAuthServerMetadata.from_document(document, issuer=issuer, token_endpoint=token_endpoint)


class MCPTokenProvider:
    """Supply an expiring MCP access token through the Python MCP client token-provider seam.

    A cached token is returned without taking a lock. With an enterprise identity, the
    cached token is returned only while the identity assertion text is unchanged, and
    ``verify_identity`` runs only when a new token is obtained.
    """

    def __init__(
        self,
        *,
        resource: str,
        registration: OAuthClientRegistration,
        verify_access: "_VerifyToken",
        client: "AsyncHttpRequester | None" = None,
        scopes: tuple[str, ...] = (),
        enterprise: EnterpriseIdentity | None = None,
        max_cache_seconds: float = 60,
        clock: Callable[[], float] = time.time,
    ) -> None:
        _https_url(resource)
        extension = ENTERPRISE_MANAGED_AUTHORIZATION if enterprise is not None else OAUTH_CLIENT_CREDENTIALS
        if not registration.metadata.supports(extension) or (enterprise is None and registration.auth_method == "none"):
            raise MCPAuthError("Requested MCP authorization profile is unavailable from the registered issuer")
        if enterprise is not None and _TOKEN_EXCHANGE not in enterprise.registration.metadata.grant_types:
            raise MCPAuthError("Registered enterprise IdP does not support token exchange")
        if not math.isfinite(max_cache_seconds) or not 0 <= max_cache_seconds <= 300:
            raise MCPAuthError("OAuth token cache lifetime must be between zero and 300 seconds")
        self._preview = MCPAuthPreview(
            resource=resource, scopes=_scopes(scopes), issuer=registration.metadata.issuer, extension=extension
        )
        self._registration = registration
        self._verify_access = verify_access
        self._client = _requester(client)
        self._enterprise = enterprise
        self._ttl = max_cache_seconds
        self._clock = clock
        self._state_lock = threading.Lock()
        self._locks: dict[asyncio.AbstractEventLoop, asyncio.Lock] = {}
        self._generation = 0
        self._cache: tuple[bytes, str, float] | None = None

    def preview(self) -> MCPAuthPreview:
        """Return the pinned issuer, resource, requested scopes, and protocol profile."""
        return self._preview

    async def invalidate(self) -> None:
        """Discard any cached access token after credential rotation or revocation."""
        with self._state_lock:
            self._generation += 1
            self._cache = None

    async def __call__(self) -> str:
        """Return a verified access token for the configured profile and current principal."""
        enterprise = self._enterprise
        assertion = ""
        key: bytes | None = None
        if enterprise is not None:
            try:
                raw_assertion: Any = await maybe_await(enterprise.identity_assertion())
            except Exception:
                _logger.debug("Enterprise identity assertion provider failed", exc_info=True)
                raise MCPAuthError("Enterprise identity assertion is unavailable") from None
            if not isinstance(raw_assertion, str) or not raw_assertion:
                raise MCPAuthError("Enterprise identity assertion is unavailable")
            assertion = raw_assertion
            key = hashlib.sha256(assertion.encode()).digest()
        token = self._cached_token(key)
        if token is not None:
            return token
        async with self._loop_lock():
            token = self._cached_token(key)
            if token is not None:
                return token
            return await self._issue(enterprise, assertion, key)

    def _loop_lock(self) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        with self._state_lock:
            lock = self._locks.get(loop)
            if lock is None:
                for stale in [known for known in list(self._locks) if known.is_closed()]:
                    self._locks.pop(stale, None)
                lock = self._locks.setdefault(loop, asyncio.Lock())
            return lock

    def _cached_token(self, key: bytes | None) -> str | None:
        with self._state_lock:
            cached = self._cache
        if cached is not None and (key is None or cached[0] == key) and cached[2] > self._clock():
            return cached[1]
        return None

    async def _issue(self, enterprise: EnterpriseIdentity | None, assertion: str, key: bytes | None) -> str:
        with self._state_lock:
            generation = self._generation
        identity: AuthenticatedPrincipal | None = None
        if enterprise is None:
            fields = self._target_fields()
            fields["grant_type"] = _CLIENT_CREDENTIALS
        else:
            identity = await _verified(
                enterprise.verify_identity,
                assertion,
                issuer=enterprise.registration.metadata.issuer,
                audience=enterprise.registration.client_id,
                clock=self._clock,
            )
            fields = await self._exchange_grant(enterprise, assertion, identity)
        issued = await self._post(self._registration, fields)
        token = issued.get("access_token")
        kind = issued.get("token_type")
        if (
            not isinstance(kind, str)
            or kind.lower() != "bearer"
            or not isinstance(token, str)
            or not _BEARER_TOKEN.fullmatch(token)
            or token in {assertion, fields.get("assertion")}
        ):
            raise MCPAuthError("OAuth endpoint did not issue a usable access token")
        principal = await _verified(
            self._verify_access,
            token,
            issuer=self._preview.issuer,
            audience=self._preview.resource,
            clock=self._clock,
        )
        if not set(self._preview.scopes).issubset(principal.scopes):
            raise MCPAuthError("OAuth access token lacks requested scopes")
        token_ttl = issued.get("expires_in")
        ttl = self._ttl
        if type(token_ttl) is int or (isinstance(token_ttl, float) and math.isfinite(token_ttl)):
            ttl = min(ttl, token_ttl)
        now = self._clock()
        expiry = min(_expiry(principal), now + ttl)
        if identity is not None:
            expiry = min(expiry, _expiry(identity))
        with self._state_lock:
            if generation == self._generation:
                self._cache = (key or b"", token, expiry) if expiry > now else None
        return token

    def _target_fields(self) -> dict[str, str]:
        fields = {"resource": self._preview.resource}
        if self._preview.scopes:
            fields["scope"] = " ".join(self._preview.scopes)
        return fields

    async def _exchange_grant(
        self, enterprise: EnterpriseIdentity, assertion: str, identity: AuthenticatedPrincipal
    ) -> dict[str, str]:
        response = await self._post(
            enterprise.registration,
            {
                **self._target_fields(),
                "grant_type": _TOKEN_EXCHANGE,
                "requested_token_type": _ID_JAG,
                "audience": self._preview.issuer,
                "subject_token": assertion,
                "subject_token_type": _ID_TOKEN,
            },
        )
        grant = response.get("access_token")
        if (
            response.get("issued_token_type") != _ID_JAG
            or response.get("token_type") != "N_A"
            or not isinstance(grant, str)
            or not grant
            or grant == assertion
        ):
            raise MCPAuthError("Enterprise IdP did not issue an ID-JAG")
        try:
            grant_header = _jwt_header(grant)
        except ValueError:
            raise MCPAuthError("Enterprise IdP did not issue a typed ID-JAG") from None
        if grant_header.get("typ") != "oauth-id-jag+jwt":
            raise MCPAuthError("Enterprise IdP did not issue a typed ID-JAG")
        verified = await _verified(
            enterprise.verify_grant,
            grant,
            issuer=enterprise.registration.metadata.issuer,
            audience=self._preview.issuer,
            clock=self._clock,
        )
        issued_at = verified.claims.get("iat")
        jwt_id = verified.claims.get("jti")
        if (
            not isinstance(jwt_id, str)
            or not jwt_id
            or not isinstance(issued_at, (int, float))
            or isinstance(issued_at, bool)
            or not 0 < issued_at <= self._clock() < _expiry(verified)
        ):
            raise MCPAuthError("Enterprise ID-JAG has invalid issuance claims")
        if (
            verified.sub != identity.sub
            or verified.claims.get("resource") != self._preview.resource
            or verified.claims.get("client_id") != self._registration.client_id
            or not set(self._preview.scopes).issubset(verified.scopes)
        ):
            raise MCPAuthError("Enterprise ID-JAG has an invalid subject, resource, client, or scope")
        return {**self._target_fields(), "grant_type": _JWT_GRANT, "assertion": grant}

    async def _post(self, registration: OAuthClientRegistration, data: dict[str, str]) -> Mapping[str, Any]:
        endpoint = registration.metadata.token_endpoint
        headers = {"Accept": "application/json"}
        await registration.authenticate(data, headers, self._clock())
        headers["Content-Type"] = "application/x-www-form-urlencoded"
        try:
            response = await self._client.request("POST", endpoint, headers=headers, body=urlencode(data).encode())
        except Exception:
            _logger.debug("OAuth token endpoint request failed", exc_info=True)
            raise MCPAuthError("OAuth token endpoint returned an invalid response") from None
        if response.status != 200:
            raise MCPAuthError("OAuth token endpoint returned an invalid response")
        try:
            document = decode_json(response.content)
        except msgspec.DecodeError:
            raise MCPAuthError("OAuth token endpoint returned an invalid response") from None
        if not isinstance(document, Mapping):
            raise MCPAuthError("OAuth token endpoint returned an invalid response")
        return document


def format_bearer_challenge(
    *,
    error: str | None = None,
    scope: Sequence[str] = (),
    resource_metadata: str | None = None,
    error_description: str | None = None,
) -> str:
    """Build a safely quoted RFC 6750 / RFC 9728 / SEP-835 ``WWW-Authenticate`` header value."""
    normalized_scopes = _scopes(tuple(scope)) if scope else ()
    fields: list[str] = []
    if error is not None:
        if not _CHALLENGE_ERROR_TOKEN.fullmatch(error):
            raise MCPAuthError("Invalid OAuth challenge error token")
        fields.append(f'error="{error}"')
    if normalized_scopes:
        fields.append(f'scope="{_quote_challenge_value(" ".join(normalized_scopes))}"')
    if resource_metadata is not None:
        if contains_control_or_whitespace(resource_metadata):
            raise MCPAuthError("Invalid OAuth resource_metadata URL")
        fields.append(f'resource_metadata="{_quote_challenge_value(resource_metadata)}"')
    if error_description is not None:
        fields.append(f'error_description="{_quote_challenge_value(error_description)}"')
    return "Bearer " + ", ".join(fields) if fields else "Bearer"


def insufficient_scope_response(
    scopes: Sequence[str],
    *,
    resource_metadata: str | None = None,
    origin: str | None = None,
    error_description: str | None = None,
) -> MCPHttpResponse:
    """Build a SEP-835 HTTP 403 response advertising missing required OAuth scopes."""
    header = format_bearer_challenge(
        error="insufficient_scope",
        scope=scopes,
        resource_metadata=resource_metadata,
        error_description=error_description,
    )
    safe_origin = origin if origin == "*" or (origin is not None and _is_safe_cors_origin(origin)) else None
    return _challenge_response(403, header, safe_origin)


def extract_missing_scopes(exc_or_message: BaseException | str) -> tuple[str, ...]:
    """Extract missing OAuth scope names from a guard exception or error message."""
    if isinstance(exc_or_message, BaseException):
        for attr in ("missing_scopes", "required_scopes"):
            raw = getattr(exc_or_message, attr, None)
            if isinstance(raw, (set, frozenset)):
                return tuple(sorted(item for item in raw if isinstance(item, str) and _SCOPE_TOKEN.fullmatch(item)))
            if isinstance(raw, Sequence) and not isinstance(raw, (str, bytes)):
                return tuple(
                    dict.fromkeys(item for item in raw if isinstance(item, str) and _SCOPE_TOKEN.fullmatch(item))
                )
        text = str(exc_or_message)
    else:
        text = exc_or_message
    match = _MISSING_SCOPES_RE.search(text)
    if match is None:
        return ()
    extracted: list[str] = []
    for raw_part in match.group(1).split(","):
        candidate = raw_part.strip().strip("'\"")
        if candidate and _SCOPE_TOKEN.fullmatch(candidate):
            extracted.append(candidate)
    return tuple(dict.fromkeys(extracted))


_CLIENT_CREDENTIALS = "client_credentials"
_CLIENT_ASSERTION = "urn:ietf:params:oauth:client-assertion-type:jwt-bearer"
_JWT_GRANT = "urn:ietf:params:oauth:grant-type:jwt-bearer"
_TOKEN_EXCHANGE = "urn:ietf:params:oauth:grant-type:token-exchange"
_ID_TOKEN = "urn:ietf:params:oauth:token-type:id_token"
_ID_JAG = "urn:ietf:params:oauth:token-type:id-jag"
_ID_JAG_PROFILE = "urn:ietf:params:oauth:grant-profile:id-jag"
_METADATA_RESOURCE = "/.well-known/oauth-protected-resource"
_METADATA_SERVER = "/.well-known/oauth-authorization-server"
_METADATA_OIDC = "/.well-known/openid-configuration"
_AUTH_REVISION = "2026-07-28"
_AUTH_SOURCES = (
    "https://github.com/modelcontextprotocol/ext-auth/blob/15ca394e00a66434520b9ade26294999295a43ae/"
    "specification/stable/"
)
_SCOPE_TOKEN = re.compile(r"[\x21\x23-\x5b\x5d-\x7e]+")
_BEARER_TOKEN = re.compile(r"[a-zA-Z0-9._~+/-]+=*")
_CHALLENGE_ERROR_TOKEN = re.compile(r"[\x20-\x21\x23-\x5b\x5d-\x7e]+")
_MISSING_SCOPES_RE = re.compile(r"Missing required scopes:\s*\[([^\]]+)\]")
_AUTH_METHODS = frozenset({"private_key_jwt", "client_secret_basic", "client_secret_post", "none"})
_VERIFICATION_CACHE_CAPACITY = 1024
_VERIFICATION_CACHE_MAX_SECONDS = 300

type _VerifyToken = Callable[[str], AuthenticatedPrincipal | Awaitable[AuthenticatedPrincipal]]
type _Credential = Callable[[], str | Awaitable[str]]
type _SignAssertion = Callable[[Mapping[str, Any]], str | Awaitable[str]]
type _AuthMethod = Literal["private_key_jwt", "client_secret_basic", "client_secret_post", "none"]


def _https_url(value: str) -> None:
    try:
        validate_https_url(value, label="OAuth URL")
    except ValueError:
        raise MCPAuthError("Invalid OAuth HTTPS identifier or endpoint") from None


def _is_safe_cors_origin(origin: str) -> bool:
    if not origin or not origin.isascii() or contains_control_or_whitespace(origin):
        return False
    try:
        parsed = urlsplit(origin)
        port = parsed.port
    except ValueError:
        return False
    return (
        parsed.scheme in {"http", "https"}
        and bool(parsed.hostname)
        and parsed.username is None
        and parsed.password is None
        and port != 0
        and parsed.path == ""
        and "?" not in origin
        and "#" not in origin
    )


def _well_known(uri: str, basename: str) -> str:
    parts = urlsplit(uri)
    return urlunsplit((parts.scheme, parts.netloc, basename + parts.path.rstrip("/"), "", ""))


def _scopes(scopes: tuple[str, ...]) -> tuple[str, ...]:
    if any(not _SCOPE_TOKEN.fullmatch(scope) for scope in scopes):
        raise MCPAuthError("Invalid OAuth scope")
    return tuple(dict.fromkeys(scopes))


def _quote_challenge_value(value: str) -> str:
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in value):
        raise MCPAuthError("Invalid control character in OAuth challenge header")
    return value.replace("\\", "\\\\").replace('"', '\\"')


def _challenge_response(status: int, www_authenticate: str, origin: str | None) -> MCPHttpResponse:
    headers = {"WWW-Authenticate": www_authenticate, "Cache-Control": "no-store"}
    if origin == "*":
        headers.update(
            {
                "Access-Control-Allow-Origin": "*",
                "Access-Control-Expose-Headers": "WWW-Authenticate",
            }
        )
    elif origin:
        headers.update(
            {
                "Access-Control-Allow-Origin": origin,
                "Access-Control-Expose-Headers": "WWW-Authenticate",
                "Vary": "Origin",
            }
        )
    return MCPHttpResponse(status=status, headers=headers)


def _expiry(principal: AuthenticatedPrincipal) -> float:
    stamp = principal.claims.get("exp")
    if isinstance(stamp, bool) or not isinstance(stamp, (float, int)):
        return 0.0
    try:
        return float(stamp) if math.isfinite(stamp) else 0.0
    except OverflowError:
        return 0.0


def _jwt_header(token: str) -> Mapping[str, Any]:
    encoded, claims, signature = token.split(".")
    header = decode_json(decode_b64url(encoded, validate=False))
    if not claims or not signature or not isinstance(header, Mapping):
        raise ValueError("Invalid OAuth JWT envelope")
    return header


async def _verified(
    verify: _VerifyToken, token: str, *, issuer: str, audience: str, clock: Callable[[], float]
) -> AuthenticatedPrincipal:
    try:
        principal: Any = await maybe_await(verify(token))
    except Exception:
        _logger.debug("OAuth token verification failed", exc_info=True)
        raise MCPAuthError("OAuth token verification failed") from None
    if not isinstance(principal, AuthenticatedPrincipal):
        raise MCPAuthError("OAuth token verification failed")
    claims = principal.claims
    verifier_candidate: object = verify
    if isinstance(verifier_candidate, OpaqueTokenVerifier):
        if not principal.sub.strip():
            raise MCPAuthError("OAuth token issuer, audience, expiry, or subject is invalid")
        claimed_iss = claims.get("iss")
        if claimed_iss is not None and claimed_iss != (verifier_candidate.issuer or issuer):
            raise MCPAuthError("OAuth token issuer, audience, expiry, or subject is invalid")
        if verifier_candidate.audiences is None and (
            claims.get("aud") not in (audience, [audience], (audience,)) and claims.get("azp") != audience
        ):
            raise MCPAuthError("OAuth token issuer, audience, expiry, or subject is invalid")
        if "exp" in claims:
            if _expiry(principal) <= clock():
                raise MCPAuthError("OAuth token issuer, audience, expiry, or subject is invalid")
        elif not verifier_candidate.use_bearer_header:
            raise MCPAuthError("OAuth token issuer, audience, expiry, or subject is invalid")
        return principal
    if (
        claims.get("iss") != issuer
        or claims.get("aud") not in (audience, [audience], (audience,))
        or _expiry(principal) <= clock()
        or not principal.sub.strip()
    ):
        raise MCPAuthError("OAuth token issuer, audience, expiry, or subject is invalid")
    return principal


def _requester(client: "AsyncHttpRequester | None") -> "AsyncHttpRequester":
    """Return ``client`` or a new native client, refusing one that follows redirects."""
    if client is None:
        return AsyncHttpClient(follow_redirects=False)
    if isinstance(client, AsyncHttpClient) and client.follow_redirects:
        raise MCPAuthError("OAuth requests require an HTTP client that does not follow redirects")
    return client


async def _get_metadata(client: "AsyncHttpRequester", *urls: str) -> Mapping[str, Any]:
    for url in dict.fromkeys(urls):
        try:
            response = await client.request("GET", url, headers={"Accept": "application/json"})
        except Exception:
            _logger.debug("OAuth metadata endpoint request failed", exc_info=True)
            raise MCPAuthError("OAuth metadata endpoint returned an invalid response") from None
        if response.status in (404, 410):
            continue
        if response.status != 200:
            raise MCPAuthError("OAuth metadata endpoint returned an invalid response")
        try:
            document = decode_json(response.content)
        except msgspec.DecodeError:
            raise MCPAuthError("OAuth metadata endpoint returned an invalid response") from None
        if not isinstance(document, Mapping):
            raise MCPAuthError("OAuth metadata endpoint returned an invalid response")
        return document
    raise MCPAuthError("OAuth metadata endpoint was not found")
