"""Google Cloud identity auth provider and shared no-redirect JSON HTTP transport."""

import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any
from urllib.parse import urlsplit

from vertebra._vertebra import (
    AsyncGcpIdTokenCache,
    AsyncGcpTokenCache,
    SyncGcpIdTokenCache,
    SyncGcpTokenCache,
)
from vertebra.agent.core.validation import is_googleapis_https_url
from vertebra.typing import VertebraError
from vertebra.utils.validation import contains_control_or_whitespace

__all__ = (
    "GCPAgentIdentityAuthProvider",
    "GCPHookError",
)

_LOGGER = logging.getLogger(__name__)
_DEFAULT_SCOPE = "https://www.googleapis.com/auth/cloud-platform"


class GCPHookError(VertebraError):
    """Error raised when a Google Cloud enterprise hook request or auth check fails."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        service: str | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code: int | None = status_code
        self.service: str | None = service


class GCPAgentIdentityAuthProvider:
    """OAuth2 bearer and OIDC ID token header provider backed by native GCP token caches."""

    def __init__(
        self,
        *,
        token_cache: Any = None,
        id_token_cache: Any = None,
        scopes: Sequence[str] = (_DEFAULT_SCOPE,),
        quota_project_id: str | None = None,
        allow_ambient_adc: bool = True,
        options: Mapping[str, str] | None = None,
    ) -> None:
        normalized_token_cache: Any = (
            token_cache.to_async() if isinstance(token_cache, SyncGcpTokenCache) else token_cache
        )
        normalized_id_cache: Any = (
            id_token_cache.to_async() if isinstance(id_token_cache, SyncGcpIdTokenCache) else id_token_cache
        )
        cleaned_quota = quota_project_id.strip() if quota_project_id is not None else None
        self.scopes: tuple[str, ...] = tuple(scopes)
        self.quota_project_id: str | None = cleaned_quota or None
        self.allow_ambient_adc: bool = allow_ambient_adc
        self._options: dict[str, str] | None = dict(options) if options is not None else None
        self._token_cache: Any = normalized_token_cache
        self._id_token_cache: Any = normalized_id_cache
        self._injected_token_cache: bool = normalized_token_cache is not None
        self._uses_ambient_adc: bool = (not self._injected_token_cache) and bool(allow_ambient_adc)

    @property
    def uses_ambient_adc(self) -> bool:
        """Return True when ambient Google Cloud ADC credentials may be used."""
        return self._uses_ambient_adc

    async def get_headers(
        self,
        *,
        audience: str | None = None,
        target_url: str | None = None,
        force_refresh: bool = False,
    ) -> dict[str, str]:
        """Resolve Authorization and optional ``x-goog-user-project`` headers."""
        if audience is not None:
            cleaned_audience = audience.strip()
            if not cleaned_audience or contains_control_or_whitespace(cleaned_audience):
                msg = "ID token audience must be a non-empty string without whitespace"
                raise ValueError(msg)
            if target_url is not None:
                _validate_id_token_destination(cleaned_audience, target_url)
            id_cache = self._ensure_id_token_cache()
            id_snap = await id_cache.get_token(cleaned_audience, force_refresh=force_refresh)
            headers: dict[str, str] = {"Authorization": f"Bearer {id_snap.id_token}"}
            if self.quota_project_id:
                headers["x-goog-user-project"] = self.quota_project_id
            return headers

        if self._uses_ambient_adc and (not target_url or not is_googleapis_https_url(target_url)):
            msg = "Ambient Google Cloud ADC credentials require an https://*.googleapis.com target_url"
            raise ValueError(msg)

        cache = self._ensure_token_cache()
        snap = await cache.get_token(force_refresh=force_refresh)
        headers = {"Authorization": f"Bearer {snap.access_token}"}
        quota_project = self.quota_project_id or getattr(snap, "quota_project_id", None)
        if isinstance(quota_project, str) and quota_project.strip():
            headers["x-goog-user-project"] = quota_project.strip()
        return headers

    def invalidate(self, generation: int, *, audience: str | None = None) -> None:
        """Invalidate a cached OAuth or OIDC token generation."""
        if audience is not None:
            cleaned_audience = audience.strip()
            if not cleaned_audience:
                msg = "audience must not be empty"
                raise ValueError(msg)
            if self._id_token_cache is not None:
                self._id_token_cache.invalidate(cleaned_audience, generation)
            return
        if self._token_cache is not None:
            self._token_cache.invalidate(generation)

    def auth_header_provider(
        self,
        *,
        audience: str | None = None,
        target_url: str | None = None,
    ) -> Callable[[], Awaitable[dict[str, str]]]:
        """Return a zero-argument async header factory for outbound A2A, MCP, or tool calls."""
        if audience is not None:
            cleaned_audience = audience.strip()
            if not cleaned_audience or contains_control_or_whitespace(cleaned_audience):
                msg = "ID token audience must be a non-empty string without whitespace"
                raise ValueError(msg)
            if target_url is not None:
                _validate_id_token_destination(cleaned_audience, target_url)

        async def _provide() -> dict[str, str]:
            return await self.get_headers(audience=audience, target_url=target_url)

        return _provide

    def _ensure_token_cache(self) -> Any:
        if self._token_cache is None:
            self._token_cache = AsyncGcpTokenCache(
                self._options,
                list(self.scopes),
                allow_ambient_adc=self.allow_ambient_adc,
            )
        return self._token_cache

    def _ensure_id_token_cache(self) -> Any:
        if self._id_token_cache is None:
            self._id_token_cache = AsyncGcpIdTokenCache(
                self._options,
                allow_ambient_adc=self.allow_ambient_adc,
            )
        return self._id_token_cache


def _validate_id_token_destination(audience: str, target_url: str) -> None:
    """Ensure ``target_url`` is a valid destination matching URL-shaped OIDC ``audience``."""
    if not target_url or contains_control_or_whitespace(target_url):
        msg = "target_url must be a valid URL without control characters or whitespace"
        raise ValueError(msg)
    try:
        target_parsed = urlsplit(target_url)
        aud_parsed = urlsplit(audience)
    except ValueError as exc:
        msg = "Invalid target_url or audience URL"
        raise ValueError(msg) from exc
    if not target_parsed.scheme or not target_parsed.netloc:
        msg = "target_url must include scheme and host"
        raise ValueError(msg)
    if aud_parsed.scheme and aud_parsed.netloc:
        target_scheme = target_parsed.scheme.lower()
        aud_scheme = aud_parsed.scheme.lower()
        target_host = (target_parsed.hostname or "").lower()
        aud_host = (aud_parsed.hostname or "").lower()
        target_port = target_parsed.port
        if target_port is None:
            target_port = 443 if target_scheme == "https" else 80 if target_scheme == "http" else None
        aud_port = aud_parsed.port
        if aud_port is None:
            aud_port = 443 if aud_scheme == "https" else 80 if aud_scheme == "http" else None
        if target_scheme != aud_scheme or target_host != aud_host or target_port != aud_port:
            msg = "target_url destination does not match ID token audience"
            raise ValueError(msg)
        if aud_parsed.path and aud_parsed.path != "/":
            aud_prefix = aud_parsed.path.rstrip("/")
            target_path = target_parsed.path or "/"
            if target_path != aud_prefix and not target_path.startswith(f"{aud_prefix}/"):
                msg = "target_url path does not match ID token audience"
                raise ValueError(msg)
