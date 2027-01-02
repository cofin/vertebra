"""Opt-in Oracle APEX session context, APEX_SESSION PL/SQL lifecycle, and APEX handoff auth."""

import math
from collections.abc import AsyncGenerator, Mapping
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any

import msgspec

from vertebra.extensions.ords.session import (
    OracleConnectionLike,
    OraclePoolLike,
    OracleSessionContext,
    OracleSessionManager,
    ORDSHandoffClaims,
    ORDSSessionAuth,
    extract_jwt_app_user,
    extract_jwt_aud,
    extract_jwt_roles,
    extract_jwt_timestamp,
    validate_oracle_ident,
)
from vertebra.utils.serializers import decode_json
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from vertebra.framework.security.config import JWKSConfig
    from vertebra.framework.security.jwt import JWKSVerifier

__all__ = (
    "ApexHandoffClaims",
    "ApexSessionAuth",
    "ApexSessionContext",
    "ApexSessionManager",
)

_STATIC_APEX_DETACH_PLSQL = (
    "BEGIN\n"
    "    APEX_SESSION.DETACH;\n"
    "    DBMS_SESSION.CLEAR_IDENTIFIER;\n"
    "    DBMS_APPLICATION_INFO.SET_CLIENT_INFO(NULL);\n"
    "END;"
)


class ApexSessionContext(OracleSessionContext, frozen=True, kw_only=True):
    """Identity, VPD namespace, and Oracle APEX application/page session context."""

    app_id: int
    page_id: int
    session_id: int
    workspace_id: int | None = None
    page_items: dict[str, str] = msgspec.field(default_factory=dict)

    def __post_init__(self) -> None:
        """Validate Oracle VPD namespaces/attributes and APEX page item identifiers."""
        super().__post_init__()
        for item_name in self.page_items:
            validate_oracle_ident(item_name, "APEX page item identifier")


class ApexHandoffClaims(ORDSHandoffClaims, frozen=True, kw_only=True):
    """Signed session handoff claims minted by an Oracle APEX page or authentication callback."""

    app_id: int
    page_id: int
    session_id: int
    workspace_id: int | None = None
    page_items: dict[str, str] = msgspec.field(default_factory=dict)

    def to_session_context(self) -> ApexSessionContext:
        """Convert verified APEX handoff claims into an ``ApexSessionContext``."""
        return ApexSessionContext(
            app_id=self.app_id,
            page_id=self.page_id,
            session_id=self.session_id,
            app_user=self.app_user,
            workspace_id=self.workspace_id,
            roles=self.roles,
            page_items=dict(self.page_items),
        )


class ApexSessionAuth(ORDSSessionAuth):
    """Authenticates Oracle APEX handoff tokens (HMAC-SHA256) and asymmetric JWKS JWTs."""

    __slots__ = ()

    def __init__(
        self,
        secret: str | bytes | None = None,
        *,
        header_name: str = "x-apex-handoff-token",
        issuer: str | None = None,
        audience: str | tuple[str, ...] | None = None,
        leeway_seconds: int = 0,
        jwks_config: "JWKSConfig | None" = None,
        jwks_verifier: "JWKSVerifier | None" = None,
    ) -> None:
        """Initialize APEX session authentication defaulting to the ``x-apex-handoff-token`` header."""
        super().__init__(
            secret,
            header_name=header_name,
            issuer=issuer,
            audience=audience,
            leeway_seconds=leeway_seconds,
            jwks_config=jwks_config,
            jwks_verifier=jwks_verifier,
        )

    def verify_handoff_token(
        self,
        token: str,
        *,
        now_epoch: int | None = None,
    ) -> ApexHandoffClaims | None:
        """Verify signature, timing leeway, and configured scope claims of an APEX handoff token."""
        raw_bytes = self._verify_hmac_payload_bytes(token)
        if raw_bytes is None:
            return None
        try:
            claims = decode_json(raw_bytes, type=ApexHandoffClaims)
        except (ValueError, TypeError, msgspec.DecodeError, msgspec.ValidationError):
            return None
        if not self._validate_claims_window_and_scope(claims, now_epoch=now_epoch):
            return None
        try:
            claims.to_session_context()
        except (ValueError, TypeError):
            return None
        return claims

    async def verify_jwt_token(self, token: str) -> ApexHandoffClaims | None:
        """Verify an asymmetric JWT via ``JWKSVerifier`` and map into ``ApexHandoffClaims``."""
        raw_claims = await self._verify_jwks_raw_claims(token)
        if raw_claims is None:
            return None
        return self._apex_claims_from_jwt_mapping(raw_claims)

    def authenticate_headers(
        self,
        headers: Mapping[str, str],
        *,
        now_epoch: int | None = None,
    ) -> ApexSessionContext | None:
        """Extract and synchronously verify an ``ApexSessionContext`` from request headers."""
        token, _ = self._extract_token_from_headers(headers, allow_authorization_fallback=False)
        if not token:
            return None
        claims = self.verify_handoff_token(token, now_epoch=now_epoch)
        return None if claims is None else claims.to_session_context()

    async def authenticate_headers_async(
        self,
        headers: Mapping[str, str],
        *,
        now_epoch: int | None = None,
    ) -> ApexSessionContext | None:
        """Extract and verify an ``ApexSessionContext`` from HMAC handoff or JWKS JWT headers."""
        token, from_auth_fallback = self._extract_token_from_headers(
            headers, allow_authorization_fallback=self._jwks_verifier is not None
        )
        if not token:
            return None
        if token.count(".") == 2 and self._jwks_verifier is not None:
            jwt_claims = await self.verify_jwt_token(token)
            if jwt_claims is not None:
                return jwt_claims.to_session_context()
        if from_auth_fallback:
            return None
        hmac_claims = self.verify_handoff_token(token, now_epoch=now_epoch)
        return None if hmac_claims is None else hmac_claims.to_session_context()

    @staticmethod
    def _apex_claims_from_jwt_mapping(raw_claims: Mapping[str, Any]) -> ApexHandoffClaims | None:
        app_user = extract_jwt_app_user(raw_claims)
        exp = extract_jwt_timestamp(raw_claims.get("exp"))
        app_id = _extract_jwt_int(raw_claims.get("app_id"))
        page_id = _extract_jwt_int(raw_claims.get("page_id"))
        session_id = _extract_jwt_int(raw_claims.get("session_id"))
        if app_user is None or exp is None or app_id is None or page_id is None or session_id is None:
            return None
        roles = extract_jwt_roles(raw_claims.get("roles"))
        if roles is None:
            return None
        raw_workspace = raw_claims.get("workspace_id")
        workspace_id = _extract_jwt_int(raw_workspace) if raw_workspace is not None else None
        if raw_workspace is not None and workspace_id is None:
            return None
        raw_page_items = raw_claims.get("page_items")
        page_items: dict[str, str] = {}
        if raw_page_items is not None:
            if not isinstance(raw_page_items, Mapping):
                return None
            for key, val in raw_page_items.items():
                if not isinstance(key, str) or not isinstance(val, str):
                    return None
                page_items[key] = val
        raw_iss = raw_claims.get("iss")
        iss = raw_iss if isinstance(raw_iss, str) else None
        raw_sub = raw_claims.get("sub")
        sub = raw_sub if isinstance(raw_sub, str) else None
        aud = extract_jwt_aud(raw_claims.get("aud"))
        raw_nbf = raw_claims.get("nbf")
        nbf = extract_jwt_timestamp(raw_nbf) if raw_nbf is not None else None
        if raw_nbf is not None and nbf is None:
            return None
        claims = ApexHandoffClaims(
            app_id=app_id,
            page_id=page_id,
            session_id=session_id,
            app_user=app_user,
            exp=exp,
            workspace_id=workspace_id,
            roles=roles,
            page_items=page_items,
            iss=iss,
            aud=aud,
            nbf=nbf,
            sub=sub,
        )
        try:
            claims.to_session_context()
        except (ValueError, TypeError):
            return None
        return claims


class ApexSessionManager(OracleSessionManager):
    """Opt-in Oracle APEX session manager emitting ``APEX_SESSION.ATTACH``/``DETACH`` PL/SQL."""

    __slots__ = ()

    @staticmethod
    def build_attach_plsql(
        context: OracleSessionContext,
        *,
        context_package_proc: str | None = None,
    ) -> tuple[str, dict[str, Any]]:
        """Build a batched PL/SQL block for APEX + VPD context, delegating plain ``OracleSessionContext``."""
        if not isinstance(context, ApexSessionContext):
            return OracleSessionManager.build_attach_plsql(context, context_package_proc=context_package_proc)
        if context_package_proc is not None:
            validate_identifier(context_package_proc, "context_package_proc", allow_dots=True)
        statements: list[str] = ["DBMS_SESSION.SET_IDENTIFIER(:app_user);"]
        binds: dict[str, Any] = {
            "app_user": context.app_user,
            "app_id": context.app_id,
            "page_id": context.page_id,
            "session_id": context.session_id,
        }
        if context.workspace_id is not None:
            statements.append("APEX_UTIL.SET_SECURITY_GROUP_ID(p_security_group_id => :workspace_id);")
            binds["workspace_id"] = context.workspace_id
        if context.client_info is not None:
            statements.append("DBMS_APPLICATION_INFO.SET_CLIENT_INFO(:client_info);")
            binds["client_info"] = context.client_info
        ctx_idx = 0
        vpd_proc = context_package_proc or "DBMS_SESSION.SET_CONTEXT"
        for namespace, attrs in context.vpd_context.items():
            validate_oracle_ident(namespace, "Oracle VPD context namespace")
            for attr_name, attr_val in attrs.items():
                validate_oracle_ident(attr_name, "Oracle VPD context attribute")
                ns_k, attr_k, val_k = f"vpd_ns_{ctx_idx}", f"vpd_attr_{ctx_idx}", f"vpd_val_{ctx_idx}"
                statements.append(f"{vpd_proc}(:{ns_k}, :{attr_k}, :{val_k});")
                binds[ns_k], binds[attr_k], binds[val_k] = namespace, attr_name, attr_val
                ctx_idx += 1
        statements.append(
            "APEX_SESSION.ATTACH(p_app_id => :app_id, p_page_id => :page_id, p_session_id => :session_id);"
        )
        for idx, (item_name, item_val) in enumerate(context.page_items.items()):
            validate_oracle_ident(item_name, "APEX page item identifier")
            k_bind, v_bind = f"item_k_{idx}", f"item_v_{idx}"
            statements.append(f"APEX_UTIL.SET_SESSION_STATE(:{k_bind}, :{v_bind});")
            binds[k_bind], binds[v_bind] = item_name, item_val
        return f"BEGIN\n    {'\n    '.join(statements)}\nEND;", binds

    @staticmethod
    def build_detach_plsql(
        context: OracleSessionContext | None = None,
        *,
        context_clear_proc: str | None = None,
    ) -> str | tuple[str, dict[str, Any]]:
        """Build the cleanup PL/SQL block detaching APEX when ``ApexSessionContext`` or ``None`` is passed."""
        if context is not None and not isinstance(context, ApexSessionContext):
            return OracleSessionManager.build_detach_plsql(context, context_clear_proc=context_clear_proc)
        if context_clear_proc is not None:
            validate_identifier(context_clear_proc, "context_clear_proc", allow_dots=True)
        statements: list[str] = [
            "APEX_SESSION.DETACH;",
            "DBMS_SESSION.CLEAR_IDENTIFIER;",
            "DBMS_APPLICATION_INFO.SET_CLIENT_INFO(NULL);",
        ]
        binds: dict[str, Any] = {}
        if context is not None:
            ctx_idx = 0
            for namespace, attrs in context.vpd_context.items():
                for attr_name in attrs:
                    ns_k, attr_k = f"vpd_ns_{ctx_idx}", f"vpd_attr_{ctx_idx}"
                    if context_clear_proc is not None:
                        statements.append(f"{context_clear_proc}(:{ns_k}, :{attr_k});")
                    else:
                        statements.append(f"DBMS_SESSION.CLEAR_CONTEXT(:{ns_k}, NULL, :{attr_k});")
                    binds[ns_k], binds[attr_k] = namespace, attr_name
                    ctx_idx += 1
        if context_clear_proc is None and not binds:
            return _STATIC_APEX_DETACH_PLSQL
        return f"BEGIN\n    {'\n    '.join(statements)}\nEND;", binds

    @classmethod
    @asynccontextmanager
    async def acquire_scoped(
        cls,
        pool: OraclePoolLike,
        context: OracleSessionContext,
        *,
        trace_id: str | None = None,
        span_id: str | None = None,
        module: str = "Vertebra",
        action: str = "apex.request",
        context_package_proc: str | None = None,
        context_clear_proc: str | None = None,
    ) -> AsyncGenerator[OracleConnectionLike]:
        """Acquire a pooled Oracle connection with APEX + VPD state attached and guaranteed teardown."""
        async with super().acquire_scoped(
            pool,
            context,
            trace_id=trace_id,
            span_id=span_id,
            module=module,
            action=action,
            context_package_proc=context_package_proc,
            context_clear_proc=context_clear_proc,
        ) as conn:
            yield conn


def _extract_jwt_int(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float) and math.isfinite(value) and value.is_integer():
        return int(value)
    return None
