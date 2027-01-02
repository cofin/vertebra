"""Oracle ORDS scoped session management, VPD context propagation, and HMAC/JWKS handoff auth."""

import base64
import binascii
import hashlib
import hmac
import math
import re
import time
from collections.abc import AsyncGenerator, Awaitable, Mapping
from contextlib import asynccontextmanager
from inspect import isawaitable
from typing import TYPE_CHECKING, Any, Protocol

import msgspec

from vertebra.framework.exceptions import NotAuthorizedException
from vertebra.framework.security.jwt import JWKSVerifier
from vertebra.utils.concurrency import shield_cleanup
from vertebra.utils.serializers import decode_json, encode_json_bytes
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from vertebra.framework.security.config import JWKSConfig

__all__ = (
    "ORDSHandoffClaims",
    "ORDSSessionAuth",
    "OracleConnectionLike",
    "OraclePoolLike",
    "OracleSessionContext",
    "OracleSessionManager",
    "validate_oracle_ident",
)

_ORACLE_IDENT_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_$#]{0,127}$")
_STATIC_DETACH_PLSQL = (
    "BEGIN\n    DBMS_SESSION.CLEAR_IDENTIFIER;\n    DBMS_APPLICATION_INFO.SET_CLIENT_INFO(NULL);\nEND;"
)


def validate_oracle_ident(value: str, label: str) -> None:
    """Validate an Oracle identifier (1-128 characters matching ``^[A-Za-z][A-Za-z0-9_$#]{0,127}$``)."""
    if not _ORACLE_IDENT_RE.match(value):
        raise ValueError(f"Invalid {label}: {value!r}")


class OracleConnectionLike(Protocol):
    """Protocol for an async Oracle connection, native client, or driver handle."""

    def execute(
        self,
        statement: str,
        parameters: dict[str, Any] | list[Any] | None = None,
        /,
    ) -> Awaitable[Any]:
        """Execute a SQL or PL/SQL statement on the connection."""
        ...


class OraclePoolLike(Protocol):
    """Protocol for an async Oracle connection pool supporting ``lease()`` or ``acquire()``."""

    def acquire(self) -> Any:
        """Acquire a connection directly or return an async context manager."""
        ...


class OracleSessionContext(msgspec.Struct, frozen=True, kw_only=True):
    """Identity, roles, client info, and VPD namespace context for an Oracle or ORDS session."""

    app_user: str
    roles: tuple[str, ...] = ()
    client_info: str | None = None
    vpd_context: dict[str, dict[str, str]] = msgspec.field(default_factory=dict)

    def __post_init__(self) -> None:
        """Validate all VPD context namespace and attribute identifiers."""
        for namespace, attrs in self.vpd_context.items():
            validate_oracle_ident(namespace, "Oracle VPD context namespace")
            for attr_name in attrs:
                validate_oracle_ident(attr_name, "Oracle VPD context attribute")


class ORDSHandoffClaims(msgspec.Struct, frozen=True, kw_only=True):
    """Verified session handoff claims for an Oracle ORDS or JWT-authenticated principal."""

    app_user: str
    exp: int
    roles: tuple[str, ...] = ()
    iss: str | None = None
    aud: str | None = None
    nbf: int | None = None
    sub: str | None = None

    def to_session_context(self) -> OracleSessionContext:
        """Convert verified handoff claims into an ``OracleSessionContext``."""
        return OracleSessionContext(
            app_user=self.app_user,
            roles=self.roles,
        )


class ORDSSessionAuth:
    """Authenticates requests into Vertebra using HMAC-SHA256 handoff tokens and/or asymmetric JWKS JWTs."""

    __slots__ = (
        "_jwks_verifier",
        "_owns_jwks_verifier",
        "_secret",
        "audience",
        "header_name",
        "issuer",
        "leeway_seconds",
    )

    def __init__(
        self,
        secret: str | bytes | None = None,
        *,
        header_name: str = "x-ords-handoff-token",
        issuer: str | None = None,
        audience: str | tuple[str, ...] | None = None,
        leeway_seconds: int = 0,
        jwks_config: "JWKSConfig | None" = None,
        jwks_verifier: JWKSVerifier | None = None,
    ) -> None:
        """Initialize ORDS session authentication with HMAC secret, JWKS config/verifier, and claim bounds."""
        if secret is None and jwks_config is None and jwks_verifier is None:
            raise ValueError("ORDSSessionAuth requires secret, jwks_config, or jwks_verifier")
        if jwks_config is not None and jwks_verifier is not None:
            raise ValueError("ORDSSessionAuth accepts jwks_config or jwks_verifier, not both")
        if isinstance(leeway_seconds, bool) or leeway_seconds < 0:
            raise ValueError("leeway_seconds must be a non-negative integer")

        secret_bytes: bytes | None = None
        if secret is not None:
            if isinstance(secret, str):
                if not secret.strip():
                    raise ValueError("secret must not be empty or blank")
                secret_bytes = secret.encode("utf-8")
            else:
                secret_bytes = bytes(secret)
                if not secret_bytes.strip():
                    raise ValueError("secret must not be empty or blank")

        if not header_name or not header_name.strip():
            raise ValueError("header_name must not be blank")
        if issuer is not None and not issuer.strip():
            raise ValueError("issuer must not be blank")

        normalized_audience: str | tuple[str, ...] | None = None
        if audience is not None:
            if isinstance(audience, str):
                if not audience.strip():
                    raise ValueError("audience must not be blank")
                normalized_audience = audience
            else:
                aud_items = tuple(audience)
                if not aud_items or any(not item.strip() for item in aud_items):
                    raise ValueError("audience tuple must contain non-blank strings")
                normalized_audience = aud_items

        self._secret = secret_bytes
        self.header_name = header_name.strip().lower()
        self.issuer = issuer
        self.audience = normalized_audience
        self.leeway_seconds = int(leeway_seconds)

        if jwks_config is not None:
            resolved_cfg = (
                msgspec.structs.replace(jwks_config, leeway_seconds=float(self.leeway_seconds))
                if self.leeway_seconds > 0
                else jwks_config
            )
            self._jwks_verifier: JWKSVerifier | None = JWKSVerifier(resolved_cfg)
            self._owns_jwks_verifier = True
        else:
            self._jwks_verifier = jwks_verifier
            self._owns_jwks_verifier = False

    def issue_handoff_token(self, claims: ORDSHandoffClaims) -> str:
        """Issue an HMAC-SHA256 signed base64url handoff token for ``claims``."""
        if self._secret is None:
            raise ValueError("HMAC secret is required to issue handoff tokens")
        encoded_payload = base64.urlsafe_b64encode(encode_json_bytes(claims)).rstrip(b"=").decode("ascii")
        sig = hmac.new(self._secret, encoded_payload.encode("ascii"), hashlib.sha256).hexdigest()
        return f"{encoded_payload}.{sig}"

    def verify_handoff_token(
        self,
        token: str,
        *,
        now_epoch: int | None = None,
    ) -> ORDSHandoffClaims | None:
        """Verify HMAC signature, timing leeway, and scope claims of an ORDS handoff token."""
        raw_bytes = self._verify_hmac_payload_bytes(token)
        if raw_bytes is None:
            return None
        try:
            claims = decode_json(raw_bytes, type=ORDSHandoffClaims)
        except (ValueError, TypeError, msgspec.DecodeError, msgspec.ValidationError):
            return None
        if not self._validate_claims_window_and_scope(claims, now_epoch=now_epoch):
            return None
        try:
            claims.to_session_context()
        except (ValueError, TypeError):
            return None
        return claims

    async def verify_jwt_token(self, token: str) -> ORDSHandoffClaims | None:
        """Verify an asymmetric JWT via the configured ``JWKSVerifier`` and map into ``ORDSHandoffClaims``."""
        raw_claims = await self._verify_jwks_raw_claims(token)
        if raw_claims is None:
            return None
        return self._claims_from_jwt_mapping(raw_claims)

    def authenticate_headers(
        self,
        headers: Mapping[str, str],
        *,
        now_epoch: int | None = None,
    ) -> OracleSessionContext | None:
        """Extract and synchronously verify an ``OracleSessionContext`` from HMAC handoff headers."""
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
    ) -> OracleSessionContext | None:
        """Extract and verify an ``OracleSessionContext`` from HMAC handoff or JWKS JWT headers."""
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

    async def aclose(self) -> None:
        """Close any internally owned ``JWKSVerifier`` HTTP resources."""
        if self._owns_jwks_verifier and self._jwks_verifier is not None:
            await self._jwks_verifier.aclose()

    def _verify_hmac_payload_bytes(self, token: str) -> bytes | None:
        if self._secret is None or not token or "." not in token:
            return None
        encoded_payload, provided_sig = token.split(".", 1)
        if not encoded_payload or not provided_sig or "." in provided_sig:
            return None
        try:
            payload_ascii = encoded_payload.encode("ascii")
        except UnicodeEncodeError:
            return None
        expected_sig = hmac.new(self._secret, payload_ascii, hashlib.sha256).hexdigest()
        if not hmac.compare_digest(provided_sig, expected_sig):
            return None
        padding = "=" * (-len(encoded_payload) % 4)
        try:
            return base64.urlsafe_b64decode(encoded_payload + padding)
        except (binascii.Error, ValueError):
            return None

    def _validate_claims_window_and_scope(
        self,
        claims: ORDSHandoffClaims,
        *,
        now_epoch: int | None = None,
    ) -> bool:
        if not claims.app_user or not claims.app_user.strip():
            return False
        current_epoch = int(time.time()) if now_epoch is None else now_epoch
        if claims.exp + self.leeway_seconds <= current_epoch:
            return False
        if claims.nbf is not None and claims.nbf - self.leeway_seconds > current_epoch:
            return False
        if self.issuer is not None and claims.iss != self.issuer:
            return False
        if self.audience is None:
            return claims.aud is None
        return _audience_matches(claims.aud, self.audience)

    async def _verify_jwks_raw_claims(self, token: str) -> Mapping[str, Any] | None:
        if self._jwks_verifier is None or not token or not token.strip():
            return None
        try:
            principal = await self._jwks_verifier.verify_token(
                token.strip(),
                issuer=self.issuer,
                audience=self.audience,
            )
        except (ValueError, NotAuthorizedException):
            return None
        return principal.claims

    def _extract_token_from_headers(
        self,
        headers: Mapping[str, str],
        *,
        allow_authorization_fallback: bool,
    ) -> tuple[str, bool]:
        raw = next((val.strip() for key, val in headers.items() if key.lower() == self.header_name), "")
        if raw:
            return (raw[7:].strip() if raw.lower().startswith("bearer ") else raw), False
        if allow_authorization_fallback and self.header_name != "authorization":
            auth_raw = next((val.strip() for key, val in headers.items() if key.lower() == "authorization"), "")
            if auth_raw.lower().startswith("bearer "):
                return auth_raw[7:].strip(), True
        return "", False

    @staticmethod
    def _claims_from_jwt_mapping(raw_claims: Mapping[str, Any]) -> ORDSHandoffClaims | None:
        app_user = extract_jwt_app_user(raw_claims)
        exp = extract_jwt_timestamp(raw_claims.get("exp"))
        if app_user is None or exp is None:
            return None
        roles = extract_jwt_roles(raw_claims.get("roles"))
        if roles is None:
            return None
        raw_iss = raw_claims.get("iss")
        iss = raw_iss if isinstance(raw_iss, str) else None
        raw_sub = raw_claims.get("sub")
        sub = raw_sub if isinstance(raw_sub, str) else None
        aud = extract_jwt_aud(raw_claims.get("aud"))
        raw_nbf = raw_claims.get("nbf")
        nbf = extract_jwt_timestamp(raw_nbf) if raw_nbf is not None else None
        if raw_nbf is not None and nbf is None:
            return None
        claims = ORDSHandoffClaims(
            app_user=app_user,
            exp=exp,
            roles=roles,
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


class OracleSessionManager:
    """Manages zero-RTT OTel tagging and guaranteed PL/SQL Oracle/VPD session attachment and detachment."""

    __slots__ = ()

    @staticmethod
    def build_attach_plsql(
        context: OracleSessionContext,
        *,
        context_package_proc: str | None = None,
    ) -> tuple[str, dict[str, Any]]:
        """Build a batched PL/SQL block to initialize Oracle client identifier, client info, and VPD context."""
        if context_package_proc is not None:
            validate_identifier(context_package_proc, "context_package_proc", allow_dots=True)
        statements: list[str] = ["DBMS_SESSION.SET_IDENTIFIER(:app_user);"]
        binds: dict[str, Any] = {"app_user": context.app_user}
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
        return f"BEGIN\n    {'\n    '.join(statements)}\nEND;", binds

    @staticmethod
    def build_detach_plsql(
        context: OracleSessionContext | None = None,
        *,
        context_clear_proc: str | None = None,
    ) -> str | tuple[str, dict[str, Any]]:
        """Build the cleanup PL/SQL block clearing Oracle client identifier, client info, and VPD context."""
        if context_clear_proc is not None:
            validate_identifier(context_clear_proc, "context_clear_proc", allow_dots=True)
        statements: list[str] = [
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
            return _STATIC_DETACH_PLSQL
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
        action: str = "ords.request",
        context_package_proc: str | None = None,
        context_clear_proc: str | None = None,
    ) -> AsyncGenerator[OracleConnectionLike]:
        """Acquire a pooled Oracle connection with VPD/tracing metadata attached and guaranteed teardown."""
        lease_fn: Any = getattr(pool, "lease", None)
        if callable(lease_fn):
            lease_cm: Any = lease_fn()
            async with (
                lease_cm as conn,
                cls._scoped_connection(
                    conn,
                    context,
                    trace_id=trace_id,
                    span_id=span_id,
                    module=module,
                    action=action,
                    context_package_proc=context_package_proc,
                    context_clear_proc=context_clear_proc,
                ) as scoped_conn,
            ):
                yield scoped_conn
            return

        acquired = pool.acquire()
        if hasattr(acquired, "__aenter__") and hasattr(acquired, "__aexit__"):
            async with (
                acquired as conn,
                cls._scoped_connection(
                    conn,
                    context,
                    trace_id=trace_id,
                    span_id=span_id,
                    module=module,
                    action=action,
                    context_package_proc=context_package_proc,
                    context_clear_proc=context_clear_proc,
                ) as scoped_conn,
            ):
                yield scoped_conn
            return

        if not isawaitable(acquired):
            raise TypeError(
                "Oracle pool acquire() must return an async context manager or an awaitable connection handle"
            )

        conn = await acquired
        async with cls._scoped_connection(
            conn,
            context,
            trace_id=trace_id,
            span_id=span_id,
            module=module,
            action=action,
            context_package_proc=context_package_proc,
            context_clear_proc=context_clear_proc,
            pool_for_release=pool,
        ) as scoped_conn:
            yield scoped_conn

    @classmethod
    @asynccontextmanager
    async def _scoped_connection(
        cls,
        conn: OracleConnectionLike,
        context: OracleSessionContext,
        *,
        trace_id: str | None,
        span_id: str | None,
        module: str,
        action: str,
        context_package_proc: str | None,
        context_clear_proc: str | None,
        pool_for_release: OraclePoolLike | None = None,
    ) -> AsyncGenerator[OracleConnectionLike]:
        attached = False
        attach_dirty = False
        primary_exc: BaseException | None = None
        try:
            attach_dirty = True
            ecid_val = (f"{trace_id}:{span_id}" if span_id else trace_id)[:64] if trace_id is not None else None
            await cls._apply_connection_attrs(
                conn,
                module=module[:48],
                action=action[:64],
                client_identifier=context.app_user[:64],
                ecid=ecid_val,
            )
            attach_sql, binds = cls.build_attach_plsql(context, context_package_proc=context_package_proc)
            await conn.execute(attach_sql, binds)
            attached = True
            yield conn
        except BaseException as exc:
            primary_exc = exc
            raise
        finally:

            async def _cleanup() -> list[Exception]:
                cleanup_errors: list[Exception] = []
                needs_evict = attach_dirty and not attached
                if attached:
                    try:
                        detach_spec = cls.build_detach_plsql(context, context_clear_proc=context_clear_proc)
                        if isinstance(detach_spec, tuple):
                            detach_sql, detach_binds = detach_spec
                            await (conn.execute(detach_sql, detach_binds) if detach_binds else conn.execute(detach_sql))
                        else:
                            await conn.execute(detach_spec)
                    except Exception as exc:
                        needs_evict = True
                        cleanup_errors.append(exc)
                reset_errors = await cls._reset_connection_attrs(conn)
                if reset_errors:
                    needs_evict = True
                    cleanup_errors.extend(reset_errors)
                if pool_for_release is not None:
                    cleanup_errors.extend(await cls._release_to_pool(pool_for_release, conn, discard=needs_evict))
                elif needs_evict:
                    cleanup_errors.extend(await cls._evict_or_close(conn))
                return cleanup_errors

            cleanup_errors = await shield_cleanup(_cleanup())

            if primary_exc is not None:
                if cleanup_errors and primary_exc.__cause__ is None:
                    summary = ", ".join(type(err).__name__ for err in cleanup_errors)
                    raise primary_exc from RuntimeError(f"Oracle session cleanup failed ({summary})")
            elif cleanup_errors:
                if len(cleanup_errors) == 1:
                    raise cleanup_errors[0]
                summary = ", ".join(type(err).__name__ for err in cleanup_errors[1:])
                raise cleanup_errors[0] from RuntimeError(f"Oracle session secondary cleanup failed ({summary})")

    @staticmethod
    async def _apply_connection_attrs(
        conn: OracleConnectionLike,
        *,
        module: str,
        action: str,
        client_identifier: str,
        ecid: str | None,
    ) -> None:
        set_attrs_fn = getattr(conn, "set_session_attrs", None)
        if callable(set_attrs_fn):
            await _call_maybe_async(
                set_attrs_fn,
                client_identifier=client_identifier,
                module=module,
                action=action,
                ecid=ecid,
            )
            return
        conn_obj: Any = conn
        conn_obj.module = module
        conn_obj.action = action
        conn_obj.client_identifier = client_identifier
        if ecid is not None:
            conn_obj.ecid = ecid
            if hasattr(conn_obj, "econtext_id"):
                conn_obj.econtext_id = ecid

    @staticmethod
    async def _reset_connection_attrs(conn: OracleConnectionLike) -> list[Exception]:
        errors: list[Exception] = []
        set_attrs_fn = getattr(conn, "set_session_attrs", None)
        if callable(set_attrs_fn):
            try:
                await _call_maybe_async(set_attrs_fn, client_identifier="", module="", action="", ecid="")
            except Exception as exc:
                errors.append(exc)
            return errors
        for attr_name in ("module", "action", "client_identifier", "ecid", "econtext_id", "client_info"):
            if attr_name in ("econtext_id", "client_info") and not hasattr(conn, attr_name):
                continue
            try:
                setattr(conn, attr_name, None)
            except Exception as exc:
                errors.append(exc)
        return errors

    @staticmethod
    async def _evict_or_close(conn: OracleConnectionLike) -> list[Exception]:
        errors: list[Exception] = []
        for fn in (getattr(conn, "evict_connection", getattr(conn, "evict", None)), getattr(conn, "close", None)):
            if not callable(fn):
                continue
            try:
                await _call_maybe_async(fn)
            except Exception as exc:
                errors.append(exc)
            else:
                return errors
        return errors

    @classmethod
    async def _release_to_pool(
        cls,
        pool: OraclePoolLike,
        conn: OracleConnectionLike,
        *,
        discard: bool,
    ) -> list[Exception]:
        errors: list[Exception] = []
        release_fn = getattr(pool, "release", getattr(pool, "release_to_pool", None))
        if callable(release_fn):
            try:
                await _call_maybe_async(release_fn, conn, discard=discard)
            except Exception as exc:
                errors.append(exc)
                if discard:
                    errors.extend(await cls._evict_or_close(conn))
            return errors
        if discard:
            return await cls._evict_or_close(conn)
        return errors


async def _call_maybe_async(fn: Any, *args: Any, **kwargs: Any) -> Any:
    result = fn(*args, **kwargs)
    return await result if isawaitable(result) else result


def _audience_matches(claim_aud: str | None, expected: str | tuple[str, ...]) -> bool:
    if claim_aud is None:
        return False
    if isinstance(expected, str):
        return claim_aud == expected
    return claim_aud in expected


def extract_jwt_app_user(claims: Mapping[str, Any]) -> str | None:
    for key in ("app_user", "preferred_username", "sub"):
        val = claims.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    return None


def extract_jwt_timestamp(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float) and math.isfinite(value):
        return int(value)
    return None


def extract_jwt_roles(value: Any) -> tuple[str, ...] | None:
    if value is None:
        return ()
    if isinstance(value, (list, tuple)):
        if any(not isinstance(item, str) for item in value):
            return None
        return tuple(value)
    return None


def extract_jwt_aud(value: Any) -> str | None:
    if isinstance(value, str):
        return value
    if isinstance(value, (list, tuple)) and value and isinstance(value[0], str):
        return value[0]
    return None
