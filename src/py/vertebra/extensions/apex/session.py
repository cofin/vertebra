"""Oracle APEX scoped session context manager, VPD context propagation, and auth handoff."""

import asyncio
import base64
import binascii
import hashlib
import hmac
import re
import time
from collections.abc import AsyncGenerator, Mapping
from contextlib import asynccontextmanager
from inspect import isawaitable
from typing import Any, Protocol

import msgspec

from vertebra.utils.serializers import decode_json, encode_json_bytes
from vertebra.utils.text import validate_identifier

__all__ = (
    "ApexHandoffClaims",
    "ApexSessionAuth",
    "ApexSessionContext",
    "OracleConnectionLike",
    "OraclePoolLike",
    "OracleSessionManager",
)

_APEX_ITEM_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_$#]{0,127}$")
_STATIC_DETACH_PLSQL = (
    "BEGIN\n"
    "    APEX_SESSION.DETACH;\n"
    "    DBMS_SESSION.CLEAR_IDENTIFIER;\n"
    "    DBMS_APPLICATION_INFO.SET_CLIENT_INFO(NULL);\n"
    "END;"
)


def _validate_apex_ident(value: str, label: str) -> None:
    if not _APEX_ITEM_RE.match(value):
        raise ValueError(f"Invalid {label}: {value!r}")


async def _call_maybe_async(fn: Any, *args: Any, **kwargs: Any) -> Any:
    result = fn(*args, **kwargs)
    return await result if isawaitable(result) else result


class OracleConnectionLike(Protocol):
    """Protocol for an async ``python-oracledb`` Thin-mode connection."""

    module: str | None
    action: str | None
    ecid: str | None
    econtext_id: str | None
    client_identifier: str | None

    async def execute(
        self,
        statement: str,
        parameters: dict[str, Any] | list[Any] | None = None,
    ) -> Any:
        """Execute a SQL or PL/SQL statement on the connection."""
        ...


class OraclePoolLike(Protocol):
    """Protocol for an async ``python-oracledb`` connection pool."""

    def acquire(self) -> Any:
        """Acquire a connection from the pool as an async context manager."""
        ...


class ApexSessionContext(msgspec.Struct, frozen=True, kw_only=True):
    """Identity, VPD namespace, and session context for Oracle APEX."""

    app_id: int
    page_id: int
    session_id: int
    app_user: str
    workspace_id: int | None = None
    roles: tuple[str, ...] = ()
    client_info: str | None = None
    vpd_context: dict[str, dict[str, str]] = msgspec.field(default_factory=dict)
    page_items: dict[str, str] = msgspec.field(default_factory=dict)

    def __post_init__(self) -> None:
        for item_name in self.page_items:
            _validate_apex_ident(item_name, "APEX page item identifier")
        for namespace, attrs in self.vpd_context.items():
            _validate_apex_ident(namespace, "Oracle VPD context namespace")
            for attr_name in attrs:
                _validate_apex_ident(attr_name, "Oracle VPD context attribute")


class ApexHandoffClaims(msgspec.Struct, frozen=True, kw_only=True):
    """Signed session handoff claims minted by an Oracle APEX page or authentication callback."""

    app_id: int
    page_id: int
    session_id: int
    app_user: str
    exp: int
    workspace_id: int | None = None
    roles: tuple[str, ...] = ()
    page_items: dict[str, str] = msgspec.field(default_factory=dict)
    iss: str | None = None
    aud: str | None = None
    nbf: int | None = None

    def to_session_context(self) -> ApexSessionContext:
        """Convert verified handoff claims into an ``ApexSessionContext``."""
        return ApexSessionContext(
            app_id=self.app_id,
            page_id=self.page_id,
            session_id=self.session_id,
            app_user=self.app_user,
            workspace_id=self.workspace_id,
            roles=self.roles,
            page_items=dict(self.page_items),
        )


class ApexSessionAuth:
    """Authenticates requests into a Vertebra app using signed Oracle APEX handoff tokens."""

    __slots__ = ("_secret", "audience", "header_name", "issuer")

    def __init__(
        self,
        secret: str | bytes,
        *,
        header_name: str = "x-apex-handoff-token",
        issuer: str | None = None,
        audience: str | None = None,
    ) -> None:
        if isinstance(secret, str):
            if not secret.strip():
                raise ValueError("secret must not be empty or blank")
            secret_bytes = secret.encode("utf-8")
        else:
            secret_bytes = bytes(secret)
            if not secret_bytes:
                raise ValueError("secret must not be empty")
        if not header_name or not header_name.strip():
            raise ValueError("header_name must not be blank")
        if issuer is not None and not issuer.strip():
            raise ValueError("issuer must not be blank")
        if audience is not None and not audience.strip():
            raise ValueError("audience must not be blank")
        self._secret = secret_bytes
        self.header_name = header_name.strip().lower()
        self.issuer = issuer
        self.audience = audience

    def issue_handoff_token(self, claims: ApexHandoffClaims) -> str:
        """Issue an HMAC-SHA256 signed base64url handoff token for ``claims``."""
        encoded_payload = base64.urlsafe_b64encode(encode_json_bytes(claims)).rstrip(b"=").decode("ascii")
        sig = hmac.new(self._secret, encoded_payload.encode("ascii"), hashlib.sha256).hexdigest()
        return f"{encoded_payload}.{sig}"

    def verify_handoff_token(
        self,
        token: str,
        *,
        now_epoch: int | None = None,
    ) -> ApexHandoffClaims | None:
        """Verify signature, timing, and configured scope claims of an APEX handoff token."""
        if not token or "." not in token:
            return None
        encoded_payload, provided_sig = token.split(".", 1)
        if not encoded_payload or not provided_sig:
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
            raw_bytes = base64.urlsafe_b64decode(encoded_payload + padding)
            claims = decode_json(raw_bytes, type=ApexHandoffClaims)
        except (binascii.Error, ValueError, TypeError, msgspec.DecodeError, msgspec.ValidationError):
            return None
        current_epoch = int(time.time()) if now_epoch is None else now_epoch
        if (
            claims.exp <= current_epoch
            or (claims.nbf is not None and claims.nbf > current_epoch)
            or (self.issuer is not None and claims.iss != self.issuer)
            or (self.audience is not None and claims.aud != self.audience)
        ):
            return None
        try:
            claims.to_session_context()
        except (ValueError, TypeError):
            return None
        return claims

    def authenticate_headers(
        self,
        headers: Mapping[str, str],
        *,
        now_epoch: int | None = None,
    ) -> ApexSessionContext | None:
        """Extract and verify an ``ApexSessionContext`` from request headers."""
        token = next((val.strip() for key, val in headers.items() if key.lower() == self.header_name), "")
        if not token:
            return None
        claims = self.verify_handoff_token(token, now_epoch=now_epoch)
        return None if claims is None else claims.to_session_context()


class OracleSessionManager:
    """Manages zero-RTT OTel tagging and guaranteed PL/SQL APEX session attachment/detachment."""

    __slots__ = ()

    @staticmethod
    def build_attach_plsql(
        context: ApexSessionContext,
        *,
        context_package_proc: str | None = None,
    ) -> tuple[str, dict[str, Any]]:
        """Build a single batched PL/SQL block to initialize VPD, client info, and APEX state."""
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
            _validate_apex_ident(namespace, "Oracle VPD context namespace")
            for attr_name, attr_val in attrs.items():
                _validate_apex_ident(attr_name, "Oracle VPD context attribute")
                ns_k, attr_k, val_k = f"vpd_ns_{ctx_idx}", f"vpd_attr_{ctx_idx}", f"vpd_val_{ctx_idx}"
                statements.append(f"{vpd_proc}(:{ns_k}, :{attr_k}, :{val_k});")
                binds[ns_k], binds[attr_k], binds[val_k] = namespace, attr_name, attr_val
                ctx_idx += 1
        statements.append(
            "APEX_SESSION.ATTACH(p_app_id => :app_id, p_page_id => :page_id, p_session_id => :session_id);"
        )
        for idx, (item_name, item_val) in enumerate(context.page_items.items()):
            _validate_apex_ident(item_name, "APEX page item identifier")
            k_bind, v_bind = f"item_k_{idx}", f"item_v_{idx}"
            statements.append(f"APEX_UTIL.SET_SESSION_STATE(:{k_bind}, :{v_bind});")
            binds[k_bind], binds[v_bind] = item_name, item_val
        return f"BEGIN\n    {'\n    '.join(statements)}\nEND;", binds

    @staticmethod
    def build_detach_plsql(
        context: ApexSessionContext | None = None,
        *,
        context_clear_proc: str | None = None,
    ) -> str | tuple[str, dict[str, Any]]:
        """Build the cleanup PL/SQL block that detaches APEX and clears VPD context and client metadata."""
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
            return _STATIC_DETACH_PLSQL
        return f"BEGIN\n    {'\n    '.join(statements)}\nEND;", binds

    @staticmethod
    async def _evict_or_close(conn: OracleConnectionLike) -> list[Exception]:
        errors: list[Exception] = []
        for fn in (getattr(conn, "evict_connection", getattr(conn, "evict", None)), getattr(conn, "close", None)):
            if not callable(fn):
                continue
            try:
                await _call_maybe_async(fn)
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)
            else:
                return errors
        return errors

    @staticmethod
    async def _reset_connection_attrs(conn: OracleConnectionLike) -> list[Exception]:
        errors: list[Exception] = []
        for attr_name in ("module", "action", "client_identifier", "ecid", "econtext_id", "client_info"):
            if attr_name in ("econtext_id", "client_info") and not hasattr(conn, attr_name):
                continue
            try:
                setattr(conn, attr_name, None)
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)
        if callable(set_attrs_fn := getattr(conn, "set_session_attrs", None)):
            try:
                await _call_maybe_async(set_attrs_fn, client_identifier="", module="", action="", ecid="")
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)
        return errors

    @classmethod
    @asynccontextmanager
    async def acquire_scoped(
        cls,
        pool: OraclePoolLike,
        context: ApexSessionContext,
        *,
        trace_id: str | None = None,
        span_id: str | None = None,
        module: str = "Vertebra",
        action: str = "apex.request",
        context_package_proc: str | None = None,
        context_clear_proc: str | None = None,
    ) -> AsyncGenerator[OracleConnectionLike]:
        """Acquire a pooled connection with APEX/VPD state attached and guaranteed teardown."""
        async with pool.acquire() as conn:
            attached = False
            attach_dirty = False
            primary_exc: BaseException | None = None
            try:
                attach_dirty = True
                conn.module = module[:48]
                conn.action = action[:64]
                conn.client_identifier = context.app_user[:64]
                ecid_val: str | None = None
                if trace_id is not None:
                    ecid_val = (f"{trace_id}:{span_id}" if span_id else trace_id)[:64]
                    conn.ecid = ecid_val
                    if hasattr(conn, "econtext_id"):
                        conn.econtext_id = ecid_val
                set_attrs_fn = getattr(conn, "set_session_attrs", None)
                if callable(set_attrs_fn):
                    await _call_maybe_async(
                        set_attrs_fn,
                        client_identifier=conn.client_identifier,
                        module=conn.module,
                        action=conn.action,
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
                                await (
                                    conn.execute(detach_sql, detach_binds) if detach_binds else conn.execute(detach_sql)
                                )
                            else:
                                await conn.execute(detach_spec)
                        except Exception as exc:  # noqa: BLE001
                            needs_evict = True
                            cleanup_errors.append(exc)
                    reset_errors = await cls._reset_connection_attrs(conn)
                    if reset_errors:
                        needs_evict = True
                        cleanup_errors.extend(reset_errors)
                    if needs_evict:
                        cleanup_errors.extend(await cls._evict_or_close(conn))
                    return cleanup_errors

                cleanup_task = asyncio.ensure_future(_cleanup())
                cancelled_during_cleanup: asyncio.CancelledError | None = None
                while not cleanup_task.done():
                    try:
                        await asyncio.shield(cleanup_task)
                    except asyncio.CancelledError as cancel_exc:
                        cancelled_during_cleanup = cancel_exc
                cleanup_errors = cleanup_task.result()

                if primary_exc is not None:
                    if cleanup_errors and primary_exc.__cause__ is None:
                        summary = ", ".join(type(err).__name__ for err in cleanup_errors)
                        raise primary_exc from RuntimeError(f"Oracle session cleanup failed ({summary})")
                elif cleanup_errors:
                    if len(cleanup_errors) == 1:
                        raise cleanup_errors[0]
                    summary = ", ".join(type(err).__name__ for err in cleanup_errors[1:])
                    raise cleanup_errors[0] from RuntimeError(f"Oracle session secondary cleanup failed ({summary})")
                elif cancelled_during_cleanup is not None:
                    raise cancelled_during_cleanup
