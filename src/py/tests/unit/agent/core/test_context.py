"""Unit tests for AgentContext, CallerIdentity, LoweredHeaders, and CancellationToken."""

import asyncio
import sys
from types import SimpleNamespace
from typing import Any

import pytest
from starlette.requests import Request

from vertebra.agent.core.context import (
    AgentContext,
    CallerIdentity,
    CancellationToken,
    LoweredHeaders,
    bind_agent_context,
    current_agent_context,
    enter_request_task,
    reset_agent_context,
    sanitize_user_snapshot,
)
from vertebra.agent.core.cursor import decode_cursor, encode_cursor, paginate_sequence
from vertebra.agent.core.identity import (
    CallableIdentitySource,
    MtlsIdentitySource,
)
from vertebra.agent.core.jsonrpc import INVALID_PARAMS, JSONRPCException
from vertebra.utils.concurrency import TaskGroup


@pytest.mark.parametrize(
    ("header", "value"),
    [
        ("x-goog-authenticated-user-email", "accounts.google.com:ana@example.com"),
        ("x-vertebra-mtls-subject", "CN=svc"),
        ("x-forwarded-client-cert", "By=spiffe://a"),
        ("x-tenant-id", "acme"),
    ],
)
def test_agent_context_ignores_untrusted_identity_headers(header: str, value: str) -> None:
    """Untrusted proxy headers cannot authenticate a caller or select a tenant."""
    assert AgentContext.from_headers({header: value}).identity == CallerIdentity()


@pytest.mark.parametrize(
    ("peer", "expected"), [("10.0.0.5", "CN=svc"), ("203.0.113.9", None), (None, None), ("bad", None), ("::1", None)]
)
def test_agent_context_identity_sources(peer: str | None, expected: str | None) -> None:
    """Only a peer inside the configured proxy network may assert a certificate."""
    source = MtlsIdentitySource(trusted_proxies=("10.0.0.0/8",), header="X-Forwarded-Client-Cert")
    ctx = AgentContext.from_headers(
        {"X-Forwarded-Client-Cert": "CN=svc", "x-goog-authenticated-user-email": "ana@example.com"},
        identity_source=source,
        peer=peer,
    )
    assert ctx.identity.client_cert_subject == expected
    assert ctx.identity.email is None
    assert ctx.identity.auth_scheme == ("mtls" if expected else "anonymous")


def test_agent_context_constructors_and_fork() -> None:
    """Trusted users, scopes, custom sources, and forks preserve their stated boundaries."""
    source = CallableIdentitySource(
        resolver=lambda request: CallerIdentity(user_id=request.headers["x-user"], tenant_id="acme")
    )
    assert AgentContext.from_headers({"X-User": "u1"}, identity_source=source).identity.owner_key() == "acme:u1"
    assert (
        AgentContext.from_headers({}, identity_source=CallableIdentitySource(resolver=lambda request: None)).identity
        == CallerIdentity()
    )
    ctx = AgentContext.from_scope(
        {
            "headers": [(b"x-tenant-id", b"bad")],
            "user": SimpleNamespace(id=7, email="b@x.io", roles=["admin", "admin"]),
            "auth": {"scopes": ["read", "read"], "roles": ["viewer"]},
        }
    )
    assert ctx.identity == CallerIdentity(
        user_id="7", email="b@x.io", roles=("admin", "viewer"), scopes=("read",), auth_scheme="connection"
    )
    mtls = MtlsIdentitySource(trusted_proxies=("10.0.0.0/8",))
    assert (
        AgentContext.from_scope(
            {"headers": [(b"x-vertebra-mtls-subject", b"CN=svc")], "client": ("10.0.0.5", 5)}, identity_source=mtls
        ).identity.client_cert_subject
        == "CN=svc"
    )
    assert (
        AgentContext.from_wsgi_environ({"REMOTE_USER": "carol", "HTTP_X_TENANT_ID": "t9"}).identity.owner_key()
        == "default:carol"
    )
    assert (
        AgentContext.from_wsgi_environ(
            {"REMOTE_ADDR": "198.51.100.7", "HTTP_X_VERTEBRA_MTLS_SUBJECT": "CN=svc"}, identity_source=mtls
        ).identity
        == CallerIdentity()
    )
    assert AgentContext.from_headers({"Authorization": "Bearer abc"}).identity == CallerIdentity(auth_scheme="jwt")
    ctx.metadata["a"] = 1
    child = ctx.fork()
    assert child.identity is ctx.identity
    assert child.cancellation_token is not ctx.cancellation_token
    assert child.metadata == {"a": 1}
    assert child.metadata is not ctx.metadata
    token = bind_agent_context(ctx)
    try:
        assert current_agent_context() is ctx
    finally:
        reset_agent_context(token)
    assert current_agent_context() is None


def test_agent_context_starlette_without_authentication() -> None:
    """Request construction never evaluates middleware-dependent user properties."""
    request = Request({"type": "http", "method": "POST", "path": "/mcp", "headers": []})
    assert AgentContext.from_request(request).identity == CallerIdentity()


@pytest.mark.parametrize(
    ("pairs", "lowered", "expected", "duplicates"),
    [
        ([("Host", "a"), ("X-Mixed", "1")], False, {"host": "a", "x-mixed": "1"}, frozenset()),
        ([("MCP-Method", "a"), ("mcp-method", "b")], False, {"mcp-method": "b"}, frozenset({"mcp-method"})),
        ([("host", "a"), ("host", "b")], True, {"host": "b"}, frozenset({"host"})),
    ],
    ids=["lowers", "keeps-last", "already-lowered"],
)
def test_lowered_headers_lowers_once_and_reports_duplicates(
    pairs: list[tuple[str, str]], lowered: bool, expected: dict[str, str], duplicates: frozenset[str]
) -> None:
    """``LoweredHeaders.from_pairs`` lowers names, keeps the last value, and records repeated names."""
    headers = LoweredHeaders.from_pairs(pairs, lowered=lowered)
    assert dict(headers) == expected
    assert headers.duplicates == duplicates
    assert headers.without("host").duplicates == duplicates


def test_agent_context_from_headers_accepts_lowered_headers_and_metadata() -> None:
    """``AgentContext.from_headers`` reads LoweredHeaders as given and keeps the passed metadata."""
    headers = LoweredHeaders.from_pairs([("Authorization", "Bearer token")])
    context = AgentContext.from_headers(headers, metadata={"mcp_http_scheme": "https"})
    assert context.identity.auth_scheme == "jwt"
    assert context.metadata == {"mcp_http_scheme": "https"}


async def test_enter_request_task_returns_at_once_inside_a_task() -> None:
    """Inside a running task the helper completes without suspending."""
    coroutine = enter_request_task()
    with pytest.raises(StopIteration):
        coroutine.send(None)


async def test_cancellation_token_wakes_waiters_and_returns_after_cancel() -> None:
    """A waiter wakes on ``cancel``, and a wait after ``cancel`` returns at once."""
    token = CancellationToken()
    cancelled_before = token.is_cancelled
    assert not cancelled_before
    token.raise_if_cancelled()
    async with TaskGroup() as tg:
        tg.start_soon(token.wait_cancelled)
        await asyncio.sleep(0)
        token.cancel("stop")
    assert token.is_cancelled and token.reason == "stop"
    early = CancellationToken()
    early.cancel()
    async with asyncio.timeout(1):
        await token.wait_cancelled()
        await early.wait_cancelled()
    with pytest.raises(asyncio.CancelledError):
        token.raise_if_cancelled()


def test_context_from_headers_without_identity_inputs_shares_frozen_identities() -> None:
    """A context with no resolver, user, or auth gets the anonymous or bearer identity."""
    anonymous = AgentContext.from_headers(LoweredHeaders(), metadata={"k": 1})
    bearer = AgentContext.from_headers({"Authorization": "Bearer abc"})
    assert anonymous.identity == CallerIdentity() and anonymous.metadata == {"k": 1}
    assert bearer.identity == CallerIdentity(auth_scheme="jwt")
    assert AgentContext().identity is anonymous.identity


@pytest.mark.parametrize(
    ("identity", "expected_auth", "expected_owner"),
    [
        (CallerIdentity(user_id="   ", tenant_id="acme"), False, None),
        (CallerIdentity(user_id="a:b/c", tenant_id="t:1"), True, "t%3A1:a%3Ab%2Fc"),
        (CallerIdentity(user_id="alice", tenant_id="  "), True, "default:alice"),
    ],
)
def test_caller_identity_owner_key_ignores_blank_and_percent_encodes(
    identity: CallerIdentity, expected_auth: bool, expected_owner: str | None
) -> None:
    """Blank user identifiers remain unauthenticated and owner keys percent-encode delimiters."""
    assert identity.is_authenticated is expected_auth
    assert identity.owner_key() == expected_owner


def test_sanitize_user_snapshot_strips_dunder_keys() -> None:
    """User snapshot sanitization removes private double-underscore keys."""
    cleaned = sanitize_user_snapshot({"id": "u1", "__class__": "bad", "__dict__": {}, "role": "admin"})
    assert cleaned == {"id": "u1", "role": "admin"}


@pytest.mark.parametrize("bad_roles", [None, "admin", b"admin", 123, {"a": 1}])
def test_agent_context_from_headers_handles_non_iterable_and_string_roles(bad_roles: Any) -> None:
    """Non-iterable, string, bytes, and mapping roles/scopes are coerced safely without character splitting."""
    user = {"id": "u1", "roles": bad_roles, "scopes": bad_roles}
    ctx = AgentContext.from_headers({}, user=user)
    if bad_roles == "admin":
        assert ctx.identity.roles == ("admin",)
        assert ctx.identity.scopes == ("admin",)
    else:
        assert ctx.identity.roles == ()
        assert ctx.identity.scopes == ()


def test_cursor_pagination_roundtrip_and_invalid_cursor() -> None:
    """Test cursor pagination round-trip and validation rejection."""
    items = list(range(105))

    page1 = paginate_sequence(items, cursor=None, page_size=50)
    assert len(page1.items) == 50
    assert page1.items[0] == 0
    assert page1.items[-1] == 49
    assert page1.next_cursor is not None

    page2 = paginate_sequence(items, cursor=page1.next_cursor, page_size=50)
    assert len(page2.items) == 50
    assert page2.items[0] == 50
    assert page2.items[-1] == 99
    assert page2.next_cursor is not None

    page3 = paginate_sequence(items, cursor=page2.next_cursor, page_size=50)
    assert len(page3.items) == 5
    assert page3.items[0] == 100
    assert page3.items[-1] == 104
    assert page3.next_cursor is None

    cursor_val = encode_cursor(42)
    assert decode_cursor(cursor_val) == 42

    with pytest.raises(JSONRPCException) as exc_info:
        decode_cursor("invalid-base64-not-prefixed")
    assert exc_info.value.error.code == INVALID_PARAMS

    with pytest.raises(JSONRPCException) as exc_info2:
        decode_cursor("")
    assert exc_info2.value.error.code == INVALID_PARAMS


@pytest.mark.parametrize(
    "bad_cursor",
    [
        "",
        "a" * 65,
        "b2Zmc2V0OjA=",
        "b2Zmc2V0OjAx",
        "b2Zmc2V0Oi0x",
        "b2Zmc2V0OsK1",
        "b2Zmc2V0Ojk5OTk5OTk5OTk5OTk5OTk5OTk5OTk5OTk5OTk5",
        "bm90b2Zmc2V0",
    ],
)
def test_decode_cursor_rejects_non_canonical_and_oversized_tokens(bad_cursor: str) -> None:
    """Reject padded, leading-zero, negative, non-ASCII, overflowing, and oversized cursors."""
    with pytest.raises(JSONRPCException):
        decode_cursor(bad_cursor)


@pytest.mark.parametrize("bad_offset", [True, False, -1, sys.maxsize + 1])
def test_encode_cursor_rejects_invalid_offsets(bad_offset: Any) -> None:
    """Reject booleans, negative integers, and offsets above sys.maxsize."""
    with pytest.raises(ValueError):
        encode_cursor(bad_offset)
