"""Unit tests for agent core guards, guard chains, rate limiters, and turn budgets."""

from typing import Any

import pytest

from vertebra.agent.core.context import (
    AgentContext,
    CallerIdentity,
)
from vertebra.agent.core.guards import (
    GuardChain,
    PermissionDeniedError,
    RateLimitExceededError,
    RequireAuthenticated,
    RequireRoles,
    RequireScopes,
    TokenBucketGuard,
    TurnBudget,
)
from vertebra.agent.core.schema import (
    tool,
)


async def test_agent_context_identity_and_guard_chain_inheritance() -> None:
    """Test CallerIdentity resolution across headers and hierarchical GuardChain execution."""

    class FakeRequest:
        def __init__(self, headers: dict[str, str], user: Any = None) -> None:
            self.headers = headers
            self.scope = {"user": user, "headers": [(k.encode(), v.encode()) for k, v in headers.items()]}
            self.user = user

    req = FakeRequest(
        headers={
            "x-goog-authenticated-user-email": "accounts.google.com:dev@example.com",
            "x-tenant-id": "acme-corp",
        },
        user={"id": "usr_999"},
    )
    ctx = AgentContext.from_request(req)
    assert ctx.identity.user_id == "usr_999"
    assert ctx.identity.email is None
    assert ctx.identity.tenant_id == "default"
    assert ctx.identity.auth_scheme == "connection"
    assert ctx.identity.owner_key() == "default:usr_999"

    app_guard = RequireAuthenticated()
    controller_guard = RequireScopes("read:agents", "write:agents")
    tool_guard = RequireRoles("admin")

    chain = GuardChain.merge([app_guard], [controller_guard], [tool_guard])

    unauth_ctx = AgentContext(identity=CallerIdentity())
    with pytest.raises(PermissionDeniedError, match="Authentication required"):
        await chain.execute(unauth_ctx)

    partial_ctx = AgentContext(
        identity=CallerIdentity(
            user_id="u1",
            roles=("user",),
            scopes=("read:agents",),
        )
    )
    with pytest.raises(PermissionDeniedError, match="Missing required scopes"):
        await chain.execute(partial_ctx)

    valid_ctx = AgentContext(
        identity=CallerIdentity(
            user_id="u1",
            roles=("admin",),
            scopes=("read:agents", "write:agents"),
        )
    )
    await chain.execute(valid_ctx)


async def test_tool_authorize_call_split_and_single_guard_execution() -> None:
    """Tool.call bypasses guards, Tool.authorize runs guards once, and Tool.invoke composes both."""
    bucket = TokenBucketGuard(rate_per_second=0.0, capacity=1.0)
    invocations: list[int] = []

    @tool(name="double_val", guards=(bucket,))
    async def double_val(value: int) -> int:
        invocations.append(value)
        return value * 2

    ctx = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="acme"))

    direct_out = await double_val.call({"value": 4}, context=ctx)
    assert direct_out == 8
    assert invocations == [4]

    invoked_out = await double_val.invoke({"value": 7}, context=ctx)
    assert invoked_out == 14
    assert invocations == [4, 7]

    with pytest.raises(RateLimitExceededError, match="Rate limit exceeded"):
        await double_val.invoke({"value": 9}, context=ctx)
    assert invocations == [4, 7]


def _sync_connection_guard(connection: Any, route_handler: Any) -> None:
    connection["checked_by"] = ("sync", route_handler)


async def _async_connection_guard(connection: Any, route_handler: Any) -> None:
    connection["checked_by"] = ("async", route_handler)


class _MethodConnectionGuard:
    async def check(self, connection: Any, route_handler: Any) -> None:
        connection["checked_by"] = ("method", route_handler)


@pytest.mark.parametrize(
    ("guard_obj", "expected_tag"),
    [
        (_sync_connection_guard, "sync"),
        (_async_connection_guard, "async"),
        (_MethodConnectionGuard(), "method"),
    ],
    ids=["sync-fn", "async-fn", "check-method"],
)
async def test_two_arg_connection_guards_fail_closed_without_connection(
    guard_obj: Any,
    expected_tag: str,
) -> None:
    """Two-argument Litestar connection guards raise PermissionDeniedError when connection is None."""
    ctx = AgentContext(identity=CallerIdentity(user_id="alice", roles=("admin",)))

    @tool(name="conn_guarded", guards=(guard_obj,))
    def conn_guarded() -> str:
        return "allowed"

    with pytest.raises(PermissionDeniedError, match="Guard requires an HTTP connection"):
        await GuardChain((guard_obj,)).execute(ctx)

    with pytest.raises(PermissionDeniedError, match="Guard requires an HTTP connection"):
        await conn_guarded.authorize(ctx)

    with pytest.raises(PermissionDeniedError, match="Guard requires an HTTP connection"):
        await conn_guarded.invoke({}, context=ctx)

    fake_conn: dict[str, Any] = {}
    await conn_guarded.authorize(ctx, connection=fake_conn, route_handler="route_1")
    assert fake_conn["checked_by"] == (expected_tag, "route_1")


@pytest.mark.parametrize(
    "kwargs",
    [
        {"max_steps": True},
        {"max_steps": 0},
        {"max_tool_calls": False},
        {"max_input_tokens": -1},
        {"max_output_tokens": 0},
        {"timeout_seconds": float("nan")},
        {"timeout_seconds": float("inf")},
        {"timeout_seconds": 0.0},
        {"timeout_seconds": True},
    ],
)
def test_turn_budget_rejects_bool_non_finite_and_non_positive(kwargs: dict[str, Any]) -> None:
    """TurnBudget validates positive non-boolean integers and positive finite timeout_seconds."""
    with pytest.raises(ValueError):
        TurnBudget(**kwargs)


@pytest.mark.parametrize(
    ("rate", "capacity"),
    [
        (True, 1.0),
        (float("nan"), 1.0),
        (-1.0, 1.0),
        (1.0, False),
        (1.0, 0.0),
        (1.0, float("inf")),
    ],
)
def test_token_bucket_guard_rejects_invalid_limits(rate: Any, capacity: Any) -> None:
    """TokenBucketGuard rejects booleans, non-finite numbers, negative rate, and non-positive capacity."""
    with pytest.raises(ValueError):
        TokenBucketGuard(rate_per_second=rate, capacity=capacity)


async def test_guard_chain_and_authorize_cache_signature_inspection(monkeypatch: pytest.MonkeyPatch) -> None:
    """GuardChain.execute and authorize inspect guard signatures once at compilation, not per call."""
    import inspect
    from types import SimpleNamespace

    from vertebra.agent.core import guards as guards_mod

    sig_calls = 0
    real_signature = inspect.signature

    def counting_signature(obj: Any, *args: Any, **kwargs: Any) -> inspect.Signature:
        nonlocal sig_calls
        sig_calls += 1
        return real_signature(obj, *args, **kwargs)

    monkeypatch.setattr(guards_mod.inspect, "signature", counting_signature)

    async def allow_ctx(ctx: AgentContext) -> None:
        return None

    spec = SimpleNamespace(guards=(allow_ctx,))
    ctx = AgentContext()
    for _ in range(10):
        await guards_mod.authorize(ctx, spec)
    assert sig_calls == 1

    chain = GuardChain((allow_ctx,))
    sig_calls = 0
    for _ in range(10):
        await chain.execute(ctx)
    assert sig_calls == 0
