"""Verify continuation validation, isolation, and atomic one-time redemption."""

from concurrent.futures import ThreadPoolExecutor
from typing import Any

import pytest

from vertebra.agent.core.context import AgentContext, CallerIdentity, bind_agent_context, reset_agent_context
from vertebra.agent.core.jsonrpc import INVALID_PARAMS, JSONRPCException
from vertebra.agent.mcp.mrtr import (
    CONFIRMED_ACTION_CONTEXT_KEY,
    AsyncMCPContinuationStore,
    CacheMRTRStore,
    MCPInputRequest,
    MCPInputRequired,
    MCPStepContinuation,
    MRTRManager,
    RedisMRTRStore,
    _compare_hash_digest,
    confirm_tool_call,
)
from vertebra.cache import AsyncCacheStore, SyncCacheStore

_METHOD = "tools/call"
_PARAMS = {"name": "stock", "arguments": {"item": "A", "quantity": 2}}
_CAPABILITIES: dict[str, Any] = {"elicitation": {"form": {}}, "roots": {}, "sampling": {}}
_ACCOUNT = MCPInputRequest(
    method="elicitation/create",
    params={
        "message": "Choose a region",
        "requestedSchema": {
            "type": "object",
            "properties": {"region": {"type": "string", "enum": ["EU", "US"]}},
            "required": ["region"],
        },
    },
)
_ROOTS = MCPInputRequest(method="roots/list")


def _caller(principal: str, tenant: str = "main") -> AgentContext:
    return AgentContext(CallerIdentity(user_id=principal, tenant_id=tenant, auth_scheme="connection"))


def test_mrtr_collects_missing_answers_and_preserves_valid_responses() -> None:
    """A retry with partial answers gets a distinct challenge for the rest."""
    manager = MRTRManager()
    caller = _caller("alice")
    required = MCPInputRequired(input_requests={"account": _ACCOUNT, "roots": _ROOTS}, state={"phase": 1})
    issued = manager.issue(_METHOD, _PARAMS, caller, _CAPABILITIES, required)
    assert issued["resultType"] == "input_required"
    assert issued["inputRequests"]["account"]["method"] == "elicitation/create"
    retry = {
        **_PARAMS,
        "requestState": issued["requestState"],
        "inputResponses": {"account": {"action": "accept", "content": {"region": "EU"}}},
    }

    missing = manager.consume(_METHOD, retry, caller, _CAPABILITIES)
    assert isinstance(missing, MCPInputRequired)
    next_round = manager.issue(_METHOD, retry, caller, _CAPABILITIES, missing)
    assert list(next_round["inputRequests"]) == ["roots"]
    assert next_round["requestState"] != issued["requestState"]
    complete = manager.consume(
        _METHOD,
        {
            **_PARAMS,
            "requestState": next_round["requestState"],
            "inputResponses": {"roots": {"roots": [{"uri": "file:///workspace"}]}, "ignored": {}},
        },
        caller,
        _CAPABILITIES,
    )
    assert isinstance(complete, MCPStepContinuation)
    assert complete.state == {"phase": 1}
    assert complete.input_responses["account"]["content"]["region"] == "EU"
    assert complete.input_responses["roots"]["roots"] == [{"uri": "file:///workspace"}]
    assert "ignored" not in complete.input_responses


def test_mrtr_rejects_tampering_other_callers_and_invalid_answers() -> None:
    """Bind a continuation to caller, original input, and the requested schema."""
    manager = MRTRManager()
    caller = _caller("research:alice", "org")
    other = _caller("alice", "org:research")
    issued = manager.issue(
        _METHOD, _PARAMS, caller, _CAPABILITIES, MCPInputRequired(input_requests={"account": _ACCOUNT})
    )
    token = issued["requestState"]
    retry = {
        **_PARAMS,
        "requestState": token,
        "inputResponses": {"account": {"action": "accept", "content": {"region": "invalid"}}},
    }
    with pytest.raises(JSONRPCException, match="invalid, expired, or already used"):
        manager.consume(_METHOD, retry, other, _CAPABILITIES)
    with pytest.raises(JSONRPCException, match="invalid, expired, or already used"):
        manager.consume(_METHOD, {**retry, "arguments": {"item": "B"}}, caller, _CAPABILITIES)
    with pytest.raises(JSONRPCException, match="invalid, expired, or already used"):
        manager.consume(_METHOD, {**retry, "requestState": token + "A"}, caller, _CAPABILITIES)
    with pytest.raises(JSONRPCException, match="invalid elicitation response"):
        manager.consume(_METHOD, retry, caller, _CAPABILITIES)
    with pytest.raises(JSONRPCException, match="did not declare"):
        manager.consume(_METHOD, retry, caller, {})

    retry["inputResponses"] = {"account": {"action": "decline"}}
    continuation = manager.consume(_METHOD, retry, caller, _CAPABILITIES)
    assert isinstance(continuation, MCPStepContinuation)
    assert continuation.input_responses["account"] == {"action": "decline"}
    with pytest.raises(JSONRPCException, match="invalid, expired, or already used"):
        manager.consume(_METHOD, retry, caller, _CAPABILITIES)


def test_mrtr_one_use_under_concurrency_and_expiration() -> None:
    """Concurrent retry starts can redeem a signed state exactly once."""
    now = 100.0
    manager = MRTRManager(clock=lambda: now, ttl_seconds=5)
    caller = _caller("alice")
    request = MCPInputRequired(state={"round": 1})
    issued = manager.issue(_METHOD, _PARAMS, caller, _CAPABILITIES, request)
    retry = {**_PARAMS, "requestState": issued["requestState"]}

    def redeem() -> bool:
        try:
            return isinstance(manager.consume(_METHOD, retry, caller, _CAPABILITIES), MCPStepContinuation)
        except JSONRPCException:
            return False

    with ThreadPoolExecutor(max_workers=8) as workers:
        assert sum(workers.map(lambda _: redeem(), range(8))) == 1

    expired = manager.issue(_METHOD, _PARAMS, caller, _CAPABILITIES, request)
    now = 105.0
    with pytest.raises(JSONRPCException, match="invalid, expired, or already used"):
        manager.consume(_METHOD, {**_PARAMS, "requestState": expired["requestState"]}, caller, _CAPABILITIES)
    assert manager.consume(_METHOD, _PARAMS, caller, _CAPABILITIES) is None


def test_mrtr_only_issues_supported_request_types_and_capabilities() -> None:
    """The response cannot solicit an input the client did not advertise."""
    manager = MRTRManager()
    caller = _caller("alice")
    request = MCPInputRequired(input_requests={"roots": _ROOTS})
    with pytest.raises(JSONRPCException, match="did not declare"):
        manager.issue(_METHOD, _PARAMS, caller, {}, request)
    with pytest.raises(JSONRPCException, match="cannot request additional input"):
        manager.issue("server/discover", {}, caller, _CAPABILITIES, request)
    with pytest.raises(JSONRPCException, match="requestState"):
        manager.consume(_METHOD, {**_PARAMS, "inputResponses": {}}, caller, _CAPABILITIES)


class _FakeRedisClient:
    def __init__(self, *, support_getdel: bool = True, unknown_getdel_error: bool = False) -> None:
        self.data: dict[str, bytes] = {}
        self.ttls: dict[str, int] = {}
        self.used_eval = False
        self._support_getdel = support_getdel
        self._unknown_getdel_error = unknown_getdel_error

    async def set(self, key: str, value: bytes, *, ex: int, nx: bool) -> bool:
        if nx and key in self.data:
            return False
        self.data[key] = value
        self.ttls[key] = ex
        return True

    async def getdel(self, key: str) -> bytes | None:
        if self._unknown_getdel_error:
            msg = "unknown command 'GETDEL'"
            raise RuntimeError(msg)
        return self.data.pop(key, None)

    async def eval(self, script: str, numkeys: int, key: str) -> bytes | None:
        assert numkeys == 1
        assert "GET" in script and "DEL" in script
        self.used_eval = True
        return self.data.pop(key, None)


class _NoGetdelRedisClient:
    def __init__(self) -> None:
        self.data: dict[str, bytes] = {}
        self.used_eval = False

    async def set(self, key: str, value: bytes, *, ex: int, nx: bool) -> bool:
        if nx and key in self.data:
            return False
        self.data[key] = value
        return True

    async def eval(self, script: str, numkeys: int, key: str) -> bytes | None:
        assert numkeys == 1
        assert "DEL" in script
        self.used_eval = True
        return self.data.pop(key, None)


@pytest.mark.anyio
async def test_redis_mrtr_store_getdel_lua_fallback_and_namespace_isolation() -> None:
    """RedisMRTRStore supports atomic GETDEL, Lua fallback, expiry, and namespace-isolated MRTRManager."""
    now = 1000.0
    key = b"k" * 32
    redis_client = _FakeRedisClient()
    store = RedisMRTRStore(redis_client, key_prefix="test:mrtr:", clock=lambda: now)
    assert isinstance(store, AsyncMCPContinuationStore)

    manager_a = MRTRManager(signing_key=key, store=store, namespace="app-a", ttl_seconds=30, clock=lambda: now)
    manager_b = MRTRManager(signing_key=key, store=store, namespace="app-b", ttl_seconds=30, clock=lambda: now)
    caller = _caller("alice")
    req = MCPInputRequired(input_requests={"account": _ACCOUNT}, state={"step": 1})

    with pytest.raises(TypeError, match="aissue"):
        manager_a.issue(_METHOD, _PARAMS, caller, _CAPABILITIES, req)
    with pytest.raises(TypeError, match="aconsume"):
        manager_a.consume(_METHOD, _PARAMS, caller, _CAPABILITIES)

    issued = await manager_a.aissue(_METHOD, _PARAMS, caller, _CAPABILITIES, req)
    assert len(redis_client.data) == 1
    stored_key = next(iter(redis_client.data))
    assert stored_key.startswith("test:mrtr:")
    assert redis_client.ttls[stored_key] == 30

    retry = {
        **_PARAMS,
        "requestState": issued["requestState"],
        "inputResponses": {"account": {"action": "accept", "content": {"region": "US"}}},
    }
    with pytest.raises(JSONRPCException, match="invalid, expired, or already used"):
        await manager_b.aconsume(_METHOD, retry, caller, _CAPABILITIES)

    consumed = await manager_a.aconsume(_METHOD, retry, caller, _CAPABILITIES)
    assert isinstance(consumed, MCPStepContinuation)
    assert consumed.state == {"step": 1}
    assert consumed.input_responses["account"]["content"]["region"] == "US"
    assert redis_client.data == {}

    with pytest.raises(JSONRPCException, match="invalid, expired, or already used"):
        await manager_a.aconsume(_METHOD, retry, caller, _CAPABILITIES)

    invalid_retry_issued = await manager_a.aissue(_METHOD, _PARAMS, caller, _CAPABILITIES, req)
    bad_retry = {
        **_PARAMS,
        "requestState": invalid_retry_issued["requestState"],
        "inputResponses": {"account": {"action": "accept", "content": {"region": "INVALID"}}},
    }
    with pytest.raises(JSONRPCException, match="invalid elicitation response"):
        await manager_a.aconsume(_METHOD, bad_retry, caller, _CAPABILITIES)
    assert redis_client.data == {}

    fallback_client = _FakeRedisClient(unknown_getdel_error=True)
    fallback_mgr = MRTRManager(
        signing_key=key,
        store=RedisMRTRStore(fallback_client, clock=lambda: now),
        ttl_seconds=10,
        clock=lambda: now,
    )
    fb_issued = await fallback_mgr.aissue(_METHOD, _PARAMS, caller, _CAPABILITIES, MCPInputRequired(state={"ok": True}))
    fb_res = await fallback_mgr.aconsume(
        _METHOD, {**_PARAMS, "requestState": fb_issued["requestState"]}, caller, _CAPABILITIES
    )
    assert isinstance(fb_res, MCPStepContinuation)
    assert fallback_client.used_eval is True

    no_getdel = _NoGetdelRedisClient()
    no_getdel_mgr = MRTRManager(
        signing_key=key,
        store=RedisMRTRStore(no_getdel, clock=lambda: now),
        ttl_seconds=10,
        clock=lambda: now,
    )
    ng_issued = await no_getdel_mgr.aissue(_METHOD, _PARAMS, caller, _CAPABILITIES, MCPInputRequired(state={"ok": 2}))
    ng_res = await no_getdel_mgr.aconsume(
        _METHOD, {**_PARAMS, "requestState": ng_issued["requestState"]}, caller, _CAPABILITIES
    )
    assert isinstance(ng_res, MCPStepContinuation)
    assert no_getdel.used_eval is True


@pytest.mark.anyio
@pytest.mark.parametrize("store_kind", ["sync", "async"])
async def test_cache_mrtr_store_works_with_sync_and_async_cache_stores(store_kind: str) -> None:
    """CacheMRTRStore enforces one-time atomic redemption across SyncCacheStore and AsyncCacheStore."""
    now = 500.0
    signing_key = b"z" * 32
    backend: SyncCacheStore | AsyncCacheStore = (
        SyncCacheStore("memory://") if store_kind == "sync" else AsyncCacheStore("memory://")
    )
    try:
        cache_store = CacheMRTRStore(backend, clock=lambda: now)
        manager = MRTRManager(
            signing_key=signing_key, store=cache_store, namespace="ns1", ttl_seconds=60, clock=lambda: now
        )
        caller = _caller("bob")
        issued = await manager.aissue(_METHOD, _PARAMS, caller, _CAPABILITIES, MCPInputRequired(state={"k": "v"}))
        retry = {**_PARAMS, "requestState": issued["requestState"]}
        consumed = await manager.aconsume(_METHOD, retry, caller, _CAPABILITIES)
        assert isinstance(consumed, MCPStepContinuation)
        assert consumed.state == {"k": "v"}
        with pytest.raises(JSONRPCException, match="invalid, expired, or already used"):
            await manager.aconsume(_METHOD, retry, caller, _CAPABILITIES)

        exp_issued = await manager.aissue(_METHOD, _PARAMS, caller, _CAPABILITIES, MCPInputRequired(state={"k": "exp"}))
        now = 600.0
        with pytest.raises(JSONRPCException, match="invalid, expired, or already used"):
            await manager.aconsume(
                _METHOD, {**_PARAMS, "requestState": exp_issued["requestState"]}, caller, _CAPABILITIES
            )
    finally:
        if isinstance(backend, AsyncCacheStore):
            await backend.aclose()
        else:
            backend.close()


def test_confirm_tool_call_validation_and_capability_checks() -> None:
    """confirm_tool_call validates confirmation_id, confirmed action state, and elicitation capability."""
    with pytest.raises(ValueError, match="confirmation_id"):
        confirm_tool_call("Proceed?", confirmation_id="   ")

    with pytest.raises(RuntimeError, match="AgentContext"):
        confirm_tool_call("Proceed?", confirmation_id="act-1")

    no_caps_ctx = AgentContext()
    tok = bind_agent_context(no_caps_ctx)
    try:
        with pytest.raises(JSONRPCException) as missing_exc:
            confirm_tool_call("Delete rows?", confirmation_id="del-1")
        assert missing_exc.value.error.code == -32021
        assert missing_exc.value.error.data == {"requiredCapabilities": {"elicitation": {"form": {}}}}
    finally:
        reset_agent_context(tok)

    form_ctx = AgentContext(metadata={"mcp_client_capabilities": {"elicitation": {"form": {}}}})
    tok = bind_agent_context(form_ctx)
    try:
        prompt = confirm_tool_call("Delete rows?", confirmation_id="del-1")
        assert isinstance(prompt, MCPInputRequired)
        assert "confirm" in prompt.input_requests
        assert prompt.input_requests["confirm"].method == "elicitation/create"
        assert prompt.state is not None
    finally:
        reset_agent_context(tok)

    confirmed_ctx = AgentContext(metadata={CONFIRMED_ACTION_CONTEXT_KEY: "del-1"})
    tok = bind_agent_context(confirmed_ctx)
    try:
        assert confirm_tool_call("Delete rows?", confirmation_id="del-1") is None
        with pytest.raises(JSONRPCException) as mismatch_exc:
            confirm_tool_call("Other action?", confirmation_id="del-2")
        assert mismatch_exc.value.error.code == INVALID_PARAMS
    finally:
        reset_agent_context(tok)


@pytest.mark.anyio
async def test_mrtr_compare_hash_digest_utf8_and_async_sync_store_roundtrip() -> None:
    """_compare_hash_digest compares UTF-8 bytes safely and MRTRManager aissue/aconsume work on sync stores."""
    assert _compare_hash_digest("caf\u00e9", "caf\u00e9") is True
    assert _compare_hash_digest("caf\u00e9", "cafe") is False

    manager = MRTRManager()
    caller = _caller("carol")
    issued = await manager.aissue(_METHOD, _PARAMS, caller, _CAPABILITIES, MCPInputRequired(state={"step": 2}))
    retry = {**_PARAMS, "requestState": issued["requestState"]}
    consumed = await manager.aconsume(_METHOD, retry, caller, _CAPABILITIES)
    assert isinstance(consumed, MCPStepContinuation)
    assert consumed.state == {"step": 2}
