"""Verify continuation validation, isolation, and atomic one-time redemption."""

import logging
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest

from vertebra.agent.core.context import AgentContext, CallerIdentity, bind_agent_context, reset_agent_context
from vertebra.agent.core.jsonrpc import INVALID_PARAMS, JSONRPCException
from vertebra.agent.core.schema import tool
from vertebra.agent.mcp.models import MCPConfig
from vertebra.agent.mcp.mrtr import (
    CONFIRMED_ACTION_CONTEXT_KEY,
    AsyncMCPContinuationStore,
    CacheMRTRStore,
    MCPContinuationRecord,
    MCPInputRequest,
    MCPInputRequired,
    MCPStepContinuation,
    MRTRManager,
    RedisMRTRStore,
    _compare_hash_digest,
    confirm_tool_call,
)
from vertebra.agent.mcp.service import MCPCore
from vertebra.agent.mcp.sessions import MCPSessionStore
from vertebra.cache import AsyncCacheStore, SyncCacheStore
from vertebra.utils.concurrency import TaskGroup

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


async def test_cache_mrtr_store_layered_l1_l2_concurrent_single_use_and_prefix(tmp_path: Path) -> None:
    """Layered L1+L2 AsyncCacheStore supports atomic single-use claims across instances without prefix duplication."""
    l2_url = f"file://{tmp_path}"
    signing_key = b"l" * 32
    backend_a = AsyncCacheStore(l2_url, l1_url="memory://", key_prefix="vtb:mcp:mrtr:")
    backend_b = AsyncCacheStore(l2_url, l1_url="memory://", key_prefix="vtb:mcp:mrtr:")
    default_prefix_backend = AsyncCacheStore("memory://")
    try:
        store_a = CacheMRTRStore(backend_a, key_prefix="vtb:mcp:mrtr:")
        store_b = CacheMRTRStore(backend_b, key_prefix="vtb:mcp:mrtr:")
        store_default = CacheMRTRStore(default_prefix_backend, key_prefix="vtb:mcp:mrtr:")
        assert store_a._relative_prefix == ""
        assert store_default._relative_prefix == "vtb:mcp:mrtr:"

        manager_a = MRTRManager(signing_key=signing_key, store=store_a, namespace="layered", ttl_seconds=30)
        manager_b = MRTRManager(signing_key=signing_key, store=store_b, namespace="layered", ttl_seconds=30)
        caller = _caller("alice")
        issued = await manager_a.aissue(
            _METHOD,
            _PARAMS,
            caller,
            _CAPABILITIES,
            MCPInputRequired(state={"step": "layered"}),
        )
        request_state = issued["requestState"]
        identifier = request_state.partition(".")[0]
        warmed = await backend_b.get(manager_b._storage_key(identifier))
        assert warmed is not None

        retry = {**_PARAMS, "requestState": request_state}
        outcomes: list[MCPStepContinuation | None] = []

        async def try_consume(mgr: MRTRManager) -> None:
            try:
                res = await mgr.aconsume(_METHOD, retry, caller, _CAPABILITIES)
                assert isinstance(res, MCPStepContinuation)
                outcomes.append(res)
            except JSONRPCException:
                outcomes.append(None)

        async with TaskGroup() as tg:
            tg.start_soon(try_consume, manager_a)
            tg.start_soon(try_consume, manager_b)

        redeemed = [item for item in outcomes if item is not None]
        assert len(redeemed) == 1
        assert redeemed[0].state == {"step": "layered"}
        assert outcomes.count(None) == 1

        for mgr in (manager_a, manager_b):
            with pytest.raises(JSONRPCException, match="invalid, expired, or already used"):
                await mgr.aconsume(_METHOD, retry, caller, _CAPABILITIES)
    finally:
        await backend_a.aclose()
        await backend_b.aclose()
        await default_prefix_backend.aclose()


@pytest.mark.parametrize("custom_session_store", [False, True])
async def test_mcp_core_auto_wires_shared_mrtr_continuation_from_cache_url(
    tmp_path: Path,
    custom_session_store: bool,
) -> None:
    """Two MCPCore instances with cache_url and continuation_signing_key share MRTR continuations."""
    cache_url = f"file://{tmp_path}"
    signing_key = b"m" * 32
    executed: list[str] = []

    @tool(name="purge_items")
    async def purge_items(target: str) -> Any:
        prompt = confirm_tool_call(f"Purge {target}?", confirmation_id=f"purge:{target}")
        if prompt is not None:
            return prompt
        executed.append(target)
        return {"purged": target}

    core_a = MCPCore(
        config=MCPConfig(
            cache_url=cache_url,
            continuation_signing_key=signing_key,
            session_store=MCPSessionStore() if custom_session_store else None,
        )
    )
    core_b = MCPCore(
        config=MCPConfig(
            cache_url=cache_url,
            continuation_signing_key=signing_key,
            session_store=MCPSessionStore() if custom_session_store else None,
        )
    )
    core_a.registry.register_tool(purge_items)
    core_b.registry.register_tool(purge_items)
    caller = AgentContext(
        identity=CallerIdentity(user_id="alice", tenant_id="t1"),
        metadata={"mcp_stateless_mode": True, "mcp_client_capabilities": {"elicitation": {"form": {}}}},
    )
    try:
        first = await core_a.handle_tool_call({"name": "purge_items", "arguments": {"target": "logs"}}, context=caller)
        assert first["resultType"] == "input_required"
        assert core_a._owned_continuation_cache is not None

        second = await core_b.handle_tool_call(
            {
                "name": "purge_items",
                "arguments": {"target": "logs"},
                "requestState": first["requestState"],
                "inputResponses": {"confirm": {"action": "accept", "content": {"confirm": True}}},
            },
            context=caller,
        )
        assert second["structuredContent"] == {"purged": "logs"}
        assert executed == ["logs"]
        assert core_b._owned_continuation_cache is not None

        with pytest.raises(JSONRPCException, match="invalid, expired, or already used"):
            await core_a.handle_tool_call(
                {
                    "name": "purge_items",
                    "arguments": {"target": "logs"},
                    "requestState": first["requestState"],
                    "inputResponses": {"confirm": {"action": "accept", "content": {"confirm": True}}},
                },
                context=caller,
            )
    finally:
        await core_a.aclose()
        await core_b.aclose()
        assert core_a._owned_continuation_cache is None
        assert core_b._owned_continuation_cache is None


async def test_mcp_config_continuation_signing_key_validation_and_warning_fallback(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Short continuation_signing_key raises ValueError and omitted key logs one warning for cache_url."""
    with pytest.raises(ValueError, match="continuation_signing_key"):
        MCPConfig(continuation_signing_key=b"short")

    @tool(name="purge_single")
    async def purge_single(target: str) -> Any:
        prompt = confirm_tool_call(f"Purge {target}?", confirmation_id=f"purge:{target}")
        if prompt is not None:
            return prompt
        return {"purged": target}

    core = MCPCore(config=MCPConfig(cache_url=f"file://{tmp_path}"))
    core.registry.register_tool(purge_single)
    caller = AgentContext(
        identity=CallerIdentity(user_id="bob", tenant_id="t1"),
        metadata={"mcp_stateless_mode": True, "mcp_client_capabilities": {"elicitation": {"form": {}}}},
    )
    try:
        with caplog.at_level(logging.WARNING, logger="vertebra.agent.mcp.service"):
            first = await core.handle_tool_call(
                {"name": "purge_single", "arguments": {"target": "tmp"}}, context=caller
            )
            second = await core.handle_tool_call(
                {
                    "name": "purge_single",
                    "arguments": {"target": "tmp"},
                    "requestState": first["requestState"],
                    "inputResponses": {"confirm": {"action": "accept", "content": {"confirm": True}}},
                },
                context=caller,
            )
        assert second["structuredContent"] == {"purged": "tmp"}
        warnings = [rec for rec in caplog.records if "continuation_signing_key" in rec.message]
        assert len(warnings) == 1
    finally:
        await core.aclose()
        assert core._owned_continuation_cache is None


async def test_mrtr_cache_store_offloads_remote_sync_and_aconsume_preserves_grant_on_invalid_retry() -> None:
    """CacheMRTRStore offloads remote SyncCacheStore calls and aconsume validates before burning grants."""
    loop_thread_id = threading.get_ident()
    seen_threads: list[int] = []

    class _RemoteSyncCacheStub:
        scheme = "redis"
        key_prefix = ""

        def __init__(self) -> None:
            self._data: dict[str, bytes] = {}

        def add(self, key: str, value: bytes, *, ttl: float | None = None) -> bool:
            del ttl
            seen_threads.append(threading.get_ident())
            if key in self._data:
                return False
            self._data[key] = value
            return True

        def get(self, key: str) -> bytes | None:
            seen_threads.append(threading.get_ident())
            return self._data.get(key)

        def delete(self, key: str) -> bool:
            seen_threads.append(threading.get_ident())
            return self._data.pop(key, None) is not None

    remote_stub: Any = _RemoteSyncCacheStub()
    store = CacheMRTRStore(remote_stub)
    manager = MRTRManager(signing_key=b"k" * 32, store=store)
    caller = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    params = {"name": "delete_item", "arguments": {"id": 1}}
    required = MCPInputRequired(
        input_requests={
            "confirm": MCPInputRequest(
                method="elicitation/create",
                params={
                    "mode": "form",
                    "message": "Confirm delete?",
                    "requestedSchema": {
                        "type": "object",
                        "properties": {"confirm": {"type": "boolean"}},
                        "required": ["confirm"],
                    },
                },
            )
        }
    )
    issued = await manager.aissue(_METHOD, params, caller, _CAPABILITIES, required)
    state_token = issued["requestState"]
    assert any(tid != loop_thread_id for tid in seen_threads)

    with pytest.raises(JSONRPCException, match="invalid, expired, or already used"):
        await manager.aconsume(
            _METHOD,
            {"name": "delete_item", "arguments": {"id": 999}, "requestState": state_token},
            caller,
            _CAPABILITIES,
        )

    with pytest.raises(JSONRPCException, match="invalid elicitation response"):
        await manager.aconsume(
            _METHOD,
            {
                **params,
                "requestState": state_token,
                "inputResponses": {"confirm": {"action": "accept", "content": {"confirm": "not-a-bool"}}},
            },
            caller,
            _CAPABILITIES,
        )

    valid = await manager.aconsume(
        _METHOD,
        {
            **params,
            "requestState": state_token,
            "inputResponses": {"confirm": {"action": "accept", "content": {"confirm": True}}},
        },
        caller,
        _CAPABILITIES,
    )
    assert isinstance(valid, MCPStepContinuation)
    assert valid.input_responses["confirm"] == {"action": "accept", "content": {"confirm": True}}

    with pytest.raises(JSONRPCException, match="invalid, expired, or already used"):
        await manager.aconsume(
            _METHOD,
            {
                **params,
                "requestState": state_token,
                "inputResponses": {"confirm": {"action": "accept", "content": {"confirm": True}}},
            },
            caller,
            _CAPABILITIES,
        )


async def test_mrtr_clones_input_required_and_cache_peek_honors_consumed_marker() -> None:
    """MRTRManager isolates stored MCPInputRequired from caller mutation and CacheMRTRStore.peek checks :consumed."""
    manager = MRTRManager(signing_key=b"m" * 32)
    caller = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    enum_values = ["EU", "US"]
    state_payload: dict[str, Any] = {"nested": {"step": 1}}
    required = MCPInputRequired(
        input_requests={
            "region": MCPInputRequest(
                method="elicitation/create",
                params={
                    "message": "Pick region",
                    "requestedSchema": {
                        "type": "object",
                        "properties": {"region": {"type": "string", "enum": enum_values}},
                        "required": ["region"],
                    },
                },
            )
        },
        state=state_payload,
    )
    issued = manager.issue(_METHOD, _PARAMS, caller, _CAPABILITIES, required)
    enum_values.append("APAC")
    state_payload["nested"]["step"] = 999

    with pytest.raises(JSONRPCException, match="invalid elicitation response"):
        manager.consume(
            _METHOD,
            {
                **_PARAMS,
                "requestState": issued["requestState"],
                "inputResponses": {"region": {"action": "accept", "content": {"region": "APAC"}}},
            },
            caller,
            _CAPABILITIES,
        )

    continuation = manager.consume(
        _METHOD,
        {
            **_PARAMS,
            "requestState": issued["requestState"],
            "inputResponses": {"region": {"action": "accept", "content": {"region": "EU"}}},
        },
        caller,
        _CAPABILITIES,
    )
    assert isinstance(continuation, MCPStepContinuation)
    assert continuation.state == {"nested": {"step": 1}}

    backing = AsyncCacheStore("memory://", key_prefix="mrtr-peek:")
    try:
        store = CacheMRTRStore(backing, key_prefix="mrtr-peek:", clock=lambda: 100.0)
        record = MCPContinuationRecord(digest=b"d" * 32, expires_at=200.0, input_required=required)
        assert await store.issue("grant-1", record, ttl_seconds=60.0) is True
        assert await store.peek("grant-1") is not None
        await backing.set(f"{store._relative_prefix}grant-1:consumed", b"1", ttl=60.0)
        assert await store.peek("grant-1") is None
    finally:
        await backing.aclose()
