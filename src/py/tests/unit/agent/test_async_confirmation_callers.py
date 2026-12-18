"""Tests verifying MCPCore and build_tools use async ConfirmationGate methods."""

import threading
from collections.abc import Callable, Mapping
from typing import Any

import pytest

from vertebra.agent.confirmation import AsyncConfirmationGate, CacheConfirmationStore
from vertebra.agent.core import AgentContext, CallerIdentity, PermissionDeniedError, tool
from vertebra.agent.core.jsonrpc import JSONRPCException
from vertebra.agent.mcp import MCPCore
from vertebra.agent.mcp._core.base import CONFIRMATION_REQUIRED, CONFIRMATION_TOKEN_META_KEY
from vertebra.agent.tools import build_tools
from vertebra.cache import SyncCacheStore


class _ThreadTrackingCacheConfirmationStore(CacheConfirmationStore):
    """CacheConfirmationStore subclass recording thread IDs for cache operations."""

    def __init__(self, store: SyncCacheStore, *, thread_ids: list[int]) -> None:
        super().__init__(store)
        self._thread_ids = thread_ids

    def put(self, token: str, record: bytes, ttl_seconds: float) -> None:
        self._thread_ids.append(threading.get_ident())
        super().put(token, record, ttl_seconds)

    def get(self, token: str) -> bytes | None:
        self._thread_ids.append(threading.get_ident())
        return super().get(token)

    def claim_consumed(self, token: str, ttl_seconds: float) -> bool:
        self._thread_ids.append(threading.get_ident())
        return super().claim_consumed(token, ttl_seconds)


class _ConfirmedToolProvider:
    """Minimal ToolProvider requiring confirmation for mutating operations."""

    def __init__(self, executed: list[dict[str, Any]]) -> None:
        self._executed = executed

    def operations(self) -> Mapping[str, Callable[..., Any]]:
        return {"rotate_key": self.rotate_key}

    def confirmation_reason(self, name: str, arguments: Mapping[str, Any]) -> str | None:
        _ = name, arguments
        return "Rotating keys requires explicit caller approval."

    async def rotate_key(self, key_id: str) -> str:
        self._executed.append({"key_id": key_id})
        return f"rotated:{key_id}"


@pytest.mark.anyio
@pytest.mark.parametrize("caller_kind", ["mcp_core", "build_tools"])
async def test_mcp_core_and_build_tools_with_cache_confirmation_store(caller_kind: str) -> None:
    """MCPCore and build_tools request and consume shared CacheConfirmationStore tickets asynchronously."""
    loop_thread_id = threading.get_ident()
    store_thread_ids: list[int] = []
    shared_cache = SyncCacheStore("memory://")
    store_a = _ThreadTrackingCacheConfirmationStore(shared_cache, thread_ids=store_thread_ids)
    store_b = _ThreadTrackingCacheConfirmationStore(shared_cache, thread_ids=store_thread_ids)
    gate_a = AsyncConfirmationGate(store=store_a)
    gate_b = AsyncConfirmationGate(store=store_b)

    alice = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="acme"))
    mallory = AgentContext(identity=CallerIdentity(user_id="mallory", tenant_id="acme"))
    executed: list[dict[str, Any]] = []

    try:
        if caller_kind == "mcp_core":
            core = MCPCore(confirmation_gate=gate_a)

            @tool(name="rotate_key", description="Rotate a key", requires_confirmation=True)
            async def rotate_key(key_id: str) -> str:
                executed.append({"key_id": key_id})
                return f"rotated:{key_id}"

            core.registry.register_tool(rotate_key)

            with pytest.raises(JSONRPCException) as first_exc:
                await core.handle_tool_call({"name": "rotate_key", "arguments": {"key_id": "k1"}}, context=alice)
            assert first_exc.value.error.code == CONFIRMATION_REQUIRED
            token = first_exc.value.error.data["confirmationToken"]
            assert isinstance(token, str)
            assert executed == []

            assert await gate_b.approve(token, owner_id=mallory.identity.owner_key()) is False
            assert await gate_b.approve(token, owner_id=None) is False
            assert await gate_b.approve(token, owner_id=alice.identity.owner_key()) is True

            with pytest.raises(JSONRPCException) as wrong_owner_exc:
                await core.handle_tool_call(
                    {
                        "name": "rotate_key",
                        "arguments": {"key_id": "k1"},
                        "_meta": {CONFIRMATION_TOKEN_META_KEY: token},
                    },
                    context=mallory,
                )
            assert wrong_owner_exc.value.error.code == CONFIRMATION_REQUIRED
            assert executed == []

            with pytest.raises(JSONRPCException) as changed_args_exc:
                await core.handle_tool_call(
                    {
                        "name": "rotate_key",
                        "arguments": {"key_id": "k2"},
                        "_meta": {CONFIRMATION_TOKEN_META_KEY: token},
                    },
                    context=alice,
                )
            assert changed_args_exc.value.error.code == CONFIRMATION_REQUIRED
            assert executed == []

            result = await core.handle_tool_call(
                {
                    "name": "rotate_key",
                    "arguments": {"key_id": "k1"},
                    "_meta": {CONFIRMATION_TOKEN_META_KEY: token},
                },
                context=alice,
            )
            assert result["content"][0]["text"] == "rotated:k1"
            assert executed == [{"key_id": "k1"}]

            with pytest.raises(JSONRPCException) as replay_exc:
                await core.handle_tool_call(
                    {
                        "name": "rotate_key",
                        "arguments": {"key_id": "k1"},
                        "_meta": {CONFIRMATION_TOKEN_META_KEY: token},
                    },
                    context=alice,
                )
            assert replay_exc.value.error.code == CONFIRMATION_REQUIRED
            assert replay_exc.value.error.data["confirmationToken"] != token
            assert executed == [{"key_id": "k1"}]
        else:
            bound_tool = build_tools(_ConfirmedToolProvider(executed), confirmation_gate=gate_a)["rotate_key"]

            with pytest.raises(PermissionDeniedError) as first_perm:
                await bound_tool.invoke({"key_id": "k1"}, context=alice)
            token = str(first_perm.value).split("ticket=", 1)[1].rstrip(")")
            assert executed == []

            assert await gate_b.approve(token, owner_id=mallory.identity.owner_key()) is False
            assert await gate_b.approve(token, owner_id=None) is False
            assert await gate_b.approve(token, owner_id=alice.identity.owner_key()) is True

            with pytest.raises(PermissionDeniedError):
                await bound_tool.invoke({"key_id": "k1", "confirmation_token": token}, context=mallory)
            assert executed == []

            with pytest.raises(PermissionDeniedError):
                await bound_tool.invoke({"key_id": "k2", "confirmation_token": token}, context=alice)
            assert executed == []

            output = await bound_tool.invoke({"key_id": "k1", "confirmation_token": token}, context=alice)
            assert output == "rotated:k1"
            assert executed == [{"key_id": "k1"}]

            with pytest.raises(PermissionDeniedError):
                await bound_tool.invoke({"key_id": "k1", "confirmation_token": token}, context=alice)
            assert executed == [{"key_id": "k1"}]

        assert store_thread_ids
        assert all(tid != loop_thread_id for tid in store_thread_ids)
    finally:
        store_a.close()
        store_b.close()
        shared_cache.close()
