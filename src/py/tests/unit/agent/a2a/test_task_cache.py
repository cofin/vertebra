"""Tests for cache-backed A2A task storage, cross-worker replay, and cache URL validation."""

from typing import Any

import pytest

from tests.unit.agent.a2a._doubles import _sample_card
from vertebra.agent.a2a import (
    A2AConfig,
    A2AService,
    PushNotificationDispatcher,
    Task,
    TaskStatus,
)
from vertebra.agent.a2a.task_cache import CacheA2ATaskStore
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.sse_cache import CacheSseStreamBroker
from vertebra.cache import SyncCacheStore
from vertebra.utils.serializers import decode_json, encode_json_bytes


def test_v1_binding_requires_atomic_storage() -> None:
    """Leave cache records readable while declining an unsafe A2A 1.0 mount."""
    cache = CacheA2ATaskStore()
    service = A2AService(A2AConfig(), task_store=cache)
    try:
        with pytest.raises(ValueError, match="A2A 1.0 requires an atomic task store"):
            service.require_atomic_task_store()
    finally:
        cache.close()


@pytest.mark.parametrize("bad_url", ["ftp://example.com/cache", "not-a-url"])
def test_a2a_config_rejects_invalid_cache_urls(bad_url: str) -> None:
    """Verify A2AConfig raises ValueError for unsupported cache URL schemes."""
    with pytest.raises(ValueError, match="Unsupported cache URL scheme"):
        A2AConfig(cache_url=bad_url)


@pytest.mark.parametrize("sql_url", ["sqlite:///local.db", "postgresql://user:pass@localhost/db"])
def test_a2a_config_accepts_sql_cache_urls(sql_url: str) -> None:
    """Verify A2AConfig accepts SQL cache URL schemes supported by vertebra.cache."""
    cfg = A2AConfig(cache_url=sql_url)
    assert cfg.cache_url == sql_url


@pytest.mark.anyio
async def test_a2a_distributed_cache_stores_cross_worker_resubscribe_and_close() -> None:
    """Verify CacheA2ATaskStore, cache-backed PushNotificationDispatcher, and CacheSseStreamBroker across workers."""
    shared_sync = SyncCacheStore("memory://")
    card = _sample_card("/a2a")

    worker1 = A2AService(
        config=A2AConfig(agent_card=card, allow_insecure_webhooks=True),
        task_store=CacheA2ATaskStore(shared_sync),
        push_dispatcher=PushNotificationDispatcher(allow_insecure_webhooks=True, store=shared_sync),
        stream_broker=CacheSseStreamBroker(shared_sync),
    )
    worker2 = A2AService(
        config=A2AConfig(agent_card=card, allow_insecure_webhooks=True),
        task_store=CacheA2ATaskStore(shared_sync),
        push_dispatcher=PushNotificationDispatcher(allow_insecure_webhooks=True, store=shared_sync),
        stream_broker=CacheSseStreamBroker(shared_sync),
    )

    alice = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    bob = AgentContext(identity=CallerIdentity(user_id="bob", tenant_id="t2"))

    send_resp = await worker1.handle_payload(
        encode_json_bytes(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "message/send",
                "params": {
                    "taskId": "task-dist-001",
                    "message": {
                        "messageId": "m-dist-1",
                        "role": "user",
                        "parts": [{"kind": "text", "text": "hello cross worker"}],
                    },
                },
            }
        ),
        context=alice,
    )
    send_data = decode_json(send_resp)
    assert send_data["result"]["taskId"] == "task-dist-001"
    assert send_data["result"]["status"]["state"] == "completed"

    push_set_resp = await worker1.handle_payload(
        encode_json_bytes(
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tasks/pushNotificationConfig/set",
                "params": {
                    "taskId": "task-dist-001",
                    "config": {"url": "http://127.0.0.1:9999/webhook", "token": "test-token-placeholder"},
                },
            }
        ),
        context=alice,
    )
    assert decode_json(push_set_resp)["result"]["status"] == "configured"

    get_w2 = decode_json(
        await worker2.handle_payload(
            encode_json_bytes(
                {"jsonrpc": "2.0", "id": 3, "method": "tasks/get", "params": {"taskId": "task-dist-001"}}
            ),
            context=alice,
        )
    )
    assert get_w2["result"]["taskId"] == "task-dist-001"
    assert get_w2["result"]["status"]["state"] == "completed"

    push_get_w2 = decode_json(
        await worker2.handle_payload(
            encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tasks/pushNotificationConfig/get",
                    "params": {"taskId": "task-dist-001"},
                }
            ),
            context=alice,
        )
    )
    assert push_get_w2["result"]["url"] == "http://127.0.0.1:9999/webhook"

    tenant_reject = decode_json(
        await worker2.handle_payload(
            encode_json_bytes(
                {"jsonrpc": "2.0", "id": 5, "method": "tasks/get", "params": {"taskId": "task-dist-001"}}
            ),
            context=bob,
        )
    )
    assert tenant_reject["error"]["code"] == -32001

    replayed: list[dict[str, Any]] = [
        decode_json(frame.data)
        async for frame in worker2.stream_resubscribe(
            {"taskId": "task-dist-001", "lastEventId": "evt-1"},
            context=alice,
        )
    ]
    assert len(replayed) == 1
    assert replayed[0]["status"]["state"] == "completed"

    worker1.task_store.save(
        Task(
            task_id="task-dist-001",
            status=TaskStatus(state="working"),
            owner_id="t1:alice",
        ),
        "t1:alice",
    )
    assert worker2.task_store.get("task-dist-001", "t1:alice").status.state == "completed"

    stream_init = decode_json(
        await worker1.handle_payload(
            encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 6,
                    "method": "message/stream",
                    "params": {
                        "taskId": "task-dist-002",
                        "message": {
                            "messageId": "m-dist-2",
                            "role": "user",
                            "parts": [{"kind": "text", "text": "cancel me"}],
                        },
                    },
                }
            ),
            context=alice,
        )
    )
    assert stream_init["result"]["status"]["state"] == "working"

    cancel_w2 = decode_json(
        await worker2.handle_payload(
            encode_json_bytes(
                {"jsonrpc": "2.0", "id": 7, "method": "tasks/cancel", "params": {"taskId": "task-dist-002"}}
            ),
            context=alice,
        )
    )
    assert cancel_w2["result"]["status"]["state"] == "canceled"

    auto_a2a = A2AService(config=A2AConfig(agent_card=card, cache_url="memory://"))
    assert isinstance(auto_a2a.task_store, CacheA2ATaskStore)
    assert isinstance(auto_a2a.stream_broker, CacheSseStreamBroker)
    await auto_a2a.aclose()
    assert auto_a2a._owned_sync_cache is None

    worker1.close()
    worker2.close()
    shared_sync.close()


class _CountingCache(SyncCacheStore):
    """In-memory cache that counts writes to owner index keys."""

    def __init__(self) -> None:
        super().__init__("memory://")
        self.owner_writes = 0

    def set(self, key: str, value: Any, *args: Any, **kwargs: Any) -> Any:
        if ":owner:" in key:
            self.owner_writes += 1
        return super().set(key, value, *args, **kwargs)


def test_cache_task_store_owner_index_is_bounded_and_written_once() -> None:
    """Write the owner index once per new task and keep at most max_tasks ids in it."""
    cache = _CountingCache()
    store = CacheA2ATaskStore(store=cache, max_tasks=3)
    for index in range(5):
        task = Task(task_id=f"task-{index}", status=TaskStatus(state="working"))
        store.save(task, "alice")
        store.save(task, "alice")
    assert cache.owner_writes == 5
    assert [task.task_id for task in store.owned_tasks("alice")] == ["task-2", "task-3", "task-4"]
    assert not store.blocking_io
    store.close()
    cache.close()
