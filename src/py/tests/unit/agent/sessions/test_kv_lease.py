"""Unit tests for KVSessionStore distributed writes backed by claim_revision on AsyncCacheStore."""

import asyncio
import inspect
from typing import Any

import pytest

from tests._support.http import YieldingCacheStore
from vertebra.agent.agents import AgentMessage
from vertebra.agent.sessions.kv import KVSessionStore
from vertebra.agent.sessions.protocol import SessionRevisionConflictError
from vertebra.cache import AsyncCacheStore
from vertebra.utils.concurrency import TaskGroup


async def test_kv_session_store_distributed_async_cache_store_save_load_state_and_rewind() -> None:
    """KVSessionStore supports distributed=True on AsyncCacheStore using claim_revision leases."""
    cache = AsyncCacheStore("memory://")
    try:
        store = KVSessionStore(cache, distributed=True, ttl_seconds=60)
        await store.save("alice", "s1", [AgentMessage(role="user", content="hello")], expected_revision=0)
        assert await store.get_revision("alice", "s1") == 1

        loaded = await store.load("alice", "s1")
        assert loaded is not None
        assert [m.content for m in loaded] == ["hello"]

        await store.save_state("alice", "s1", {"app:mode": "fast", "user:theme": "dark", "step": 1, "temp:skip": True})
        assert await store.load_state("alice", "s1") == {"app:mode": "fast", "user:theme": "dark", "step": 1}

        await store.save(
            "alice",
            "s1",
            [AgentMessage(role="user", content="hello"), AgentMessage(role="assistant", content="hi")],
            expected_revision=1,
        )
        assert await store.get_revision("alice", "s1") == 2

        with pytest.raises(SessionRevisionConflictError):
            await store.save("alice", "s1", [AgentMessage(role="user", content="stale")], expected_revision=1)

        rewound = await store.rewind("s1", 1, owner_id="alice")
        assert [m.content for m in rewound] == ["hello"]
        assert await store.get_revision("alice", "s1") == 3
    finally:
        await cache.aclose()


async def test_kv_session_store_distributed_race_elects_single_winner() -> None:
    """Two distributed KVSessionStore instances racing the same expected_revision produce one winner and one conflict."""
    shared = YieldingCacheStore("memory://", key_prefix="kv-race:")
    store_a = KVSessionStore(shared, distributed=True, ttl_seconds=60)
    store_b = KVSessionStore(shared, distributed=True, ttl_seconds=60)
    try:
        ready = asyncio.Event()
        waiting = 0
        outcomes: list[str] = []

        async def _race(store: KVSessionStore, text: str) -> None:
            nonlocal waiting
            waiting += 1
            if waiting == 2:
                ready.set()
            await ready.wait()
            try:
                await store.save("alice", "raced", [AgentMessage(role="user", content=text)], expected_revision=0)
            except SessionRevisionConflictError:
                outcomes.append("conflict")
            else:
                outcomes.append("ok")

        async with TaskGroup() as group:
            group.start_soon(_race, store_a, "from-a")
            group.start_soon(_race, store_b, "from-b")

        assert sorted(outcomes) == ["conflict", "ok"]
        assert await store_a.get_revision("alice", "raced") == 1
    finally:
        await shared.aclose()


async def test_kv_session_store_distributed_concurrent_save_and_save_state_do_not_clobber() -> None:
    """Concurrent save() and save_state() share one claim_revision namespace and preserve both updates."""
    shared = YieldingCacheStore("memory://", key_prefix="kv-shared-lease:")
    store_a = KVSessionStore(shared, distributed=True, ttl_seconds=60)
    store_b = KVSessionStore(shared, distributed=True, ttl_seconds=60)
    try:
        await store_a.save("alice", "s1", [AgentMessage(role="user", content="m1")], expected_revision=0)

        ready = asyncio.Event()
        waiting = 0

        async def _save_messages() -> None:
            nonlocal waiting
            waiting += 1
            if waiting == 2:
                ready.set()
            await ready.wait()
            await store_a.save(
                "alice",
                "s1",
                [AgentMessage(role="user", content="m1"), AgentMessage(role="assistant", content="m2")],
                expected_revision=1,
            )

        async def _save_state() -> None:
            nonlocal waiting
            waiting += 1
            if waiting == 2:
                ready.set()
            await ready.wait()
            await store_b.save_state("alice", "s1", {"step": 42, "cursor": "abc"})

        async with TaskGroup() as group:
            group.start_soon(_save_messages)
            group.start_soon(_save_state)

        loaded = await store_a.load("alice", "s1")
        assert loaded is not None
        assert [m.content for m in loaded] == ["m1", "m2"]
        assert await store_a.get_revision("alice", "s1") == 2
        assert await store_a.load_state("alice", "s1") == {"step": 42, "cursor": "abc"}
    finally:
        await shared.aclose()


class _LeaseStoreWithExpiresIn:
    """Store implementing AsyncLeaseStore.add while accepting expires_in on set()."""

    def __init__(self) -> None:
        self._data: dict[str, bytes] = {}
        self.set_calls: list[tuple[str, int | None]] = []

    async def get(self, key: str) -> bytes | None:
        return self._data.get(key)

    async def set(self, key: str, value: bytes, expires_in: int | None = None) -> None:
        self.set_calls.append((key, expires_in))
        self._data[key] = value

    async def add(self, key: str, value: bytes, *, ttl: float | None = None) -> bool:
        if key in self._data:
            return False
        self._data[key] = value
        return True

    async def delete(self, key: str) -> None:
        self._data.pop(key, None)


class _NonLeaseStoreWithTtl:
    """Store without AsyncLeaseStore.add whose set() takes ttl."""

    def __init__(self) -> None:
        self._data: dict[str, bytes] = {}
        self.set_calls: list[tuple[str, float | None]] = []

    async def get(self, key: str) -> bytes | None:
        return self._data.get(key)

    async def set(self, key: str, value: bytes, *, ttl: float | None = None) -> None:
        self.set_calls.append((key, ttl))
        self._data[key] = value

    async def delete(self, key: str) -> None:
        self._data.pop(key, None)


class _KwargsLeaseStore:
    """Store with **kwargs on set() and AsyncLeaseStore.add."""

    def __init__(self) -> None:
        self._data: dict[str, bytes] = {}
        self.seen_kwargs: list[dict[str, Any]] = []

    async def get(self, key: str) -> bytes | None:
        return self._data.get(key)

    async def set(self, key: str, value: bytes, **kwargs: Any) -> None:
        self.seen_kwargs.append(kwargs)
        self._data[key] = value

    async def add(self, key: str, value: bytes, *, ttl: float | None = None) -> bool:
        if key in self._data:
            return False
        self._data[key] = value
        return True

    async def delete(self, key: str) -> None:
        self._data.pop(key, None)


class _KwargsPlainStore:
    """Store with **kwargs on set() and no add()."""

    def __init__(self) -> None:
        self._data: dict[str, bytes] = {}
        self.seen_kwargs: list[dict[str, Any]] = []

    async def get(self, key: str) -> bytes | None:
        return self._data.get(key)

    async def set(self, key: str, value: bytes, **kwargs: Any) -> None:
        self.seen_kwargs.append(kwargs)
        self._data[key] = value

    async def delete(self, key: str) -> None:
        self._data.pop(key, None)


@pytest.mark.parametrize(
    ("store_factory", "distributed", "expected_use_ttl"),
    [
        (_LeaseStoreWithExpiresIn, True, False),
        (_LeaseStoreWithExpiresIn, False, False),
        (_NonLeaseStoreWithTtl, False, True),
        (_KwargsLeaseStore, True, True),
        (_KwargsPlainStore, False, False),
    ],
    ids=["lease-expires-in-dist", "lease-expires-in-local", "plain-ttl", "kwargs-lease", "kwargs-plain"],
)
async def test_kv_session_store_detects_set_expiration_kwarg_from_signature(
    store_factory: type[Any],
    distributed: bool,
    expected_use_ttl: bool,
) -> None:
    """KVSessionStore inspects store.set signature to pick ttl vs expires_in instead of assuming from AsyncLeaseStore."""
    backend = store_factory()
    session_store = KVSessionStore(backend, distributed=distributed, ttl_seconds=45)
    assert session_store._use_ttl_kwarg is expected_use_ttl

    await session_store.save("alice", "sig", [AgentMessage(role="user", content="ping")])
    loaded = await session_store.load("alice", "sig")
    assert loaded is not None
    assert [m.content for m in loaded] == ["ping"]

    if hasattr(backend, "seen_kwargs"):
        expected_kw = {"ttl": 45.0} if expected_use_ttl else {"expires_in": 45}
        assert backend.seen_kwargs[0] == expected_kw
    else:
        expected_val = 45.0 if expected_use_ttl else 45
        assert backend.set_calls[0][1] == expected_val


@pytest.mark.parametrize(
    ("store_factory", "expected_use_ttl"),
    [
        (_KwargsLeaseStore, True),
        (_KwargsPlainStore, False),
    ],
    ids=["signatureless-lease", "signatureless-plain"],
)
def test_kv_session_store_falls_back_when_signature_unavailable(
    monkeypatch: pytest.MonkeyPatch,
    store_factory: type[Any],
    expected_use_ttl: bool,
) -> None:
    """When inspect.signature raises ValueError on a builtin callable, fallback uses AsyncLeaseStore."""

    def raise_value_error(_obj: Any) -> Any:
        raise ValueError("no signature")

    monkeypatch.setattr(inspect, "signature", raise_value_error)
    session_store = KVSessionStore(store_factory(), distributed=False, ttl_seconds=30)
    assert session_store._use_ttl_kwarg is expected_use_ttl


async def test_kv_session_store_distributed_concurrent_rewind_and_save_state_do_not_clobber() -> None:
    """Concurrent rewind() and save_state() coordinate on the same lease key and preserve both mutations."""
    shared = YieldingCacheStore("memory://", key_prefix="kv-rewind-race:")
    store_a = KVSessionStore(shared, distributed=True, ttl_seconds=60)
    store_b = KVSessionStore(shared, distributed=True, ttl_seconds=60)
    try:
        await store_a.save(
            "alice",
            "s2",
            [AgentMessage(role="user", content="m1"), AgentMessage(role="assistant", content="m2")],
            expected_revision=0,
        )
        ready = asyncio.Event()
        waiting = 0

        async def _rewind() -> None:
            nonlocal waiting
            waiting += 1
            if waiting == 2:
                ready.set()
            await ready.wait()
            await store_a.rewind("s2", 1, owner_id="alice")

        async def _save_state() -> None:
            nonlocal waiting
            waiting += 1
            if waiting == 2:
                ready.set()
            await ready.wait()
            await store_b.save_state("alice", "s2", {"tag": "kept"})

        async with TaskGroup() as group:
            group.start_soon(_rewind)
            group.start_soon(_save_state)

        loaded = await store_a.load("alice", "s2")
        assert loaded is not None
        assert [m.content for m in loaded] == ["m1"]
        assert await store_a.get_revision("alice", "s2") == 2
        assert await store_a.load_state("alice", "s2") == {"tag": "kept"}
    finally:
        await shared.aclose()
