"""Unit tests for MCP session stores, cache slot index, claim leases, and session concurrency."""

import asyncio
import threading
from collections.abc import Awaitable, Callable
from typing import Any, cast

import anyio
import pytest

from tests.unit.agent._cache_doubles import CountingCacheStore, YieldingCacheStore
from tests.unit.agent.mcp._doubles import (
    _init_session,
)
from vertebra.agent.core.context import (
    AgentContext,
    CallerIdentity,
)
from vertebra.agent.mcp import (
    SESSION_CAPACITY_EXHAUSTED,
    MCPConfig,
    MCPCore,
    MCPHttpRequest,
    MCPHttpResponse,
    MCPSessionStore,
    SessionLimitExceededError,
)
from vertebra.agent.mcp._cache_index import CLAIM_LEASE_S, CacheSlotIndex, SlotPosition, claim_revision
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION
from vertebra.agent.mcp.sessions import CacheMCPSessionStore, MCPSession
from vertebra.cache import AsyncCacheStore
from vertebra.typing import VertebraError
from vertebra.utils.serializers import decode_json, encode_json_bytes


@pytest.mark.anyio
async def test_mcp_session_store_ttl_owner_isolation_and_capacity() -> None:
    """MCPSessionStore enforces deterministic TTL expiry, exact owner isolation, reverse index, and max_sessions."""
    now = [100.0]
    store = MCPSessionStore(ttl_seconds=60.0, max_sessions=2, clock=lambda: now[0])

    s1 = await store.create(
        owner_id="t1:alice",
        protocol_version="2025-11-25",
        client_capabilities={},
        client_info={"name": "c1"},
        log_level="info",
    )
    s2 = await store.create(
        owner_id=None,
        protocol_version="2025-06-18",
        client_capabilities={},
        client_info={"name": "c2"},
        log_level="warning",
    )
    assert await store.active_session_ids() == (s1.session_id, s2.session_id)

    with pytest.raises(SessionLimitExceededError):
        await store.create(
            owner_id="t1:bob",
            protocol_version="2025-11-25",
            client_capabilities={},
            client_info={},
            log_level="info",
        )

    assert await store.get(s1.session_id, None) is None
    assert await store.get(s1.session_id, "t1:bob") is None
    assert await store.get(s2.session_id, "t1:alice") is None
    assert await store.get(s1.session_id, "t1:alice") is not None

    updated = await store.update(
        s1.session_id,
        "t1:alice",
        subscriptions=frozenset({"file:///a.txt", "file:///b.txt"}),
    )
    assert updated is not None
    assert await store.subscribed_session_ids("file:///a.txt") == (s1.session_id,)
    assert await store.subscribed_session_ids("file:///b.txt") == (s1.session_id,)

    now[0] = 160.0
    assert await store.get(s1.session_id, "t1:alice") is None
    assert await store.subscribed_session_ids("file:///a.txt") == ()
    assert await store.active_session_ids() == ()

    s3 = await store.create(
        owner_id="t1:bob",
        protocol_version="2025-11-25",
        client_capabilities={},
        client_info={},
        log_level="info",
    )
    assert s3.session_id in await store.active_session_ids()

    core = MCPCore(config=MCPConfig(max_sessions=1))
    first = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            body=encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}),
        )
    )
    assert first.status == 200
    full = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            body=encode_json_bytes({"jsonrpc": "2.0", "id": 2, "method": "initialize", "params": {}}),
        )
    )
    assert full.status == 503
    assert decode_json(full.body)["error"]["code"] == SESSION_CAPACITY_EXHAUSTED


class _SlotClock:
    """Settable clock shared by a cache store and the index built on it."""

    def __init__(self, now: float = 1000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


def _slot_index(buckets: int = 16) -> tuple[CacheSlotIndex, CountingCacheStore, _SlotClock]:
    """Build an index with ten-second buckets over a counting memory store."""
    clock = _SlotClock()
    store = CountingCacheStore("memory://", key_prefix="slot-index-test:", _clock=clock)
    return CacheSlotIndex(store, "idx", horizon_s=10.0 * buckets, buckets=buckets, clock=clock), store, clock


@pytest.mark.anyio
async def test_cache_slot_index_lists_members_newest_first_across_buckets() -> None:
    """Members come back newest first, and the order holds across a bucket boundary."""
    index, _, clock = _slot_index()
    first = [await index.append(member) for member in ("a", "b", "c")]
    assert first == [SlotPosition(100, 1), SlotPosition(100, 2), SlotPosition(100, 3)]
    assert [member for _, member in await index.members()] == ["c", "b", "a"]

    clock.now += 10.0
    assert await index.append("d") == SlotPosition(101, 1)
    assert await index.members() == [
        (SlotPosition(101, 1), "d"),
        (SlotPosition(100, 3), "c"),
        (SlotPosition(100, 2), "b"),
        (SlotPosition(100, 1), "a"),
    ]
    assert await index.count() == 4


@pytest.mark.anyio
@pytest.mark.parametrize("page_size", [1, 2, 3, 7])
async def test_cache_slot_index_pages_without_gaps_or_repeats(page_size: int) -> None:
    """Paging with ``after`` and ``limit`` visits every member exactly once."""
    index, _, clock = _slot_index()
    for member in ("a", "b", "c"):
        await index.append(member)
    clock.now += 20.0
    for member in ("d", "e"):
        await index.append(member)

    seen: list[str] = []
    after: SlotPosition | None = None
    while page := await index.members(after=after, limit=page_size):
        assert len(page) <= page_size
        seen.extend(member for _, member in page)
        after = page[-1][0]
    assert seen == ["e", "d", "c", "b", "a"]


@pytest.mark.anyio
async def test_cache_slot_index_keeps_every_concurrent_append() -> None:
    """Twenty concurrent appends take twenty distinct slots and list twenty members."""
    index, _, _ = _slot_index()
    positions: list[SlotPosition] = []

    async def append(member: str) -> None:
        positions.append(await index.append(member))

    async with anyio.create_task_group() as tg:
        for number in range(20):
            tg.start_soon(append, f"member-{number}")

    assert len(set(positions)) == 20
    listed = await index.members()
    assert {position for position, _ in listed} == set(positions)
    assert {member for _, member in listed} == {f"member-{number}" for number in range(20)}
    assert await index.count() == 20


@pytest.mark.anyio
async def test_cache_slot_index_expires_past_horizon_and_counts_removals() -> None:
    """Removals lower the count, and a horizon without appends empties the index."""
    index, _, clock = _slot_index()
    positions = [await index.append(member) for member in ("a", "b", "c")]
    await index.mark_removed(positions[0])
    assert await index.count() == 2
    await index.mark_removed(positions[1])
    assert await index.count() == 1

    clock.now += 160.0 + 3 * 10.0
    assert await index.members() == []
    assert await index.count() == 0
    assert await index.append("d") == SlotPosition(119, 1)
    assert await index.count() == 1


@pytest.mark.anyio
async def test_cache_slot_index_skips_unreadable_slots() -> None:
    """A claimed slot without a member, an expired member, and a corrupt counter are skipped."""
    index, store, clock = _slot_index()
    await index.append("a")
    await store.incr("idx:100:n")
    await index.append("c")
    assert await index.members() == [(SlotPosition(100, 3), "c"), (SlotPosition(100, 1), "a")]

    await store.delete("idx:100:3")
    assert await index.members() == [(SlotPosition(100, 1), "a")]

    clock.now += 10.0
    await store.set("idx:101:n", b"not-a-number")
    assert await index.members() == [(SlotPosition(100, 1), "a")]
    assert await index.count() == 3
    with pytest.raises(ValueError, match="int"):
        await index.append("d")


@pytest.mark.anyio
@pytest.mark.parametrize("buckets", [1, 4, 16])
async def test_cache_slot_index_bounds_cache_calls(buckets: int) -> None:
    """An append issues at most three cache calls and a count reads two counters per bucket."""
    index, store, _ = _slot_index(buckets)
    await index.append("a")
    assert len(store.calls) == 3
    store.calls.clear()
    await index.append("b")
    assert len(store.calls) == 2

    store.calls.clear()
    assert await index.count() == 2
    assert len(store.calls) <= 2 * (buckets + 2)

    store.calls.clear()
    assert await index.members(limit=0) == []
    assert store.calls == []


@pytest.mark.anyio
async def test_cache_claim_revision_grants_one_concurrent_claim() -> None:
    """One of two concurrent claims on a revision wins, and the next revision is free."""
    store = AsyncCacheStore("memory://", key_prefix="slot-claim-test:")
    granted: list[bool] = []

    async def claim() -> None:
        granted.append(await claim_revision(store, "task:1", 2, ttl=60.0))

    async with anyio.create_task_group() as tg:
        tg.start_soon(claim)
        tg.start_soon(claim)

    assert sorted(granted) == [False, True]
    assert await claim_revision(store, "task:1", 3, ttl=60.0) is True


@pytest.mark.parametrize(
    ("name", "horizon_s", "buckets"),
    [
        ("", 60.0, 16),
        ("idx*", 60.0, 16),
        ("idx?", 60.0, 16),
        ("idx[0]", 60.0, 16),
        ("idx", 0.0, 16),
        ("idx", -1.0, 16),
        ("idx", 60.0, 0),
        ("idx", 60.0, 65),
    ],
)
def test_cache_slot_index_rejects_invalid_arguments(name: str, horizon_s: float, buckets: int) -> None:
    """An empty or wildcard name, a non-positive horizon, and an out-of-range bucket count are refused."""
    store = AsyncCacheStore("memory://", key_prefix="slot-args-test:")
    with pytest.raises(ValueError, match="name|horizon_s|buckets"):
        CacheSlotIndex(store, name, horizon_s=horizon_s, buckets=buckets)


_SESSION_TTL = 160.0


_SESSION_BUCKET = _SESSION_TTL / 16


type _SessionStore = MCPSessionStore | CacheMCPSessionStore


type _SessionStoreFactory = Callable[..., tuple[_SessionStore, _SlotClock]]


class _ClaimedCacheStore(YieldingCacheStore):
    """Cache store on which every conditional write finds the key already taken by another worker."""

    async def add(self, key: str, value: bytes, *, ttl: float | None = None) -> bool:
        await anyio.lowlevel.checkpoint()
        return False


def _cache_session_workers(
    count: int = 1, *, max_sessions: int = 100, cache_type: type[AsyncCacheStore] = YieldingCacheStore
) -> tuple[list[CacheMCPSessionStore], _SlotClock]:
    """Build ``count`` cache session stores that share one memory cache and its clock, as workers do."""
    clock = _SlotClock()
    cache = cache_type("memory://", key_prefix="session-store-test:", _clock=clock)
    workers = [
        CacheMCPSessionStore(cache, default_ttl=_SESSION_TTL, max_sessions=max_sessions, clock=clock)
        for _ in range(count)
    ]
    return workers, clock


@pytest.mark.anyio
async def test_cache_session_delete_releases_the_bucket_create_counted(monkeypatch: pytest.MonkeyPatch) -> None:
    """Deleting a session created as the clock crosses a bucket boundary releases the bucket it counted in.

    A release recorded in the next bucket outlives the counted place by one bucket and lets
    ``max_sessions`` be exceeded once the counted bucket leaves the window.
    """
    (store,), clock = _cache_session_workers(max_sessions=1)
    clock.now = 1009.999
    append = CacheSlotIndex.append

    async def append_then_cross_boundary(self: CacheSlotIndex, member: str, **options: Any) -> SlotPosition:
        place = await append(self, member, **options)
        clock.now = 1010.001
        return place

    monkeypatch.setattr(CacheSlotIndex, "append", append_then_cross_boundary)
    session = await store.create(owner_id="alice", protocol_version=MCP_PROTOCOL_VERSION)
    assert await store.delete(session.session_id, "alice") is not None
    monkeypatch.setattr(CacheSlotIndex, "append", append)
    clock.now = 1175.0
    await store.create(owner_id="alice", protocol_version=MCP_PROTOCOL_VERSION)
    clock.now = 1180.0
    with pytest.raises(SessionLimitExceededError):
        await store.create(owner_id="alice", protocol_version=MCP_PROTOCOL_VERSION)


@pytest.fixture(params=["memory", "cache"])
def session_stores(request: pytest.FixtureRequest) -> _SessionStoreFactory:
    """Return a factory that builds one kind of session store with a settable clock."""

    def build(max_sessions: int = 100) -> tuple[_SessionStore, _SlotClock]:
        if request.param == "cache":
            workers, cache_clock = _cache_session_workers(max_sessions=max_sessions)
            return workers[0], cache_clock
        clock = _SlotClock()
        return MCPSessionStore(ttl_seconds=_SESSION_TTL, max_sessions=max_sessions, clock=clock), clock

    return build


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("owner_id", "other_owner"),
    [("t1:alice", "t1:bob"), ("t1:alice", None), (None, "t1:alice")],
    ids=["other-principal", "anonymous-on-owned", "principal-on-anonymous"],
)
async def test_session_store_returns_a_session_to_its_owner_only(
    session_stores: _SessionStoreFactory, owner_id: str | None, other_owner: str | None
) -> None:
    """A session is readable, updatable, and deletable by the owner that created it and by nobody else."""
    store, _ = session_stores()
    created = await store.create(
        owner_id=owner_id,
        protocol_version="2025-11-25",
        client_capabilities={"roots": {"listChanged": True}},
        client_info={"name": "client"},
        log_level="warning",
    )

    assert created.revision == 0
    assert await store.get(created.session_id, owner_id) == created
    assert await store.get(created.session_id, other_owner) is None
    assert await store.get("mcp_unknown", owner_id) is None
    assert await store.update(created.session_id, other_owner, log_level="debug") is None
    assert await store.delete(created.session_id, other_owner) is None
    assert await store.active_sessions() == (created,)


@pytest.mark.anyio
async def test_session_store_expires_each_session_after_its_own_lifetime(session_stores: _SessionStoreFactory) -> None:
    """A session disappears once its lifetime passes, and a session created later stays."""
    store, clock = session_stores()
    first = await store.create(owner_id="o", protocol_version="2025-11-25")
    await store.update(first.session_id, "o", subscriptions=frozenset({"file:///a.txt"}))
    clock.now += 100.0
    second = await store.create(owner_id="o", protocol_version="2025-11-25")
    await store.update(second.session_id, "o", subscriptions=frozenset({"file:///a.txt"}))
    assert await store.active_session_ids() == (first.session_id, second.session_id)

    clock.now += _SESSION_TTL - 100.0
    assert await store.get(first.session_id, "o") is None
    assert await store.update(first.session_id, "o", log_level="debug") is None
    assert await store.delete(first.session_id, "o") is None
    assert await store.get(second.session_id, "o") is not None
    assert await store.active_session_ids() == (second.session_id,)
    assert await store.subscribed_session_ids("file:///a.txt") == (second.session_id,)
    assert await store.log_levels([first.session_id, second.session_id]) == {second.session_id: "info"}

    clock.now += 100.0
    assert await store.get(second.session_id, "o") is None
    assert await store.active_sessions() == ()
    assert await store.subscribed_session_ids("file:///a.txt") == ()


class _CountedSeconds(float):
    """Clock reading that counts the deadline comparisons made against it."""

    comparisons = 0

    def __ge__(self, other: object) -> bool:
        _CountedSeconds.comparisons += 1
        return float(self) >= cast("float", other)

    def __lt__(self, other: object) -> bool:
        _CountedSeconds.comparisons += 1
        return float(self) < cast("float", other)


@pytest.mark.anyio
@pytest.mark.parametrize("expired", [0, 5])
async def test_memory_session_store_lookup_cost_follows_expired_sessions_not_live_ones(expired: int) -> None:
    """With 10,000 sessions a lookup inspects the expired ones, the first live one, and the one it returns."""
    live = 10_000
    now = [0.0]
    store = MCPSessionStore(ttl_seconds=50_000.0, max_sessions=live, clock=lambda: _CountedSeconds(now[0]))
    sessions = []
    for position in range(live):
        now[0] = float(position)
        sessions.append(await store.create(owner_id="o", protocol_version="2025-11-25"))
    now[0] = 50_000.0 + expired - 0.5

    _CountedSeconds.comparisons = 0
    found = await store.get(sessions[-1].session_id, "o")

    assert found == sessions[-1]
    assert _CountedSeconds.comparisons <= expired + 2
    assert len(await store.active_session_ids()) == live - expired
    _CountedSeconds.comparisons = 0
    assert await store.get(sessions[live // 2].session_id, "o") == sessions[live // 2]
    assert _CountedSeconds.comparisons <= 2


@pytest.mark.anyio
async def test_memory_session_store_hides_an_expired_session_from_a_clock_that_moves_back() -> None:
    """A session past its own deadline is not returned while an older session still heads the queue."""
    now = [100.0]
    store = MCPSessionStore(ttl_seconds=60.0, clock=lambda: now[0])
    late = await store.create(owner_id="o", protocol_version="2025-11-25")
    now[0] = 50.0
    early = await store.create(owner_id="o", protocol_version="2025-11-25")

    now[0] = 111.0
    assert await store.get(early.session_id, "o") is None
    assert await store.log_levels([early.session_id, late.session_id]) == {late.session_id: "info"}
    assert await store.get(late.session_id, "o") == late


@pytest.mark.anyio
async def test_session_store_update_keeps_the_deadline_and_reports_log_levels(
    session_stores: _SessionStoreFactory,
) -> None:
    """Changing the log level leaves the expiry where it was, and log_levels returns the new level."""
    store, clock = session_stores()
    quiet = await store.create(owner_id="o", protocol_version="2025-11-25", log_level="error")
    session = await store.create(owner_id="o", protocol_version="2025-11-25")
    removed = await store.create(owner_id="o", protocol_version="2025-11-25")
    assert await store.delete(removed.session_id, "o") == removed

    clock.now += 100.0
    updated = await store.update(session.session_id, "o", log_level="debug")

    assert updated is not None
    assert (updated.log_level, updated.revision) == ("debug", 1)
    assert updated.expires_at_unix_ms == session.expires_at_unix_ms
    assert await store.get(session.session_id, "o") == updated
    assert await store.active_session_ids() == (quiet.session_id, session.session_id)
    assert await store.log_levels([session.session_id, "mcp_unknown", removed.session_id, quiet.session_id]) == {
        session.session_id: "debug",
        quiet.session_id: "error",
    }
    assert await store.log_levels([]) == {}

    clock.now += _SESSION_TTL - 101.0
    assert await store.get(session.session_id, "o") == updated
    clock.now += 1.0
    assert await store.get(session.session_id, "o") is None
    assert await store.log_levels([session.session_id, quiet.session_id]) == {}


@pytest.mark.anyio
async def test_session_store_subscription_index_follows_current_subscriptions(
    session_stores: _SessionStoreFactory,
) -> None:
    """Subscribing, unsubscribing, and subscribing again lists each subscribed session exactly once."""
    store, _ = session_stores()
    uri, other_uri = "file:///a.txt", "file:///b.txt"
    first = await store.create(owner_id="o", protocol_version="2025-11-25")
    second = await store.create(owner_id="o", protocol_version="2025-11-25")
    both = tuple(sorted((first.session_id, second.session_id)))

    await store.update(first.session_id, "o", subscriptions=frozenset({uri, other_uri}))
    await store.update(second.session_id, "o", subscriptions=frozenset({uri}))
    assert await store.subscribed_session_ids(uri) == both
    assert await store.subscribed_session_ids(other_uri) == (first.session_id,)

    await store.update(first.session_id, "o", subscriptions=frozenset({other_uri}))
    assert await store.subscribed_session_ids(uri) == (second.session_id,)

    await store.update(first.session_id, "o", subscriptions=frozenset({uri, other_uri}))
    await store.update(first.session_id, "o", log_level="debug")
    assert await store.subscribed_session_ids(uri) == both
    assert await store.subscribed_session_ids("file:///never.txt") == ()

    assert await store.delete(second.session_id, "o") is not None
    assert await store.subscribed_session_ids(uri) == (first.session_id,)
    assert await store.subscribed_session_ids(other_uri) == (first.session_id,)


@pytest.mark.anyio
@pytest.mark.parametrize("max_sessions", [0, 1, 3])
async def test_session_store_refuses_at_capacity_and_admits_after_delete(
    session_stores: _SessionStoreFactory, max_sessions: int
) -> None:
    """A full store raises SessionLimitExceededError, and deleting one session admits one more."""
    store, _ = session_stores(max_sessions)
    held = [await store.create(owner_id="o", protocol_version="2025-11-25") for _ in range(max_sessions)]

    with pytest.raises(SessionLimitExceededError, match=f"\\({max_sessions}\\) exceeded"):
        await store.create(owner_id="o", protocol_version="2025-11-25")
    assert len(await store.active_session_ids()) == max_sessions

    if held:
        assert await store.delete(held[0].session_id, "o") == held[0]
        assert await store.delete(held[0].session_id, "o") is None
        replacement = await store.create(owner_id="o", protocol_version="2025-11-25")
        assert await store.active_session_ids() == (*(s.session_id for s in held[1:]), replacement.session_id)
        with pytest.raises(SessionLimitExceededError):
            await store.create(owner_id="o", protocol_version="2025-11-25")


@pytest.mark.anyio
async def test_session_store_admits_again_once_expired_sessions_leave_the_count(
    session_stores: _SessionStoreFactory,
) -> None:
    """Expired sessions free capacity at expiry in memory and within two index buckets on a cache."""
    store, clock = session_stores(2)
    for _ in range(2):
        await store.create(owner_id="o", protocol_version="2025-11-25")
    clock.now += _SESSION_TTL - 1.0
    with pytest.raises(SessionLimitExceededError):
        await store.create(owner_id="o", protocol_version="2025-11-25")

    clock.now += 1.0
    assert await store.active_session_ids() == ()
    if isinstance(store, CacheMCPSessionStore):
        clock.now += 2 * _SESSION_BUCKET
    admitted = await store.create(owner_id="o", protocol_version="2025-11-25")
    assert await store.active_session_ids() == (admitted.session_id,)


@pytest.mark.anyio
async def test_cache_session_store_keeps_both_concurrent_updates() -> None:
    """Two updates that overlap on a shared cache both land, each on its own revision."""
    (worker_a, worker_b), _ = _cache_session_workers(2)
    session = await worker_a.create(owner_id="o", protocol_version="2025-11-25")
    results: list[MCPSession | None] = []

    async def set_level() -> None:
        results.append(await worker_a.update(session.session_id, "o", log_level="debug"))

    async def subscribe() -> None:
        results.append(await worker_b.update(session.session_id, "o", subscriptions=frozenset({"file:///a.txt"})))

    async with anyio.create_task_group() as tg:
        tg.start_soon(set_level)
        tg.start_soon(subscribe)

    stored = await worker_a.get(session.session_id, "o")
    assert stored is not None
    assert (stored.log_level, stored.subscriptions, stored.revision) == ("debug", frozenset({"file:///a.txt"}), 2)
    assert sorted(result.revision for result in results if result is not None) == [1, 2]
    assert await worker_b.subscribed_session_ids("file:///a.txt") == (session.session_id,)
    assert await worker_b.log_levels([session.session_id]) == {session.session_id: "debug"}


@pytest.mark.anyio
async def test_cache_session_store_update_gives_up_when_the_claimed_revision_is_never_written() -> None:
    """An update raises VertebraError after three attempts lose the claim on the same revision."""
    (store,), _ = _cache_session_workers(cache_type=_ClaimedCacheStore)
    session = await store.create(owner_id="o", protocol_version="2025-11-25")

    with pytest.raises(VertebraError, match="3 consecutive update attempts"):
        await store.update(session.session_id, "o", log_level="debug")
    assert await store.get(session.session_id, "o") == session
    assert await store.update(session.session_id, "o", log_level="info") == session


@pytest.mark.anyio
@pytest.mark.parametrize("creators", [2, 8])
async def test_cache_session_store_lists_every_concurrent_create(creators: int) -> None:
    """Sessions created at the same moment by separate workers are all listed afterwards."""
    workers, _ = _cache_session_workers(creators)
    created: list[str] = []

    async def create(worker: CacheMCPSessionStore) -> None:
        created.append((await worker.create(owner_id="o", protocol_version="2025-11-25")).session_id)

    async with anyio.create_task_group() as tg:
        for worker in workers:
            tg.start_soon(create, worker)

    assert len(set(created)) == creators
    assert sorted(await workers[0].active_session_ids()) == sorted(created)
    assert sorted(s.session_id for s in await workers[-1].active_sessions()) == sorted(created)


def test_memory_session_store_serves_several_threads() -> None:
    """Four threads, each on its own event loop, run 500 operations and leave consistent counts."""
    threads, kept_per_thread = 4, 125
    store = MCPSessionStore(ttl_seconds=3600.0, max_sessions=threads * kept_per_thread * 2)
    uri = "file:///shared.txt"
    failures: list[BaseException] = []
    start = threading.Barrier(threads)

    async def work(owner: str) -> None:
        for _ in range(kept_per_thread):
            kept = await store.create(owner_id=owner, protocol_version="2025-11-25")
            dropped = await store.create(owner_id=owner, protocol_version="2025-11-25")
            updated = await store.update(kept.session_id, owner, log_level="debug", subscriptions=frozenset({uri}))
            assert updated is not None
            assert await store.delete(dropped.session_id, owner) == dropped

    def run(owner: str) -> None:
        try:
            start.wait()
            asyncio.run(work(owner))
        except BaseException as exc:
            failures.append(exc)

    pool = [threading.Thread(target=run, args=(f"owner-{index}",)) for index in range(threads)]
    for thread in pool:
        thread.start()
    for thread in pool:
        thread.join()

    assert failures == []
    sessions = asyncio.run(store.active_sessions())
    assert len(sessions) == threads * kept_per_thread
    assert {s.owner_id for s in sessions} == {f"owner-{index}" for index in range(threads)}
    assert all(s.log_level == "debug" and s.revision == 1 for s in sessions)
    assert asyncio.run(store.subscribed_session_ids(uri)) == tuple(sorted(s.session_id for s in sessions))
    assert len(asyncio.run(store.log_levels([s.session_id for s in sessions]))) == len(sessions)


@pytest.mark.anyio
async def test_mcp_core_session_lifecycle_runs_on_either_session_store(session_stores: _SessionStoreFactory) -> None:
    """Initialize, a session request, logging/setLevel, and DELETE behave the same on both stores."""
    store, _ = session_stores()
    core = MCPCore(session_store=store)
    alice = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    bob = AgentContext(identity=CallerIdentity(user_id="bob", tenant_id="t1"))
    sid = await _init_session(core, context=alice)

    async def post(context: AgentContext, request_id: int, method: str, params: dict[str, Any]) -> MCPHttpResponse:
        return await core.handle(
            MCPHttpRequest(
                method="POST",
                path="/mcp",
                context=context,
                headers={"Mcp-Session-Id": sid, "MCP-Protocol-Version": "2025-11-25"},
                body=encode_json_bytes({"jsonrpc": "2.0", "id": request_id, "method": method, "params": params}),
            )
        )

    ping = await post(alice, 2, "ping", {})
    assert (ping.status, decode_json(ping.body)["result"]) == (200, {})
    assert (await post(bob, 3, "ping", {})).status == 404

    level = await post(alice, 4, "logging/setLevel", {"level": "debug"})
    assert level.status == 200
    assert await store.log_levels([sid]) == {sid: "debug"}
    assert await store.active_session_ids() == (sid,)

    wrong_owner = await core.handle(
        MCPHttpRequest(method="DELETE", path="/mcp", context=bob, headers={"Mcp-Session-Id": sid})
    )
    assert wrong_owner.status == 404
    deleted = await core.handle(
        MCPHttpRequest(method="DELETE", path="/mcp", context=alice, headers={"Mcp-Session-Id": sid})
    )
    assert deleted.status == 204
    assert await store.get(sid, "t1:alice") is None
    assert await store.active_session_ids() == ()
    assert (await post(alice, 5, "ping", {})).status == 404


class _WorkerStoppedError(Exception):
    """Raised inside a cache call to stand for a worker that stops at that point."""


class _StallingCacheStore(YieldingCacheStore):
    """Memory cache store that runs one armed action after a chosen session-record call returns."""

    _armed: tuple[str, int, Callable[[], Awaitable[None]]] | None = None

    def stall_after(self, operation: str, occurrence: int, action: Callable[[], Awaitable[None]]) -> None:
        """Run ``action`` once, after the ``occurrence``-th ``operation`` on a session record or its claim."""
        self._armed = (operation, occurrence, action)

    async def get(self, key: str) -> bytes | None:
        value = await super().get(key)
        await self._ran("get", key)
        return value

    async def set(self, key: str, value: bytes, *, ttl: float | None = None) -> None:
        await super().set(key, value, ttl=ttl)
        await self._ran("set", key)

    async def add(self, key: str, value: bytes, *, ttl: float | None = None) -> bool:
        added = await super().add(key, value, ttl=ttl)
        await self._ran("add", key)
        return added

    async def _ran(self, operation: str, key: str) -> None:
        if self._armed is None or self._armed[0] != operation or "item:" not in key:
            return
        _, occurrence, action = self._armed
        if occurrence > 1:
            self._armed = (operation, occurrence - 1, action)
            return
        self._armed = None
        await action()


def _stalling_session_workers(
    count: int, *, max_sessions: int = 100
) -> tuple[list[CacheMCPSessionStore], _StallingCacheStore, _SlotClock]:
    """Build ``count`` cache session stores over one stalling memory cache and its clock."""
    clock = _SlotClock()
    cache = _StallingCacheStore("memory://", key_prefix="session-lease-test:", _clock=clock)
    workers = [
        CacheMCPSessionStore(cache, default_ttl=_SESSION_TTL, max_sessions=max_sessions, clock=clock)
        for _ in range(count)
    ]
    return workers, cache, clock


@pytest.mark.anyio
@pytest.mark.parametrize(("ttl", "lease"), [(60.0, CLAIM_LEASE_S), (1.5, 1.5)], ids=["lease", "record-ttl"])
async def test_cache_claim_revision_is_free_again_once_the_lease_lapses(ttl: float, lease: float) -> None:
    """An unwritten claim blocks its revision for the lease or the record lifetime, whichever is shorter."""
    clock = _SlotClock()
    store = AsyncCacheStore("memory://", key_prefix="slot-lease-test:", _clock=clock)

    assert await claim_revision(store, "task:1", 2, ttl=ttl) is True
    assert await claim_revision(store, "task:1", 2, ttl=ttl) is False
    clock.now += lease - 0.25
    assert await claim_revision(store, "task:1", 2, ttl=ttl) is False
    clock.now += 0.25
    assert await claim_revision(store, "task:1", 2, ttl=ttl) is True
    assert await claim_revision(store, "task:1", 2, ttl=ttl) is False


@pytest.mark.anyio
@pytest.mark.parametrize("claimants", [2, 8])
async def test_cache_claim_revision_grants_one_live_claimant_per_lease(claimants: int) -> None:
    """Concurrent claimants on one revision yield one winner, before and after the lease lapses."""
    clock = _SlotClock()
    store = YieldingCacheStore("memory://", key_prefix="slot-lease-test:", _clock=clock)

    async def contend() -> list[bool]:
        granted: list[bool] = []

        async def claim() -> None:
            granted.append(await claim_revision(store, "task:1", 4, ttl=60.0))

        async with anyio.create_task_group() as tg:
            for _ in range(claimants):
                tg.start_soon(claim)
        return granted

    assert sorted(await contend()) == [False] * (claimants - 1) + [True]
    assert sorted(await contend()) == [False] * claimants
    clock.now += CLAIM_LEASE_S
    assert sorted(await contend()) == [False] * (claimants - 1) + [True]


@pytest.mark.anyio
async def test_cache_session_store_update_recovers_after_an_abandoned_claim_lapses() -> None:
    """A worker that stops after its claim blocks updates for the lease, and the next update then lands."""
    (stopped, survivor), cache, clock = _stalling_session_workers(2)
    session = await stopped.create(owner_id="o", protocol_version="2025-11-25")

    async def stop() -> None:
        raise _WorkerStoppedError

    cache.stall_after("add", 1, stop)
    with pytest.raises(_WorkerStoppedError):
        await stopped.update(session.session_id, "o", log_level="debug")

    with pytest.raises(VertebraError, match="3 consecutive update attempts"):
        await survivor.update(session.session_id, "o", log_level="error")
    clock.now += CLAIM_LEASE_S - 0.25
    with pytest.raises(VertebraError, match="3 consecutive update attempts"):
        await survivor.update(session.session_id, "o", log_level="error")
    assert await survivor.get(session.session_id, "o") == session

    clock.now += 0.25
    updated = await survivor.update(session.session_id, "o", log_level="error")
    assert updated is not None
    assert (updated.log_level, updated.revision) == ("error", 1)
    assert await stopped.get(session.session_id, "o") == updated


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("operation", "occurrence", "competing_updates", "revision"),
    [("add", 1, 2, 3), ("get", 2, 2, 3), ("get", 2, 1, 2), ("set", 1, 0, 1)],
    ids=["stalled-after-claim", "stalled-before-write", "stalled-before-write-one-behind", "write-returned-late"],
)
async def test_cache_session_store_update_with_a_lapsed_lease_keeps_newer_revisions(
    operation: str, occurrence: int, competing_updates: int, revision: int
) -> None:
    """A writer that outlives its lease stores nothing over the revisions written meanwhile."""
    (slow, fast), cache, clock = _stalling_session_workers(2)
    session = await slow.create(owner_id="o", protocol_version="2025-11-25")
    uris = ["file:///a.txt", "file:///b.txt"][:competing_updates]

    async def outlive_the_lease() -> None:
        clock.now += CLAIM_LEASE_S
        for number in range(competing_updates):
            competing = await fast.update(session.session_id, "o", subscriptions=frozenset(uris[: number + 1]))
            assert competing is not None
            assert competing.revision == number + 1

    cache.stall_after(operation, occurrence, outlive_the_lease)
    result = await slow.update(session.session_id, "o", log_level="debug")

    stored = await fast.get(session.session_id, "o")
    assert result is not None
    assert result == stored
    assert (result.log_level, result.subscriptions, result.revision) == ("debug", frozenset(uris), revision)
    for uri in uris:
        assert await slow.subscribed_session_ids(uri) == (session.session_id,)


@pytest.mark.anyio
async def test_cache_session_store_update_indexes_a_subscription_whose_write_returned_late() -> None:
    """A subscription stored by a write that returns after the lease is still listed for its URI."""
    (store,), cache, clock = _stalling_session_workers(1)
    session = await store.create(owner_id="o", protocol_version="2025-11-25")

    async def outlive_the_lease() -> None:
        clock.now += CLAIM_LEASE_S

    cache.stall_after("set", 1, outlive_the_lease)
    result = await store.update(session.session_id, "o", subscriptions=frozenset({"file:///a.txt"}))

    assert result is not None
    assert (result.subscriptions, result.revision) == (frozenset({"file:///a.txt"}), 1)
    assert await store.subscribed_session_ids("file:///a.txt") == (session.session_id,)


@pytest.mark.anyio
@pytest.mark.parametrize(("racers", "free"), [(2, 1), (4, 1), (4, 2), (8, 3)])
async def test_cache_session_store_never_admits_past_capacity_when_creates_race(racers: int, free: int) -> None:
    """Workers racing for the last places admit no more than are free, and refused places are given back."""
    max_sessions = 4
    workers, _ = _cache_session_workers(racers, max_sessions=max_sessions)
    for _ in range(max_sessions - free):
        await workers[0].create(owner_id="o", protocol_version="2025-11-25")
    admitted: list[str] = []
    refused: list[SessionLimitExceededError] = []

    async def create(worker: CacheMCPSessionStore) -> None:
        try:
            admitted.append((await worker.create(owner_id="o", protocol_version="2025-11-25")).session_id)
        except SessionLimitExceededError as exc:
            refused.append(exc)

    async with anyio.create_task_group() as tg:
        for worker in workers:
            tg.start_soon(create, worker)

    assert len(admitted) <= free
    assert len(admitted) + len(refused) == racers
    assert len(await workers[0].active_session_ids()) == max_sessions - free + len(admitted)

    for _ in range(free - len(admitted)):
        await workers[-1].create(owner_id="o", protocol_version="2025-11-25")
    assert len(await workers[0].active_session_ids()) == max_sessions
    with pytest.raises(SessionLimitExceededError):
        await workers[0].create(owner_id="o", protocol_version="2025-11-25")


@pytest.mark.anyio
@pytest.mark.parametrize("delete_delay", range(14))
async def test_cache_session_store_delete_racing_update_removes_once_and_stays_deleted(delete_delay: int) -> None:
    """An update interleaved with a delete never restores the session or frees two capacity places."""
    (worker_a, worker_b), _ = _cache_session_workers(2, max_sessions=2)
    victim = await worker_a.create(owner_id="o", protocol_version="2025-11-25")
    await worker_a.create(owner_id="o", protocol_version="2025-11-25")
    deleted: list[MCPSession | None] = []

    async def update() -> None:
        await worker_a.update(victim.session_id, "o", subscriptions=frozenset({"file:///a.txt"}))

    async def delete() -> None:
        for _ in range(delete_delay):
            await anyio.lowlevel.checkpoint()
        deleted.append(await worker_b.delete(victim.session_id, "o"))

    async with anyio.create_task_group() as tg:
        tg.start_soon(update)
        tg.start_soon(delete)

    assert deleted[0] is not None
    assert await worker_a.get(victim.session_id, "o") is None
    assert await worker_b.subscribed_session_ids("file:///a.txt") == ()
    for _ in range(3):
        assert await worker_a.update(victim.session_id, "o", log_level="debug") is None
        assert await worker_b.delete(victim.session_id, "o") is None
    assert await worker_a.get(victim.session_id, "o") is None
    await worker_b.create(owner_id="o", protocol_version="2025-11-25")
    with pytest.raises(SessionLimitExceededError):
        await worker_a.create(owner_id="o", protocol_version="2025-11-25")


@pytest.mark.anyio
async def test_mcp_session_store_uses_urlsafe_32_byte_tokens() -> None:
    """MCPSessionStore mints session IDs with the mcp_ prefix and >= 43 token_urlsafe(32) characters."""
    store = MCPSessionStore()
    session = await store.create(owner_id="alice", protocol_version="2025-11-25")
    assert session.session_id.startswith("mcp_")
    assert len(session.session_id.removeprefix("mcp_")) >= 43
