"""Unit tests for APEX offline sync ETag enforcement and instance serialization (t17)."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

import pytest

from vertebra.extensions.apex.bridge import ApexOfflineMutation, ApexOfflineSyncEngine
from vertebra.extensions.apex.session import ApexSessionContext
from vertebra.framework.realtime.live import LiveState


class _FlakyOracleConn:
    __slots__ = ("action", "client_identifier", "ecid", "econtext_id", "executed", "fail_sync", "module")

    def __init__(self, *, fail_sync: bool = False) -> None:
        self.module: str | None = None
        self.action: str | None = None
        self.client_identifier: str | None = None
        self.ecid: str | None = None
        self.econtext_id: str | None = None
        self.executed: list[tuple[str, Any]] = []
        self.fail_sync = fail_sync

    async def execute(self, statement: str, parameters: dict[str, Any] | list[Any] | None = None) -> None:
        if self.fail_sync and "APEX_UTIL.SET_SESSION_STATE" in statement:
            self.fail_sync = False
            raise RuntimeError("transient persist failure")
        self.executed.append((statement, parameters))


class _FlakyOraclePool:
    __slots__ = ("conn",)

    def __init__(self, *, fail_sync: bool = False) -> None:
        self.conn = _FlakyOracleConn(fail_sync=fail_sync)

    @asynccontextmanager
    async def acquire(self) -> AsyncGenerator[_FlakyOracleConn]:
        yield self.conn


class _ItemLiveState(LiveState):
    p12_status: str = "DRAFT"


def _make_context() -> ApexSessionContext:
    return ApexSessionContext(
        app_id=105,
        page_id=12,
        session_id=500,
        app_user="SYNC_USER",
        page_items={"P12_STATUS": "DRAFT"},
    )


async def test_concurrent_sync_batches_with_same_etag_produce_single_write() -> None:
    """Two concurrent sync_batch calls with the same registered ETag serialize and produce exactly one write."""
    writes: list[str] = []
    entered = asyncio.Event()

    async def slow_row_handler(_ctx: ApexSessionContext, mutation: ApexOfflineMutation) -> bool:
        entered.set()
        await asyncio.sleep(0.02)
        writes.append(mutation.mutation_id)
        return True

    engine = ApexOfflineSyncEngine(row_handler=slow_row_handler)
    engine.register_etag("orders_ig:mut-shared", "etag-v1")
    ctx = _make_context()

    mut_a = ApexOfflineMutation(
        mutation_id="mut-shared",
        region_id="orders_ig",
        operation="row_upsert",
        hlc_timestamp=100,
        value={"qty": 2},
        etag="etag-v1",
    )
    mut_b = ApexOfflineMutation(
        mutation_id="mut-shared",
        region_id="orders_ig",
        operation="row_upsert",
        hlc_timestamp=101,
        value={"qty": 3},
        etag="etag-v1",
    )

    res_a, res_b = await asyncio.gather(
        engine.sync_batch(ctx, [mut_a]),
        engine.sync_batch(ctx, [mut_b]),
    )
    assert entered.is_set()
    assert len(writes) == 1
    applied_counts = sorted((len(res_a.applied_ids), len(res_b.applied_ids)))
    conflict_counts = sorted((len(res_a.conflict_ids), len(res_b.conflict_ids)))
    assert applied_counts == [0, 1]
    assert conflict_counts == [0, 1]


async def test_etag_contract_missing_blank_unknown_stale_and_same_batch_rotation() -> None:
    """Verify missing, blank, unknown, stale, and same-batch rotated ETag handling."""
    handled: list[str] = []

    async def row_handler(_ctx: ApexSessionContext, mutation: ApexOfflineMutation) -> bool:
        handled.append(mutation.mutation_id)
        return True

    engine = ApexOfflineSyncEngine(row_handler=row_handler)
    engine.register_etag("orders_ig:P12_STATUS", "etag-v1")
    engine.register_etag("orders_ig:row-del", "etag-del-1")
    engine.register_etag("orders_ig:dv-patch", "etag-dv-1")
    ctx = _make_context()

    mutations = [
        ApexOfflineMutation(
            mutation_id="missing-registered-etag",
            region_id="orders_ig",
            operation="set_item",
            hlc_timestamp=10,
            item_name="P12_STATUS",
            value="NO_TAG",
            etag=None,
        ),
        ApexOfflineMutation(
            mutation_id="blank-registered-etag",
            region_id="orders_ig",
            operation="set_item",
            hlc_timestamp=11,
            item_name="P12_STATUS",
            value="BLANK_TAG",
            etag="   ",
        ),
        ApexOfflineMutation(
            mutation_id="unknown-with-etag",
            region_id="orders_ig",
            operation="set_item",
            hlc_timestamp=12,
            item_name="P12_UNKNOWN",
            value="BAD",
            etag="etag-ghost",
        ),
        ApexOfflineMutation(
            mutation_id="unregistered-row-upsert",
            region_id="orders_ig",
            operation="row_upsert",
            hlc_timestamp=13,
            value={"id": 1},
        ),
        ApexOfflineMutation(
            mutation_id="ok-item-first",
            region_id="orders_ig",
            operation="set_item",
            hlc_timestamp=20,
            item_name="P12_STATUS",
            value="ACCEPTED",
            etag="etag-v1",
        ),
        ApexOfflineMutation(
            mutation_id="stale-in-same-batch",
            region_id="orders_ig",
            operation="set_item",
            hlc_timestamp=21,
            item_name="P12_STATUS",
            value="STALE_SECOND",
            etag="etag-v1",
        ),
        ApexOfflineMutation(
            mutation_id="row-del",
            region_id="orders_ig",
            operation="row_delete",
            hlc_timestamp=22,
            value={"id": 9},
            etag="etag-del-1",
        ),
        ApexOfflineMutation(
            mutation_id="dv-patch",
            region_id="orders_ig",
            operation="duality_patch",
            hlc_timestamp=23,
            value={"status": "CLOSED"},
            etag="etag-dv-1",
        ),
    ]

    result = await engine.sync_batch(ctx, mutations)
    assert result.applied_ids == ("ok-item-first", "row-del", "dv-patch")
    assert result.conflict_ids == (
        "missing-registered-etag",
        "blank-registered-etag",
        "unknown-with-etag",
        "unregistered-row-upsert",
        "stale-in-same-batch",
    )
    assert handled == ["row-del", "dv-patch"]
    assert result.updated_context.page_items["P12_STATUS"] == "ACCEPTED"


async def test_untracked_set_item_rejects_equal_timestamp_and_failed_persistence_allows_retry() -> None:
    """Untracked page items enforce strict HLC ordering and failed persistence rolls back staged state."""
    engine = ApexOfflineSyncEngine()
    watermark = engine.record_server_item_write("P12_STATUS", hlc_timestamp=500)
    ctx = _make_context()

    equal_res = await engine.sync_batch(
        ctx,
        [
            ApexOfflineMutation(
                mutation_id="mut-equal",
                region_id="orders_ig",
                operation="set_item",
                hlc_timestamp=watermark,
                item_name="P12_STATUS",
                value="REJECTED",
            )
        ],
    )
    assert equal_res.applied_ids == ()
    assert equal_res.conflict_ids == ("mut-equal",)

    pool = _FlakyOraclePool(fail_sync=True)
    live = _ItemLiveState(p12_status="DRAFT")
    mut = ApexOfflineMutation(
        mutation_id="mut-newer",
        region_id="orders_ig",
        operation="set_item",
        hlc_timestamp=watermark + 1,
        item_name="P12_STATUS",
        value="SUBMITTED",
    )

    with pytest.raises(RuntimeError, match="transient persist failure"):
        await engine.sync_batch(ctx, [mut], pool=pool, live_state=live)
    assert live.p12_status == "DRAFT"

    retried = await engine.sync_batch(ctx, [mut], pool=pool, live_state=live)
    assert retried.applied_ids == ("mut-newer",)
    assert retried.conflict_ids == ()
    assert live.p12_status == "SUBMITTED"
