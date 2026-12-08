"""Unit tests for Google Cloud Spanner mutations, chunking, batch DML encoding, and batch writes."""

from __future__ import annotations

import gc
import inspect
import weakref
from typing import Any, cast

import pytest

from tests.unit.db.adapters.spanner._doubles import FakeAsyncSpannerClient, FakeSpannerClient
from vertebra.db.adapters.spanner import (
    AsyncSpannerDriver,
    Mutation,
    MutationGroup,
    SpannerConfig,
    SpannerCore,
    SyncSpannerDriver,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json


@pytest.mark.anyio
async def test_spanner_batch_write_rejects_max_commit_delay_ms() -> None:
    """Sync and async Spanner driver batch_write methods no longer accept max_commit_delay_ms."""
    sync_driver = SyncSpannerDriver(SpannerConfig(), client=FakeSpannerClient())
    async_driver = AsyncSpannerDriver(SpannerConfig(), client=FakeAsyncSpannerClient(FakeSpannerClient()))
    try:
        assert "max_commit_delay_ms" not in inspect.signature(sync_driver.batch_write).parameters
        assert "max_commit_delay_ms" not in inspect.signature(async_driver.batch_write).parameters
        with pytest.raises(TypeError, match="max_commit_delay_ms"):
            cast("Any", sync_driver).batch_write([], max_commit_delay_ms=10)
        with pytest.raises(TypeError, match="max_commit_delay_ms"):
            await cast("Any", async_driver).batch_write([], max_commit_delay_ms=10)
    finally:
        sync_driver.close()
        await async_driver.close()


@pytest.mark.parametrize(
    ("raw_item", "expected_op", "expected_table", "expected_cols", "expected_vals", "expected_keys"),
    [
        (
            {"op": "insert", "table": "users", "columns": ["id", "name"], "values": [(1, "alice")]},
            "insert",
            "users",
            ("id", "name"),
            ((1, "alice"),),
            (),
        ),
        (
            {"op": "update", "table": "users", "columns": ["id", "name"], "values": [(1, "alice")]},
            "update",
            "users",
            ("id", "name"),
            ((1, "alice"),),
            (),
        ),
        (
            {"op": "insert_or_update", "table": "users", "columns": ["id", "name"], "values": [(2, "bob")]},
            "insert_or_update",
            "users",
            ("id", "name"),
            ((2, "bob"),),
            (),
        ),
        (
            {"op": "replace", "table": "users", "columns": ["id", "name"], "values": [(1, "alice")]},
            "replace",
            "users",
            ("id", "name"),
            ((1, "alice"),),
            (),
        ),
        (
            {"op": "delete", "table": "users", "keys": [(1,)]},
            "delete",
            "users",
            (),
            (),
            ((1,),),
        ),
    ],
)
def test_spanner_mutation_coerce(
    raw_item: dict[str, Any],
    expected_op: str,
    expected_table: str,
    expected_cols: tuple[str, ...],
    expected_vals: tuple[tuple[Any, ...], ...],
    expected_keys: tuple[tuple[Any, ...], ...],
) -> None:
    """Verify Mutation.coerce normalizes dictionary payloads into typed Mutation structs."""
    mut = Mutation.coerce(raw_item)
    assert mut.op == expected_op
    assert mut.table == expected_table
    assert mut.columns == expected_cols
    assert mut.values == expected_vals
    assert mut.keys == expected_keys
    group = MutationGroup.coerce([raw_item, mut])
    assert len(group.mutations) == 2
    assert group.mutations[1] == mut
    assert group.to_dict()["mutations"][0]["op"] == expected_op
    with pytest.raises((ValueError, ImproperConfigurationError)):
        Mutation.coerce({"op": "invalid_op", "table": "users"})


@pytest.mark.parametrize(
    ("cell_counts", "max_cells", "expected_batch_lengths"),
    [
        ([10, 20, 30], 100, [3]),
        ([50, 60, 40], 70, [1, 1, 1]),
        ([30, 40, 50], 70, [2, 1]),
    ],
)
def test_spanner_mutation_chunk_by_cell_limit(
    cell_counts: list[int],
    max_cells: int,
    expected_batch_lengths: list[int],
) -> None:
    """Verify Mutation.chunk_by_cell_limit partitions batches against max_cells boundaries."""
    mutations = [Mutation.insert("users", [f"col_{i}" for i in range(count)], [[1] * count]) for count in cell_counts]
    chunks = Mutation.chunk_by_cell_limit(mutations, max_cells=max_cells)
    assert [len(batch) for batch in chunks] == expected_batch_lengths


def test_spanner_mutation_gc_collects_cyclic_payloads() -> None:
    """Verify Mutation and MutationGroup enable cyclic GC for nested container payloads."""

    class _CycleSentinel:
        __slots__ = ("container", "__weakref__")

        def __init__(self, container: list[Any]) -> None:
            self.container = container

    assert Mutation.__struct_config__.gc is True
    assert MutationGroup.__struct_config__.gc is True
    cyclic_list: list[Any] = []
    sentinel = _CycleSentinel(cyclic_list)
    mut = Mutation(op="insert", table="users", columns=("payload",), values=((cyclic_list, sentinel),))
    group = MutationGroup(mutations=(mut,))
    cyclic_list.append(group)
    ref = weakref.ref(sentinel)
    del mut, group, cyclic_list, sentinel
    gc.collect()
    assert ref() is None


def test_spanner_encode_batch_dml_json() -> None:
    """Verify encode_batch_dml_json serializes statements and parameters cleanly without intermediate decoding."""
    encoded = SpannerCore.encode_batch_dml_json(
        [
            ("UPDATE users SET active = @active WHERE id = @id", {"@active": True, "id": 7}),
            {"sql": "DELETE FROM temp_rows WHERE id = $1", "parameters": (9,)},
        ]
    )
    decoded = decode_json(encoded)
    assert decoded == [
        {"sql": "UPDATE users SET active = @active WHERE id = @id", "params": {"active": True, "id": 7}},
        {"sql": "DELETE FROM temp_rows WHERE id = $1", "params": {"p1": 9}},
    ]
