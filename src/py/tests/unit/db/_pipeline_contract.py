"""Shared pipeline exit contract scenarios for synchronous and asynchronous database drivers."""

from __future__ import annotations

from typing import Any, Literal, assert_never

import msgspec
import pytest

__all__ = (
    "PIPELINE_EXIT_SCENARIOS",
    "PipelineExitScenario",
    "PipelineSql",
    "run_async_pipeline_exit",
    "run_sync_pipeline_exit",
)

type PipelineExitScenario = Literal[
    "auto_flush",
    "tail_flush",
    "caller_tx_rollback",
    "exception_discard",
    "caller_tx_exception",
]

PIPELINE_EXIT_SCENARIOS: tuple[PipelineExitScenario, ...] = (
    "auto_flush",
    "tail_flush",
    "caller_tx_rollback",
    "exception_discard",
    "caller_tx_exception",
)


class PipelineSql(msgspec.Struct, frozen=True):
    """Dialect-specific SQL statements for the shared pipeline exit contract.

    Attributes:
        create: DDL statement creating the ``pipeline_exit`` table, or ``""`` for wire/stub tests.
        insert: Parameterized ``INSERT`` statement accepting ``(id, label)`` positional bindings.
        select: ``SELECT id, label`` query ordered by ``id``, or ``""`` when row assertions are skipped.
    """

    create: str
    insert: str
    select: str


def run_sync_pipeline_exit(
    driver: Any,
    scenario: PipelineExitScenario,
    sql: PipelineSql,
    *,
    observer: Any | None = None,
) -> None:
    """Execute one pipeline exit contract scenario against a synchronous driver.

    Args:
        driver: Synchronous database driver exposing ``execute``, ``select``, ``begin``,
            ``commit``, ``rollback``, ``pipeline``, and ``in_transaction``.
        scenario: Scenario identifier from ``PIPELINE_EXIT_SCENARIOS``.
        sql: Dialect-specific ``PipelineSql`` statements for ``pipeline_exit``.
        observer: Optional secondary connection used to verify uncommitted isolation and
            committed visibility across sessions.
    """
    reader = driver if observer is None else observer
    if sql.create:
        driver.execute(sql.create)

    if scenario == "auto_flush":
        with driver.pipeline() as pipe:
            pipe.execute(sql.insert, (1, "auto"))
        assert driver.in_transaction is False
        if sql.select:
            assert reader.select(sql.select) == [{"id": 1, "label": "auto"}]
        return

    if scenario == "tail_flush":
        with driver.pipeline() as pipe:
            pipe.execute(sql.insert, (1, "first"))
            assert pipe.results() == [1]
            if observer is not None and sql.select:
                assert observer.select(sql.select) == []
            pipe.execute(sql.insert, (2, "tail"))
        assert driver.in_transaction is False
        if sql.select:
            assert reader.select(sql.select) == [
                {"id": 1, "label": "first"},
                {"id": 2, "label": "tail"},
            ]
        return

    if scenario == "caller_tx_rollback":
        driver.begin()
        driver.execute(sql.insert, (1, "outer"))
        with driver.pipeline() as pipe:
            pipe.execute(sql.insert, (2, "inner"))
        in_tx = driver.in_transaction
        assert in_tx is True
        if sql.select:
            assert driver.select(sql.select) == [
                {"id": 1, "label": "outer"},
                {"id": 2, "label": "inner"},
            ]
            if observer is not None:
                assert observer.select(sql.select) == []
        driver.rollback()
        in_tx = driver.in_transaction
        assert in_tx is False
        if sql.select:
            assert reader.select(sql.select) == []
        return

    if scenario == "exception_discard":
        with pytest.raises(RuntimeError, match="abort"), driver.pipeline() as pipe:
            pipe.execute(sql.insert, (1, "first"))
            assert pipe.results() == [1]
            pipe.execute(sql.insert, (2, "discarded"))
            raise RuntimeError("abort")
        assert driver.in_transaction is False
        if sql.select:
            assert reader.select(sql.select) == []
        return

    if scenario == "caller_tx_exception":
        driver.begin()
        driver.execute(sql.insert, (1, "outer_kept"))
        with pytest.raises(RuntimeError, match="abort_inner"), driver.pipeline() as pipe:
            pipe.execute(sql.insert, (2, "inner_flushed"))
            assert pipe.results() == [1]
            pipe.execute(sql.insert, (3, "inner_discarded"))
            raise RuntimeError("abort_inner")
        in_tx = driver.in_transaction
        assert in_tx is True
        driver.commit()
        in_tx = driver.in_transaction
        assert in_tx is False
        if sql.select:
            assert reader.select(sql.select) == [{"id": 1, "label": "outer_kept"}]
        return

    assert_never(scenario)


async def run_async_pipeline_exit(
    driver: Any,
    scenario: PipelineExitScenario,
    sql: PipelineSql,
    *,
    observer: Any | None = None,
) -> None:
    """Execute one pipeline exit contract scenario against an asynchronous driver.

    Args:
        driver: Asynchronous database driver exposing ``execute``, ``select``, ``begin``,
            ``commit``, ``rollback``, ``pipeline``, and ``in_transaction``.
        scenario: Scenario identifier from ``PIPELINE_EXIT_SCENARIOS``.
        sql: Dialect-specific ``PipelineSql`` statements for ``pipeline_exit``.
        observer: Optional secondary connection used to verify uncommitted isolation and
            committed visibility across sessions.
    """
    reader = driver if observer is None else observer
    if sql.create:
        await driver.execute(sql.create)

    if scenario == "auto_flush":
        async with driver.pipeline() as pipe:
            pipe.execute(sql.insert, (1, "auto"))
        assert driver.in_transaction is False
        if sql.select:
            assert await reader.select(sql.select) == [{"id": 1, "label": "auto"}]
        return

    if scenario == "tail_flush":
        async with driver.pipeline() as pipe:
            pipe.execute(sql.insert, (1, "first"))
            assert await pipe.results() == [1]
            if observer is not None and sql.select:
                assert await observer.select(sql.select) == []
            pipe.execute(sql.insert, (2, "tail"))
        assert driver.in_transaction is False
        if sql.select:
            assert await reader.select(sql.select) == [
                {"id": 1, "label": "first"},
                {"id": 2, "label": "tail"},
            ]
        return

    if scenario == "caller_tx_rollback":
        await driver.begin()
        await driver.execute(sql.insert, (1, "outer"))
        async with driver.pipeline() as pipe:
            pipe.execute(sql.insert, (2, "inner"))
        in_tx = driver.in_transaction
        assert in_tx is True
        if sql.select:
            assert await driver.select(sql.select) == [
                {"id": 1, "label": "outer"},
                {"id": 2, "label": "inner"},
            ]
            if observer is not None:
                assert await observer.select(sql.select) == []
        await driver.rollback()
        in_tx = driver.in_transaction
        assert in_tx is False
        if sql.select:
            assert await reader.select(sql.select) == []
        return

    if scenario == "exception_discard":
        with pytest.raises(RuntimeError, match="abort"):
            async with driver.pipeline() as pipe:
                pipe.execute(sql.insert, (1, "first"))
                assert await pipe.results() == [1]
                pipe.execute(sql.insert, (2, "discarded"))
                raise RuntimeError("abort")
        assert driver.in_transaction is False
        if sql.select:
            assert await reader.select(sql.select) == []
        return

    if scenario == "caller_tx_exception":
        await driver.begin()
        await driver.execute(sql.insert, (1, "outer_kept"))
        with pytest.raises(RuntimeError, match="abort_inner"):
            async with driver.pipeline() as pipe:
                pipe.execute(sql.insert, (2, "inner_flushed"))
                assert await pipe.results() == [1]
                pipe.execute(sql.insert, (3, "inner_discarded"))
                raise RuntimeError("abort_inner")
        in_tx = driver.in_transaction
        assert in_tx is True
        await driver.commit()
        in_tx = driver.in_transaction
        assert in_tx is False
        if sql.select:
            assert await reader.select(sql.select) == [{"id": 1, "label": "outer_kept"}]
        return

    assert_never(scenario)
