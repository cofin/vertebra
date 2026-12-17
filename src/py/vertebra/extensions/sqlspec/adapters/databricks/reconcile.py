"""Databricks SQL extension schema reconciler for Litestar, Events, and ADK stores."""

from typing import Any, cast

from sqlspec.migrations.schema import DropStatement, SchemaTarget

from vertebra.extensions.sqlspec.adapters.databricks.core import (
    build_databricks_schema_target,
    qualify_databricks_table,
)
from vertebra.extensions.sqlspec.reconcile import AdapterReconcilerSpec, make_adapter_reconciler
from vertebra.utils.module_loader import import_optional

__all__ = ("down", "downgrade", "reconcile")


def _adk_targets_sync(driver: Any, config: Any, store: Any) -> list[SchemaTarget]:
    return [_qualify_schema_target(config, driver, target) for target in store.get_schema_targets_sync(driver)]


async def _adk_targets_async(driver: Any, config: Any, store: Any) -> list[SchemaTarget]:
    raw_targets = await store.get_schema_targets_async(driver)
    return [_qualify_schema_target(config, driver, target) for target in raw_targets]


def _adk_store_drops(config: Any, store: Any) -> list[DropStatement]:
    art_mod = import_optional("sqlspec.extensions.adk.artifact.store")
    if art_mod is not None and isinstance(store, (art_mod.BaseSyncADKArtifactStore, art_mod.BaseAsyncADKArtifactStore)):
        build_drop = getattr(store, "_build_drop_artifact_table_sql", None)
        if callable(build_drop):
            return [DropStatement(statement) for statement in cast("list[str]", build_drop())]
        downgrade_fn = getattr(store, "downgrade_drops", None)
        if callable(downgrade_fn):
            return list(cast("list[DropStatement]", downgrade_fn()))
        return [DropStatement(f"DROP TABLE IF EXISTS {qualify_databricks_table(config, store.artifact_table)}")]
    return list(cast("list[DropStatement]", store.downgrade_drops()))


reconcile, downgrade = make_adapter_reconciler(
    AdapterReconcilerSpec(
        label="Databricks",
        supported_adapters=frozenset({"databricks", "vertebra_databricks"}),
        litestar_module="vertebra.extensions.sqlspec.adapters.databricks.litestar",
        litestar_class="DatabricksLitestarStore",
        events_module="vertebra.extensions.sqlspec.adapters.databricks.events",
        events_class="DatabricksEventQueueStore",
        fallback_extension_name="databricks",
        adk_targets_sync=_adk_targets_sync,
        adk_targets_async=_adk_targets_async,
        adk_store_drops=_adk_store_drops,
    ),
    module_name=__name__,
)
down = downgrade


def _qualify_schema_target(config: Any, driver: Any, target: SchemaTarget) -> SchemaTarget:
    if not isinstance(target.create_statement, str):
        return target
    if target.schema is not None and "." in target.schema:
        return target
    table_ref = f"{target.schema}.{target.table_name}" if target.schema is not None else target.table_name
    qualified = qualify_databricks_table(config, table_ref)
    if "." not in qualified:
        qualified = qualify_databricks_table(driver, table_ref)
    if "." not in qualified:
        return target
    return build_databricks_schema_target(qualified, target.create_statement, dialect="databricks")
