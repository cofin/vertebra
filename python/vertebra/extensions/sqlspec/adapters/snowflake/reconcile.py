"""Snowflake SQL extension schema reconciler for Litestar and Events stores."""

from vertebra.extensions.sqlspec.reconcile import AdapterReconcilerSpec, make_adapter_reconciler

__all__ = ("downgrade", "reconcile")


reconcile, downgrade = make_adapter_reconciler(
    AdapterReconcilerSpec(
        label="Snowflake",
        supported_adapters=frozenset({"snowflake", "vertebra_snowflake"}),
        litestar_module="vertebra.extensions.sqlspec.adapters.snowflake.litestar",
        litestar_class="SnowflakeLitestarStore",
        events_module="vertebra.extensions.sqlspec.adapters.snowflake.events",
        events_class="SnowflakeEventQueueStore",
        fallback_extension_name="snowflake",
    ),
    module_name=__name__,
)
