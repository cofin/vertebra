"""Databricks SQL extension schema reconciler for Litestar and Events stores."""

from vertebra.extensions.sqlspec.reconcile import AdapterReconcilerSpec, make_adapter_reconciler

__all__ = ("down", "downgrade", "reconcile")


reconcile, downgrade = make_adapter_reconciler(
    AdapterReconcilerSpec(
        label="Databricks",
        supported_adapters=frozenset({"databricks", "vertebra_databricks"}),
        litestar_module="vertebra.extensions.sqlspec.adapters.databricks.litestar",
        litestar_class="DatabricksLitestarStore",
        events_module="vertebra.extensions.sqlspec.adapters.databricks.events",
        events_class="DatabricksEventQueueStore",
        fallback_extension_name="databricks",
    ),
    module_name=__name__,
)
down = downgrade
