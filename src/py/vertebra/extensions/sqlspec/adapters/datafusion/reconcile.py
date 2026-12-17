"""Apache DataFusion extension schema reconciler for Litestar, Events, and ADK stores."""

from vertebra.extensions.sqlspec.reconcile import AdapterReconcilerSpec, make_adapter_reconciler

__all__ = ("down", "downgrade", "reconcile")


reconcile, downgrade = make_adapter_reconciler(
    AdapterReconcilerSpec(
        label="DataFusion",
        supported_adapters=frozenset({"datafusion", "vertebra_datafusion"}),
        litestar_module="vertebra.extensions.sqlspec.adapters.datafusion.litestar",
        litestar_class="DataFusionLitestarStore",
        events_module="vertebra.extensions.sqlspec.adapters.datafusion.events",
        events_class="DataFusionEventQueueStore",
        fallback_extension_name="datafusion",
    ),
    module_name=__name__,
)
down = downgrade
