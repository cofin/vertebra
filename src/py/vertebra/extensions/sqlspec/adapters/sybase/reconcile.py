"""SAP ASE / Sybase extension schema reconciler for Litestar, Events, and ADK stores."""

from vertebra.extensions.sqlspec.reconcile import AdapterReconcilerSpec, make_adapter_reconciler

__all__ = ("down", "downgrade", "reconcile")


reconcile, downgrade = make_adapter_reconciler(
    AdapterReconcilerSpec(
        label="Sybase",
        supported_adapters=frozenset({"sybase", "vertebra_sybase"}),
        litestar_module="vertebra.extensions.sqlspec.adapters.sybase.litestar",
        litestar_class="SybaseLitestarStore",
        events_module="vertebra.extensions.sqlspec.adapters.sybase.events",
        events_class="SybaseEventQueueStore",
        fallback_extension_name="sybase",
    ),
    module_name=__name__,
)
down = downgrade
