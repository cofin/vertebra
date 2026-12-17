"""IBM Db2 LUW extension schema reconciler for Litestar, Events, and ADK stores."""

from vertebra.extensions.sqlspec.reconcile import AdapterReconcilerSpec, make_adapter_reconciler

__all__ = ("down", "downgrade", "reconcile")


reconcile, downgrade = make_adapter_reconciler(
    AdapterReconcilerSpec(
        label="DB2",
        supported_adapters=frozenset({"db2", "pydrda", "vertebra_db2"}),
        litestar_module="vertebra.extensions.sqlspec.adapters.db2.litestar",
        litestar_class="DB2LitestarStore",
        events_module="vertebra.extensions.sqlspec.adapters.db2.events",
        events_class="DB2EventQueueStore",
        fallback_extension_name="db2",
    ),
    module_name=__name__,
)
down = downgrade
