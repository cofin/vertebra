"""Cloud Spanner extension schema reconciler for Litestar and Events stores."""

from vertebra.extensions.sqlspec.reconcile import AdapterReconcilerSpec, make_adapter_reconciler

__all__ = ("down", "downgrade", "reconcile")


reconcile, downgrade = make_adapter_reconciler(
    AdapterReconcilerSpec(
        label="Spanner",
        supported_adapters=frozenset({"spanner", "spangres", "vertebra_spanner"}),
        litestar_module="vertebra.extensions.sqlspec.adapters.spanner.litestar",
        litestar_class="SpannerLitestarStore",
        events_module="vertebra.extensions.sqlspec.adapters.spanner.events",
        events_class="SpannerEventQueueStore",
        fallback_extension_name="spanner",
    ),
    module_name=__name__,
)
down = downgrade
