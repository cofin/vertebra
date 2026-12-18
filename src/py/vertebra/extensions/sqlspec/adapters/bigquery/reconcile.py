"""BigQuery extension schema reconciler for Litestar and Events stores."""

from vertebra.extensions.sqlspec.reconcile import AdapterReconcilerSpec, make_adapter_reconciler

__all__ = ("down", "downgrade", "reconcile")


reconcile, downgrade = make_adapter_reconciler(
    AdapterReconcilerSpec(
        label="BigQuery",
        supported_adapters=frozenset({"bigquery", "vertebra_bigquery"}),
        litestar_module="vertebra.extensions.sqlspec.adapters.bigquery.litestar",
        litestar_class="BigQueryLitestarStore",
        events_module="vertebra.extensions.sqlspec.adapters.bigquery.events",
        events_class="BigQueryEventQueueStore",
        fallback_extension_name="bigquery",
    ),
    module_name=__name__,
)
down = downgrade
