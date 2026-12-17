"""Apache DataFusion ADK session, event, memory, and artifact stores."""

from typing import TYPE_CHECKING, NotRequired

from sqlspec.config import ADKConfig

from vertebra.extensions.sqlspec.adapters.datafusion.adk.artifact import (
    DataFusionAsyncADKArtifactStore,
    DataFusionSyncADKArtifactStore,
)
from vertebra.extensions.sqlspec.adapters.datafusion.adk.memory import (
    DataFusionAsyncADKMemoryStore,
    DataFusionSyncADKMemoryStore,
)
from vertebra.extensions.sqlspec.adapters.datafusion.adk.session import (
    DataFusionAsyncADKStore,
    DataFusionSyncADKStore,
)
from vertebra.utils.module_loader import ensure_module

__all__ = (
    "DataFusionADKConfig",
    "DataFusionAsyncADKArtifactStore",
    "DataFusionAsyncADKMemoryStore",
    "DataFusionAsyncADKStore",
    "DataFusionSyncADKArtifactStore",
    "DataFusionSyncADKMemoryStore",
    "DataFusionSyncADKStore",
)

if not TYPE_CHECKING:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")


class DataFusionADKConfig(ADKConfig, total=False):
    """DataFusion-specific ADK extension configuration keys under `extension_config['adk']`."""

    memory_retention_days: NotRequired[int]
    """Optional retention window in days for ADK memory entries."""
