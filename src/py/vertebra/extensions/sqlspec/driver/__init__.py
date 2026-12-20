"""Template-method SQLSpec dispatch bases and shared configuration wrappers over Vertebra drivers."""

from vertebra.extensions.sqlspec.driver._helpers import (
    callable_accepts_param,
    map_native_database_exception,
)
from vertebra.extensions.sqlspec.driver.base import (
    BaseAsyncDriver,
    BaseSyncDriver,
)
from vertebra.extensions.sqlspec.driver.base import (
    _arrow_cursor_to_pyarrow as _arrow_cursor_to_pyarrow,
)
from vertebra.extensions.sqlspec.driver.base import (
    _DeferredAsyncExceptionHandler as _DeferredAsyncExceptionHandler,
)
from vertebra.extensions.sqlspec.driver.base import (
    _DeferredSyncExceptionHandler as _DeferredSyncExceptionHandler,
)
from vertebra.extensions.sqlspec.driver.base import (
    _DriverAsyncRowSource as _DriverAsyncRowSource,
)
from vertebra.extensions.sqlspec.driver.base import (
    _DriverSyncRowSource as _DriverSyncRowSource,
)
from vertebra.extensions.sqlspec.driver.config import (
    AsyncAdapterConfig,
    LazyStoreAttr,
    SyncAdapterConfig,
)
from vertebra.extensions.sqlspec.driver.config import (
    _AdapterLifecycleMixin as _AdapterLifecycleMixin,
)
from vertebra.extensions.sqlspec.driver.config import (
    _build_companion_index as _build_companion_index,
)
from vertebra.extensions.sqlspec.driver.config import (
    _FallbackCompanionIndex as _FallbackCompanionIndex,
)
from vertebra.extensions.sqlspec.driver.contexts import (
    InitializedConnections,
)
from vertebra.extensions.sqlspec.driver.contexts import (
    _AdapterAsyncConnectionContext as _AdapterAsyncConnectionContext,
)
from vertebra.extensions.sqlspec.driver.contexts import (
    _AdapterAsyncSessionContext as _AdapterAsyncSessionContext,
)
from vertebra.extensions.sqlspec.driver.contexts import (
    _AdapterSyncConnectionContext as _AdapterSyncConnectionContext,
)
from vertebra.extensions.sqlspec.driver.contexts import (
    _AdapterSyncSessionContext as _AdapterSyncSessionContext,
)
from vertebra.extensions.sqlspec.driver.contexts import (
    _DriverAsyncCursorContext as _DriverAsyncCursorContext,
)
from vertebra.extensions.sqlspec.driver.contexts import (
    _DriverSyncCursorContext as _DriverSyncCursorContext,
)
from vertebra.extensions.sqlspec.driver.contexts import (
    _is_unopened_native_driver as _is_unopened_native_driver,
)
from vertebra.extensions.sqlspec.driver.contexts import (
    _record_exit_exception as _record_exit_exception,
)
from vertebra.extensions.sqlspec.driver.contexts import (
    _reset_connection_async as _reset_connection_async,
)
from vertebra.extensions.sqlspec.driver.contexts import (
    _reset_connection_sync as _reset_connection_sync,
)
from vertebra.extensions.sqlspec.driver.contexts import (
    _rollback_connection_async as _rollback_connection_async,
)
from vertebra.extensions.sqlspec.driver.contexts import (
    _rollback_connection_sync as _rollback_connection_sync,
)
from vertebra.extensions.sqlspec.statement import build_cached_statement_config, native_statement_config

__all__ = (
    "AsyncAdapterConfig",
    "BaseAsyncDriver",
    "BaseSyncDriver",
    "InitializedConnections",
    "LazyStoreAttr",
    "SyncAdapterConfig",
    "build_cached_statement_config",
    "callable_accepts_param",
    "map_native_database_exception",
    "native_statement_config",
)
