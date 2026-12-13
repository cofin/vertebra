"""Zero-copy Python object storage facade over vertebra._storage."""

from vertebra._vertebra import (
    AsyncGcpIdTokenCache,
    AsyncGcpTokenCache,
    GcpIdTokenSnapshot,
    GcpTokenSnapshot,
    SyncGcpIdTokenCache,
    SyncGcpTokenCache,
)
from vertebra.storage._config import (
    ArtifactReference,
    AzureConfig,
    GCSConfig,
    HTTPConfig,
    LocalConfig,
    MemoryConfig,
    ObjectMeta,
    OCIConfig,
    PutResult,
    R2Config,
    S3Config,
    StorageConfig,
)
from vertebra.storage._files import AsyncReadableFile, AsyncWritableFile, SyncReadableFile, SyncWritableFile
from vertebra.storage._store.async_store import AsyncObjectStore
from vertebra.storage._store.base import _BaseObjectStore as _BaseObjectStore
from vertebra.storage._store.sync import SyncObjectStore
from vertebra.typing import IntegrityError, PreconditionError

__all__ = (
    "ArtifactReference",
    "AsyncGcpIdTokenCache",
    "AsyncGcpTokenCache",
    "AsyncObjectStore",
    "AsyncReadableFile",
    "AsyncWritableFile",
    "AzureConfig",
    "GCSConfig",
    "GcpIdTokenSnapshot",
    "GcpTokenSnapshot",
    "HTTPConfig",
    "IntegrityError",
    "LocalConfig",
    "MemoryConfig",
    "OCIConfig",
    "ObjectMeta",
    "PreconditionError",
    "PutResult",
    "R2Config",
    "S3Config",
    "StorageConfig",
    "SyncGcpIdTokenCache",
    "SyncGcpTokenCache",
    "SyncObjectStore",
    "SyncReadableFile",
    "SyncWritableFile",
)
