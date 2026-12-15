"""Native object storage, Arrow file bridge, and V4/OCI/Azure/GCS signing package for Vertebra."""

from vertebra._vertebra import (
    AsyncGcpIdTokenCache,
    AsyncGcpTokenCache,
    GcpIdTokenSnapshot,
    GcpTokenSnapshot,
    SyncGcpIdTokenCache,
    SyncGcpTokenCache,
)
from vertebra.storage._async import AsyncObjectStore
from vertebra.storage._secrets import AsyncGcsBearerSecretProvider, SyncGcsBearerSecretProvider
from vertebra.storage._sync import SyncObjectStore
from vertebra.storage.config import (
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
from vertebra.storage.files import AsyncReadableFile, AsyncWritableFile, SyncReadableFile, SyncWritableFile
from vertebra.storage.signing import SigningConfig
from vertebra.storage.streaming import ByteRange, RangeNotSatisfiableError, StreamingStorageResponse, parse_byte_range
from vertebra.typing import IntegrityError, PreconditionError

__all__ = (
    "ArtifactReference",
    "AsyncGcpIdTokenCache",
    "AsyncGcpTokenCache",
    "AsyncGcsBearerSecretProvider",
    "AsyncObjectStore",
    "AsyncReadableFile",
    "AsyncWritableFile",
    "AzureConfig",
    "ByteRange",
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
    "RangeNotSatisfiableError",
    "S3Config",
    "SigningConfig",
    "StorageConfig",
    "StreamingStorageResponse",
    "SyncGcpIdTokenCache",
    "SyncGcpTokenCache",
    "SyncGcsBearerSecretProvider",
    "SyncObjectStore",
    "SyncReadableFile",
    "SyncWritableFile",
    "parse_byte_range",
)
