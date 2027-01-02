"""Native object storage, Arrow file bridge, and V4/OCI/Azure/GCS signing package for Vertebra."""

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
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
    from vertebra.storage.signing import OciParResult, SigningConfig
    from vertebra.storage.streaming import (
        ByteRange,
        RangeNotSatisfiableError,
        StreamingStorageResponse,
        parse_byte_range,
    )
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
    "OciParResult",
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

_NATIVE_EXPORTS = (
    "AsyncGcpIdTokenCache",
    "AsyncGcpTokenCache",
    "GcpIdTokenSnapshot",
    "GcpTokenSnapshot",
    "SyncGcpIdTokenCache",
    "SyncGcpTokenCache",
)
_CONFIG_EXPORTS = (
    "ArtifactReference",
    "AzureConfig",
    "GCSConfig",
    "HTTPConfig",
    "LocalConfig",
    "MemoryConfig",
    "ObjectMeta",
    "OCIConfig",
    "PutResult",
    "R2Config",
    "S3Config",
    "StorageConfig",
)
_FILE_EXPORTS = ("AsyncReadableFile", "AsyncWritableFile", "SyncReadableFile", "SyncWritableFile")
_STREAMING_EXPORTS = ("ByteRange", "RangeNotSatisfiableError", "StreamingStorageResponse", "parse_byte_range")

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    **{symbol: ("vertebra._vertebra", symbol) for symbol in _NATIVE_EXPORTS},
    **{symbol: ("vertebra.storage.config", symbol) for symbol in _CONFIG_EXPORTS},
    **{symbol: ("vertebra.storage.files", symbol) for symbol in _FILE_EXPORTS},
    **{symbol: ("vertebra.storage.streaming", symbol) for symbol in _STREAMING_EXPORTS},
    "AsyncGcsBearerSecretProvider": ("vertebra.storage._secrets", "AsyncGcsBearerSecretProvider"),
    "SyncGcsBearerSecretProvider": ("vertebra.storage._secrets", "SyncGcsBearerSecretProvider"),
    "AsyncObjectStore": ("vertebra.storage._async", "AsyncObjectStore"),
    "SyncObjectStore": ("vertebra.storage._sync", "SyncObjectStore"),
    "OciParResult": ("vertebra.storage.signing", "OciParResult"),
    "SigningConfig": ("vertebra.storage.signing", "SigningConfig"),
    "IntegrityError": ("vertebra.typing", "IntegrityError"),
    "PreconditionError": ("vertebra.typing", "PreconditionError"),
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _LAZY_EXPORTS)
