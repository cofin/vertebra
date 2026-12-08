"""Native MongoDB document driver, configuration, DocumentDB helpers, and BSON codecs."""

from __future__ import annotations

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.db.adapters.mongodb._async import AsyncMongoDBDriver
    from vertebra.db.adapters.mongodb._sync import SyncMongoDBDriver
    from vertebra.db.adapters.mongodb.config import (
        MongoDBConfig,
        is_documentdb_host,
        redact_mongodb_url,
    )
    from vertebra.db.adapters.mongodb.core import (
        bson_size,
        bson_type_name,
        decode_bson,
        encode_bson,
        is_mongodb_auth_error,
    )

__all__ = (
    "AsyncMongoDBDriver",
    "MongoDBConfig",
    "SyncMongoDBDriver",
    "bson_size",
    "bson_type_name",
    "decode_bson",
    "encode_bson",
    "is_documentdb_host",
    "is_mongodb_auth_error",
    "redact_mongodb_url",
)

__lazy_modules__ = [
    "vertebra.db.adapters.mongodb._async",
    "vertebra.db.adapters.mongodb._sync",
    "vertebra.db.adapters.mongodb.config",
    "vertebra.db.adapters.mongodb.core",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "AsyncMongoDBDriver": ("vertebra.db.adapters.mongodb._async", "AsyncMongoDBDriver"),
    "MongoDBConfig": ("vertebra.db.adapters.mongodb.config", "MongoDBConfig"),
    "SyncMongoDBDriver": ("vertebra.db.adapters.mongodb._sync", "SyncMongoDBDriver"),
    "bson_size": ("vertebra.db.adapters.mongodb.core", "bson_size"),
    "bson_type_name": ("vertebra.db.adapters.mongodb.core", "bson_type_name"),
    "decode_bson": ("vertebra.db.adapters.mongodb.core", "decode_bson"),
    "encode_bson": ("vertebra.db.adapters.mongodb.core", "encode_bson"),
    "is_documentdb_host": ("vertebra.db.adapters.mongodb.config", "is_documentdb_host"),
    "is_mongodb_auth_error": ("vertebra.db.adapters.mongodb.core", "is_mongodb_auth_error"),
    "redact_mongodb_url": ("vertebra.db.adapters.mongodb.config", "redact_mongodb_url"),
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
