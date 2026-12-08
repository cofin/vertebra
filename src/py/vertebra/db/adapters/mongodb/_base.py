"""Shared non-I/O base class for synchronous and asynchronous MongoDB drivers."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, ClassVar, Final

from vertebra._vertebra import DataError, InterfaceError
from vertebra.db.adapters.mongodb.config import MongoDBConfig
from vertebra.db.adapters.mongodb.core import bson_size, decode_bson, encode_bson
from vertebra.db.driver._common import MONGODB_DIALECT_TAG, CommonDriverMixin
from vertebra.typing import ImproperConfigurationError

if TYPE_CHECKING:
    from collections.abc import Mapping

    from vertebra.db.driver._common import DriverBroker

__all__ = ("_MongoDBDriverBase",)


class _MongoDBDriverBase(CommonDriverMixin[MongoDBConfig]):
    """Shared dialect metadata, validation, and BSON codec helpers for MongoDB drivers."""

    __slots__ = ()

    dialect: ClassVar[str] = "mongodb"
    dialect_tag: ClassVar[int] = MONGODB_DIALECT_TAG

    def __init__(
        self,
        config: MongoDBConfig | None = None,
        *,
        broker: DriverBroker | None = None,
    ) -> None:
        """Initialize shared MongoDB driver state without opening network connections."""
        super().__init__(config if config is not None else MongoDBConfig(), broker=broker)

    @property
    def closed(self) -> bool:
        """Return ``True`` when the driver has been closed."""
        return self._closed

    def encode_bson(self, document: Mapping[str, Any]) -> bytes:
        """Encode ``document`` to BSON wire bytes."""
        return encode_bson(document)

    def decode_bson(self, data: bytes) -> dict[str, Any]:
        """Decode BSON ``data`` bytes using this driver's configured decoding flags."""
        return decode_bson(
            data,
            preserve_int_types=self.config.preserve_int_types,
            preserve_binary=self.config.preserve_binary,
            uuid_representation=self.config.uuid_representation,
        )

    def bson_size(self, document: Mapping[str, Any]) -> int:
        """Compute the exact BSON wire byte length of ``document``."""
        return bson_size(document)

    def _ensure_open(self) -> None:
        """Raise ``InterfaceError`` if this driver has already been closed."""
        if self._closed:
            msg = "MongoDB driver is closed"
            raise InterfaceError(msg)

    @staticmethod
    def _validate_collection(collection: str) -> None:
        """Validate that a collection name is a non-empty string."""
        if not collection or not collection.strip():
            msg = "MongoDB collection name must be non-empty"
            raise ImproperConfigurationError(msg)

    @staticmethod
    def _validate_raw_command(command: object) -> None:
        """Validate the outer BSON document frame header and terminator of ``command``."""
        if not isinstance(command, (bytes, bytearray, memoryview)):
            msg = f"Raw MongoDB command must be bytes, got {type(command).__name__!r}"
            raise DataError(msg)
        buf = bytes(command)
        length = len(buf)
        if length < _MIN_BSON_DOC_SIZE or length > _MAX_BSON_DOC_SIZE:
            msg = f"Malformed raw BSON command length: {length} bytes"
            raise DataError(msg)
        declared = int.from_bytes(buf[:4], "little", signed=True)
        if declared != length or buf[-1] != 0:
            msg = f"Malformed raw BSON command frame (declared={declared}, actual={length})"
            raise DataError(msg)


_MIN_BSON_DOC_SIZE: Final[int] = 5
_MAX_BSON_DOC_SIZE: Final[int] = 16 * 1024 * 1024
