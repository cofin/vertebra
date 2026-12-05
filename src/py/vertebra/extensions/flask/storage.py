"""Flask storage extension using Vertebra Rust ObjectStore for send_file and storage registry."""

from __future__ import annotations

import mimetypes
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import quote

from vertebra._vertebra import Response as NativeResponse
from vertebra.framework.storage import (
    AsyncObjectStore,
    AsyncStorageRegistry,
    AzureConfig,
    GCSConfig,
    HTTPConfig,
    LocalConfig,
    MemoryConfig,
    OCIConfig,
    R2Config,
    S3Config,
    StorageConfig,
    SyncObjectStore,
    SyncStorageRegistry,
)
from vertebra.utils.module_loader import ensure_module, import_optional

if TYPE_CHECKING:
    from flask import Flask
    from flask import Response as FlaskResponse

__all__ = (
    "AsyncObjectStore",
    "AsyncStorageRegistry",
    "AzureConfig",
    "GCSConfig",
    "HTTPConfig",
    "LocalConfig",
    "MemoryConfig",
    "OCIConfig",
    "R2Config",
    "S3Config",
    "StorageConfig",
    "SyncObjectStore",
    "SyncStorageRegistry",
    "attach_storage",
    "send_storage_file",
)


def _format_content_disposition(disposition: str, raw_name: str) -> str:
    """Format a safe ``Content-Disposition`` header stripping CR/LF/NUL and using RFC 5987 when needed."""
    cleaned = raw_name.replace("\r", "").replace("\n", "").replace("\x00", "")
    basename = cleaned.replace("\\", "/").rsplit("/", 1)[-1].strip() or "download"
    ascii_chars = [ch if 0x20 <= ord(ch) < 0x7F else "_" for ch in basename]
    ascii_name = "".join(ascii_chars)
    escaped_ascii = ascii_name.replace("\\", "\\\\").replace('"', '\\"')
    header = f'{disposition}; filename="{escaped_ascii}"'
    if basename != ascii_name or '"' in basename or "\\" in basename:
        encoded_utf8 = quote(basename, safe="")
        header = f"{header}; filename*=UTF-8''{encoded_utf8}"
    return header


def attach_storage(
    app: Flask | Any,
    stores: SyncStorageRegistry
    | AsyncStorageRegistry
    | dict[str, SyncObjectStore]
    | SyncObjectStore
    | dict[str, AsyncObjectStore]
    | AsyncObjectStore,
    *,
    attribute: str = "storage",
) -> SyncStorageRegistry | AsyncStorageRegistry:
    """Attach a ``SyncStorageRegistry`` or ``AsyncStorageRegistry`` to a Flask application and ``app.extensions``."""
    ensure_module("flask", package="flask")
    registry: SyncStorageRegistry | AsyncStorageRegistry
    if isinstance(stores, (SyncStorageRegistry, AsyncStorageRegistry)):
        registry = stores
    elif isinstance(stores, AsyncObjectStore):
        registry = AsyncStorageRegistry({"default": stores})
    elif isinstance(stores, SyncObjectStore):
        registry = SyncStorageRegistry({"default": stores})
    elif any(isinstance(v, AsyncObjectStore) for v in stores.values()):
        registry = AsyncStorageRegistry({k: v for k, v in stores.items() if isinstance(v, AsyncObjectStore)})
    else:
        registry = SyncStorageRegistry({k: v for k, v in stores.items() if isinstance(v, SyncObjectStore)})
    setattr(app, attribute, registry)
    extensions = getattr(app, "extensions", None)
    if isinstance(extensions, dict):
        extensions["vertebra_storage"] = registry
    return registry


def send_storage_file(
    store: SyncObjectStore,
    key: str,
    *,
    download_name: str | None = None,
    as_attachment: bool = False,
    content_type: str | None = None,
) -> FlaskResponse | NativeResponse:
    """Read an object from ``store`` and return a Flask ``Response`` (or Vertebra ``Response`` fallback)."""
    data = bytes(store.get(key))
    raw_type = content_type or mimetypes.guess_type(download_name or key)[0] or "application/octet-stream"
    safe_type = raw_type.replace("\r", "").replace("\n", "").replace("\x00", "")
    headers: list[tuple[str, str]] = [("Content-Type", safe_type)]
    if as_attachment or download_name:
        filename = download_name or key.rsplit("/", 1)[-1]
        disposition = "attachment" if as_attachment else "inline"
        headers.append(("Content-Disposition", _format_content_disposition(disposition, filename)))
    flask_mod = import_optional("flask")
    if flask_mod is not None and hasattr(flask_mod, "Response"):
        return cast("FlaskResponse", flask_mod.Response(data, status=200, headers=headers))
    lower_headers = [(k.lower(), v) for k, v in headers]
    return NativeResponse(status=200, body=data, headers=lower_headers)
