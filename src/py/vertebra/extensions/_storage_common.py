"""Shared object-store normalization and resolution helpers for ORM/SQLSpec storage adapters."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import quote, unquote, urlparse

from vertebra.storage import (
    AsyncObjectStore,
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
)
from vertebra.typing import ImproperConfigurationError

if TYPE_CHECKING:
    from vertebra.storage import AsyncGcpTokenCache, SigningConfig, SyncGcpTokenCache

__all__ = (
    "STORAGE_CONFIG_TYPES",
    "normalize_storage_uri",
    "resolve_object_store_pair",
)

STORAGE_CONFIG_TYPES: tuple[type[Any], ...] = (
    LocalConfig,
    S3Config,
    GCSConfig,
    AzureConfig,
    OCIConfig,
    R2Config,
    HTTPConfig,
    MemoryConfig,
)


def normalize_storage_uri(uri: str | Path) -> tuple[str, str, dict[str, str]]:
    """Normalize a local path or cloud URI into `(store_url, extracted_prefix, extracted_options)`.

    Raises:
        ImproperConfigurationError: When the URI is empty, unsupported, or missing required authority/container segments.
        ValueError: When the URI path contains parent-directory (`..`) traversal segments.
    """
    if isinstance(uri, Path):
        if ".." in uri.parts:
            msg = f"Path traversal rejected: {uri}"
            raise ValueError(msg)
        resolved = uri.expanduser().resolve()
        return resolved.as_uri(), "", {}

    cleaned = uri.strip()
    if not cleaned:
        msg = "Storage URI must not be empty"
        raise ImproperConfigurationError(msg)
    if cleaned == "memory:":
        return "memory://", "", {}
    if "://" not in cleaned:
        normalized_local = cleaned.replace("\\", "/")
        if ".." in normalized_local.split("/"):
            msg = f"Path traversal rejected: {uri}"
            raise ValueError(msg)
        resolved = Path(cleaned).expanduser().resolve()
        return resolved.as_uri(), "", {}

    parsed = urlparse(cleaned)
    scheme = parsed.scheme.lower()
    decoded_path = unquote(parsed.path)
    if ".." in decoded_path.replace("\\", "/").split("/"):
        msg = f"Path traversal rejected: {uri}"
        raise ValueError(msg)

    if scheme in {"http", "https"}:
        if not parsed.netloc:
            msg = f"Storage target URI is missing host: {uri!r}"
            raise ImproperConfigurationError(msg)
        return cleaned, "", {}

    if parsed.query or parsed.fragment:
        msg = f"Storage URI must not contain query parameters or fragments: {uri!r}"
        raise ImproperConfigurationError(msg)

    if scheme == "memory":
        store_url = f"memory://{parsed.netloc}" if parsed.netloc else "memory://"
        return store_url, decoded_path.strip("/"), {}

    if scheme in {"file", "local"}:
        if parsed.netloc and parsed.netloc.lower() != "localhost":
            msg = f"Local filesystem storage URI must not specify a remote host: {uri!r}"
            raise ImproperConfigurationError(msg)
        raw_local = decoded_path
        if not raw_local:
            msg = f"Local filesystem storage URI is missing root path: {uri!r}"
            raise ImproperConfigurationError(msg)
        if ".." in raw_local.replace("\\", "/").split("/"):
            msg = f"Path traversal rejected: {uri}"
            raise ValueError(msg)
        encoded_local = quote(raw_local, safe="/:")
        return f"file://{encoded_local}", "", {}

    if not parsed.netloc:
        msg = f"Storage target URI is missing bucket or host: {uri!r}"
        raise ImproperConfigurationError(msg)

    if parsed.password is not None:
        msg = f"Storage URI must not embed credentials in authority: {uri!r}"
        raise ImproperConfigurationError(msg)

    extracted_options: dict[str, str] = {}
    if scheme in {"s3", "s3a", "b2"}:
        canonical = "s3" if scheme == "s3a" else scheme
        return f"{canonical}://{parsed.netloc}", decoded_path.strip("/"), extracted_options

    if scheme in {"gs", "gcs"}:
        return f"gs://{parsed.netloc}", decoded_path.strip("/"), extracted_options

    if scheme in {"az", "azure", "abfs", "abfss", "wasb", "wasbs"}:
        if parsed.username:
            host = parsed.hostname or ""
            account = host.split(".", 1)[0] if host else ""
            if account:
                extracted_options["account"] = account
        canonical = {"wasb": "abfs", "wasbs": "abfss"}.get(scheme, scheme)
        return f"{canonical}://{parsed.netloc}", decoded_path.strip("/"), extracted_options

    if scheme == "adl":
        host = parsed.hostname or ""
        account = host.split(".", 1)[0] if host else ""
        if account:
            extracted_options["account"] = account
        if parsed.username:
            return f"adl://{parsed.netloc}", decoded_path.strip("/"), extracted_options
        segments = [seg for seg in decoded_path.strip("/").split("/") if seg]
        if not segments:
            msg = f"ADLS storage URI is missing container path segment: {uri!r}"
            raise ImproperConfigurationError(msg)
        container = segments[0]
        return f"adl://{parsed.netloc}/{container}", "/".join(segments[1:]), extracted_options

    if scheme == "r2":
        if parsed.username and parsed.hostname:
            extracted_options["account_id"] = parsed.hostname
        return f"r2://{parsed.netloc}", decoded_path.strip("/"), extracted_options

    if scheme == "oci":
        if parsed.username and parsed.hostname:
            extracted_options["namespace"] = parsed.hostname
        return f"oci://{parsed.netloc}", decoded_path.strip("/"), extracted_options

    msg = f"Unsupported storage URI scheme {scheme!r} in {uri!r}"
    raise ImproperConfigurationError(msg)


def resolve_object_store_pair(
    target: str | Path | SyncObjectStore | AsyncObjectStore | StorageConfig | None,
    *,
    options: dict[str, str] | None = None,
    signing: SigningConfig | None = None,
    token_cache: SyncGcpTokenCache | AsyncGcpTokenCache | None = None,
    missing_message: str = "An explicit object store, storage config, or URI is required",
    strict_uri_type: bool = False,
    already_normalized: bool = False,
) -> tuple[SyncObjectStore, AsyncObjectStore]:
    """Resolve a target store, config, Path, or URI string into paired sync and async ``ObjectStore`` instances."""
    if target is None or (isinstance(target, str) and not target.strip()):
        raise ImproperConfigurationError(missing_message)
    if isinstance(target, (SyncObjectStore, AsyncObjectStore)) and (signing is not None or token_cache is not None):
        msg = "signing and token_cache apply only when building a store from a StorageConfig or URI"
        raise ImproperConfigurationError(msg)

    if isinstance(target, SyncObjectStore):
        return target, target.to_async()
    if isinstance(target, AsyncObjectStore):
        return target.to_sync(), target
    if isinstance(target, STORAGE_CONFIG_TYPES):
        sync_store = SyncObjectStore.from_config(
            cast("StorageConfig", target), signing=signing, token_cache=token_cache
        )
        return sync_store, sync_store.to_async()
    if isinstance(target, (str, Path)):
        if already_normalized and isinstance(target, str):
            store_url = target
            extracted_options: dict[str, str] = {}
        else:
            store_url, _, extracted_options = normalize_storage_uri(target)
        merged_options = {**extracted_options, **(options or {})}
        sync_store = SyncObjectStore(
            store_url, options=merged_options or None, signing=signing, token_cache=token_cache
        )
        return sync_store, sync_store.to_async()
    if strict_uri_type:
        msg = f"Expected SyncObjectStore, AsyncObjectStore, StorageConfig, Path, or URI string, got {type(target)!r}"
        raise TypeError(msg)
    store_url, _, extracted_options = normalize_storage_uri(str(target))
    merged_options = {**extracted_options, **(options or {})}
    sync_store = SyncObjectStore(store_url, options=merged_options or None, signing=signing, token_cache=token_cache)
    return sync_store, sync_store.to_async()
