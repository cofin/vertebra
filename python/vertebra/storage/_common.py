"""Shared object-store configuration, credentials, signing and key handling."""

import fnmatch
import os
import re
import shutil
import stat
import tempfile
from collections.abc import Buffer, Iterable, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Literal, Self
from urllib.parse import unquote, urlparse

from vertebra._vertebra import AsyncGcpTokenCache, GoogleCloudAuthError, SyncGcpTokenCache
from vertebra.storage.config import (
    EXPLICIT_GCS_CREDENTIAL_KEYS,
    GCS_DEFAULT_SCOPES,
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
from vertebra.storage.signing import ObjectStoreSigner, derive_signing_from_config, ensure_native_module
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import import_module

if TYPE_CHECKING:
    from vertebra.storage._native import AsyncObjectStore as NativeAsyncObjectStore
    from vertebra.storage._native import ObjectMeta as NativeObjectMeta
    from vertebra.storage._native import SyncObjectStore as NativeSyncObjectStore
    from vertebra.storage.signing import SigningConfig

__all__ = ()

_SUPPORTED_SCHEMES: Final[frozenset[str]] = frozenset(
    {
        "memory",
        "file",
        "local",
        "s3",
        "s3a",
        "gs",
        "gcs",
        "az",
        "azure",
        "abfs",
        "abfss",
        "wasb",
        "wasbs",
        "adl",
        "oci",
        "http",
        "https",
        "r2",
        "b2",
    }
)
_AZURE_SCHEME_ALIASES: Final[dict[str, str]] = {"wasb": "abfs", "wasbs": "abfss"}
_GLOB_WILDCARD_RE: Final[re.Pattern[str]] = re.compile(r"[*?\[]")
_LOWERCASE_HEX_RE: Final[re.Pattern[str]] = re.compile(r"^[0-9a-f]+$")
_SHM_STAGING_DIR: Final[Path] = Path("/dev/shm")
_FILE_ATTRIBUTE_REPARSE_POINT: Final[int] = stat.FILE_ATTRIBUTE_REPARSE_POINT
_SIGNING_BACKFILL_RULES: Final[tuple[tuple[frozenset[str], str, tuple[tuple[str, str], ...], bool], ...]] = (
    (
        frozenset({"s3", "s3a", "r2", "b2"}),
        "s3",
        (
            ("region", "region"),
            ("access_key_id", "access_key_id"),
            ("secret_access_key", "secret_access_key"),
            ("session_token", "session_token"),
            ("endpoint", "endpoint"),
        ),
        True,
    ),
    (
        frozenset({"az", "azure", "abfs", "abfss", "adl"}),
        "azure",
        (
            ("account", "account"),
            ("azure_access_key", "access_key"),
            ("tenant_id", "tenant_id"),
            ("client_id", "client_id"),
            ("client_secret", "client_secret"),
            ("azure_token_endpoint", "azure_token_endpoint"),
            ("endpoint", "endpoint"),
        ),
        False,
    ),
    (
        frozenset({"gs", "gcs"}),
        "gcs",
        (
            ("access_token", "access_token"),
            ("service_account_email", "service_account_email"),
            ("target_service_account", "target_service_account"),
            ("iam_endpoint", "iam_endpoint"),
            ("endpoint", "endpoint"),
        ),
        True,
    ),
    (
        frozenset({"oci"}),
        "oci",
        (
            ("namespace", "namespace"),
            ("region", "region"),
            ("par_token", "par_token"),
            ("par_url_prefix", "par_url_prefix"),
            ("endpoint", "endpoint"),
        ),
        False,
    ),
)


class BaseObjectStore[NativeStoreT: NativeSyncObjectStore | NativeAsyncObjectStore]:
    """Base class providing fail-closed target validation, native backend binding, and URL signing helpers."""

    __slots__ = (
        "_gcp_token_cache",
        "_local_root_prefix",
        "_local_root_resolved",
        "_native",
        "_options",
        "_scheme",
        "_signer",
        "_source_config_or_uri",
        "_source_options",
        "_url",
    )

    def __init__(
        self,
        target: str | StorageConfig,
        *,
        options: dict[str, str] | None = None,
        signing: "SigningConfig | None" = None,
        token_cache: SyncGcpTokenCache | AsyncGcpTokenCache | None = None,
    ) -> None:
        raw_target: Any = target
        if raw_target is None:
            msg = "Storage target configuration or URI is required"
            raise ImproperConfigurationError(msg)
        self._source_config_or_uri = target
        self._source_options = dict(options) if options is not None else None
        create_local_dirs = True
        if isinstance(raw_target, str):
            resolved_url = raw_target
            merged_opts = dict(options or {})
        elif isinstance(
            raw_target,
            (LocalConfig, S3Config, GCSConfig, AzureConfig, OCIConfig, R2Config, HTTPConfig, MemoryConfig),
        ):
            if isinstance(raw_target, LocalConfig):
                create_local_dirs = raw_target.create_dirs
            resolved_url, cfg_opts = raw_target.to_url_and_options()
            merged_opts = dict(cfg_opts)
            if options:
                merged_opts.update(options)
            signing = signing if signing is not None else derive_signing_from_config(raw_target)
        else:
            msg = f"Unsupported storage target configuration: {type(raw_target).__name__}"
            raise ImproperConfigurationError(msg)

        cleaned_url, scheme, parsed = self._validate_url(resolved_url)
        if scheme in {"file", "local"} and "create_dirs" in merged_opts:
            create_local_dirs = self._parse_create_dirs(merged_opts.pop("create_dirs"))
        self._url = cleaned_url
        self._scheme = scheme
        self._options = merged_opts
        self._signer: ObjectStoreSigner | None = ObjectStoreSigner(self, signing) if signing is not None else None
        self._gcp_token_cache: SyncGcpTokenCache | AsyncGcpTokenCache | None = token_cache
        self._backfill_options_from_signing()
        self._local_root_resolved: str | None = None
        self._local_root_prefix: str | None = None
        if self._scheme in {"file", "local"}:
            root_path = Path(unquote(parsed.path))
            if create_local_dirs:
                root_path.mkdir(parents=True, exist_ok=True)
            elif not root_path.is_dir():
                msg = f"Local storage root {str(root_path)!r} does not exist and create_dirs is disabled"
                raise ImproperConfigurationError(msg)
            root = os.path.realpath(root_path)
            self._local_root_resolved = root
            self._local_root_prefix = root if root.endswith(os.sep) else root + os.sep
        self._native: NativeStoreT | None = None

    @property
    def url(self) -> str:
        """Return the configured store base URL."""
        return self._url

    @property
    def scheme(self) -> str:
        """Return the URL scheme for this store."""
        return self._scheme

    @property
    def options(self) -> dict[str, str]:
        """Return a copy of the configured options dictionary."""
        return dict(self._options)

    @property
    def token_cache(self) -> SyncGcpTokenCache | AsyncGcpTokenCache | None:
        """Return the active Google Cloud OAuth2 token cache bound to this store, if any."""
        return self._gcp_token_cache

    @property
    def supports_signing(self) -> bool:
        """Return True if a SigningConfig is attached to this ObjectStore."""
        return self._signer is not None

    @property
    def supports_atomic_rename(self) -> bool:
        """Return True if the active backend executes rename atomically without copy+delete fallback."""
        return bool(self._require_native().supports_atomic_rename)

    def close(self) -> None:
        """Close the object store handle and release resources."""
        self._native = None

    def verify_presigned_url(
        self,
        signed_url: str,
        *,
        method: str = "GET",
        timestamp: int | None = None,
        expires_at: int | None = None,
        verify_key_pem: str | None = None,
        object_path: str | None = None,
        delegation_key: tuple[str, str, str, str, str, str, str] | None = None,
    ) -> bool:
        """Verify an HMAC-SHA256, S3/R2 SigV4, GCS V4, Azure SAS, or OCI PAR presigned URL."""
        if self._signer is None:
            msg = "SigningConfig is required to verify presigned URLs"
            raise RuntimeError(msg)
        return self._signer.verify_presigned_url(
            signed_url,
            method=method,
            timestamp=timestamp,
            expires_at=expires_at,
            verify_key_pem=verify_key_pem,
            object_path=object_path,
            delegation_key=delegation_key,
        )

    @classmethod
    def from_config(
        cls,
        config: StorageConfig,
        *,
        signing: "SigningConfig | None" = None,
        token_cache: SyncGcpTokenCache | AsyncGcpTokenCache | None = None,
    ) -> Self:
        """Construct an ObjectStore from any provider StorageConfig."""
        return cls(config, signing=signing, token_cache=token_cache)

    @classmethod
    def from_local(cls, root: str | Path, *, create_dirs: bool = True) -> Self:
        """Construct an ObjectStore backed by a local filesystem directory."""
        return cls.from_config(LocalConfig(root=root, create_dirs=create_dirs))

    @classmethod
    def from_s3(
        cls,
        bucket: str,
        *,
        region: str = "us-east-1",
        endpoint: str | None = None,
        access_key_id: str | None = None,
        secret_access_key: str | None = None,
        session_token: str | None = None,
        virtual_hosted_style: bool = False,
        allow_http: bool = False,
        signing: "SigningConfig | None" = None,
    ) -> Self:
        """Construct an ObjectStore backed by AWS S3 or an S3-compatible endpoint."""
        return cls.from_config(
            S3Config(
                bucket=bucket,
                region=region,
                endpoint=endpoint,
                access_key_id=access_key_id,
                secret_access_key=secret_access_key,
                session_token=session_token,
                virtual_hosted_style=virtual_hosted_style,
                allow_http=allow_http,
            ),
            signing=signing,
        )

    @classmethod
    def from_gcs(
        cls,
        bucket: str,
        *,
        service_account_path: str | None = None,
        service_account_key: str | None = None,
        application_credentials: str | None = None,
        service_account_email: str | None = None,
        target_service_account: str | None = None,
        iam_endpoint: str = "https://iamcredentials.googleapis.com",
        access_token: str | None = None,
        kms_key_name: str | None = None,
        endpoint: str | None = None,
        allow_http: bool = False,
        skip_signature: bool = False,
        signing: "SigningConfig | None" = None,
        token_cache: SyncGcpTokenCache | AsyncGcpTokenCache | None = None,
    ) -> Self:
        """Construct an ObjectStore backed by Google Cloud Storage."""
        return cls.from_config(
            GCSConfig(
                bucket=bucket,
                service_account_path=service_account_path,
                service_account_key=service_account_key,
                application_credentials=application_credentials,
                service_account_email=service_account_email,
                target_service_account=target_service_account,
                iam_endpoint=iam_endpoint,
                access_token=access_token,
                kms_key_name=kms_key_name,
                endpoint=endpoint,
                allow_http=allow_http,
                skip_signature=skip_signature,
            ),
            signing=signing,
            token_cache=token_cache,
        )

    @classmethod
    def from_azure(
        cls,
        container: str,
        account: str,
        *,
        access_key: str | None = None,
        sas_token: str | None = None,
        tenant_id: str | None = None,
        client_id: str | None = None,
        client_secret: str | None = None,
        endpoint: str | None = None,
        token_endpoint: str | None = None,
        use_emulator: bool = False,
        signing: "SigningConfig | None" = None,
    ) -> Self:
        """Construct an ObjectStore backed by Azure Blob Storage or ADLS Gen2."""
        return cls.from_config(
            AzureConfig(
                container=container,
                account=account,
                access_key=access_key,
                sas_token=sas_token,
                tenant_id=tenant_id,
                client_id=client_id,
                client_secret=client_secret,
                endpoint=endpoint,
                token_endpoint=token_endpoint,
                use_emulator=use_emulator,
            ),
            signing=signing,
        )

    @classmethod
    def from_oci(
        cls,
        bucket: str,
        namespace: str,
        *,
        region: str = "us-ashburn-1",
        tenancy_ocid: str | None = None,
        user_ocid: str | None = None,
        fingerprint: str | None = None,
        private_key_pem: str | None = None,
        private_key_path: str | Path | None = None,
        par_token: str | None = None,
        par_url_prefix: str | None = None,
        endpoint: str | None = None,
        signing: "SigningConfig | None" = None,
    ) -> Self:
        """Construct an ObjectStore backed by native OCI Object Storage REST v2."""
        return cls.from_config(
            OCIConfig(
                bucket=bucket,
                namespace=namespace,
                region=region,
                tenancy_ocid=tenancy_ocid,
                user_ocid=user_ocid,
                fingerprint=fingerprint,
                private_key_pem=private_key_pem,
                private_key_path=private_key_path,
                par_token=par_token,
                par_url_prefix=par_url_prefix,
                endpoint=endpoint,
            ),
            signing=signing,
        )

    @classmethod
    def from_r2(
        cls,
        bucket: str,
        account_id: str,
        *,
        access_key_id: str | None = None,
        secret_access_key: str | None = None,
        jurisdiction: Literal["eu", "fedramp"] | str | None = None,
        custom_domain: str | None = None,
        endpoint: str | None = None,
        allow_http: bool = False,
        signing: "SigningConfig | None" = None,
    ) -> Self:
        """Construct an ObjectStore backed by Cloudflare R2."""
        return cls.from_config(
            R2Config(
                bucket=bucket,
                account_id=account_id,
                access_key_id=access_key_id,
                secret_access_key=secret_access_key,
                jurisdiction=jurisdiction,
                custom_domain=custom_domain,
                endpoint=endpoint,
                allow_http=allow_http,
            ),
            signing=signing,
        )

    @classmethod
    def from_http(cls, url: str, *, headers: dict[str, str] | None = None) -> Self:
        """Construct an ObjectStore backed by HTTP/WebDAV."""
        return cls.from_config(HTTPConfig(url=url, headers=headers))

    @classmethod
    def from_memory(cls, namespace: str = "default") -> Self:
        """Construct an in-memory ObjectStore."""
        return cls.from_config(MemoryConfig(namespace=namespace))

    def _init_native_store(
        self,
        target: str | StorageConfig,
        *,
        options: dict[str, str] | None,
        signing: "SigningConfig | None",
        token_cache: SyncGcpTokenCache | AsyncGcpTokenCache | None,
        native_instance: NativeStoreT | None,
        asynchronous: bool,
    ) -> None:
        resolved_cache = self._coerce_token_cache(token_cache, asynchronous=asynchronous)
        BaseObjectStore.__init__(self, target, options=options, signing=signing, token_cache=resolved_cache)
        native_mod = self._ensure_native_module()
        if native_instance is not None:
            self._native = native_instance
            return
        cache_cls: type[SyncGcpTokenCache | AsyncGcpTokenCache] = (
            AsyncGcpTokenCache if asynchronous else SyncGcpTokenCache
        )
        if self._gcp_token_cache is None and (cache_opts := self._auto_build_gcs_token_cache_options()) is not None:
            explicit = self._has_explicit_gcs_credentials()
            if explicit:
                self._validate_explicit_gcs_credentials()
            try:
                self._gcp_token_cache = cache_cls(
                    cache_opts, list(GCS_DEFAULT_SCOPES), allow_ambient_adc=self._allow_ambient_adc()
                )
            except (ValueError, GoogleCloudAuthError, OSError) as exc:
                if explicit:
                    raise ImproperConfigurationError(str(exc)) from exc
        capsule = self._gcp_token_cache._capsule() if self._gcp_token_cache is not None else None
        native_cls = native_mod.AsyncObjectStore if asynchronous else native_mod.SyncObjectStore
        try:
            self._native = native_cls(self._url, self._options or None, capsule)
        except ValueError as exc:
            raise ImproperConfigurationError(str(exc)) from exc

    @staticmethod
    def _coerce_token_cache(
        token_cache: SyncGcpTokenCache | AsyncGcpTokenCache | None,
        *,
        asynchronous: bool,
    ) -> SyncGcpTokenCache | AsyncGcpTokenCache | None:
        raw_cache: Any = token_cache
        if raw_cache is None:
            return None
        if not isinstance(raw_cache, (SyncGcpTokenCache, AsyncGcpTokenCache)):
            msg = f"token_cache must be a SyncGcpTokenCache or AsyncGcpTokenCache, got {type(raw_cache).__name__}"
            raise ImproperConfigurationError(msg)
        if asynchronous:
            return raw_cache if isinstance(raw_cache, AsyncGcpTokenCache) else raw_cache.to_async()
        return raw_cache if isinstance(raw_cache, SyncGcpTokenCache) else raw_cache.to_sync()

    @staticmethod
    def _validate_url(url: str) -> tuple[str, str, Any]:
        """Validate a storage target URL and return `(cleaned_url, scheme, parsed)`."""
        cleaned = url.strip()
        if not cleaned or "://" not in cleaned:
            msg = f"Storage target URI must include a valid scheme: {url!r}"
            raise ImproperConfigurationError(msg)
        parsed = urlparse(cleaned)
        scheme = parsed.scheme.lower()
        if scheme not in _SUPPORTED_SCHEMES:
            msg = f"Unsupported storage URI scheme {scheme!r} in {url!r}"
            raise ImproperConfigurationError(msg)
        canonical_scheme = _AZURE_SCHEME_ALIASES.get(scheme)
        if canonical_scheme is not None:
            cleaned = f"{canonical_scheme}{cleaned[len(parsed.scheme) :]}"
            parsed = urlparse(cleaned)
            scheme = canonical_scheme
        if scheme in {"file", "local"}:
            if parsed.netloc and parsed.netloc.lower() != "localhost":
                msg = f"Local filesystem storage URI must not specify a remote host: {url!r}"
                raise ImproperConfigurationError(msg)
            if not unquote(parsed.path):
                msg = f"Local filesystem storage URI is missing root path: {url!r}"
                raise ImproperConfigurationError(msg)
        elif scheme != "memory" and not parsed.netloc:
            msg = f"Storage target URI is missing bucket or host: {url!r}"
            raise ImproperConfigurationError(msg)
        elif scheme == "adl" and not parsed.username and not any(seg for seg in parsed.path.split("/") if seg):
            msg = f"ADLS storage URI is missing container path segment: {url!r}"
            raise ImproperConfigurationError(msg)
        return cleaned, scheme, parsed

    @staticmethod
    def _parse_create_dirs(value: object) -> bool:
        """Interpret the `create_dirs` store option, which arrives as a bool or its string form."""
        if isinstance(value, bool):
            return value
        normalized = str(value).strip().lower()
        if normalized in {"true", "1", "yes", "on"}:
            return True
        if normalized in {"false", "0", "no", "off"}:
            return False
        msg = f"Storage option create_dirs must be a boolean, got {value!r}"
        raise ImproperConfigurationError(msg)

    def _backfill_options_from_signing(self) -> None:
        """Populate missing native builder options from an attached SigningConfig when provided."""
        if self._signer is None:
            return
        signing = self._signer.config
        for schemes, provider, field_pairs, allow_http_on_plain in _SIGNING_BACKFILL_RULES:
            if self._scheme in schemes and signing.provider == provider:
                for attr_name, opt_key in field_pairs:
                    val = getattr(signing, attr_name)
                    if val:
                        self._options.setdefault(opt_key, val)
                if allow_http_on_plain and signing.endpoint and signing.endpoint.startswith("http://"):
                    self._options.setdefault("allow_http", "true")
                if provider == "s3" and signing.virtual_hosted_style:
                    self._options.setdefault("virtual_hosted_style", "true")
                return

    def _require_native(self) -> NativeStoreT:
        """Return the bound native store instance or raise RuntimeError if closed."""
        if self._native is None:
            msg = "ObjectStore handle is closed"
            raise RuntimeError(msg)
        return self._native

    @staticmethod
    def _native_payload(data: Buffer) -> Buffer:
        """Return a buffer the native layer accepts as unsigned bytes without wrapping plain byte buffers."""
        if type(data) is bytes or type(data) is bytearray:
            return data
        view = memoryview(data)
        if view.format == "B":
            view.release()
            return data
        return view.cast("B")

    @staticmethod
    def _normalize_attributes(attributes: Mapping[str, str] | None) -> dict[str, str] | None:
        return {str(k): str(v) for k, v in attributes.items()} if attributes is not None else None

    @staticmethod
    def _validate_expected_hex(field: str, value: str | None, expected_len: int) -> None:
        """Validate that an optional expected digest is lowercase hexadecimal of the exact length."""
        if value is None:
            return
        if len(value) != expected_len or _LOWERCASE_HEX_RE.match(value) is None:
            msg = f"{field} must be {expected_len} lowercase hexadecimal characters, got {value!r}"
            raise ValueError(msg)

    @classmethod
    def _validate_expected_digests(
        cls,
        *,
        expected_sha256: str | None = None,
        expected_crc32c: str | None = None,
        expected_md5: str | None = None,
    ) -> None:
        """Validate expected SHA-256, CRC32C, and MD5 hex digests prior to any storage I/O."""
        cls._validate_expected_hex("expected_sha256", expected_sha256, 64)
        cls._validate_expected_hex("expected_crc32c", expected_crc32c, 8)
        cls._validate_expected_hex("expected_md5", expected_md5, 32)

    @staticmethod
    def _native_to_put_result(native_meta: "NativeObjectMeta") -> PutResult:
        """Convert a native ObjectMeta instance into a PutResult."""
        path, size, last_modified, etag, version, content_type, attributes, sha256, crc32c, md5 = native_meta.fields()
        return PutResult(
            path=path,
            size=size,
            last_modified=last_modified,
            etag=etag or f"{size:016x}",
            version=version,
            content_type=content_type,
            attributes=attributes,
            sha256=sha256,
            crc32c=crc32c,
            md5=md5,
        )

    @staticmethod
    def _native_to_object_meta(native_meta: "NativeObjectMeta") -> ObjectMeta:
        """Convert a native ObjectMeta instance into an ObjectMeta."""
        path, size, last_modified, etag, version, content_type, attributes, sha256, crc32c, md5 = native_meta.fields()
        return ObjectMeta(
            path=path,
            size=size,
            last_modified=last_modified,
            etag=etag,
            version=version,
            content_type=content_type,
            attributes=attributes,
            sha256=sha256,
            crc32c=crc32c,
            md5=md5,
        )

    def _presign(self, path: str, *, method: str, expires_in_secs: int, timestamp: int | None) -> str:
        if self._signer is None:
            msg = "SigningConfig is required for presigned URL generation"
            raise RuntimeError(msg)
        return self._signer.presign(path, method=method, expires_in_secs=expires_in_secs, timestamp=timestamp)

    async def _presign_async(self, path: str, *, method: str, expires_in_secs: int, timestamp: int | None) -> str:
        if self._signer is None:
            msg = "SigningConfig is required for presigned URL generation"
            raise RuntimeError(msg)
        return await self._signer.presign_async(
            path, method=method, expires_in_secs=expires_in_secs, timestamp=timestamp
        )

    def _allow_ambient_adc(self) -> bool:
        """Return True unless `allow_ambient_adc` is explicitly disabled in store options."""
        return self._options.get("allow_ambient_adc", "true").strip().lower() not in {"false", "0", "no"}

    def _has_explicit_gcs_credentials(self) -> bool:
        """Return True when explicit GCS credential options were provided."""
        return any(key in self._options for key in EXPLICIT_GCS_CREDENTIAL_KEYS)

    def _validate_explicit_gcs_credentials(self) -> None:
        """Raise ImproperConfigurationError when an explicit GCS credential option is empty."""
        for key in EXPLICIT_GCS_CREDENTIAL_KEYS:
            if key in self._options and not self._options[key].strip():
                msg = f"GCS credential option {key!r} must not be empty"
                raise ImproperConfigurationError(msg)

    def _auto_build_gcs_token_cache_options(self) -> dict[str, str] | None:
        """Build native GcpTokenCache options when dynamic GCS OAuth2 credentials can be shared."""
        if self._scheme not in {"gs", "gcs"}:
            return None
        if self._options.get("skip_signature", "").strip().lower() in {"true", "1", "yes"}:
            return None
        if self._options.get("access_token") or self._options.get("target_service_account"):
            return None
        opts = dict(self._options)
        opts.setdefault("scopes", ",".join(GCS_DEFAULT_SCOPES))
        return opts

    def _resolve_local(self, key: str) -> str:
        """Verify confinement of a normalized key under the local root without unconditional realpath calls.

        Rejects backslash separators and drive/stream colons on Windows (and backslash-delimited
        parent traversal on all platforms), and resolves symlinks as well as NTFS reparse points
        and junctions before checking containment against the storage root.
        """
        root, prefix = self._local_root_resolved, self._local_root_prefix
        if root is None or prefix is None:
            msg = "Local storage root is not initialized"
            raise RuntimeError(msg)
        if not key:
            return root
        is_windows = os.name == "nt"
        if ("\\" in key and (is_windows or ".." in key.replace("\\", "/").split("/"))) or (is_windows and ":" in key):
            msg = f"Path traversal outside storage root rejected: {key}"
            raise ValueError(msg)
        trimmed = key.rstrip("/")
        if not trimmed:
            return root
        rel = key if os.sep == "/" else key.replace("/", os.sep)
        candidate = f"{prefix}{rel}"
        segments = trimmed.split("/")
        needs_realpath = any(
            segment in {".", ".."} or (is_windows and segment.endswith((".", " "))) for segment in segments
        )
        current = root[:-1] if root.endswith(os.sep) else root
        for segment in segments:
            if segment == ".":
                continue
            if segment == ".." or (is_windows and segment.endswith((".", " "))):
                needs_realpath = True
                break
            current = f"{current}{os.sep}{segment}"
            try:
                st = os.lstat(current)
            except (FileNotFoundError, NotADirectoryError):
                if needs_realpath:
                    break
                return candidate
            except OSError:
                needs_realpath = True
                break
            if stat.S_ISLNK(st.st_mode):
                needs_realpath = True
                break
            file_attrs = getattr(st, "st_file_attributes", None)
            is_reparse = (
                bool(file_attrs & _FILE_ATTRIBUTE_REPARSE_POINT)
                if file_attrs is not None
                else os.path.isjunction(current)
            ) or bool(getattr(st, "st_reparse_tag", 0))
            if is_reparse:
                try:
                    reparse_target = os.path.realpath(current, strict=True)
                except OSError as exc:
                    msg = f"Path traversal outside storage root rejected: {key}"
                    raise ValueError(msg) from exc
                if (
                    os.path.normcase(reparse_target) == os.path.normcase(current) and os.path.isjunction(current)
                ) or not self._is_within_local_root(reparse_target, root, prefix, is_windows=is_windows):
                    msg = f"Path traversal outside storage root rejected: {key}"
                    raise ValueError(msg)
                current = reparse_target[:-1] if reparse_target.endswith(os.sep) else reparse_target
                needs_realpath = True
        if not needs_realpath:
            return candidate
        resolved = os.path.realpath(candidate)
        if not self._is_within_local_root(resolved, root, prefix, is_windows=is_windows):
            msg = f"Path traversal outside storage root rejected: {key}"
            raise ValueError(msg)
        return resolved

    @staticmethod
    def _is_within_local_root(path: str, root: str, prefix: str, *, is_windows: bool) -> bool:
        if is_windows:
            norm_path = os.path.normcase(path)
            return norm_path == os.path.normcase(root) or norm_path.startswith(os.path.normcase(prefix))
        return path == root or path.startswith(prefix)

    @classmethod
    def _ensure_native_module(cls) -> Any:
        return ensure_native_module()

    @staticmethod
    def _normalize_key(path: str) -> str:
        """Strip surrounding whitespace and leading `/`, collapse empty segments, and drop `.` segments."""
        cleaned = path.strip()
        if cleaned and cleaned[0] != "/" and cleaned[0] != "." and "//" not in cleaned and "/." not in cleaned:
            return cleaned
        segments = cleaned.split("/")
        if ".." in segments:
            msg = f"Invalid relative parent segment in storage key: {path}"
            raise ValueError(msg)
        normalized = "/".join(segment for segment in segments if segment and segment != ".")
        if normalized and cleaned.endswith("/"):
            return f"{normalized}/"
        return normalized

    @staticmethod
    def _staging_base_dir() -> Path:
        """Return `/dev/shm` when it is a writable directory, otherwise the system temporary directory."""
        if _SHM_STAGING_DIR.is_dir() and os.access(_SHM_STAGING_DIR, os.W_OK):
            return _SHM_STAGING_DIR
        return Path(tempfile.gettempdir())

    @classmethod
    def _prepare_staged_download(
        cls, targets: Sequence[tuple[str, str]], destination: str | Path | None
    ) -> tuple[Path | None, Path, list[Path], list[Path]]:
        """Create an owned staging directory when needed and snapshot which target paths did not yet exist."""
        owned_dir = (
            Path(tempfile.mkdtemp(prefix="vertebra-staged-", dir=cls._staging_base_dir()))
            if destination is None
            else None
        )
        staging_dir = owned_dir if owned_dir is not None else Path(str(destination))
        staged = [staging_dir / name for _, name in targets]
        created = [path for path in staged if not path.exists(follow_symlinks=False)]
        return owned_dir, staging_dir, staged, created

    @staticmethod
    def _discard_staged(created: Sequence[Path], staging_dir: Path | None) -> None:
        """Remove a temporary staging directory, or only the files the call created in a caller-owned directory."""
        if staging_dir is not None:
            shutil.rmtree(staging_dir, ignore_errors=True)
            return
        for created_path in created:
            created_path.unlink(missing_ok=True)

    @staticmethod
    def _compile_glob_pattern(key_pattern: str) -> re.Pattern[str] | None:
        """Compile a regex supporting zero-or-more path segments for ``**`` segments, or return ``None``."""
        segments = key_pattern.split("/")
        if "**" not in segments:
            return None
        collapsed: list[str] = []
        for segment in segments:
            if segment == "**" and collapsed and collapsed[-1] == "**":
                continue
            collapsed.append(segment)
        parts: list[str] = [r"\A"]
        last_idx = len(collapsed) - 1
        for idx, segment in enumerate(collapsed):
            if segment == "**":
                if last_idx == 0:
                    parts.append(".*")
                elif idx == 0:
                    parts.append("(?:.*/)?")
                elif idx == last_idx:
                    parts.append("/.+")
                else:
                    parts.append("/(?:.*/)?")
            else:
                if idx > 0 and collapsed[idx - 1] != "**":
                    parts.append("/")
                parts.append(fnmatch.translate(segment).removesuffix(r"\z").removesuffix(r"\Z"))
        parts.append(r"\Z")
        return re.compile("".join(parts))

    @classmethod
    def _glob_matches(cls, items: Iterable[ObjectMeta], key_pattern: str) -> list[ObjectMeta]:
        """Filter listed objects with case-sensitive glob matching and zero-segment ``**`` support.

        Trailing-``/`` directory placeholders are skipped. Patterns without a ``**`` segment
        delegate directly to ``fnmatch.fnmatchcase`` so single-``*`` behavior remains unchanged.
        """
        compiled = cls._compile_glob_pattern(key_pattern)
        if compiled is None:
            return [
                meta for meta in items if not meta.path.endswith("/") and fnmatch.fnmatchcase(meta.path, key_pattern)
            ]
        return [meta for meta in items if not meta.path.endswith("/") and compiled.match(meta.path) is not None]

    @staticmethod
    def _parquet_writer_options(
        compression: str,
        use_dictionary: bool | Sequence[str],
        use_byte_stream_split: bool | Sequence[str],
        options: Mapping[str, Any] | None,
    ) -> dict[str, Any]:
        """Merge explicit Parquet encoding keywords with caller `ParquetWriter` options, letting `options` win."""
        encodings = {"use_dictionary": use_dictionary, "use_byte_stream_split": use_byte_stream_split}
        return {
            "compression": compression,
            **{
                name: value if isinstance(value, bool) else [value] if isinstance(value, str) else list(value)
                for name, value in encodings.items()
            },
            **(options or {}),
        }

    def _key(self, path: str) -> str:
        """Return the normalized object key, rejecting keys that escape a local storage root."""
        key = self._normalize_key(path)
        if self._local_root_resolved is not None:
            self._resolve_local(key)
        return key

    def _prepare_delete_many(self, paths: Sequence[str], batch_size: int) -> list[str]:
        if isinstance(paths, (str, bytes, bytearray, Path)):
            msg = "delete_many paths must be a sequence of object keys, not a single str, bytes, or Path"
            raise TypeError(msg)
        if batch_size < 1:
            msg = "batch_size must be >= 1"
            raise ValueError(msg)
        self._require_native()
        return [self._key(path) for path in paths]

    def _filter_listed(self, items: Iterable["NativeObjectMeta"], norm_prefix: str) -> list[ObjectMeta]:
        return [
            self._native_to_object_meta(item)
            for item in items
            if not norm_prefix or str(item.path).startswith(norm_prefix)
        ]

    def _download_targets(self, keys: Sequence[str]) -> list[tuple[str, str]]:
        """Return `(key, file_name)` pairs, rejecting keys without a basename or with duplicate basenames."""
        targets: dict[str, str] = {}
        for raw_key in keys:
            key = self._key(raw_key)
            name = key.rsplit("/", 1)[-1]
            if not name:
                msg = f"Storage key has no file name to download into: {raw_key!r}"
                raise ValueError(msg)
            if name in targets:
                msg = f"Duplicate destination file name {name!r} for keys {targets[name]!r} and {key!r}"
                raise ValueError(msg)
            targets[name] = key
        return [(key, name) for name, key in targets.items()]

    def _upload_sources(self, paths: Sequence[str | Path], destination_prefix: str) -> list[tuple[str, Path]]:
        """Return `(key, local_path)` pairs keyed by `destination_prefix` joined with each file name."""
        prefix = destination_prefix.strip().strip("/")
        sources: dict[str, Path] = {}
        for raw_path in paths:
            local = Path(raw_path)
            key = self._key(f"{prefix}/{local.name}" if prefix else local.name)
            if key in sources:
                msg = f"Duplicate object key {key!r} for files {str(sources[key])!r} and {str(local)!r}"
                raise ValueError(msg)
            if not local.is_file():
                msg = f"Source file not found: {local}"
                raise FileNotFoundError(msg)
            sources[key] = local
        return list(sources.items())

    def _glob_query(self, pattern: str) -> tuple[str, str | None]:
        """Return the normalized key pattern and its segment-aligned list prefix, or `None` for literal keys."""
        base = self._url.rstrip("/")
        relative = pattern[len(base) + 1 :] if pattern.startswith(f"{base}/") else pattern
        key_pattern = self._normalize_key(relative)
        if not key_pattern:
            msg = "glob pattern must not be empty"
            raise ValueError(msg)
        wildcard = _GLOB_WILDCARD_RE.search(key_pattern)
        if wildcard is None:
            return key_pattern, None
        literal = key_pattern[: wildcard.start()]
        return key_pattern, literal[: literal.rfind("/") + 1]

    def _compose_keys(self, sources: Sequence[str], dst: str) -> tuple[list[str], str]:
        """Normalize compose source keys and destination key."""
        if not sources:
            msg = "compose requires at least one source object"
            raise ValueError(msg)
        return [self._key(source) for source in sources], self._key(dst)


def arrow() -> Any:
    """Load the Arrow codec module on demand."""
    return import_module("vertebra.storage.arrow")
