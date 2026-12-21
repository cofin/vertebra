"""Presigned URL configuration, multi-cloud signing, and verification for object storage."""

import contextlib
import re
import threading
import time
from typing import TYPE_CHECKING, Any, Final, Literal
from urllib.parse import unquote

import msgspec

from vertebra._vertebra import AsyncGcpTokenCache, SyncGcpTokenCache
from vertebra.storage.config import AzureConfig, GCSConfig, OCIConfig, R2Config, S3Config, StorageConfig
from vertebra.typing import MissingDependencyError
from vertebra.utils.module_loader import import_optional

if TYPE_CHECKING:
    from vertebra.storage._common import _BaseObjectStore

__all__ = (
    "SigningConfig",
    "_ObjectStoreSigner",
    "_derive_signing_from_config",
)


class SigningConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Configuration for HMAC-SHA256, S3 SigV4, Azure SAS, OCI PAR, and GCS V4 presigned URL generation."""

    provider: Literal["hmac", "s3", "gcs", "azure", "oci"] = "hmac"
    """URL signing scheme (`"hmac"`, `"s3"`, `"gcs"`, `"azure"`, or `"oci"`)."""
    bucket: str = ""
    """Target bucket name embedded in S3 SigV4, GCS V4, or OCI PAR presigned URLs."""
    namespace: str = ""
    """OCI Object Storage tenancy namespace used when `provider="oci"`."""
    region: str = "us-east-1"
    """Region identifier used in S3 SigV4 credential scopes or OCI PAR origins."""
    access_key_id: str = ""
    """Access key ID or GCS HMAC key ID used to sign presigned requests."""
    secret_access_key: str = ""
    """Secret access key used to derive the S3 SigV4 or GCS signing key."""
    hmac_secret: str = ""
    """Shared secret key used when `provider="hmac"`."""
    service_account_email: str = ""
    """Google Cloud service account email used for GCS V4 signing."""
    target_service_account: str | None = None
    """Optional target service account email for keyless IAM `signBlob` impersonation."""
    private_key_pem: str | None = None
    """Optional PEM-encoded RSA private key for local zero-network GCS V4 signing."""
    verify_key_pem: str | None = None
    """Optional PEM-encoded RSA public key for offline GCS V4 signature verification."""
    iam_endpoint: str = "https://iamcredentials.googleapis.com"
    """Google Cloud IAM Credentials API base URL used for keyless GCS V4 signing."""
    access_token: str | None = None
    """Optional OAuth2 bearer token authenticating keyless IAM `signBlob` calls."""
    account: str = ""
    """Azure Storage account name used when `provider="azure"`."""
    container: str = ""
    """Azure Blob container name used when `provider="azure"`."""
    azure_access_key: str = ""
    """Base64-encoded Azure Storage shared key used when `provider="azure"`."""
    par_token: str | None = None
    """Optional OCI Pre-Authenticated Request token used when `provider="oci"`."""
    par_url_prefix: str | None = None
    """Optional full OCI Pre-Authenticated Request URL prefix ending in `/o/`."""
    endpoint: str | None = None
    """Optional custom origin URL overriding the default cloud storage hostname."""
    kms_key_name: str | None = None
    """Optional Cloud KMS key resource name included in presigned GCS PUT URLs."""
    virtual_hosted_style: bool = False
    """When True, S3 SigV4 presigned URLs address the bucket as a host subdomain (`<bucket>.<endpoint host>`)."""

    @staticmethod
    def sign_oci_headers(
        tenancy_ocid: str,
        user_ocid: str,
        fingerprint: str,
        private_key_pem: str,
        method: str,
        url: str,
        *,
        body: bytes | None = None,
        content_type: str | None = None,
        timestamp: int = 1_700_000_000,
    ) -> dict[str, str]:
        """Compute OCI draft-cavage-http-signatures-08 RSA-SHA256 signed headers."""
        return dict(
            _ensure_native_module().sign_oci_cavage_headers(
                tenancy_ocid, user_ocid, fingerprint, private_key_pem, method, url, body, content_type, timestamp
            )
        )

    @staticmethod
    def sign_azure_sas(
        account: str,
        access_key: str,
        container: str,
        blob_name: str,
        *,
        method: str = "GET",
        expires_in_secs: int = 3600,
        now_ts: int | None = None,
        endpoint: str | None = None,
    ) -> str:
        """Compute an Azure Blob Service SAS URL (HMAC-SHA256)."""
        resolved_ts = int(time.time()) if now_ts is None else now_ts
        return str(
            _ensure_native_module().sign_azure_sas_url(
                account, container, access_key, method, blob_name, expires_in_secs, resolved_ts, endpoint
            )
        )


_OCI_PAR_PREFIX_RE: Final[re.Pattern[str]] = re.compile(r"^(https?://[^/]+)/p/([^/]+)/n/([^/]+)/b/([^/]+)/o/?$")


def _ensure_native_module() -> Any:
    """Import and return the native `vertebra.storage._native` extension or raise MissingDependencyError."""
    native_mod = import_optional("vertebra.storage._native")
    if native_mod is None:
        raise MissingDependencyError(
            "vertebra.storage._native", install_package="vertebra-core[storage]", extra="storage"
        )
    return native_mod


def _derive_signing_from_config(config: StorageConfig) -> SigningConfig | None:
    """Derive a default SigningConfig from provider credentials when available."""
    if isinstance(config, S3Config) and config.access_key_id and config.secret_access_key:
        return SigningConfig(
            provider="s3",
            bucket=config.bucket,
            region=config.region,
            access_key_id=config.access_key_id,
            secret_access_key=config.secret_access_key,
            endpoint=config.endpoint,
            virtual_hosted_style=config.virtual_hosted_style,
        )
    if isinstance(config, R2Config) and config.access_key_id and config.secret_access_key:
        return SigningConfig(
            provider="s3",
            bucket=config.bucket,
            region="auto",
            access_key_id=config.access_key_id,
            secret_access_key=config.secret_access_key,
            endpoint=config.resolved_endpoint(),
        )
    if isinstance(config, GCSConfig):
        email, pem = config.extract_service_account_identity()
        if email:
            return SigningConfig(
                provider="gcs",
                bucket=config.bucket,
                service_account_email=email,
                target_service_account=config.target_service_account,
                private_key_pem=pem,
                iam_endpoint=config.iam_endpoint,
                access_token=config.access_token,
                endpoint=config.endpoint,
                kms_key_name=config.kms_key_name,
            )
    if isinstance(config, AzureConfig) and config.access_key:
        resolved_ep = config.endpoint or (f"http://127.0.0.1:4577/{config.account}" if config.use_emulator else None)
        return SigningConfig(
            provider="azure",
            account=config.account,
            container=config.container,
            azure_access_key=config.access_key,
            endpoint=resolved_ep,
        )
    if isinstance(config, OCIConfig) and (config.par_token or config.par_url_prefix):
        return SigningConfig(
            provider="oci",
            bucket=config.bucket,
            namespace=config.namespace,
            region=config.region,
            par_token=config.par_token,
            par_url_prefix=config.par_url_prefix,
            endpoint=config.endpoint,
        )
    return None


class _ObjectStoreSigner:
    """Signer holding a non-optional SigningConfig bound to an object store instance."""

    __slots__ = ("_async_gcs_token_cache", "_config", "_store", "_sync_gcs_token_cache", "_token_cache_lock")

    def __init__(self, store: "_BaseObjectStore[Any]", config: SigningConfig) -> None:
        self._store = store
        self._config = config
        self._token_cache_lock = threading.Lock()
        self._sync_gcs_token_cache: SyncGcpTokenCache | None = None
        self._async_gcs_token_cache: AsyncGcpTokenCache | None = None

    @property
    def config(self) -> SigningConfig:
        """Return the bound SigningConfig."""
        return self._config

    def presign(self, path: str, *, method: str, expires_in_secs: int, timestamp: int | None) -> str:
        """Generate a presigned URL synchronously for the given object path."""
        now_ts = int(time.time()) if timestamp is None else timestamp
        key = self._store._key(path)
        cfg = self._config
        if cfg.provider == "gcs":
            return self._sign_gcs_v4_iam(key, method=method, expires_in_secs=expires_in_secs, now_ts=now_ts)
        if cfg.provider == "azure":
            return SigningConfig.sign_azure_sas(
                cfg.account,
                cfg.azure_access_key,
                cfg.container,
                key,
                method=method,
                expires_in_secs=expires_in_secs,
                now_ts=now_ts,
                endpoint=cfg.endpoint,
            )
        native_mod = self._store._ensure_native_module()
        if cfg.provider == "s3":
            return str(
                native_mod.sign_s3_v4_url(
                    cfg.bucket,
                    cfg.region,
                    cfg.access_key_id,
                    cfg.secret_access_key,
                    method,
                    key,
                    expires_in_secs,
                    now_ts,
                    cfg.endpoint,
                    virtual_hosted_style=cfg.virtual_hosted_style,
                )
            )
        if cfg.provider == "oci":
            bucket, namespace, region, par_token, endpoint = self._resolve_oci_par_params()
            return str(
                native_mod.sign_oci_par_url(bucket, namespace, region, par_token, key, expires_in_secs, endpoint)
            )
        base = (cfg.endpoint or "https://storage.vertebra.local").rstrip("/")
        return str(native_mod.sign_hmac_url(f"{base}/{key}", cfg.hmac_secret, method, expires_in_secs, now_ts))

    async def presign_async(self, path: str, *, method: str, expires_in_secs: int, timestamp: int | None) -> str:
        """Generate a presigned URL asynchronously without blocking the event loop."""
        now_ts = int(time.time()) if timestamp is None else timestamp
        key = self._store._key(path)
        if self._config.provider == "gcs":
            return await self._sign_gcs_v4_iam_async(key, method=method, expires_in_secs=expires_in_secs, now_ts=now_ts)
        return self.presign(path, method=method, expires_in_secs=expires_in_secs, timestamp=now_ts)

    def verify_presigned_url(
        self,
        signed_url: str,
        *,
        method: str = "GET",
        timestamp: int | None = None,
        expires_at: int | None = None,
        verify_key_pem: str | None = None,
        object_path: str | None = None,
    ) -> bool:
        """Verify an HMAC-SHA256, S3/R2 SigV4, GCS V4, Azure SAS, or OCI PAR presigned URL."""
        now_ts = int(time.time()) if timestamp is None else timestamp
        cfg = self._config
        native_mod = self._store._ensure_native_module()
        if cfg.provider == "gcs":
            effective_email = cfg.target_service_account or cfg.service_account_email
            effective_pem = (
                verify_key_pem if verify_key_pem is not None else (cfg.verify_key_pem or cfg.private_key_pem)
            )
            return bool(
                native_mod.verify_gcs_v4_url(
                    cfg.bucket,
                    effective_email,
                    method,
                    signed_url,
                    now_ts,
                    effective_pem,
                    cfg.access_key_id or None,
                    cfg.secret_access_key or None,
                    cfg.endpoint,
                    kms_key_name=cfg.kms_key_name,
                )
            )
        if cfg.provider == "azure":
            return bool(
                native_mod.verify_azure_sas_url(
                    cfg.account, cfg.container, cfg.azure_access_key, method, signed_url, now_ts, cfg.endpoint
                )
            )
        if cfg.provider == "oci":
            bucket, namespace, region, par_token, endpoint = self._resolve_oci_par_params()
            norm_key = self._store._key(object_path) if object_path is not None else None
            return bool(
                native_mod.verify_oci_par_url(
                    bucket, namespace, region, par_token, signed_url, norm_key, expires_at, now_ts, endpoint
                )
            )
        if cfg.provider == "s3":
            return bool(
                native_mod.verify_s3_v4_url(
                    cfg.bucket,
                    cfg.region,
                    cfg.access_key_id,
                    cfg.secret_access_key,
                    method,
                    signed_url,
                    now_ts,
                    cfg.endpoint,
                    virtual_hosted_style=cfg.virtual_hosted_style,
                )
            )
        return bool(native_mod.verify_hmac_url(signed_url, cfg.hmac_secret, method, now_ts))

    def _resolve_oci_par_params(self) -> tuple[str, str, str, str, str | None]:
        cfg = self._config
        bucket, namespace, region, par_token, endpoint = (
            cfg.bucket,
            cfg.namespace,
            cfg.region,
            cfg.par_token or "",
            cfg.endpoint,
        )
        if not par_token and cfg.par_url_prefix:
            matched = _OCI_PAR_PREFIX_RE.match(cfg.par_url_prefix.strip())
            if matched is None:
                msg = f"Invalid OCI PAR URL prefix: {cfg.par_url_prefix!r}"
                raise ValueError(msg)
            origin, raw_token, raw_namespace, raw_bucket = matched.groups()
            par_token = unquote(raw_token)
            namespace = namespace or unquote(raw_namespace)
            bucket = bucket or unquote(raw_bucket)
            endpoint = endpoint or origin
        return bucket, namespace, region, par_token, endpoint

    def _build_signing_adc_helper(self, effective_email: str) -> GCSConfig:
        """Build a source-credential GCSConfig for authenticating IAM signBlob calls."""
        opts = self._store._options
        refresh_skew_seconds = 300
        raw_skew_ms = opts.get("refresh_skew_ms")
        if raw_skew_ms is not None:
            with contextlib.suppress(ValueError):
                refresh_skew_seconds = max(0, int(raw_skew_ms) // 1000)
        return GCSConfig(
            bucket=self._config.bucket,
            service_account_path=opts.get("service_account_path"),
            service_account_key=opts.get("service_account_key"),
            application_credentials=opts.get("application_credentials_path"),
            service_account_email=effective_email,
            iam_endpoint=self._config.iam_endpoint,
            refresh_skew_seconds=refresh_skew_seconds,
            quota_project_id=opts.get("quota_project_id"),
        )

    def _ensure_sync_gcs_token_cache(self, effective_email: str) -> SyncGcpTokenCache:
        """Lazily initialize and return the synchronous token cache for keyless GCS IAM signing."""
        cache = self._sync_gcs_token_cache
        if cache is not None:
            return cache
        with self._token_cache_lock:
            cache = self._sync_gcs_token_cache
            if cache is not None:
                return cache
            store_cache = self._store._gcp_token_cache
            if isinstance(store_cache, SyncGcpTokenCache):
                cache = store_cache
            else:
                cache = self._build_signing_adc_helper(effective_email).sync_token_cache(
                    allow_ambient_adc=self._store._allow_ambient_adc()
                )
                if self._store._gcp_token_cache is None:
                    self._store._gcp_token_cache = cache
            self._sync_gcs_token_cache = cache
            return cache

    def _ensure_async_gcs_token_cache(self, effective_email: str) -> AsyncGcpTokenCache:
        """Lazily initialize and return the asynchronous token cache for keyless GCS IAM signing."""
        cache = self._async_gcs_token_cache
        if cache is not None:
            return cache
        with self._token_cache_lock:
            cache = self._async_gcs_token_cache
            if cache is not None:
                return cache
            store_cache = self._store._gcp_token_cache
            if isinstance(store_cache, AsyncGcpTokenCache):
                cache = store_cache
            else:
                cache = self._build_signing_adc_helper(effective_email).async_token_cache(
                    allow_ambient_adc=self._store._allow_ambient_adc()
                )
                if self._store._gcp_token_cache is None:
                    self._store._gcp_token_cache = cache
            self._async_gcs_token_cache = cache
            return cache

    def _prepare_gcs_v4_iam(self) -> tuple[str, str | None, str | None]:
        cfg = self._config
        effective_email = cfg.target_service_account or cfg.service_account_email
        if not effective_email:
            msg = "service_account_email or target_service_account is required for GCS V4 URL signing"
            raise ValueError(msg)
        private_key_pem = None if cfg.target_service_account else cfg.private_key_pem
        return effective_email, private_key_pem, cfg.access_token

    def _sign_gcs_v4_iam(self, key: str, *, method: str, expires_in_secs: int, now_ts: int) -> str:
        effective_email, private_key_pem, access_token = self._prepare_gcs_v4_iam()
        capsule = (
            self._ensure_sync_gcs_token_cache(effective_email)._capsule()
            if access_token is None and private_key_pem is None
            else None
        )
        cfg = self._config
        return str(
            self._store._ensure_native_module().sign_gcs_v4_iam_url(
                cfg.bucket,
                effective_email,
                method,
                key,
                expires_in_secs,
                now_ts,
                cfg.iam_endpoint,
                access_token,
                private_key_pem,
                cfg.endpoint,
                capsule,
                kms_key_name=cfg.kms_key_name,
            )
        )

    async def _sign_gcs_v4_iam_async(self, key: str, *, method: str, expires_in_secs: int, now_ts: int) -> str:
        effective_email, private_key_pem, access_token = self._prepare_gcs_v4_iam()
        capsule = (
            self._ensure_async_gcs_token_cache(effective_email)._capsule()
            if access_token is None and private_key_pem is None
            else None
        )
        cfg = self._config
        return str(
            await self._store._ensure_native_module().sign_gcs_v4_iam_url_async(
                cfg.bucket,
                effective_email,
                method,
                key,
                expires_in_secs,
                now_ts,
                cfg.iam_endpoint,
                access_token,
                private_key_pem,
                cfg.endpoint,
                capsule,
                kms_key_name=cfg.kms_key_name,
            )
        )
