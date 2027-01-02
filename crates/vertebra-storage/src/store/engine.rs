use std::borrow::Cow;
use std::collections::HashMap;
use std::path::{Path as FsPath, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use bytes::{BufMut, Bytes, BytesMut};
use futures_util::stream::BoxStream;
use futures_util::{FutureExt, StreamExt, TryStreamExt};
use object_store::aws::{AmazonS3Builder, S3CopyIfNotExists};
use object_store::azure::MicrosoftAzureBuilder;
use object_store::gcp::{GcpCredential, GoogleCloudStorageBuilder};
use object_store::http::HttpBuilder;
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::path::Path as StorePath;
use object_store::{
    GetOptions, MultipartUpload, ObjectStore, ObjectStoreExt, PutMode, PutMultipartOptions,
    PutOptions, PutPayload, StaticCredentialProvider, UpdateVersion,
};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use url::Url;
use vertebra_core::TlsProfile;
use vertebra_core::gcp_auth::{GcpTokenCache, SharedGcpTokenCacheHandle};
pub use vertebra_core::runtime::{block_on_runtime as block_on_storage, runtime_handle};
use vertebra_core::util::{percent_decode_strict, url_is_local_endpoint};

use crate::oci::{OciCavageCredentials, OciObjectStore, OciParAccessType, OciParResult};
use crate::signing::{
    AzureEntraUdkConfig, AzureUserDelegationCache, AzureUserDelegationKey, validate_expires_in_secs,
};

use super::config::{
    BackendConfig, GcsKmsHttpConnector, GcsKmsKeyOverride, PutConditionalOptions, StoredObjectMeta,
    TlsProfileConnector, build_http_client_options, build_retry_config, build_store_attributes,
    is_http_endpoint, parse_azure_sas_query_pairs, parse_http_headers_from_options,
    parse_timeout_options, redact_url_for_error, resolve_s3_endpoint, validate_kms_key_name,
    validate_object_path, validate_optional_prefix, validate_tls_profile_endpoint,
};
use super::digest::{DigestAccumulator, VerifyingStream, validate_expected_hex};
use super::gcs_compose::{DEFAULT_GCS_BASE_URL, GcsComposeContext};
use super::multipart::{
    LocalCreateOnlyUpload, MemoryConditionalUpload, MultipartCondition, MultipartUploadSession,
    R2_UNIFORM_PART_SIZE, UniformPartAccumulator, requires_uniform_part_size,
};
use super::{ObjectStoreError, StorageError};

/// Files larger than this stream through multipart uploads in chunks of the same size.
const FILE_TRANSFER_CHUNK_SIZE: usize = 8 * 1024 * 1024;

pub(super) static PART_FILE_SEQ: AtomicU64 = AtomicU64::new(0);

/// Memory operations and local reads outside Tokio complete on the first poll.
/// Keep the pinned operation alive if a backend needs a real executor.
fn poll_inline<F: Future + Send>(future: F) -> F::Output
where
    F::Output: Send,
{
    let mut pending = std::pin::pin!(future);
    match pending.as_mut().now_or_never() {
        Some(result) => result,
        None => block_on_storage(pending),
    }
}

type LocalMetadataEntry = (Option<String>, HashMap<String, String>);

fn verify_sha256_bytes(
    location: &StorePath,
    bytes: Bytes,
    expected_sha256: &str,
) -> Result<Bytes, StorageError> {
    let actual = hex::encode(Sha256::digest(&bytes));
    if actual != expected_sha256 {
        return Err(StorageError::Integrity {
            path: location.to_string(),
            algorithm: "sha256",
            expected: expected_sha256.to_string(),
            actual,
        });
    }
    Ok(bytes)
}
pub(super) type LocalMetadataRegistry = Arc<RwLock<HashMap<String, LocalMetadataEntry>>>;
type BatchOutcome = (String, Option<Result<StoredObjectMeta, StorageError>>);

/// Unlink a `.part` download file when dropped unless disarmed after the final rename.
struct PartFileGuard {
    path: PathBuf,
    armed: bool,
}

impl Drop for PartFileGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// Unlink batch download destinations created by one `get_files` call unless disarmed.
///
/// Only destinations that did not exist before the call are recorded, so pre-existing files
/// that were successfully replaced stay replaced.
struct CreatedFilesGuard {
    created: std::sync::Mutex<Vec<PathBuf>>,
    armed: bool,
}

impl CreatedFilesGuard {
    fn record(&self, path: &str) {
        self.created
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(PathBuf::from(path));
    }
}

impl Drop for CreatedFilesGuard {
    fn drop(&mut self) {
        if self.armed {
            let created = self.created.get_mut().unwrap_or_else(|e| e.into_inner());
            for path in created.iter() {
                let _ = std::fs::remove_file(path);
            }
        }
    }
}

#[derive(Clone)]
pub struct ObjectStoreEngine {
    pub(super) inner: Arc<dyn ObjectStore>,
    pub(super) local_fs: Option<Arc<LocalFileSystem>>,
    scheme: Cow<'static, str>,
    memory_backed: bool,
    supports_atomic_rename: bool,
    local_metadata: Option<LocalMetadataRegistry>,
    gcs_compose: Option<Arc<GcsComposeContext>>,
    azure_udk: Option<Arc<AzureUserDelegationCache>>,
    oci_store: Option<Arc<OciObjectStore>>,
}

impl ObjectStoreEngine {
    fn from_store(
        inner: Arc<dyn ObjectStore>,
        scheme: &'static str,
        supports_atomic_rename: bool,
        memory_backed: bool,
    ) -> Self {
        Self {
            inner,
            local_fs: None,
            scheme: Cow::Borrowed(scheme),
            memory_backed,
            supports_atomic_rename,
            local_metadata: None,
            gcs_compose: None,
            azure_udk: None,
            oci_store: None,
        }
    }

    pub fn new(config: BackendConfig) -> Result<Self, StorageError> {
        let supports_atomic_rename = config.supports_atomic_rename();
        match config {
            BackendConfig::Memory => Ok(Self::from_store(
                Arc::new(InMemory::new()),
                "memory",
                supports_atomic_rename,
                true,
            )),
            BackendConfig::Local { root } => {
                std::fs::create_dir_all(&root).map_err(|e| {
                    StorageError::InvalidUrl(
                        root.clone(),
                        format!("failed creating directory: {e}"),
                    )
                })?;
                let local = Arc::new(LocalFileSystem::new_with_prefix(&root)?);
                Ok(Self {
                    inner: Arc::clone(&local) as Arc<dyn ObjectStore>,
                    local_fs: Some(local),
                    scheme: Cow::Borrowed("file"),
                    memory_backed: false,
                    supports_atomic_rename,
                    local_metadata: Some(Arc::new(RwLock::new(HashMap::new()))),
                    gcs_compose: None,
                    azure_udk: None,
                    oci_store: None,
                })
            }
            BackendConfig::S3 {
                bucket,
                region,
                access_key_id,
                secret_access_key,
                session_token,
                virtual_hosted_style,
                endpoint,
                proxy_url,
                allow_http,
                tls_profile,
                timeouts,
            } => {
                let resolved_endpoint =
                    resolve_s3_endpoint(endpoint, &bucket, virtual_hosted_style)?;
                validate_tls_profile_endpoint(
                    tls_profile,
                    allow_http,
                    resolved_endpoint.as_deref(),
                )?;
                let client_opts = build_http_client_options(
                    allow_http,
                    resolved_endpoint.as_deref(),
                    None,
                    proxy_url.as_deref(),
                    timeouts,
                );
                let mut builder = AmazonS3Builder::new()
                    .with_bucket_name(&bucket)
                    .with_allow_http(allow_http)
                    .with_client_options(client_opts)
                    .with_retry(build_retry_config(timeouts))
                    .with_http_connector(TlsProfileConnector::new(tls_profile))
                    .with_copy_if_not_exists(S3CopyIfNotExists::Multipart);
                if let Some(region_val) = region {
                    builder = builder.with_region(region_val);
                }
                if let Some(key_id) = access_key_id {
                    builder = builder.with_access_key_id(key_id);
                }
                if let Some(secret) = secret_access_key {
                    builder = builder.with_secret_access_key(secret);
                }
                if let Some(tok) = session_token
                    && !tok.trim().is_empty()
                {
                    builder = builder.with_token(tok);
                }
                if virtual_hosted_style {
                    builder = builder.with_virtual_hosted_style_request(true);
                }
                if let Some(ep) = resolved_endpoint {
                    builder = builder.with_endpoint(ep);
                }
                Ok(Self::from_store(
                    Arc::new(builder.build()?),
                    "s3",
                    supports_atomic_rename,
                    false,
                ))
            }
            BackendConfig::Gcs {
                bucket,
                service_account_path,
                service_account_key,
                application_credentials_path,
                access_token,
                credential_cache,
                quota_project_id,
                kms_key_name,
                endpoint,
                allow_http,
                skip_signature,
                allow_ambient_adc,
                tls_profile,
                timeouts,
            } => {
                validate_tls_profile_endpoint(tls_profile, allow_http, endpoint.as_deref())?;
                let default_kms_key = kms_key_name
                    .as_deref()
                    .map(validate_kms_key_name)
                    .transpose()?;
                let has_explicit_creds = service_account_path.is_some()
                    || service_account_key.is_some()
                    || application_credentials_path.is_some()
                    || access_token.is_some()
                    || credential_cache.is_some();
                let mut builder = if !allow_ambient_adc || skip_signature || has_explicit_creds {
                    GoogleCloudStorageBuilder::new().with_bucket_name(&bucket)
                } else {
                    GoogleCloudStorageBuilder::from_env().with_bucket_name(&bucket)
                };

                let effective_quota_project = quota_project_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .or_else(|| {
                        credential_cache
                            .as_ref()
                            .and_then(SharedGcpTokenCacheHandle::quota_project_id)
                            .filter(|s| !s.trim().is_empty())
                    });
                let mut default_headers = http::HeaderMap::new();
                if let Some(ref qp) = effective_quota_project {
                    let header_val = http::HeaderValue::from_str(qp.trim()).map_err(|e| {
                        StorageError::InvalidInput(format!(
                            "invalid quota_project_id header value: {e}"
                        ))
                    })?;
                    default_headers.insert(
                        http::header::HeaderName::from_static("x-goog-user-project"),
                        header_val,
                    );
                }

                let compose_cache = credential_cache.clone();
                if let Some(cache) = credential_cache {
                    let creds =
                        Arc::new(crate::gcp_auth::RefreshingGcpCredentialProvider::new(cache));
                    builder = builder.with_credentials(creds);
                } else {
                    if let Some(sa_path) = service_account_path {
                        builder = builder.with_service_account_path(sa_path);
                    }
                    if let Some(sa_key) = service_account_key {
                        builder = builder.with_service_account_key(sa_key);
                    }
                    if let Some(adc_path) = application_credentials_path {
                        builder = builder.with_application_credentials(adc_path);
                    }
                    if let Some(token) = access_token {
                        let creds = Arc::new(StaticCredentialProvider::new(GcpCredential {
                            bearer: token,
                        }));
                        builder = builder.with_credentials(creds);
                    } else if skip_signature && !has_explicit_creds {
                        let creds = Arc::new(StaticCredentialProvider::new(GcpCredential {
                            bearer: String::new(),
                        }));
                        builder = builder.with_credentials(creds);
                    }
                }
                if let Some(ref ep) = endpoint {
                    builder = builder.with_base_url(ep);
                }
                builder = builder
                    .with_client_options(build_http_client_options(
                        allow_http,
                        endpoint.as_deref(),
                        Some(default_headers),
                        None,
                        timeouts,
                    ))
                    .with_retry(build_retry_config(timeouts))
                    .with_http_connector(GcsKmsHttpConnector {
                        default_kms_key,
                        tls_profile,
                    });
                if skip_signature {
                    builder = builder.with_skip_signature(true);
                }
                let store = builder.build()?;
                let compose = GcsComposeContext::new(
                    bucket,
                    endpoint
                        .as_deref()
                        .map(str::trim)
                        .filter(|ep| !ep.is_empty())
                        .unwrap_or(DEFAULT_GCS_BASE_URL)
                        .trim_end_matches('/')
                        .to_string(),
                    compose_cache,
                    Some(Arc::clone(store.credentials())),
                    effective_quota_project
                        .map(|qp| qp.trim().to_string())
                        .filter(|qp| !qp.is_empty()),
                    kms_key_name,
                    skip_signature,
                    tls_profile,
                    timeouts,
                )?;
                Ok(Self {
                    inner: Arc::new(store),
                    local_fs: None,
                    scheme: Cow::Borrowed("gs"),
                    memory_backed: false,
                    supports_atomic_rename,
                    local_metadata: None,
                    gcs_compose: Some(Arc::new(compose)),
                    azure_udk: None,
                    oci_store: None,
                })
            }
            BackendConfig::Azure {
                container,
                account,
                access_key,
                sas_token,
                tenant_id,
                client_id,
                client_secret,
                endpoint,
                token_endpoint,
                allow_http,
                tls_profile,
                timeouts,
            } => {
                validate_tls_profile_endpoint(tls_profile, allow_http, endpoint.as_deref())?;
                validate_tls_profile_endpoint(tls_profile, allow_http, token_endpoint.as_deref())?;
                if let Some(ref tep) = token_endpoint {
                    let trimmed_tep = tep.trim();
                    let parsed_tep = Url::parse(trimmed_tep).map_err(|e| {
                        StorageError::InvalidInput(format!(
                            "invalid Azure token_endpoint `{}`: {e}",
                            redact_url_for_error(trimmed_tep)
                        ))
                    })?;
                    if !matches!(parsed_tep.scheme(), "http" | "https")
                        || parsed_tep.host_str().is_none_or(str::is_empty)
                    {
                        return Err(StorageError::InvalidInput(format!(
                            "Azure token_endpoint `{}` must use http:// or https:// with a valid host",
                            redact_url_for_error(trimmed_tep)
                        )));
                    }
                    if is_http_endpoint(trimmed_tep)
                        && !allow_http
                        && !url_is_local_endpoint(trimmed_tep)
                    {
                        return Err(StorageError::InvalidInput(format!(
                            "cleartext http:// Azure token_endpoint `{}` requires allow_http='true'",
                            redact_url_for_error(trimmed_tep)
                        )));
                    }
                }
                let client_opts = build_http_client_options(
                    allow_http,
                    endpoint.as_deref(),
                    None,
                    None,
                    timeouts,
                );
                let mut builder = MicrosoftAzureBuilder::new()
                    .with_container_name(&container)
                    .with_allow_http(allow_http)
                    .with_client_options(client_opts)
                    .with_retry(build_retry_config(timeouts))
                    .with_http_connector(TlsProfileConnector::new(tls_profile));
                let account_for_udk = account
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
                if let Some(acc) = account {
                    builder = builder.with_account(acc);
                }
                if let Some(key) = access_key {
                    builder = builder.with_access_key(key);
                }
                let mut entra_creds: Option<(String, String, String)> = None;
                match (tenant_id, client_id, client_secret) {
                    (Some(tid), Some(cid), Some(csec)) => {
                        if tid.trim().is_empty() || cid.trim().is_empty() || csec.trim().is_empty()
                        {
                            return Err(StorageError::InvalidInput(
                                "Azure Entra ID credentials (tenant_id, client_id, client_secret) must not be empty"
                                    .to_string(),
                            ));
                        }
                        entra_creds = Some((tid.clone(), cid.clone(), csec.clone()));
                        builder = builder
                            .with_tenant_id(tid)
                            .with_client_id(cid)
                            .with_client_secret(csec);
                    }
                    (None, None, None) => {}
                    _ => {
                        return Err(StorageError::InvalidInput(
                            "incomplete Azure Entra ID credentials: tenant_id, client_id, and client_secret must all be provided together"
                                .to_string(),
                        ));
                    }
                }
                if let Some(raw_sas) = sas_token {
                    let sas_pairs = parse_azure_sas_query_pairs(&raw_sas)?;
                    builder = builder.with_sas_authorization(sas_pairs);
                }
                let endpoint_for_udk = endpoint.clone();
                if let Some(ep) = endpoint {
                    builder = builder.with_endpoint(ep);
                }
                let azure_udk = match (account_for_udk, entra_creds) {
                    (Some(acc), Some((tid, cid, csec))) => Some(Arc::new(
                        AzureUserDelegationCache::new(AzureEntraUdkConfig {
                            account: acc,
                            container,
                            tenant_id: Some(tid),
                            client_id: Some(cid),
                            client_secret: Some(csec),
                            access_token: None,
                            endpoint: endpoint_for_udk,
                            token_endpoint,
                            allow_http,
                            tls_profile,
                            timeouts,
                        })
                        .map_err(StorageError::from)?,
                    )),
                    _ => None,
                };
                Ok(Self {
                    inner: Arc::new(builder.build()?),
                    local_fs: None,
                    scheme: Cow::Borrowed("az"),
                    memory_backed: false,
                    supports_atomic_rename,
                    local_metadata: None,
                    gcs_compose: None,
                    azure_udk,
                    oci_store: None,
                })
            }
            BackendConfig::Oci {
                bucket,
                namespace,
                region,
                endpoint,
                credentials,
                tls_profile,
                timeouts,
            } => {
                let store = Arc::new(OciObjectStore::new(
                    namespace,
                    bucket,
                    region,
                    endpoint,
                    credentials,
                    tls_profile,
                    timeouts,
                )?);
                Ok(Self {
                    inner: Arc::clone(&store) as Arc<dyn ObjectStore>,
                    local_fs: None,
                    scheme: Cow::Borrowed("oci"),
                    memory_backed: false,
                    supports_atomic_rename,
                    local_metadata: None,
                    gcs_compose: None,
                    azure_udk: None,
                    oci_store: Some(store),
                })
            }
            BackendConfig::R2 {
                bucket,
                account_id,
                access_key_id,
                secret_access_key,
                jurisdiction,
                endpoint,
                allow_http,
                tls_profile,
                timeouts,
            } => {
                let resolved_endpoint = endpoint.unwrap_or_else(|| match jurisdiction.as_deref() {
                    Some(j) if !j.trim().is_empty() => {
                        format!(
                            "https://{}.{}.r2.cloudflarestorage.com",
                            account_id,
                            j.trim()
                        )
                    }
                    _ => format!("https://{}.r2.cloudflarestorage.com", account_id),
                });
                validate_tls_profile_endpoint(
                    tls_profile,
                    allow_http,
                    Some(resolved_endpoint.as_str()),
                )?;
                let client_opts = build_http_client_options(
                    allow_http,
                    Some(resolved_endpoint.as_str()),
                    None,
                    None,
                    timeouts,
                );
                let mut builder = AmazonS3Builder::new()
                    .with_bucket_name(&bucket)
                    .with_region("auto")
                    .with_endpoint(resolved_endpoint)
                    .with_allow_http(allow_http)
                    .with_client_options(client_opts)
                    .with_retry(build_retry_config(timeouts))
                    .with_http_connector(TlsProfileConnector::new(tls_profile))
                    .with_copy_if_not_exists(S3CopyIfNotExists::HeaderWithStatus(
                        "cf-copy-destination-if-none-match".to_string(),
                        "*".to_string(),
                        reqwest::StatusCode::PRECONDITION_FAILED,
                    ));
                if let Some(key_id) = access_key_id {
                    builder = builder.with_access_key_id(key_id);
                }
                if let Some(secret) = secret_access_key {
                    builder = builder.with_secret_access_key(secret);
                }
                Ok(Self::from_store(
                    Arc::new(builder.build()?),
                    "r2",
                    supports_atomic_rename,
                    false,
                ))
            }
            BackendConfig::Http {
                url,
                allow_http,
                headers,
                tls_profile,
                timeouts,
            } => {
                validate_tls_profile_endpoint(tls_profile, allow_http, Some(url.as_str()))?;
                let mut header_map = http::HeaderMap::new();
                for (name, val) in headers {
                    let hdr_name = http::header::HeaderName::from_bytes(name.trim().as_bytes())
                        .map_err(|e| {
                            StorageError::InvalidInput(format!(
                                "invalid HTTP header name `{name}`: {e}"
                            ))
                        })?;
                    let hdr_val = http::HeaderValue::from_str(&val).map_err(|e| {
                        StorageError::InvalidInput(format!(
                            "invalid HTTP header value for `{name}`: {e}"
                        ))
                    })?;
                    header_map.insert(hdr_name, hdr_val);
                }
                let client_opts = build_http_client_options(
                    allow_http,
                    Some(url.as_str()),
                    Some(header_map),
                    None,
                    timeouts,
                );
                let store = HttpBuilder::new()
                    .with_url(url)
                    .with_client_options(client_opts)
                    .with_retry(build_retry_config(timeouts))
                    .with_http_connector(TlsProfileConnector::new(tls_profile))
                    .build()?;
                Ok(Self::from_store(
                    Arc::new(store),
                    "http",
                    supports_atomic_rename,
                    false,
                ))
            }
        }
    }

    pub fn from_url(
        url_str: &str,
        options: Option<&HashMap<String, String>>,
    ) -> Result<Self, StorageError> {
        Self::from_url_with_cache(url_str, options.cloned(), None)
    }

    pub fn from_url_with_cache(
        url_str: &str,
        options: Option<HashMap<String, String>>,
        external_token_cache: Option<SharedGcpTokenCacheHandle>,
    ) -> Result<Self, StorageError> {
        if url_str == "memory://" || url_str == "memory:" {
            if let Some(ref opts) = options {
                let _ = parse_timeout_options(opts)?;
            }
            return Self::new(BackendConfig::Memory);
        }
        let parsed = Url::parse(url_str)
            .map_err(|e| StorageError::InvalidUrl(redact_url_for_error(url_str), e.to_string()))?;
        let opts = options.unwrap_or_default();
        if opts.contains_key("kms_key_name") && !matches!(parsed.scheme(), "gs" | "gcs") {
            return Err(StorageError::InvalidInput(format!(
                "kms_key_name is only supported for GCS stores, not '{}'",
                parsed.scheme()
            )));
        }
        let tls_profile = match opts.get("tls_profile") {
            Some(raw) => {
                TlsProfile::parse(raw).map_err(|e| StorageError::InvalidInput(e.to_string()))?
            }
            None => TlsProfile::Compatible,
        };
        let timeouts = parse_timeout_options(&opts)?;

        match parsed.scheme() {
            "memory" => Self::new(BackendConfig::Memory),
            "file" | "local" => {
                let file_url = if parsed.scheme() == "local" {
                    let rest = &url_str[parsed.scheme().len()..];
                    Url::parse(&format!("file{rest}")).map_err(|e| {
                        StorageError::InvalidUrl(redact_url_for_error(url_str), e.to_string())
                    })?
                } else {
                    parsed
                };
                let path = file_url.to_file_path().map_err(|()| {
                    StorageError::InvalidUrl(
                        redact_url_for_error(url_str),
                        "cannot convert file:// URL to local path".to_string(),
                    )
                })?;
                Self::new(BackendConfig::Local {
                    root: path.to_string_lossy().into_owned(),
                })
            }
            "s3" | "s3a" | "b2" => {
                let bucket = parsed.host_str().unwrap_or_default().to_string();
                let endpoint = if parsed.scheme() == "b2" {
                    let region = opts
                        .get("region")
                        .cloned()
                        .unwrap_or_else(|| "us-west-004".to_string());
                    Some(
                        opts.get("endpoint")
                            .cloned()
                            .unwrap_or_else(|| format!("https://s3.{region}.backblazeb2.com")),
                    )
                } else {
                    opts.get("endpoint").cloned()
                };
                Self::new(BackendConfig::S3 {
                    bucket,
                    region: opts
                        .get("region")
                        .cloned()
                        .or_else(|| Some("us-east-1".to_string())),
                    access_key_id: opts.get("access_key_id").cloned(),
                    secret_access_key: opts.get("secret_access_key").cloned(),
                    session_token: opts
                        .get("session_token")
                        .or_else(|| opts.get("token"))
                        .cloned(),
                    virtual_hosted_style: opts
                        .get("virtual_hosted_style")
                        .is_some_and(|v| v.eq_ignore_ascii_case("true") || v == "1"),
                    endpoint,
                    proxy_url: opts.get("proxy_url").cloned(),
                    allow_http: opts.get("allow_http").is_some_and(|v| v == "true"),
                    tls_profile,
                    timeouts,
                })
            }
            "r2" => {
                let raw_host = parsed.host_str().unwrap_or_default();
                let (bucket, host_account) = if !parsed.username().is_empty() {
                    let decoded_bucket = percent_decode_strict(parsed.username())
                        .map(Cow::into_owned)
                        .unwrap_or_else(|_| parsed.username().to_string());
                    (
                        decoded_bucket,
                        (!raw_host.is_empty()).then(|| raw_host.to_string()),
                    )
                } else {
                    match raw_host.split_once('@') {
                        Some((b, acct)) => {
                            (b.to_string(), (!acct.is_empty()).then(|| acct.to_string()))
                        }
                        None => (raw_host.to_string(), None),
                    }
                };
                let account_id = opts
                    .get("account_id")
                    .cloned()
                    .or(host_account)
                    .unwrap_or_default();
                Self::new(BackendConfig::R2 {
                    bucket,
                    account_id,
                    access_key_id: opts.get("access_key_id").cloned(),
                    secret_access_key: opts.get("secret_access_key").cloned(),
                    jurisdiction: opts.get("jurisdiction").cloned(),
                    endpoint: opts.get("endpoint").cloned(),
                    allow_http: opts.get("allow_http").is_some_and(|v| v == "true"),
                    tls_profile,
                    timeouts,
                })
            }
            "oci" => {
                let raw_host = parsed.host_str().unwrap_or_default();
                let (bucket, host_ns) = if !parsed.username().is_empty() {
                    (parsed.username().to_string(), Some(raw_host.to_string()))
                } else {
                    match raw_host.split_once('@') {
                        Some((b, ns)) => (b.to_string(), Some(ns.to_string())),
                        None => (raw_host.to_string(), None),
                    }
                };
                let namespace = opts
                    .get("namespace")
                    .cloned()
                    .or(host_ns)
                    .unwrap_or_else(|| "default_ns".to_string());
                let region = opts
                    .get("region")
                    .cloned()
                    .unwrap_or_else(|| "us-ashburn-1".to_string());
                let credentials = match (
                    opts.get("tenancy_ocid"),
                    opts.get("user_ocid"),
                    opts.get("fingerprint"),
                    opts.get("private_key_pem"),
                ) {
                    (Some(t), Some(u), Some(fp), Some(pem)) => {
                        if t.trim().is_empty()
                            || u.trim().is_empty()
                            || fp.trim().is_empty()
                            || pem.trim().is_empty()
                        {
                            return Err(StorageError::InvalidInput(
                                "OCI Cavage credentials (tenancy_ocid, user_ocid, fingerprint, private_key_pem) must not be empty"
                                    .to_string(),
                            ));
                        }
                        Some(OciCavageCredentials {
                            tenancy_ocid: t.clone(),
                            user_ocid: u.clone(),
                            fingerprint: fp.clone(),
                            private_key_pem: pem.clone(),
                        })
                    }
                    (None, None, None, None) => None,
                    _ => {
                        return Err(StorageError::InvalidInput(
                            "incomplete OCI Cavage credentials: tenancy_ocid, user_ocid, fingerprint, and private_key_pem must all be provided together"
                                .to_string(),
                        ));
                    }
                };
                let explicit_allow_http = opts.get("allow_http").is_some_and(|v| v == "true");
                let store = Arc::new(OciObjectStore::new_with_allow_http(
                    namespace,
                    bucket,
                    region,
                    opts.get("endpoint").cloned(),
                    credentials,
                    explicit_allow_http,
                    tls_profile,
                    timeouts,
                )?);
                Ok(Self {
                    inner: Arc::clone(&store) as Arc<dyn ObjectStore>,
                    local_fs: None,
                    scheme: Cow::Borrowed("oci"),
                    memory_backed: false,
                    supports_atomic_rename: true,
                    local_metadata: None,
                    gcs_compose: None,
                    azure_udk: None,
                    oci_store: Some(store),
                })
            }
            "gs" | "gcs" => {
                let bucket = parsed.host_str().unwrap_or_default().to_string();
                let skip_signature = opts.get("skip_signature").is_some_and(|v| v == "true");
                let allow_ambient_adc = !opts
                    .get("allow_ambient_adc")
                    .is_some_and(|v| v.eq_ignore_ascii_case("false") || v == "0");
                let credential_cache = external_token_cache.or_else(|| {
                    if skip_signature {
                        None
                    } else {
                        GcpTokenCache::from_options(&opts, crate::gcp_auth::GCS_OAUTH_SCOPES)
                            .map(SharedGcpTokenCacheHandle::from_arc)
                    }
                });
                Self::new(BackendConfig::Gcs {
                    bucket,
                    service_account_path: opts.get("service_account_path").cloned(),
                    service_account_key: opts.get("service_account_key").cloned(),
                    application_credentials_path: opts
                        .get("application_credentials_path")
                        .or_else(|| opts.get("application_credentials"))
                        .cloned(),
                    access_token: opts
                        .get("access_token")
                        .or_else(|| opts.get("bearer_token"))
                        .cloned(),
                    credential_cache,
                    quota_project_id: opts.get("quota_project_id").cloned(),
                    kms_key_name: opts.get("kms_key_name").cloned(),
                    endpoint: opts
                        .get("endpoint")
                        .or_else(|| opts.get("base_url"))
                        .cloned(),
                    allow_http: opts.get("allow_http").is_some_and(|v| v == "true"),
                    skip_signature,
                    allow_ambient_adc,
                    tls_profile,
                    timeouts,
                })
            }
            "az" | "azure" | "abfs" | "abfss" | "wasb" | "wasbs" | "adl" => {
                let raw_host = parsed.host_str().unwrap_or_default();
                let (container, host_account) = if parsed.scheme() == "adl" {
                    let acct = raw_host
                        .split('.')
                        .next()
                        .filter(|s| !s.is_empty())
                        .map(str::to_string);
                    let cnt = if !parsed.username().is_empty() {
                        percent_decode_strict(parsed.username())
                            .map(Cow::into_owned)
                            .unwrap_or_else(|_| parsed.username().to_string())
                    } else {
                        let first_segment = parsed
                            .path()
                            .split('/')
                            .find(|seg| !seg.is_empty())
                            .ok_or_else(|| {
                                StorageError::InvalidUrl(
                                    redact_url_for_error(url_str),
                                    "adl:// URL must include a container as the first path segment"
                                        .to_string(),
                                )
                            })?;
                        percent_decode_strict(first_segment)
                            .map(Cow::into_owned)
                            .unwrap_or_else(|_| first_segment.to_string())
                    };
                    (cnt, acct)
                } else if !parsed.username().is_empty() {
                    let decoded_container = percent_decode_strict(parsed.username())
                        .map(Cow::into_owned)
                        .unwrap_or_else(|_| parsed.username().to_string());
                    let acct = raw_host
                        .split('.')
                        .next()
                        .filter(|s| !s.is_empty())
                        .map(str::to_string);
                    (decoded_container, acct)
                } else {
                    (raw_host.to_string(), None)
                };
                let endpoint = opts.get("endpoint").cloned();
                let token_endpoint = opts.get("azure_token_endpoint").cloned();
                let explicit_allow_http = opts.get("allow_http").is_some_and(|v| v == "true");
                let is_http = endpoint.as_deref().is_some_and(is_http_endpoint);
                let allow_http = explicit_allow_http
                    || (is_http && endpoint.as_deref().is_some_and(url_is_local_endpoint));
                if is_http && !allow_http {
                    return Err(StorageError::InvalidInput(format!(
                        "cleartext http:// Azure endpoint `{}` requires allow_http='true'",
                        redact_url_for_error(endpoint.as_deref().unwrap_or_default())
                    )));
                }
                if let Some(ref tep) = token_endpoint {
                    validate_tls_profile_endpoint(
                        tls_profile,
                        explicit_allow_http,
                        Some(tep.as_str()),
                    )?;
                    if is_http_endpoint(tep) && !explicit_allow_http && !url_is_local_endpoint(tep)
                    {
                        return Err(StorageError::InvalidInput(format!(
                            "cleartext http:// Azure token_endpoint `{}` requires allow_http='true'",
                            redact_url_for_error(tep)
                        )));
                    }
                }
                Self::new(BackendConfig::Azure {
                    container,
                    account: opts.get("account").cloned().or(host_account),
                    access_key: opts.get("access_key").cloned(),
                    sas_token: opts.get("sas_token").cloned(),
                    tenant_id: opts.get("tenant_id").cloned(),
                    client_id: opts.get("client_id").cloned(),
                    client_secret: opts.get("client_secret").cloned(),
                    endpoint,
                    token_endpoint,
                    allow_http,
                    tls_profile,
                    timeouts,
                })
            }
            "http" | "https" => {
                let explicit_allow_http = opts.get("allow_http").is_some_and(|v| v == "true");
                let allow_http = explicit_allow_http
                    || (parsed.scheme() == "http" && url_is_local_endpoint(url_str));
                if parsed.scheme() == "http" && !allow_http {
                    return Err(StorageError::InvalidInput(format!(
                        "cleartext http:// storage URL `{}` requires allow_http='true'",
                        redact_url_for_error(url_str)
                    )));
                }
                Self::new(BackendConfig::Http {
                    url: url_str.to_string(),
                    allow_http,
                    headers: parse_http_headers_from_options(&opts)?,
                    tls_profile,
                    timeouts,
                })
            }
            other => Err(StorageError::InvalidUrl(
                redact_url_for_error(url_str),
                format!("unsupported storage URL scheme '{other}'"),
            )),
        }
    }

    pub fn with_store(inner: Arc<dyn ObjectStore>, scheme: impl Into<String>) -> Self {
        let scheme = scheme.into();
        let supports_atomic_rename = matches!(scheme.as_str(), "file" | "local" | "memory" | "oci");
        let local_metadata = if scheme == "file" {
            Some(Arc::new(RwLock::new(HashMap::new())))
        } else {
            None
        };
        Self {
            inner,
            local_fs: None,
            scheme: Cow::Owned(scheme),
            memory_backed: false,
            supports_atomic_rename,
            local_metadata,
            gcs_compose: None,
            azure_udk: None,
            oci_store: None,
        }
    }

    pub fn scheme(&self) -> &str {
        self.scheme.as_ref()
    }

    /// Return `true` when the active backend executes `rename` atomically.
    pub const fn supports_atomic_rename(&self) -> bool {
        self.supports_atomic_rename
    }

    /// Fetch or reuse a cached Azure Entra ID User Delegation Key covering `expires_in_secs` from `now_unix`.
    pub async fn get_azure_user_delegation_key(
        &self,
        expires_in_secs: u64,
        now_unix: i64,
    ) -> Result<AzureUserDelegationKey, StorageError> {
        validate_expires_in_secs(expires_in_secs).map_err(StorageError::from)?;
        let Some(ref cache) = self.azure_udk else {
            return Err(StorageError::InvalidInput(
                "Azure Entra ID credentials are required for User Delegation SAS signing"
                    .to_string(),
            ));
        };
        let min_valid_until = now_unix
            .checked_add(expires_in_secs as i64)
            .ok_or_else(|| {
                StorageError::InvalidInput("Azure User Delegation Key expiry overflow".to_string())
            })?;
        cache
            .get_or_refresh_key(min_valid_until, now_unix)
            .await
            .map_err(StorageError::from)
    }

    /// Sign an `sv=2022-11-02` Azure Blob User Delegation SAS URL using this store's Entra ID UDK cache.
    pub async fn sign_azure_user_delegation_sas(
        &self,
        method: &str,
        blob_path: &str,
        expires_in_secs: u64,
        now_unix: i64,
    ) -> Result<String, StorageError> {
        let Some(ref cache) = self.azure_udk else {
            return Err(StorageError::InvalidInput(
                "Azure Entra ID credentials are required for User Delegation SAS signing"
                    .to_string(),
            ));
        };
        cache
            .sign_sas_url(method, blob_path, expires_in_secs, now_unix)
            .await
            .map_err(StorageError::from)
    }

    /// Create a dynamic object-scoped, time-bounded OCI Pre-Authenticated Request (PAR) on this store.
    pub async fn create_oci_par(
        &self,
        object_path: &str,
        access_type: OciParAccessType,
        expires_in_secs: u64,
        now_unix: i64,
        name: Option<&str>,
    ) -> Result<OciParResult, StorageError> {
        let Some(ref oci) = self.oci_store else {
            return Err(StorageError::InvalidInput(
                "create_oci_par is only supported for OCI stores".to_string(),
            ));
        };
        oci.create_par(object_path, access_type, expires_in_secs, now_unix, name)
            .await
    }

    pub async fn put(&self, path: &str, data: Bytes) -> Result<StoredObjectMeta, StorageError> {
        self.put_opts(path, data, PutConditionalOptions::default())
            .await
    }

    pub const fn is_memory(&self) -> bool {
        self.memory_backed
    }

    /// Write a default memory object, returning `None` only for other backends.
    pub fn try_put_memory_sync(
        &self,
        path: &str,
        data: Bytes,
    ) -> Option<Result<StoredObjectMeta, StorageError>> {
        if !self.is_memory() {
            return None;
        }
        Some(validate_object_path(path).and_then(|location| {
            let size = data.len() as u64;
            let result = poll_inline(self.inner.put(&location, PutPayload::from(data)))?;
            Ok(StoredObjectMeta {
                path: location.to_string(),
                size,
                last_modified: chrono::Utc::now().to_rfc3339(),
                etag: result.e_tag,
                version: result.version,
                content_type: None,
                attributes: HashMap::new(),
                sha256: None,
                crc32c: None,
                md5: None,
            })
        }))
    }

    /// Read a byte range from memory without entering Tokio.
    pub fn try_get_range_memory_sync(
        &self,
        path: &str,
        offset: u64,
        length: u64,
    ) -> Option<Result<Bytes, StorageError>> {
        self.is_memory()
            .then(|| poll_inline(self.get_range(path, offset, length)))
    }

    /// Read a memory object without entering Tokio.
    pub fn try_get_memory_sync(&self, path: &str) -> Option<Result<Bytes, StorageError>> {
        self.is_memory().then(|| poll_inline(self.get(path)))
    }

    /// Read memory object metadata without entering Tokio.
    pub fn try_head_memory_sync(
        &self,
        path: &str,
    ) -> Option<Result<StoredObjectMeta, StorageError>> {
        self.is_memory().then(|| poll_inline(self.head(path)))
    }

    /// Check memory object existence without entering Tokio.
    pub fn try_exists_memory_sync(&self, path: &str) -> Option<Result<bool, StorageError>> {
        self.is_memory().then(|| poll_inline(self.exists(path)))
    }

    /// Delete a memory object without entering Tokio.
    pub fn try_delete_memory_sync(&self, path: &str) -> Option<Result<(), StorageError>> {
        self.is_memory().then(|| poll_inline(self.delete(path)))
    }

    /// List memory objects matching `prefix` without entering Tokio.
    pub fn try_list_memory_sync(
        &self,
        prefix: Option<&str>,
    ) -> Option<Result<Vec<StoredObjectMeta>, StorageError>> {
        self.is_memory().then(|| poll_inline(self.list(prefix)))
    }

    /// Validate an object path using the engine's normalization rules.
    #[cfg(feature = "pyo3")]
    pub(crate) fn validate_path(path: &str) -> Result<(), StorageError> {
        validate_object_path(path).map(|_| ())
    }

    /// Validate `path` and verify `bytes` against `expected_sha256`.
    #[cfg(feature = "pyo3")]
    pub(crate) fn verify_sha256(
        path: &str,
        bytes: Bytes,
        expected_sha256: &str,
    ) -> Result<Bytes, StorageError> {
        let location = validate_object_path(path)?;
        verify_sha256_bytes(&location, bytes, expected_sha256)
    }

    // LocalFileSystem performs file I/O inline outside a Tokio context. Polling
    // its own read path keeps metadata, range validation and errors identical.
    fn can_read_local_inline(&self) -> bool {
        self.local_fs.is_some() && tokio::runtime::Handle::try_current().is_err()
    }

    /// Read a local file on the calling thread when outside a Tokio runtime.
    pub fn try_get_local_sync(&self, path: &str) -> Option<Result<Bytes, StorageError>> {
        self.can_read_local_inline()
            .then(|| poll_inline(self.get(path)))
    }

    /// Read a local file range on the calling thread when outside a Tokio runtime.
    pub fn try_get_range_local_sync(
        &self,
        path: &str,
        offset: u64,
        length: u64,
    ) -> Option<Result<Bytes, StorageError>> {
        self.can_read_local_inline()
            .then(|| poll_inline(self.get_range(path, offset, length)))
    }

    async fn verify_existing_etag(
        &self,
        location: &StorePath,
        expected: &str,
    ) -> Result<object_store::ObjectMeta, StorageError> {
        match self.inner.head(location).await {
            Ok(existing) if existing.e_tag.as_deref() == Some(expected) => Ok(existing),
            Ok(existing) => Err(StorageError::Precondition {
                path: location.to_string(),
                message: format!(
                    "ETag mismatch: expected {expected:?}, got {:?}",
                    existing.e_tag
                ),
            }),
            Err(object_store::Error::NotFound { .. }) => Err(StorageError::Precondition {
                path: location.to_string(),
                message: "object does not exist for if_match update".to_string(),
            }),
            Err(err) => Err(err.into()),
        }
    }

    fn update_local_metadata(
        &self,
        key: &str,
        content_type: Option<String>,
        attributes: HashMap<String, String>,
    ) {
        let Some(ref registry) = self.local_metadata else {
            return;
        };
        if content_type.is_some() || !attributes.is_empty() {
            registry
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .insert(key.to_string(), (content_type, attributes));
        } else {
            let needs_remove = registry
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .contains_key(key);
            if needs_remove {
                registry
                    .write()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(key);
            }
        }
    }

    fn resolve_kms_override(
        &self,
        kms_key_name: Option<&str>,
    ) -> Result<Option<GcsKmsKeyOverride>, StorageError> {
        let Some(raw) = kms_key_name else {
            return Ok(None);
        };
        if self.scheme != "gs" {
            return Err(StorageError::InvalidInput(format!(
                "kms_key_name is only supported for GCS stores, not '{}'",
                self.scheme
            )));
        }
        Ok(Some(GcsKmsKeyOverride(validate_kms_key_name(raw)?)))
    }

    pub async fn put_opts(
        &self,
        path: &str,
        data: Bytes,
        opts: PutConditionalOptions,
    ) -> Result<StoredObjectMeta, ObjectStoreError> {
        let location = validate_object_path(path)?;
        let kms_override = self.resolve_kms_override(opts.kms_key_name.as_deref())?;
        let mut digests = DigestAccumulator::from_options(&opts)?;
        let create_only = opts.if_not_exists || opts.if_none_match.as_deref() == Some("*");
        if create_only && opts.if_match.is_some() {
            return Err(StorageError::InvalidInput(
                "cannot combine if_not_exists or if_none_match='*' with if_match".to_string(),
            ));
        }
        digests.update(&data);
        let receipts = digests.finalize_and_verify(location.as_ref())?;

        let mode = if create_only {
            PutMode::Create
        } else if let Some(ref etag) = opts.if_match {
            if self.scheme == "gs" {
                let trimmed = etag.trim();
                if !trimmed.is_empty() && trimmed.bytes().all(|b| b.is_ascii_digit()) {
                    PutMode::Update(UpdateVersion {
                        e_tag: None,
                        version: Some(trimmed.to_string()),
                    })
                } else {
                    let existing = self.verify_existing_etag(&location, etag).await?;
                    let Some(ver) = existing.version else {
                        return Err(StorageError::Precondition {
                            path: location.to_string(),
                            message: "GCS object has no generation version for conditional update"
                                .to_string(),
                        });
                    };
                    PutMode::Update(UpdateVersion {
                        e_tag: None,
                        version: Some(ver),
                    })
                }
            } else {
                PutMode::Update(UpdateVersion {
                    e_tag: Some(etag.clone()),
                    version: None,
                })
            }
        } else if let Some(ref none_etag) = opts.if_none_match {
            match self.inner.head(&location).await {
                Ok(existing) if existing.e_tag.as_deref() == Some(none_etag.as_str()) => {
                    return Err(StorageError::Precondition {
                        path: location.to_string(),
                        message: format!("If-None-Match matched existing ETag {none_etag}"),
                    });
                }
                Ok(_) | Err(object_store::Error::NotFound { .. }) => PutMode::Overwrite,
                Err(err) => return Err(err.into()),
            }
        } else {
            PutMode::Overwrite
        };

        let size = data.len() as u64;
        let store_attrs = build_store_attributes(opts.content_type.as_deref(), &opts.attributes);
        let mut put_options = PutOptions {
            mode: mode.clone(),
            attributes: store_attrs,
            ..Default::default()
        };
        if let Some(ov) = kms_override {
            put_options.extensions.insert(ov);
        }

        let result = match self
            .inner
            .put_opts(&location, PutPayload::from(data.clone()), put_options)
            .await
        {
            Ok(res) => res,
            Err(object_store::Error::NotImplemented { .. }) if self.scheme == "file" => {
                if let PutMode::Update(ref uv) = mode {
                    let expected = uv.e_tag.as_deref().unwrap_or("");
                    let _ = self.verify_existing_etag(&location, expected).await?;
                    self.inner.put(&location, PutPayload::from(data)).await?
                } else {
                    self.inner
                        .put_opts(
                            &location,
                            PutPayload::from(data),
                            PutOptions {
                                mode,
                                ..Default::default()
                            },
                        )
                        .await?
                }
            }
            Err(err) => return Err(err.into()),
        };

        if self.local_metadata.is_some() {
            self.update_local_metadata(
                location.as_ref(),
                opts.content_type.clone(),
                opts.attributes.clone(),
            );
        }

        Ok(StoredObjectMeta {
            path: location.to_string(),
            size,
            last_modified: chrono::Utc::now().to_rfc3339(),
            etag: result.e_tag,
            version: result.version,
            content_type: opts.content_type,
            attributes: opts.attributes,
            sha256: receipts.sha256,
            crc32c: receipts.crc32c,
            md5: receipts.md5,
        })
    }

    /// Upload a local file, streaming files over [`FILE_TRANSFER_CHUNK_SIZE`] as multipart parts.
    ///
    /// Small files take one `put`. Larger files are read in `8 MiB` chunks handed to a
    /// multipart session without buffering the whole file; any read or upload error aborts the
    /// session before the error is returned.
    pub async fn put_file(
        &self,
        path: &str,
        file_path: &str,
    ) -> Result<StoredObjectMeta, StorageError> {
        self.put_file_opts(path, file_path, PutConditionalOptions::default())
            .await
    }

    pub async fn put_file_opts(
        &self,
        path: &str,
        file_path: &str,
        opts: PutConditionalOptions,
    ) -> Result<StoredObjectMeta, StorageError> {
        let _ = validate_object_path(path)?;
        opts.validate_expected_digests()?;
        let _ = self.resolve_kms_override(opts.kms_key_name.as_deref())?;
        let size = tokio::fs::metadata(file_path).await?.len();
        if size <= FILE_TRANSFER_CHUNK_SIZE as u64 {
            let raw = tokio::fs::read(file_path).await?;
            return self.put_opts(path, Bytes::from(raw), opts).await;
        }
        let mut file = tokio::fs::File::open(file_path).await?;
        let mut session = self.create_multipart(path, opts).await?;
        let uploaded = async {
            Self::stream_file_into_session(&mut file, &mut session).await?;
            session.complete_with_meta().await
        }
        .await;
        if uploaded.is_err() {
            let _ = session.abort().await;
        }
        uploaded
    }

    /// Download an object to `file_path` atomically.
    ///
    /// Chunks stream into a sibling `.{name}.{pid}.{seq}.part` file that is flushed, synced via
    /// `sync_all`, and renamed over `file_path` only after the full payload arrives, so readers
    /// never observe a partial file. On Unix, the destination parent directory is synced after the
    /// rename. A drop guard unlinks the `.part` file on any error and when the future is cancelled
    /// mid-transfer. Parent directories are created.
    pub async fn get_file(
        &self,
        path: &str,
        file_path: &str,
    ) -> Result<StoredObjectMeta, StorageError> {
        self.get_file_inner(path, file_path, None).await
    }

    pub async fn get_file_verified(
        &self,
        path: &str,
        dest: &str,
        expected_sha256: &str,
    ) -> Result<StoredObjectMeta, StorageError> {
        self.get_file_inner(path, dest, Some(expected_sha256)).await
    }

    async fn get_file_inner(
        &self,
        path: &str,
        file_path: &str,
        expected_sha256: Option<&str>,
    ) -> Result<StoredObjectMeta, StorageError> {
        let location = validate_object_path(path)?;
        if let Some(expected) = expected_sha256 {
            validate_expected_hex("expected_sha256", expected, 64)?;
        }
        let target = FsPath::new(file_path);
        let file_name = target.file_name().ok_or_else(|| {
            StorageError::InvalidInput(format!(
                "destination file path '{file_path}' has no file name"
            ))
        })?;
        let parent = target
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .map_or_else(|| PathBuf::from("."), FsPath::to_path_buf);
        let result = self.inner.get(&location).await?;
        let mut meta =
            StoredObjectMeta::from_meta_and_attributes(result.meta.clone(), &result.attributes);
        self.merge_local_metadata(&location, &mut meta);
        tokio::fs::create_dir_all(&parent).await?;
        let mut part = PartFileGuard {
            path: parent.join(format!(
                ".{}.{}.{}.part",
                file_name.to_string_lossy(),
                std::process::id(),
                PART_FILE_SEQ.fetch_add(1, Ordering::Relaxed)
            )),
            armed: true,
        };
        let computed_sha256 =
            Self::write_stream_to_file(result.into_stream(), &part.path, expected_sha256.is_some())
                .await?;
        if let (Some(expected), Some(actual)) = (expected_sha256, computed_sha256) {
            if actual != expected {
                let _ = tokio::fs::remove_file(&part.path).await;
                part.armed = false;
                return Err(StorageError::Integrity {
                    path: location.to_string(),
                    algorithm: "sha256",
                    expected: expected.to_string(),
                    actual,
                });
            }
            meta.sha256 = Some(actual);
        }
        tokio::fs::rename(&part.path, target).await?;
        part.armed = false;
        #[cfg(unix)]
        {
            let dir = tokio::fs::File::open(&parent).await?;
            dir.sync_all().await?;
        }
        Ok(meta)
    }

    /// Download `(key, file_path)` pairs with at most `concurrency` transfers in flight.
    ///
    /// Results follow input order. After the first failure no new transfers start. On failure or
    /// cancellation, destinations that did not exist before the call and were written by it are
    /// unlinked; pre-existing destinations that were successfully replaced stay replaced.
    pub async fn get_files(
        &self,
        pairs: Vec<(String, String)>,
        concurrency: usize,
    ) -> Result<Vec<StoredObjectMeta>, StorageError> {
        if concurrency == 0 {
            return Err(StorageError::InvalidInput(
                "concurrency must be >= 1".to_string(),
            ));
        }
        let destinations: Vec<String> = pairs.iter().map(|pair| pair.1.clone()).collect();
        let fresh: std::collections::HashSet<String> = futures_util::stream::iter(destinations)
            .map(|file_path| async move {
                let existed = tokio::fs::try_exists(&file_path).await.unwrap_or(true);
                (!existed).then_some(file_path)
            })
            .buffer_unordered(concurrency)
            .filter_map(std::future::ready)
            .collect()
            .await;
        let mut created = CreatedFilesGuard {
            created: std::sync::Mutex::new(Vec::new()),
            armed: true,
        };
        let created_ref = &created;
        let fresh_ref = &fresh;
        let outcomes = Self::run_file_batch(pairs, concurrency, |key, file_path| async move {
            let meta = self.get_file(&key, &file_path).await?;
            if fresh_ref.contains(&file_path) {
                created_ref.record(&file_path);
            }
            Ok(meta)
        })
        .await?;
        if !outcomes.iter().any(|(_, o)| matches!(o, Some(Err(_)))) {
            created.armed = false;
        }
        Self::collect_batch_outcomes(outcomes)
    }

    /// Upload `(key, file_path)` pairs with at most `concurrency` transfers in flight.
    ///
    /// Results follow input order. After the first failure no new transfers start and the first
    /// error in input order is returned.
    pub async fn put_files(
        &self,
        pairs: Vec<(String, String)>,
        concurrency: usize,
    ) -> Result<Vec<StoredObjectMeta>, StorageError> {
        let outcomes = Self::run_file_batch(pairs, concurrency, |key, file_path| async move {
            self.put_file(&key, &file_path).await
        })
        .await?;
        Self::collect_batch_outcomes(outcomes)
    }

    pub async fn create_multipart(
        &self,
        path: &str,
        opts: PutConditionalOptions,
    ) -> Result<MultipartUploadSession, ObjectStoreError> {
        let location = validate_object_path(path)?;
        let kms_override = self.resolve_kms_override(opts.kms_key_name.as_deref())?;
        let digests = DigestAccumulator::from_options(&opts)?;
        let create_only = opts.if_not_exists || opts.if_none_match.as_deref() == Some("*");
        if create_only && opts.if_match.is_some() {
            return Err(StorageError::InvalidInput(
                "cannot combine if_not_exists or if_none_match='*' with if_match".to_string(),
            ));
        }

        let condition = if create_only {
            Some(MultipartCondition::CreateOnly)
        } else if let Some(ref etag) = opts.if_match {
            Some(MultipartCondition::IfMatch(etag.clone()))
        } else {
            opts.if_none_match
                .clone()
                .map(MultipartCondition::IfNoneMatch)
        };

        let store_attributes =
            build_store_attributes(opts.content_type.as_deref(), &opts.attributes);

        let upload: Box<dyn MultipartUpload> = match (condition.as_ref(), self.local_fs.as_ref()) {
            (Some(MultipartCondition::CreateOnly), Some(local_fs)) => {
                if self.exists(path).await? {
                    return Err(StorageError::AlreadyExists {
                        path: location.to_string(),
                        message: "object already exists".to_string(),
                    });
                }
                let dest = local_fs.path_to_filesystem(&location)?;
                Box::new(LocalCreateOnlyUpload::open(location.clone(), dest).await?)
            }
            (Some(MultipartCondition::CreateOnly), None) if self.scheme == "memory" => {
                if self.exists(path).await? {
                    return Err(StorageError::AlreadyExists {
                        path: location.to_string(),
                        message: "object already exists".to_string(),
                    });
                }
                Box::new(MemoryConditionalUpload::new(
                    Arc::clone(&self.inner),
                    location.clone(),
                    store_attributes,
                    PutMode::Create,
                ))
            }
            (Some(MultipartCondition::IfMatch(expected_etag)), _) if self.scheme == "memory" => {
                let _ = self.verify_existing_etag(&location, expected_etag).await?;
                Box::new(MemoryConditionalUpload::new(
                    Arc::clone(&self.inner),
                    location.clone(),
                    store_attributes,
                    PutMode::Update(UpdateVersion {
                        e_tag: Some(expected_etag.clone()),
                        version: None,
                    }),
                ))
            }
            (Some(cond), _) if self.scheme == "oci" => {
                let mut mp_opts = PutMultipartOptions {
                    attributes: store_attributes,
                    ..Default::default()
                };
                mp_opts.extensions.insert(cond.clone());
                self.inner.put_multipart_opts(&location, mp_opts).await?
            }
            (Some(_), _) => {
                return Err(StorageError::NotSupported(format!(
                    "atomic conditional multipart upload is not supported for '{}' backend",
                    self.scheme
                )));
            }
            (None, _) => {
                let mut mp_opts = PutMultipartOptions {
                    attributes: store_attributes,
                    ..Default::default()
                };
                if let Some(ov) = kms_override {
                    mp_opts.extensions.insert(ov);
                }
                match self.inner.put_multipart_opts(&location, mp_opts).await {
                    Ok(up) => up,
                    Err(object_store::Error::NotImplemented { .. }) if self.scheme == "file" => {
                        self.inner.put_multipart(&location).await?
                    }
                    Err(err) => return Err(err.into()),
                }
            }
        };

        let accumulator = if requires_uniform_part_size(&self.scheme) {
            Some(UniformPartAccumulator::new(R2_UNIFORM_PART_SIZE))
        } else {
            None
        };

        Ok(MultipartUploadSession {
            path: location.to_string(),
            upload: Some(upload),
            accumulator,
            digests,
            total_bytes: 0,
            flushed_part_sizes: Vec::new(),
            content_type: opts.content_type,
            attributes: opts.attributes,
            local_metadata: self.local_metadata.clone(),
            condition,
            had_error: false,
        })
    }

    pub async fn put_multipart(
        &self,
        path: &str,
        parts: Vec<Bytes>,
    ) -> Result<StoredObjectMeta, StorageError> {
        let mut session = self
            .create_multipart(path, PutConditionalOptions::default())
            .await?;
        if let Err(err) = session.write_chunks_concurrent(parts).await {
            let _ = session.abort().await;
            return Err(err);
        }
        session.complete_with_meta().await
    }

    pub async fn get(&self, path: &str) -> Result<Bytes, StorageError> {
        let location = validate_object_path(path)?;
        let result = self.inner.get(&location).await?;
        Ok(result.bytes().await?)
    }

    pub async fn get_verified(
        &self,
        path: &str,
        expected_sha256: &str,
    ) -> Result<Bytes, StorageError> {
        let location = validate_object_path(path)?;
        validate_expected_hex("expected_sha256", expected_sha256, 64)?;
        let result = self.inner.get(&location).await?;
        let bytes = result.bytes().await?;
        verify_sha256_bytes(&location, bytes, expected_sha256)
    }

    pub async fn get_stream(
        &self,
        path: &str,
    ) -> Result<BoxStream<'static, Result<Bytes, ObjectStoreError>>, ObjectStoreError> {
        let location = validate_object_path(path)?;
        let result = self.inner.get(&location).await?;
        Ok(result.into_stream().map_err(StorageError::from).boxed())
    }

    pub async fn get_stream_verified(
        &self,
        path: &str,
        expected_sha256: &str,
    ) -> Result<BoxStream<'static, Result<Bytes, StorageError>>, StorageError> {
        let location = validate_object_path(path)?;
        validate_expected_hex("expected_sha256", expected_sha256, 64)?;
        let result = self.inner.get(&location).await?;
        Ok(VerifyingStream {
            inner: result.into_stream(),
            path: location.to_string(),
            expected_sha256: expected_sha256.to_string(),
            hasher: Some(Sha256::new()),
        }
        .boxed())
    }

    pub async fn get_range(
        &self,
        path: &str,
        offset: u64,
        length: u64,
    ) -> Result<Bytes, StorageError> {
        let end = offset.checked_add(length).ok_or_else(|| {
            StorageError::InvalidInput("byte range offset + length overflow".to_string())
        })?;
        let location = validate_object_path(path)?;
        if length == 0 {
            let _ = self.inner.head(&location).await?;
            return Ok(Bytes::new());
        }
        Ok(self.inner.get_range(&location, offset..end).await?)
    }

    pub async fn get_range_verified(
        &self,
        path: &str,
        offset: u64,
        length: u64,
        expected_sha256: &str,
    ) -> Result<Bytes, StorageError> {
        validate_expected_hex("expected_sha256", expected_sha256, 64)?;
        let location = validate_object_path(path)?;
        let bytes = self.get_range(path, offset, length).await?;
        verify_sha256_bytes(&location, bytes, expected_sha256)
    }

    pub async fn head(&self, path: &str) -> Result<StoredObjectMeta, StorageError> {
        let location = validate_object_path(path)?;
        let result = self
            .inner
            .get_opts(
                &location,
                GetOptions {
                    head: true,
                    ..Default::default()
                },
            )
            .await?;
        let mut meta = StoredObjectMeta::from_meta_and_attributes(result.meta, &result.attributes);
        self.merge_local_metadata(&location, &mut meta);
        Ok(meta)
    }

    pub async fn exists(&self, path: &str) -> Result<bool, StorageError> {
        let location = validate_object_path(path)?;
        match self.inner.head(&location).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(err) => Err(err.into()),
        }
    }

    pub async fn delete(&self, path: &str) -> Result<(), StorageError> {
        let location = validate_object_path(path)?;
        self.inner.delete(&location).await?;
        if let Some(ref registry) = self.local_metadata {
            registry
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .remove(location.as_ref());
        }
        Ok(())
    }

    fn remove_local_metadata_for_not_found(
        &self,
        chunk: &[StorePath],
        reported_path: &str,
        registry: &LocalMetadataRegistry,
    ) {
        let trimmed = reported_path.trim_matches('/');
        let mut guard = registry.write().unwrap_or_else(|e| e.into_inner());
        if chunk.iter().any(|loc| loc.as_ref() == trimmed) {
            guard.remove(trimmed);
            return;
        }
        if let Some(ref local_fs) = self.local_fs {
            for loc in chunk {
                if local_fs
                    .path_to_filesystem(loc)
                    .is_ok_and(|fs_path| fs_path.to_string_lossy() == reported_path)
                {
                    guard.remove(loc.as_ref());
                    return;
                }
            }
        }
    }

    pub async fn delete_many(
        &self,
        paths: Vec<String>,
        batch_size: usize,
    ) -> Result<usize, StorageError> {
        if batch_size == 0 {
            return Err(StorageError::InvalidInput(
                "batch_size must be >= 1".to_string(),
            ));
        }
        let mut seen = std::collections::HashSet::with_capacity(paths.len());
        let mut unique_locations = Vec::with_capacity(paths.len());
        for raw in &paths {
            let location = validate_object_path(raw)?;
            if seen.insert(location.clone()) {
                unique_locations.push(location);
            }
        }
        if unique_locations.is_empty() {
            return Ok(0);
        }
        let mut processed = 0usize;
        let mut failures: Vec<String> = Vec::new();
        for chunk in unique_locations.chunks(batch_size) {
            let mut chunk_failures = 0usize;
            let owned_chunk: Vec<StorePath> = chunk.to_vec();
            let locations_stream: BoxStream<'static, object_store::Result<StorePath>> =
                futures_util::stream::iter(owned_chunk.into_iter().map(Ok)).boxed();
            let mut results = self.inner.delete_stream(locations_stream);
            while let Some(res) = results.next().await {
                match res {
                    Ok(loc) => {
                        processed += 1;
                        if let Some(ref registry) = self.local_metadata {
                            registry
                                .write()
                                .unwrap_or_else(|e| e.into_inner())
                                .remove(loc.as_ref());
                        }
                    }
                    Err(object_store::Error::NotFound { path, .. }) => {
                        processed += 1;
                        if let Some(ref registry) = self.local_metadata {
                            self.remove_local_metadata_for_not_found(chunk, &path, registry);
                        }
                    }
                    Err(err) => {
                        chunk_failures += 1;
                        failures.push(err.to_string());
                    }
                }
            }
            if chunk_failures == 0
                && let Some(ref registry) = self.local_metadata
            {
                let mut guard = registry.write().unwrap_or_else(|e| e.into_inner());
                for loc in chunk {
                    guard.remove(loc.as_ref());
                }
            }
        }
        if !failures.is_empty() {
            return Err(StorageError::ObjectStore(object_store::Error::Generic {
                store: "delete_many",
                source: Box::new(std::io::Error::other(format!(
                    "delete_many failed for {} item(s) after processing {} key(s) (retrying is safe because missing keys are ignored): {}",
                    failures.len(),
                    processed,
                    failures.join("; ")
                ))),
            }));
        }
        Ok(processed)
    }

    pub async fn delete_prefix(
        &self,
        prefix: &str,
        batch_size: usize,
    ) -> Result<usize, StorageError> {
        if batch_size == 0 {
            return Err(StorageError::InvalidInput(
                "batch_size must be >= 1".to_string(),
            ));
        }
        let trimmed = prefix.trim_matches('/');
        let normalized_prefix = if trimmed.is_empty() {
            None
        } else {
            let store_prefix = validate_object_path(trimmed)?;
            Some(format!("{}/", store_prefix.as_ref()))
        };
        let mut cursor: Option<String> = None;
        let mut total_deleted = 0usize;
        loop {
            let (page, next_cursor) = self
                .list_page(normalized_prefix.as_deref(), cursor.as_deref(), batch_size)
                .await?;
            let keys: Vec<String> = page
                .into_iter()
                .filter(|meta| match normalized_prefix.as_deref() {
                    Some(boundary) => meta.path.starts_with(boundary),
                    None => true,
                })
                .map(|meta| meta.path)
                .collect();
            if !keys.is_empty() {
                total_deleted += self.delete_many(keys, batch_size).await?;
            }
            if next_cursor.is_none() {
                break;
            }
            cursor = next_cursor;
        }
        Ok(total_deleted)
    }

    /// Copy `src` to `dst`; with `if_not_exists`, fail with `AlreadyExists` when `dst` exists.
    ///
    /// S3/B2 use conditional multipart completion; R2 uses its conditional copy header.
    /// Stores without native create-only copy on the `file` scheme fall back to an atomic
    /// create-only put of the source bytes.
    pub async fn copy(
        &self,
        src: &str,
        dst: &str,
        if_not_exists: bool,
    ) -> Result<(), StorageError> {
        let from = validate_object_path(src)?;
        let to = validate_object_path(dst)?;
        if if_not_exists {
            match self.inner.copy_if_not_exists(&from, &to).await {
                Ok(()) => {}
                Err(object_store::Error::NotImplemented { .. }) if self.scheme == "file" => {
                    let payload = self.inner.get(&from).await?.bytes().await?;
                    self.inner
                        .put_opts(
                            &to,
                            PutPayload::from(payload),
                            PutOptions {
                                mode: PutMode::Create,
                                ..Default::default()
                            },
                        )
                        .await?;
                }
                Err(
                    err @ (object_store::Error::AlreadyExists { .. }
                    | object_store::Error::Precondition { .. }),
                ) => {
                    return Err(StorageError::AlreadyExists {
                        path: dst.to_string(),
                        message: err.to_string(),
                    });
                }
                Err(err) => return Err(err.into()),
            }
        } else {
            self.inner.copy(&from, &to).await?;
        }
        if let Some(ref registry) = self.local_metadata {
            let mut guard = registry.write().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = guard.get(from.as_ref()).cloned() {
                guard.insert(to.to_string(), entry);
            } else {
                guard.remove(to.as_ref());
            }
        }
        Ok(())
    }

    pub async fn rename(
        &self,
        src: &str,
        dst: &str,
        if_not_exists: bool,
    ) -> Result<(), ObjectStoreError> {
        self.rename_with_options(src, dst, if_not_exists, false)
            .await
    }

    pub async fn rename_with_options(
        &self,
        from: &str,
        to: &str,
        if_not_exists: bool,
        atomic_only: bool,
    ) -> Result<(), StorageError> {
        if atomic_only && !self.supports_atomic_rename() {
            return Err(StorageError::InvalidInput(format!(
                "atomic rename is not supported for '{}' backend (pass atomic_only=false to allow copy+delete fallback)",
                self.scheme
            )));
        }
        let from_path = validate_object_path(from)?;
        let to_path = validate_object_path(to)?;
        if if_not_exists {
            match self.inner.rename_if_not_exists(&from_path, &to_path).await {
                Ok(()) => {}
                Err(
                    err @ (object_store::Error::AlreadyExists { .. }
                    | object_store::Error::Precondition { .. }),
                ) => {
                    return Err(StorageError::AlreadyExists {
                        path: to.to_string(),
                        message: err.to_string(),
                    });
                }
                Err(err) => return Err(err.into()),
            }
        } else {
            if from_path == to_path {
                self.inner.head(&from_path).await?;
                return Ok(());
            }
            self.inner.rename(&from_path, &to_path).await?;
        }
        if let Some(ref registry) = self.local_metadata {
            let mut guard = registry.write().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = guard.remove(from_path.as_ref()) {
                guard.insert(to_path.to_string(), entry);
            } else if from_path != to_path {
                guard.remove(to_path.as_ref());
            }
        }
        Ok(())
    }

    pub async fn list(&self, prefix: Option<&str>) -> Result<Vec<StoredObjectMeta>, StorageError> {
        let store_prefix = validate_optional_prefix(prefix)?;
        let stream = self.inner.list(store_prefix.as_ref());
        let metas: Vec<object_store::ObjectMeta> = stream.try_collect().await?;
        let mut items: Vec<StoredObjectMeta> =
            metas.into_iter().map(StoredObjectMeta::from).collect();
        items.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(items)
    }

    pub async fn list_page(
        &self,
        prefix: Option<&str>,
        offset: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<StoredObjectMeta>, Option<String>), ObjectStoreError> {
        if limit == 0 {
            return Err(StorageError::InvalidInput("limit must be >= 1".to_string()));
        }
        let store_prefix = validate_optional_prefix(prefix)?;
        let offset_path = match offset {
            Some(o) if !o.is_empty() => Some(validate_object_path(o)?),
            _ => None,
        };

        if self.scheme == "file" {
            let mut all = self.list(prefix).await?;
            if let Some(ref off) = offset_path {
                let off_str = off.as_ref();
                all.retain(|item| item.path.as_str() > off_str);
            }
            let next_cursor = if all.len() > limit {
                all.truncate(limit);
                all.last().map(|m| m.path.clone())
            } else {
                None
            };
            return Ok((all, next_cursor));
        }

        let mut stream = match offset_path.as_ref() {
            Some(off) => self.inner.list_with_offset(store_prefix.as_ref(), off),
            None => self.inner.list(store_prefix.as_ref()),
        };
        let mut page = Vec::with_capacity(limit.min(1024) + 1);
        while page.len() <= limit {
            match stream.try_next().await? {
                Some(meta) => page.push(StoredObjectMeta::from(meta)),
                None => break,
            }
        }
        let next_cursor = if page.len() > limit {
            page.truncate(limit);
            page.last().map(|m| m.path.clone())
        } else {
            None
        };
        Ok((page, next_cursor))
    }

    pub async fn list_with_delimiter(
        &self,
        prefix: Option<&str>,
    ) -> Result<(Vec<StoredObjectMeta>, Vec<String>), ObjectStoreError> {
        let store_prefix = validate_optional_prefix(prefix)?;
        let res = self
            .inner
            .list_with_delimiter(store_prefix.as_ref())
            .await?;
        let mut objects: Vec<StoredObjectMeta> = res
            .objects
            .into_iter()
            .map(StoredObjectMeta::from)
            .collect();
        objects.sort_by(|a, b| a.path.cmp(&b.path));
        let mut prefixes: Vec<String> = res
            .common_prefixes
            .into_iter()
            .map(|p| p.as_ref().trim_end_matches('/').to_string())
            .collect();
        prefixes.sort();
        prefixes.dedup();
        Ok((objects, prefixes))
    }

    /// Concatenate `sources` in order into `dst`.
    ///
    /// On `gs` stores this uses the GCS JSON `compose` API, folding more than
    /// [`super::gcs_compose::GCS_COMPOSE_MAX_SOURCES`] inputs in layers through `{dst}.compose-{unique}-{idx:04}`
    /// temporary objects, where `unique` is the process id plus a per-call sequence in hex.
    /// Temporaries are always deleted afterwards, even when a fold fails or the call is
    /// cancelled. The returned metadata comes from a `head` of `dst` so its `etag` matches
    /// `head` and conditional `put_opts`. Other stores stream each source sequentially into one
    /// multipart upload in 8 MiB parts, aborting it on error or cancellation.
    pub async fn compose(
        &self,
        sources: Vec<String>,
        dst: &str,
        content_type: Option<String>,
    ) -> Result<StoredObjectMeta, StorageError> {
        if sources.is_empty() {
            return Err(StorageError::InvalidInput(
                "compose requires at least one source object".to_string(),
            ));
        }
        let source_keys = sources
            .iter()
            .map(|src| validate_object_path(src).map(|p| p.to_string()))
            .collect::<Result<Vec<_>, _>>()?;
        let dst_key = validate_object_path(dst)?.to_string();
        match self.gcs_compose.clone() {
            Some(ctx) => {
                self.gcs_compose_tree(&ctx, source_keys, &dst_key, content_type)
                    .await
            }
            None => {
                self.multipart_compose(&source_keys, &dst_key, content_type)
                    .await
            }
        }
    }

    fn merge_local_metadata(&self, location: &StorePath, meta: &mut StoredObjectMeta) {
        if meta.content_type.is_some() && !meta.attributes.is_empty() {
            return;
        }
        if let Some(ref registry) = self.local_metadata
            && let Some((ct, attrs)) = registry
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .get(location.as_ref())
                .cloned()
        {
            if meta.content_type.is_none() {
                meta.content_type = ct;
            }
            if meta.attributes.is_empty() {
                meta.attributes = attrs;
            }
        }
    }

    async fn stream_file_into_session(
        file: &mut tokio::fs::File,
        session: &mut MultipartUploadSession,
    ) -> Result<(), StorageError> {
        let mut buf = BytesMut::with_capacity(FILE_TRANSFER_CHUNK_SIZE);
        loop {
            buf.reserve(FILE_TRANSFER_CHUNK_SIZE);
            while buf.len() < FILE_TRANSFER_CHUNK_SIZE {
                let remaining = FILE_TRANSFER_CHUNK_SIZE - buf.len();
                if file.read_buf(&mut (&mut buf).limit(remaining)).await? == 0 {
                    break;
                }
            }
            if buf.is_empty() {
                return Ok(());
            }
            let full = buf.len() == FILE_TRANSFER_CHUNK_SIZE;
            session.write_chunk(buf.split().freeze()).await?;
            if !full {
                return Ok(());
            }
        }
    }

    async fn write_stream_to_file(
        mut stream: BoxStream<'static, object_store::Result<Bytes>>,
        part_path: &FsPath,
        compute_sha256: bool,
    ) -> Result<Option<String>, StorageError> {
        let file = tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(part_path)
            .await?;
        let mut writer = tokio::io::BufWriter::with_capacity(1024 * 1024, file);
        let mut hasher = compute_sha256.then(Sha256::new);
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            if let Some(ref mut h) = hasher {
                h.update(&chunk);
            }
            writer.write_all(&chunk).await?;
        }
        writer.flush().await?;
        writer.get_ref().sync_all().await?;
        Ok(hasher.map(|h| hex::encode(h.finalize())))
    }

    /// Run `op` over `pairs` with bounded concurrency, returning outcomes in input order.
    ///
    /// Each entry pairs the local file path with `None` when the item was skipped because an
    /// earlier item had already failed.
    async fn run_file_batch<F, Fut>(
        pairs: Vec<(String, String)>,
        concurrency: usize,
        op: F,
    ) -> Result<Vec<BatchOutcome>, StorageError>
    where
        F: Fn(String, String) -> Fut,
        Fut: std::future::Future<Output = Result<StoredObjectMeta, StorageError>>,
    {
        if concurrency == 0 {
            return Err(StorageError::InvalidInput(
                "concurrency must be >= 1".to_string(),
            ));
        }
        let failed = AtomicBool::new(false);
        let failed_ref = &failed;
        let op_ref = &op;
        let mut outcomes: Vec<(usize, BatchOutcome)> =
            futures_util::stream::iter(pairs.into_iter().enumerate())
                .map(|(idx, (key, file_path))| async move {
                    if failed_ref.load(Ordering::Acquire) {
                        return (idx, (file_path, None));
                    }
                    let outcome = op_ref(key, file_path.clone()).await;
                    if outcome.is_err() {
                        failed_ref.store(true, Ordering::Release);
                    }
                    (idx, (file_path, Some(outcome)))
                })
                .buffer_unordered(concurrency)
                .collect()
                .await;
        outcomes.sort_unstable_by_key(|(idx, _)| *idx);
        Ok(outcomes.into_iter().map(|(_, outcome)| outcome).collect())
    }

    /// Return metadata in input order, or the first error in input order.
    ///
    /// Skipped items only exist after a failure, so dropping them never hides a missing result.
    fn collect_batch_outcomes(
        outcomes: Vec<BatchOutcome>,
    ) -> Result<Vec<StoredObjectMeta>, StorageError> {
        outcomes
            .into_iter()
            .filter_map(|(_, outcome)| outcome)
            .collect()
    }

    /// Stream `sources` sequentially into one multipart upload at `dst`.
    ///
    /// Network chunks are re-framed into [`FILE_TRANSFER_CHUNK_SIZE`] parts so many small source
    /// chunks never become many tiny parts. Errors abort the upload inline; cancellation aborts it
    /// through the session's drop handler.
    async fn multipart_compose(
        &self,
        sources: &[String],
        dst: &str,
        content_type: Option<String>,
    ) -> Result<StoredObjectMeta, StorageError> {
        let mut session = self
            .create_multipart(
                dst,
                PutConditionalOptions {
                    content_type,
                    ..Default::default()
                },
            )
            .await?;
        let mut frames = UniformPartAccumulator::new(FILE_TRANSFER_CHUNK_SIZE);
        let composed = async {
            for src in sources {
                let mut stream = self.get_stream(src).await?;
                while let Some(chunk) = stream.next().await {
                    for frame in frames.push(chunk?) {
                        session.write_chunk(frame).await?;
                    }
                }
            }
            if let Some(tail) = frames.finish() {
                session.write_chunk(tail).await?;
            }
            session.complete_with_meta().await
        }
        .await;
        if composed.is_err() {
            let _ = session.abort().await;
        }
        composed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sync_and_async_operations_share_the_core_runtime() {
        assert!(std::ptr::eq(
            runtime_handle(),
            vertebra_core::runtime::runtime_handle()
        ));
    }

    #[test]
    fn pending_inline_operation_resumes_on_the_same_future() {
        let mut polls = 0;
        let result = poll_inline(std::future::poll_fn(|_| {
            polls += 1;
            if polls == 1 {
                assert!(tokio::runtime::Handle::try_current().is_err());
                std::task::Poll::Pending
            } else {
                assert!(tokio::runtime::Handle::try_current().is_ok());
                std::task::Poll::Ready(42)
            }
        }));
        assert_eq!(result, 42);
        assert_eq!(polls, 2);
    }

    #[test]
    fn local_reads_run_inline_outside_tokio() {
        let dir = tempfile::tempdir().unwrap();
        let engine = ObjectStoreEngine::new(BackendConfig::Local {
            root: dir.path().to_string_lossy().into_owned(),
        })
        .unwrap();
        std::fs::write(dir.path().join("file"), b"abc").unwrap();
        assert_eq!(
            engine.try_get_local_sync("file").unwrap().unwrap(),
            b"abc"[..]
        );
        assert_eq!(
            engine
                .try_get_range_local_sync("file", 1, 4)
                .unwrap()
                .unwrap(),
            b"bc"[..]
        );
        assert!(engine.try_get_local_sync("../outside").unwrap().is_err());
    }

    #[tokio::test]
    async fn delete_many_dedups_batches_suppresses_not_found_and_validates() {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = ObjectStoreEngine::new(BackendConfig::Local {
            root: dir.path().to_string_lossy().into_owned(),
        })
        .expect("local engine");

        assert!(matches!(
            engine.delete_many(vec!["a.txt".to_string()], 0).await,
            Err(StorageError::InvalidInput(_))
        ));
        assert_eq!(engine.delete_many(Vec::new(), 10).await.expect("empty"), 0);

        for name in ["a.txt", "b.txt", "c.txt"] {
            engine
                .put_opts(
                    name,
                    Bytes::from_static(b"payload"),
                    PutConditionalOptions {
                        content_type: Some("text/plain".to_string()),
                        ..Default::default()
                    },
                )
                .await
                .expect("put object");
        }

        assert!(matches!(
            engine
                .delete_many(vec!["a.txt".to_string(), "../escape".to_string()], 2)
                .await,
            Err(StorageError::InvalidInput(_))
        ));
        assert!(engine.exists("a.txt").await.expect("exists after reject"));

        let deleted = engine
            .delete_many(
                vec![
                    "a.txt".to_string(),
                    "/a.txt".to_string(),
                    "b.txt".to_string(),
                    "missing.txt".to_string(),
                    "c.txt".to_string(),
                ],
                2,
            )
            .await
            .expect("delete_many");
        assert_eq!(deleted, 4);

        for name in ["a.txt", "b.txt", "c.txt"] {
            assert!(!engine.exists(name).await.expect("exists check"));
        }
        let meta_registry = engine.local_metadata.as_ref().expect("local metadata");
        assert!(meta_registry.read().expect("read").is_empty());
    }

    #[derive(Debug)]
    struct PartialDeleteStore;

    impl std::fmt::Display for PartialDeleteStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("PartialDeleteStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for PartialDeleteStore {
        async fn put_opts(
            &self,
            _location: &StorePath,
            _payload: PutPayload,
            _opts: PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            unimplemented!()
        }

        async fn put_multipart_opts(
            &self,
            _location: &StorePath,
            _opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            unimplemented!()
        }

        async fn get_opts(
            &self,
            _location: &StorePath,
            _options: GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            unimplemented!()
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<StorePath>>,
        ) -> BoxStream<'static, object_store::Result<StorePath>> {
            locations
                .map(|item| {
                    let loc = item?;
                    match loc.as_ref() {
                        "a.txt" | "d.txt" => Ok(loc),
                        "b.txt" => Err(object_store::Error::NotFound {
                            path: "/b.txt".to_string(),
                            source: Box::new(std::io::Error::from(std::io::ErrorKind::NotFound)),
                        }),
                        "e.txt" => Err(object_store::Error::NotFound {
                            path: "unrecognized-format-in-clean-chunk".to_string(),
                            source: Box::new(std::io::Error::from(std::io::ErrorKind::NotFound)),
                        }),
                        _ => Err(object_store::Error::Generic {
                            store: "partial",
                            source: Box::new(std::io::Error::other("simulated failure")),
                        }),
                    }
                })
                .boxed()
        }

        fn list(
            &self,
            _prefix: Option<&StorePath>,
        ) -> BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
            unimplemented!()
        }

        async fn list_with_delimiter(
            &self,
            _prefix: Option<&StorePath>,
        ) -> object_store::Result<object_store::ListResult> {
            unimplemented!()
        }

        async fn copy_opts(
            &self,
            _from: &StorePath,
            _to: &StorePath,
            _options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            unimplemented!()
        }
    }

    #[tokio::test]
    async fn delete_many_evicts_ok_and_not_found_local_metadata_on_partial_chunk_failure() {
        let registry: LocalMetadataRegistry = Arc::new(RwLock::new(HashMap::new()));
        {
            let mut guard = registry.write().expect("write");
            for key in ["a.txt", "b.txt", "c.txt", "d.txt", "e.txt"] {
                guard.insert(
                    key.to_string(),
                    (Some("text/plain".to_string()), HashMap::new()),
                );
            }
        }
        let engine = ObjectStoreEngine {
            inner: Arc::new(PartialDeleteStore),
            local_fs: None,
            scheme: Cow::Borrowed("file"),
            memory_backed: false,
            supports_atomic_rename: true,
            local_metadata: Some(Arc::clone(&registry)),
            gcs_compose: None,
            azure_udk: None,
            oci_store: None,
        };

        let err = engine
            .delete_many(
                vec![
                    "a.txt".to_string(),
                    "b.txt".to_string(),
                    "c.txt".to_string(),
                    "d.txt".to_string(),
                    "e.txt".to_string(),
                ],
                3,
            )
            .await
            .expect_err("c.txt fails");
        assert!(err.to_string().contains("after processing 4 key(s)"));

        let guard = registry.read().expect("read");
        assert!(!guard.contains_key("a.txt"));
        assert!(!guard.contains_key("b.txt"));
        assert!(guard.contains_key("c.txt"));
        assert!(!guard.contains_key("d.txt"));
        assert!(!guard.contains_key("e.txt"));
    }

    #[tokio::test]
    async fn delete_prefix_enforces_boundary_pagination_and_validation() {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = ObjectStoreEngine::new(BackendConfig::Local {
            root: dir.path().to_string_lossy().into_owned(),
        })
        .expect("local engine");

        assert!(matches!(
            engine.delete_prefix("foo", 0).await,
            Err(StorageError::InvalidInput(_))
        ));
        assert!(matches!(
            engine.delete_prefix("../escape", 10).await,
            Err(StorageError::InvalidInput(_))
        ));

        for key in [
            "foo/1.txt",
            "foo/sub/2.txt",
            "foo/sub/3.txt",
            "foobar/x.txt",
            "foobar_file",
            "bar/y.txt",
        ] {
            engine
                .put_opts(
                    key,
                    Bytes::from_static(b"data"),
                    PutConditionalOptions {
                        content_type: Some("text/plain".to_string()),
                        ..Default::default()
                    },
                )
                .await
                .expect("put object");
        }

        assert_eq!(engine.delete_prefix("foo", 2).await.expect("delete foo"), 3);
        assert!(
            engine
                .exists("foobar/x.txt")
                .await
                .expect("foobar sibling survives")
        );
        assert!(
            engine
                .exists("foobar_file")
                .await
                .expect("foobar_file sibling survives")
        );
        assert!(engine.exists("bar/y.txt").await.expect("bar survives"));
        assert!(!engine.exists("foo/1.txt").await.expect("1 deleted"));
        assert!(!engine.exists("foo/sub/2.txt").await.expect("2 deleted"));
        assert!(!engine.exists("foo/sub/3.txt").await.expect("3 deleted"));

        let meta_registry = engine.local_metadata.as_ref().expect("local metadata");
        {
            let guard = meta_registry.read().expect("read");
            assert!(!guard.contains_key("foo/1.txt"));
            assert!(!guard.contains_key("foo/sub/2.txt"));
            assert!(!guard.contains_key("foo/sub/3.txt"));
            assert!(guard.contains_key("foobar/x.txt"));
            assert!(guard.contains_key("foobar_file"));
        }

        assert_eq!(engine.delete_prefix("foo", 2).await.expect("idempotent"), 0);
        assert_eq!(engine.delete_prefix("", 2).await.expect("delete root"), 3);
        assert!(engine.list(None).await.expect("empty list").is_empty());

        let mem_engine = ObjectStoreEngine::new(BackendConfig::Memory).expect("memory engine");
        for key in ["foo", "foo/1.txt", "foobar/x.txt"] {
            mem_engine
                .put_opts(
                    key,
                    Bytes::from_static(b"data"),
                    PutConditionalOptions::default(),
                )
                .await
                .expect("put mem object");
        }
        assert_eq!(
            mem_engine
                .delete_prefix("foo", 2)
                .await
                .expect("delete mem foo"),
            1
        );
        assert!(mem_engine.exists("foo").await.expect("exact foo survives"));
        assert!(
            mem_engine
                .exists("foobar/x.txt")
                .await
                .expect("foobar sibling survives")
        );
        assert!(!mem_engine.exists("foo/1.txt").await.expect("foo/1 deleted"));
    }

    #[test]
    fn from_url_supports_new_schemes_and_embedded_coordinates() {
        let dir = tempfile::tempdir().expect("tempdir");
        let spaced = dir.path().join("dir with spaces");
        std::fs::create_dir_all(&spaced).expect("mkdir");
        let encoded_path = spaced.to_string_lossy().replace(' ', "%20");

        let local_engine = ObjectStoreEngine::from_url(&format!("local://{encoded_path}"), None)
            .expect("local://");
        assert_eq!(local_engine.scheme(), "file");

        let localhost_engine =
            ObjectStoreEngine::from_url(&format!("file://localhost{encoded_path}"), None)
                .expect("file://localhost");
        assert_eq!(localhost_engine.scheme(), "file");

        let mut s3_opts = HashMap::new();
        s3_opts.insert("access_key_id".to_string(), "ak".to_string());
        s3_opts.insert("secret_access_key".to_string(), "sk".to_string());
        let s3a =
            ObjectStoreEngine::from_url("s3a://my-bucket/prefix", Some(&s3_opts)).expect("s3a://");
        assert_eq!(s3a.scheme(), "s3");

        let mut az_opts = HashMap::new();
        az_opts.insert(
            "access_key".to_string(),
            "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
                .to_string(),
        );
        for uri in [
            "abfss://cnt@acct.dfs.core.windows.net/prefix",
            "abfs://cnt@acct.blob.core.windows.net/prefix",
            "wasbs://cnt@acct.blob.core.windows.net/prefix",
            "wasb://cnt@acct.blob.core.windows.net/prefix",
            "az://cnt@acct.blob.core.windows.net/prefix",
            "adl://acct.azuredatalakestore.net/cnt/prefix",
        ] {
            let az = ObjectStoreEngine::from_url(uri, Some(&az_opts))
                .unwrap_or_else(|e| panic!("failed parsing {uri}: {e}"));
            assert_eq!(az.scheme(), "az");
        }
        assert!(matches!(
            ObjectStoreEngine::from_url("adl://acct.azuredatalakestore.net/", Some(&az_opts)),
            Err(StorageError::InvalidUrl(_, _))
        ));

        let r2 = ObjectStoreEngine::from_url("r2://my-bucket@my-acct-id/prefix", Some(&s3_opts))
            .expect("r2://bucket@account_id");
        assert_eq!(r2.scheme(), "r2");
    }

    #[test]
    fn from_url_cleartext_http_policy_for_azure_and_oci() {
        let mut az_opts = HashMap::from([
            ("account".to_string(), "acct".to_string()),
            (
                "sas_token".to_string(),
                "sv=2024-01-01&sig=test".to_string(),
            ),
            (
                "endpoint".to_string(),
                "  HTTP://remote.example.com/acct ".to_string(),
            ),
        ]);
        let az_err = ObjectStoreEngine::from_url("az://lake", Some(&az_opts))
            .err()
            .expect("untrimmed uppercase HTTP Azure remote endpoint must require allow_http");
        assert!(matches!(az_err, StorageError::InvalidInput(_)));

        az_opts.insert("allow_http".to_string(), "true".to_string());
        assert!(ObjectStoreEngine::from_url("az://lake", Some(&az_opts)).is_ok());

        let az_local_opts = HashMap::from([
            ("account".to_string(), "acct".to_string()),
            (
                "sas_token".to_string(),
                "sv=2024-01-01&sig=test".to_string(),
            ),
            (
                "endpoint".to_string(),
                "  HTTP://127.0.0.1:4577/acct ".to_string(),
            ),
        ]);
        assert!(ObjectStoreEngine::from_url("az://lake", Some(&az_local_opts)).is_ok());

        let mut oci_opts = HashMap::from([(
            "endpoint".to_string(),
            "  HTTP://objectstorage.example.com ".to_string(),
        )]);
        let oci_err = ObjectStoreEngine::from_url("oci://models@mytenancy", Some(&oci_opts))
            .err()
            .expect("non-loopback HTTP OCI endpoint must require allow_http");
        assert!(matches!(oci_err, StorageError::InvalidInput(_)));

        oci_opts.insert("allow_http".to_string(), "true".to_string());
        assert!(ObjectStoreEngine::from_url("oci://models@mytenancy", Some(&oci_opts)).is_ok());

        oci_opts.insert("tls_profile".to_string(), "strict".to_string());
        let oci_strict_err = ObjectStoreEngine::from_url("oci://models@mytenancy", Some(&oci_opts))
            .err()
            .expect("strict OCI must reject allow_http=true");
        assert!(matches!(oci_strict_err, StorageError::InvalidInput(_)));

        let oci_local_opts =
            HashMap::from([("endpoint".to_string(), "http://127.0.0.1:9".to_string())]);
        assert!(
            ObjectStoreEngine::from_url("oci://models@mytenancy", Some(&oci_local_opts)).is_ok()
        );
    }
}
