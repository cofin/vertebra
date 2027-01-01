//! Pure-Rust Google Cloud Application Default Credentials (ADC) token cache and RS256 JWT signer.

use std::ffi::CStr;
use std::time::Duration;

mod aws_subject_token;
mod cache;
mod capsule;
mod http;
mod source;

pub const DEFAULT_REFRESH_SKEW_MS: u64 = 300_000;
pub const DEFAULT_GCP_SCOPES: &[&str] = &["https://www.googleapis.com/auth/cloud-platform"];
pub const GCLOUD_CLI_TIMEOUT: Duration = Duration::from_secs(30);
pub const GCP_TOKEN_CACHE_CAPSULE_NAME: &CStr = c"vertebra.GcpTokenCacheCapsule";
pub const GCP_TOKEN_CACHE_ABI_VERSION: u32 = 1;
pub(crate) const DEFAULT_TOKEN_TTL_MS: u64 = 3_600_000;
pub(crate) const DEFAULT_OAUTH_TOKEN_URI: &str = "https://oauth2.googleapis.com/token";
pub(crate) const DEFAULT_IAM_ENDPOINT: &str = "https://iamcredentials.googleapis.com";
pub(crate) const DEFAULT_UNIVERSE_DOMAIN: &str = "googleapis.com";
pub(crate) const STS_GRANT_TYPE_TOKEN_EXCHANGE: &str =
    "urn:ietf:params:oauth:grant-type:token-exchange";
pub(crate) const STS_REQUESTED_TOKEN_TYPE_ACCESS: &str =
    "urn:ietf:params:oauth:token-type:access_token";
pub(crate) const AWS_IMDSV2_TTL_SECONDS: u64 = 300;

pub use cache::GcpTokenCache;
#[cfg(feature = "pyo3")]
pub use capsule::extract_token_cache_capsule_py;
pub use capsule::{
    GcpCachedTokenVisitFn, GcpQuotaProjectVisitFn, GcpRefreshAsyncFn, GcpRefreshCompleteFn,
    GcpServiceAccountVisitFn, GcpTokenCacheCapsule, SharedGcpTokenCacheHandle,
    invoke_capsule_refresh_on_runtime,
};
pub(crate) use http::ExternalAccountStsRequest;
pub use http::{gcp_http2_post, gcp_http2_request, validate_gcp_http_method};
pub(crate) use source::normalize_gcp_options;
pub use source::{
    ExternalCredentialFormat, ExternalSubjectTokenSource, GcpAuthSource, GcpTokenSnapshot,
    ProxyPolicy, ServiceAccountKey, default_gcloud_binary, discover_adc_file_path,
    discover_ambient_impersonated_service_account, discover_ambient_quota_project,
    extract_adc_service_account_key, parse_external_account_json, parse_service_account_key_json,
};
