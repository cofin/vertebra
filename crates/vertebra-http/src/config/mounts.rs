use super::allowed_hosts::AllowedHostsOffloadConfig;
use crate::access_log::RequestLoggingOffloadConfig;
use crate::assets::CrossOriginIsolationPolicy;
use crate::compression::CompressionOffloadConfig;
use crate::cors::CorsOffloadConfig;
use crate::discovery::DiscoveryDocumentConfig;
use crate::jwks::JwksConfig;
use crate::payload::PayloadLimits;
use crate::tls::{MtlsConfig, ProxyHeadersOffloadConfig};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Static asset mount specification offloaded from Python frameworks.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct StaticMountConfig {
    pub path_prefix: String,
    pub directories: Vec<String>,
    pub html_mode: bool,
    pub send_as_attachment: bool,
    pub follow_symlinks: bool,
    #[serde(default)]
    pub allow_dotfiles: bool,
    pub headers: HashMap<String, String>,
    pub exclude_prefixes: Vec<String>,
    pub precompressed: bool,
    pub immutable_max_age_secs: u64,
    pub default_max_age_secs: u64,
}

impl Default for StaticMountConfig {
    fn default() -> Self {
        Self {
            path_prefix: String::new(),
            directories: Vec::new(),
            html_mode: false,
            send_as_attachment: false,
            follow_symlinks: false,
            allow_dotfiles: false,
            headers: HashMap::new(),
            exclude_prefixes: Vec::new(),
            precompressed: true,
            immutable_max_age_secs: 31_536_000,
            default_max_age_secs: 0,
        }
    }
}

/// Pre-rendered OpenAPI JSON payload specification offloaded to Rust.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct OpenApiCacheConfig {
    pub schema_path: String,
    pub body: String,
    pub etag: String,
    pub content_type: String,
}

/// Prefix of the `Sec-WebSocket-Protocol` item that carries a realtime connect token.
const REALTIME_TICKET_PROTOCOL_PREFIX: &str = crate::realtime::TICKET_PREFIX;
const REALTIME_MAX_FIELD_BYTES: usize = 128;

/// Authorized realtime WebSocket mount offloaded from a `LiveStateTicketMount`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RealtimeMountConfig {
    /// Normalized mount prefix, also the grant `mount` binding.
    pub path_prefix: String,
    /// Ticket audience the grant must carry.
    pub audience: String,
    /// Byte-exact allowed `Origin` values.
    pub origins: Vec<String>,
    /// Application subprotocols in server preference order.
    pub protocols: Vec<String>,
    /// Accept upgrades without a ticket and authenticate them in Python.
    pub socket_credentials: bool,
    /// Forward `Cookie` to Python on the socket-credential path when an `Origin` is present.
    pub cookie_credentials: bool,
    /// Interval between authorization rechecks, in milliseconds.
    pub recheck_ms: u64,
    /// Bound on live grants this mount contributes to the ingress store.
    pub max_pending: u32,
    /// Accept plain HTTP upgrades when the server binds a loopback address.
    pub allow_insecure_loopback: bool,
}

impl RealtimeMountConfig {
    /// Check the field bounds the ingress relies on.
    pub fn validate(&self) -> Result<(), String> {
        let prefix = self.path_prefix.as_str();
        if !prefix.starts_with('/')
            || prefix.ends_with('/')
            || prefix.len() > REALTIME_MAX_FIELD_BYTES
        {
            return Err(format!(
                "realtime mount prefix {prefix:?} must start with '/', not end with '/', and be at most {REALTIME_MAX_FIELD_BYTES} bytes"
            ));
        }
        if self.audience.is_empty() || self.audience.len() > REALTIME_MAX_FIELD_BYTES {
            return Err(format!(
                "realtime mount {prefix} needs an audience of 1 to {REALTIME_MAX_FIELD_BYTES} bytes"
            ));
        }
        if self.origins.is_empty()
            || self
                .origins
                .iter()
                .any(|origin| origin.is_empty() || origin.len() > REALTIME_MAX_FIELD_BYTES)
        {
            return Err(format!(
                "realtime mount {prefix} needs at least one origin of 1 to {REALTIME_MAX_FIELD_BYTES} bytes"
            ));
        }
        if self.protocols.is_empty()
            || self.protocols.iter().any(|protocol| {
                protocol.is_empty() || protocol.starts_with(REALTIME_TICKET_PROTOCOL_PREFIX)
            })
        {
            return Err(format!(
                "realtime mount {prefix} needs at least one application protocol and no {REALTIME_TICKET_PROTOCOL_PREFIX} protocol"
            ));
        }
        if self.recheck_ms == 0 {
            return Err(format!("realtime mount {prefix} needs recheck_ms >= 1"));
        }
        if self.max_pending == 0 {
            return Err(format!("realtime mount {prefix} needs max_pending >= 1"));
        }
        Ok(())
    }
}

/// Validate every realtime mount and reject two mounts with the same prefix.
pub(super) fn validate_realtime_mounts(mounts: &[RealtimeMountConfig]) -> Result<(), String> {
    for (index, mount) in mounts.iter().enumerate() {
        mount.validate()?;
        if mounts[..index]
            .iter()
            .any(|earlier| earlier.path_prefix == mount.path_prefix)
        {
            return Err(format!(
                "realtime mount prefix {} is configured twice",
                mount.path_prefix
            ));
        }
    }
    Ok(())
}

/// Startup-configured WebSocket mount specification offloaded to Rust.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct WsMountConfig {
    pub path_prefix: String,
    pub topic: Option<String>,
    pub allowed_origins: Vec<String>,
    pub supported_subprotocols: Vec<String>,
    pub max_frame_size: Option<usize>,
    pub max_message_size: Option<usize>,
    pub ping_interval_secs: Option<u64>,
    pub idle_timeout_secs: Option<u64>,
    pub enable_permessage_deflate: Option<bool>,
    pub fast_connect: Option<bool>,
}

impl WsMountConfig {
    /// Convert into a runtime `WsMount`, normalizing `path_prefix` and applying defaults.
    pub fn into_ws_mount(
        &self,
        base_config: &crate::ws_mount::WsConfig,
        default_origins: &[String],
        default_subprotocols: &[String],
    ) -> crate::server::WsMount {
        let mut mount = crate::server::WsMount::new(self.path_prefix.as_str());
        mount.topic = self.topic.clone();
        mount.allowed_origins = if self.allowed_origins.is_empty() {
            default_origins.to_vec()
        } else {
            self.allowed_origins.clone()
        };
        mount.supported_subprotocols = if self.supported_subprotocols.is_empty() {
            default_subprotocols.to_vec()
        } else {
            self.supported_subprotocols.clone()
        };
        mount.config = base_config.with_overrides(
            self.max_frame_size,
            self.max_message_size,
            self.ping_interval_secs,
            self.idle_timeout_secs,
            self.enable_permessage_deflate,
            self.fast_connect,
        );
        mount
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub(super) struct OffloadPlanPayload {
    pub(super) compression: Option<CompressionOffloadConfig>,
    pub(super) cors: Option<CorsOffloadConfig>,
    pub(super) proxy_headers: Option<ProxyHeadersOffloadConfig>,
    pub(super) allowed_hosts: Option<AllowedHostsOffloadConfig>,
    pub(super) request_logging: Option<RequestLoggingOffloadConfig>,
    pub(super) static_mounts: Vec<StaticMountConfig>,
    pub(super) cross_origin_isolation: Option<CrossOriginIsolationPolicy>,
    pub(super) openapi: Option<OpenApiCacheConfig>,
    pub(super) discovery: Vec<DiscoveryDocumentConfig>,
    pub(super) payload_limits: Option<PayloadLimits>,
    pub(super) realtime_mounts: Vec<RealtimeMountConfig>,
    pub(super) ws_allowed_origins: Vec<String>,
    pub(super) ws_supported_subprotocols: Vec<String>,
    pub(super) ws_mounts: Vec<WsMountConfig>,
    pub(super) mtls: Option<MtlsConfig>,
    pub(super) jwks: Option<JwksConfig>,
}
