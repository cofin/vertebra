//! Zero-GIL Rust cache for discovery documents such as `/.well-known/agent-card.json`,
//! `/.well-known/mcp.json`, and `/mcp/server-card`.
//!
//! Each document carries its own content type, `ETag`, response headers, and optional
//! preflight reply. The full `HeaderMap` is built once at registration.

use std::hash::BuildHasherDefault;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use dashmap::DashMap;
use fnv::FnvHasher;
use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;
#[cfg(any(unix, windows))]
use vertebra_core::bridge::decode_shm_discovery_publish_payload;
use vertebra_core::bridge::{
    DiscoveryEvent, DiscoveryUpdate, SHM_DISCOVERY_CHANNEL, ShmDiscoveryFrame,
    decode_shm_discovery_event,
};
use vertebra_core::broker::ShmLeaseTable;
use vertebra_core::router::{collapse_repeated_slashes, normalize_request_path};
#[cfg(any(unix, windows))]
use vertebra_core::shm::{ShmRegion, shm_unlink_named};
#[cfg(any(unix, windows))]
use vertebra_core::transport::ring_pair::MAX_OVERFLOW_RESPONSE_SIZE;
use vertebra_core::util::sha256_hex;

use crate::routing::trailing_slash_forms;

pub const DEFAULT_SPA_EXCLUDED_PREFIXES: [&str; 3] = ["/.well-known", "/mcp", "/a2a"];

const WELL_KNOWN_PREFIX: &str = "/.well-known/";
const RESERVED_PREFIX: &str = "/__vertebra/";
const MAX_PATH_BYTES: usize = 180;
const DEFAULT_CONTENT_TYPE: &str = "application/json";
const DEFAULT_CACHE_CONTROL: HeaderValue =
    HeaderValue::from_static("public, max-age=60, must-revalidate");
const SHM_WITHDRAW_INTERVAL: Duration = Duration::from_millis(250);

/// Discovery document carried by the offload plan and `ServerConfig`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct DiscoveryDocumentConfig {
    pub path: String,
    pub body: String,
    pub content_type: String,
    pub etag: String,
    pub headers: Vec<(String, String)>,
    pub preflight_headers: Vec<(String, String)>,
}

/// Discovery document handed to [`WellKnownDiscoveryCache::register_document`].
///
/// An empty `content_type` means `application/json`. An empty `etag` means the quoted
/// 64-hex SHA-256 digest of `body`. A non-empty `preflight_headers` list enables the
/// `OPTIONS` reply.
#[derive(Debug, Clone, Default)]
pub struct DiscoveryDocument {
    pub path: String,
    pub body: Bytes,
    pub content_type: String,
    pub etag: String,
    pub headers: Vec<(String, String)>,
    pub preflight_headers: Vec<(String, String)>,
}

impl From<DiscoveryDocumentConfig> for DiscoveryDocument {
    fn from(config: DiscoveryDocumentConfig) -> Self {
        Self {
            path: config.path,
            body: Bytes::from(config.body),
            content_type: config.content_type,
            etag: config.etag,
            headers: config.headers,
            preflight_headers: config.preflight_headers,
        }
    }
}

impl From<DiscoveryUpdate> for DiscoveryDocument {
    fn from(update: DiscoveryUpdate) -> Self {
        Self {
            path: update.path,
            body: update.body,
            content_type: update.content_type,
            etag: update.etag,
            headers: update.headers,
            preflight_headers: update.preflight_headers,
        }
    }
}

/// Reason a document was rejected at registration.
#[derive(Debug, PartialEq, Eq)]
pub enum DiscoveryError {
    /// The path is not absolute, holds `?` or `#`, exceeds 180 bytes, or is under `/__vertebra/`.
    InvalidPath,
    /// The named header has a name or value that `http` rejects.
    InvalidHeader(String),
}

#[derive(Debug, Clone)]
struct CachedDiscoveryDoc {
    etag: String,
    headers: HeaderMap,
    preflight: Option<HeaderMap>,
    body: Bytes,
}

#[derive(Debug, Clone)]
pub struct DiscoveryResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Bytes,
}

/// Resolution outcome for an ingress discovery request.
#[derive(Debug, Clone)]
pub enum DiscoveryOutcome {
    Served(DiscoveryResponse),
    FallbackToWorker,
    Miss,
}

pub struct WellKnownDiscoveryCache {
    entries: DashMap<String, CachedDiscoveryDoc, BuildHasherDefault<FnvHasher>>,
    withdrawn_paths: DashMap<String, (), BuildHasherDefault<FnvHasher>>,
    /// Count of paths in `entries ∪ withdrawn_paths` under `/.well-known/`.
    well_known_paths: AtomicUsize,
    /// Count of paths in `entries ∪ withdrawn_paths` outside `/.well-known/`.
    other_paths: AtomicUsize,
}

impl Default for WellKnownDiscoveryCache {
    fn default() -> Self {
        Self::new()
    }
}

impl WellKnownDiscoveryCache {
    pub fn new() -> Self {
        Self {
            entries: DashMap::default(),
            withdrawn_paths: DashMap::default(),
            well_known_paths: AtomicUsize::new(0),
            other_paths: AtomicUsize::new(0),
        }
    }

    /// Validate `document`, build its response headers, and store it under its normalized path.
    ///
    /// A second registration of one path replaces the entry and clears any withdrawn marker.
    pub fn register_document(&self, document: DiscoveryDocument) -> Result<(), DiscoveryError> {
        let DiscoveryDocument {
            path,
            body,
            content_type,
            etag,
            headers: extra_headers,
            preflight_headers,
        } = document;
        if !is_valid_path(&path) {
            return Err(DiscoveryError::InvalidPath);
        }
        let path = collapse_repeated_slashes(&path).into_owned();
        if !is_valid_path(&path) {
            return Err(DiscoveryError::InvalidPath);
        }
        let content_type = if content_type.is_empty() {
            DEFAULT_CONTENT_TYPE
        } else {
            content_type.as_str()
        };
        let etag = if etag.is_empty() {
            compute_etag(&body)
        } else {
            etag
        };

        let mut headers = HeaderMap::with_capacity(extra_headers.len() + 3);
        headers.insert(
            header::CONTENT_TYPE,
            header_value(header::CONTENT_TYPE.as_str(), content_type)?,
        );
        headers.insert(header::ETAG, header_value(header::ETAG.as_str(), &etag)?);
        for (name, value) in &extra_headers {
            let (header_name, header_value) = header_pair(name, value)?;
            if header_name != header::CONTENT_TYPE && header_name != header::ETAG {
                headers.append(header_name, header_value);
            }
        }
        if !headers.contains_key(header::CACHE_CONTROL) {
            headers.insert(header::CACHE_CONTROL, DEFAULT_CACHE_CONTROL);
        }

        let preflight = if preflight_headers.is_empty() {
            None
        } else {
            let mut map = HeaderMap::with_capacity(preflight_headers.len());
            for (name, value) in &preflight_headers {
                let (header_name, header_value) = header_pair(name, value)?;
                map.append(header_name, header_value);
            }
            Some(map)
        };

        let counter = self.path_counter(&path);
        let was_present = self
            .entries
            .insert(
                path.clone(),
                CachedDiscoveryDoc {
                    etag,
                    headers,
                    preflight,
                    body,
                },
            )
            .is_some();
        let was_withdrawn = self.withdrawn_paths.remove(&path).is_some();
        if !was_present && !was_withdrawn {
            counter.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    }

    /// Entry counter that `path` belongs to.
    fn path_counter(&self, path: &str) -> &AtomicUsize {
        if path.starts_with(WELL_KNOWN_PREFIX) {
            &self.well_known_paths
        } else {
            &self.other_paths
        }
    }

    /// Apply a publish or withdraw [`DiscoveryEvent`] to the cache.
    ///
    /// Withdraws a cached entry only when `etag` is empty or matches the cached entry's ETag,
    /// moving the path into `withdrawn_paths` so ingress routes it to the Python worker.
    pub fn apply_event(&self, event: DiscoveryEvent) -> bool {
        match event {
            DiscoveryEvent::Publish(update) => self.register_document(update.into()).is_ok(),
            DiscoveryEvent::Withdraw { path, etag } => {
                if !is_valid_path(&path) {
                    return false;
                }
                let collapsed = collapse_repeated_slashes(&path);
                if !is_valid_path(collapsed.as_ref()) {
                    return false;
                }
                let norm_path = if self.entries.contains_key(collapsed.as_ref())
                    || self.withdrawn_paths.contains_key(collapsed.as_ref())
                {
                    collapsed.into_owned()
                } else if collapsed.len() > 1 && collapsed.ends_with('/') {
                    collapsed[..collapsed.len() - 1].to_owned()
                } else {
                    collapsed.into_owned()
                };

                if self
                    .entries
                    .remove_if(&norm_path, |_, doc| etag.is_empty() || doc.etag == etag)
                    .is_some()
                {
                    if self.withdrawn_paths.insert(norm_path.clone(), ()).is_some() {
                        self.path_counter(&norm_path)
                            .fetch_sub(1, Ordering::Relaxed);
                    }
                    return true;
                }
                if self.entries.contains_key(&norm_path) {
                    return false;
                }
                if etag.is_empty() {
                    let counter = self.path_counter(&norm_path);
                    let inserted = self.withdrawn_paths.insert(norm_path, ()).is_none();
                    if inserted {
                        counter.fetch_add(1, Ordering::Relaxed);
                    }
                    return inserted;
                }
                false
            }
        }
    }

    /// Cheap gate for the request path: `false` means [`Self::resolve_outcome`] cannot answer `path`.
    ///
    /// Counts paths across `entries ∪ withdrawn_paths` so withdrawn paths still enter
    /// [`Self::resolve_outcome`] and route to the Python worker.
    #[inline]
    pub fn may_serve(&self, path: &str) -> bool {
        if self.other_paths.load(Ordering::Relaxed) != 0 {
            return true;
        }
        self.well_known_paths.load(Ordering::Relaxed) != 0
            && normalize_request_path(path).starts_with(WELL_KNOWN_PREFIX)
    }

    fn is_withdrawn(&self, path: &str) -> bool {
        self.withdrawn_paths.contains_key(path)
            || trailing_slash_forms(path).is_some_and(|(single, bare)| {
                single.is_some_and(|s| self.withdrawn_paths.contains_key(s))
                    || self.withdrawn_paths.contains_key(bare)
            })
    }

    /// Resolve `GET`, `HEAD`, and `OPTIONS` for a cached or withdrawn discovery path.
    ///
    /// Repeated slashes are collapsed before lookup and trailing slashes fold as a route path
    /// does: first to the path with one trailing slash, then to the path without them.
    pub fn resolve_outcome(
        &self,
        method: &Method,
        path: &str,
        if_none_match: Option<&str>,
    ) -> DiscoveryOutcome {
        let collapsed = collapse_repeated_slashes(path);
        let doc = self.entries.get(collapsed.as_ref()).or_else(|| {
            let (single, bare) = trailing_slash_forms(collapsed.as_ref())?;
            single
                .and_then(|single| self.entries.get(single))
                .or_else(|| self.entries.get(bare))
        });
        if let Some(doc) = doc {
            return match *method {
                Method::GET | Method::HEAD => {
                    let not_modified =
                        if_none_match.is_some_and(|candidates| etag_matches(candidates, &doc.etag));
                    DiscoveryOutcome::Served(DiscoveryResponse {
                        status: if not_modified {
                            StatusCode::NOT_MODIFIED
                        } else {
                            StatusCode::OK
                        },
                        headers: doc.headers.clone(),
                        body: if not_modified || *method == Method::HEAD {
                            Bytes::new()
                        } else {
                            doc.body.clone()
                        },
                    })
                }
                Method::OPTIONS => match doc.preflight.as_ref() {
                    Some(headers) => DiscoveryOutcome::Served(DiscoveryResponse {
                        status: StatusCode::NO_CONTENT,
                        headers: headers.clone(),
                        body: Bytes::new(),
                    }),
                    None => DiscoveryOutcome::Miss,
                },
                _ => DiscoveryOutcome::Miss,
            };
        }
        if matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS)
            && self.is_withdrawn(collapsed.as_ref())
        {
            DiscoveryOutcome::FallbackToWorker
        } else {
            DiscoveryOutcome::Miss
        }
    }

    /// Drain shared-memory worker discovery frames every 250 ms until `shutdown` is cancelled.
    ///
    /// Supports withdraw (`0x01`), inline publish (`0x02`), and named-SHM overflow publish
    /// (`0x03`). Undecodable or oversized frames are logged and ignored without panicking.
    pub fn spawn_shm_withdraw_forwarder(
        self: &Arc<Self>,
        lease_table: Arc<ShmLeaseTable>,
        shutdown: CancellationToken,
    ) -> tokio::task::JoinHandle<()> {
        let cache = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                for frame in lease_table.drain_channel(SHM_DISCOVERY_CHANNEL) {
                    match decode_shm_discovery_event(&frame.payload) {
                        Some(ShmDiscoveryFrame::Withdraw { path, etag }) => {
                            cache.apply_event(DiscoveryEvent::Withdraw { path, etag });
                        }
                        Some(ShmDiscoveryFrame::Publish(update)) => {
                            cache.apply_event(DiscoveryEvent::Publish(update));
                        }
                        Some(ShmDiscoveryFrame::PublishOverflow {
                            shm_name,
                            total_len,
                        }) => {
                            apply_shm_overflow_publish(&cache, &shm_name, total_len);
                        }
                        None => {
                            tracing::warn!(
                                payload_len = frame.payload.len(),
                                "ignoring undecodable SHM discovery channel frame"
                            );
                        }
                    }
                }
                tokio::select! {
                    biased;
                    () = shutdown.cancelled() => break,
                    () = tokio::time::sleep(SHM_WITHDRAW_INTERVAL) => {}
                }
            }
        })
    }
}

#[cfg(any(unix, windows))]
fn apply_shm_overflow_publish(cache: &WellKnownDiscoveryCache, shm_name: &str, total_len: usize) {
    if total_len == 0 || total_len > MAX_OVERFLOW_RESPONSE_SIZE {
        let _ = shm_unlink_named(shm_name);
        tracing::warn!(
            shm_name = %shm_name,
            total_len,
            max_len = MAX_OVERFLOW_RESPONSE_SIZE,
            "rejecting SHM discovery overflow frame with invalid length"
        );
        return;
    }
    let region = match ShmRegion::open_named(shm_name, total_len) {
        Ok(region) => region,
        Err(err) => {
            let _ = shm_unlink_named(shm_name);
            tracing::warn!(
                shm_name = %shm_name,
                total_len,
                error = %err,
                "failed to open SHM discovery overflow region"
            );
            return;
        }
    };
    #[cfg(unix)]
    let _ = shm_unlink_named(shm_name);
    // SAFETY: `region` is a one-shot overflow snapshot of at least `total_len` bytes and only
    // read immutably within this function.
    let (short_region, update) = unsafe {
        match region.as_slice().get(..total_len) {
            Some(payload) => (false, decode_shm_discovery_publish_payload(payload)),
            None => (true, None),
        }
    };
    drop(region);
    #[cfg(windows)]
    let _ = shm_unlink_named(shm_name);
    if short_region {
        tracing::warn!(
            shm_name = %shm_name,
            total_len,
            "SHM discovery overflow region shorter than advertised total_len"
        );
        return;
    }
    let Some(update) = update else {
        tracing::warn!(
            shm_name = %shm_name,
            total_len,
            "failed to decode SHM discovery overflow payload"
        );
        return;
    };
    if !cache.apply_event(DiscoveryEvent::Publish(update)) {
        tracing::warn!(
            shm_name = %shm_name,
            "rejected SHM discovery overflow document during registration"
        );
    }
}

#[cfg(not(any(unix, windows)))]
fn apply_shm_overflow_publish(_cache: &WellKnownDiscoveryCache, shm_name: &str, total_len: usize) {
    tracing::warn!(
        shm_name = %shm_name,
        total_len,
        "SHM discovery overflow publish is only supported on Unix and Windows platforms"
    );
}

fn compute_etag(body: &[u8]) -> String {
    format!("\"{}\"", sha256_hex(body))
}

/// Weak `If-None-Match` comparison over a comma-separated list; `*` matches any `ETag`.
pub(crate) fn etag_matches(if_none_match: &str, etag: &str) -> bool {
    let opaque = etag.strip_prefix("W/").unwrap_or(etag);
    if_none_match.split(',').any(|candidate| {
        let candidate = candidate.trim();
        let candidate = candidate.strip_prefix("W/").unwrap_or(candidate);
        candidate == "*" || candidate == opaque
    })
}

fn is_valid_path(path: &str) -> bool {
    path.starts_with('/')
        && path.len() <= MAX_PATH_BYTES
        && !path.contains(['?', '#'])
        && !path.starts_with(RESERVED_PREFIX)
}

fn header_value(name: &str, value: &str) -> Result<HeaderValue, DiscoveryError> {
    HeaderValue::from_str(value).map_err(|_| DiscoveryError::InvalidHeader(name.to_owned()))
}

fn header_pair(name: &str, value: &str) -> Result<(HeaderName, HeaderValue), DiscoveryError> {
    let header_name = HeaderName::from_bytes(name.as_bytes())
        .map_err(|_| DiscoveryError::InvalidHeader(name.to_owned()))?;
    Ok((header_name, header_value(name, value)?))
}

pub fn is_excluded_from_spa_fallback(path: &str) -> bool {
    is_excluded_from_spa_fallback_custom(path, &DEFAULT_SPA_EXCLUDED_PREFIXES)
}

pub fn is_excluded_from_spa_fallback_custom(path: &str, prefixes: &[&str]) -> bool {
    prefixes.iter().any(|prefix| {
        path == *prefix
            || path
                .strip_prefix(prefix)
                .is_some_and(|rest| rest.starts_with('/'))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const SERVER_CARD_PATH: &str = "/mcp/server-card";

    fn pairs(items: &[(&str, &str)]) -> Vec<(String, String)> {
        items
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect()
    }

    fn server_card() -> DiscoveryDocument {
        DiscoveryDocument {
            path: SERVER_CARD_PATH.to_owned(),
            body: Bytes::from_static(br#"{"name":"vertebra"}"#),
            content_type: "application/mcp-server-card+json".to_owned(),
            etag: "\"card-1\"".to_owned(),
            headers: pairs(&[
                ("Cache-Control", "public, max-age=120"),
                ("access-control-allow-origin", "*"),
                ("vary", "accept"),
                ("vary", "origin"),
                ("content-type", "text/plain"),
                ("etag", "\"ignored\""),
            ]),
            preflight_headers: pairs(&[
                ("access-control-allow-origin", "*"),
                ("allow", "GET, HEAD, OPTIONS"),
            ]),
        }
    }

    fn header_values(headers: &HeaderMap, name: &str) -> Vec<String> {
        headers
            .get_all(name)
            .iter()
            .map(|value| value.to_str().unwrap().to_owned())
            .collect()
    }

    fn expect_served(outcome: DiscoveryOutcome) -> DiscoveryResponse {
        match outcome {
            DiscoveryOutcome::Served(response) => response,
            other => panic!("expected DiscoveryOutcome::Served, got {other:?}"),
        }
    }

    #[test]
    fn register_and_resolve_custom_headers() {
        let cache = WellKnownDiscoveryCache::new();
        cache.register_document(server_card()).unwrap();

        let ok = expect_served(cache.resolve_outcome(&Method::GET, SERVER_CARD_PATH, None));
        let not_modified = expect_served(cache.resolve_outcome(
            &Method::GET,
            SERVER_CARD_PATH,
            Some("\"card-1\""),
        ));
        assert_eq!(ok.status, StatusCode::OK);
        assert_eq!(ok.body.as_ref(), br#"{"name":"vertebra"}"#);
        assert_eq!(not_modified.status, StatusCode::NOT_MODIFIED);
        assert!(not_modified.body.is_empty());
        for response in [&ok, &not_modified] {
            assert_eq!(
                header_values(&response.headers, "content-type"),
                ["application/mcp-server-card+json"]
            );
            assert_eq!(
                header_values(&response.headers, "cache-control"),
                ["public, max-age=120"]
            );
            assert_eq!(
                header_values(&response.headers, "access-control-allow-origin"),
                ["*"]
            );
            assert_eq!(header_values(&response.headers, "etag"), ["\"card-1\""]);
            assert_eq!(
                header_values(&response.headers, "vary"),
                ["accept", "origin"]
            );
        }

        let head = expect_served(cache.resolve_outcome(&Method::HEAD, SERVER_CARD_PATH, None));
        assert_eq!(head.status, StatusCode::OK);
        assert!(head.body.is_empty());
        assert_eq!(head.headers, ok.headers);
        assert!(matches!(
            cache.resolve_outcome(&Method::POST, SERVER_CARD_PATH, None),
            DiscoveryOutcome::Miss
        ));
    }

    #[test]
    fn trailing_and_repeated_slashes_fold_onto_a_registered_document() {
        let cache = WellKnownDiscoveryCache::new();
        cache.register_document(server_card()).unwrap();
        cache
            .register_document(DiscoveryDocument {
                path: "/.well-known/dir/".to_owned(),
                body: Bytes::from_static(b"dir"),
                ..DiscoveryDocument::default()
            })
            .unwrap();
        cache
            .register_document(DiscoveryDocument {
                path: "//.well-known//agent.json".to_owned(),
                body: Bytes::from_static(br#"{"agent":true}"#),
                ..DiscoveryDocument::default()
            })
            .unwrap();

        for path in [
            "/mcp/server-card/",
            "/mcp/server-card//",
            "//mcp//server-card/",
        ] {
            let folded = expect_served(cache.resolve_outcome(&Method::GET, path, None));
            assert_eq!(folded.body.as_ref(), br#"{"name":"vertebra"}"#, "{path}");
        }
        let dir = expect_served(cache.resolve_outcome(&Method::GET, "//.well-known//dir//", None));
        assert_eq!(dir.body.as_ref(), b"dir");
        let agent =
            expect_served(cache.resolve_outcome(&Method::GET, "//.well-known//agent.json/", None));
        assert_eq!(agent.body.as_ref(), br#"{"agent":true}"#);
        assert!(matches!(
            cache.resolve_outcome(&Method::GET, "/.well-known/dir", None),
            DiscoveryOutcome::Miss
        ));
        assert!(matches!(
            cache.resolve_outcome(&Method::GET, "/mcp/server-car/", None),
            DiscoveryOutcome::Miss
        ));
    }

    #[test]
    fn discovery_update_converts_to_document() {
        let card = server_card();
        let document = DiscoveryDocument::from(DiscoveryUpdate {
            path: card.path.clone(),
            body: card.body.clone(),
            content_type: card.content_type.clone(),
            etag: card.etag.clone(),
            headers: card.headers.clone(),
            preflight_headers: card.preflight_headers.clone(),
        });
        assert_eq!(document.path, card.path);
        assert_eq!(document.body, card.body);
        assert_eq!(document.content_type, card.content_type);
        assert_eq!(document.etag, card.etag);
        assert_eq!(document.headers, card.headers);
        assert_eq!(document.preflight_headers, card.preflight_headers);
    }

    #[test]
    fn defaults_fill_content_type_etag_and_cache_control() {
        let cache = WellKnownDiscoveryCache::new();
        let config = DiscoveryDocumentConfig {
            path: "/.well-known/mcp.json".to_owned(),
            body: "{}".to_owned(),
            ..DiscoveryDocumentConfig::default()
        };
        cache.register_document(config.into()).unwrap();

        let response =
            expect_served(cache.resolve_outcome(&Method::GET, "/.well-known/mcp.json", None));
        assert_eq!(
            header_values(&response.headers, "content-type"),
            ["application/json"]
        );
        assert_eq!(
            header_values(&response.headers, "cache-control"),
            ["public, max-age=60, must-revalidate"]
        );
        let etag = header_values(&response.headers, "etag").remove(0);
        let expected_etag = format!("\"{}\"", sha256_hex(b"{}"));
        assert_eq!(etag.len(), 66);
        assert_eq!(etag, expected_etag);
        assert!(etag.starts_with('"') && etag.ends_with('"'));
        assert!(
            etag.trim_matches('"')
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit())
        );

        let list_header = format!("\"other\", {expected_etag}");
        for if_none_match in ["*", list_header.as_str()] {
            let not_modified = expect_served(cache.resolve_outcome(
                &Method::GET,
                "/.well-known/mcp.json",
                Some(if_none_match),
            ));
            assert_eq!(not_modified.status, StatusCode::NOT_MODIFIED);
            assert!(not_modified.body.is_empty());
            assert_eq!(
                header_values(&not_modified.headers, "etag"),
                std::slice::from_ref(&expected_etag)
            );
        }
    }

    #[test]
    fn conditional_matches_weak_list_and_star() {
        let cache = WellKnownDiscoveryCache::new();
        cache.register_document(server_card()).unwrap();
        for (if_none_match, expected) in [
            ("\"card-1\"", StatusCode::NOT_MODIFIED),
            ("\"x\", W/\"card-1\"", StatusCode::NOT_MODIFIED),
            ("  \"x\" ,\"card-1\"  ", StatusCode::NOT_MODIFIED),
            ("*", StatusCode::NOT_MODIFIED),
            ("\"x\"", StatusCode::OK),
            ("card-1", StatusCode::OK),
            ("", StatusCode::OK),
        ] {
            for method in [Method::GET, Method::HEAD] {
                let response = expect_served(cache.resolve_outcome(
                    &method,
                    SERVER_CARD_PATH,
                    Some(if_none_match),
                ));
                assert_eq!(response.status, expected, "{method} {if_none_match:?}");
            }
        }
        assert!(etag_matches("\"v\"", "W/\"v\""));
    }

    #[test]
    fn options_requires_preflight_headers() {
        let cache = WellKnownDiscoveryCache::new();
        cache.register_document(server_card()).unwrap();
        cache
            .register_document(DiscoveryDocument {
                path: "/.well-known/mcp.json".to_owned(),
                body: Bytes::from_static(b"{}"),
                ..DiscoveryDocument::default()
            })
            .unwrap();

        let preflight =
            expect_served(cache.resolve_outcome(&Method::OPTIONS, SERVER_CARD_PATH, None));
        assert_eq!(preflight.status, StatusCode::NO_CONTENT);
        assert!(preflight.body.is_empty());
        assert_eq!(preflight.headers.len(), 2);
        assert_eq!(
            header_values(&preflight.headers, "access-control-allow-origin"),
            ["*"]
        );
        assert_eq!(
            header_values(&preflight.headers, "allow"),
            ["GET, HEAD, OPTIONS"]
        );
        assert!(matches!(
            cache.resolve_outcome(&Method::OPTIONS, "/.well-known/mcp.json", None),
            DiscoveryOutcome::Miss
        ));
    }

    #[test]
    fn non_well_known_path_is_gated_and_normalizes_slashes() {
        let cache = WellKnownDiscoveryCache::new();
        assert!(!cache.may_serve(SERVER_CARD_PATH));
        assert!(!cache.may_serve("/.well-known/mcp.json"));
        assert!(!cache.may_serve("//.well-known//mcp.json"));

        cache
            .register_document(DiscoveryDocument {
                path: "/.well-known/mcp.json".to_owned(),
                body: Bytes::from_static(b"{}"),
                ..DiscoveryDocument::default()
            })
            .unwrap();
        assert!(cache.may_serve("/.well-known/mcp.json"));
        assert!(cache.may_serve("//.well-known//mcp.json/"));
        assert!(cache.may_serve("/.well-known/unregistered"));
        assert!(!cache.may_serve(SERVER_CARD_PATH));

        cache.register_document(server_card()).unwrap();
        cache.register_document(server_card()).unwrap();
        assert!(cache.may_serve(SERVER_CARD_PATH));
        assert_eq!(cache.other_paths.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn apply_event_publish_withdraw_and_republish_lifecycle() {
        let cache = WellKnownDiscoveryCache::new();
        let path = "/.well-known/agent-card.json";

        assert!(cache.apply_event(DiscoveryEvent::Publish(DiscoveryUpdate {
            path: path.to_owned(),
            body: Bytes::from_static(br#"{"v":1}"#),
            content_type: String::new(),
            etag: String::new(),
            headers: Vec::new(),
            preflight_headers: Vec::new(),
        })));
        let v1_etag = format!("\"{}\"", sha256_hex(br#"{"v":1}"#));
        let served_v1 = expect_served(cache.resolve_outcome(&Method::GET, path, None));
        assert_eq!(header_values(&served_v1.headers, "etag"), [v1_etag]);
        assert_eq!(cache.well_known_paths.load(Ordering::Relaxed), 1);

        assert!(cache.apply_event(DiscoveryEvent::Withdraw {
            path: path.to_owned(),
            etag: String::new(),
        }));
        assert!(cache.entries.is_empty());
        assert!(cache.may_serve(path));
        assert!(cache.may_serve("//.well-known//agent-card.json/"));
        assert_eq!(cache.well_known_paths.load(Ordering::Relaxed), 1);
        for method in [Method::GET, Method::HEAD, Method::OPTIONS] {
            assert!(matches!(
                cache.resolve_outcome(&method, path, None),
                DiscoveryOutcome::FallbackToWorker
            ));
            assert!(matches!(
                cache.resolve_outcome(&method, "//.well-known//agent-card.json/", None),
                DiscoveryOutcome::FallbackToWorker
            ));
        }
        assert!(matches!(
            cache.resolve_outcome(&Method::POST, path, None),
            DiscoveryOutcome::Miss
        ));

        assert!(!cache.apply_event(DiscoveryEvent::Withdraw {
            path: path.to_owned(),
            etag: String::new(),
        }));
        assert_eq!(cache.well_known_paths.load(Ordering::Relaxed), 1);

        assert!(cache.apply_event(DiscoveryEvent::Publish(DiscoveryUpdate {
            path: path.to_owned(),
            body: Bytes::from_static(br#"{"v":2}"#),
            content_type: String::new(),
            etag: String::new(),
            headers: Vec::new(),
            preflight_headers: Vec::new(),
        })));
        let v2_etag = format!("\"{}\"", sha256_hex(br#"{"v":2}"#));
        let served_v2 = expect_served(cache.resolve_outcome(&Method::GET, path, None));
        assert_eq!(served_v2.body.as_ref(), br#"{"v":2}"#);
        assert_eq!(header_values(&served_v2.headers, "etag"), [v2_etag]);
        assert_eq!(cache.well_known_paths.load(Ordering::Relaxed), 1);
        assert!(cache.withdrawn_paths.is_empty());
    }

    #[test]
    fn apply_event_stale_withdraw_preserves_newer_publish() {
        let cache = WellKnownDiscoveryCache::new();
        assert!(cache.apply_event(DiscoveryEvent::Publish(DiscoveryUpdate {
            path: SERVER_CARD_PATH.to_owned(),
            body: Bytes::from_static(br#"{"name":"new"}"#),
            content_type: String::new(),
            etag: "\"card-new\"".to_owned(),
            headers: Vec::new(),
            preflight_headers: Vec::new(),
        })));

        assert!(!cache.apply_event(DiscoveryEvent::Withdraw {
            path: SERVER_CARD_PATH.to_owned(),
            etag: "\"card-old\"".to_owned(),
        }));
        let still_cached =
            expect_served(cache.resolve_outcome(&Method::GET, SERVER_CARD_PATH, None));
        assert_eq!(still_cached.body.as_ref(), br#"{"name":"new"}"#);
        assert!(cache.withdrawn_paths.is_empty());
        assert_eq!(cache.other_paths.load(Ordering::Relaxed), 1);

        assert!(cache.apply_event(DiscoveryEvent::Withdraw {
            path: SERVER_CARD_PATH.to_owned(),
            etag: "\"card-new\"".to_owned(),
        }));
        assert!(cache.may_serve(SERVER_CARD_PATH));
        assert!(matches!(
            cache.resolve_outcome(&Method::GET, SERVER_CARD_PATH, None),
            DiscoveryOutcome::FallbackToWorker
        ));
        assert_eq!(cache.other_paths.load(Ordering::Relaxed), 1);

        assert!(!cache.apply_event(DiscoveryEvent::Withdraw {
            path: SERVER_CARD_PATH.to_owned(),
            etag: "\"card-new\"".to_owned(),
        }));
        assert_eq!(cache.other_paths.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn apply_event_unconditional_withdraw_on_absent_path_registers_fallback() {
        let cache = WellKnownDiscoveryCache::new();
        let path = "/.well-known/worker-only.json";
        assert!(!cache.may_serve(path));

        assert!(!cache.apply_event(DiscoveryEvent::Withdraw {
            path: path.to_owned(),
            etag: "\"stale\"".to_owned(),
        }));
        assert!(!cache.may_serve(path));

        assert!(cache.apply_event(DiscoveryEvent::Withdraw {
            path: path.to_owned(),
            etag: String::new(),
        }));
        assert!(cache.may_serve(path));
        assert!(matches!(
            cache.resolve_outcome(&Method::GET, path, None),
            DiscoveryOutcome::FallbackToWorker
        ));
        assert_eq!(cache.well_known_paths.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn rejects_invalid_path_and_header() {
        let cache = WellKnownDiscoveryCache::new();
        let long_path = format!("/{}", "p".repeat(MAX_PATH_BYTES));
        for path in [
            "",
            "mcp/server-card",
            "/mcp?x=1",
            "/mcp#frag",
            "/__vertebra/health",
            "//__vertebra/health",
            long_path.as_str(),
        ] {
            let document = DiscoveryDocument {
                path: path.to_owned(),
                ..server_card()
            };
            assert_eq!(
                cache.register_document(document),
                Err(DiscoveryError::InvalidPath),
                "{path:?}"
            );
        }
        let at_limit = format!("/{}", "p".repeat(MAX_PATH_BYTES - 1));
        cache
            .register_document(DiscoveryDocument {
                path: at_limit,
                ..server_card()
            })
            .unwrap();

        let invalid = [
            (
                DiscoveryDocument {
                    headers: pairs(&[("bad name", "v")]),
                    ..server_card()
                },
                "bad name",
            ),
            (
                DiscoveryDocument {
                    headers: pairs(&[("x-doc", "line\nbreak")]),
                    ..server_card()
                },
                "x-doc",
            ),
            (
                DiscoveryDocument {
                    preflight_headers: pairs(&[("allow", "GET\r\n")]),
                    ..server_card()
                },
                "allow",
            ),
            (
                DiscoveryDocument {
                    content_type: "text/\u{0}plain".to_owned(),
                    ..server_card()
                },
                "content-type",
            ),
            (
                DiscoveryDocument {
                    etag: "\"a\nb\"".to_owned(),
                    ..server_card()
                },
                "etag",
            ),
        ];
        let fresh = WellKnownDiscoveryCache::new();
        for (document, name) in invalid {
            assert_eq!(
                fresh.register_document(document),
                Err(DiscoveryError::InvalidHeader(name.to_owned()))
            );
        }
        assert!(!fresh.may_serve(SERVER_CARD_PATH));
    }
}
