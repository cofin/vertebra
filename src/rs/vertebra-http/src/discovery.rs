//! Zero-GIL Rust cache for discovery documents such as `/.well-known/agent-card.json`,
//! `/.well-known/mcp.json`, and `/mcp/server-card`.
//!
//! Each document carries its own content type, `ETag`, response headers, and optional
//! preflight reply. The full `HeaderMap` is built once at registration.

use std::hash::{BuildHasherDefault, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use dashmap::DashMap;
use fnv::FnvHasher;
use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;
use vertebra_core::bridge::{DiscoveryUpdate, SHM_DISCOVERY_CHANNEL, decode_shm_discovery_frame};
use vertebra_core::broker::ShmLeaseTable;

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
/// 16-hex FNV-1a digest of `body`. A non-empty `preflight_headers` list enables the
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

pub struct WellKnownDiscoveryCache {
    entries: DashMap<String, CachedDiscoveryDoc, BuildHasherDefault<FnvHasher>>,
    /// Count of entries under `/.well-known/`.
    well_known_paths: AtomicUsize,
    /// Count of entries outside `/.well-known/`.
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
            well_known_paths: AtomicUsize::new(0),
            other_paths: AtomicUsize::new(0),
        }
    }

    /// Validate `document`, build its response headers, and store it under its path.
    ///
    /// A second registration of one path replaces the entry.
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
        let content_type = if content_type.is_empty() {
            DEFAULT_CONTENT_TYPE
        } else {
            content_type.as_str()
        };
        let etag = if etag.is_empty() {
            let mut hasher = FnvHasher::default();
            hasher.write(&body);
            format!("\"{:016x}\"", hasher.finish())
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
        let replaced = self.entries.insert(
            path,
            CachedDiscoveryDoc {
                etag,
                headers,
                preflight,
                body,
            },
        );
        if replaced.is_none() {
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

    /// Remove the entry at `path` unless its stored `ETag` equals `etag`.
    ///
    /// Returns `true` when an entry was removed.
    pub fn withdraw_unless_etag(&self, path: &str, etag: &str) -> bool {
        let removed = self
            .entries
            .remove_if(path, |_, doc| doc.etag != etag)
            .is_some();
        if removed {
            self.path_counter(path).fetch_sub(1, Ordering::Relaxed);
        }
        removed
    }

    /// Cheap gate for the request path: `false` means [`Self::serve`] cannot answer `path`.
    ///
    /// With no entry outside `/.well-known/` this costs one atomic load for other paths,
    /// plus a prefix test and a second atomic load for `/.well-known/` paths. No shard lock is
    /// taken.
    #[inline]
    pub fn may_serve(&self, path: &str) -> bool {
        if self.other_paths.load(Ordering::Relaxed) != 0 {
            return true;
        }
        path.starts_with(WELL_KNOWN_PREFIX) && self.well_known_paths.load(Ordering::Relaxed) != 0
    }

    /// Answer `GET`, `HEAD`, and `OPTIONS` for a registered path.
    ///
    /// A path ending in slashes that names no document folds as a route path does: first to the
    /// path with one trailing slash, then to the path without them.
    ///
    /// `GET` and `HEAD` return 200, or 304 when `if_none_match` matches. `HEAD` and 304 carry an
    /// empty body. `OPTIONS` returns 204 with the preflight headers when the document has them.
    /// Every other case returns `None` so the request continues to CORS and routing.
    pub fn serve(
        &self,
        method: &Method,
        path: &str,
        if_none_match: Option<&str>,
    ) -> Option<DiscoveryResponse> {
        let doc = match self.entries.get(path) {
            Some(doc) => doc,
            None => {
                let (single, bare) = trailing_slash_forms(path)?;
                single
                    .and_then(|single| self.entries.get(single))
                    .or_else(|| self.entries.get(bare))?
            }
        };
        match *method {
            Method::GET | Method::HEAD => {
                let not_modified =
                    if_none_match.is_some_and(|candidates| etag_matches(candidates, &doc.etag));
                Some(DiscoveryResponse {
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
            Method::OPTIONS => doc.preflight.as_ref().map(|headers| DiscoveryResponse {
                status: StatusCode::NO_CONTENT,
                headers: headers.clone(),
                body: Bytes::new(),
            }),
            _ => None,
        }
    }

    /// Drain shared-memory worker withdraw frames every 250 ms until `shutdown` is cancelled.
    ///
    /// Each frame carries a path and the publishing worker's `ETag`. An entry whose stored
    /// `ETag` differs is withdrawn so the worker's Python route answers. Undecodable frames are
    /// skipped.
    pub fn spawn_shm_withdraw_forwarder(
        self: &Arc<Self>,
        lease_table: Arc<ShmLeaseTable>,
        shutdown: CancellationToken,
    ) -> tokio::task::JoinHandle<()> {
        let cache = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                for frame in lease_table.drain_channel(SHM_DISCOVERY_CHANNEL) {
                    if let Some((path, etag)) = decode_shm_discovery_frame(&frame.payload) {
                        cache.withdraw_unless_etag(path, etag);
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

    #[test]
    fn register_and_serve_custom_headers() {
        let cache = WellKnownDiscoveryCache::new();
        cache.register_document(server_card()).unwrap();

        let ok = cache.serve(&Method::GET, SERVER_CARD_PATH, None).unwrap();
        let not_modified = cache
            .serve(&Method::GET, SERVER_CARD_PATH, Some("\"card-1\""))
            .unwrap();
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

        let head = cache.serve(&Method::HEAD, SERVER_CARD_PATH, None).unwrap();
        assert_eq!(head.status, StatusCode::OK);
        assert!(head.body.is_empty());
        assert_eq!(head.headers, ok.headers);
        assert!(cache.serve(&Method::POST, SERVER_CARD_PATH, None).is_none());
    }

    #[test]
    fn trailing_slashes_fold_onto_a_registered_document() {
        let cache = WellKnownDiscoveryCache::new();
        cache.register_document(server_card()).unwrap();
        cache
            .register_document(DiscoveryDocument {
                path: "/.well-known/dir/".to_owned(),
                body: Bytes::from_static(b"dir"),
                ..DiscoveryDocument::default()
            })
            .unwrap();

        for path in ["/mcp/server-card/", "/mcp/server-card//"] {
            let folded = cache.serve(&Method::GET, path, None).unwrap();
            assert_eq!(folded.body.as_ref(), br#"{"name":"vertebra"}"#, "{path}");
        }
        let dir = cache
            .serve(&Method::GET, "/.well-known/dir//", None)
            .unwrap();
        assert_eq!(dir.body.as_ref(), b"dir");
        assert!(
            cache
                .serve(&Method::GET, "/.well-known/dir", None)
                .is_none()
        );
        assert!(
            cache
                .serve(&Method::GET, "/mcp/server-car/", None)
                .is_none()
        );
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

        let response = cache
            .serve(&Method::GET, "/.well-known/mcp.json", None)
            .unwrap();
        assert_eq!(
            header_values(&response.headers, "content-type"),
            ["application/json"]
        );
        assert_eq!(
            header_values(&response.headers, "cache-control"),
            ["public, max-age=60, must-revalidate"]
        );
        let etag = header_values(&response.headers, "etag").remove(0);
        assert_eq!(etag.len(), 18);
        assert!(etag.starts_with('"') && etag.ends_with('"'));
        assert!(
            etag.trim_matches('"')
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit())
        );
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
                let response = cache
                    .serve(&method, SERVER_CARD_PATH, Some(if_none_match))
                    .unwrap();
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

        let preflight = cache
            .serve(&Method::OPTIONS, SERVER_CARD_PATH, None)
            .unwrap();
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
        assert!(
            cache
                .serve(&Method::OPTIONS, "/.well-known/mcp.json", None)
                .is_none()
        );
    }

    #[test]
    fn non_well_known_path_is_gated() {
        let cache = WellKnownDiscoveryCache::new();
        assert!(!cache.may_serve(SERVER_CARD_PATH));
        assert!(!cache.may_serve("/.well-known/mcp.json"));

        cache
            .register_document(DiscoveryDocument {
                path: "/.well-known/mcp.json".to_owned(),
                body: Bytes::from_static(b"{}"),
                ..DiscoveryDocument::default()
            })
            .unwrap();
        assert!(cache.may_serve("/.well-known/mcp.json"));
        assert!(cache.may_serve("/.well-known/unregistered"));
        assert!(!cache.may_serve(SERVER_CARD_PATH));

        cache.register_document(server_card()).unwrap();
        cache.register_document(server_card()).unwrap();
        assert!(cache.may_serve(SERVER_CARD_PATH));
        assert_eq!(cache.other_paths.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn withdraw_unless_etag_keeps_matching_entry() {
        let cache = WellKnownDiscoveryCache::new();
        cache.register_document(server_card()).unwrap();

        assert!(!cache.withdraw_unless_etag(SERVER_CARD_PATH, "\"card-1\""));
        assert!(cache.serve(&Method::GET, SERVER_CARD_PATH, None).is_some());
        assert!(cache.may_serve(SERVER_CARD_PATH));

        assert!(cache.withdraw_unless_etag(SERVER_CARD_PATH, "\"card-2\""));
        assert!(cache.serve(&Method::GET, SERVER_CARD_PATH, None).is_none());
        assert!(!cache.may_serve(SERVER_CARD_PATH));
        assert!(!cache.withdraw_unless_etag(SERVER_CARD_PATH, "\"card-2\""));
        assert_eq!(cache.other_paths.load(Ordering::Relaxed), 0);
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
