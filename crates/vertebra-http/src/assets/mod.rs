//! Asset serving, Vite manifest resolution, pre-compressed sidecars (`.zst`/`.br`/`.gz`), `ETag`/`304`, and HTTP `Range` (`206`).

mod index;
mod isolation;
mod streaming;

pub(crate) use index::is_protected_build_metadata;
pub use isolation::{CrossOriginIsolationMode, CrossOriginIsolationPolicy};
#[cfg(test)]
pub(crate) use streaming::STREAM_FRAME_BYTES;
pub(crate) use streaming::{AssetBody, STREAM_THRESHOLD_BYTES, StaticAssetResponse, stream_file};

use http::{HeaderMap, HeaderValue, Response, StatusCode, header};
use http_body_util::Full;
use hyper::body::Bytes;
use index::{
    AssetIndex, CachePolicy, LiveResolveRequest, MAX_INDEXED_FILES, Target, canonicalize_existing,
    has_blocked_dotfile_segment, has_parent_segment, weak_etag,
};
use serde::Deserialize;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::sync::atomic::Ordering;
use streaming::{RangePlan, open_and_read, parse_byte_range};
use tracing::warn;

/// How an [`AssetManager`] resolves request paths against its directory.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum AssetDirectoryMode {
    /// Resolve every request against the filesystem; files added at run time are served.
    #[default]
    Live,
    /// Index the directory at startup when a Vite manifest parses; otherwise stay live.
    IndexedWhenManifest,
    /// Index the directory at startup; a file added later is a miss until restart.
    Indexed,
}

/// Configuration for static asset serving, pre-compression, caching, and range requests.
#[derive(Debug, Clone)]
pub struct StaticAssetServeConfig {
    /// Serve pre-compressed `.zst`, `.br`, and `.gz` sidecar files when present.
    pub precompressed: bool,
    /// Emit `ETag` headers and honor `If-None-Match` with `304 Not Modified`.
    pub etag: bool,
    /// Support HTTP `Range: bytes=start-end` (`206 Partial Content`).
    pub range_requests: bool,
    /// Max-age in seconds for immutable fingerprinted assets (default: 31536000).
    pub immutable_max_age_secs: u64,
    /// Max-age in seconds for non-fingerprinted assets (default: 0 / must-revalidate).
    pub default_max_age_secs: u64,
    /// Fall back to `index.html` when a requested sub-path does not exist (default: true).
    pub spa_fallback: bool,
    /// Live resolution or a startup index of the directory (default: live).
    pub directory_mode: AssetDirectoryMode,
    /// Total bytes of fingerprinted bodies an indexed manager keeps in memory (default: 64 MiB).
    pub body_cache_bytes: usize,
    /// Largest single body an indexed manager caches (default: 1 MiB).
    pub body_cache_file_bytes: u64,
    /// Allow following symlinks that resolve outside the static root directory (default: false).
    pub follow_symlinks: bool,
    /// Allow serving dot-prefixed files and directories other than root `.well-known` (default: false).
    pub allow_dotfiles: bool,
}

impl Default for StaticAssetServeConfig {
    fn default() -> Self {
        Self {
            precompressed: true,
            etag: true,
            range_requests: true,
            immutable_max_age_secs: 31_536_000,
            default_max_age_secs: 0,
            spa_fallback: true,
            directory_mode: AssetDirectoryMode::Live,
            body_cache_bytes: 64 * 1024 * 1024,
            body_cache_file_bytes: 1024 * 1024,
            follow_symlinks: false,
            allow_dotfiles: false,
        }
    }
}

/// A single entry from the Vite manifest (`manifest.json`).
#[derive(Deserialize, Debug, Clone)]
pub struct ManifestEntry {
    pub file: String,
    pub src: Option<String>,
    #[serde(rename = "isEntry")]
    pub is_entry: Option<bool>,
    pub imports: Option<Vec<String>>,
    pub css: Option<Vec<String>>,
    pub assets: Option<Vec<String>>,
    pub integrity: Option<String>,
    pub crossorigin: Option<String>,
}

/// Parsed Vite manifest mapping source paths to build outputs.
pub type Manifest = HashMap<String, ManifestEntry>;

/// Manages static-file serving and Vite manifest lookup.
pub struct AssetManager {
    static_dir: PathBuf,
    #[cfg(test)]
    manifest: Option<Manifest>,
    policy: CachePolicy,
    index_links: Vec<HeaderValue>,
    canonical_root: OnceLock<Option<PathBuf>>,
    index: Option<AssetIndex>,
    config: StaticAssetServeConfig,
}

impl AssetManager {
    /// Create a new `AssetManager` with default static asset serving configuration.
    #[cfg(test)]
    fn new(static_dir: Option<&str>, dev_proxy_url: Option<String>) -> Self {
        Self::with_config(static_dir, dev_proxy_url, StaticAssetServeConfig::default())
    }

    /// Create a new `AssetManager` with explicit `StaticAssetServeConfig`.
    pub fn with_config(
        static_dir: Option<&str>,
        dev_proxy_url: Option<String>,
        config: StaticAssetServeConfig,
    ) -> Self {
        Self::build(static_dir, dev_proxy_url, config, MAX_INDEXED_FILES)
    }

    fn build(
        static_dir: Option<&str>,
        dev_proxy_url: Option<String>,
        config: StaticAssetServeConfig,
        max_indexed_files: usize,
    ) -> Self {
        let static_path = static_dir.map(PathBuf::from).unwrap_or_default();
        let manifest = if dev_proxy_url.is_none() && static_path.exists() {
            Self::load_manifest(&static_path)
        } else {
            None
        };
        let policy = CachePolicy::new(manifest.as_ref(), &config);
        let index_links = manifest.as_ref().map(preload_links).unwrap_or_default();
        let canonical_root = OnceLock::new();
        if let Some(found) = canonicalize_existing(&static_path) {
            let _ = canonical_root.set(found);
        }
        let wants_index = dev_proxy_url.is_none()
            && match config.directory_mode {
                AssetDirectoryMode::Live => false,
                AssetDirectoryMode::IndexedWhenManifest => manifest.is_some(),
                AssetDirectoryMode::Indexed => true,
            };
        let index = match canonical_root.get() {
            Some(Some(root)) if wants_index => {
                let index = AssetIndex::build(root, &policy, &config, max_indexed_files);
                if index.is_none() {
                    warn!(
                        directory = %static_path.display(),
                        limit = max_indexed_files,
                        "asset directory exceeds the startup index limit; serving it live"
                    );
                }
                index
            }
            _ => None,
        };
        Self {
            static_dir: static_path,
            #[cfg(test)]
            manifest,
            policy,
            index_links,
            canonical_root,
            index,
            config,
        }
    }

    fn load_manifest(static_dir: &Path) -> Option<Manifest> {
        let v5_path = static_dir.join(".vite/manifest.json");
        let v4_path = static_dir.join("manifest.json");
        let path = if v5_path.exists() { v5_path } else { v4_path };
        std::fs::read_to_string(path)
            .ok()
            .and_then(|content| serde_json::from_str(&content).ok())
    }

    /// Resolve a source entry to its hashed output file path.
    #[cfg(test)]
    fn resolve_entry(&self, entry: &str) -> Option<String> {
        self.manifest.as_ref()?.get(entry).map(|e| e.file.clone())
    }

    /// Whether requests are answered from a startup index instead of the live filesystem.
    #[cfg(test)]
    pub(crate) fn is_indexed(&self) -> bool {
        self.index.is_some()
    }

    /// Serve a static file without request headers (convenience wrapper around `serve_static_request`).
    #[cfg(test)]
    pub async fn serve_static(&self, path: &str) -> Option<Response<Full<Bytes>>> {
        let empty = HeaderMap::new();
        self.serve_static_request(path, &empty).await
    }

    /// Serve a static file honoring `Accept-Encoding` (`.zst`/`.br`/`.gz`), `If-None-Match` (`304`), and `Range` (`206`).
    pub async fn serve_static_request(
        &self,
        path: &str,
        req_headers: &HeaderMap,
    ) -> Option<Response<Full<Bytes>>> {
        self.serve_static_representation(
            path,
            req_headers,
            true,
            !self.config.follow_symlinks,
            false,
        )
        .await?
        .into_full()
        .await
    }

    pub(crate) async fn serve_static_representation(
        &self,
        path: &str,
        req_headers: &HeaderMap,
        allow_spa_fallback: bool,
        confine_to_root: bool,
        head_only: bool,
    ) -> Option<StaticAssetResponse> {
        let clean = path.trim_matches('/');
        if has_parent_segment(clean) {
            return None;
        }
        if is_protected_build_metadata(clean) {
            return Some(StaticAssetResponse::new(
                StatusCode::NOT_FOUND,
                HeaderMap::new(),
                AssetBody::Empty,
                "text/plain; charset=utf-8",
            ));
        }
        if !self.config.allow_dotfiles && has_blocked_dotfile_segment(clean) {
            return None;
        }
        let range = req_headers
            .get(header::RANGE)
            .and_then(|v| v.to_str().ok())
            .filter(|_| self.config.range_requests);
        let accept_enc = req_headers
            .get(header::ACCEPT_ENCODING)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let want_sidecar = self.config.precompressed && range.is_none();
        let mut target = match &self.index {
            Some(index) => {
                self.select_indexed(index, clean, allow_spa_fallback, accept_enc, want_sidecar)?
            }
            None => {
                let if_none_match = if self.config.etag {
                    req_headers
                        .get_all(header::IF_NONE_MATCH)
                        .iter()
                        .filter_map(|v| v.to_str().ok())
                        .map(str::to_owned)
                        .collect()
                } else {
                    Vec::new()
                };
                self.select_live(LiveResolveRequest {
                    clean: clean.to_owned(),
                    allow_spa_fallback,
                    confine: confine_to_root,
                    allow_dotfiles: self.config.allow_dotfiles,
                    accept_encoding: accept_enc.to_owned(),
                    want_sidecar,
                    if_none_match,
                    range: range.map(str::to_owned),
                    head_only,
                    inline_limit: STREAM_THRESHOLD_BYTES,
                })
                .await?
            }
        };

        if self.config.etag
            && target.etag.to_str().is_ok_and(|et| {
                req_headers
                    .get_all(header::IF_NONE_MATCH)
                    .iter()
                    .filter_map(|v| v.to_str().ok())
                    .any(|inm| crate::response::etag_matches_if_none_match(inm, et))
            })
        {
            let mut headers = HeaderMap::with_capacity(4);
            headers.insert(header::ETAG, target.etag);
            headers.insert(header::CACHE_CONTROL, target.cache_control);
            match (self.config.precompressed, target.is_index) {
                (true, true) => {
                    headers.insert(
                        header::VARY,
                        HeaderValue::from_static("Accept-Encoding, Accept"),
                    );
                }
                (true, false) => {
                    headers.insert(header::VARY, HeaderValue::from_static("Accept-Encoding"));
                }
                (false, true) => {
                    headers.insert(header::VARY, HeaderValue::from_static("Accept"));
                }
                (false, false) => {}
            }
            return Some(StaticAssetResponse::new(
                StatusCode::NOT_MODIFIED,
                headers,
                AssetBody::Empty,
                target.mime,
            ));
        }

        if head_only {
            let plan = match range {
                None => RangePlan::Full,
                Some(raw) => parse_byte_range(raw, target.len)
                    .map_or(RangePlan::Unsatisfiable, |(start, end)| {
                        RangePlan::Partial(start, end)
                    }),
            };
            let etag = target.etag.clone();
            return self.respond(target, plan, etag, None, AssetBody::Empty);
        }

        if range.is_none()
            && let Some((_, asset, sidecar)) = target.indexed
            && !asset.replaced.load(Ordering::Acquire)
            && let Some(body) = asset.body_slot(sidecar).get()
        {
            let etag = target.etag.clone();
            let body = body.clone();
            let len = body.len() as u64;
            return self.respond(
                target,
                RangePlan::Full,
                etag,
                Some(len),
                AssetBody::Bytes(body),
            );
        }

        let cache_target = target.indexed.filter(|(index, asset, _)| {
            range.is_none()
                && asset.cacheable
                && !asset.replaced.load(Ordering::Acquire)
                && index.cache_remaining.load(Ordering::Acquire) > 0
        });
        let inline_limit = if cache_target.is_some() {
            self.config
                .body_cache_file_bytes
                .max(STREAM_THRESHOLD_BYTES)
        } else {
            STREAM_THRESHOLD_BYTES
        };
        let opened = if let Some(preopened) = target.opened.take() {
            preopened
        } else {
            let read_path =
                std::mem::replace(&mut target.read_path, Cow::Borrowed(Path::new(""))).into_owned();
            let owned_range = range.map(str::to_owned);
            tokio::task::spawn_blocking(move || {
                open_and_read(&read_path, owned_range.as_deref(), inline_limit)
            })
            .await
            .ok()??
        };

        let mut etag = target.etag.clone();
        if let Some((_, asset, None)) = target.indexed {
            etag = asset.refresh(opened.len, opened.mtime_secs)?;
            target.len = opened.len;
        } else if target.indexed.is_none() && target.encoding.is_none() {
            target.len = opened.len;
            etag = weak_etag(opened.len, opened.mtime_secs, None)?;
        }

        if let Some((index, asset, sidecar)) = cache_target
            && !asset.replaced.load(Ordering::Acquire)
            && let Some(body) = &opened.body
            && (body.len() as u64) <= self.config.body_cache_file_bytes
            && index.reserve(body.len())
            && asset.body_slot(sidecar).set(body.clone()).is_err()
        {
            index.refund(body.len());
        }

        let body_len = match (opened.plan, &opened.body) {
            (_, Some(body)) => body.len() as u64,
            (RangePlan::Partial(start, end), None) => end - start + 1,
            _ => opened.len,
        };
        let body = match (opened.plan, opened.body, opened.file) {
            (RangePlan::Unsatisfiable, _, _) => AssetBody::Empty,
            (_, Some(body), _) => AssetBody::Bytes(body),
            (RangePlan::Partial(start, end), None, Some(file)) => AssetBody::File {
                file,
                start,
                len: end - start + 1,
            },
            (RangePlan::Full, None, Some(file)) => AssetBody::File {
                file,
                start: 0,
                len: opened.len,
            },
            _ => return None,
        };
        self.respond(target, opened.plan, etag, Some(body_len), body)
    }

    /// Build the 200, 206, or 416 response for `target`.
    ///
    /// `body_len` is the exact length of `body`; `None` means a header-only reply whose
    /// `Content-Length` comes from the representation metadata.
    fn respond(
        &self,
        target: Target<'_>,
        plan: RangePlan,
        etag: HeaderValue,
        body_len: Option<u64>,
        body: AssetBody,
    ) -> Option<StaticAssetResponse> {
        let mime = target.mime;
        let mut headers = HeaderMap::with_capacity(8);
        let status = match plan {
            RangePlan::Unsatisfiable => {
                headers.insert(
                    header::CONTENT_RANGE,
                    HeaderValue::try_from(format!("bytes */{}", target.len)).ok()?,
                );
                return Some(StaticAssetResponse::new(
                    StatusCode::RANGE_NOT_SATISFIABLE,
                    headers,
                    AssetBody::Empty,
                    mime,
                ));
            }
            RangePlan::Partial(start, end) => {
                headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(mime));
                headers.insert(
                    header::X_CONTENT_TYPE_OPTIONS,
                    HeaderValue::from_static("nosniff"),
                );
                headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
                headers.insert(
                    header::CONTENT_RANGE,
                    HeaderValue::try_from(format!("bytes {start}-{end}/{}", target.len)).ok()?,
                );
                headers.insert(
                    header::CONTENT_LENGTH,
                    HeaderValue::from(body_len.unwrap_or(end - start + 1)),
                );
                headers.insert(header::CACHE_CONTROL, target.cache_control);
                if self.config.etag {
                    headers.insert(header::ETAG, etag);
                }
                StatusCode::PARTIAL_CONTENT
            }
            RangePlan::Full => {
                headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(mime));
                headers.insert(
                    header::X_CONTENT_TYPE_OPTIONS,
                    HeaderValue::from_static("nosniff"),
                );
                headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
                headers.insert(header::CACHE_CONTROL, target.cache_control);
                headers.insert(
                    header::VARY,
                    if target.is_index {
                        HeaderValue::from_static("Accept-Encoding, Accept")
                    } else {
                        HeaderValue::from_static("Accept-Encoding")
                    },
                );
                if self.config.etag {
                    headers.insert(header::ETAG, etag);
                }
                if let Some(encoding) = target.encoding {
                    headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static(encoding));
                }
                if target.is_index {
                    for link in &self.index_links {
                        headers.append(header::LINK, link.clone());
                    }
                }
                headers.insert(
                    header::CONTENT_LENGTH,
                    HeaderValue::from(body_len.unwrap_or(target.representation_len)),
                );
                StatusCode::OK
            }
        };
        Some(StaticAssetResponse::new(status, headers, body, mime))
    }
}
/// `Link` preload values for the `index.html` entry: its script, its CSS, and each transitive import once.
fn preload_links(manifest: &Manifest) -> Vec<HeaderValue> {
    let Some(entry) = manifest.get("index.html") else {
        return Vec::new();
    };
    let entries_by_file: HashMap<&str, &ManifestEntry> = manifest
        .values()
        .map(|item| (item.file.as_str(), item))
        .collect();
    fn resolve_cors<'a>(cors: Option<&'a str>, integrity: Option<&str>) -> Option<&'a str> {
        if let Some(raw) = cors {
            let trimmed = raw.trim();
            return Some(if trimmed.is_empty() {
                "anonymous"
            } else {
                trimmed
            });
        }
        if integrity.is_some_and(|val| !val.trim().is_empty()) {
            return Some("anonymous");
        }
        None
    }
    let mut links = Vec::new();
    let mut push = |file: &str, rel: &str, kind: &str, cors: Option<&str>| {
        let formatted = match cors {
            Some(mode) => format!("</{file}>; rel={rel}; as={kind}; crossorigin={mode}"),
            None => format!("</{file}>; rel={rel}; as={kind}"),
        };
        if let Ok(value) = HeaderValue::try_from(formatted) {
            links.push(value);
        }
    };
    let mut visited: HashSet<&str> = HashSet::new();
    let mut css_seen: HashSet<&str> = HashSet::new();
    let mut script_seen: HashSet<&str> = HashSet::from([entry.file.as_str()]);
    push(
        &entry.file,
        "modulepreload",
        "script",
        resolve_cors(entry.crossorigin.as_deref(), entry.integrity.as_deref()),
    );
    let mut stack: Vec<&str> = vec!["index.html"];
    while let Some(key) = stack.pop() {
        if !visited.insert(key) {
            continue;
        }
        let Some(chunk) = manifest.get(key) else {
            continue;
        };
        if script_seen.insert(chunk.file.as_str()) {
            push(
                &chunk.file,
                "modulepreload",
                "script",
                resolve_cors(chunk.crossorigin.as_deref(), chunk.integrity.as_deref()),
            );
        }
        for css in chunk.css.iter().flatten() {
            if css_seen.insert(css.as_str()) {
                let css_entry = manifest
                    .get(css.as_str())
                    .or_else(|| entries_by_file.get(css.as_str()).copied());
                let css_cors = resolve_cors(
                    css_entry
                        .and_then(|item| item.crossorigin.as_deref())
                        .or(chunk.crossorigin.as_deref()),
                    css_entry.and_then(|item| item.integrity.as_deref()),
                );
                push(css, "preload", "style", css_cors);
            }
        }
        stack.extend(chunk.imports.iter().flatten().map(String::as_str));
    }
    links
}

#[cfg(test)]
mod tests;
