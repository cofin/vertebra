//! Asset serving, Vite manifest resolution, pre-compressed sidecars (`.zst`/`.br`/`.gz`), `ETag`/`304`, and HTTP `Range` (`206`).

use std::collections::{HashMap, HashSet};
use std::io::SeekFrom;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::UNIX_EPOCH;

use http::{HeaderMap, HeaderName, HeaderValue, Response, StatusCode, header};
use http_body_util::Full;
use hyper::body::Bytes;
use serde::Deserialize;
use tokio::io::{AsyncReadExt, AsyncSeekExt};

const CROSS_ORIGIN_RESOURCE_POLICY: HeaderName =
    HeaderName::from_static("cross-origin-resource-policy");
const CROSS_ORIGIN_OPENER_POLICY: HeaderName =
    HeaderName::from_static("cross-origin-opener-policy");
const CROSS_ORIGIN_EMBEDDER_POLICY: HeaderName =
    HeaderName::from_static("cross-origin-embedder-policy");
const SEC_FETCH_DEST: HeaderName = HeaderName::from_static("sec-fetch-dest");

/// Cross-origin embedder policy selected for a frontend deployment.
#[derive(Debug, Default, Clone, Copy, Eq, PartialEq, Deserialize, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum CrossOriginIsolationMode {
    #[default]
    Off,
    RequireCorp,
    Credentialless,
}

/// Isolation policy for the explicitly selected private frontend mount.
#[derive(Debug, Clone, Deserialize, serde::Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct CrossOriginIsolationPolicy {
    pub mode: CrossOriginIsolationMode,
    pub frontend_prefix: String,
    pub worker_paths: Vec<String>,
    pub shared_asset_prefixes: Vec<String>,
}

impl Default for CrossOriginIsolationPolicy {
    fn default() -> Self {
        Self {
            mode: CrossOriginIsolationMode::Off,
            frontend_prefix: "/".into(),
            worker_paths: Vec::new(),
            shared_asset_prefixes: Vec::new(),
        }
    }
}

impl CrossOriginIsolationPolicy {
    /// Validate the canonical paths carried by the Python offload plan.
    pub fn validate(&self) -> Result<(), String> {
        if !valid_isolation_path(&self.frontend_prefix) {
            return Err(
                "cross-origin isolation requires an absolute, unescaped frontend prefix".into(),
            );
        }
        for path in &self.shared_asset_prefixes {
            if !valid_isolation_path(path)
                || *path == self.frontend_prefix
                || self.relative_path(path).is_none()
            {
                return Err(format!(
                    "shared asset path {path:?} must be below the frontend prefix"
                ));
            }
        }
        for path in &self.worker_paths {
            if !valid_isolation_path(path)
                || path == "/"
                || self.relative_path(path).is_none()
                || self.is_shared(path)
            {
                return Err(format!(
                    "worker path {path:?} must be inside the private frontend scope"
                ));
            }
        }
        Ok(())
    }

    /// Return whether any isolation headers are enabled.
    pub fn enabled(&self) -> bool {
        self.mode != CrossOriginIsolationMode::Off
    }

    /// Match the configured scope at a path segment boundary.
    pub fn relative_path<'a>(&self, path: &'a str) -> Option<&'a str> {
        relative_to_prefix(path, &self.frontend_prefix)
    }

    /// True for an explicitly shared subtree inside the frontend.
    pub fn is_shared(&self, path: &str) -> bool {
        self.shared_asset_prefixes
            .iter()
            .any(|prefix| relative_to_prefix(path, prefix).is_some())
    }

    /// Apply the frontend policy after any static mount headers have been merged.
    pub(crate) fn apply(
        &self,
        path: &str,
        mime: &str,
        request_headers: &HeaderMap,
        status: StatusCode,
        headers: &mut HeaderMap,
    ) {
        if !self.enabled()
            || self.relative_path(path).is_none()
            || self.is_shared(path)
            || !(status.is_success() || status == StatusCode::NOT_MODIFIED)
        {
            return;
        }
        let document = mime == "text/html";
        let explicit_worker = self.worker_paths.iter().any(|worker| worker == path);
        let script = mime == "application/javascript";
        let worker = explicit_worker
            || (script
                && request_headers
                    .get(SEC_FETCH_DEST)
                    .and_then(|value| value.to_str().ok())
                    .is_some_and(|dest| {
                        matches!(dest, "worker" | "sharedworker" | "serviceworker")
                    }));
        if script && !explicit_worker && !varies_on_fetch_destination(headers) {
            headers.append(header::VARY, HeaderValue::from_static("Sec-Fetch-Dest"));
        }
        headers.insert(
            CROSS_ORIGIN_RESOURCE_POLICY,
            HeaderValue::from_static("same-origin"),
        );
        if document {
            headers.insert(
                CROSS_ORIGIN_OPENER_POLICY,
                HeaderValue::from_static("same-origin"),
            );
        } else {
            headers.remove(CROSS_ORIGIN_OPENER_POLICY);
        }
        if document || worker {
            let coep = match self.mode {
                CrossOriginIsolationMode::RequireCorp => "require-corp",
                CrossOriginIsolationMode::Credentialless => "credentialless",
                CrossOriginIsolationMode::Off => return,
            };
            headers.insert(CROSS_ORIGIN_EMBEDDER_POLICY, HeaderValue::from_static(coep));
        } else {
            headers.remove(CROSS_ORIGIN_EMBEDDER_POLICY);
        }
    }
}

fn valid_isolation_path(path: &str) -> bool {
    path == "/"
        || (path.starts_with('/')
            && !path.ends_with('/')
            && !path.contains("//")
            && !path.split('/').any(|segment| matches!(segment, "." | ".."))
            && path
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"/._~!$&'()*+,;=:@-".contains(&byte)))
}

fn relative_to_prefix<'a>(path: &'a str, prefix: &str) -> Option<&'a str> {
    if prefix == "/" {
        return Some(path);
    }
    if path == prefix {
        return Some("/");
    }
    path.strip_prefix(prefix)
        .filter(|suffix| suffix.starts_with('/'))
}

fn varies_on_fetch_destination(headers: &HeaderMap) -> bool {
    headers.get_all(header::VARY).iter().any(|value| {
        value.to_str().is_ok_and(|value| {
            value.split(',').any(|field| {
                let field = field.trim();
                field == "*" || field.eq_ignore_ascii_case("sec-fetch-dest")
            })
        })
    })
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
}

/// Parsed Vite manifest mapping source paths to build outputs.
pub type Manifest = HashMap<String, ManifestEntry>;

/// Manages static-file serving and Vite manifest lookup.
pub struct AssetManager {
    static_dir: PathBuf,
    dev_proxy_url: Option<String>,
    manifest: Option<Manifest>,
    fingerprinted: HashSet<String>,
    index_links: Vec<HeaderValue>,
    canonical_root: OnceLock<Option<PathBuf>>,
    config: StaticAssetServeConfig,
}

pub(crate) struct StaticAssetResponse {
    pub response: Response<Full<Bytes>>,
    pub mime: &'static str,
}

impl StaticAssetResponse {
    fn new(status: StatusCode, headers: HeaderMap, body: Bytes, mime: &'static str) -> Self {
        let mut response = Response::new(Full::new(body));
        *response.status_mut() = status;
        *response.headers_mut() = headers;
        Self { response, mime }
    }
}

/// A live request resolved against the filesystem in one blocking hop.
struct ResolvedAsset {
    effective: PathBuf,
    read_path: PathBuf,
    len: u64,
    mtime_secs: u64,
    sidecar: Option<(PathBuf, &'static str)>,
    spa_fallback: bool,
}

impl AssetManager {
    /// Create a new `AssetManager` with default static asset serving configuration.
    pub fn new(static_dir: Option<&str>, dev_proxy_url: Option<String>) -> Self {
        Self::with_config(static_dir, dev_proxy_url, StaticAssetServeConfig::default())
    }

    /// Create a new `AssetManager` with explicit `StaticAssetServeConfig`.
    pub fn with_config(
        static_dir: Option<&str>,
        dev_proxy_url: Option<String>,
        config: StaticAssetServeConfig,
    ) -> Self {
        let static_path = static_dir.map(PathBuf::from).unwrap_or_default();
        let manifest = if dev_proxy_url.is_none() && static_path.exists() {
            Self::load_manifest(&static_path)
        } else {
            None
        };
        let fingerprinted = manifest
            .as_ref()
            .map(fingerprinted_outputs)
            .unwrap_or_default();
        let index_links = manifest.as_ref().map(preload_links).unwrap_or_default();
        let canonical_root = OnceLock::new();
        if let Some(found) = canonicalize_existing(&static_path) {
            let _ = canonical_root.set(found);
        }
        Self {
            static_dir: static_path,
            dev_proxy_url,
            manifest,
            fingerprinted,
            index_links,
            canonical_root,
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
    pub fn resolve_entry(&self, entry: &str) -> Option<String> {
        self.manifest.as_ref()?.get(entry).map(|e| e.file.clone())
    }

    /// Whether the manager is configured for dev-proxy mode.
    pub fn is_dev_proxy(&self) -> bool {
        self.dev_proxy_url.is_some()
    }

    /// The dev-proxy base URL, if configured.
    pub fn dev_proxy_url(&self) -> Option<&str> {
        self.dev_proxy_url.as_deref()
    }

    /// Whether the static directory exists on disk.
    pub fn has_static_dir(&self) -> bool {
        self.static_dir.exists()
    }

    /// Serve a static file without request headers (convenience wrapper around `serve_static_request`).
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
        self.serve_static_representation(path, req_headers, true, false)
            .await
            .map(|asset| asset.response)
    }

    pub(crate) async fn serve_static_representation(
        &self,
        path: &str,
        req_headers: &HeaderMap,
        allow_spa_fallback: bool,
        confine_to_root: bool,
    ) -> Option<StaticAssetResponse> {
        let clean = path.trim_start_matches('/');
        if has_parent_segment(clean) {
            return None;
        }
        if is_protected_build_metadata(clean) {
            return Some(StaticAssetResponse::new(
                StatusCode::NOT_FOUND,
                HeaderMap::new(),
                Bytes::new(),
                "application/octet-stream",
            ));
        }
        let range_header = req_headers.get(header::RANGE).and_then(|v| v.to_str().ok());
        let accept_enc = req_headers
            .get(header::ACCEPT_ENCODING)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let want_sidecar = self.config.precompressed && range_header.is_none();
        let resolved = self
            .resolve(
                clean,
                allow_spa_fallback,
                confine_to_root,
                accept_enc,
                want_sidecar,
            )
            .await?;

        let mime = mime_for_path(&resolved.effective);
        let total_len = resolved.len;
        let content_encoding = resolved.sidecar.as_ref().map(|(_, encoding)| *encoding);
        let etag = HeaderValue::try_from(match content_encoding {
            Some(enc) => format!("W/\"{:x}-{:x}-{enc}\"", total_len, resolved.mtime_secs),
            None => format!("W/\"{:x}-{:x}\"", total_len, resolved.mtime_secs),
        })
        .ok()?;

        let fingerprinted = if self.manifest.is_some() {
            !resolved.spa_fallback && self.fingerprinted.contains(clean)
        } else {
            is_fingerprinted_filename(&resolved.effective)
        };
        let cache_control = if fingerprinted {
            HeaderValue::try_from(format!(
                "public, max-age={}, immutable",
                self.config.immutable_max_age_secs
            ))
            .ok()?
        } else if self.config.default_max_age_secs > 0 {
            HeaderValue::try_from(format!(
                "public, max-age={}",
                self.config.default_max_age_secs
            ))
            .ok()?
        } else {
            HeaderValue::from_static("public, max-age=0, must-revalidate")
        };

        let mut headers = HeaderMap::new();
        if self.config.etag
            && let Some(inm) = req_headers
                .get(header::IF_NONE_MATCH)
                .and_then(|v| v.to_str().ok())
            && (inm.trim() == "*" || inm.split(',').any(|tag| tag.trim() == etag))
        {
            headers.insert(header::ETAG, etag);
            headers.insert(header::CACHE_CONTROL, cache_control);
            if self.config.precompressed {
                headers.insert(header::VARY, HeaderValue::from_static("Accept-Encoding"));
            }
            return Some(StaticAssetResponse::new(
                StatusCode::NOT_MODIFIED,
                headers,
                Bytes::new(),
                mime,
            ));
        }

        if self.config.range_requests
            && let Some(raw_range) = range_header
        {
            let Some((start, end_inclusive)) = parse_byte_range(raw_range, total_len) else {
                headers.insert(
                    header::CONTENT_RANGE,
                    HeaderValue::try_from(format!("bytes */{total_len}")).ok()?,
                );
                return Some(StaticAssetResponse::new(
                    StatusCode::RANGE_NOT_SATISFIABLE,
                    headers,
                    Bytes::new(),
                    mime,
                ));
            };
            let take_len = (end_inclusive - start + 1) as usize;
            let mut fh = tokio::fs::File::open(&resolved.read_path).await.ok()?;
            fh.seek(SeekFrom::Start(start)).await.ok()?;
            let mut buf = vec![0u8; take_len];
            fh.read_exact(&mut buf).await.ok()?;
            headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(mime));
            headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
            headers.insert(
                header::CONTENT_RANGE,
                HeaderValue::try_from(format!("bytes {start}-{end_inclusive}/{total_len}")).ok()?,
            );
            headers.insert(header::CONTENT_LENGTH, HeaderValue::from(take_len));
            headers.insert(header::CACHE_CONTROL, cache_control);
            if self.config.etag {
                headers.insert(header::ETAG, etag);
            }
            return Some(StaticAssetResponse::new(
                StatusCode::PARTIAL_CONTENT,
                headers,
                Bytes::from(buf),
                mime,
            ));
        }

        let is_index_document = resolved.effective.ends_with("index.html");
        let read_target = match resolved.sidecar {
            Some((sidecar, _)) => sidecar,
            None => resolved.read_path,
        };
        let content = tokio::fs::read(&read_target).await.ok()?;

        headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(mime));
        headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
        headers.insert(header::CACHE_CONTROL, cache_control);
        headers.insert(header::VARY, HeaderValue::from_static("Accept-Encoding"));
        if self.config.etag {
            headers.insert(header::ETAG, etag);
        }
        if let Some(enc) = content_encoding {
            headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static(enc));
        }
        if is_index_document {
            for link in &self.index_links {
                headers.append(header::LINK, link.clone());
            }
        }

        Some(StaticAssetResponse::new(
            StatusCode::OK,
            headers,
            Bytes::from(content),
            mime,
        ))
    }

    /// Resolve one live request on the blocking pool, canonicalizing the root on first use.
    async fn resolve(
        &self,
        clean: &str,
        allow_spa_fallback: bool,
        confine: bool,
        accept_encoding: &str,
        want_sidecar: bool,
    ) -> Option<ResolvedAsset> {
        let root = self.static_dir.clone();
        let known_root = if confine {
            self.canonical_root.get().cloned()
        } else {
            Some(None)
        };
        let clean = clean.to_owned();
        let accept_encoding = accept_encoding.to_owned();
        let allow_spa_fallback = self.config.spa_fallback && allow_spa_fallback;
        let (resolved, found_root) = tokio::task::spawn_blocking(move || {
            let found_root = if known_root.is_none() {
                canonicalize_existing(&root)
            } else {
                None
            };
            let canonical_root = known_root
                .as_ref()
                .or(found_root.as_ref())
                .and_then(Option::as_deref);
            let resolved = resolve_live(
                &root,
                canonical_root,
                &clean,
                allow_spa_fallback,
                confine,
                &accept_encoding,
                want_sidecar,
            );
            (resolved, found_root)
        })
        .await
        .ok()?;
        if let Some(found) = found_root {
            let _ = self.canonical_root.set(found);
        }
        resolved
    }
}

/// Canonicalize `root` when it is a directory; `None` means it does not exist yet.
fn canonicalize_existing(root: &Path) -> Option<Option<PathBuf>> {
    root.is_dir().then(|| std::fs::canonicalize(root).ok())
}

/// True when any `/`- or `\`-separated segment of `clean` is `..`.
fn has_parent_segment(clean: &str) -> bool {
    clean.split(['/', '\\']).any(|segment| segment == "..")
}

/// Every build output a Vite manifest names as `file`, `css`, or `assets`.
fn fingerprinted_outputs(manifest: &Manifest) -> HashSet<String> {
    manifest
        .values()
        .flat_map(|entry| {
            std::iter::once(&entry.file)
                .chain(entry.css.iter().flatten())
                .chain(entry.assets.iter().flatten())
        })
        .cloned()
        .collect()
}

/// `Link` preload values for the `index.html` entry: its script, its CSS, and each transitive import once.
fn preload_links(manifest: &Manifest) -> Vec<HeaderValue> {
    let Some(entry) = manifest.get("index.html") else {
        return Vec::new();
    };
    let mut links = Vec::new();
    let mut push = |file: &str, kind: &str| {
        if let Ok(value) = HeaderValue::try_from(format!("</{file}>; rel=preload; as={kind}")) {
            links.push(value);
        }
    };
    let mut visited: HashSet<&str> = HashSet::new();
    let mut css_seen: HashSet<&str> = HashSet::new();
    let mut script_seen: HashSet<&str> = HashSet::from([entry.file.as_str()]);
    push(&entry.file, "script");
    let mut stack: Vec<&str> = vec!["index.html"];
    while let Some(key) = stack.pop() {
        if !visited.insert(key) {
            continue;
        }
        let Some(chunk) = manifest.get(key) else {
            continue;
        };
        if script_seen.insert(chunk.file.as_str()) {
            push(&chunk.file, "script");
        }
        for css in chunk.css.iter().flatten() {
            if css_seen.insert(css.as_str()) {
                push(css, "style");
            }
        }
        stack.extend(chunk.imports.iter().flatten().map(String::as_str));
    }
    links
}

/// Resolve `clean` under `root`: target or SPA index, confinement, metadata, and sidecar.
fn resolve_live(
    root: &Path,
    canonical_root: Option<&Path>,
    clean: &str,
    allow_spa_fallback: bool,
    confine: bool,
    accept_encoding: &str,
    want_sidecar: bool,
) -> Option<ResolvedAsset> {
    let canonical_root = if confine { Some(canonical_root?) } else { None };
    let confined = |path: &Path| -> Option<PathBuf> {
        let resolved = std::fs::canonicalize(path).ok()?;
        resolved.starts_with(canonical_root?).then_some(resolved)
    };
    let requested = root.join(if clean.is_empty() {
        "index.html"
    } else {
        clean
    });
    let (effective, meta, spa_fallback) = match std::fs::metadata(&requested) {
        Ok(meta) if meta.is_file() => (requested, meta, false),
        _ if allow_spa_fallback => {
            let index = root.join("index.html");
            let meta = std::fs::metadata(&index)
                .ok()
                .filter(|meta| meta.is_file())?;
            (index, meta, true)
        }
        _ => return None,
    };
    let read_path = if confine {
        confined(&effective)?
    } else {
        effective.clone()
    };
    let sidecar = if want_sidecar {
        match resolve_precompressed_sidecar(&effective, accept_encoding) {
            Some((path, encoding)) if confine => Some((confined(&path)?, encoding)),
            other => other,
        }
    } else {
        None
    };
    let mtime_secs = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_secs())
        .unwrap_or(0);
    Some(ResolvedAsset {
        effective,
        read_path,
        len: meta.len(),
        mtime_secs,
        sidecar,
        spa_fallback,
    })
}

pub(crate) fn is_protected_build_metadata(clean_path: &str) -> bool {
    const PROTECTED: &[&str] = &[
        "manifest.json",
        ".vite/manifest.json",
        "ssr-manifest.json",
        ".vite/ssr-manifest.json",
        "hot",
        ".vertebra/importmap.json",
        ".litestar.json",
    ];
    for p in PROTECTED {
        if clean_path == *p || clean_path.ends_with(&format!("/{p}")) {
            return true;
        }
    }
    false
}

fn accepts_encoding(accept_encoding: &str, target: &str) -> bool {
    for raw_item in accept_encoding.split(',') {
        let mut segments = raw_item.trim().split(';');
        let Some(token) = segments.next() else {
            continue;
        };
        if !token.trim().eq_ignore_ascii_case(target) {
            continue;
        }
        let mut allowed = true;
        for param in segments {
            let trimmed = param.trim();
            if let Some(q_str) = trimmed
                .strip_prefix("q=")
                .or_else(|| trimmed.strip_prefix("Q="))
                && let Ok(q) = q_str.trim().parse::<f32>()
                && q <= 0.0
            {
                allowed = false;
            }
        }
        if allowed {
            return true;
        }
    }
    false
}

fn resolve_precompressed_sidecar(
    base_path: &Path,
    accept_encoding: &str,
) -> Option<(PathBuf, &'static str)> {
    let base_os = base_path.as_os_str();
    for (token, ext, encoding) in [
        ("zstd", ".zst", "zstd"),
        ("br", ".br", "br"),
        ("gzip", ".gz", "gzip"),
    ] {
        if accepts_encoding(accept_encoding, token) {
            let mut candidate_os = base_os.to_os_string();
            candidate_os.push(ext);
            let candidate = PathBuf::from(candidate_os);
            if candidate.is_file() {
                return Some((candidate, encoding));
            }
        }
    }
    None
}

fn is_fingerprinted_filename(path: &Path) -> bool {
    let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
        return false;
    };
    let parts: Vec<&str> = name.split(['.', '-']).collect();
    if parts.len() < 3 {
        return false;
    }
    for segment in &parts[1..parts.len() - 1] {
        if segment.len() >= 6
            && segment.len() <= 16
            && segment.chars().all(|c| c.is_ascii_alphanumeric())
            && segment.chars().any(|c| c.is_ascii_digit())
        {
            return true;
        }
    }
    false
}

fn parse_byte_range(header_val: &str, total_len: u64) -> Option<(u64, u64)> {
    if total_len == 0 {
        return None;
    }
    let spec = header_val.trim().strip_prefix("bytes=")?;
    let first_range = spec.split(',').next()?.trim();
    let (start_str, end_str) = first_range.split_once('-')?;
    if start_str.is_empty() {
        let suffix_len = end_str.parse::<u64>().ok()?;
        if suffix_len == 0 {
            return None;
        }
        let start = total_len.saturating_sub(suffix_len);
        return Some((start, total_len - 1));
    }
    let start = start_str.parse::<u64>().ok()?;
    if start >= total_len {
        return None;
    }
    let end = if end_str.is_empty() {
        total_len - 1
    } else {
        end_str.parse::<u64>().ok()?.min(total_len - 1)
    };
    if start > end {
        return None;
    }
    Some((start, end))
}

fn mime_for_path(path: &Path) -> &'static str {
    match path.extension().and_then(|e| e.to_str()) {
        Some("html") => "text/html",
        Some("js" | "mjs") => "application/javascript",
        Some("css") => "text/css",
        Some("json") => "application/json",
        Some("png") => "image/png",
        Some("jpg" | "jpeg") => "image/jpeg",
        Some("svg") => "image/svg+xml",
        Some("woff2") => "font/woff2",
        Some("woff") => "font/woff",
        Some("ico") => "image/x-icon",
        Some("map") => "application/json",
        Some("mp4") => "video/mp4",
        Some("wasm") => "application/wasm",
        _ => "application/octet-stream",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::tempdir;

    #[test]
    fn test_manifest_loading_v4() {
        let dir = tempdir().unwrap();
        let json = r#"{
            "src/main.ts": {
                "file": "assets/main.abc123.js",
                "isEntry": true,
                "css": ["assets/main.def456.css"]
            }
        }"#;
        fs::write(dir.path().join("manifest.json"), json).unwrap();

        let mgr = AssetManager::new(Some(dir.path().to_str().unwrap()), None);
        assert!(mgr.manifest.is_some());
        assert_eq!(
            mgr.resolve_entry("src/main.ts"),
            Some("assets/main.abc123.js".to_string())
        );
    }

    #[test]
    fn test_manifest_loading_v5() {
        let dir = tempdir().unwrap();
        let vite_dir = dir.path().join(".vite");
        fs::create_dir(&vite_dir).unwrap();
        let json = r#"{
            "index.html": {
                "file": "assets/index.hash.js",
                "isEntry": true
            }
        }"#;
        fs::write(vite_dir.join("manifest.json"), json).unwrap();

        let mgr = AssetManager::new(Some(dir.path().to_str().unwrap()), None);
        assert!(mgr.manifest.is_some());
        assert_eq!(
            mgr.resolve_entry("index.html"),
            Some("assets/index.hash.js".to_string())
        );
    }

    #[test]
    fn test_dev_proxy_mode() {
        let mgr = AssetManager::new(None, Some("http://localhost:5173".into()));
        assert!(mgr.is_dev_proxy());
        assert_eq!(mgr.dev_proxy_url(), Some("http://localhost:5173"));
        assert!(mgr.manifest.is_none());
    }

    #[test]
    fn test_no_manifest_when_dir_missing() {
        let mgr = AssetManager::new(Some("/tmp/nonexistent_vertebra_test"), None);
        assert!(mgr.manifest.is_none());
        assert!(!mgr.has_static_dir());
    }

    #[test]
    fn test_mime_types() {
        assert_eq!(mime_for_path(Path::new("app.js")), "application/javascript");
        assert_eq!(mime_for_path(Path::new("style.css")), "text/css");
        assert_eq!(mime_for_path(Path::new("index.html")), "text/html");
        assert_eq!(mime_for_path(Path::new("image.png")), "image/png");
        assert_eq!(mime_for_path(Path::new("font.woff2")), "font/woff2");
        assert_eq!(
            mime_for_path(Path::new("data.bin")),
            "application/octet-stream"
        );
    }

    #[tokio::test]
    async fn test_serve_static_file() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("hello.txt"), "hello world").unwrap();

        let mgr = AssetManager::new(Some(dir.path().to_str().unwrap()), None);
        let resp = mgr.serve_static("/hello.txt").await;
        assert!(resp.is_some());
        let resp = resp.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_serve_index_fallback() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("index.html"), "<html></html>").unwrap();

        let mgr = AssetManager::new(Some(dir.path().to_str().unwrap()), None);

        let resp = mgr.serve_static("/").await;
        assert!(resp.is_some());

        let resp = mgr.serve_static("/app/dashboard").await;
        assert!(resp.is_some());
    }

    #[tokio::test]
    async fn test_serve_missing_returns_none() {
        let dir = tempdir().unwrap();
        let mgr = AssetManager::new(Some(dir.path().to_str().unwrap()), None);
        let resp = mgr.serve_static("/missing.txt").await;
        assert!(resp.is_none());
    }

    const HASHED_MANIFEST: &str = r#"{
        "index.html": {
            "file": "assets/index-AbCdEfGh.js",
            "isEntry": true,
            "imports": ["_shared.js"],
            "css": ["assets/index-B_x-9aQz.css"],
            "assets": ["assets/logo-QwErTyUi.svg"]
        },
        "_shared.js": {"file": "assets/index-B_x-9aQz.js"}
    }"#;

    fn write_tree(root: &Path, manifest: Option<&str>, files: &[&str]) {
        if let Some(manifest) = manifest {
            fs::create_dir_all(root.join(".vite")).unwrap();
            fs::write(root.join(".vite/manifest.json"), manifest).unwrap();
        }
        for file in files {
            let path = root.join(file);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, "payload").unwrap();
        }
    }

    async fn cache_control(manifest: Option<&str>, file: &str) -> String {
        let dir = tempdir().unwrap();
        write_tree(dir.path(), manifest, &[file]);
        let mgr = AssetManager::new(Some(dir.path().to_str().unwrap()), None);
        let resp = mgr
            .serve_static(&format!("/{file}"))
            .await
            .unwrap_or_else(|| panic!("{file} is served"));
        assert_eq!(resp.status(), StatusCode::OK);
        resp.headers()[header::CACHE_CONTROL]
            .to_str()
            .unwrap()
            .to_owned()
    }

    #[tokio::test]
    async fn serves_names_with_double_dots() {
        let dir = tempdir().unwrap();
        write_tree(dir.path(), None, &["chunk..abc.js"]);
        let mgr = AssetManager::new(Some(dir.path().to_str().unwrap()), None);
        let resp = mgr.serve_static("/chunk..abc.js").await.expect("served");
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn rejects_parent_segments() {
        let dir = tempdir().unwrap();
        write_tree(dir.path(), None, &["secret", "root/b", "root/a/keep"]);
        let root = dir.path().join("root");
        let mgr = AssetManager::new(Some(root.to_str().unwrap()), None);
        assert!(mgr.serve_static("/b").await.is_some());
        for path in ["/../secret", "/a/../b", "/a\\..\\b"] {
            assert!(mgr.serve_static(path).await.is_none(), "{path}");
        }
    }

    #[tokio::test]
    async fn manifest_marks_letter_only_hash_immutable() {
        for file in ["assets/index-AbCdEfGh.js", "assets/logo-QwErTyUi.svg"] {
            let policy = cache_control(Some(HASHED_MANIFEST), file).await;
            assert!(policy.contains("immutable"), "{file}: {policy}");
        }
    }

    #[tokio::test]
    async fn manifest_marks_hash_with_separator_immutable() {
        for file in ["assets/index-B_x-9aQz.js", "assets/index-B_x-9aQz.css"] {
            let policy = cache_control(Some(HASHED_MANIFEST), file).await;
            assert!(policy.contains("immutable"), "{file}: {policy}");
        }
        let unlisted = cache_control(Some(HASHED_MANIFEST), "app.a1b2c3d4.js").await;
        assert!(!unlisted.contains("immutable"), "{unlisted}");
    }

    #[tokio::test]
    async fn heuristic_keeps_digit_rule_without_manifest() {
        for (file, immutable) in [("jquery.plugin.js", false), ("app.a1b2c3d4.js", true)] {
            let policy = cache_control(None, file).await;
            assert_eq!(policy.contains("immutable"), immutable, "{file}: {policy}");
        }
    }

    #[tokio::test]
    async fn preload_links_are_built_once_and_deduplicated() {
        let manifest: Manifest = serde_json::from_str(
            r#"{
                "index.html": {
                    "file": "assets/index-a1.js",
                    "imports": ["_vendor.js", "_router.js"],
                    "css": ["assets/index-a1.css"]
                },
                "_vendor.js": {"file": "assets/vendor-b2.js", "imports": ["_router.js"]},
                "_router.js": {
                    "file": "assets/router-c3.js",
                    "imports": ["_vendor.js", "index.html"],
                    "css": ["assets/index-a1.css", "assets/router-c3.css"]
                }
            }"#,
        )
        .unwrap();
        let mut links: Vec<String> = preload_links(&manifest)
            .iter()
            .map(|value| value.to_str().unwrap().to_owned())
            .collect();
        assert_eq!(links[0], "</assets/index-a1.js>; rel=preload; as=script");
        links.sort();
        assert_eq!(
            links,
            [
                "</assets/index-a1.css>; rel=preload; as=style",
                "</assets/index-a1.js>; rel=preload; as=script",
                "</assets/router-c3.css>; rel=preload; as=style",
                "</assets/router-c3.js>; rel=preload; as=script",
                "</assets/vendor-b2.js>; rel=preload; as=script",
            ]
        );

        let dir = tempdir().unwrap();
        write_tree(
            dir.path(),
            Some(
                &serde_json::to_string(&serde_json::json!({
                    "index.html": {"file": "assets/index-a1.js", "css": ["assets/index-a1.css"]}
                }))
                .unwrap(),
            ),
            &["index.html", "assets/index-a1.js"],
        );
        let mgr = AssetManager::new(Some(dir.path().to_str().unwrap()), None);
        for (path, expected) in [("/", 2), ("/dashboard", 2), ("/assets/index-a1.js", 0)] {
            let resp = mgr.serve_static(path).await.expect("served");
            assert_eq!(
                resp.headers().get_all(header::LINK).iter().count(),
                expected,
                "{path}"
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn confined_symlink_escape_is_refused() {
        let dir = tempdir().unwrap();
        write_tree(dir.path(), None, &["secret.txt", "root/inside.txt"]);
        let root = dir.path().join("root");
        std::os::unix::fs::symlink(dir.path().join("secret.txt"), root.join("leak.txt")).unwrap();
        std::os::unix::fs::symlink(root.join("inside.txt"), root.join("alias.txt")).unwrap();
        let mgr = AssetManager::new(Some(root.to_str().unwrap()), None);
        let headers = HeaderMap::new();
        for (path, confine, served) in [
            ("/leak.txt", true, false),
            ("/alias.txt", true, true),
            ("/inside.txt", true, true),
            ("/leak.txt", false, true),
        ] {
            let asset = mgr
                .serve_static_representation(path, &headers, false, confine)
                .await;
            assert_eq!(asset.is_some(), served, "{path} confine={confine}");
        }
    }

    #[tokio::test]
    async fn confined_root_created_after_startup_is_served() {
        let dir = tempdir().unwrap();
        let root = dir.path().join("late");
        let mgr = AssetManager::new(Some(root.to_str().unwrap()), None);
        let headers = HeaderMap::new();
        assert!(
            mgr.serve_static_representation("/app.js", &headers, false, true)
                .await
                .is_none()
        );
        assert!(mgr.canonical_root.get().is_none());

        write_tree(&root, None, &["app.js"]);
        let asset = mgr
            .serve_static_representation("/app.js", &headers, false, true)
            .await
            .expect("served once the directory exists");
        assert_eq!(asset.response.status(), StatusCode::OK);
        assert_eq!(
            mgr.canonical_root.get(),
            Some(&Some(fs::canonicalize(&root).unwrap()))
        );
    }

    #[test]
    fn isolation_headers_use_constants() {
        let policy = CrossOriginIsolationPolicy {
            mode: CrossOriginIsolationMode::RequireCorp,
            frontend_prefix: "/site".into(),
            ..CrossOriginIsolationPolicy::default()
        };
        let corp = ("cross-origin-resource-policy", "same-origin");
        let coop = ("cross-origin-opener-policy", "same-origin");
        let coep = ("cross-origin-embedder-policy", "require-corp");
        let vary = ("vary", "Sec-Fetch-Dest");
        let cases = [
            (
                "/site/index.html",
                "text/html",
                None,
                vec![coep, coop, corp],
            ),
            (
                "/site/worker.js",
                "application/javascript",
                Some("worker"),
                vec![coep, corp, vary],
            ),
            (
                "/site/app.js",
                "application/javascript",
                Some("script"),
                vec![corp, vary],
            ),
        ];
        for (path, mime, dest, expected) in cases {
            let mut request = HeaderMap::new();
            if let Some(dest) = dest {
                request.insert("sec-fetch-dest", HeaderValue::from_static(dest));
            }
            let mut headers = HeaderMap::new();
            headers.insert(
                "cross-origin-opener-policy",
                HeaderValue::from_static("stale"),
            );
            headers.insert(
                "cross-origin-embedder-policy",
                HeaderValue::from_static("stale"),
            );
            policy.apply(path, mime, &request, StatusCode::OK, &mut headers);
            let mut actual: Vec<(&str, &str)> = headers
                .iter()
                .map(|(name, value)| (name.as_str(), value.to_str().unwrap()))
                .collect();
            actual.sort();
            assert_eq!(actual, expected, "{path}");
        }
    }
}
