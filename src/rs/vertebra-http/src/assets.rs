//! Asset serving, Vite manifest resolution, pre-compressed sidecars (`.zst`/`.br`/`.gz`), `ETag`/`304`, and HTTP `Range` (`206`).

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, RwLock};
use std::time::{Duration, UNIX_EPOCH};

use http::{HeaderMap, HeaderName, HeaderValue, Response, StatusCode, header};
use http_body_util::Full;
use hyper::body::{Bytes, Frame};
use serde::Deserialize;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::sync::mpsc::error::TrySendError;
use tracing::warn;

use crate::body::{ResponseBody, stream_body};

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
    #[cfg(test)]
    manifest: Option<Manifest>,
    policy: CachePolicy,
    index_links: Vec<HeaderValue>,
    canonical_root: OnceLock<Option<PathBuf>>,
    index: Option<AssetIndex>,
    config: StaticAssetServeConfig,
}

/// Body of a static asset response before it is bound to a transport body.
pub(crate) enum AssetBody {
    Empty,
    Bytes(Bytes),
    File { path: PathBuf, start: u64, len: u64 },
}

pub(crate) struct StaticAssetResponse {
    pub response: Response<AssetBody>,
    pub mime: &'static str,
}

impl StaticAssetResponse {
    fn new(status: StatusCode, headers: HeaderMap, body: AssetBody, mime: &'static str) -> Self {
        let mut response = Response::new(body);
        *response.status_mut() = status;
        *response.headers_mut() = headers;
        Self { response, mime }
    }

    /// Read any file body into memory for callers that need a complete body.
    pub(crate) async fn into_full(self) -> Option<Response<Full<Bytes>>> {
        let (parts, body) = self.response.into_parts();
        let bytes = match body {
            AssetBody::Empty => Bytes::new(),
            AssetBody::Bytes(bytes) => bytes,
            AssetBody::File { path, start, len } => {
                let mut file = tokio::fs::File::open(&path).await.ok()?;
                file.seek(SeekFrom::Start(start)).await.ok()?;
                let mut buf = vec![0u8; usize::try_from(len).ok()?];
                file.read_exact(&mut buf).await.ok()?;
                Bytes::from(buf)
            }
        };
        Some(Response::from_parts(parts, Full::new(bytes)))
    }
}

/// Bodies above this length stream from disk unless they are cached.
pub(crate) const STREAM_THRESHOLD_BYTES: u64 = 256 * 1024;
/// Largest data frame of a streamed body.
pub(crate) const STREAM_FRAME_BYTES: usize = 128 * 1024;
/// Frames a streamed body queues ahead of the connection.
const STREAM_QUEUE_FRAMES: usize = 2;
/// Longest a blocking read waits for queue space before it hands the stream back to the runtime.
const STREAM_STALL_WAIT: Duration = Duration::from_millis(2);
/// Streamed bodies reading from disk at once; the others wait their turn on the runtime, so a
/// burst of downloads occupies a few blocking threads instead of one per connection.
const STREAM_READ_CONCURRENCY: usize = 2;
/// Frames one blocking hop queues before it yields its reader slot to a waiting stream.
const STREAM_HOP_FRAMES: usize = 32;
/// Reader slots shared by every streamed body.
static STREAM_READERS: tokio::sync::Semaphore =
    tokio::sync::Semaphore::const_new(STREAM_READ_CONCURRENCY);
/// Idle read buffers kept for reuse across streamed bodies.
const STREAM_POOL_BUFFERS: usize = 32;
/// Directories with more regular files than this stay live.
const MAX_INDEXED_FILES: usize = 50_000;
/// Precompressed sidecar extensions in negotiation preference order.
const SIDECARS: [(&str, &str); 3] = [(".zst", "zstd"), (".br", "br"), (".gz", "gzip")];

type FrameSender = tokio::sync::mpsc::Sender<Result<Frame<Bytes>, Infallible>>;

/// Stream `len` bytes of `path` from `start` in frames of at most [`STREAM_FRAME_BYTES`].
///
/// A blocking thread reads one frame per queue slot and keeps reading while the connection
/// drains the queue, so a fast client needs few blocking hops. When the queue stays full for
/// [`STREAM_STALL_WAIT`], the thread returns and the stream task waits for space on the runtime,
/// so a slow client holds no blocking thread. At most [`STREAM_READ_CONCURRENCY`] streams read
/// at once and each queues at most [`STREAM_QUEUE_FRAMES`] frames, which bounds the memory a
/// burst of downloads holds. A read error or a file that shrinks ends the stream early, so the
/// connection closes short of `Content-Length`. The task exits when the client stops reading.
pub(crate) fn stream_file(path: PathBuf, start: u64, len: u64) -> ResponseBody {
    let (tx, rx) = tokio::sync::mpsc::channel(STREAM_QUEUE_FRAMES);
    tokio::spawn(async move {
        let mut stream = FileStream {
            cursor: FileCursor {
                path,
                file: None,
                offset: start,
                remaining: len,
            },
            tx,
        };
        loop {
            let Ok(reader) = STREAM_READERS.acquire().await else {
                return;
            };
            let hop = tokio::task::spawn_blocking(move || {
                let more = stream.pump();
                (stream, more)
            })
            .await;
            drop(reader);
            let Ok((returned, true)) = hop else {
                return;
            };
            stream = returned;
            if stream.tx.reserve().await.is_err() {
                return;
            }
        }
    });
    stream_body(rx)
}

/// Idle streamed-body read buffers kept for reuse; at most [`STREAM_POOL_BUFFERS`].
static FRAME_POOL: Mutex<Vec<Vec<u8>>> = Mutex::new(Vec::new());

/// A frame read into a pooled buffer; dropping the last `Bytes` view returns the buffer.
struct PooledFrame(Vec<u8>);

impl AsRef<[u8]> for PooledFrame {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl Drop for PooledFrame {
    fn drop(&mut self) {
        let mut pool = FRAME_POOL.lock().unwrap_or_else(PoisonError::into_inner);
        if pool.len() < STREAM_POOL_BUFFERS {
            pool.push(std::mem::take(&mut self.0));
        }
    }
}

/// Read position of a streamed file body.
///
/// Frames are read into buffers recycled through [`FRAME_POOL`], so concurrent streams allocate
/// only the buffers in flight at once and freed buffers do not pile up in allocator caches.
struct FileCursor {
    path: PathBuf,
    file: Option<std::fs::File>,
    offset: u64,
    remaining: u64,
}

impl FileCursor {
    /// Read the next frame, opening the file on first use. An empty frame means end of file.
    fn read_frame(&mut self) -> std::io::Result<Bytes> {
        let file = match &mut self.file {
            Some(file) => file,
            None => {
                let mut file = std::fs::File::open(&self.path)?;
                file.seek(SeekFrom::Start(self.offset))?;
                self.file.insert(file)
            }
        };
        let recycled = FRAME_POOL
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop();
        let mut buf = recycled.unwrap_or_else(|| Vec::with_capacity(STREAM_FRAME_BYTES));
        buf.clear();
        let want = self.remaining.min(STREAM_FRAME_BYTES as u64);
        let read = file.take(want).read_to_end(&mut buf)? as u64;
        self.offset += read;
        self.remaining -= read;
        Ok(if read == 0 {
            Bytes::new()
        } else {
            Bytes::from_owner(PooledFrame(buf))
        })
    }
}

/// A streamed file body and the queue its frames go to.
struct FileStream {
    cursor: FileCursor,
    tx: FrameSender,
}

impl FileStream {
    /// Queue frames until the body ends or fails, the queue stays full for
    /// [`STREAM_STALL_WAIT`], or [`STREAM_HOP_FRAMES`] frames have been queued.
    ///
    /// Runs on a blocking thread. Returns `true` when frames remain.
    fn pump(&mut self) -> bool {
        let handle = tokio::runtime::Handle::current();
        let mut queued = 0;
        while self.cursor.remaining > 0 {
            if queued >= STREAM_HOP_FRAMES {
                return true;
            }
            let permit = match self.tx.try_reserve() {
                Ok(permit) => permit,
                Err(TrySendError::Closed(())) => return false,
                Err(TrySendError::Full(())) => {
                    match handle
                        .block_on(tokio::time::timeout(STREAM_STALL_WAIT, self.tx.reserve()))
                    {
                        Ok(Ok(permit)) => permit,
                        Ok(Err(_)) => return false,
                        Err(_) => return true,
                    }
                }
            };
            match self.cursor.read_frame() {
                Ok(frame) if !frame.is_empty() => permit.send(Ok(Frame::data(frame))),
                _ => return false,
            }
            queued += 1;
        }
        false
    }
}

/// Fingerprint status and the two `Cache-Control` values a manager emits.
struct CachePolicy {
    fingerprinted: HashSet<String>,
    has_manifest: bool,
    immutable: HeaderValue,
    revalidate: HeaderValue,
}

impl CachePolicy {
    fn new(manifest: Option<&Manifest>, config: &StaticAssetServeConfig) -> Self {
        let immutable = HeaderValue::try_from(format!(
            "public, max-age={}, immutable",
            config.immutable_max_age_secs
        ))
        .unwrap_or_else(|_| HeaderValue::from_static("public, max-age=31536000, immutable"));
        let revalidate = if config.default_max_age_secs > 0 {
            HeaderValue::try_from(format!("public, max-age={}", config.default_max_age_secs))
                .unwrap_or_else(|_| HeaderValue::from_static("public, max-age=0, must-revalidate"))
        } else {
            HeaderValue::from_static("public, max-age=0, must-revalidate")
        };
        Self {
            fingerprinted: manifest.map(fingerprinted_outputs).unwrap_or_default(),
            has_manifest: manifest.is_some(),
            immutable,
            revalidate,
        }
    }

    /// Manifest outputs are fingerprinted when a manifest exists; otherwise the filename decides.
    fn is_fingerprinted(&self, clean: &str, path: &Path) -> bool {
        if self.has_manifest {
            self.fingerprinted.contains(clean)
        } else {
            is_fingerprinted_filename(path)
        }
    }

    fn cache_control(&self, fingerprinted: bool) -> &HeaderValue {
        if fingerprinted {
            &self.immutable
        } else {
            &self.revalidate
        }
    }
}

/// Mutable part of an indexed entry, refreshed when an open file differs from the index.
struct IndexedMeta {
    len: u64,
    mtime_secs: u64,
    etag: HeaderValue,
    sidecar_etags: Vec<HeaderValue>,
}

impl IndexedMeta {
    fn new(len: u64, mtime_secs: u64, sidecars: &[IndexedSidecar]) -> Option<Self> {
        Some(Self {
            len,
            mtime_secs,
            etag: weak_etag(len, mtime_secs, None)?,
            sidecar_etags: sidecars
                .iter()
                .map(|sidecar| weak_etag(len, mtime_secs, Some(sidecar.encoding)))
                .collect::<Option<_>>()?,
        })
    }
}

struct IndexedSidecar {
    path: PathBuf,
    len: u64,
    encoding: &'static str,
    body: OnceLock<Bytes>,
}

struct IndexedAsset {
    path: PathBuf,
    meta: RwLock<IndexedMeta>,
    mime: &'static str,
    cache_control: HeaderValue,
    is_index: bool,
    cacheable: bool,
    replaced: AtomicBool,
    sidecars: Vec<IndexedSidecar>,
    body: OnceLock<Bytes>,
}

impl IndexedAsset {
    fn meta(&self) -> std::sync::RwLockReadGuard<'_, IndexedMeta> {
        self.meta.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn body_slot(&self, sidecar: Option<usize>) -> &OnceLock<Bytes> {
        sidecar.map_or(&self.body, |position| &self.sidecars[position].body)
    }

    /// Record live metadata that differs from the index; returns the identity `ETag` to send.
    fn refresh(&self, len: u64, mtime_secs: u64) -> Option<HeaderValue> {
        let mut meta = self.meta.write().unwrap_or_else(PoisonError::into_inner);
        if meta.len != len || meta.mtime_secs != mtime_secs {
            *meta = IndexedMeta::new(len, mtime_secs, &self.sidecars)?;
            self.replaced.store(true, Ordering::Release);
        }
        Some(meta.etag.clone())
    }
}

/// Startup index of a production build directory.
struct AssetIndex {
    entries: HashMap<Box<str>, Arc<IndexedAsset>>,
    spa_index: Option<Arc<IndexedAsset>>,
    cache_remaining: AtomicUsize,
}

impl AssetIndex {
    /// Walk `root`, which must be canonical, and index every regular file inside it.
    ///
    /// Returns `None` when the directory holds more than `max_files` regular files.
    fn build(
        root: &Path,
        policy: &CachePolicy,
        config: &StaticAssetServeConfig,
        max_files: usize,
    ) -> Option<Self> {
        let files = walk_regular_files(root, max_files)?;
        let by_key: HashMap<&str, &(String, PathBuf, std::fs::Metadata)> =
            files.iter().map(|file| (file.0.as_str(), file)).collect();
        let mut entries = HashMap::with_capacity(files.len());
        for (key, path, metadata) in &files {
            let sidecars: Vec<IndexedSidecar> = if config.precompressed {
                SIDECARS
                    .iter()
                    .filter_map(|&(extension, encoding)| {
                        let (_, sidecar_path, sidecar_meta) =
                            by_key.get(format!("{key}{extension}").as_str())?;
                        Some(IndexedSidecar {
                            path: sidecar_path.clone(),
                            len: sidecar_meta.len(),
                            encoding,
                            body: OnceLock::new(),
                        })
                    })
                    .collect()
            } else {
                Vec::new()
            };
            let Some(meta) = IndexedMeta::new(metadata.len(), mtime_secs(metadata), &sidecars)
            else {
                continue;
            };
            let cacheable = policy.is_fingerprinted(key, path);
            let asset = IndexedAsset {
                path: path.clone(),
                meta: RwLock::new(meta),
                mime: mime_for_path(Path::new(key)),
                cache_control: policy.cache_control(cacheable).clone(),
                is_index: Path::new(key).ends_with("index.html"),
                cacheable,
                replaced: AtomicBool::new(false),
                sidecars,
                body: OnceLock::new(),
            };
            entries.insert(key.as_str().into(), Arc::new(asset));
        }
        let spa_index = entries.get("index.html").cloned();
        Some(Self {
            entries,
            spa_index,
            cache_remaining: AtomicUsize::new(config.body_cache_bytes),
        })
    }

    fn get(&self, clean: &str) -> Option<&Arc<IndexedAsset>> {
        self.entries.get(clean)
    }

    /// Charge `len` bytes against the body cache budget without blocking.
    fn reserve(&self, len: usize) -> bool {
        self.cache_remaining
            .try_update(Ordering::AcqRel, Ordering::Acquire, |remaining| {
                remaining.checked_sub(len)
            })
            .is_ok()
    }

    fn refund(&self, len: usize) {
        self.cache_remaining.fetch_add(len, Ordering::AcqRel);
    }
}

/// Every regular file under `root` keyed by its `/`-separated relative path.
///
/// Symlinked files are kept only when they resolve inside `root`; symlinked directories are
/// not followed. Protected build metadata is skipped.
fn walk_regular_files(
    root: &Path,
    max_files: usize,
) -> Option<Vec<(String, PathBuf, std::fs::Metadata)>> {
    let mut files = Vec::new();
    let mut directories = vec![root.to_path_buf()];
    while let Some(directory) = directories.pop() {
        let Ok(entries) = std::fs::read_dir(&directory) else {
            continue;
        };
        for entry in entries.flatten() {
            let Ok(file_type) = entry.file_type() else {
                continue;
            };
            let path = entry.path();
            let (resolved, metadata) = if file_type.is_dir() {
                directories.push(path);
                continue;
            } else if file_type.is_symlink() {
                let Ok(target) = std::fs::canonicalize(&path) else {
                    continue;
                };
                match std::fs::metadata(&target) {
                    Ok(metadata) if metadata.is_file() && target.starts_with(root) => {
                        (target, metadata)
                    }
                    _ => continue,
                }
            } else if file_type.is_file() {
                let Ok(metadata) = entry.metadata() else {
                    continue;
                };
                (path.clone(), metadata)
            } else {
                continue;
            };
            let Some(key) = relative_key(root, &path) else {
                continue;
            };
            if is_protected_build_metadata(&key) {
                continue;
            }
            if let Some(resolved_key) = relative_key(root, &resolved)
                && is_protected_build_metadata(&resolved_key)
            {
                continue;
            }
            files.push((key, resolved, metadata));
            if files.len() > max_files {
                return None;
            }
        }
    }
    Some(files)
}

fn relative_key(root: &Path, path: &Path) -> Option<String> {
    let mut key = String::new();
    for component in path.strip_prefix(root).ok()?.components() {
        if !key.is_empty() {
            key.push('/');
        }
        key.push_str(component.as_os_str().to_str()?);
    }
    Some(key)
}

fn mtime_secs(metadata: &std::fs::Metadata) -> u64 {
    metadata
        .modified()
        .ok()
        .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |duration| duration.as_secs())
}

fn weak_etag(len: u64, mtime_secs: u64, encoding: Option<&str>) -> Option<HeaderValue> {
    HeaderValue::try_from(match encoding {
        Some(encoding) => format!("W/\"{len:x}-{mtime_secs:x}-{encoding}\""),
        None => format!("W/\"{len:x}-{mtime_secs:x}\""),
    })
    .ok()
}

/// A live request resolved against the filesystem in one blocking hop.
struct ResolvedAsset {
    effective: PathBuf,
    read_path: PathBuf,
    len: u64,
    mtime_secs: u64,
    sidecar: Option<(PathBuf, &'static str, u64)>,
    spa_fallback: bool,
}

/// The representation chosen for one request, from the index or the live filesystem.
struct Target<'a> {
    mime: &'static str,
    read_path: Cow<'a, Path>,
    len: u64,
    representation_len: u64,
    etag: HeaderValue,
    cache_control: HeaderValue,
    encoding: Option<&'static str>,
    is_index: bool,
    indexed: Option<(&'a AssetIndex, &'a IndexedAsset, Option<usize>)>,
}

/// Byte range selected from a `Range` header against the current file length.
#[derive(Clone, Copy)]
enum RangePlan {
    Full,
    Partial(u64, u64),
    Unsatisfiable,
}

/// One file opened on the blocking pool: its live metadata and, when small enough, its body.
struct OpenedFile {
    len: u64,
    mtime_secs: u64,
    plan: RangePlan,
    body: Option<Bytes>,
}

/// Open `path`, read its metadata, and read the requested bytes when they fit `inline_limit`.
fn open_and_read(path: &Path, range: Option<&str>, inline_limit: u64) -> Option<OpenedFile> {
    let mut file = std::fs::File::open(path).ok()?;
    let metadata = file.metadata().ok()?;
    if !metadata.is_file() {
        return None;
    }
    let len = metadata.len();
    let plan = match range {
        None => RangePlan::Full,
        Some(raw) => parse_byte_range(raw, len).map_or(RangePlan::Unsatisfiable, |(start, end)| {
            RangePlan::Partial(start, end)
        }),
    };
    let body = match plan {
        RangePlan::Full if len <= inline_limit => {
            let mut buf = Vec::with_capacity(usize::try_from(len).ok()?);
            file.read_to_end(&mut buf).ok()?;
            Some(Bytes::from(buf))
        }
        RangePlan::Partial(start, end) if end - start < inline_limit => {
            file.seek(SeekFrom::Start(start)).ok()?;
            let mut buf = vec![0u8; usize::try_from(end - start + 1).ok()?];
            file.read_exact(&mut buf).ok()?;
            Some(Bytes::from(buf))
        }
        _ => None,
    };
    Some(OpenedFile {
        len,
        mtime_secs: mtime_secs(&metadata),
        plan,
        body,
    })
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
                "application/octet-stream",
            ));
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
        let target = match &self.index {
            Some(index) => {
                self.select_indexed(index, clean, allow_spa_fallback, accept_enc, want_sidecar)?
            }
            None => {
                self.select_live(
                    clean,
                    allow_spa_fallback,
                    confine_to_root,
                    accept_enc,
                    want_sidecar,
                )
                .await?
            }
        };

        if self.config.etag
            && let Some(inm) = req_headers
                .get(header::IF_NONE_MATCH)
                .and_then(|v| v.to_str().ok())
            && (inm.trim() == "*" || inm.split(',').any(|tag| tag.trim() == target.etag))
        {
            let mut headers = HeaderMap::with_capacity(4);
            headers.insert(header::ETAG, target.etag);
            headers.insert(header::CACHE_CONTROL, target.cache_control);
            if self.config.precompressed {
                headers.insert(header::VARY, HeaderValue::from_static("Accept-Encoding"));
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
        let mut target = target;
        let read_path =
            std::mem::replace(&mut target.read_path, Cow::Borrowed(Path::new(""))).into_owned();
        let owned_range = range.map(str::to_owned);
        let (opened, read_path) = tokio::task::spawn_blocking(move || {
            let opened = open_and_read(&read_path, owned_range.as_deref(), inline_limit);
            (opened, read_path)
        })
        .await
        .ok()?;
        let opened = opened?;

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
        let body = match (opened.plan, opened.body) {
            (RangePlan::Unsatisfiable, _) => AssetBody::Empty,
            (_, Some(body)) => AssetBody::Bytes(body),
            (RangePlan::Partial(start, end), None) => AssetBody::File {
                path: read_path,
                start,
                len: end - start + 1,
            },
            (RangePlan::Full, None) => AssetBody::File {
                path: read_path,
                start: 0,
                len: opened.len,
            },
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
                headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
                headers.insert(header::CACHE_CONTROL, target.cache_control);
                headers.insert(header::VARY, HeaderValue::from_static("Accept-Encoding"));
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

    /// Answer a lookup from the startup index with no filesystem call.
    fn select_indexed<'a>(
        &self,
        index: &'a AssetIndex,
        clean: &str,
        allow_spa_fallback: bool,
        accept_encoding: &str,
        want_sidecar: bool,
    ) -> Option<Target<'a>> {
        let asset = if clean.is_empty() {
            if self.config.spa_fallback && allow_spa_fallback {
                index.get("index.html").or(index.spa_index.as_ref())?
            } else {
                return None;
            }
        } else {
            match index.get(clean) {
                Some(asset) => asset,
                None if self.config.spa_fallback && allow_spa_fallback => {
                    index.spa_index.as_ref()?
                }
                None => return None,
            }
        };
        let sidecar = if want_sidecar {
            asset
                .sidecars
                .iter()
                .position(|sidecar| accepts_encoding(accept_encoding, sidecar.encoding))
        } else {
            None
        };
        let meta = asset.meta();
        let (read_path, representation_len, etag, encoding) = match sidecar {
            Some(position) => {
                let chosen = &asset.sidecars[position];
                (
                    Cow::Borrowed(chosen.path.as_path()),
                    chosen.len,
                    meta.sidecar_etags[position].clone(),
                    Some(chosen.encoding),
                )
            }
            None => (
                Cow::Borrowed(asset.path.as_path()),
                meta.len,
                meta.etag.clone(),
                None,
            ),
        };
        Some(Target {
            mime: asset.mime,
            read_path,
            len: meta.len,
            representation_len,
            etag,
            cache_control: asset.cache_control.clone(),
            encoding,
            is_index: asset.is_index,
            indexed: Some((index, asset.as_ref(), sidecar)),
        })
    }

    /// Resolve a request against the live filesystem in one blocking hop.
    async fn select_live(
        &self,
        clean: &str,
        allow_spa_fallback: bool,
        confine: bool,
        accept_encoding: &str,
        want_sidecar: bool,
    ) -> Option<Target<'static>> {
        let resolved = self
            .resolve(
                clean,
                allow_spa_fallback,
                confine,
                accept_encoding,
                want_sidecar,
            )
            .await?;
        let encoding = resolved.sidecar.as_ref().map(|(_, encoding, _)| *encoding);
        let fingerprinted =
            !resolved.spa_fallback && self.policy.is_fingerprinted(clean, &resolved.effective);
        let (read_path, representation_len) = match resolved.sidecar {
            Some((path, _, len)) => (path, len),
            None => (resolved.read_path, resolved.len),
        };
        Some(Target {
            mime: mime_for_path(&resolved.effective),
            read_path: Cow::Owned(read_path),
            len: resolved.len,
            representation_len,
            etag: weak_etag(resolved.len, resolved.mtime_secs, encoding)?,
            cache_control: self.policy.cache_control(fingerprinted).clone(),
            encoding,
            is_index: resolved.effective.ends_with("index.html"),
            indexed: None,
        })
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
    let requested = if clean.is_empty() {
        if !allow_spa_fallback {
            return None;
        }
        root.join("index.html")
    } else {
        root.join(clean)
    };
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
        let resolved = confined(&effective)?;
        if let Some(root_canon) = canonical_root
            && let Some(rel) = relative_key(root_canon, &resolved)
            && is_protected_build_metadata(&rel)
        {
            return None;
        }
        resolved
    } else {
        effective.clone()
    };
    let sidecar = if want_sidecar {
        match resolve_precompressed_sidecar(&effective, accept_encoding) {
            Some((path, encoding, len)) if confine => {
                let resolved_sidecar = confined(&path)?;
                if let Some(root_canon) = canonical_root
                    && let Some(rel) = relative_key(root_canon, &resolved_sidecar)
                    && is_protected_build_metadata(&rel)
                {
                    return None;
                }
                Some((resolved_sidecar, encoding, len))
            }
            other => other,
        }
    } else {
        None
    };
    Some(ResolvedAsset {
        effective,
        read_path,
        len: meta.len(),
        mtime_secs: mtime_secs(&meta),
        sidecar,
        spa_fallback,
    })
}

fn is_windows_reserved_device_name(segment: &str) -> bool {
    const NAMES: [&str; 6] = ["CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$"];
    let base = segment
        .split('.')
        .next()
        .unwrap_or(segment)
        .trim_end_matches(' ');
    if NAMES.iter().any(|name| base.eq_ignore_ascii_case(name)) {
        return true;
    }
    let (Some(prefix), Some(digit)) = (base.get(..3), base.get(3..)) else {
        return false;
    };
    (prefix.eq_ignore_ascii_case("COM") || prefix.eq_ignore_ascii_case("LPT"))
        && matches!(
            digit,
            "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "\u{b9}" | "\u{b2}" | "\u{b3}"
        )
}

fn strip_compression_suffixes(mut path: &str) -> &str {
    loop {
        if let Some(stripped) = path.strip_suffix(".zst") {
            path = stripped;
        } else if let Some(stripped) = path.strip_suffix(".br") {
            path = stripped;
        } else if let Some(stripped) = path.strip_suffix(".gz") {
            path = stripped;
        } else {
            return path;
        }
    }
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
        "tauri.conf.json",
    ];
    let clean_path = clean_path.trim_matches('/');
    if clean_path.is_empty() {
        return false;
    }
    if clean_path.contains('\0') || clean_path.contains('\\') {
        return true;
    }
    let bytes = clean_path.as_bytes();
    if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        return true;
    }
    let mut normalized = String::with_capacity(clean_path.len());
    for (idx, segment) in clean_path.split('/').enumerate() {
        if segment.is_empty()
            || segment == "."
            || segment == ".."
            || segment.eq_ignore_ascii_case(".vertebra")
            || segment.contains(':')
            || is_windows_reserved_device_name(segment)
        {
            return true;
        }
        if idx > 0 {
            normalized.push('/');
        }
        normalized.push_str(&segment.to_ascii_lowercase());
    }
    let stripped = strip_compression_suffixes(&normalized);
    for p in PROTECTED {
        if stripped
            .strip_suffix(*p)
            .is_some_and(|prefix| prefix.is_empty() || prefix.ends_with('/'))
        {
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
) -> Option<(PathBuf, &'static str, u64)> {
    let base_os = base_path.as_os_str();
    for (extension, encoding) in SIDECARS {
        if accepts_encoding(accept_encoding, encoding) {
            let mut candidate_os = base_os.to_os_string();
            candidate_os.push(extension);
            let candidate = PathBuf::from(candidate_os);
            if let Ok(metadata) = std::fs::metadata(&candidate)
                && metadata.is_file()
            {
                return Some((candidate, encoding, metadata.len()));
            }
        }
    }
    None
}

fn is_fingerprinted_filename(path: &Path) -> bool {
    let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
        return false;
    };
    let mut parts = name.split(['.', '-']);
    parts.next();
    let Some(mut current) = parts.next() else {
        return false;
    };
    for next in parts {
        if (6..=16).contains(&current.len())
            && current.chars().all(|c| c.is_ascii_alphanumeric())
            && current.chars().any(|c| c.is_ascii_digit())
        {
            return true;
        }
        current = next;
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
    const FALLBACK: &str = "application/octet-stream";
    let Some(ext) = path.extension().and_then(|e| e.to_str()) else {
        return FALLBACK;
    };
    let mut buf = [0u8; 16];
    let Some(lower) = buf.get_mut(..ext.len()) else {
        return FALLBACK;
    };
    lower.copy_from_slice(ext.as_bytes());
    lower.make_ascii_lowercase();
    match &*lower {
        b"html" | b"htm" => "text/html",
        b"js" | b"mjs" => "application/javascript",
        b"css" => "text/css",
        b"json" | b"map" => "application/json",
        b"webmanifest" => "application/manifest+json",
        b"wasm" => "application/wasm",
        b"txt" => "text/plain; charset=utf-8",
        b"xml" => "application/xml",
        b"svg" => "image/svg+xml",
        b"png" => "image/png",
        b"jpg" | b"jpeg" => "image/jpeg",
        b"gif" => "image/gif",
        b"webp" => "image/webp",
        b"avif" => "image/avif",
        b"ico" => "image/x-icon",
        b"woff2" => "font/woff2",
        b"woff" => "font/woff",
        b"ttf" => "font/ttf",
        b"otf" => "font/otf",
        b"mp4" => "video/mp4",
        b"webm" => "video/webm",
        b"mp3" => "audio/mpeg",
        b"pdf" => "application/pdf",
        _ => FALLBACK,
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
    fn test_no_manifest_when_dir_missing() {
        let mgr = AssetManager::new(Some("/tmp/nonexistent_vertebra_test"), None);
        assert!(mgr.manifest.is_none());
    }

    #[test]
    fn test_mime_types() {
        let cases = [
            ("index.html", "text/html"),
            ("page.htm", "text/html"),
            ("app.js", "application/javascript"),
            ("module.mjs", "application/javascript"),
            ("style.css", "text/css"),
            ("data.json", "application/json"),
            ("app.js.map", "application/json"),
            ("site.webmanifest", "application/manifest+json"),
            ("module.wasm", "application/wasm"),
            ("robots.txt", "text/plain; charset=utf-8"),
            ("sitemap.xml", "application/xml"),
            ("logo.svg", "image/svg+xml"),
            ("image.png", "image/png"),
            ("photo.jpg", "image/jpeg"),
            ("photo.jpeg", "image/jpeg"),
            ("anim.gif", "image/gif"),
            ("image.webp", "image/webp"),
            ("image.avif", "image/avif"),
            ("favicon.ico", "image/x-icon"),
            ("font.woff2", "font/woff2"),
            ("font.woff", "font/woff"),
            ("font.ttf", "font/ttf"),
            ("font.otf", "font/otf"),
            ("clip.mp4", "video/mp4"),
            ("clip.webm", "video/webm"),
            ("track.mp3", "audio/mpeg"),
            ("doc.pdf", "application/pdf"),
            ("APP.JS", "application/javascript"),
            ("Index.HTML", "text/html"),
            ("app.js.br", "application/octet-stream"),
            ("app.js.gz", "application/octet-stream"),
            ("app.js.zst", "application/octet-stream"),
            ("README", "application/octet-stream"),
            ("data.bin", "application/octet-stream"),
            ("archive.verylongextension", "application/octet-stream"),
        ];
        for (path, expected) in cases {
            assert_eq!(mime_for_path(Path::new(path)), expected, "{path}");
        }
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
                .serve_static_representation(path, &headers, false, confine, false)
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
            mgr.serve_static_representation("/app.js", &headers, false, true, false)
                .await
                .is_none()
        );
        assert!(mgr.canonical_root.get().is_none());

        write_tree(&root, None, &["app.js"]);
        let asset = mgr
            .serve_static_representation("/app.js", &headers, false, true, false)
            .await
            .expect("served once the directory exists");
        assert_eq!(asset.response.status(), StatusCode::OK);
        assert_eq!(
            mgr.canonical_root.get(),
            Some(&Some(fs::canonicalize(&root).unwrap()))
        );
    }

    fn manager(root: &Path, directory_mode: AssetDirectoryMode) -> AssetManager {
        AssetManager::with_config(
            Some(root.to_str().unwrap()),
            None,
            StaticAssetServeConfig {
                directory_mode,
                ..StaticAssetServeConfig::default()
            },
        )
    }

    async fn request(
        mgr: &AssetManager,
        path: &str,
        headers: &[(HeaderName, &str)],
        head_only: bool,
    ) -> Option<StaticAssetResponse> {
        let mut map = HeaderMap::new();
        for (name, value) in headers {
            map.insert(name.clone(), HeaderValue::from_str(value).unwrap());
        }
        mgr.serve_static_representation(path, &map, true, true, head_only)
            .await
    }

    fn header_text(asset: &StaticAssetResponse, name: HeaderName) -> Option<String> {
        asset
            .response
            .headers()
            .get(name)
            .map(|value| value.to_str().unwrap().to_owned())
    }

    fn body_bytes(asset: &StaticAssetResponse) -> Bytes {
        match asset.response.body() {
            AssetBody::Bytes(bytes) => bytes.clone(),
            AssetBody::Empty => Bytes::new(),
            AssetBody::File { .. } => panic!("expected an in-memory body"),
        }
    }

    fn hashed_tree(root: &Path, files: &[(&str, usize)]) {
        let manifest: serde_json::Map<String, serde_json::Value> = files
            .iter()
            .map(|(file, _)| ((*file).to_owned(), serde_json::json!({ "file": file })))
            .collect();
        write_tree(
            root,
            Some(&serde_json::Value::Object(manifest).to_string()),
            &[],
        );
        for (file, len) in files {
            let path = root.join(file);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, vec![b'x'; *len]).unwrap();
        }
    }

    #[tokio::test]
    async fn indexed_mode_answers_conditionals_from_memory() {
        let dir = tempdir().unwrap();
        write_tree(dir.path(), None, &["app.js"]);
        let mgr = manager(dir.path(), AssetDirectoryMode::Indexed);
        assert!(mgr.is_indexed());
        let first = request(&mgr, "/app.js", &[], false).await.unwrap();
        let etag = header_text(&first, header::ETAG).unwrap();
        fs::rename(dir.path().join("app.js"), dir.path().join("moved.js")).unwrap();
        let revalidated = request(&mgr, "/app.js", &[(header::IF_NONE_MATCH, &etag)], false)
            .await
            .unwrap();
        assert_eq!(revalidated.response.status(), StatusCode::NOT_MODIFIED);
        assert_eq!(header_text(&revalidated, header::ETAG), Some(etag));
    }

    #[tokio::test]
    async fn indexed_mode_misses_without_filesystem() {
        let dir = tempdir().unwrap();
        write_tree(dir.path(), None, &["app.js"]);
        let indexed = manager(dir.path(), AssetDirectoryMode::Indexed);
        let live = manager(dir.path(), AssetDirectoryMode::Live);
        write_tree(dir.path(), None, &["late.js"]);
        assert!(request(&indexed, "/late.js", &[], false).await.is_none());
        assert!(request(&live, "/late.js", &[], false).await.is_some());
    }

    #[tokio::test]
    async fn indexed_when_manifest_stays_live_without_manifest() {
        let dir = tempdir().unwrap();
        write_tree(dir.path(), None, &["upload.txt"]);
        let mgr = manager(dir.path(), AssetDirectoryMode::IndexedWhenManifest);
        assert!(!mgr.is_indexed());
        write_tree(dir.path(), None, &["later.txt"]);
        assert!(request(&mgr, "/later.txt", &[], false).await.is_some());

        let built = tempdir().unwrap();
        write_tree(built.path(), Some(HASHED_MANIFEST), &["index.html"]);
        assert!(manager(built.path(), AssetDirectoryMode::IndexedWhenManifest).is_indexed());
    }

    #[tokio::test]
    async fn indexed_entry_refreshes_after_in_place_replace() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("app.js"), "one").unwrap();
        let mgr = manager(dir.path(), AssetDirectoryMode::Indexed);
        let first = request(&mgr, "/app.js", &[], false).await.unwrap();
        let old_etag = header_text(&first, header::ETAG).unwrap();
        assert_eq!(body_bytes(&first), "one");

        fs::write(dir.path().join("app.js"), "replaced body").unwrap();
        let second = request(&mgr, "/app.js", &[], false).await.unwrap();
        let new_etag = header_text(&second, header::ETAG).unwrap();
        assert_eq!(body_bytes(&second), "replaced body");
        assert_eq!(header_text(&second, header::CONTENT_LENGTH).unwrap(), "13");
        assert_ne!(new_etag, old_etag);
        let revalidated = request(
            &mgr,
            "/app.js",
            &[(header::IF_NONE_MATCH, &new_etag)],
            false,
        )
        .await
        .unwrap();
        assert_eq!(revalidated.response.status(), StatusCode::NOT_MODIFIED);
    }

    #[tokio::test]
    async fn indexed_sidecar_negotiation() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("app.js"), "identity").unwrap();
        for (suffix, body) in [
            ("zst", "zstd body"),
            ("br", "brotli body"),
            ("gz", "gzip body"),
        ] {
            fs::write(dir.path().join(format!("app.js.{suffix}")), body).unwrap();
        }
        let indexed = manager(dir.path(), AssetDirectoryMode::Indexed);
        let live = manager(dir.path(), AssetDirectoryMode::Live);
        for (accept, expected) in [
            ("br", Some("br")),
            ("gzip", Some("gzip")),
            ("zstd", Some("zstd")),
            ("", None),
            ("identity", None),
            ("br;q=0, gzip", Some("gzip")),
            ("gzip, br, zstd", Some("zstd")),
        ] {
            let mut seen = Vec::new();
            for mgr in [&indexed, &live] {
                let asset = request(mgr, "/app.js", &[(header::ACCEPT_ENCODING, accept)], false)
                    .await
                    .unwrap();
                assert_eq!(
                    header_text(&asset, header::CONTENT_ENCODING).as_deref(),
                    expected,
                    "{accept:?}"
                );
                seen.push((
                    body_bytes(&asset),
                    header_text(&asset, header::ETAG),
                    header_text(&asset, header::CONTENT_LENGTH),
                ));
            }
            assert_eq!(seen[0], seen[1], "{accept:?}");
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn indexed_symlink_escape_is_absent() {
        let dir = tempdir().unwrap();
        write_tree(dir.path(), None, &["secret.txt", "root/inside.txt"]);
        let root = dir.path().join("root");
        std::os::unix::fs::symlink(dir.path().join("secret.txt"), root.join("leak.txt")).unwrap();
        std::os::unix::fs::symlink(root.join("inside.txt"), root.join("alias.txt")).unwrap();
        let mgr = manager(&root, AssetDirectoryMode::Indexed);
        assert!(request(&mgr, "/leak.txt", &[], false).await.is_none());
        assert!(request(&mgr, "/alias.txt", &[], false).await.is_some());
        assert!(request(&mgr, "/inside.txt", &[], false).await.is_some());
    }

    #[tokio::test]
    async fn index_limit_keeps_manager_live() {
        let dir = tempdir().unwrap();
        write_tree(dir.path(), None, &["a.js", "b.js", "nested/c.js"]);
        let config = StaticAssetServeConfig {
            directory_mode: AssetDirectoryMode::Indexed,
            ..StaticAssetServeConfig::default()
        };
        let root = dir.path().to_str().unwrap();
        assert!(!AssetManager::build(Some(root), None, config.clone(), 2).is_indexed());
        let indexed = AssetManager::build(Some(root), None, config, 3);
        assert!(indexed.is_indexed());
        assert!(
            request(&indexed, "/nested/c.js", &[], false)
                .await
                .is_some()
        );
    }

    #[tokio::test]
    async fn spa_index_carries_precomputed_links() {
        let dir = tempdir().unwrap();
        write_tree(
            dir.path(),
            Some(r#"{"index.html":{"file":"assets/index-a1.js","css":["assets/index-a1.css"]}}"#),
            &["index.html", "assets/index-a1.js"],
        );
        let mgr = manager(dir.path(), AssetDirectoryMode::Indexed);
        for (path, links) in [("/", 2), ("/dashboard", 2), ("/assets/index-a1.js", 0)] {
            let asset = request(&mgr, path, &[], false).await.unwrap();
            assert_eq!(
                asset
                    .response
                    .headers()
                    .get_all(header::LINK)
                    .iter()
                    .count(),
                links,
                "{path}"
            );
        }
        let cached = mgr.index.as_ref().unwrap().spa_index.as_ref().unwrap();
        assert!(cached.is_index && !cached.cacheable);
    }

    #[tokio::test]
    async fn head_request_opens_no_file() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("module.wasm"), vec![1u8; 4096]).unwrap();
        let mgr = manager(dir.path(), AssetDirectoryMode::Indexed);
        fs::remove_file(dir.path().join("module.wasm")).unwrap();
        let head = request(&mgr, "/module.wasm", &[], true).await.unwrap();
        assert_eq!(head.response.status(), StatusCode::OK);
        assert_eq!(header_text(&head, header::CONTENT_LENGTH).unwrap(), "4096");
        assert!(matches!(head.response.body(), AssetBody::Empty));
        assert!(request(&mgr, "/module.wasm", &[], false).await.is_none());
    }

    #[tokio::test]
    async fn fingerprinted_body_is_cached_once() {
        let dir = tempdir().unwrap();
        hashed_tree(dir.path(), &[("assets/app-a1.js", 2048)]);
        let mgr = manager(dir.path(), AssetDirectoryMode::Indexed);
        let index = mgr.index.as_ref().unwrap();
        let budget = index.cache_remaining.load(Ordering::Acquire);
        let first = body_bytes(
            &request(&mgr, "/assets/app-a1.js", &[], false)
                .await
                .unwrap(),
        );
        let second = body_bytes(
            &request(&mgr, "/assets/app-a1.js", &[], false)
                .await
                .unwrap(),
        );
        assert_eq!(first.as_ptr(), second.as_ptr());
        assert_eq!(index.cache_remaining.load(Ordering::Acquire), budget - 2048);
    }

    #[tokio::test]
    async fn budget_limits_cached_bytes() {
        let dir = tempdir().unwrap();
        hashed_tree(
            dir.path(),
            &[("assets/a-a1.js", 3000), ("assets/b-b2.js", 3000)],
        );
        let mgr = AssetManager::with_config(
            Some(dir.path().to_str().unwrap()),
            None,
            StaticAssetServeConfig {
                directory_mode: AssetDirectoryMode::Indexed,
                body_cache_bytes: 4000,
                ..StaticAssetServeConfig::default()
            },
        );
        for path in ["/assets/a-a1.js", "/assets/b-b2.js"] {
            let asset = request(&mgr, path, &[], false).await.unwrap();
            assert_eq!(body_bytes(&asset).len(), 3000);
        }
        let index = mgr.index.as_ref().unwrap();
        assert!(index.get("assets/a-a1.js").unwrap().body.get().is_some());
        assert!(index.get("assets/b-b2.js").unwrap().body.get().is_none());
        assert_eq!(index.cache_remaining.load(Ordering::Acquire), 1000);
    }

    #[tokio::test]
    async fn large_body_streams_in_frames() {
        use http_body_util::BodyExt;

        let dir = tempdir().unwrap();
        let payload: Vec<u8> = (0..1024 * 1024).map(|index| (index % 253) as u8).collect();
        fs::write(dir.path().join("module.wasm"), &payload).unwrap();
        let mgr = manager(dir.path(), AssetDirectoryMode::Indexed);
        let asset = request(&mgr, "/module.wasm", &[], false).await.unwrap();
        let AssetBody::File { path, start, len } = asset.response.into_body() else {
            panic!("expected a streamed body");
        };
        assert_eq!((start, len), (0, payload.len() as u64));
        let mut body = stream_file(path, start, len);
        let mut collected = Vec::new();
        while let Some(frame) = body.frame().await {
            let data = frame.unwrap().into_data().unwrap();
            assert!(data.len() <= STREAM_FRAME_BYTES);
            collected.extend_from_slice(&data);
        }
        assert_eq!(collected, payload);
    }

    #[tokio::test]
    async fn stalled_stream_resumes_after_reader_returns() {
        use http_body_util::BodyExt;

        let dir = tempdir().unwrap();
        let payload: Vec<u8> = (0..1024 * 1024).map(|index| (index % 251) as u8).collect();
        let path = dir.path().join("module.wasm");
        fs::write(&path, &payload).unwrap();
        let mut body = stream_file(path, 0, payload.len() as u64);
        let mut collected = Vec::new();
        let first = body.frame().await.unwrap().unwrap().into_data().unwrap();
        collected.extend_from_slice(&first);
        tokio::time::sleep(STREAM_STALL_WAIT * 5).await;
        while let Some(frame) = body.frame().await {
            collected.extend_from_slice(&frame.unwrap().into_data().unwrap());
        }
        assert_eq!(collected, payload);
    }

    #[tokio::test]
    async fn large_range_streams_from_offset() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("video.mp4"), vec![3u8; 1024 * 1024]).unwrap();
        let mgr = manager(dir.path(), AssetDirectoryMode::Indexed);
        let large = request(&mgr, "/video.mp4", &[(header::RANGE, "bytes=1000-")], false)
            .await
            .unwrap();
        assert_eq!(large.response.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            header_text(&large, header::CONTENT_RANGE).unwrap(),
            "bytes 1000-1048575/1048576"
        );
        assert!(matches!(
            large.response.body(),
            AssetBody::File {
                start: 1000,
                len: 1_047_576,
                ..
            }
        ));
        let small = request(
            &mgr,
            "/video.mp4",
            &[(header::RANGE, "bytes=0-1023")],
            false,
        )
        .await
        .unwrap();
        assert_eq!(body_bytes(&small).len(), 1024);
        assert_eq!(header_text(&small, header::CONTENT_LENGTH).unwrap(), "1024");
    }

    #[tokio::test]
    async fn cached_body_is_dropped_after_in_place_replace() {
        let dir = tempdir().unwrap();
        hashed_tree(dir.path(), &[("assets/app-a1.js", 100)]);
        let mgr = manager(dir.path(), AssetDirectoryMode::Indexed);
        let cached = body_bytes(
            &request(&mgr, "/assets/app-a1.js", &[], false)
                .await
                .unwrap(),
        );
        assert_eq!(cached.len(), 100);
        fs::write(dir.path().join("assets/app-a1.js"), vec![b'y'; 60]).unwrap();
        let range = request(
            &mgr,
            "/assets/app-a1.js",
            &[(header::RANGE, "bytes=0-9")],
            false,
        )
        .await
        .unwrap();
        assert_eq!(body_bytes(&range), vec![b'y'; 10]);
        let fresh = body_bytes(
            &request(&mgr, "/assets/app-a1.js", &[], false)
                .await
                .unwrap(),
        );
        assert_eq!(fresh, vec![b'y'; 60]);
    }

    #[test]
    fn index_build_on_bench_fixture_records_startup_cost() {
        let dir = tempdir().unwrap();
        hashed_tree(dir.path(), &[("assets/index-a1b2c3d4.js", 20 * 1024)]);
        write_tree(
            dir.path(),
            None,
            &[
                "index.html",
                "assets/index-a1b2c3d4.js.br",
                "assets/index-a1b2c3d4.js.gz",
            ],
        );
        fs::write(dir.path().join("module.wasm"), vec![0u8; 4 * 1024 * 1024]).unwrap();
        let started = std::time::Instant::now();
        let mgr = manager(dir.path(), AssetDirectoryMode::Indexed);
        let elapsed = started.elapsed();
        eprintln!("asset index build: {elapsed:?}");
        let index = mgr.index.as_ref().unwrap();
        assert_eq!(
            index
                .get("assets/index-a1b2c3d4.js")
                .unwrap()
                .sidecars
                .len(),
            2
        );
        assert!(index.get(".vite/manifest.json").is_none());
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

    #[test]
    fn protected_build_metadata_blocks_windows_device_names() {
        for blocked in [
            "CON",
            "assets/nul.txt",
            "com1.js",
            "LPT9",
            "aux ",
            "COM\u{b9}.js",
            "lpt\u{b2}",
            "LPT\u{b3}.txt",
            "CONIN$",
            "conout$.log",
        ] {
            assert!(
                is_protected_build_metadata(blocked),
                "expected blocked: {blocked}"
            );
        }
        for allowed in [
            "com0.js",
            "com10.js",
            "console.js",
            "com\u{2074}.js",
            "conin.js",
            "CON\u{131}N$",
        ] {
            assert!(
                !is_protected_build_metadata(allowed),
                "expected allowed: {allowed}"
            );
        }
    }

    #[test]
    fn protected_build_metadata_blocks_tauri_and_vertebra_and_allows_trailing_slash() {
        for blocked in [
            "tauri.conf.json",
            "TAURI.CONF.JSON",
            "sub/tauri.conf.json.gz",
            "sub/tauri.conf.json.br",
            ".vertebra",
            ".vertebra/foo.json",
            ".vertebra/foo.zst",
            "nested/.vertebra/bar",
            ".VERTEBRA/x",
            ".VERTEBRA/ownership.json",
            "a//b",
        ] {
            assert!(
                is_protected_build_metadata(blocked),
                "expected blocked: {blocked}"
            );
        }
        for allowed in ["assets/app-12345678.wasm", "/dashboard/", "dashboard/", "/"] {
            assert!(
                !is_protected_build_metadata(allowed),
                "expected allowed: {allowed}"
            );
        }
    }

    #[tokio::test]
    async fn non_spa_manager_never_serves_index_html_on_root() {
        let dir = tempdir().unwrap();
        write_tree(
            dir.path(),
            Some(HASHED_MANIFEST),
            &["index.html", "assets/app-12345678.js"],
        );
        let headers = HeaderMap::new();
        for directory_mode in [AssetDirectoryMode::Live, AssetDirectoryMode::Indexed] {
            let mgr = AssetManager::with_config(
                Some(dir.path().to_str().unwrap()),
                None,
                StaticAssetServeConfig {
                    spa_fallback: false,
                    directory_mode,
                    ..StaticAssetServeConfig::default()
                },
            );
            assert!(
                mgr.serve_static_representation("/", &headers, true, true, false)
                    .await
                    .is_none(),
                "root must return None when spa_fallback is false ({directory_mode:?})"
            );
            let asset = mgr
                .serve_static_representation("/assets/app-12345678.js", &headers, true, true, false)
                .await
                .expect("direct asset still served");
            assert_eq!(asset.response.status(), StatusCode::OK);
        }
    }

    #[tokio::test]
    async fn indexed_select_borrows_cow_paths_and_serves_all_response_paths() {
        let dir = tempdir().unwrap();
        let small = "assets/app-12345678.js";
        let large = "large.bin";
        let large_len = (STREAM_THRESHOLD_BYTES as usize) + 128;
        hashed_tree(dir.path(), &[(small, 64)]);
        fs::write(dir.path().join(large), vec![b'z'; large_len]).unwrap();
        fs::write(dir.path().join(format!("{small}.br")), b"brotli-bytes").unwrap();
        fs::write(dir.path().join("tauri.conf.json"), b"{}").unwrap();
        fs::create_dir_all(dir.path().join(".vertebra")).unwrap();
        fs::write(dir.path().join(".vertebra/ownership.json"), b"{}").unwrap();

        let mgr = manager(dir.path(), AssetDirectoryMode::Indexed);
        let index = mgr.index.as_ref().expect("indexed mode builds index");

        let base_target = mgr
            .select_indexed(index, small, false, "", true)
            .expect("base indexed target");
        assert!(matches!(base_target.read_path, Cow::Borrowed(_)));
        assert_eq!(
            base_target.read_path.as_ref(),
            dir.path().canonicalize().unwrap().join(small)
        );

        let sidecar_target = mgr
            .select_indexed(index, small, false, "br, gzip", true)
            .expect("sidecar indexed target");
        assert!(matches!(sidecar_target.read_path, Cow::Borrowed(_)));
        assert_eq!(
            sidecar_target.read_path.as_ref(),
            dir.path()
                .canonicalize()
                .unwrap()
                .join(format!("{small}.br"))
        );
        assert_eq!(sidecar_target.encoding, Some("br"));

        let live_mgr = manager(dir.path(), AssetDirectoryMode::Live);
        let live_target = live_mgr
            .select_live(small, false, true, "", true)
            .await
            .expect("live target");
        assert!(matches!(live_target.read_path, Cow::Owned(_)));

        let first = request(&mgr, &format!("/{small}"), &[], false)
            .await
            .expect("initial 200");
        assert_eq!(first.response.status(), StatusCode::OK);
        assert_eq!(
            header_text(&first, header::CONTENT_TYPE).as_deref(),
            Some("application/javascript")
        );
        assert_eq!(
            header_text(&first, header::ACCEPT_RANGES).as_deref(),
            Some("bytes")
        );
        assert_eq!(
            header_text(&first, header::VARY).as_deref(),
            Some("Accept-Encoding")
        );
        assert_eq!(
            header_text(&first, header::CONTENT_LENGTH).as_deref(),
            Some("64")
        );
        let etag = header_text(&first, header::ETAG).expect("etag header");
        assert_eq!(body_bytes(&first).len(), 64);

        let cached = request(&mgr, &format!("/{small}"), &[], false)
            .await
            .expect("cached 200");
        assert_eq!(cached.response.status(), StatusCode::OK);
        assert_eq!(
            header_text(&cached, header::ETAG).as_deref(),
            Some(etag.as_str())
        );
        assert_eq!(body_bytes(&cached).len(), 64);

        let head = request(&mgr, &format!("/{small}"), &[], true)
            .await
            .expect("HEAD 200");
        assert_eq!(head.response.status(), StatusCode::OK);
        assert_eq!(
            header_text(&head, header::CONTENT_LENGTH).as_deref(),
            Some("64")
        );
        assert!(matches!(head.response.body(), AssetBody::Empty));

        let not_modified = request(
            &mgr,
            &format!("/{small}"),
            &[(header::IF_NONE_MATCH, &etag)],
            false,
        )
        .await
        .expect("304 response");
        assert_eq!(not_modified.response.status(), StatusCode::NOT_MODIFIED);
        assert_eq!(
            header_text(&not_modified, header::ETAG).as_deref(),
            Some(etag.as_str())
        );
        assert!(header_text(&not_modified, header::CACHE_CONTROL).is_some());
        assert_eq!(
            header_text(&not_modified, header::VARY).as_deref(),
            Some("Accept-Encoding")
        );
        assert!(matches!(not_modified.response.body(), AssetBody::Empty));

        let partial = request(
            &mgr,
            &format!("/{small}"),
            &[(header::RANGE, "bytes=0-9")],
            false,
        )
        .await
        .expect("206 range response");
        assert_eq!(partial.response.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            header_text(&partial, header::CONTENT_RANGE).as_deref(),
            Some("bytes 0-9/64")
        );
        assert_eq!(
            header_text(&partial, header::CONTENT_LENGTH).as_deref(),
            Some("10")
        );
        assert_eq!(body_bytes(&partial).len(), 10);

        let streaming = request(&mgr, &format!("/{large}"), &[], false)
            .await
            .expect("streaming 200");
        assert_eq!(streaming.response.status(), StatusCode::OK);
        let expected_large_len = large_len.to_string();
        assert_eq!(
            header_text(&streaming, header::CONTENT_LENGTH).as_deref(),
            Some(expected_large_len.as_str())
        );
        match streaming.response.body() {
            AssetBody::File { path, start, len } => {
                assert_eq!(path, &dir.path().canonicalize().unwrap().join(large));
                assert_eq!((*start, *len), (0, large_len as u64));
            }
            _ => panic!("expected streaming AssetBody::File"),
        }

        for blocked in ["/tauri.conf.json", "/.vertebra/ownership.json"] {
            let denied = request(&mgr, blocked, &[], false)
                .await
                .expect("protected metadata returns explicit 404");
            assert_eq!(denied.response.status(), StatusCode::NOT_FOUND);
        }
    }
}
