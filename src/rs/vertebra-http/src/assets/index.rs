use super::{AssetManager, Manifest, StaticAssetServeConfig};
use http::HeaderValue;
use hyper::body::Bytes;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, PoisonError, RwLock};
use std::time::UNIX_EPOCH;

/// Directories with more regular files than this stay live.
pub(super) const MAX_INDEXED_FILES: usize = 50_000;
/// Precompressed sidecar extensions in negotiation preference order.
const SIDECARS: [(&str, &str); 3] = [(".zst", "zstd"), (".br", "br"), (".gz", "gzip")];

/// Fingerprint status and the two `Cache-Control` values a manager emits.
pub(super) struct CachePolicy {
    fingerprinted: HashSet<String>,
    has_manifest: bool,
    immutable: HeaderValue,
    revalidate: HeaderValue,
}

impl CachePolicy {
    pub(super) fn new(manifest: Option<&Manifest>, config: &StaticAssetServeConfig) -> Self {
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

pub(super) struct IndexedSidecar {
    path: PathBuf,
    len: u64,
    encoding: &'static str,
    pub(super) body: OnceLock<Bytes>,
}

pub(super) struct IndexedAsset {
    path: PathBuf,
    meta: RwLock<IndexedMeta>,
    mime: &'static str,
    cache_control: HeaderValue,
    pub(super) is_index: bool,
    pub(super) cacheable: bool,
    pub(super) replaced: AtomicBool,
    pub(super) sidecars: Vec<IndexedSidecar>,
    pub(super) body: OnceLock<Bytes>,
}

impl IndexedAsset {
    fn meta(&self) -> std::sync::RwLockReadGuard<'_, IndexedMeta> {
        self.meta.read().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn body_slot(&self, sidecar: Option<usize>) -> &OnceLock<Bytes> {
        sidecar.map_or(&self.body, |position| &self.sidecars[position].body)
    }

    /// Record live metadata that differs from the index; returns the identity `ETag` to send.
    pub(super) fn refresh(&self, len: u64, mtime_secs: u64) -> Option<HeaderValue> {
        let mut meta = self.meta.write().unwrap_or_else(PoisonError::into_inner);
        if meta.len != len || meta.mtime_secs != mtime_secs {
            *meta = IndexedMeta::new(len, mtime_secs, &self.sidecars)?;
            self.replaced.store(true, Ordering::Release);
        }
        Some(meta.etag.clone())
    }
}

/// Startup index of a production build directory.
pub(super) struct AssetIndex {
    pub(super) entries: HashMap<Box<str>, Arc<IndexedAsset>>,
    pub(super) spa_index: Option<Arc<IndexedAsset>>,
    pub(super) cache_remaining: AtomicUsize,
}

impl AssetIndex {
    /// Walk `root`, which must be canonical, and index every regular file inside it.
    ///
    /// Returns `None` when the directory holds more than `max_files` regular files.
    pub(super) fn build(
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

    pub(super) fn get(&self, clean: &str) -> Option<&Arc<IndexedAsset>> {
        self.entries.get(clean)
    }

    /// Charge `len` bytes against the body cache budget without blocking.
    pub(super) fn reserve(&self, len: usize) -> bool {
        self.cache_remaining
            .try_update(Ordering::AcqRel, Ordering::Acquire, |remaining| {
                remaining.checked_sub(len)
            })
            .is_ok()
    }

    pub(super) fn refund(&self, len: usize) {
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

pub(super) fn mtime_secs(metadata: &std::fs::Metadata) -> u64 {
    metadata
        .modified()
        .ok()
        .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |duration| duration.as_secs())
}

pub(super) fn weak_etag(len: u64, mtime_secs: u64, encoding: Option<&str>) -> Option<HeaderValue> {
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
pub(super) struct Target<'a> {
    pub(super) mime: &'static str,
    pub(super) read_path: Cow<'a, Path>,
    pub(super) len: u64,
    pub(super) representation_len: u64,
    pub(super) etag: HeaderValue,
    pub(super) cache_control: HeaderValue,
    pub(super) encoding: Option<&'static str>,
    pub(super) is_index: bool,
    pub(super) indexed: Option<(&'a AssetIndex, &'a IndexedAsset, Option<usize>)>,
}

impl AssetManager {
    /// Answer a lookup from the startup index with no filesystem call.
    pub(super) fn select_indexed<'a>(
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
    pub(super) async fn select_live(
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
pub(super) fn canonicalize_existing(root: &Path) -> Option<Option<PathBuf>> {
    root.is_dir().then(|| std::fs::canonicalize(root).ok())
}

/// True when any `/`- or `\`-separated segment of `clean` is `..`.
pub(super) fn has_parent_segment(clean: &str) -> bool {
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

pub(super) fn mime_for_path(path: &Path) -> &'static str {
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
