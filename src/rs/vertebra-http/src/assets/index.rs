use super::streaming::{OpenedFile, read_opened_file};
use super::{AssetManager, Manifest, StaticAssetServeConfig};
use crate::compression::{ResponseCodec, negotiate_accept_encoding, rank_accepted_encodings};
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
        let files = walk_regular_files(root, config.allow_dotfiles, max_files)?;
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
/// not followed. Protected build metadata and (when `!allow_dotfiles`) dotfile segments other
/// than root `.well-known` are skipped.
fn walk_regular_files(
    root: &Path,
    allow_dotfiles: bool,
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
                if !allow_dotfiles
                    && let Some(key) = relative_key(root, &path)
                    && has_blocked_dotfile_segment(&key)
                {
                    continue;
                }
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
            if is_protected_build_metadata(&key)
                || (!allow_dotfiles && has_blocked_dotfile_segment(&key))
            {
                continue;
            }
            if let Some(resolved_key) = relative_key(root, &resolved)
                && (is_protected_build_metadata(&resolved_key)
                    || (!allow_dotfiles && has_blocked_dotfile_segment(&resolved_key)))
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

/// Request parameters passed into the single blocking live-asset resolve and open hop.
pub(super) struct LiveResolveRequest {
    pub(super) clean: String,
    pub(super) allow_spa_fallback: bool,
    pub(super) confine: bool,
    pub(super) allow_dotfiles: bool,
    pub(super) accept_encoding: String,
    pub(super) want_sidecar: bool,
    pub(super) if_none_match: Vec<String>,
    pub(super) range: Option<String>,
    pub(super) head_only: bool,
    pub(super) inline_limit: u64,
}

/// A live request resolved and opened against the filesystem in one blocking hop.
struct ResolvedAsset {
    effective: PathBuf,
    len: u64,
    representation_len: u64,
    encoding: Option<&'static str>,
    etag: HeaderValue,
    spa_fallback: bool,
    opened: Option<OpenedFile>,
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
    pub(super) opened: Option<OpenedFile>,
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
            let mut avail = [ResponseCodec::Zstd; 3];
            let mut avail_len = 0usize;
            for sidecar in &asset.sidecars {
                if let Some(codec) = ResponseCodec::from_encoding(sidecar.encoding)
                    && avail_len < avail.len()
                {
                    avail[avail_len] = codec;
                    avail_len += 1;
                }
            }
            negotiate_accept_encoding(accept_encoding, &avail[..avail_len]).and_then(|chosen| {
                asset
                    .sidecars
                    .iter()
                    .position(|sidecar| sidecar.encoding == chosen.as_str())
            })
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
            opened: None,
        })
    }

    /// Resolve and open a request against the live filesystem in one blocking hop.
    pub(super) async fn select_live(&self, req: LiveResolveRequest) -> Option<Target<'static>> {
        let clean = req.clean.clone();
        let resolved = self.resolve(req).await?;
        let fingerprinted =
            !resolved.spa_fallback && self.policy.is_fingerprinted(&clean, &resolved.effective);
        Some(Target {
            mime: mime_for_path(&resolved.effective),
            read_path: Cow::Borrowed(Path::new("")),
            len: resolved.len,
            representation_len: resolved.representation_len,
            etag: resolved.etag,
            cache_control: self.policy.cache_control(fingerprinted).clone(),
            encoding: resolved.encoding,
            is_index: resolved.effective.ends_with("index.html"),
            indexed: None,
            opened: resolved.opened,
        })
    }

    /// Resolve and open one live request on the blocking pool, canonicalizing the root on first use.
    async fn resolve(&self, mut req: LiveResolveRequest) -> Option<ResolvedAsset> {
        let root = self.static_dir.clone();
        let known_root = self.canonical_root.get().cloned();
        let etag_enabled = self.config.etag;
        req.allow_spa_fallback = self.config.spa_fallback && req.allow_spa_fallback;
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
            let resolved = resolve_live(&root, canonical_root, &req, etag_enabled);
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

/// True when any segment starts with `.`, exempting `.well-known` only at segment index `0`.
pub(super) fn has_blocked_dotfile_segment(clean: &str) -> bool {
    let clean = clean.trim_matches('/');
    if clean.is_empty() {
        return false;
    }
    clean.split(['/', '\\']).enumerate().any(|(idx, segment)| {
        segment.starts_with('.') && !(idx == 0 && segment.eq_ignore_ascii_case(".well-known"))
    })
}

fn divergent_normal_components<'a>(
    resolved: &'a Path,
    canonical_root: Option<&Path>,
) -> Vec<&'a std::ffi::OsStr> {
    let mut resolved_comps = resolved.components();
    if let Some(root_canon) = canonical_root {
        let mut root_comps = root_canon.components();
        let mut remaining = Vec::new();
        loop {
            match (root_comps.next(), resolved_comps.next()) {
                (Some(r), Some(t)) if r == t => continue,
                (_, Some(t)) => {
                    if let std::path::Component::Normal(part) = t {
                        remaining.push(part);
                    }
                    break;
                }
                (_, None) => return remaining,
            }
        }
        for comp in resolved_comps {
            if let std::path::Component::Normal(part) = comp {
                remaining.push(part);
            }
        }
        remaining
    } else {
        resolved_comps
            .filter_map(|comp| match comp {
                std::path::Component::Normal(part) => Some(part),
                _ => None,
            })
            .collect()
    }
}

/// Check whether a canonicalized target path traverses a dot-prefixed segment when dotfiles are
/// disabled. Inside `canonical_root`, `.well-known` is exempted only at segment index `0`.
/// Outside `canonical_root` (`follow_symlinks = true`), only segments after the common ancestor
/// with `canonical_root` are inspected so host ancestors such as `/tmp/.pytest/root/...` do not
/// cause false positives.
pub(super) fn is_canonical_path_blocked_dotfile(
    resolved: &Path,
    canonical_root: Option<&Path>,
) -> bool {
    if let Some(root_canon) = canonical_root
        && let Ok(rel) = resolved.strip_prefix(root_canon)
    {
        return rel
            .components()
            .filter_map(|comp| match comp {
                std::path::Component::Normal(part) => Some(part),
                _ => None,
            })
            .enumerate()
            .any(|(idx, part)| {
                let bytes = part.as_encoded_bytes();
                bytes.starts_with(b".") && !(idx == 0 && bytes.eq_ignore_ascii_case(b".well-known"))
            });
    }
    divergent_normal_components(resolved, canonical_root)
        .into_iter()
        .any(|part| part.as_encoded_bytes().starts_with(b"."))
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

/// Check whether a canonicalized target path resolves to protected build metadata,
/// even when symlinks point outside `canonical_root`.
pub(super) fn is_canonical_path_protected(resolved: &Path, canonical_root: Option<&Path>) -> bool {
    if let Some(root_canon) = canonical_root
        && let Some(rel) = relative_key(root_canon, resolved)
    {
        return is_protected_build_metadata(&rel);
    }
    let divergent = divergent_normal_components(resolved, canonical_root);
    if divergent.iter().any(|seg| {
        seg.to_str()
            .is_some_and(|s| s.eq_ignore_ascii_case(".vertebra"))
    }) {
        return true;
    }
    let normals: Vec<&str> = resolved
        .components()
        .filter_map(|component| match component {
            std::path::Component::Normal(part) => part.to_str(),
            _ => None,
        })
        .collect();
    if normals.is_empty() {
        return false;
    }
    let tail_start = normals.len().saturating_sub(2);
    let tail = normals[tail_start..].join("/");
    matches_protected_metadata_suffix(&tail)
}

/// Resolve and open `req.clean` under `root`: target or SPA index, confinement,
/// protected-metadata and dotfile checks on canonical paths, sidecar negotiation, and body read/open.
fn resolve_live(
    root: &Path,
    canonical_root: Option<&Path>,
    req: &LiveResolveRequest,
    etag_enabled: bool,
) -> Option<ResolvedAsset> {
    if req.confine && canonical_root.is_none() {
        return None;
    }
    let check_resolved = |path: &Path| -> Option<PathBuf> {
        let resolved = std::fs::canonicalize(path).ok()?;
        if req.confine && !resolved.starts_with(canonical_root?) {
            return None;
        }
        if is_canonical_path_protected(&resolved, canonical_root) {
            return None;
        }
        if !req.allow_dotfiles && is_canonical_path_blocked_dotfile(&resolved, canonical_root) {
            return None;
        }
        Some(resolved)
    };
    let requested = if req.clean.is_empty() {
        if !req.allow_spa_fallback {
            return None;
        }
        root.join("index.html")
    } else {
        root.join(&req.clean)
    };
    let (effective, spa_fallback) = match std::fs::metadata(&requested) {
        Ok(meta) if meta.is_file() => (requested, false),
        _ if req.allow_spa_fallback => {
            let index = root.join("index.html");
            let meta = std::fs::metadata(&index).ok()?;
            if !meta.is_file() {
                return None;
            }
            (index, true)
        }
        _ => return None,
    };
    let read_path = check_resolved(&effective)?;
    let sidecar = if req.want_sidecar {
        match resolve_precompressed_sidecar(&effective, &req.accept_encoding) {
            Some((path, encoding, _)) => Some((check_resolved(&path)?, encoding)),
            None => None,
        }
    } else {
        None
    };

    if let Some((sidecar_path, encoding)) = sidecar {
        let base_meta = std::fs::metadata(&read_path).ok()?;
        if !base_meta.is_file() {
            return None;
        }
        let base_len = base_meta.len();
        let etag = weak_etag(base_len, mtime_secs(&base_meta), Some(encoding))?;
        let etag_matched = etag_enabled
            && etag.to_str().is_ok_and(|et| {
                req.if_none_match
                    .iter()
                    .any(|inm| crate::response::etag_matches_if_none_match(inm, et))
            });
        if etag_matched || req.head_only {
            let smeta = std::fs::metadata(&sidecar_path).ok()?;
            if !smeta.is_file() {
                return None;
            }
            return Some(ResolvedAsset {
                effective,
                len: base_len,
                representation_len: smeta.len(),
                encoding: Some(encoding),
                etag,
                spa_fallback,
                opened: None,
            });
        }
        let file = std::fs::File::open(&sidecar_path).ok()?;
        let smeta = file.metadata().ok()?;
        if !smeta.is_file() {
            return None;
        }
        let rep_len = smeta.len();
        let opened = read_opened_file(file, smeta, req.range.as_deref(), req.inline_limit)?;
        return Some(ResolvedAsset {
            effective,
            len: base_len,
            representation_len: rep_len,
            encoding: Some(encoding),
            etag,
            spa_fallback,
            opened: Some(opened),
        });
    }

    let file = std::fs::File::open(&read_path).ok()?;
    let fmeta = file.metadata().ok()?;
    if !fmeta.is_file() {
        return None;
    }
    let len = fmeta.len();
    let etag = weak_etag(len, mtime_secs(&fmeta), None)?;
    let etag_matched = etag_enabled
        && etag.to_str().is_ok_and(|et| {
            req.if_none_match
                .iter()
                .any(|inm| crate::response::etag_matches_if_none_match(inm, et))
        });
    let opened = if etag_matched || req.head_only {
        None
    } else {
        Some(read_opened_file(
            file,
            fmeta,
            req.range.as_deref(),
            req.inline_limit,
        )?)
    };
    Some(ResolvedAsset {
        effective,
        len,
        representation_len: len,
        encoding: None,
        etag,
        spa_fallback,
        opened,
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

fn strip_compression_suffixes_ascii_ci(mut path: &str) -> &str {
    loop {
        let bytes = path.as_bytes();
        if bytes.len() >= 4 && bytes[bytes.len() - 4..].eq_ignore_ascii_case(b".zst") {
            path = &path[..bytes.len() - 4];
        } else if bytes.len() >= 3
            && (bytes[bytes.len() - 3..].eq_ignore_ascii_case(b".br")
                || bytes[bytes.len() - 3..].eq_ignore_ascii_case(b".gz"))
        {
            path = &path[..bytes.len() - 3];
        } else {
            return path;
        }
    }
}

const PROTECTED_BUILD_METADATA: &[&str] = &[
    "manifest.json",
    ".vite/manifest.json",
    "ssr-manifest.json",
    ".vite/ssr-manifest.json",
    "hot",
    ".vertebra/importmap.json",
    ".litestar.json",
    "tauri.conf.json",
];

fn matches_protected_metadata_suffix(path: &str) -> bool {
    let stripped = strip_compression_suffixes_ascii_ci(path).as_bytes();
    for protected in PROTECTED_BUILD_METADATA {
        let pb = protected.as_bytes();
        if stripped.len() >= pb.len()
            && stripped[stripped.len() - pb.len()..].eq_ignore_ascii_case(pb)
        {
            let prefix_len = stripped.len() - pb.len();
            if prefix_len == 0 || stripped[prefix_len - 1] == b'/' {
                return true;
            }
        }
    }
    false
}

pub(crate) fn is_protected_build_metadata(clean_path: &str) -> bool {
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
    for segment in clean_path.split('/') {
        if segment.is_empty()
            || segment == "."
            || segment == ".."
            || segment.eq_ignore_ascii_case(".vertebra")
            || segment.contains(':')
            || is_windows_reserved_device_name(segment)
        {
            return true;
        }
    }
    matches_protected_metadata_suffix(clean_path)
}

fn resolve_precompressed_sidecar(
    base_path: &Path,
    accept_encoding: &str,
) -> Option<(PathBuf, &'static str, u64)> {
    let (ranked, count) = rank_accepted_encodings(accept_encoding);
    if count == 0 {
        return None;
    }
    let base_os = base_path.as_os_str();
    for &codec in &ranked[..count] {
        let mut candidate_os = base_os.to_os_string();
        candidate_os.push(codec.sidecar_extension());
        let candidate = PathBuf::from(candidate_os);
        if let Ok(metadata) = std::fs::metadata(&candidate)
            && metadata.is_file()
        {
            return Some((candidate, codec.as_str(), metadata.len()));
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
