//! Parallel zstd, brotli, and gzip precompression for static assets.
//!
//! Each output is the source file name with `.zst`, `.br`, or `.gz` appended, the name the
//! Vertebra asset server looks up for a precompressed sibling.

use std::ffi::OsString;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;

use pyo3::prelude::*;

use crate::config::parse_relative_posix_components;
use crate::errors::{BundlerError, Result};

/// Smallest source size, in bytes, that is precompressed.
pub const MIN_SIZE: u64 = 1024;

const COMPRESSIBLE: [&str; 16] = [
    "cjs",
    "css",
    "eot",
    "htm",
    "html",
    "js",
    "json",
    "map",
    "mjs",
    "otf",
    "svg",
    "ttf",
    "txt",
    "wasm",
    "webmanifest",
    "xml",
];

/// Content encodings written beside each eligible asset.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Encoding {
    Zstd,
    Brotli,
    Gzip,
}

impl Encoding {
    /// Every encoding, in the order the asset server prefers them.
    pub const ALL: [Encoding; 3] = [Encoding::Zstd, Encoding::Brotli, Encoding::Gzip];

    /// File-name suffix appended to the source name.
    #[must_use]
    pub const fn suffix(self) -> &'static str {
        match self {
            Encoding::Zstd => ".zst",
            Encoding::Brotli => ".br",
            Encoding::Gzip => ".gz",
        }
    }

    /// Encode `data` at the highest standard level: zstd 19, brotli 11 with a 22-bit window, gzip 9.
    ///
    /// # Errors
    ///
    /// Returns the encoder's I/O error.
    pub fn encode(self, data: &[u8]) -> io::Result<Vec<u8>> {
        match self {
            Encoding::Zstd => zstd::bulk::compress(data, 19),
            Encoding::Brotli => {
                let mut writer = brotli::CompressorWriter::new(Vec::new(), 4096, 11, 22);
                writer.write_all(data)?;
                writer.flush()?;
                Ok(writer.into_inner())
            }
            Encoding::Gzip => {
                let mut writer = flate2::GzBuilder::new()
                    .mtime(0)
                    .write(Vec::new(), flate2::Compression::best());
                writer.write_all(data)?;
                writer.finish()
            }
        }
    }
}

/// Return whether the lowercase extension of `path` names a compressible asset type.
#[must_use]
pub fn is_compressible(path: &Path) -> bool {
    path.extension()
        .and_then(|extension| extension.to_str())
        .is_some_and(|extension| COMPRESSIBLE.contains(&extension.to_ascii_lowercase().as_str()))
}

struct AssetSource {
    source: PathBuf,
    data: Mutex<Option<Arc<[u8]>>>,
    remaining: AtomicUsize,
    #[cfg(test)]
    read_count: AtomicUsize,
}

impl AssetSource {
    fn new(source: PathBuf, job_count: usize) -> Self {
        Self {
            source,
            data: Mutex::new(None),
            remaining: AtomicUsize::new(job_count),
            #[cfg(test)]
            read_count: AtomicUsize::new(0),
        }
    }

    fn read(&self) -> io::Result<Arc<[u8]>> {
        let mut guard = self.data.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(cached) = guard.as_ref() {
            return Ok(Arc::clone(cached));
        }
        #[cfg(test)]
        self.read_count.fetch_add(1, Ordering::Relaxed);
        let bytes: Arc<[u8]> = Arc::from(fs::read(&self.source)?);
        *guard = Some(Arc::clone(&bytes));
        Ok(bytes)
    }

    fn release(&self) {
        if self.remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
            *self.data.lock().unwrap_or_else(PoisonError::into_inner) = None;
        }
    }
}

struct Job {
    asset: Arc<AssetSource>,
    output: PathBuf,
    relative: String,
    encoding: Encoding,
    size: u64,
}

fn checked_relative(path: &str) -> Result<PathBuf> {
    let unsafe_path = || BundlerError::Io(io::Error::other(format!("unsafe asset path: {path}")));
    let segments = parse_relative_posix_components(path, false).map_err(|_| unsafe_path())?;
    if segments.is_empty() {
        return Err(unsafe_path());
    }
    let mut relative = PathBuf::new();
    for segment in segments {
        relative.push(segment);
    }
    Ok(relative)
}

fn jobs(root: &Path, paths: &[String], min_size: u64) -> Result<(Vec<Job>, Vec<Arc<AssetSource>>)> {
    let mut relatives = paths
        .iter()
        .map(|path| checked_relative(path).map(|relative| (path.as_str(), relative)))
        .collect::<Result<Vec<_>>>()?;
    relatives.sort_by(|left, right| left.1.cmp(&right.1));
    relatives.dedup_by(|left, right| left.1 == right.1);
    let mut jobs = Vec::new();
    let mut assets = Vec::new();
    for (path, relative) in relatives {
        let source = root.join(&relative);
        let metadata = fs::symlink_metadata(&source).map_err(|error| {
            BundlerError::Io(io::Error::new(error.kind(), format!("{path}: {error}")))
        })?;
        if !metadata.is_file() || metadata.len() < min_size || !is_compressible(&relative) {
            continue;
        }
        let mut pending_outputs = Vec::new();
        for encoding in Encoding::ALL {
            let mut output = OsString::from(source.as_os_str());
            output.push(encoding.suffix());
            let output = PathBuf::from(output);
            if fs::symlink_metadata(&output).is_ok() {
                continue;
            }
            pending_outputs.push((encoding, output));
        }
        if pending_outputs.is_empty() {
            continue;
        }
        let asset = Arc::new(AssetSource::new(source, pending_outputs.len()));
        let rel_posix = relative.to_string_lossy().replace('\\', "/");
        for (encoding, output) in pending_outputs {
            jobs.push(Job {
                relative: format!("{rel_posix}{}", encoding.suffix()),
                asset: Arc::clone(&asset),
                output,
                encoding,
                size: metadata.len(),
            });
        }
        assets.push(asset);
    }
    jobs.sort_by(|left, right| {
        right
            .size
            .cmp(&left.size)
            .then_with(|| left.relative.cmp(&right.relative))
    });
    Ok((jobs, assets))
}

fn run_job(job: &Job) -> io::Result<bool> {
    let data = job.asset.read()?;
    let encoded = job.encoding.encode(&data)?;
    drop(data);
    job.asset.release();
    if encoded.len() >= job.size as usize {
        return Ok(false);
    }
    let mut output = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&job.output)?;
    output.write_all(&encoded)?;
    Ok(true)
}

/// Write precompressed siblings for the listed files under `root` on `threads` workers.
///
/// Paths are relative with `/` separators. Unsafe paths fail before any job starts. Files that are
/// not regular, not compressible by extension, or smaller than `min_size` are skipped, as is any
/// output whose path already exists or whose encoding is not smaller than the source.
///
/// # Errors
///
/// Returns `BundlerError::Io` for an unsafe or missing path, or the lowest-index job failure.
pub fn precompress_tree(
    root: &Path,
    paths: &[String],
    min_size: u64,
    threads: usize,
) -> Result<Vec<String>> {
    let (written, _) = precompress_tree_inner(root, paths, min_size, threads)?;
    Ok(written)
}

fn precompress_tree_inner(
    root: &Path,
    paths: &[String],
    min_size: u64,
    threads: usize,
) -> Result<(Vec<String>, Vec<Arc<AssetSource>>)> {
    let (jobs, assets) = jobs(root, paths, min_size)?;
    let next = AtomicUsize::new(0);
    let failed = AtomicBool::new(false);
    let written = Mutex::new(Vec::new());
    let failure: Mutex<Option<(usize, io::Error)>> = Mutex::new(None);
    let work = || {
        while !failed.load(Ordering::Relaxed) {
            let index = next.fetch_add(1, Ordering::Relaxed);
            let Some(job) = jobs.get(index) else {
                return;
            };
            match run_job(job) {
                Ok(true) => written
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(job.relative.clone()),
                Ok(false) => {}
                Err(error) => {
                    let mut stored = failure.lock().unwrap_or_else(PoisonError::into_inner);
                    if stored.as_ref().is_none_or(|(lowest, _)| index < *lowest) {
                        *stored = Some((index, error));
                    }
                    failed.store(true, Ordering::Relaxed);
                }
            }
        }
    };
    thread::scope(|scope| {
        for _ in 1..threads.clamp(1, jobs.len().max(1)) {
            if thread::Builder::new().spawn_scoped(scope, work).is_err() {
                break;
            }
        }
        work();
    });
    if let Some((_, error)) = failure.into_inner().unwrap_or_else(PoisonError::into_inner) {
        return Err(BundlerError::Io(error));
    }
    let mut written = written.into_inner().unwrap_or_else(PoisonError::into_inner);
    written.sort();
    Ok((written, assets))
}

/// Write `.zst`, `.br`, and `.gz` siblings for compressible files and return their sorted relative paths.
///
/// The work runs with the GIL released on `threads` workers, defaulting to the available parallelism.
///
/// # Errors
///
/// Raises `RuntimeError` for an unsafe or missing path or a failed write.
#[pyfunction]
#[pyo3(signature = (root, paths, *, min_size=1024, threads=None))]
pub fn precompress_assets(
    py: Python<'_>,
    root: &str,
    paths: Vec<String>,
    min_size: u64,
    threads: Option<usize>,
) -> PyResult<Vec<String>> {
    let workers = threads
        .unwrap_or_else(|| thread::available_parallelism().map_or(1, usize::from))
        .max(1);
    let root = PathBuf::from(root);
    Ok(py.detach(|| precompress_tree(&root, &paths, min_size, workers))?)
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use super::*;

    fn repetitive(size: usize) -> Vec<u8> {
        b"export const value = 'vertebra';\n"
            .iter()
            .copied()
            .cycle()
            .take(size)
            .collect()
    }

    fn noise(size: usize) -> Vec<u8> {
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        (0..size)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state.to_le_bytes()[0]
            })
            .collect()
    }

    fn names(paths: &[&str]) -> Vec<String> {
        paths.iter().map(|path| (*path).to_owned()).collect()
    }

    #[test]
    fn writes_three_encodings_that_round_trip() {
        let root = tempfile::tempdir().unwrap();
        let source = repetitive(64 * 1024);
        fs::write(root.path().join("app.js"), &source).unwrap();
        let written = precompress_tree(root.path(), &names(&["app.js"]), MIN_SIZE, 2).unwrap();
        assert_eq!(written, ["app.js.br", "app.js.gz", "app.js.zst"]);
        let zstd =
            zstd::stream::decode_all(fs::File::open(root.path().join("app.js.zst")).unwrap())
                .unwrap();
        let mut brotli = Vec::new();
        brotli::Decompressor::new(fs::File::open(root.path().join("app.js.br")).unwrap(), 4096)
            .read_to_end(&mut brotli)
            .unwrap();
        let mut gzip = Vec::new();
        flate2::read::GzDecoder::new(fs::File::open(root.path().join("app.js.gz")).unwrap())
            .read_to_end(&mut gzip)
            .unwrap();
        assert_eq!(zstd, source);
        assert_eq!(brotli, source);
        assert_eq!(gzip, source);
    }

    #[test]
    fn output_names_match_asset_server_lookup() {
        let root = tempfile::tempdir().unwrap();
        fs::create_dir(root.path().join("assets")).unwrap();
        let source = root.path().join("assets/app.min.js");
        fs::write(&source, repetitive(8 * 1024)).unwrap();
        precompress_tree(root.path(), &names(&["assets/app.min.js"]), MIN_SIZE, 1).unwrap();
        for encoding in Encoding::ALL {
            let mut candidate = source.as_os_str().to_os_string();
            candidate.push(encoding.suffix());
            assert!(PathBuf::from(candidate).is_file(), "{encoding:?}");
        }
    }

    #[test]
    fn skips_small_incompressible_and_unlisted_types() {
        let root = tempfile::tempdir().unwrap();
        fs::write(root.path().join("tiny.js"), repetitive(100)).unwrap();
        fs::write(root.path().join("noise.wasm"), noise(64 * 1024)).unwrap();
        fs::write(root.path().join("photo.png"), repetitive(64 * 1024)).unwrap();
        fs::create_dir(root.path().join("folder.js")).unwrap();
        let listed = names(&["tiny.js", "noise.wasm", "photo.png", "folder.js"]);
        assert!(
            precompress_tree(root.path(), &listed, MIN_SIZE, 4)
                .unwrap()
                .is_empty()
        );
        assert_eq!(fs::read_dir(root.path()).unwrap().count(), 4);
    }

    #[test]
    fn keeps_existing_outputs() {
        let root = tempfile::tempdir().unwrap();
        fs::write(root.path().join("app.js"), repetitive(16 * 1024)).unwrap();
        fs::write(root.path().join("app.js.gz"), b"kept").unwrap();
        let written =
            precompress_tree(root.path(), &names(&["app.js", "app.js"]), MIN_SIZE, 2).unwrap();
        assert_eq!(written, ["app.js.br", "app.js.zst"]);
        assert_eq!(fs::read(root.path().join("app.js.gz")).unwrap(), b"kept");
    }

    #[test]
    fn rejects_unsafe_paths_before_writing() {
        let root = tempfile::tempdir().unwrap();
        fs::write(root.path().join("app.js"), repetitive(16 * 1024)).unwrap();
        for unsafe_path in ["../x.js", "/abs.js", "", "./app.js", "a/../app.js"] {
            let error =
                precompress_tree(root.path(), &names(&["app.js", unsafe_path]), MIN_SIZE, 2)
                    .unwrap_err();
            assert!(error.to_string().contains("unsafe asset path"), "{error}");
        }
        assert_eq!(fs::read_dir(root.path()).unwrap().count(), 1);
        let missing =
            precompress_tree(root.path(), &names(&["missing.js"]), MIN_SIZE, 1).unwrap_err();
        assert!(missing.to_string().contains("missing.js"), "{missing}");
    }

    #[test]
    fn is_deterministic_across_thread_counts() {
        let mut outputs = Vec::new();
        for threads in [1, 4] {
            let root = tempfile::tempdir().unwrap();
            for (index, size) in [96 * 1024, 32 * 1024, 4 * 1024].into_iter().enumerate() {
                fs::write(
                    root.path().join(format!("chunk{index}.js")),
                    repetitive(size),
                )
                .unwrap();
            }
            let listed = names(&["chunk0.js", "chunk1.js", "chunk2.js"]);
            let written = precompress_tree(root.path(), &listed, MIN_SIZE, threads).unwrap();
            let bytes: Vec<Vec<u8>> = written
                .iter()
                .map(|path| fs::read(root.path().join(path)).unwrap())
                .collect();
            outputs.push((written, bytes));
        }
        assert_eq!(outputs[0], outputs[1]);
        assert_eq!(outputs[0].0.len(), 9);
    }

    #[test]
    fn gzip_header_has_zero_mtime_and_no_name() {
        let encoded = Encoding::Gzip.encode(&repetitive(4096)).unwrap();
        assert_eq!(&encoded[..2], &[0x1f, 0x8b]);
        assert_eq!(encoded[3] & 0x08, 0);
        assert_eq!(&encoded[4..8], &[0, 0, 0, 0]);
    }

    #[test]
    fn wasm_asset_is_read_once_across_all_encodings() {
        let root = tempfile::tempdir().unwrap();
        let source: Vec<u8> = b"\0asm\x01\0\0\0vertebra-wasm-section-payload\n"
            .iter()
            .copied()
            .cycle()
            .take(64 * 1024)
            .collect();
        fs::write(root.path().join("module.wasm"), &source).unwrap();
        let (written, assets) =
            precompress_tree_inner(root.path(), &names(&["module.wasm"]), MIN_SIZE, 3).unwrap();
        assert_eq!(
            written,
            ["module.wasm.br", "module.wasm.gz", "module.wasm.zst"]
        );
        assert_eq!(assets.len(), 1);
        assert_eq!(assets[0].read_count.load(Ordering::Relaxed), 1);
        assert!(assets[0].data.lock().unwrap().is_none());
        let decoded =
            zstd::stream::decode_all(fs::File::open(root.path().join("module.wasm.zst")).unwrap())
                .unwrap();
        assert_eq!(decoded, source);
    }
}
