use std::collections::HashMap;
use std::path::{Path as FsPath, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use object_store::path::Path as StorePath;
use object_store::{
    Attributes, MultipartUpload, ObjectStore, PutMode, PutOptions, PutPayload, PutResult,
    UploadPart,
};

use super::config::StoredObjectMeta;
use super::digest::{DigestAccumulator, DigestReceipts};
use super::engine::{LocalMetadataRegistry, PART_FILE_SEQ, runtime_handle};
use super::{ObjectStoreError, StorageError};

/// Uniform 8 MiB chunks satisfy the S3 and GCS XML 5 MiB minimum and R2/OCI part uniformity.
pub const R2_UNIFORM_PART_SIZE: usize = 8 * 1024 * 1024;

/// Return `true` when the backend uses bounded uniform non-trailing multipart parts.
///
/// S3 and the GCS XML multipart API reject non-final parts below 5 MiB; R2 and OCI also
/// require identical non-final part sizes. Azure block blobs, memory, and local files accept
/// arbitrary block sizes, so their chunks pass through unchanged.
pub(crate) fn requires_uniform_part_size(scheme: &str) -> bool {
    matches!(scheme, "s3" | "r2" | "oci" | "gs" | "gcs")
}

/// Split a payload into uniform `part_size` chunks (all non-trailing chunks have identical byte length).
pub fn chunk_uniform_parts(data: Bytes, part_size: usize) -> Vec<Bytes> {
    let chunk_len = part_size.max(1);
    if data.is_empty() {
        return vec![Bytes::new()];
    }
    let mut parts = Vec::with_capacity(data.len().div_ceil(chunk_len));
    let mut offset = 0;
    while offset < data.len() {
        let end = (offset + chunk_len).min(data.len());
        parts.push(data.slice(offset..end));
        offset = end;
    }
    parts
}

/// Rolling fixed-capacity re-chunker that emits exact `part_size` `Bytes` frames incrementally
/// without concatenating an entire multi-part stream in memory.
#[derive(Debug)]
pub(crate) struct UniformPartAccumulator {
    part_size: usize,
    buf: BytesMut,
}

impl UniformPartAccumulator {
    pub(crate) fn new(part_size: usize) -> Self {
        Self {
            part_size: part_size.max(1),
            buf: BytesMut::new(),
        }
    }

    pub(crate) fn push(&mut self, mut chunk: Bytes) -> Vec<Bytes> {
        if chunk.is_empty() {
            return Vec::new();
        }
        let mut ready = Vec::new();
        if !self.buf.is_empty() {
            if self.buf.len() + chunk.len() < self.part_size {
                self.buf.extend_from_slice(&chunk);
                return ready;
            }
            let needed = self.part_size - self.buf.len();
            self.buf.extend_from_slice(&chunk.split_to(needed));
            ready.push(self.buf.split().freeze());
        }
        while chunk.len() >= self.part_size {
            ready.push(chunk.split_to(self.part_size));
        }
        if !chunk.is_empty() {
            self.buf.extend_from_slice(&chunk);
        }
        ready
    }

    pub(crate) fn finish(&mut self) -> Option<Bytes> {
        if self.buf.is_empty() {
            None
        } else {
            Some(self.buf.split().freeze())
        }
    }

    pub(crate) fn clear(&mut self) {
        self.buf.clear();
    }
}

const MULTIPART_UPLOAD_CONCURRENCY: usize = 8;

/// Atomic conditional commit constraint for a multipart upload session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum MultipartCondition {
    CreateOnly,
    IfMatch(String),
    IfNoneMatch(String),
}

/// Stateful incremental multipart upload session.
///
/// S3, GCS, Cloudflare R2, and OCI chunks pass through a rolling 8 MiB
/// `UniformPartAccumulator`. This satisfies the S3 and GCS XML non-trailing 5 MiB minimum and
/// R2/OCI part uniformity without buffering the entire payload in memory. B2 URLs normalize to
/// the S3 backend. Azure, memory, and local-file chunks are uploaded as written.
pub struct MultipartUploadSession {
    pub(super) path: String,
    pub(super) upload: Option<Box<dyn MultipartUpload>>,
    pub(super) accumulator: Option<UniformPartAccumulator>,
    pub(super) digests: DigestAccumulator,
    pub(super) total_bytes: u64,
    pub(super) flushed_part_sizes: Vec<usize>,
    pub(super) content_type: Option<String>,
    pub(super) attributes: HashMap<String, String>,
    pub(super) local_metadata: Option<LocalMetadataRegistry>,
    pub(super) condition: Option<MultipartCondition>,
    pub(super) had_error: bool,
}

impl MultipartUploadSession {
    pub fn part_sizes_flushed(&self) -> &[usize] {
        &self.flushed_part_sizes
    }

    /// Return `true` when this session enforces an atomic conditional commit constraint.
    pub const fn is_conditional(&self) -> bool {
        self.condition.is_some()
    }

    async fn upload_parts_bounded(&mut self, parts: Vec<Bytes>) -> Result<(), ObjectStoreError> {
        let mut parts_iter = parts.into_iter();
        let Some(first) = parts_iter.next() else {
            return Ok(());
        };
        let upload = self.upload.as_mut().ok_or_else(|| {
            StorageError::InvalidInput("multipart upload session is already closed".to_string())
        })?;
        if parts_iter.len() == 0 {
            let part_len = first.len();
            if let Err(err) = upload.put_part(PutPayload::from(first)).await {
                self.had_error = true;
                return Err(err.into());
            }
            self.flushed_part_sizes.push(part_len);
            return Ok(());
        }
        async fn await_part(len: usize, fut: UploadPart) -> object_store::Result<usize> {
            fut.await.map(|()| len)
        }
        let mut stream = futures_util::stream::iter(std::iter::once(first).chain(parts_iter))
            .map(|part| {
                let len = part.len();
                await_part(len, upload.put_part(PutPayload::from(part)))
            })
            .buffered(MULTIPART_UPLOAD_CONCURRENCY);
        let mut first_err: Option<object_store::Error> = None;
        while let Some(outcome) = stream.next().await {
            match outcome {
                Ok(part_len) => self.flushed_part_sizes.push(part_len),
                Err(err) => {
                    self.had_error = true;
                    first_err = Some(err);
                    break;
                }
            }
        }
        drop(stream);
        if let Some(err) = first_err {
            return Err(err.into());
        }
        Ok(())
    }

    pub async fn write_chunk(&mut self, chunk: Bytes) -> Result<(), ObjectStoreError> {
        if self.upload.is_none() {
            return Err(StorageError::InvalidInput(
                "multipart upload session is already closed".to_string(),
            ));
        }
        if chunk.is_empty() {
            return Ok(());
        }
        self.digests.update(&chunk);
        self.total_bytes += chunk.len() as u64;
        let ready = if let Some(ref mut acc) = self.accumulator {
            acc.push(chunk)
        } else {
            vec![chunk]
        };
        self.upload_parts_bounded(ready).await
    }

    pub(super) async fn write_chunks_concurrent(
        &mut self,
        chunks: Vec<Bytes>,
    ) -> Result<(), ObjectStoreError> {
        if self.upload.is_none() {
            return Err(StorageError::InvalidInput(
                "multipart upload session is already closed".to_string(),
            ));
        }
        let mut ready = Vec::new();
        for chunk in chunks {
            if chunk.is_empty() {
                continue;
            }
            self.digests.update(&chunk);
            self.total_bytes += chunk.len() as u64;
            if let Some(ref mut acc) = self.accumulator {
                ready.extend(acc.push(chunk));
            } else {
                ready.push(chunk);
            }
        }
        self.upload_parts_bounded(ready).await
    }

    async fn complete_inner(&mut self) -> Result<(PutResult, DigestReceipts), ObjectStoreError> {
        if self.upload.is_none() {
            return Err(StorageError::InvalidInput(
                "multipart upload session is already closed".to_string(),
            ));
        }
        if self.had_error {
            return Err(StorageError::InvalidInput(format!(
                "multipart upload for '{}' had a failed part and cannot be completed; abort it",
                self.path
            )));
        }
        let receipts = match std::mem::take(&mut self.digests).finalize_and_verify(&self.path) {
            Ok(receipts) => receipts,
            Err(err) => {
                self.had_error = true;
                let _ = self.abort().await;
                return Err(err);
            }
        };
        let upload = self.upload.as_mut().expect("upload verified present above");
        if let Some(ref mut acc) = self.accumulator
            && let Some(tail) = acc.finish()
        {
            let tail_len = tail.len();
            if let Err(err) = upload.put_part(PutPayload::from(tail)).await {
                self.had_error = true;
                return Err(err.into());
            }
            self.flushed_part_sizes.push(tail_len);
        }
        if self.flushed_part_sizes.is_empty() {
            if let Err(err) = upload.put_part(PutPayload::new()).await {
                self.had_error = true;
                return Err(err.into());
            }
            self.flushed_part_sizes.push(0);
        }
        match upload.complete().await {
            Ok(result) => {
                self.upload = None;
                if let Some(ref registry) = self.local_metadata {
                    let mut guard = registry.write().unwrap_or_else(|e| e.into_inner());
                    if self.content_type.is_some() || !self.attributes.is_empty() {
                        guard.insert(
                            self.path.clone(),
                            (self.content_type.clone(), self.attributes.clone()),
                        );
                    } else {
                        guard.remove(&self.path);
                    }
                }
                Ok((result, receipts))
            }
            Err(err) => {
                self.had_error = true;
                Err(err.into())
            }
        }
    }

    /// Flush any buffered tail and commit the upload.
    ///
    /// A session whose earlier part upload failed never commits: it returns an error and keeps
    /// the upload so `abort` can release it. Expected-digest mismatches abort the upload before
    /// publishing so prior objects remain intact.
    pub async fn complete(&mut self) -> Result<PutResult, ObjectStoreError> {
        let (result, _) = self.complete_inner().await?;
        Ok(result)
    }

    pub async fn complete_with_meta(&mut self) -> Result<StoredObjectMeta, ObjectStoreError> {
        let (result, receipts) = self.complete_inner().await?;
        Ok(StoredObjectMeta {
            path: self.path.clone(),
            size: self.total_bytes,
            last_modified: chrono::Utc::now().to_rfc3339(),
            etag: result.e_tag,
            version: result.version,
            content_type: self.content_type.clone(),
            attributes: self.attributes.clone(),
            sha256: receipts.sha256,
            crc32c: receipts.crc32c,
            md5: receipts.md5,
        })
    }

    pub async fn abort(&mut self) -> Result<(), ObjectStoreError> {
        if let Some(ref mut acc) = self.accumulator {
            acc.clear();
        }
        let Some(upload) = self.upload.as_mut() else {
            return Ok(());
        };
        let outcome = upload.abort().await;
        self.upload = None;
        match outcome {
            Ok(()) => Ok(()),
            Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(_) if self.had_error => Ok(()),
            Err(err) => Err(err.into()),
        }
    }
}

/// Abort an upload that was neither completed nor aborted before the session is dropped.
///
/// Cancelling a Python awaitable aborts the Tokio task and drops its future mid-`.await`, so
/// explicit error-path aborts never run. The abort is detached onto the storage runtime
/// because `Drop` cannot await.
impl Drop for MultipartUploadSession {
    fn drop(&mut self) {
        if let Some(mut upload) = self.upload.take() {
            drop(runtime_handle().spawn(async move {
                let _ = upload.abort().await;
            }));
        }
    }
}

fn local_staged_upload_path(dest: &FsPath, pid: u32, seq: u64) -> PathBuf {
    let mut staging = dest.as_os_str().to_os_string();
    staging.push(format!("#{pid}{seq:012}"));
    PathBuf::from(staging)
}

fn local_file_etag(metadata: &std::fs::Metadata) -> String {
    #[cfg(unix)]
    let inode = std::os::unix::fs::MetadataExt::ino(metadata);
    #[cfg(not(unix))]
    let inode = 0u64;
    let size = metadata.len();
    let mtime = metadata
        .modified()
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .unwrap_or_default()
        .as_micros();
    format!("\"{inode:x}-{mtime:x}-{size:x}\"")
}

#[derive(Debug)]
pub(super) struct LocalCreateOnlyUpload {
    location: StorePath,
    dest: PathBuf,
    state: Arc<std::sync::Mutex<Option<std::fs::File>>>,
    staging: Option<PathBuf>,
    offset: u64,
}

impl LocalCreateOnlyUpload {
    pub(super) async fn open(location: StorePath, dest: PathBuf) -> Result<Self, StorageError> {
        let dest_for_open = dest.clone();
        let (file, staging) = tokio::task::spawn_blocking(move || {
            let mut created_dirs = false;
            loop {
                let seq = PART_FILE_SEQ.fetch_add(1, Ordering::Relaxed);
                let staging = local_staged_upload_path(&dest_for_open, std::process::id(), seq);
                match std::fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&staging)
                {
                    Ok(file) => return Ok((file, staging)),
                    Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound && !created_dirs => {
                        if let Some(parent) = dest_for_open.parent() {
                            std::fs::create_dir_all(parent)?;
                            created_dirs = true;
                            continue;
                        }
                        return Err(StorageError::Io(err));
                    }
                    Err(err) => return Err(StorageError::Io(err)),
                }
            }
        })
        .await
        .map_err(|err| StorageError::Io(std::io::Error::other(err)))??;

        Ok(Self {
            location,
            dest,
            state: Arc::new(std::sync::Mutex::new(Some(file))),
            staging: Some(staging),
            offset: 0,
        })
    }
}

fn local_fs_err(
    source: impl Into<Box<dyn std::error::Error + Send + Sync>>,
) -> object_store::Error {
    object_store::Error::Generic {
        store: "LocalFileSystem",
        source: source.into(),
    }
}

#[async_trait::async_trait]
impl MultipartUpload for LocalCreateOnlyUpload {
    fn put_part(&mut self, data: PutPayload) -> object_store::UploadPart {
        let offset = self.offset;
        self.offset += data.content_length() as u64;
        let state = Arc::clone(&self.state);
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let mut guard = state.lock().unwrap_or_else(|e| e.into_inner());
                let Some(file) = guard.as_mut() else {
                    return Err(local_fs_err("local create-only upload already closed"));
                };
                #[cfg(unix)]
                {
                    use std::os::unix::fs::FileExt;

                    let mut pos = offset;
                    for chunk in data.iter() {
                        file.write_all_at(chunk, pos).map_err(local_fs_err)?;
                        pos += chunk.len() as u64;
                    }
                }
                #[cfg(not(unix))]
                {
                    use std::io::{Seek, SeekFrom, Write};

                    file.seek(SeekFrom::Start(offset)).map_err(local_fs_err)?;
                    for chunk in data.iter() {
                        file.write_all(chunk).map_err(local_fs_err)?;
                    }
                }
                Ok(())
            })
            .await
            .map_err(|source| object_store::Error::JoinError { source })?
        })
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        let Some(staging) = self.staging.take() else {
            return Err(local_fs_err(
                "local create-only upload already completed or aborted",
            ));
        };
        let dest = self.dest.clone();
        let location = self.location.to_string();
        let state = Arc::clone(&self.state);
        tokio::task::spawn_blocking(move || {
            use std::io::Write;

            let file = state.lock().unwrap_or_else(|e| e.into_inner()).take();
            let Some(mut file) = file else {
                let _ = std::fs::remove_file(&staging);
                return Err(local_fs_err(
                    "local create-only upload file handle already closed",
                ));
            };
            if let Err(err) = file.flush() {
                drop(file);
                let _ = std::fs::remove_file(&staging);
                return Err(local_fs_err(err));
            }
            let staged_meta = file.metadata().ok();
            drop(file);
            match std::fs::hard_link(&staging, &dest) {
                Ok(()) => {
                    let _ = std::fs::remove_file(&staging);
                    let meta = std::fs::metadata(&dest).ok().or(staged_meta);
                    Ok(PutResult {
                        e_tag: meta.map(|m| local_file_etag(&m)),
                        version: None,
                        extensions: Default::default(),
                    })
                }
                Err(source) if source.kind() == std::io::ErrorKind::AlreadyExists => {
                    let _ = std::fs::remove_file(&staging);
                    Err(object_store::Error::AlreadyExists {
                        path: location,
                        source: Box::new(source),
                    })
                }
                Err(source) => {
                    let _ = std::fs::remove_file(&staging);
                    Err(local_fs_err(source))
                }
            }
        })
        .await
        .map_err(|source| object_store::Error::JoinError { source })?
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        let Some(staging) = self.staging.take() else {
            return Ok(());
        };
        let state = Arc::clone(&self.state);
        tokio::task::spawn_blocking(move || {
            let file = state.lock().unwrap_or_else(|e| e.into_inner()).take();
            drop(file);
            match std::fs::remove_file(&staging) {
                Ok(()) => Ok(()),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(err) => Err(local_fs_err(err)),
            }
        })
        .await
        .map_err(|source| object_store::Error::JoinError { source })?
    }
}

impl Drop for LocalCreateOnlyUpload {
    fn drop(&mut self) {
        if let Some(staging) = self.staging.take() {
            let file = self.state.lock().unwrap_or_else(|e| e.into_inner()).take();
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn_blocking(move || {
                    drop(file);
                    let _ = std::fs::remove_file(staging);
                });
            } else {
                drop(file);
                let _ = std::fs::remove_file(staging);
            }
        }
    }
}

#[derive(Debug)]
pub(super) struct MemoryConditionalUpload {
    inner: Arc<dyn ObjectStore>,
    location: StorePath,
    attributes: Attributes,
    mode: PutMode,
    parts: Vec<PutPayload>,
    closed: bool,
}

impl MemoryConditionalUpload {
    pub(super) fn new(
        inner: Arc<dyn ObjectStore>,
        location: StorePath,
        attributes: Attributes,
        mode: PutMode,
    ) -> Self {
        Self {
            inner,
            location,
            attributes,
            mode,
            parts: Vec::new(),
            closed: false,
        }
    }
}

#[async_trait::async_trait]
impl MultipartUpload for MemoryConditionalUpload {
    fn put_part(&mut self, data: PutPayload) -> object_store::UploadPart {
        if self.closed {
            return Box::pin(futures_util::future::ready(Err(
                object_store::Error::Generic {
                    store: "InMemory",
                    source: format!("multipart upload for '{}' is already closed", self.location)
                        .into(),
                },
            )));
        }
        self.parts.push(data);
        Box::pin(futures_util::future::ready(Ok(())))
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        if self.closed {
            return Err(object_store::Error::Generic {
                store: "InMemory",
                source: format!(
                    "multipart upload for '{}' is already completed or aborted",
                    self.location
                )
                .into(),
            });
        }
        self.closed = true;
        let payload: PutPayload = std::mem::take(&mut self.parts)
            .into_iter()
            .flatten()
            .collect();
        self.inner
            .put_opts(
                &self.location,
                payload,
                PutOptions {
                    mode: self.mode.clone(),
                    attributes: std::mem::take(&mut self.attributes),
                    ..Default::default()
                },
            )
            .await
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.closed = true;
        self.parts.clear();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::sync::Barrier;

    use super::*;
    use crate::store::config::{BackendConfig, PutConditionalOptions, validate_object_path};
    use crate::store::engine::ObjectStoreEngine;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn local_create_only_concurrent_barrier_race() {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Arc::new(
            ObjectStoreEngine::new(BackendConfig::Local {
                root: dir.path().to_string_lossy().into_owned(),
            })
            .expect("local engine"),
        );
        let racers = 8usize;
        let barrier = Arc::new(Barrier::new(racers));
        let mut handles = Vec::with_capacity(racers);

        for idx in 0..racers {
            let eng = Arc::clone(&engine);
            let bar = Arc::clone(&barrier);
            handles.push(tokio::spawn(async move {
                let mut attributes = HashMap::new();
                attributes.insert("owner".to_string(), format!("racer-{idx}"));
                let opts = PutConditionalOptions {
                    if_not_exists: true,
                    content_type: Some(format!("application/x-racer-{idx}")),
                    attributes: attributes.clone(),
                    ..Default::default()
                };
                let mut session = eng.create_multipart("nested/race.bin", opts).await?;
                let payload =
                    Bytes::from(format!("payload-from-racer-{idx:02}-{}", "x".repeat(64)));
                session.write_chunk(payload.clone()).await?;
                bar.wait().await;
                match session.complete_with_meta().await {
                    Ok(meta) => Ok((idx, payload, attributes, meta)),
                    Err(err) => {
                        let _ = session.abort().await;
                        Err(err)
                    }
                }
            }));
        }

        let mut winners = Vec::new();
        let mut already_exists_count = 0usize;
        for handle in handles {
            match handle.await.expect("racer task panicked") {
                Ok(win) => winners.push(win),
                Err(err) => {
                    assert!(
                        err.is_already_exists(),
                        "expected AlreadyExists error, got {err:?}"
                    );
                    already_exists_count += 1;
                }
            }
        }

        assert_eq!(winners.len(), 1, "expected exactly one winner");
        assert_eq!(already_exists_count, racers - 1);

        let (winner_idx, winner_payload, winner_attrs, winner_meta) = winners.pop().unwrap();
        let stored_bytes = engine.get("nested/race.bin").await.expect("get winner");
        assert_eq!(stored_bytes, winner_payload);

        let head = engine.head("nested/race.bin").await.expect("head winner");
        assert_eq!(head.size, winner_payload.len() as u64);
        assert_eq!(
            head.content_type.as_deref(),
            Some(format!("application/x-racer-{winner_idx}").as_str())
        );
        assert_eq!(head.attributes, winner_attrs);
        assert!(winner_meta.etag.is_some());
        assert_eq!(head.etag, winner_meta.etag);

        let entries: Vec<String> = std::fs::read_dir(dir.path().join("nested"))
            .expect("read_dir nested")
            .map(|e| {
                e.expect("dir entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();
        assert_eq!(entries, vec!["race.bin".to_string()]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn local_create_only_if_none_match_star_race() {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Arc::new(
            ObjectStoreEngine::new(BackendConfig::Local {
                root: dir.path().to_string_lossy().into_owned(),
            })
            .expect("local engine"),
        );
        let racers = 6usize;
        let barrier = Arc::new(Barrier::new(racers));
        let mut handles = Vec::with_capacity(racers);

        for idx in 0..racers {
            let eng = Arc::clone(&engine);
            let bar = Arc::clone(&barrier);
            handles.push(tokio::spawn(async move {
                let opts = PutConditionalOptions {
                    if_not_exists: false,
                    if_none_match: Some("*".to_string()),
                    ..Default::default()
                };
                let mut session = eng.create_multipart("star-race.bin", opts).await?;
                let payload = Bytes::from(format!("star-racer-{idx:02}-{}", "y".repeat(32)));
                session.write_chunk(payload.clone()).await?;
                bar.wait().await;
                match session.complete_with_meta().await {
                    Ok(meta) => Ok((payload, meta)),
                    Err(err) => {
                        let _ = session.abort().await;
                        Err(err)
                    }
                }
            }));
        }

        let mut winners = Vec::new();
        let mut already_exists_count = 0usize;
        for handle in handles {
            match handle.await.expect("racer task panicked") {
                Ok(win) => winners.push(win),
                Err(err) => {
                    assert!(
                        err.is_already_exists(),
                        "expected AlreadyExists error, got {err:?}"
                    );
                    already_exists_count += 1;
                }
            }
        }

        assert_eq!(winners.len(), 1);
        assert_eq!(already_exists_count, racers - 1);
        let (winner_payload, _winner_meta) = winners.pop().unwrap();
        let stored = engine.get("star-race.bin").await.expect("get winner");
        assert_eq!(stored, winner_payload);

        let entries: Vec<String> = std::fs::read_dir(dir.path())
            .expect("read_dir root")
            .map(|e| {
                e.expect("dir entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();
        assert_eq!(entries, vec!["star-race.bin".to_string()]);
    }

    #[tokio::test]
    async fn local_create_only_fast_fails_on_existing_key() {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = ObjectStoreEngine::new(BackendConfig::Local {
            root: dir.path().to_string_lossy().into_owned(),
        })
        .expect("local engine");

        engine
            .put("taken.bin", Bytes::from_static(b"existing-content"))
            .await
            .expect("seed taken.bin");

        let err = engine
            .create_multipart(
                "taken.bin",
                PutConditionalOptions {
                    if_not_exists: true,
                    ..Default::default()
                },
            )
            .await
            .err()
            .expect("expected fast-fail AlreadyExists");
        assert!(
            err.is_already_exists(),
            "expected AlreadyExists, got {err:?}"
        );

        let entries: Vec<String> = std::fs::read_dir(dir.path())
            .expect("read_dir root")
            .map(|e| {
                e.expect("dir entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();
        assert_eq!(entries, vec!["taken.bin".to_string()]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn local_create_only_hides_staging_in_list_and_cleans_on_abort_and_drop() {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = ObjectStoreEngine::new(BackendConfig::Local {
            root: dir.path().to_string_lossy().into_owned(),
        })
        .expect("local engine");

        let mut aborted = engine
            .create_multipart(
                "aborted.bin",
                PutConditionalOptions {
                    if_not_exists: true,
                    ..Default::default()
                },
            )
            .await
            .expect("open aborted session");
        aborted
            .write_chunk(Bytes::from_static(b"aborted-chunk"))
            .await
            .expect("write aborted chunk");

        let drop_location = validate_object_path("dropped.bin").expect("valid path");
        let drop_dest = engine
            .local_fs
            .as_ref()
            .expect("local_fs")
            .path_to_filesystem(&drop_location)
            .expect("dest path");
        let mut dropped = LocalCreateOnlyUpload::open(drop_location, drop_dest)
            .await
            .expect("open direct upload");
        dropped
            .put_part(PutPayload::from(Bytes::from_static(b"dropped-chunk")))
            .await
            .expect("put_part dropped");

        let active_entries: Vec<String> = std::fs::read_dir(dir.path())
            .expect("read_dir active")
            .map(|e| {
                e.expect("dir entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();
        assert_eq!(active_entries.len(), 2, "expected 2 staging files on disk");
        assert!(active_entries.iter().all(|name| name.contains('#')));

        let listed = engine.list(None).await.expect("list while staging active");
        assert!(
            listed.is_empty(),
            "expected list(None) to hide active staging files, got {listed:?}"
        );

        aborted.abort().await.expect("abort session");
        drop(dropped);

        for _ in 0..50 {
            let remaining = std::fs::read_dir(dir.path())
                .expect("read_dir cleanup")
                .count();
            if remaining == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        let remaining: Vec<String> = std::fs::read_dir(dir.path())
            .expect("read_dir final")
            .map(|e| {
                e.expect("dir entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();
        assert!(
            remaining.is_empty(),
            "expected zero destination or staging files after abort/drop, got {remaining:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn local_create_only_put_file_opts_large_race() {
        let dir = tempfile::tempdir().expect("tempdir");
        let src_dir = tempfile::tempdir().expect("src tempdir");
        let payload_len = 9 * 1024 * 1024;
        let payload_a = vec![b'A'; payload_len];
        let payload_b = vec![b'B'; payload_len];
        let src_a = src_dir.path().join("src_a.bin");
        let src_b = src_dir.path().join("src_b.bin");
        std::fs::write(&src_a, &payload_a).expect("write src_a");
        std::fs::write(&src_b, &payload_b).expect("write src_b");

        let engine = Arc::new(
            ObjectStoreEngine::new(BackendConfig::Local {
                root: dir.path().to_string_lossy().into_owned(),
            })
            .expect("local engine"),
        );
        let barrier = Arc::new(Barrier::new(2));

        let mut handles = Vec::new();
        for (marker, src_path) in [(b'A', src_a), (b'B', src_b)] {
            let eng = Arc::clone(&engine);
            let bar = Arc::clone(&barrier);
            let src_str = src_path.to_string_lossy().into_owned();
            handles.push(tokio::spawn(async move {
                bar.wait().await;
                let opts = PutConditionalOptions {
                    if_not_exists: true,
                    ..Default::default()
                };
                eng.put_file_opts("large.bin", &src_str, opts)
                    .await
                    .map(|meta| (marker, meta))
            }));
        }

        let mut winners = Vec::new();
        let mut already_exists_count = 0usize;
        for handle in handles {
            match handle.await.expect("put_file_opts task panicked") {
                Ok(win) => winners.push(win),
                Err(err) => {
                    assert!(
                        err.is_already_exists(),
                        "expected AlreadyExists error, got {err:?}"
                    );
                    already_exists_count += 1;
                }
            }
        }

        assert_eq!(winners.len(), 1);
        assert_eq!(already_exists_count, 1);
        let (winner_marker, winner_meta) = winners.pop().unwrap();
        assert_eq!(winner_meta.size, payload_len as u64);

        let stored = engine.get("large.bin").await.expect("get large.bin");
        assert_eq!(stored.len(), payload_len);
        assert!(stored.iter().all(|&b| b == winner_marker));

        let entries: Vec<String> = std::fs::read_dir(dir.path())
            .expect("read_dir root")
            .map(|e| {
                e.expect("dir entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();
        assert_eq!(entries, vec!["large.bin".to_string()]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn memory_create_only_concurrent_barrier_race() {
        let engine =
            Arc::new(ObjectStoreEngine::new(BackendConfig::Memory).expect("memory engine"));
        let racers = 8usize;
        let barrier = Arc::new(Barrier::new(racers));
        let mut handles = Vec::with_capacity(racers);

        for idx in 0..racers {
            let eng = Arc::clone(&engine);
            let bar = Arc::clone(&barrier);
            handles.push(tokio::spawn(async move {
                let mut attributes = HashMap::new();
                attributes.insert("owner".to_string(), format!("mem-racer-{idx}"));
                let opts = PutConditionalOptions {
                    if_not_exists: true,
                    content_type: Some(format!("application/x-mem-racer-{idx}")),
                    attributes: attributes.clone(),
                    ..Default::default()
                };
                let mut session = eng.create_multipart("mem/race.bin", opts).await?;
                let part1 = Bytes::from(format!("part1-racer-{idx:02}-"));
                let part2 = Bytes::from(format!("part2-racer-{idx:02}-{}", "z".repeat(48)));
                let mut expected = Vec::with_capacity(part1.len() + part2.len());
                expected.extend_from_slice(&part1);
                expected.extend_from_slice(&part2);
                session.write_chunk(part1).await?;
                session.write_chunk(part2).await?;
                bar.wait().await;
                match session.complete_with_meta().await {
                    Ok(meta) => Ok((idx, Bytes::from(expected), attributes, meta)),
                    Err(err) => {
                        let _ = session.abort().await;
                        Err(err)
                    }
                }
            }));
        }

        let mut winners = Vec::new();
        let mut already_exists_count = 0usize;
        for handle in handles {
            match handle.await.expect("racer task panicked") {
                Ok(win) => winners.push(win),
                Err(err) => {
                    assert!(
                        err.is_already_exists(),
                        "expected AlreadyExists error, got {err:?}"
                    );
                    already_exists_count += 1;
                }
            }
        }

        assert_eq!(winners.len(), 1, "expected exactly one winner");
        assert_eq!(already_exists_count, racers - 1);

        let (winner_idx, winner_payload, winner_attrs, winner_meta) = winners.pop().unwrap();
        assert!(
            winner_meta
                .etag
                .as_deref()
                .is_some_and(|etag| !etag.is_empty()),
            "expected non-empty etag on winner meta"
        );

        let stored_bytes = engine.get("mem/race.bin").await.expect("get winner");
        assert_eq!(stored_bytes, winner_payload);

        let head = engine.head("mem/race.bin").await.expect("head winner");
        assert_eq!(head.size, winner_payload.len() as u64);
        assert_eq!(
            head.content_type.as_deref(),
            Some(format!("application/x-mem-racer-{winner_idx}").as_str())
        );
        assert_eq!(head.attributes, winner_attrs);
        assert_eq!(head.etag, winner_meta.etag);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn memory_create_only_if_none_match_star_race() {
        let engine =
            Arc::new(ObjectStoreEngine::new(BackendConfig::Memory).expect("memory engine"));
        let racers = 6usize;
        let barrier = Arc::new(Barrier::new(racers));
        let mut handles = Vec::with_capacity(racers);

        for idx in 0..racers {
            let eng = Arc::clone(&engine);
            let bar = Arc::clone(&barrier);
            handles.push(tokio::spawn(async move {
                let opts = PutConditionalOptions {
                    if_not_exists: false,
                    if_none_match: Some("*".to_string()),
                    ..Default::default()
                };
                let mut session = eng.create_multipart("mem-star-race.bin", opts).await?;
                let payload = Bytes::from(format!("mem-star-racer-{idx:02}-{}", "y".repeat(32)));
                session.write_chunk(payload.clone()).await?;
                bar.wait().await;
                match session.complete_with_meta().await {
                    Ok(meta) => Ok((payload, meta)),
                    Err(err) => {
                        let _ = session.abort().await;
                        Err(err)
                    }
                }
            }));
        }

        let mut winners = Vec::new();
        let mut already_exists_count = 0usize;
        for handle in handles {
            match handle.await.expect("racer task panicked") {
                Ok(win) => winners.push(win),
                Err(err) => {
                    assert!(
                        err.is_already_exists(),
                        "expected AlreadyExists error, got {err:?}"
                    );
                    already_exists_count += 1;
                }
            }
        }

        assert_eq!(winners.len(), 1);
        assert_eq!(already_exists_count, racers - 1);
        let (winner_payload, _winner_meta) = winners.pop().unwrap();
        let stored = engine.get("mem-star-race.bin").await.expect("get winner");
        assert_eq!(stored, winner_payload);
    }

    #[tokio::test]
    async fn memory_create_only_fast_fails_on_existing_key() {
        let engine = ObjectStoreEngine::new(BackendConfig::Memory).expect("memory engine");
        let original = Bytes::from_static(b"existing-memory-content");
        engine
            .put("taken.bin", original.clone())
            .await
            .expect("seed taken.bin");

        let err = engine
            .create_multipart(
                "taken.bin",
                PutConditionalOptions {
                    if_not_exists: true,
                    ..Default::default()
                },
            )
            .await
            .err()
            .expect("expected fast-fail AlreadyExists");
        assert!(
            err.is_already_exists(),
            "expected AlreadyExists, got {err:?}"
        );

        let stored = engine.get("taken.bin").await.expect("get taken.bin");
        assert_eq!(stored, original);
    }

    #[tokio::test]
    async fn memory_create_only_abort_discards_without_creating() {
        let engine = ObjectStoreEngine::new(BackendConfig::Memory).expect("memory engine");
        let mut session = engine
            .create_multipart(
                "aborted.bin",
                PutConditionalOptions {
                    if_not_exists: true,
                    ..Default::default()
                },
            )
            .await
            .expect("create_multipart");
        session
            .write_chunk(Bytes::from_static(b"first-chunk-"))
            .await
            .expect("write chunk 1");
        session
            .write_chunk(Bytes::from_static(b"second-chunk"))
            .await
            .expect("write chunk 2");

        session.abort().await.expect("first abort");
        session.abort().await.expect("second abort");

        assert!(
            !engine.exists("aborted.bin").await.expect("exists check"),
            "aborted key should not exist"
        );
    }

    #[tokio::test]
    async fn upload_parts_bounded_stops_on_first_error() {
        use std::sync::atomic::AtomicUsize;

        #[derive(Debug)]
        struct CountingUpload {
            fail_at: usize,
            enqueued: Arc<AtomicUsize>,
            polled: Arc<AtomicUsize>,
        }

        #[async_trait::async_trait]
        impl MultipartUpload for CountingUpload {
            fn put_part(&mut self, _data: PutPayload) -> UploadPart {
                let idx = self.enqueued.fetch_add(1, Ordering::SeqCst);
                let polled = Arc::clone(&self.polled);
                let fail_at = self.fail_at;
                Box::pin(async move {
                    polled.fetch_add(1, Ordering::SeqCst);
                    if idx == fail_at {
                        Err(object_store::Error::Generic {
                            store: "test",
                            source: format!("part {idx} failed").into(),
                        })
                    } else {
                        Ok(())
                    }
                })
            }

            async fn complete(&mut self) -> object_store::Result<PutResult> {
                Ok(PutResult {
                    e_tag: None,
                    version: None,
                    extensions: Default::default(),
                })
            }

            async fn abort(&mut self) -> object_store::Result<()> {
                Ok(())
            }
        }

        let enqueued = Arc::new(AtomicUsize::new(0));
        let polled = Arc::new(AtomicUsize::new(0));
        let mut session = MultipartUploadSession {
            path: "fail.bin".to_string(),
            upload: Some(Box::new(CountingUpload {
                fail_at: 2,
                enqueued: Arc::clone(&enqueued),
                polled: Arc::clone(&polled),
            })),
            accumulator: None,
            digests: DigestAccumulator::from_options(&PutConditionalOptions::default())
                .expect("digests"),
            total_bytes: 0,
            flushed_part_sizes: Vec::new(),
            content_type: None,
            attributes: HashMap::new(),
            local_metadata: None,
            condition: None,
            had_error: false,
        };

        let total_parts = 24;
        let parts: Vec<Bytes> = (0..total_parts)
            .map(|_| Bytes::from_static(b"part"))
            .collect();
        let err = session
            .upload_parts_bounded(parts)
            .await
            .expect_err("part 2 must fail");
        assert!(err.to_string().contains("part 2 failed"));
        assert!(session.had_error);
        assert_eq!(session.part_sizes_flushed(), &[4, 4]);
        let max_started = 2 + MULTIPART_UPLOAD_CONCURRENCY;
        assert!(
            enqueued.load(Ordering::SeqCst) <= max_started,
            "enqueued {} parts, expected <= {max_started}",
            enqueued.load(Ordering::SeqCst)
        );
        assert!(
            polled.load(Ordering::SeqCst) <= max_started,
            "polled {} parts, expected <= {max_started}",
            polled.load(Ordering::SeqCst)
        );
    }
}
