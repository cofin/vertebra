use super::index::mtime_secs;
use crate::body::{ResponseBody, stream_body};
use http::{HeaderMap, Response, StatusCode};
use http_body_util::Full;
use hyper::body::{Bytes, Frame};
use std::convert::Infallible;
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::sync::mpsc::error::TrySendError;

/// Body of a static asset response before it is bound to a transport body.
pub(crate) enum AssetBody {
    Empty,
    Bytes(Bytes),
    File {
        file: std::fs::File,
        start: u64,
        len: u64,
    },
}

pub(crate) struct StaticAssetResponse {
    pub response: Response<AssetBody>,
    pub mime: &'static str,
}

impl StaticAssetResponse {
    pub(super) fn new(
        status: StatusCode,
        headers: HeaderMap,
        body: AssetBody,
        mime: &'static str,
    ) -> Self {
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
            AssetBody::File { file, start, len } => {
                let mut file = tokio::fs::File::from_std(file);
                if start > 0 {
                    file.seek(SeekFrom::Start(start)).await.ok()?;
                }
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
pub(super) const STREAM_STALL_WAIT: Duration = Duration::from_millis(2);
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

type FrameSender = tokio::sync::mpsc::Sender<Result<Frame<Bytes>, Infallible>>;

/// Stream `len` bytes of an open `file` from `start` in frames of at most [`STREAM_FRAME_BYTES`].
///
/// A blocking thread reads one frame per queue slot and keeps reading while the connection
/// drains the queue, so a fast client needs few blocking hops. When the queue stays full for
/// [`STREAM_STALL_WAIT`], the thread returns and the stream task waits for space on the runtime,
/// so a slow client holds no blocking thread. At most [`STREAM_READ_CONCURRENCY`] streams read
/// at once and each queues at most [`STREAM_QUEUE_FRAMES`] frames, which bounds the memory a
/// burst of downloads holds. A read error or a file that shrinks ends the stream early, so the
/// connection closes short of `Content-Length`. The task exits when the client stops reading.
pub(crate) fn stream_file(file: std::fs::File, start: u64, len: u64) -> ResponseBody {
    let (tx, rx) = tokio::sync::mpsc::channel(STREAM_QUEUE_FRAMES);
    tokio::spawn(async move {
        let mut stream = FileStream {
            cursor: FileCursor {
                file,
                offset: start,
                seeked: start == 0,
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
    file: std::fs::File,
    offset: u64,
    seeked: bool,
    remaining: u64,
}

impl FileCursor {
    /// Read the next frame from the open file. An empty frame means end of file.
    fn read_frame(&mut self) -> std::io::Result<Bytes> {
        if !self.seeked {
            self.file.seek(SeekFrom::Start(self.offset))?;
            self.seeked = true;
        }
        let recycled = FRAME_POOL
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop();
        let mut buf = recycled.unwrap_or_else(|| Vec::with_capacity(STREAM_FRAME_BYTES));
        buf.clear();
        let want = self.remaining.min(STREAM_FRAME_BYTES as u64);
        let read = (&mut self.file).take(want).read_to_end(&mut buf)? as u64;
        self.offset += read;
        self.remaining -= read;
        Ok(if read == 0 {
            let mut pool = FRAME_POOL.lock().unwrap_or_else(PoisonError::into_inner);
            if pool.len() < STREAM_POOL_BUFFERS {
                pool.push(buf);
            }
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

/// Byte range selected from a `Range` header against the current file length.
#[derive(Clone, Copy)]
pub(super) enum RangePlan {
    Full,
    Partial(u64, u64),
    Unsatisfiable,
}

/// One file opened on the blocking pool: its live metadata and either its inline body
/// or the already-open file handle for streaming.
pub(super) struct OpenedFile {
    pub(super) len: u64,
    pub(super) mtime_secs: u64,
    pub(super) plan: RangePlan,
    pub(super) body: Option<Bytes>,
    pub(super) file: Option<std::fs::File>,
}

/// Read the requested bytes from an already-open file when they fit `inline_limit`,
/// or retain the open handle for streaming.
pub(super) fn read_opened_file(
    mut file: std::fs::File,
    metadata: std::fs::Metadata,
    range: Option<&str>,
    inline_limit: u64,
) -> Option<OpenedFile> {
    let len = metadata.len();
    let plan = match range {
        None => RangePlan::Full,
        Some(raw) => parse_byte_range(raw, len).map_or(RangePlan::Unsatisfiable, |(start, end)| {
            RangePlan::Partial(start, end)
        }),
    };
    let (body, file_opt) = match plan {
        RangePlan::Unsatisfiable => (None, None),
        RangePlan::Full if len <= inline_limit => {
            let mut buf = Vec::with_capacity(usize::try_from(len).ok()?);
            file.read_to_end(&mut buf).ok()?;
            (Some(Bytes::from(buf)), None)
        }
        RangePlan::Partial(start, end) if end - start < inline_limit => {
            file.seek(SeekFrom::Start(start)).ok()?;
            let mut buf = vec![0u8; usize::try_from(end - start + 1).ok()?];
            file.read_exact(&mut buf).ok()?;
            (Some(Bytes::from(buf)), None)
        }
        _ => (None, Some(file)),
    };
    Some(OpenedFile {
        len,
        mtime_secs: mtime_secs(&metadata),
        plan,
        body,
        file: file_opt,
    })
}

/// Open `path`, read its metadata, and read the requested bytes when they fit `inline_limit`.
pub(super) fn open_and_read(
    path: &Path,
    range: Option<&str>,
    inline_limit: u64,
) -> Option<OpenedFile> {
    let file = std::fs::File::open(path).ok()?;
    let metadata = file.metadata().ok()?;
    if !metadata.is_file() {
        return None;
    }
    read_opened_file(file, metadata, range, inline_limit)
}

pub(super) fn parse_byte_range(header_val: &str, total_len: u64) -> Option<(u64, u64)> {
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
