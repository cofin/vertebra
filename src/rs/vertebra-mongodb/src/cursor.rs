//! Async MongoDB cursor handle over raw BSON cursors with streaming Arrow SHM export.

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;
use std::time::Duration;

use bson::{Document, RawDocument, RawDocumentBuf};
use mongodb::Cursor;
use tokio::sync::Mutex;

use crate::arrow_export::{DEFAULT_ARROW_BATCH_ROWS, ShmArrowBatchPart, StreamingArrowExporter};
use crate::arrow_schema::{infer_schema_specs_from_raw, parse_schema_specs};
use crate::error::MongoError;

const DEFAULT_CURSOR_BATCH_DOCS: usize = 1_024;

/// Enforce an optional `socket_timeout_ms` deadline on an async MongoDB operation.
///
/// Polls `fut` once immediately so already-buffered cursor documents complete without
/// registering a Tokio timer-wheel entry; only pending network/RPC waits (`getMore`,
/// command round-trips) arm `tokio::time::timeout`.
pub(crate) async fn run_with_socket_timeout<T, F>(
    socket_timeout_ms: Option<u64>,
    fut: F,
) -> Result<T, MongoError>
where
    F: Future<Output = Result<T, MongoError>>,
{
    let Some(ms) = socket_timeout_ms else {
        return fut.await;
    };
    let mut fut = std::pin::pin!(fut);
    if let Some(result) = std::future::poll_fn(|cx| match fut.as_mut().poll(cx) {
        Poll::Ready(val) => Poll::Ready(Some(val)),
        Poll::Pending => Poll::Ready(None),
    })
    .await
    {
        return result;
    }
    tokio::time::timeout(Duration::from_millis(ms), fut)
        .await
        .map_err(|_| MongoError::Operational {
            message: format!("MongoDB operation timed out after {ms} ms"),
            vendor_code: None,
            is_transient: true,
        })?
}

/// Shared async cursor handle wrapping `mongodb::Cursor<bson::RawDocumentBuf>`.
///
/// Serves both typed and raw PyO3 cursor wrappers and supports streaming projected fields
/// directly into `VTBARROW` shared memory without intermediate full-document decoding.
#[derive(Debug)]
pub struct MongoCursorHandle {
    cursor: Mutex<Option<Cursor<RawDocumentBuf>>>,
    closed: AtomicBool,
    projection: Option<Document>,
    socket_timeout_ms: Option<u64>,
}

impl MongoCursorHandle {
    /// Wrap an open [`mongodb::Cursor<RawDocumentBuf>`] with an optional query projection and
    /// optional per-operation socket timeout in milliseconds.
    pub(crate) fn from_cursor(
        cursor: Cursor<RawDocumentBuf>,
        projection: Option<Document>,
        socket_timeout_ms: Option<u64>,
    ) -> Self {
        Self {
            cursor: Mutex::new(Some(cursor)),
            closed: AtomicBool::new(false),
            projection,
            socket_timeout_ms,
        }
    }

    /// Construct an already-closed handle with no underlying server cursor (used by unit tests).
    #[cfg(test)]
    pub(crate) fn new_closed(projection: Option<Document>) -> Self {
        Self::new_closed_with_timeout(projection, None)
    }

    /// Construct an already-closed handle with an explicit `socket_timeout_ms` (used by unit tests).
    #[cfg(test)]
    pub(crate) fn new_closed_with_timeout(
        projection: Option<Document>,
        socket_timeout_ms: Option<u64>,
    ) -> Self {
        Self {
            cursor: Mutex::new(None),
            closed: AtomicBool::new(true),
            projection,
            socket_timeout_ms,
        }
    }

    /// Return `true` when [`Self::close`] has been invoked.
    #[inline]
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Return the optional projection document associated with this cursor.
    #[inline]
    pub fn projection(&self) -> Option<&Document> {
        self.projection.as_ref()
    }

    /// Return the optional per-operation socket timeout in milliseconds.
    #[inline]
    pub fn socket_timeout_ms(&self) -> Option<u64> {
        self.socket_timeout_ms
    }

    #[inline]
    fn check_open(&self) -> Result<(), MongoError> {
        if self.is_closed() {
            return Err(MongoError::interface("MongoDB cursor is closed"));
        }
        Ok(())
    }

    async fn advance_cursor(
        &self,
        cursor: &mut Cursor<RawDocumentBuf>,
    ) -> Result<bool, MongoError> {
        run_with_socket_timeout(self.socket_timeout_ms, async {
            cursor.advance().await.map_err(MongoError::from)
        })
        .await
    }

    async fn next_mapped<T>(
        &self,
        map: impl FnOnce(&RawDocument) -> Result<T, MongoError>,
    ) -> Result<Option<T>, MongoError> {
        self.check_open()?;
        let mut guard = self.cursor.lock().await;
        self.check_open()?;

        let Some(cursor) = guard.as_mut() else {
            return Ok(None);
        };
        if self.advance_cursor(cursor).await? {
            Ok(Some(map(cursor.current())?))
        } else {
            *guard = None;
            Ok(None)
        }
    }

    async fn next_batch_mapped<T>(
        &self,
        max_docs: Option<usize>,
        mut map: impl FnMut(&RawDocument) -> Result<T, MongoError>,
    ) -> Result<Vec<T>, MongoError> {
        if max_docs == Some(0) {
            return Err(MongoError::config("max_docs must be greater than 0"));
        }
        self.check_open()?;
        let mut guard = self.cursor.lock().await;
        self.check_open()?;

        let Some(cursor) = guard.as_mut() else {
            return Ok(Vec::new());
        };
        let limit = max_docs.unwrap_or(DEFAULT_CURSOR_BATCH_DOCS);
        let mut batch = Vec::with_capacity(limit.min(DEFAULT_CURSOR_BATCH_DOCS));
        while batch.len() < limit {
            if self.advance_cursor(cursor).await? {
                batch.push(map(cursor.current())?);
            } else {
                *guard = None;
                break;
            }
        }
        Ok(batch)
    }

    async fn drain_mapped<T>(
        &self,
        mut map: impl FnMut(&RawDocument) -> Result<T, MongoError>,
    ) -> Result<Vec<T>, MongoError> {
        self.check_open()?;
        let mut guard = self.cursor.lock().await;
        self.check_open()?;

        let Some(cursor) = guard.as_mut() else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        while self.advance_cursor(cursor).await? {
            out.push(map(cursor.current())?);
        }
        *guard = None;
        Ok(out)
    }

    /// Advance the cursor by one document and return its raw BSON bytes without decoding.
    pub async fn next_raw_doc(&self) -> Result<Option<Vec<u8>>, MongoError> {
        self.next_mapped(|raw| Ok(raw.as_bytes().to_vec())).await
    }

    /// Advance up to `max_docs` (defaulting to `1_024`) raw BSON documents without decoding.
    pub async fn next_raw_batch(
        &self,
        max_docs: Option<usize>,
    ) -> Result<Vec<Vec<u8>>, MongoError> {
        self.next_batch_mapped(max_docs, |raw| Ok(raw.as_bytes().to_vec()))
            .await
    }

    /// Advance the cursor by one document and decode it into an owned [`bson::Document`].
    pub async fn next_doc(&self) -> Result<Option<Document>, MongoError> {
        self.next_mapped(|raw| Document::try_from(raw).map_err(MongoError::from))
            .await
    }

    /// Advance up to `max_docs` (defaulting to `1_024`) decoded [`bson::Document`] items.
    pub async fn next_batch(&self, max_docs: Option<usize>) -> Result<Vec<Document>, MongoError> {
        self.next_batch_mapped(max_docs, |raw| {
            Document::try_from(raw).map_err(MongoError::from)
        })
        .await
    }

    /// Drain every remaining document from the cursor as raw BSON byte vectors.
    pub async fn drain_all_raw(&self) -> Result<Vec<Vec<u8>>, MongoError> {
        self.drain_mapped(|raw| Ok(raw.as_bytes().to_vec())).await
    }

    /// Drain every remaining document from the cursor as decoded [`bson::Document`] values.
    pub async fn drain_all_docs(&self) -> Result<Vec<Document>, MongoError> {
        self.drain_mapped(|raw| Document::try_from(raw).map_err(MongoError::from))
            .await
    }

    /// Stream remaining raw BSON documents directly into an unregistered `VTBARROW` Arrow IPC
    /// shared-memory region via [`StreamingArrowExporter`].
    ///
    /// When `schema` is `Some`, documents stream directly without buffering. When `schema` is
    /// `None`, at most one [`DEFAULT_ARROW_BATCH_ROWS`] window of raw BSON buffers is collected to
    /// infer the schema via [`infer_schema_specs_from_raw`], flushed, and all subsequent documents
    /// stream directly.
    pub async fn to_shm_arrow(
        &self,
        schema: Option<&[(String, String)]>,
    ) -> Result<ShmArrowBatchPart, MongoError> {
        self.check_open()?;
        let explicit_specs = match schema {
            Some(raw_specs) => Some(parse_schema_specs(raw_specs)?),
            None => None,
        };

        let mut guard = self.cursor.lock().await;
        self.check_open()?;

        if let Some(specs) = explicit_specs {
            let mut exporter = StreamingArrowExporter::new(specs)?;
            if let Some(cursor) = guard.as_mut() {
                while self.advance_cursor(cursor).await? {
                    exporter.push_raw_document(cursor.current())?;
                }
                *guard = None;
            }
            return exporter.finish();
        }

        let mut first_batch: Vec<RawDocumentBuf> = Vec::new();
        let mut has_more = false;
        if let Some(cursor) = guard.as_mut() {
            while first_batch.len() < DEFAULT_ARROW_BATCH_ROWS {
                if self.advance_cursor(cursor).await? {
                    first_batch.push(cursor.current().to_owned());
                } else {
                    *guard = None;
                    break;
                }
            }
            has_more = guard.is_some();
        }

        let specs = infer_schema_specs_from_raw(&first_batch, self.projection.as_ref())?;
        let mut exporter = StreamingArrowExporter::new(specs)?;
        for raw_doc in &first_batch {
            exporter.push_raw_document(raw_doc.as_ref())?;
        }
        drop(first_batch);

        if has_more && let Some(cursor) = guard.as_mut() {
            while self.advance_cursor(cursor).await? {
                exporter.push_raw_document(cursor.current())?;
            }
            *guard = None;
        }

        exporter.finish()
    }

    /// Idempotently close this cursor handle and drop the underlying driver cursor so `killCursors`
    /// is issued in the background.
    pub async fn close(&self) {
        self.closed.store(true, Ordering::Release);
        let mut guard = self.cursor.lock().await;
        let _ = guard.take();
    }
}

#[cfg(test)]
mod tests {
    use bson::doc;

    use super::*;

    #[test]
    fn test_new_closed_handle_reports_closed() {
        let handle = MongoCursorHandle::new_closed(None);
        assert!(handle.is_closed());
    }

    #[tokio::test]
    async fn test_closed_handle_reads_return_interface_error() {
        let handle = MongoCursorHandle::new_closed(None);

        assert!(matches!(
            handle.next_doc().await,
            Err(MongoError::Interface { .. })
        ));
        assert!(matches!(
            handle.next_raw_doc().await,
            Err(MongoError::Interface { .. })
        ));
        assert!(matches!(
            handle.next_batch(None).await,
            Err(MongoError::Interface { .. })
        ));
        assert!(matches!(
            handle.next_raw_batch(Some(10)).await,
            Err(MongoError::Interface { .. })
        ));
        assert!(matches!(
            handle.drain_all_raw().await,
            Err(MongoError::Interface { .. })
        ));
        assert!(matches!(
            handle.drain_all_docs().await,
            Err(MongoError::Interface { .. })
        ));
        assert!(matches!(
            handle.to_shm_arrow(None).await,
            Err(MongoError::Interface { .. })
        ));

        handle.close().await;
        handle.close().await;
        assert!(handle.is_closed());
    }

    #[tokio::test]
    async fn test_zero_max_docs_rejected() {
        let handle = MongoCursorHandle::new_closed(None);
        assert!(matches!(
            handle.next_batch(Some(0)).await,
            Err(MongoError::ImproperConfiguration { .. })
        ));
        assert!(matches!(
            handle.next_raw_batch(Some(0)).await,
            Err(MongoError::ImproperConfiguration { .. })
        ));
    }

    #[test]
    fn test_projection_kept_on_handle() {
        let proj = doc! { "a": 1 };
        let handle = MongoCursorHandle::new_closed(Some(proj.clone()));
        assert_eq!(handle.projection(), Some(&proj));
    }

    #[test]
    fn test_socket_timeout_ms_stored_on_handle() {
        assert_eq!(
            MongoCursorHandle::new_closed(None).socket_timeout_ms(),
            None
        );
        let handle = MongoCursorHandle::new_closed_with_timeout(None, Some(250));
        assert_eq!(handle.socket_timeout_ms(), Some(250));
    }

    #[tokio::test]
    async fn test_run_with_socket_timeout_bounds_stalled_future() {
        let started = std::time::Instant::now();
        let err =
            run_with_socket_timeout(Some(30), std::future::pending::<Result<(), MongoError>>())
                .await
                .expect_err("stalled future must time out under socket_timeout_ms");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "socket_timeout_ms should abort stalled future promptly, took {:?}",
            started.elapsed()
        );
        assert!(matches!(
            err,
            MongoError::Operational {
                is_transient: true,
                ..
            }
        ));
        assert!(err.to_string().contains("30 ms"));
    }

    #[tokio::test]
    async fn test_run_with_socket_timeout_passes_through_completed_and_unbounded() {
        let ok_timed = run_with_socket_timeout(Some(1_000), async { Ok::<_, MongoError>(42) })
            .await
            .expect("fast future must succeed");
        assert_eq!(ok_timed, 42);

        let err_timed = run_with_socket_timeout(Some(1_000), async {
            Err::<(), _>(MongoError::data("bad bson"))
        })
        .await
        .expect_err("inner error must pass through");
        assert!(matches!(err_timed, MongoError::Data { .. }));

        let ok_unbounded = run_with_socket_timeout(None, async { Ok::<_, MongoError>(7) })
            .await
            .expect("unbounded future must succeed");
        assert_eq!(ok_unbounded, 7);
    }

    #[test]
    fn test_buffered_ready_futures_bypass_timer_registration() {
        // A runtime without `enable_time()` panics immediately if `tokio::time::timeout` is called,
        // proving immediately-ready futures never touch the Tokio timer driver.
        let rt_no_time = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("build runtime without time driver");
        rt_no_time.block_on(async {
            for i in 0..2_048usize {
                let val = run_with_socket_timeout(Some(0), std::future::ready(Ok(i)))
                    .await
                    .expect("immediately-ready buffered doc must bypass timeout timer");
                assert_eq!(val, i);
            }
        });

        let pending_panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            rt_no_time.block_on(run_with_socket_timeout(
                Some(10),
                std::future::pending::<Result<usize, MongoError>>(),
            ))
        }))
        .is_err();
        assert!(
            pending_panicked,
            "pending future must reach tokio::time::timeout and require the time driver"
        );

        let rt_timed = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .expect("build paused runtime");
        let err = rt_timed
            .block_on(run_with_socket_timeout(Some(10), async {
                tokio::time::sleep(Duration::from_secs(5)).await;
                Ok::<usize, MongoError>(0)
            }))
            .expect_err("pending RPC batch fetch must time out under socket_timeout_ms");
        assert!(matches!(
            err,
            MongoError::Operational {
                is_transient: true,
                ..
            }
        ));
    }
}
