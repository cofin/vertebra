//! Single-session [`SybaseClient`] wrapping [`SybaseSession`], prepared statement caching,
//! streaming Arrow export, transaction control, cancellation, and connection-scoped leases.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
use tokio::sync::Mutex as AsyncMutex;
use vertebra_db::arrow_shm::ArrowIpcDelivery;
use vertebra_db::sync_util::lock_state;
#[cfg(feature = "pyo3")]
use vertebra_db::{LeaseGuard, LeaseSlot};

use crate::arrow_export::SybaseArrowStreamExporter;
use crate::codecs::{SybaseCellValue, SybaseColumnMeta, SybaseQueryResult};
use crate::config::{SybaseClientConfig, SybaseIsolationLevel, validate_database_name};
use crate::errors::{SybaseError, is_untyped_dynamic_param_error};
use crate::exec::SybaseStreamSummary;
use crate::params::{SybaseParam, requires_language_params};
use crate::session::SybaseSession;
use crate::stmt_cache::PreparedStmtCache;
use crate::transport::{SybaseCancelHandle, SybaseCancelState};

const DEFAULT_SELECT_TO_ARROW_BATCH_SIZE: usize = 4096;

/// Lock-free snapshot of per-client prepared statement cache telemetry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PreparedStmtCacheStats {
    pub capacity: usize,
    pub size: usize,
    pub hits: u64,
    pub misses: u64,
    pub inserts: u64,
    pub evictions: u64,
}

#[derive(Debug)]
struct CacheTelemetry {
    capacity: usize,
    size: AtomicUsize,
    hits: AtomicU64,
    misses: AtomicU64,
    inserts: AtomicU64,
    evictions: AtomicU64,
}

impl CacheTelemetry {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            size: AtomicUsize::new(0),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            inserts: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
        }
    }

    fn sync_from(&self, cache: &PreparedStmtCache) {
        self.size.store(cache.len(), Ordering::Relaxed);
        self.hits.store(cache.hits(), Ordering::Relaxed);
        self.misses.store(cache.misses(), Ordering::Relaxed);
        self.inserts.store(cache.inserts(), Ordering::Relaxed);
        self.evictions.store(cache.evictions(), Ordering::Relaxed);
    }

    fn snapshot(&self) -> Option<PreparedStmtCacheStats> {
        if self.capacity == 0 {
            return None;
        }
        Some(PreparedStmtCacheStats {
            capacity: self.capacity,
            size: self.size.load(Ordering::Relaxed),
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            inserts: self.inserts.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
        })
    }
}

/// Single-session native Sybase ASE client shared by PEP 249 cursors and single-call methods.
pub struct SybaseClient {
    config: SybaseClientConfig,
    session: AsyncMutex<Option<SybaseSession>>,
    cache: AsyncMutex<PreparedStmtCache>,
    cache_stats: CacheTelemetry,
    cancel: Arc<SybaseCancelState>,
    closed: AtomicBool,
    in_transaction: AtomicBool,
    #[cfg(feature = "pyo3")]
    lease: LeaseSlot,
}

impl SybaseClient {
    /// Validate `config` and construct an unconnected [`SybaseClient`].
    pub fn new(config: SybaseClientConfig) -> Result<Self, SybaseError> {
        config.validate()?;
        let cap = config.statement_cache_capacity;
        Ok(Self {
            config,
            session: AsyncMutex::new(None),
            cache: AsyncMutex::new(PreparedStmtCache::new(cap)),
            cache_stats: CacheTelemetry::new(cap),
            cancel: Arc::new(SybaseCancelState::new()),
            closed: AtomicBool::new(false),
            in_transaction: AtomicBool::new(false),
            #[cfg(feature = "pyo3")]
            lease: LeaseSlot::new(),
        })
    }

    /// Access the validated [`SybaseClientConfig`].
    #[must_use]
    pub const fn config(&self) -> &SybaseClientConfig {
        &self.config
    }

    /// Return `true` when this client has been closed.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Return `true` when an explicit transaction is currently open.
    #[must_use]
    pub fn in_transaction(&self) -> bool {
        self.in_transaction.load(Ordering::Acquire)
    }

    /// Trigger out-of-band `ATTENTION` cancellation on the active query without blocking.
    pub fn cancel(&self) {
        self.cancel.trigger();
    }

    /// Return a cloneable [`SybaseCancelHandle`] targeting this client's session.
    #[must_use]
    pub fn cancel_handle(&self) -> SybaseCancelHandle {
        SybaseCancelHandle::new(Arc::clone(&self.cancel))
    }

    /// Attach a connection-scoped broker lease guard (replacing and releasing any prior guard).
    #[cfg(feature = "pyo3")]
    pub fn attach_lease(&self, py: Python<'_>, guard: LeaseGuard) {
        self.lease.attach(py, guard);
    }

    /// Release any attached broker lease guard idempotently.
    #[cfg(feature = "pyo3")]
    pub fn release_lease(&self, py: Python<'_>) {
        self.lease.release(py);
    }

    /// Return `true` when a broker lease guard is currently attached.
    #[cfg(feature = "pyo3")]
    #[must_use]
    pub fn is_lease_held(&self) -> bool {
        self.lease.is_held()
    }

    /// Return a validated copy of this client's configuration targeting `database`.
    pub fn for_database_config(&self, database: &str) -> Result<SybaseClientConfig, SybaseError> {
        self.config.with_database(database)
    }

    /// Return prepared statement cache telemetry counters (`None` when capacity is `0`).
    #[must_use]
    pub fn statement_cache_stats(&self) -> Option<PreparedStmtCacheStats> {
        self.cache_stats.snapshot()
    }

    fn ensure_open(&self) -> Result<(), SybaseError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(SybaseError::config("Sybase client is closed"));
        }
        Ok(())
    }

    async fn clear_cache(&self) -> Vec<String> {
        let mut cache = self.cache.lock().await;
        let ids = cache.clear();
        self.cache_stats.sync_from(&cache);
        ids
    }

    async fn ensure_session_locked<'a>(
        &self,
        slot: &'a mut Option<SybaseSession>,
    ) -> Result<&'a mut SybaseSession, SybaseError> {
        self.ensure_open()?;
        let needs_reconnect = match slot.as_ref() {
            None => true,
            Some(sess) if sess.is_broken() => {
                if self.in_transaction.load(Ordering::Acquire) {
                    return Err(SybaseError::connection_failure(
                        "Sybase session broke during an active transaction",
                    ));
                }
                true
            }
            Some(_) => false,
        };

        if needs_reconnect {
            *slot = None;
            let _ = self.clear_cache().await;
            let fresh = SybaseSession::connect(&self.config, Arc::clone(&self.cancel)).await?;
            self.in_transaction
                .store(fresh.in_transaction(), Ordering::Release);
            *slot = Some(fresh);
        }

        Ok(slot.as_mut().expect("session populated"))
    }

    async fn sync_and_cleanup_session(&self, slot: &mut Option<SybaseSession>) {
        let (in_xact, broken) = match slot.as_ref() {
            Some(sess) => (sess.in_transaction(), sess.is_broken()),
            None => (false, false),
        };
        self.in_transaction.store(in_xact, Ordering::Release);
        if broken && !in_xact {
            *slot = None;
            let _ = self.clear_cache().await;
        }
    }

    /// Resolve a cached dynamic statement id or prepare `sql` on `sess`, deallocating any evicted id.
    ///
    /// Returns `(stmt_id, dealloc_after_exec)`.
    async fn resolve_or_prepare_dynamic(
        &self,
        sess: &mut SybaseSession,
        sql: &str,
    ) -> Result<(String, bool), SybaseError> {
        let lookup_hit = {
            let mut cache = self.cache.lock().await;
            let hit = cache.lookup(sql).map(str::to_string);
            self.cache_stats.sync_from(&cache);
            hit
        };
        if let Some(existing_id) = lookup_hit {
            return Ok((existing_id, false));
        }

        let (new_id, evicted, zero_cap) = {
            let mut cache = self.cache.lock().await;
            let zero_cap = cache.capacity() == 0;
            let (id, ev) = cache.insert(sql);
            self.cache_stats.sync_from(&cache);
            (id, ev, zero_cap)
        };

        if let Some(ev_id) = evicted
            && let Err(err) = sess.dealloc_dynamic(&ev_id).await
        {
            // Keep session error propagation accurate; remove the un-prepared new_id if cached.
            if !zero_cap {
                let mut cache = self.cache.lock().await;
                let _ = cache.remove(sql);
                self.cache_stats.sync_from(&cache);
            }
            return Err(err);
        }

        if let Err(err) = sess.prepare_dynamic(&new_id, sql).await {
            if !zero_cap {
                let mut cache = self.cache.lock().await;
                let _ = cache.remove(sql);
                self.cache_stats.sync_from(&cache);
            }
            return Err(err);
        }

        Ok((new_id, zero_cap))
    }

    /// Open a live Sybase session when none exists or the prior session is broken.
    pub async fn connect(&self) -> Result<(), SybaseError> {
        self.ensure_open()?;
        let mut slot = self.session.lock().await;
        let _ = self.ensure_session_locked(&mut slot).await?;
        Ok(())
    }

    /// Verify connectivity with a lightweight `SELECT 1` round trip.
    pub async fn ping(&self) -> Result<bool, SybaseError> {
        let _ = self.execute_statement("SELECT 1", &[]).await?;
        Ok(true)
    }

    /// Close the client, deallocate cached dynamic statements on a healthy session, and drop the
    /// session.
    ///
    /// Attached Python close paths call [`Self::release_lease`] after this future finishes, and
    /// `LeaseGuard::drop` uses `Python::try_attach` as a fallback so async close never re-attaches
    /// to Python from a Tokio worker thread.
    pub async fn close(&self) -> Result<(), SybaseError> {
        self.closed.store(true, Ordering::Release);
        self.in_transaction.store(false, Ordering::Release);

        let maybe_session = {
            let mut slot = self.session.lock().await;
            slot.take()
        };
        let cached_ids = self.clear_cache().await;

        if let Some(mut sess) = maybe_session
            && !sess.is_broken()
        {
            for id in cached_ids {
                if sess.dealloc_dynamic(&id).await.is_err() {
                    break;
                }
            }
        }

        Ok(())
    }

    /// Shared statement runner used by both PEP 249 cursors and single-call client methods.
    pub async fn execute_statement(
        &self,
        sql: &str,
        params: &[SybaseParam],
    ) -> Result<SybaseQueryResult, SybaseError> {
        self.ensure_open()?;
        let mut slot = self.session.lock().await;
        let sess = self.ensure_session_locked(&mut slot).await?;

        let result = if params.is_empty() {
            sess.execute_language(sql).await
        } else if requires_language_params(sql) {
            sess.execute_language_params(sql, params).await
        } else {
            match self.resolve_or_prepare_dynamic(sess, sql).await {
                Ok((stmt_id, dealloc_after)) => {
                    let exec_res = sess.execute_dynamic(&stmt_id, params).await;
                    if dealloc_after && !sess.is_broken() {
                        let _ = sess.dealloc_dynamic(&stmt_id).await;
                    }
                    exec_res
                }
                Err(err) if is_untyped_dynamic_param_error(&err) && !sess.is_broken() => {
                    sess.execute_language_params(sql, params).await
                }
                Err(err) => Err(err),
            }
        };

        self.sync_and_cleanup_session(&mut slot).await;
        result
    }

    async fn execute_streaming_on_session<FS, FR>(
        &self,
        sess: &mut SybaseSession,
        sql: &str,
        params: &[SybaseParam],
        mut on_schema: FS,
        mut on_row: FR,
    ) -> Result<SybaseStreamSummary, SybaseError>
    where
        FS: FnMut(&[SybaseColumnMeta]) -> Result<(), SybaseError>,
        FR: FnMut(Vec<SybaseCellValue>) -> Result<(), SybaseError>,
    {
        if params.is_empty() {
            sess.execute_language_streaming(sql, on_schema, on_row)
                .await
        } else if requires_language_params(sql) {
            sess.execute_language_params_streaming(sql, params, on_schema, on_row)
                .await
        } else {
            match self.resolve_or_prepare_dynamic(sess, sql).await {
                Ok((stmt_id, dealloc_after)) => {
                    let exec_res = sess
                        .execute_dynamic_streaming(&stmt_id, params, &mut on_schema, &mut on_row)
                        .await;
                    if dealloc_after && !sess.is_broken() {
                        let _ = sess.dealloc_dynamic(&stmt_id).await;
                    }
                    exec_res
                }
                Err(err) if is_untyped_dynamic_param_error(&err) && !sess.is_broken() => {
                    sess.execute_language_params_streaming(sql, params, on_schema, on_row)
                        .await
                }
                Err(err) => Err(err),
            }
        }
    }

    async fn execute_many_language_params(
        sess: &mut SybaseSession,
        sql: &str,
        param_sets: &[Vec<SybaseParam>],
        total: &mut i64,
    ) -> Result<(), SybaseError> {
        for params in param_sets {
            let res = if params.is_empty() {
                sess.execute_language(sql).await?
            } else {
                sess.execute_language_params(sql, params).await?
            };
            if res.rows_affected > 0 {
                *total = total.saturating_add(res.rows_affected);
            }
        }
        Ok(())
    }

    /// Execute a parameterized dynamic statement and stream rows directly into callbacks without
    /// buffering a full [`SybaseQueryResult`].
    pub async fn execute_dynamic_streaming<FS, FR>(
        &self,
        sql: &str,
        params: &[SybaseParam],
        on_schema: FS,
        on_row: FR,
    ) -> Result<SybaseStreamSummary, SybaseError>
    where
        FS: FnMut(&[SybaseColumnMeta]) -> Result<(), SybaseError>,
        FR: FnMut(Vec<SybaseCellValue>) -> Result<(), SybaseError>,
    {
        self.ensure_open()?;
        let mut slot = self.session.lock().await;
        let sess = self.ensure_session_locked(&mut slot).await?;

        let result = self
            .execute_streaming_on_session(sess, sql, params, on_schema, on_row)
            .await;

        self.sync_and_cleanup_session(&mut slot).await;
        result
    }

    /// Prepare `sql` once and execute it across every parameter set, returning total affected rows.
    pub async fn execute_many(
        &self,
        sql: &str,
        param_sets: &[Vec<SybaseParam>],
    ) -> Result<i64, SybaseError> {
        self.ensure_open()?;
        if param_sets.is_empty() {
            return Ok(0);
        }

        let mut slot = self.session.lock().await;
        let sess = self.ensure_session_locked(&mut slot).await?;

        let mut total: i64 = 0;
        let result: Result<i64, SybaseError> = if param_sets[0].is_empty() {
            let mut outcome = Ok(());
            for _ in param_sets {
                match sess.execute_language(sql).await {
                    Ok(res) => {
                        if res.rows_affected > 0 {
                            total = total.saturating_add(res.rows_affected);
                        }
                    }
                    Err(err) => {
                        outcome = Err(err);
                        break;
                    }
                }
            }
            outcome.map(|()| total)
        } else if requires_language_params(sql) {
            Self::execute_many_language_params(sess, sql, param_sets, &mut total)
                .await
                .map(|()| total)
        } else {
            match self.resolve_or_prepare_dynamic(sess, sql).await {
                Ok((stmt_id, mut dealloc_after)) => {
                    let mut outcome = Ok(());
                    for (idx, params) in param_sets.iter().enumerate() {
                        match sess.execute_dynamic(&stmt_id, params).await {
                            Ok(res) => {
                                if res.rows_affected > 0 {
                                    total = total.saturating_add(res.rows_affected);
                                }
                            }
                            Err(err)
                                if idx == 0
                                    && is_untyped_dynamic_param_error(&err)
                                    && !sess.is_broken() =>
                            {
                                if dealloc_after && !sess.is_broken() {
                                    let _ = sess.dealloc_dynamic(&stmt_id).await;
                                    dealloc_after = false;
                                }
                                if !sess.is_broken() {
                                    outcome = Self::execute_many_language_params(
                                        sess, sql, param_sets, &mut total,
                                    )
                                    .await;
                                } else {
                                    outcome = Err(err);
                                }
                                break;
                            }
                            Err(err) => {
                                outcome = Err(err);
                                break;
                            }
                        }
                    }
                    if dealloc_after && !sess.is_broken() {
                        let _ = sess.dealloc_dynamic(&stmt_id).await;
                    }
                    outcome.map(|()| total)
                }
                Err(err) if is_untyped_dynamic_param_error(&err) && !sess.is_broken() => {
                    Self::execute_many_language_params(sess, sql, param_sets, &mut total)
                        .await
                        .map(|()| total)
                }
                Err(err) => Err(err),
            }
        };

        self.sync_and_cleanup_session(&mut slot).await;
        result
    }

    /// Execute a query and stream decoded rows into one Arrow IPC stream, inline below
    /// `threshold_rows` rows and in a `VTBARROW` POSIX shared-memory segment otherwise.
    pub async fn select_to_arrow(
        &self,
        sql: &str,
        params: &[SybaseParam],
        threshold_rows: usize,
    ) -> Result<ArrowIpcDelivery, SybaseError> {
        self.stream_arrow_batches(
            sql,
            params,
            DEFAULT_SELECT_TO_ARROW_BATCH_SIZE,
            threshold_rows,
        )
        .await
    }

    /// Execute a query (language or parameterized dynamic) and stream rows directly into
    /// [`SybaseArrowStreamExporter`] in bounded `batch_size` RecordBatch frames.
    pub async fn stream_arrow_batches(
        &self,
        sql: &str,
        params: &[SybaseParam],
        batch_size: usize,
        threshold_rows: usize,
    ) -> Result<ArrowIpcDelivery, SybaseError> {
        if batch_size == 0 {
            return Err(SybaseError::config(
                "Sybase Arrow stream batch_size must be >= 1",
            ));
        }
        self.ensure_open()?;

        let mut slot = self.session.lock().await;
        let sess = self.ensure_session_locked(&mut slot).await?;

        let exporter: Mutex<Option<SybaseArrowStreamExporter>> = Mutex::new(None);

        let exec_res = self
            .execute_streaming_on_session(
                sess,
                sql,
                params,
                |cols| {
                    *lock_state(&exporter) = Some(SybaseArrowStreamExporter::new(
                        cols,
                        batch_size,
                        threshold_rows,
                    )?);
                    Ok(())
                },
                |row| {
                    if let Some(exp) = lock_state(&exporter).as_mut() {
                        exp.push_row(row)?;
                    }
                    Ok(())
                },
            )
            .await;

        self.sync_and_cleanup_session(&mut slot).await;
        let _summary = exec_res?;

        let finalized = lock_state(&exporter).take();
        match finalized {
            Some(exp) => exp.finish(),
            None => SybaseArrowStreamExporter::new(&[], batch_size, threshold_rows)?.finish(),
        }
    }

    /// Execute a query and emit one bounded `VTBARROW` SHM chunk per `batch_size` rows.
    pub async fn stream_arrow_batch_parts(
        &self,
        sql: &str,
        params: &[SybaseParam],
        batch_size: usize,
    ) -> Result<Vec<ArrowIpcDelivery>, SybaseError> {
        if batch_size == 0 {
            return Err(SybaseError::config(
                "Sybase Arrow stream batch_size must be >= 1",
            ));
        }
        self.ensure_open()?;

        let mut slot = self.session.lock().await;
        let sess = self.ensure_session_locked(&mut slot).await?;

        struct ChunkedState {
            cols: Vec<crate::codecs::SybaseColumnMeta>,
            current: Option<SybaseArrowStreamExporter>,
            current_rows: usize,
            finished: Vec<ArrowIpcDelivery>,
        }

        let state = Mutex::new(ChunkedState {
            cols: Vec::new(),
            current: None,
            current_rows: 0,
            finished: Vec::new(),
        });

        let exec_res = self
            .execute_streaming_on_session(
                sess,
                sql,
                params,
                |cols| {
                    let mut st = lock_state(&state);
                    st.cols = cols.to_vec();
                    st.current = Some(SybaseArrowStreamExporter::new(cols, batch_size, 0)?);
                    st.current_rows = 0;
                    Ok(())
                },
                |row| {
                    let mut st = lock_state(&state);
                    if st.current.is_none() {
                        st.current = Some(SybaseArrowStreamExporter::new(&st.cols, batch_size, 0)?);
                        st.current_rows = 0;
                    }
                    if let Some(exp) = st.current.as_mut() {
                        exp.push_row(row)?;
                        st.current_rows += 1;
                    }
                    if st.current_rows >= batch_size
                        && let Some(exp) = st.current.take()
                    {
                        let part = exp.finish()?;
                        st.finished.push(part);
                        st.current_rows = 0;
                    }
                    Ok(())
                },
            )
            .await;

        self.sync_and_cleanup_session(&mut slot).await;
        let _summary = exec_res?;

        let mut st = lock_state(&state);
        if let Some(exp) = st.current.take()
            && (st.current_rows > 0 || st.finished.is_empty())
        {
            st.finished.push(exp.finish()?);
        }
        if st.finished.is_empty() {
            let empty_part = SybaseArrowStreamExporter::new(&st.cols, batch_size, 0)?.finish()?;
            st.finished.push(empty_part);
        }
        Ok(std::mem::take(&mut st.finished))
    }

    /// Switch active database catalog (`USE [<database>]`) and clear the prepared statement cache.
    pub async fn use_database(&self, database: &str) -> Result<(), SybaseError> {
        self.ensure_open()?;
        validate_database_name(database)?;

        let mut slot = self.session.lock().await;
        let sess = self.ensure_session_locked(&mut slot).await?;
        let res = sess.use_database(database).await;
        self.sync_and_cleanup_session(&mut slot).await;
        res?;

        let _ = self.clear_cache().await;
        Ok(())
    }

    /// Begin an explicit transaction, optionally applying a Sybase isolation level.
    pub async fn begin(&self, isolation: Option<SybaseIsolationLevel>) -> Result<(), SybaseError> {
        self.ensure_open()?;
        let mut slot = self.session.lock().await;
        let sess = self.ensure_session_locked(&mut slot).await?;
        let res = sess.begin(isolation).await;
        self.sync_and_cleanup_session(&mut slot).await;
        res
    }

    /// Commit the active explicit transaction.
    pub async fn commit(&self) -> Result<(), SybaseError> {
        self.ensure_open()?;
        let mut slot = self.session.lock().await;
        let sess = self.ensure_session_locked(&mut slot).await?;
        let res = sess.commit().await;
        self.sync_and_cleanup_session(&mut slot).await;
        res
    }

    /// Roll back the active explicit transaction.
    pub async fn rollback(&self) -> Result<(), SybaseError> {
        self.ensure_open()?;
        let mut slot = self.session.lock().await;
        let sess = self.ensure_session_locked(&mut slot).await?;
        let res = sess.rollback().await;
        self.sync_and_cleanup_session(&mut slot).await;
        res
    }

    /// Create a named transaction savepoint (`SAVE TRANSACTION <name>`).
    pub async fn savepoint(&self, name: &str) -> Result<(), SybaseError> {
        self.ensure_open()?;
        let mut slot = self.session.lock().await;
        let sess = self.ensure_session_locked(&mut slot).await?;
        let res = sess.savepoint(name).await;
        self.sync_and_cleanup_session(&mut slot).await;
        res
    }

    /// Roll back to a named transaction savepoint (`ROLLBACK TRANSACTION <name>`).
    pub async fn rollback_to_savepoint(&self, name: &str) -> Result<(), SybaseError> {
        self.ensure_open()?;
        let mut slot = self.session.lock().await;
        let sess = self.ensure_session_locked(&mut slot).await?;
        let res = sess.rollback_to_savepoint(name).await;
        self.sync_and_cleanup_session(&mut slot).await;
        res
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use arrow_array::RecordBatch;
    use tokio::net::TcpListener;
    use vertebra_db::arrow_ffi::decode_arrow_ipc_or_vtbarrow;
    use vertebra_db::sync_util::lock_state;

    use super::*;
    use crate::codecs::SybaseTypeId;
    use crate::config::SybasePasswordEncryption;
    use crate::errors::SybaseErrorKind;
    use crate::tds::login::TDS_LOG_SUCCEED;
    use crate::tds::packet::{
        DEFAULT_MAX_MESSAGE_BYTES, PacketType, TdsPacketStream, write_tds_message,
    };
    use crate::tds::requests::{
        TDS_DYN_DEALLOC, TDS_DYN_EXEC, TDS_DYN_PREPARE, TDS_TOKEN_DYNAMIC, TDS_TOKEN_LANGUAGE,
        TDS_TOKEN_PARAMFMT, TDS_TOKEN_PARAMS,
    };
    use crate::tds::rowfmt::{decode_paramfmt, decode_row};
    use crate::tds::tokens::DoneStatus;

    fn push_done(buf: &mut Vec<u8>, status: u16, count: i32) {
        buf.push(0xFD);
        buf.extend_from_slice(&status.to_le_bytes());
        buf.extend_from_slice(&0_u16.to_le_bytes());
        buf.extend_from_slice(&count.to_le_bytes());
    }

    fn push_login_ok(buf: &mut Vec<u8>) {
        let mut env_db = vec![1, 6];
        env_db.extend_from_slice(b"master");
        env_db.push(0);
        buf.push(0xE3);
        buf.extend_from_slice(&(env_db.len() as u16).to_le_bytes());
        buf.extend_from_slice(&env_db);

        let mut env_pkt = vec![4, 4];
        env_pkt.extend_from_slice(b"4096");
        env_pkt.push(3);
        env_pkt.extend_from_slice(b"512");
        buf.push(0xE3);
        buf.extend_from_slice(&(env_pkt.len() as u16).to_le_bytes());
        buf.extend_from_slice(&env_pkt);

        let mut ack = vec![TDS_LOG_SUCCEED, 5, 0, 0, 0, 3];
        ack.extend_from_slice(b"ASE");
        ack.extend_from_slice(&[16, 0, 0, 0]);
        buf.push(0xAD);
        buf.extend_from_slice(&(ack.len() as u16).to_le_bytes());
        buf.extend_from_slice(&ack);

        push_done(buf, 0, 0);
    }

    fn build_int_rows_reply(values: &[i32]) -> Vec<u8> {
        let mut reply = Vec::new();
        let mut fmt = Vec::new();
        fmt.extend_from_slice(&1_u16.to_le_bytes());
        fmt.push(1);
        fmt.push(b'v');
        fmt.push(0);
        fmt.extend_from_slice(&0_u32.to_le_bytes());
        fmt.push(SybaseTypeId::Int4 as u8);
        fmt.push(0);
        reply.push(0xEE);
        reply.extend_from_slice(&(fmt.len() as u16).to_le_bytes());
        reply.extend_from_slice(&fmt);
        for &v in values {
            reply.push(0xD1);
            reply.extend_from_slice(&v.to_le_bytes());
        }
        push_done(&mut reply, DoneStatus::COUNT, values.len() as i32);
        reply
    }

    fn push_eed(buf: &mut Vec<u8>, msgno: i32, severity: u8, sqlstate: &str, message: &str) {
        let mut body = Vec::new();
        body.extend_from_slice(&msgno.to_le_bytes());
        body.push(1);
        body.push(severity);
        body.push(sqlstate.len() as u8);
        body.extend_from_slice(sqlstate.as_bytes());
        body.push(0);
        body.extend_from_slice(&1_u16.to_le_bytes());
        body.extend_from_slice(&(message.len() as u16).to_le_bytes());
        body.extend_from_slice(message.as_bytes());
        body.push(3);
        body.extend_from_slice(b"ASE");
        body.push(0);
        body.extend_from_slice(&1_u16.to_le_bytes());

        buf.push(0xE5);
        buf.extend_from_slice(&(body.len() as u16).to_le_bytes());
        buf.extend_from_slice(&body);
    }

    async fn spawn_routing_peer(
        rows_for_exec: Vec<i32>,
        prepare_error: Option<(i32, &'static str)>,
        exec_error_once: Option<(i32, &'static str)>,
    ) -> (u16, Arc<Mutex<Vec<String>>>, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let log: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let log_task = Arc::clone(&log);

        let handle = tokio::spawn(async move {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let mut pkt = TdsPacketStream::new();
            let Ok((PacketType::Login, _, _)) = pkt
                .read_full_message(&mut sock, DEFAULT_MAX_MESSAGE_BYTES)
                .await
            else {
                return;
            };
            let mut login_reply = Vec::new();
            push_login_ok(&mut login_reply);
            if write_tds_message(&mut sock, PacketType::Reply, &login_reply, 512)
                .await
                .is_err()
            {
                return;
            }

            let mut remaining_exec_error = exec_error_once;

            while let Ok((PacketType::Normal, _, body)) = pkt
                .read_full_message(&mut sock, DEFAULT_MAX_MESSAGE_BYTES)
                .await
            {
                if body.is_empty() {
                    break;
                }
                let reply = match body[0] {
                    TDS_TOKEN_LANGUAGE => {
                        let lang_len =
                            u32::from_le_bytes([body[1], body[2], body[3], body[4]]) as usize;
                        let has_params = body[5];
                        let sql = String::from_utf8_lossy(&body[6..5 + lang_len]).into_owned();
                        if has_params == 1 {
                            let rest = &body[5 + lang_len..];
                            assert_eq!(rest[0], TDS_TOKEN_PARAMFMT);
                            let pfmt_len = u16::from_le_bytes([rest[1], rest[2]]) as usize;
                            let cols = decode_paramfmt(&rest[3..3 + pfmt_len], false)
                                .expect("decode paramfmt");
                            assert!(!cols.is_empty());
                            assert!(cols[0].name.starts_with("@p"));
                            let params_tok = &rest[3 + pfmt_len..];
                            assert_eq!(params_tok[0], TDS_TOKEN_PARAMS);
                            let mut cursor = &params_tok[1..];
                            let _ = decode_row(&mut cursor, &cols).expect("decode params");
                            assert!(cursor.is_empty());
                            lock_state(&log_task).push(format!("LANG_PARAMS:{sql}"));
                            if sql.starts_with("SELECT") {
                                build_int_rows_reply(&rows_for_exec)
                            } else {
                                let mut d = Vec::new();
                                push_done(&mut d, DoneStatus::COUNT, 1);
                                d
                            }
                        } else {
                            assert_eq!(body.len(), 5 + lang_len);
                            lock_state(&log_task).push(format!("LANG:{sql}"));
                            if sql.starts_with("SELECT") {
                                build_int_rows_reply(&[1])
                            } else {
                                let mut d = Vec::new();
                                push_done(&mut d, DoneStatus::COUNT, 0);
                                d
                            }
                        }
                    }
                    TDS_TOKEN_DYNAMIC => {
                        let op = body[3];
                        let id_len = usize::from(body[5]);
                        let id = String::from_utf8_lossy(&body[6..6 + id_len]).into_owned();
                        match op {
                            TDS_DYN_PREPARE => {
                                lock_state(&log_task).push(format!("PREPARE:{id}"));
                                let mut d = Vec::new();
                                if let Some((msgno, msg)) = prepare_error {
                                    push_eed(&mut d, msgno, 16, "42000", msg);
                                    push_done(&mut d, DoneStatus::ERROR, 0);
                                } else {
                                    push_done(&mut d, 0, 0);
                                }
                                d
                            }
                            TDS_DYN_EXEC => {
                                lock_state(&log_task).push(format!("EXEC:{id}"));
                                if let Some((msgno, msg)) = remaining_exec_error.take() {
                                    let mut d = Vec::new();
                                    push_eed(&mut d, msgno, 16, "42000", msg);
                                    push_done(&mut d, DoneStatus::ERROR, 0);
                                    d
                                } else {
                                    build_int_rows_reply(&rows_for_exec)
                                }
                            }
                            TDS_DYN_DEALLOC => {
                                lock_state(&log_task).push(format!("DEALLOC:{id}"));
                                let mut d = Vec::new();
                                push_done(&mut d, 0, 0);
                                d
                            }
                            _ => {
                                let mut d = Vec::new();
                                push_done(&mut d, 0, 0);
                                d
                            }
                        }
                    }
                    _ => {
                        let mut d = Vec::new();
                        push_done(&mut d, 0, 0);
                        d
                    }
                };
                if write_tds_message(&mut sock, PacketType::Reply, &reply, 4096)
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });

        (port, log, handle)
    }

    async fn spawn_recording_peer(
        rows_for_exec: Vec<i32>,
    ) -> (u16, Arc<Mutex<Vec<String>>>, tokio::task::JoinHandle<()>) {
        spawn_routing_peer(rows_for_exec, None, None).await
    }

    fn client_cfg(port: u16, cache_cap: usize) -> SybaseClientConfig {
        SybaseClientConfig {
            host: "127.0.0.1".to_string(),
            port,
            database: "master".to_string(),
            password_encryption: SybasePasswordEncryption::Disabled,
            statement_cache_capacity: cache_cap,
            ..SybaseClientConfig::default()
        }
    }

    #[tokio::test]
    async fn closed_client_rejects_execute_statement() {
        let client = SybaseClient::new(SybaseClientConfig::default()).expect("new");
        client.close().await.expect("close");
        let err = client.execute_statement("SELECT 1", &[]).await.unwrap_err();
        assert_eq!(err.kind, SybaseErrorKind::Interface);
    }

    #[tokio::test]
    async fn parameterless_query_uses_language_without_dynamic() {
        let (port, log, handle) = spawn_recording_peer(vec![1]).await;
        let client = SybaseClient::new(client_cfg(port, 8)).expect("new");
        let res = client.execute_statement("SELECT 1", &[]).await.expect("ok");
        assert_eq!(res.rows.len(), 1);
        client.close().await.expect("close");
        let _ = handle.await;

        let ops = lock_state(&log).clone();
        assert!(ops.iter().any(|s| s == "LANG:SELECT 1"));
        assert!(!ops.iter().any(|s| s.starts_with("PREPARE:")));
    }

    #[tokio::test]
    async fn cached_dynamic_statement_prepares_once_and_executes_twice() {
        let (port, log, handle) = spawn_recording_peer(vec![7]).await;
        let client = SybaseClient::new(client_cfg(port, 8)).expect("new");

        let _ = client
            .execute_statement("SELECT ?", &[SybaseParam::Int64(1)])
            .await
            .expect("first");
        let _ = client
            .execute_statement("SELECT ?", &[SybaseParam::Int64(2)])
            .await
            .expect("second");

        let stats = client.statement_cache_stats().expect("stats");
        assert_eq!(stats.hits, 1);
        assert_eq!(stats.inserts, 1);

        client.close().await.expect("close");
        let _ = handle.await;

        let ops: Vec<String> = lock_state(&log)
            .iter()
            .filter(|s| s.starts_with("PREPARE:") || s.starts_with("EXEC:"))
            .cloned()
            .collect();
        assert_eq!(ops, vec!["PREPARE:vtb_d1", "EXEC:vtb_d1", "EXEC:vtb_d1"]);
    }

    #[tokio::test]
    async fn eviction_sends_dealloc_before_preparing_replacement() {
        let (port, log, handle) = spawn_recording_peer(vec![1]).await;
        let client = SybaseClient::new(client_cfg(port, 1)).expect("new");

        let _ = client
            .execute_statement("SELECT ? + 1", &[SybaseParam::Int64(1)])
            .await
            .expect("first");
        let _ = client
            .execute_statement("SELECT ? + 2", &[SybaseParam::Int64(2)])
            .await
            .expect("second");
        client.close().await.expect("close");
        let _ = handle.await;

        let ops: Vec<String> = lock_state(&log)
            .iter()
            .filter(|s| {
                s.starts_with("PREPARE:") || s.starts_with("EXEC:") || s.starts_with("DEALLOC:")
            })
            .cloned()
            .collect();
        assert_eq!(
            ops,
            vec![
                "PREPARE:vtb_d1",
                "EXEC:vtb_d1",
                "DEALLOC:vtb_d1",
                "PREPARE:vtb_d2",
                "EXEC:vtb_d2",
                "DEALLOC:vtb_d2",
            ]
        );
    }

    #[tokio::test]
    async fn use_database_clears_prepared_statement_cache() {
        let (port, _log, handle) = spawn_recording_peer(vec![1]).await;
        let client = SybaseClient::new(client_cfg(port, 4)).expect("new");
        let _ = client
            .execute_statement("SELECT ?", &[SybaseParam::Int64(1)])
            .await
            .expect("first");
        assert_eq!(client.statement_cache_stats().expect("stats").size, 1);

        client
            .use_database("analytics")
            .await
            .expect("use_database");
        assert_eq!(client.statement_cache_stats().expect("stats").size, 0);

        client.close().await.expect("close");
        let _ = handle.await;
    }

    #[test]
    fn for_database_config_targets_new_database() {
        let client = SybaseClient::new(SybaseClientConfig::default()).expect("new");
        let next = client.for_database_config("analytics").expect("analytics");
        assert_eq!(next.database, "analytics");
        assert_eq!(client.config().database, "master");
    }

    #[tokio::test]
    async fn parameterized_arrow_stream_writes_multi_batch_vtbarrow_shm() {
        let (port, _log, handle) = spawn_recording_peer(vec![10, 20, 30, 40, 50]).await;
        let client = SybaseClient::new(client_cfg(port, 4)).expect("new");

        let ArrowIpcDelivery::Shm {
            shm_name,
            byte_len,
            row_count,
            region,
        } = client
            .stream_arrow_batches("SELECT ?", &[SybaseParam::Int64(1)], 2, 5)
            .await
            .expect("arrow stream")
        else {
            panic!("5 rows with threshold_rows=5 must use shared memory");
        };
        assert!(shm_name.starts_with("/vtb-sy-"));
        assert_eq!(row_count, 5);

        // SAFETY: `region` was finalized before returning and remains owned here.
        let bytes = unsafe { &region.as_slice()[..16 + byte_len] };
        let decoded = decode_arrow_ipc_or_vtbarrow(bytes).expect("decode vtbarrow");
        let batches: Vec<RecordBatch> = decoded.map(|r| r.expect("batch")).collect();
        let counts: Vec<usize> = batches.iter().map(RecordBatch::num_rows).collect();
        assert_eq!(counts, vec![2, 2, 1]);

        client.close().await.expect("close");
        let _ = handle.await;
    }

    #[tokio::test]
    async fn select_to_arrow_below_threshold_rows_stays_inline() {
        let (port, _log, handle) = spawn_recording_peer(vec![10, 20, 30, 40, 50]).await;
        let client = SybaseClient::new(client_cfg(port, 4)).expect("new");

        let ArrowIpcDelivery::Inline {
            ipc_bytes,
            row_count,
            ..
        } = client
            .select_to_arrow("SELECT ?", &[SybaseParam::Int64(1)], 6)
            .await
            .expect("inline arrow")
        else {
            panic!("5 rows with threshold_rows=6 must be delivered inline");
        };
        assert_eq!(row_count, 5);
        let decoded = decode_arrow_ipc_or_vtbarrow(&ipc_bytes).expect("decode inline IPC");
        let rows: usize = decoded.map(|r| r.expect("batch").num_rows()).sum();
        assert_eq!(rows, 5);

        client.close().await.expect("close");
        let _ = handle.await;
    }

    #[tokio::test]
    async fn execute_dynamic_streaming_empty_params_uses_plain_language() {
        let (port, log, handle) = spawn_recording_peer(vec![1]).await;
        let client = SybaseClient::new(client_cfg(port, 4)).expect("new");

        let _ = client
            .execute_dynamic_streaming("INSERT INTO items VALUES (1)", &[], |_| Ok(()), |_| Ok(()))
            .await
            .expect("empty params streaming");

        client.close().await.expect("close");
        let _ = handle.await;

        let ops = lock_state(&log).clone();
        assert!(ops.iter().any(|s| s == "LANG:INSERT INTO items VALUES (1)"));
        assert!(!ops.iter().any(|s| s.starts_with("LANG_PARAMS:")));
        assert!(!ops.iter().any(|s| s.starts_with("PREPARE:")));
        assert!(!ops.iter().any(|s| s.starts_with("EXEC:")));
    }

    #[tokio::test]
    async fn insert_routes_over_language_params_without_dynamic() {
        let (port, log, handle) = spawn_recording_peer(vec![1]).await;
        let client = SybaseClient::new(client_cfg(port, 4)).expect("new");
        let sql = "INSERT INTO items (id) VALUES (?)";

        let _ = client
            .execute_statement(sql, &[SybaseParam::Int64(1)])
            .await
            .expect("execute_statement");
        let affected = client
            .execute_many(
                sql,
                &[vec![SybaseParam::Int64(2)], vec![SybaseParam::Int64(3)]],
            )
            .await
            .expect("execute_many");
        assert_eq!(affected, 2);

        let _ = client
            .stream_arrow_batches(sql, &[SybaseParam::Int64(4)], 2, 0)
            .await
            .expect("stream_arrow_batches");
        let _ = client
            .stream_arrow_batch_parts(sql, &[SybaseParam::Int64(5)], 2)
            .await
            .expect("stream_arrow_batch_parts");

        client.close().await.expect("close");
        let _ = handle.await;

        let ops: Vec<String> = lock_state(&log)
            .iter()
            .filter(|s| {
                s.starts_with("LANG_PARAMS:")
                    || s.starts_with("PREPARE:")
                    || s.starts_with("EXEC:")
                    || s.starts_with("DEALLOC:")
            })
            .cloned()
            .collect();
        assert_eq!(
            ops,
            vec!["LANG_PARAMS:INSERT INTO items (id) VALUES (@p0)"; 5]
        );
    }

    #[tokio::test]
    async fn select_untyped_dynamic_error_falls_back_to_language_params() {
        for (msgno, msg) in [
            (
                2782,
                "The untyped variable ? is allowed only in a WHERE, SET, or VALUES clause.",
            ),
            (
                11060,
                "The datatype of a parameter marker used in the dynamic prepare statement could not be resolved.",
            ),
        ] {
            let (port, log, handle) =
                spawn_routing_peer(vec![11, 22], Some((msgno, msg)), None).await;
            let client = SybaseClient::new(client_cfg(port, 4)).expect("new");

            let res = client
                .execute_statement("SELECT ?", &[SybaseParam::Int64(1)])
                .await
                .expect("execute_statement fallback");
            assert_eq!(
                res.rows,
                vec![
                    vec![SybaseCellValue::Int64(11)],
                    vec![SybaseCellValue::Int64(22)],
                ]
            );

            let mut streamed = Vec::new();
            let _ = client
                .execute_dynamic_streaming(
                    "SELECT ?",
                    &[SybaseParam::Int64(1)],
                    |_| Ok(()),
                    |row| {
                        streamed.push(row);
                        Ok(())
                    },
                )
                .await
                .expect("execute_dynamic_streaming fallback");
            assert_eq!(streamed.len(), 2);

            let ArrowIpcDelivery::Shm {
                row_count: batch_rows,
                ..
            } = client
                .stream_arrow_batches("SELECT ?", &[SybaseParam::Int64(1)], 2, 0)
                .await
                .expect("stream_arrow_batches fallback")
            else {
                panic!("threshold_rows=0 must always use shared memory");
            };
            assert_eq!(batch_rows, 2);

            let parts = client
                .stream_arrow_batch_parts("SELECT ?", &[SybaseParam::Int64(1)], 1)
                .await
                .expect("stream_arrow_batch_parts fallback");
            assert_eq!(parts.len(), 2);
            assert!(
                parts
                    .iter()
                    .all(|part| matches!(part, ArrowIpcDelivery::Shm { row_count: 1, .. }))
            );

            let affected = client
                .execute_many(
                    "SELECT ?",
                    &[vec![SybaseParam::Int64(1)], vec![SybaseParam::Int64(2)]],
                )
                .await
                .expect("execute_many fallback");
            assert_eq!(affected, 4);
            assert_eq!(client.statement_cache_stats().expect("stats").size, 0);

            client.close().await.expect("close");
            let _ = handle.await;

            let ops: Vec<String> = lock_state(&log)
                .iter()
                .filter(|s| {
                    s.starts_with("PREPARE:")
                        || s.starts_with("EXEC:")
                        || s.starts_with("LANG_PARAMS:")
                })
                .cloned()
                .collect();
            assert!(!ops.iter().any(|s| s.starts_with("EXEC:")));
            assert_eq!(ops.iter().filter(|s| s.starts_with("PREPARE:")).count(), 5);
            assert_eq!(
                ops.iter()
                    .filter(|s| s.as_str() == "LANG_PARAMS:SELECT @p0")
                    .count(),
                6
            );
        }
    }

    #[tokio::test]
    async fn execute_many_row_zero_untyped_dynamic_error_falls_back_for_full_batch() {
        let (port, log, handle) = spawn_routing_peer(
            vec![11, 22],
            None,
            Some((
                2782,
                "The untyped variable ? is allowed only in a WHERE, SET, or VALUES clause.",
            )),
        )
        .await;
        let client = SybaseClient::new(client_cfg(port, 0)).expect("new");

        let affected = client
            .execute_many(
                "SELECT ?",
                &[vec![SybaseParam::Int64(1)], vec![SybaseParam::Int64(2)]],
            )
            .await
            .expect("execute_many row 0 fallback");
        assert_eq!(affected, 4);

        client.close().await.expect("close");
        let _ = handle.await;

        let ops: Vec<String> = lock_state(&log)
            .iter()
            .filter(|s| {
                s.starts_with("PREPARE:")
                    || s.starts_with("EXEC:")
                    || s.starts_with("DEALLOC:")
                    || s.starts_with("LANG_PARAMS:")
            })
            .cloned()
            .collect();
        assert_eq!(
            ops,
            vec![
                "PREPARE:vtb_d1",
                "EXEC:vtb_d1",
                "DEALLOC:vtb_d1",
                "LANG_PARAMS:SELECT @p0",
                "LANG_PARAMS:SELECT @p0",
            ]
        );
    }
}
