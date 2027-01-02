use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
#[cfg(feature = "pyo3")]
use pyo3::types::PyAny;
use tokio::sync::oneshot;
use vertebra_core::notify::SyncCompletionQueue;
use vertebra_db::oracle::OracleSessionAttrs;
#[cfg(feature = "pyo3")]
use vertebra_db::py_async::{TaskAwaitable, spawn_rust_db_task_with_attr};
use vertebra_db::sync_util::lock_state;

use super::break_handle::OracleBreakHandle;
use super::session::{
    NEXT_WORKER_ID, ReplyChannel, WorkerCommand, WorkerEnvelope, WorkerReply, WorkerSession,
};
#[cfg(feature = "pyo3")]
use crate::client::ORACLE_COMPLETION_DRAINER_ATTR;
use crate::config::OracleClientConfig;
use crate::errors::OracleError;
use crate::types::OracleColumn;

const PURITY_SELF: u8 = 0;
const PURITY_NEW: u8 = 1;
const CLOSE_JOIN_TIMEOUT: Duration = Duration::from_secs(2);

fn encode_purity(purity: &str) -> u8 {
    if purity.eq_ignore_ascii_case("NEW") {
        PURITY_NEW
    } else {
        PURITY_SELF
    }
}

fn decode_purity(code: u8) -> &'static str {
    if code == PURITY_NEW { "NEW" } else { "SELF" }
}

struct CancelOnDrop {
    break_handle: Arc<OracleBreakHandle>,
    armed: bool,
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if self.armed {
            self.break_handle.break_execution();
        }
    }
}

struct WorkerThread {
    sender: mpsc::Sender<WorkerEnvelope>,
    join_handle: JoinHandle<()>,
}

struct WorkerMetadata {
    last_used_at: Instant,
    last_health_check_at: Instant,
    connection_tag: Option<String>,
    requested_tag: Option<String>,
}

/// Handle to one `oracledb::Connection` session shared between synchronous callers, which run commands
/// on their own thread, and a lazily spawned `"vtb-ora-worker"` OS thread for asynchronous callers.
pub struct OracleWorkerHandle {
    id: u64,
    config: Arc<OracleClientConfig>,
    pub(super) session: Arc<Mutex<WorkerSession>>,
    worker_thread: Mutex<Option<WorkerThread>>,
    pub(super) break_handle: Arc<OracleBreakHandle>,
    closed: Arc<AtomicBool>,
    in_transaction: Arc<AtomicBool>,
    created_at: Instant,
    metadata: Mutex<WorkerMetadata>,
    purity: AtomicU8,
    tag_matched: AtomicBool,
    was_created: AtomicBool,
    pending_session_attrs: Arc<Mutex<Option<OracleSessionAttrs>>>,
    active_session_attrs: Arc<Mutex<OracleSessionAttrs>>,
    last_piggyback_frame: Arc<Mutex<Option<Vec<u8>>>>,
}

impl OracleWorkerHandle {
    /// Construct a zero-I/O worker handle without opening a socket or spawning an OS thread eagerly.
    pub fn spawn(config: OracleClientConfig) -> Result<Self, OracleError> {
        let id = NEXT_WORKER_ID.fetch_add(1, Ordering::Relaxed);
        let now = Instant::now();
        let initial_pending = if config.client_identifier.is_some()
            || config.module.is_some()
            || config.action.is_some()
            || config.ecid.is_some()
        {
            Some(OracleSessionAttrs {
                client_identifier: config.client_identifier.clone(),
                module: config.module.clone(),
                action: config.action.clone(),
                ecid: config.ecid.clone(),
            })
        } else {
            None
        };
        let initial_purity = encode_purity(config.purity.as_str());
        let initial_tag = config.connection_tag.clone();
        let cfg = Arc::new(config);
        let break_handle = Arc::new(OracleBreakHandle::new());
        let closed = Arc::new(AtomicBool::new(false));
        let in_transaction = Arc::new(AtomicBool::new(false));
        let pending_session_attrs = Arc::new(Mutex::new(initial_pending));
        let active_session_attrs = Arc::new(Mutex::new(OracleSessionAttrs::default()));
        let last_piggyback_frame = Arc::new(Mutex::new(None));

        let session = Arc::new(Mutex::new(WorkerSession {
            config: Arc::clone(&cfg),
            conn: None,
            upstream_socket: None,
            savepoints: Vec::new(),
            in_transaction: Arc::clone(&in_transaction),
            may_have_open_txn: false,
            pending_sessionless: None,
            pending_txn_priority: None,
            applied_txn_priority: None,
            closed: Arc::clone(&closed),
            break_handle: Arc::clone(&break_handle),
            pending_session_attrs: Arc::clone(&pending_session_attrs),
            active_session_attrs: Arc::clone(&active_session_attrs),
            last_piggyback_frame: Arc::clone(&last_piggyback_frame),
            #[cfg(test)]
            reset_rollbacks: 0,
        }));

        Ok(Self {
            id,
            config: cfg,
            session,
            worker_thread: Mutex::new(None),
            break_handle,
            closed,
            in_transaction,
            created_at: now,
            metadata: Mutex::new(WorkerMetadata {
                last_used_at: now,
                last_health_check_at: now,
                connection_tag: initial_tag,
                requested_tag: None,
            }),
            purity: AtomicU8::new(initial_purity),
            tag_matched: AtomicBool::new(false),
            was_created: AtomicBool::new(true),
            pending_session_attrs,
            active_session_attrs,
            last_piggyback_frame,
        })
    }

    fn ensure_worker_sender_locked(
        &self,
        slot: &mut Option<WorkerThread>,
    ) -> Result<mpsc::Sender<WorkerEnvelope>, OracleError> {
        if let Some(ref wt) = *slot {
            return Ok(wt.sender.clone());
        }
        let (tx, rx) = mpsc::channel::<WorkerEnvelope>();
        let worker_session = Arc::clone(&self.session);
        let worker_break = Arc::clone(&self.break_handle);
        let join_handle = thread::Builder::new()
            .name("vtb-ora-worker".to_owned())
            .spawn(move || {
                while let Ok(envelope) = rx.recv() {
                    let is_close = matches!(envelope.cmd, WorkerCommand::Close);
                    let outcome = lock_state(&worker_session).handle_command(envelope.cmd);
                    worker_break.end_operation();
                    envelope.reply.send(outcome);
                    if is_close {
                        break;
                    }
                }
            })
            .map_err(|e| {
                OracleError::Interface(format!("failed to spawn Oracle worker thread: {e}"))
            })?;
        let ret = tx.clone();
        *slot = Some(WorkerThread {
            sender: tx,
            join_handle,
        });
        Ok(ret)
    }

    #[cfg(test)]
    pub(super) fn has_worker_thread(&self) -> bool {
        lock_state(&self.worker_thread).is_some()
    }

    #[cfg(test)]
    pub(super) fn ensure_worker_sender_for_test(&self) -> mpsc::Sender<WorkerEnvelope> {
        let mut guard = lock_state(&self.worker_thread);
        self.ensure_worker_sender_locked(&mut guard)
            .expect("spawn worker for test")
    }

    /// Return the unique numeric ID of this worker handle.
    #[must_use]
    pub fn id(&self) -> u64 {
        self.id
    }

    /// Return the timestamp when this worker session was created.
    #[must_use]
    pub fn created_at(&self) -> Instant {
        self.created_at
    }

    /// Return the timestamp when this worker session was last returned to or checked out from a pool.
    #[must_use]
    pub fn last_used_at(&self) -> Instant {
        lock_state(&self.metadata).last_used_at
    }

    /// Update the `last_used_at` timestamp to `Instant::now()`.
    pub fn touch_last_used(&self) {
        lock_state(&self.metadata).last_used_at = Instant::now();
    }

    /// Return the timestamp when this worker session last passed a health check.
    #[must_use]
    pub fn last_health_check_at(&self) -> Instant {
        lock_state(&self.metadata).last_health_check_at
    }

    /// Update the `last_health_check_at` timestamp to `Instant::now()`.
    pub fn touch_health_check(&self) {
        lock_state(&self.metadata).last_health_check_at = Instant::now();
    }

    /// Return the DRCP connection class (`cclass`) if configured.
    #[must_use]
    pub fn cclass(&self) -> Option<String> {
        self.config.cclass.clone()
    }

    /// Return the active DRCP purity (`"SELF"` or `"NEW"`).
    #[must_use]
    pub fn purity(&self) -> String {
        decode_purity(self.purity.load(Ordering::Acquire)).to_owned()
    }

    /// Set the active DRCP purity (`"SELF"` or `"NEW"`).
    pub fn set_purity(&self, purity: String) {
        self.purity.store(encode_purity(&purity), Ordering::Release);
    }

    /// Return the current DRCP connection tag.
    #[must_use]
    pub fn connection_tag(&self) -> Option<String> {
        lock_state(&self.metadata).connection_tag.clone()
    }

    /// Update the DRCP connection tag.
    pub fn set_connection_tag(&self, tag: Option<String>) {
        lock_state(&self.metadata).connection_tag = tag;
    }

    /// Return `true` if the most recent pool checkout matched the requested `connection_tag`.
    #[must_use]
    pub fn tag_matched(&self) -> bool {
        self.tag_matched.load(Ordering::Acquire)
    }

    /// Set whether the most recent pool checkout matched the requested `connection_tag`.
    pub fn set_tag_matched(&self, matched: bool) {
        self.tag_matched.store(matched, Ordering::Release);
    }

    /// Return `true` if this worker session was newly created on the most recent pool checkout.
    #[must_use]
    pub fn was_created(&self) -> bool {
        self.was_created.load(Ordering::Acquire)
    }

    /// Record whether this worker session was newly created on the most recent pool checkout.
    pub fn set_was_created(&self, created: bool) {
        self.was_created.store(created, Ordering::Release);
    }

    /// Return the connection tag requested on the most recent pool checkout.
    #[must_use]
    pub fn requested_tag(&self) -> Option<String> {
        lock_state(&self.metadata).requested_tag.clone()
    }

    /// Record the connection tag requested on the most recent pool checkout.
    pub fn set_requested_tag(&self, tag: Option<String>) {
        lock_state(&self.metadata).requested_tag = tag;
    }

    /// Clear prior session tag and active session attributes when checked out with `purity="NEW"`.
    pub fn reset_for_new_purity(&self) {
        self.set_connection_tag(None);
        self.set_tag_matched(false);
        let had_active = lock_state(&self.active_session_attrs).clone();
        {
            let mut pending = lock_state(&self.pending_session_attrs);
            *pending = Some(OracleSessionAttrs {
                client_identifier: had_active.client_identifier.map(|_| String::new()),
                module: had_active.module.map(|_| String::new()),
                action: had_active.action.map(|_| String::new()),
                ecid: had_active.ecid.map(|_| String::new()),
            });
        }
        *lock_state(&self.active_session_attrs) = OracleSessionAttrs::default();
        *lock_state(&self.last_piggyback_frame) = None;
    }

    /// Stage resets for any session attributes changed during an untagged pool lease back to pool defaults.
    pub fn reset_untagged_session_attrs(&self) {
        let active = lock_state(&self.active_session_attrs).clone();
        let pending = lock_state(&self.pending_session_attrs).clone();

        let eff_cid = pending
            .as_ref()
            .and_then(|p| p.client_identifier.as_ref())
            .or(active.client_identifier.as_ref());
        let eff_mod = pending
            .as_ref()
            .and_then(|p| p.module.as_ref())
            .or(active.module.as_ref());
        let eff_act = pending
            .as_ref()
            .and_then(|p| p.action.as_ref())
            .or(active.action.as_ref());
        let eff_ecid = pending
            .as_ref()
            .and_then(|p| p.ecid.as_ref())
            .or(active.ecid.as_ref());

        let reset_cid = (eff_cid != self.config.client_identifier.as_ref())
            .then(|| self.config.client_identifier.clone().unwrap_or_default());
        let reset_mod = (eff_mod != self.config.module.as_ref())
            .then(|| self.config.module.clone().unwrap_or_default());
        let reset_act = (eff_act != self.config.action.as_ref())
            .then(|| self.config.action.clone().unwrap_or_default());
        let reset_ecid = (eff_ecid != self.config.ecid.as_ref())
            .then(|| self.config.ecid.clone().unwrap_or_default());

        if reset_cid.is_some() || reset_mod.is_some() || reset_act.is_some() || reset_ecid.is_some()
        {
            *lock_state(&self.pending_session_attrs) = Some(OracleSessionAttrs {
                client_identifier: reset_cid,
                module: reset_mod,
                action: reset_act,
                ecid: reset_ecid,
            });
        }
    }

    /// Stage end-to-end tracing and session attributes in memory to be flushed on the next statement.
    pub fn stage_session_attrs(
        &self,
        client_identifier: Option<String>,
        module: Option<String>,
        action: Option<String>,
        ecid: Option<String>,
    ) {
        if client_identifier.is_none() && module.is_none() && action.is_none() && ecid.is_none() {
            return;
        }
        let mut guard = lock_state(&self.pending_session_attrs);
        let entry = guard.get_or_insert_with(OracleSessionAttrs::default);
        if let Some(cid) = client_identifier {
            entry.client_identifier = Some(cid);
        }
        if let Some(m) = module {
            entry.module = Some(m);
        }
        if let Some(a) = action {
            entry.action = Some(a);
        }
        if let Some(e) = ecid {
            entry.ecid = Some(e);
        }
    }

    /// Return a snapshot of any staged `OracleSessionAttrs` awaiting flush.
    #[must_use]
    pub fn pending_session_attrs(&self) -> Option<OracleSessionAttrs> {
        lock_state(&self.pending_session_attrs).clone()
    }

    /// Return a snapshot of the currently active `OracleSessionAttrs` on the session.
    #[must_use]
    pub fn active_session_attrs(&self) -> OracleSessionAttrs {
        lock_state(&self.active_session_attrs).clone()
    }

    /// Return the raw bytes of the most recently flushed `[0x11, 0x6e, count, ...]` TTC piggyback frame.
    #[must_use]
    pub fn last_piggyback_frame(&self) -> Option<Vec<u8>> {
        lock_state(&self.last_piggyback_frame).clone()
    }

    /// Return a reference to the validated [`OracleClientConfig`].
    #[must_use]
    pub fn config(&self) -> &OracleClientConfig {
        &self.config
    }

    /// Return a shared [`Arc<OracleClientConfig>`] for this worker session.
    #[must_use]
    pub fn config_arc(&self) -> Arc<OracleClientConfig> {
        Arc::clone(&self.config)
    }

    /// Return a shared reference to the out-of-band [`OracleBreakHandle`].
    #[must_use]
    pub fn break_handle(&self) -> &Arc<OracleBreakHandle> {
        &self.break_handle
    }

    /// Return `true` if this client has been closed.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Return `true` if a transaction is currently open on this client.
    #[must_use]
    pub fn is_in_transaction(&self) -> bool {
        self.in_transaction.load(Ordering::Acquire)
    }

    /// Trigger an out-of-band `break_execution()` on any in-flight command.
    pub fn cancel(&self) {
        if !self.is_closed() {
            self.break_handle.break_execution();
        }
    }

    pub fn ensure_open(&self) -> Result<(), OracleError> {
        if self.is_closed() {
            return Err(OracleError::Interface("Oracle client is closed".to_owned()));
        }
        Ok(())
    }

    fn enqueue_with_sender_lock(
        &self,
        cmd: WorkerCommand,
        reply: ReplyChannel,
    ) -> Result<(), OracleError> {
        let mut guard = lock_state(&self.worker_thread);
        self.ensure_open()?;
        let sender = self.ensure_worker_sender_locked(&mut guard)?;
        self.break_handle.begin_operation();
        if sender.send(WorkerEnvelope { cmd, reply }).is_err() {
            self.break_handle.end_operation();
            return Err(OracleError::Interface(
                "Oracle worker thread terminated".to_owned(),
            ));
        }
        Ok(())
    }

    pub fn dispatch_sync(&self, cmd: WorkerCommand) -> Result<WorkerReply, OracleError> {
        if matches!(cmd, WorkerCommand::Close) {
            self.close_sync()?;
            return Ok(WorkerReply::Unit);
        }
        self.ensure_open()?;
        self.break_handle.begin_operation();
        let outcome = lock_state(&self.session).handle_command(cmd);
        self.break_handle.end_operation();
        outcome
    }

    /// Parse a read-only `SELECT` or `WITH` query without fetching rows and return column descriptors.
    pub fn describe_sync(
        &self,
        sql: &str,
        lowercase_column_names: bool,
    ) -> Result<Vec<OracleColumn>, OracleError> {
        let reply = self.dispatch_sync(WorkerCommand::Describe {
            sql: sql.to_owned(),
            lowercase_column_names,
        })?;
        match reply {
            WorkerReply::Columns(cols) => Ok(cols),
            _ => Ok(Vec::new()),
        }
    }

    /// Asynchronously parse a read-only `SELECT` or `WITH` query without fetching rows and return column descriptors.
    pub async fn describe_async(
        &self,
        sql: &str,
        lowercase_column_names: bool,
    ) -> Result<Vec<OracleColumn>, OracleError> {
        let reply = self
            .dispatch_async_raw(WorkerCommand::Describe {
                sql: sql.to_owned(),
                lowercase_column_names,
            })
            .await?;
        match reply {
            WorkerReply::Columns(cols) => Ok(cols),
            _ => Ok(Vec::new()),
        }
    }

    #[cfg(feature = "pyo3")]
    pub(crate) fn dispatch_async<M>(
        &self,
        py: Python<'_>,
        cmd: WorkerCommand,
        map_ok: M,
    ) -> PyResult<TaskAwaitable>
    where
        M: FnOnce(Python<'_>, WorkerReply) -> PyResult<Py<PyAny>> + Send + 'static,
    {
        let is_close = matches!(cmd, WorkerCommand::Close);
        if is_close {
            let (already_closed, taken) = {
                let mut guard = lock_state(&self.worker_thread);
                let prev = self.closed.swap(true, Ordering::AcqRel);
                self.in_transaction.store(false, Ordering::Release);
                (prev, guard.take())
            };
            if already_closed {
                return spawn_rust_db_task_with_attr(
                    py,
                    async { Ok::<WorkerReply, OracleError>(WorkerReply::Unit) },
                    map_ok,
                    |py, err| err.to_py_err(py),
                    ORACLE_COMPLETION_DRAINER_ATTR,
                );
            }
            if let Some(wt) = taken {
                let (reply_tx, reply_rx) = oneshot::channel();
                self.break_handle.begin_operation();
                let sent = wt
                    .sender
                    .send(WorkerEnvelope {
                        cmd,
                        reply: ReplyChannel::Async(reply_tx),
                    })
                    .is_ok();
                self.break_handle.break_execution();
                if !sent {
                    self.break_handle.end_operation();
                    let join_handle = wt.join_handle;
                    return spawn_rust_db_task_with_attr(
                        py,
                        async move {
                            let _ = tokio::task::spawn_blocking(move || join_handle.join()).await;
                            Ok::<WorkerReply, OracleError>(WorkerReply::Unit)
                        },
                        map_ok,
                        |py, err| err.to_py_err(py),
                        ORACLE_COMPLETION_DRAINER_ATTR,
                    );
                }
                let break_for_drop = Arc::clone(&self.break_handle);
                let join_handle = wt.join_handle;
                return spawn_rust_db_task_with_attr(
                    py,
                    async move {
                        let mut cancel_guard = CancelOnDrop {
                            break_handle: break_for_drop,
                            armed: true,
                        };
                        let res = match reply_rx.await {
                            Ok(outcome) => outcome,
                            Err(_) => Err(OracleError::Interface(
                                "Oracle worker channel closed before reply".to_owned(),
                            )),
                        };
                        cancel_guard.armed = false;
                        let _ = tokio::task::spawn_blocking(move || join_handle.join()).await;
                        res
                    },
                    map_ok,
                    |py, err| err.to_py_err(py),
                    ORACLE_COMPLETION_DRAINER_ATTR,
                );
            }
            let session = Arc::clone(&self.session);
            let break_handle = Arc::clone(&self.break_handle);
            break_handle.break_execution();
            return spawn_rust_db_task_with_attr(
                py,
                async move {
                    tokio::task::spawn_blocking(move || {
                        let out = lock_state(&session).handle_command(WorkerCommand::Close);
                        break_handle.end_operation();
                        out
                    })
                    .await
                    .unwrap_or_else(|e| Err(OracleError::Interface(e.to_string())))
                },
                map_ok,
                |py, err| err.to_py_err(py),
                ORACLE_COMPLETION_DRAINER_ATTR,
            );
        }

        let (reply_tx, reply_rx) = oneshot::channel();
        if let Err(err) = self.enqueue_with_sender_lock(cmd, ReplyChannel::Async(reply_tx)) {
            return Err(err.to_py_err(py));
        }

        let break_for_drop = Arc::clone(&self.break_handle);
        spawn_rust_db_task_with_attr(
            py,
            async move {
                let mut cancel_guard = CancelOnDrop {
                    break_handle: break_for_drop,
                    armed: true,
                };
                let res = match reply_rx.await {
                    Ok(outcome) => outcome,
                    Err(_) => Err(OracleError::Interface(
                        "Oracle worker channel closed before reply".to_owned(),
                    )),
                };
                cancel_guard.armed = false;
                res
            },
            map_ok,
            |py, err| err.to_py_err(py),
            ORACLE_COMPLETION_DRAINER_ATTR,
        )
    }

    pub async fn dispatch_async_raw(&self, cmd: WorkerCommand) -> Result<WorkerReply, OracleError> {
        if matches!(cmd, WorkerCommand::Close) {
            let (already_closed, taken) = {
                let mut guard = lock_state(&self.worker_thread);
                let prev = self.closed.swap(true, Ordering::AcqRel);
                self.in_transaction.store(false, Ordering::Release);
                (prev, guard.take())
            };
            if already_closed {
                return Ok(WorkerReply::Unit);
            }
            if let Some(wt) = taken {
                let (reply_tx, reply_rx) = oneshot::channel();
                self.break_handle.begin_operation();
                let sent = wt
                    .sender
                    .send(WorkerEnvelope {
                        cmd: WorkerCommand::Close,
                        reply: ReplyChannel::Async(reply_tx),
                    })
                    .is_ok();
                self.break_handle.break_execution();
                if !sent {
                    self.break_handle.end_operation();
                    let join_handle = wt.join_handle;
                    let _ = tokio::task::spawn_blocking(move || join_handle.join()).await;
                    return Ok(WorkerReply::Unit);
                }
                let mut cancel_guard = CancelOnDrop {
                    break_handle: Arc::clone(&self.break_handle),
                    armed: true,
                };
                let res = match reply_rx.await {
                    Ok(outcome) => outcome,
                    Err(_) => Err(OracleError::Interface(
                        "Oracle worker channel closed before reply".to_owned(),
                    )),
                };
                cancel_guard.armed = false;
                let join_handle = wt.join_handle;
                let _ = tokio::task::spawn_blocking(move || join_handle.join()).await;
                return res;
            }
            let session = Arc::clone(&self.session);
            let break_handle = Arc::clone(&self.break_handle);
            break_handle.break_execution();
            return tokio::task::spawn_blocking(move || {
                let out = lock_state(&session).handle_command(WorkerCommand::Close);
                break_handle.end_operation();
                out
            })
            .await
            .unwrap_or_else(|e| Err(OracleError::Interface(e.to_string())));
        }

        let (reply_tx, reply_rx) = oneshot::channel();
        self.enqueue_with_sender_lock(cmd, ReplyChannel::Async(reply_tx))?;

        let mut cancel_guard = CancelOnDrop {
            break_handle: Arc::clone(&self.break_handle),
            armed: true,
        };
        let res = match reply_rx.await {
            Ok(outcome) => outcome,
            Err(_) => Err(OracleError::Interface(
                "Oracle worker channel closed before reply".to_owned(),
            )),
        };
        cancel_guard.armed = false;
        res
    }

    /// Roll back uncommitted or potentially open transaction state within `timeout`, skipping the
    /// server round trip when the session is provably clean.
    pub fn reset_with_timeout(&self, timeout: Duration) -> Result<(), OracleError> {
        self.dispatch_channel_with_timeout(WorkerCommand::ResetIfDirty, timeout)
    }

    #[cfg(test)]
    pub(crate) fn reset_rollbacks(&self) -> usize {
        lock_state(&self.session).reset_rollbacks
    }

    #[cfg(test)]
    pub(crate) fn mark_may_have_open_txn(&self) {
        lock_state(&self.session).may_have_open_txn = true;
    }

    #[cfg(test)]
    pub(crate) fn may_have_open_txn(&self) -> bool {
        lock_state(&self.session).may_have_open_txn
    }

    fn dispatch_channel_with_timeout(
        &self,
        cmd: WorkerCommand,
        timeout: Duration,
    ) -> Result<(), OracleError> {
        let queue = Arc::new(SyncCompletionQueue::new());
        self.enqueue_with_sender_lock(cmd, ReplyChannel::Sync(Arc::clone(&queue)))?;
        let reply = queue.pop_timeout(timeout);
        match reply {
            Some(Ok(_)) => {
                self.break_handle.end_operation();
                Ok(())
            }
            Some(Err(err)) => {
                self.break_handle.end_operation();
                let _ = self.close_sync();
                Err(err)
            }
            None => {
                let _ = self.close_sync();
                Err(OracleError::operational(
                    "Oracle session reset timed out during rollback",
                ))
            }
        }
    }

    /// Synchronously close the worker session and join the worker thread within a bounded timeout.
    pub fn close_sync(&self) -> Result<(), OracleError> {
        let taken = {
            let mut guard = lock_state(&self.worker_thread);
            if self.closed.swap(true, Ordering::AcqRel) {
                return Ok(());
            }
            self.in_transaction.store(false, Ordering::Release);
            guard.take()
        };
        if let Some(wt) = taken {
            let queue = Arc::new(SyncCompletionQueue::new());
            let sent = wt
                .sender
                .send(WorkerEnvelope {
                    cmd: WorkerCommand::Close,
                    reply: ReplyChannel::Sync(Arc::clone(&queue)),
                })
                .is_ok();
            self.break_handle.break_execution();
            let ready_to_join = !sent || queue.pop_timeout(CLOSE_JOIN_TIMEOUT).is_some();
            if ready_to_join {
                let _ = wt.join_handle.join();
            }
        } else {
            self.break_handle.break_execution();
            let _ = lock_state(&self.session).handle_command(WorkerCommand::Close);
        }
        self.break_handle.end_operation();
        Ok(())
    }
}

impl Drop for OracleWorkerHandle {
    fn drop(&mut self) {
        let _ = self.close_sync();
    }
}
