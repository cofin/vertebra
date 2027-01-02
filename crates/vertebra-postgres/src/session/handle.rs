use std::collections::BTreeMap;
use std::sync::{Arc, MutexGuard};
use std::time::Duration;

use tokio::time::Instant;

use crate::cloud::material::{Clock, CloudConnector, SystemClock};
use crate::config::{PostgresConfig, RawPostgresOptions};
use crate::credentials::ScopedTokenProvider;
use crate::errors::PostgresError;
use crate::portal::Portal;
use crate::transaction::{
    TransactionDisposition, TransactionOwner, TransactionScope, TransactionScopeKind,
};

#[cfg(feature = "pyo3")]
use super::CopyTaskCleanupGuard;
use super::cancel::{CancelDisposition, OperationGeneration, PostgresCancelHandle};
use super::connection_query::setup_named_portal_on_conn;
use super::state::{ActiveOpState, InFlightDropGuard, SessionState};
use super::statements::PoolerMode;
use super::{
    ClientBeginConnect, ClientConnectAttempt, CloseAction, CommandBudget, ConnectAttempt,
    CopySessionLease, DEFAULT_MAX_RESULT_BYTES, ExchangeState, OperationMeta, PendingSession,
    PostgresConnection, SessionAccess, SessionBacking, SessionInner, SessionOperationGuard,
    SessionShared, TransactionStatus, validate_single_copy_sql,
};

enum TxDispositionCommand {
    Begin,
    Commit,
    Savepoint(u64),
    ReleaseSavepoint(u64),
    RollbackToSavepoint(u64),
}

enum CockroachRestartCommand {
    Savepoint,
    Release,
    RollbackTo,
}

/// Explicit PostgreSQL session lifecycle handle (`Disconnected -> Connecting -> Ready -> Closed`).
pub struct SessionHandle {
    pub(crate) shared: Arc<SessionShared>,
    pub(super) token_provider: ScopedTokenProvider,
    pub(super) clock: Arc<dyn Clock>,
}

impl std::fmt::Debug for SessionHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionHandle")
            .field("config", &self.shared.config)
            .field("is_ready", &self.is_ready())
            .field("is_closed", &self.is_closed())
            .field("generation", &self.generation())
            .finish()
    }
}

impl SessionHandle {
    pub(super) fn lock_inner(&self) -> MutexGuard<'_, SessionInner> {
        self.shared.lock_inner()
    }

    /// Validate `raw` options without performing any network, DNS, or filesystem I/O.
    pub fn new(raw: RawPostgresOptions) -> Result<Self, PostgresError> {
        let config = PostgresConfig::validate(raw)?;
        Ok(Self::from_config(config))
    }

    /// Create a disconnected [`SessionHandle`] from a pre-validated [`PostgresConfig`].
    pub fn from_config(config: PostgresConfig) -> Self {
        Self::with_clock(config, Arc::new(SystemClock))
    }

    /// Create a disconnected [`SessionHandle`] with an injected [`Clock`].
    pub fn with_clock(config: PostgresConfig, clock: Arc<dyn Clock>) -> Self {
        let cloud_connector = Arc::new(CloudConnector::with_clock(Arc::clone(&clock)));
        let token_provider = ScopedTokenProvider::new(
            Some(config.cloud_auth_options.clone()),
            (!config.iam_auth_options.is_empty()).then(|| config.iam_auth_options.clone()),
            Arc::clone(&clock),
        );
        let shared = Arc::new(SessionShared {
            config,
            cloud_connector,
            inner: std::sync::Mutex::new(SessionInner::new_disconnected()),
            cancel_dial_hook: std::sync::Mutex::new(None),
            inflight_done_notify: Arc::new(tokio::sync::Notify::new()),
        });
        Self {
            shared,
            token_provider,
            clock,
        }
    }

    /// Construct a ready [`SessionHandle`] directly wrapping an established [`PostgresConnection`] (used by deterministic protocol wire harnesses).
    pub fn from_direct(config: PostgresConfig, conn: PostgresConnection) -> Self {
        let clock: Arc<dyn Clock> = Arc::new(SystemClock);
        let cloud_connector = Arc::new(CloudConnector::with_clock(Arc::clone(&clock)));
        let token_provider = ScopedTokenProvider::new(
            Some(config.cloud_auth_options.clone()),
            (!config.iam_auth_options.is_empty()).then(|| config.iam_auth_options.clone()),
            Arc::clone(&clock),
        );
        let shared = Arc::new(SessionShared {
            config,
            cloud_connector,
            inner: std::sync::Mutex::new(SessionInner::new_ready(SessionBacking::Direct(conn))),
            cancel_dial_hook: std::sync::Mutex::new(None),
            inflight_done_notify: Arc::new(tokio::sync::Notify::new()),
        });
        Self {
            shared,
            token_provider,
            clock,
        }
    }

    /// Construct a ready [`SessionHandle`] backed by a checked-out [`crate::pool::PooledConnection`] lease.
    pub fn from_pooled(lease: crate::pool::PooledConnection) -> Self {
        let config = lease.pool().config().clone();
        let clock: Arc<dyn Clock> = Arc::new(SystemClock);
        let cloud_connector = Arc::clone(lease.pool().cloud_connector());
        let token_provider = ScopedTokenProvider::new(
            Some(config.cloud_auth_options.clone()),
            (!config.iam_auth_options.is_empty()).then(|| config.iam_auth_options.clone()),
            Arc::clone(&clock),
        );
        let shared = Arc::new(SessionShared {
            config,
            cloud_connector,
            inner: std::sync::Mutex::new(SessionInner::new_ready(SessionBacking::Pooled(lease))),
            cancel_dial_hook: std::sync::Mutex::new(None),
            inflight_done_notify: Arc::new(tokio::sync::Notify::new()),
        });
        Self {
            shared,
            token_provider,
            clock,
        }
    }

    /// Install an optional pre-dial barrier/hook invoked before opening any fresh `CancelRequest` socket on this session.
    pub fn set_cancel_dial_hook(&self, hook: Option<Arc<dyn Fn() + Send + Sync>>) {
        let mut guard = self.shared.lock_cancel_dial_hook();
        *guard = hook;
    }

    /// Borrow the validated [`PostgresConfig`].
    pub fn config(&self) -> &PostgresConfig {
        &self.shared.config
    }

    /// Return `true` when this session has claimed a `CancelRequest` and is scheduled to retire its physical socket.
    pub fn will_retire(&self) -> bool {
        let guard = self.lock_inner();
        guard.retire_pending
    }

    /// Return an out-of-band generation-fenced [`PostgresCancelHandle`] targeting this session's active operation.
    pub fn postgres_cancel_handle(&self) -> PostgresCancelHandle {
        PostgresCancelHandle::from_session(Arc::clone(&self.shared), None)
    }

    /// Return a [`PostgresCancelHandle`] fenced to one specific [`OperationGeneration`].
    pub fn fenced_cancel_handle(&self, op_gen: OperationGeneration) -> PostgresCancelHandle {
        PostgresCancelHandle::from_session(Arc::clone(&self.shared), Some(op_gen))
    }

    /// Cancel the currently active operation (if any) out-of-band without acquiring the session execution lock.
    pub async fn cancel(&self) -> CancelDisposition {
        self.postgres_cancel_handle()
            .cancel_with_disposition()
            .await
    }

    /// Reserve a monotonic [`OperationGeneration`] before scheduling or running a session operation.
    pub fn reserve_operation_generation(&self) -> OperationGeneration {
        let mut guard = self.lock_inner();
        guard.next_op_generation = guard.next_op_generation.saturating_add(1);
        let id = guard.next_op_generation;
        guard.prune_generation_sets();
        guard.reserved_generations.insert(id);
        OperationGeneration(id)
    }

    pub(crate) fn unreserve_operation_generation(&self, op_gen: OperationGeneration) {
        let mut guard = self.lock_inner();
        guard.reserved_generations.remove(&op_gen.0);
        guard.pre_cancelled_generations.remove(&op_gen.0);
    }

    pub(crate) fn claim_cancel_on_shared(
        shared: &Arc<SessionShared>,
        fenced_generation: Option<OperationGeneration>,
    ) -> super::cancel::SessionCancelClaim {
        let hook = shared.lock_cancel_dial_hook().clone();
        let (key_opt, notify) = {
            let mut guard = shared.lock_inner();
            if let Some(target) = fenced_generation {
                if guard.reserved_generations.remove(&target.0) {
                    guard.pre_cancelled_generations.insert(target.0);
                    drop(guard);
                    shared.inflight_done_notify.notify_waiters();
                    return super::cancel::SessionCancelClaim::CancelledBeforeSend;
                }
                if guard.pre_cancelled_generations.contains(&target.0) {
                    return super::cancel::SessionCancelClaim::IdleNoOp;
                }
            }
            let Some(ref mut active) = guard.active_op else {
                return super::cancel::SessionCancelClaim::IdleNoOp;
            };
            if let Some(target) = fenced_generation
                && active.op_gen != target
            {
                return super::cancel::SessionCancelClaim::IdleNoOp;
            }
            if active.cancel_claimed {
                return super::cancel::SessionCancelClaim::IdleNoOp;
            }
            active.cancel_claimed = true;
            active.retire_on_finish = true;
            let had_ambient = active.had_ambient_tx;
            let key_opt = active.key.clone();
            let notify = Arc::clone(&active.cancel_notify);
            guard.retire_pending = true;
            if had_ambient {
                guard.ambient_cancel_failed = true;
            }
            if let Some(ref mut pipe) = guard.active_pipeline {
                pipe.failed = true;
            }
            (key_opt, notify)
        };
        notify.notify_one();
        match key_opt {
            Some(key) => super::cancel::SessionCancelClaim::Send { key, hook },
            None => super::cancel::SessionCancelClaim::MissingBackendKey,
        }
    }

    pub(crate) fn claim_deadline_cancel_on_shared(
        shared: &Arc<SessionShared>,
        op_gen: OperationGeneration,
        wire_started: bool,
    ) -> super::cancel::SessionCancelClaim {
        let hook = shared.lock_cancel_dial_hook().clone();
        let mut guard = shared.lock_inner();
        let Some(ref mut active) = guard.active_op else {
            return super::cancel::SessionCancelClaim::IdleNoOp;
        };
        if active.op_gen != op_gen || active.cancel_claimed {
            return super::cancel::SessionCancelClaim::IdleNoOp;
        }
        active.cancel_claimed = true;
        if !wire_started {
            return super::cancel::SessionCancelClaim::CancelledBeforeSend;
        }
        active.retire_on_finish = true;
        let had_ambient = active.had_ambient_tx;
        let key_opt = active.key.clone();
        guard.retire_pending = true;
        if had_ambient {
            guard.ambient_cancel_failed = true;
        }
        match key_opt {
            Some(key) => super::cancel::SessionCancelClaim::Send { key, hook },
            None => super::cancel::SessionCancelClaim::MissingBackendKey,
        }
    }

    pub(crate) fn did_op_claim_cancel(&self, op_gen: OperationGeneration) -> bool {
        let guard = self.lock_inner();
        guard
            .active_op
            .as_ref()
            .is_some_and(|op| op.op_gen == op_gen && op.cancel_claimed)
    }

    pub(super) fn cleanup_wait_budget(&self) -> Duration {
        let base = self.shared.config.connect_timeout;
        base.saturating_mul(2)
            .max(base.saturating_add(Duration::from_millis(250)))
    }

    #[cfg(feature = "pyo3")]
    pub(crate) fn begin_copy_task_cleanup(
        self: &Arc<Self>,
        op_gen: OperationGeneration,
    ) -> Option<CopyTaskCleanupGuard> {
        let mut guard = self.lock_inner();
        let matches_active_copy = guard.active_copy
            && guard
                .active_op
                .as_ref()
                .is_some_and(|op| op.op_gen == op_gen);
        if !matches_active_copy {
            return None;
        }
        guard.copy_cleanup_tasks = guard.copy_cleanup_tasks.saturating_add(1);
        Some(CopyTaskCleanupGuard {
            session: Arc::clone(self),
            armed: true,
        })
    }

    #[cfg(feature = "pyo3")]
    fn take_close_backing_on_last_copy_cleanup(&self) -> (bool, Option<SessionBacking>) {
        let mut guard = self.lock_inner();
        guard.copy_cleanup_tasks = guard.copy_cleanup_tasks.saturating_sub(1);
        if guard.has_copy_cleanup() {
            return (false, None);
        }
        if guard.close_after_inflight
            && !guard.active_copy
            && !guard.portal_cleanup_inflight
            && !guard.closing_inflight
            && matches!(guard.state, SessionState::Ready(_))
        {
            guard.close_after_inflight = false;
            guard.closing_inflight = true;
            guard.pinned_owner = None;
            guard.ambient_cancel_failed = false;
            let next_gen = guard.next_generation;
            let prev = std::mem::replace(
                &mut guard.state,
                SessionState::Closed {
                    generation: next_gen,
                },
            );
            if let SessionState::Ready(mut backing) = prev {
                if guard.retire_pending {
                    backing.mark_retire();
                }
                guard.state = SessionState::Closed {
                    generation: backing.generation(),
                };
                return (true, Some(backing));
            }
        }
        (true, None)
    }

    #[cfg(feature = "pyo3")]
    pub(super) async fn finish_copy_task_cleanup_async(&self) {
        let (last_done, close_backing) = self.take_close_backing_on_last_copy_cleanup();
        if let Some(b) = close_backing {
            let _ = tokio::time::timeout(self.shared.config.connect_timeout, b.close()).await;
            let mut guard = self.lock_inner();
            guard.closing_inflight = false;
        }
        if last_done {
            self.shared.inflight_done_notify.notify_waiters();
        }
    }

    #[cfg(feature = "pyo3")]
    pub(super) fn finish_copy_task_cleanup_sync(&self) {
        let (last_done, close_backing) = self.take_close_backing_on_last_copy_cleanup();
        if let Some(b) = close_backing {
            let timeout = self.shared.config.connect_timeout;
            let shared = Arc::clone(&self.shared);
            let cleanup = async move {
                let _ = tokio::time::timeout(timeout, b.close()).await;
                {
                    let mut guard = shared.lock_inner();
                    guard.closing_inflight = false;
                }
                shared.inflight_done_notify.notify_waiters();
            };
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(cleanup);
            } else {
                vertebra_db::runtime::db_runtime_handle().spawn(cleanup);
            }
        } else if last_done {
            self.shared.inflight_done_notify.notify_waiters();
        }
    }

    async fn wait_cleanup_if_needed(
        &self,
        wait_cancelling_inflight: bool,
        pre_cancel_gen: Option<OperationGeneration>,
    ) {
        let deadline = Instant::now() + self.cleanup_wait_budget();
        loop {
            if Instant::now() >= deadline {
                break;
            }
            let wait_fut = {
                let notify_arc = Arc::clone(&self.shared.inflight_done_notify);
                let guard = self.lock_inner();
                if let Some(op_gen) = pre_cancel_gen
                    && guard.pre_cancelled_generations.contains(&op_gen.0)
                {
                    None
                } else {
                    let cancelling_inflight = wait_cancelling_inflight
                        && !guard.active_copy
                        && guard.active_portal.is_none()
                        && matches!(guard.state, SessionState::InFlight { .. })
                        && (guard.retire_pending
                            || guard.ambient_cancel_failed
                            || guard.active_op.as_ref().is_some_and(|op| op.cancel_claimed));
                    if !guard.portal_cleanup_inflight
                        && !guard.has_copy_cleanup()
                        && !guard.closing_inflight
                        && !cancelling_inflight
                    {
                        None
                    } else {
                        let notified = notify_arc.notified_owned();
                        let mut pinned = Box::pin(notified);
                        pinned.as_mut().enable();
                        Some(pinned)
                    }
                }
            };
            let Some(pinned) = wait_fut else {
                break;
            };
            if tokio::time::timeout_at(deadline, pinned).await.is_err() {
                break;
            }
        }
    }

    pub(crate) async fn wait_close_inflight(
        &self,
        mut pending: std::pin::Pin<Box<tokio::sync::futures::OwnedNotified>>,
    ) {
        let deadline = Instant::now() + self.cleanup_wait_budget();
        loop {
            if Instant::now() >= deadline {
                break;
            }
            if tokio::time::timeout_at(deadline, &mut pending)
                .await
                .is_err()
            {
                break;
            }
            let next_step = {
                let notify_arc = Arc::clone(&self.shared.inflight_done_notify);
                let mut guard = self.lock_inner();
                let still_busy = guard.portal_cleanup_inflight
                    || guard.has_copy_cleanup()
                    || guard.closing_inflight
                    || matches!(guard.state, SessionState::InFlight { .. });
                if still_busy {
                    let notified = notify_arc.notified_owned();
                    let mut pinned = Box::pin(notified);
                    pinned.as_mut().enable();
                    Ok(pinned)
                } else if matches!(guard.state, SessionState::Ready(_)) {
                    guard.close_after_inflight = false;
                    guard.closing_inflight = true;
                    guard.pinned_owner = None;
                    guard.ambient_cancel_failed = false;
                    let next_gen = guard.next_generation;
                    let prev = std::mem::replace(
                        &mut guard.state,
                        SessionState::Closed {
                            generation: next_gen,
                        },
                    );
                    if let SessionState::Ready(mut backing) = prev {
                        if guard.retire_pending {
                            backing.mark_retire();
                        }
                        guard.state = SessionState::Closed {
                            generation: backing.generation(),
                        };
                        Err(Some(backing))
                    } else {
                        guard.closing_inflight = false;
                        Err(None)
                    }
                } else {
                    guard.close_after_inflight = false;
                    Err(None)
                }
            };
            match next_step {
                Ok(next_pinned) => {
                    pending = next_pinned;
                }
                Err(Some(backing)) => {
                    let _ =
                        tokio::time::timeout(self.shared.config.connect_timeout, backing.close())
                            .await;
                    {
                        let mut guard = self.lock_inner();
                        guard.closing_inflight = false;
                    }
                    self.shared.inflight_done_notify.notify_waiters();
                    break;
                }
                Err(None) => break,
            }
        }
    }

    /// Synchronously validate that ordinary operation reservation can proceed without an active
    /// portal or pipeline scope (used to reject invalid arguments before starting reservation state).
    pub fn ensure_ordinary_reservable(&self) -> Result<(), PostgresError> {
        let guard = self.lock_inner();
        if guard.active_portal.is_some() && !guard.portal_cleanup_inflight {
            return Err(PostgresError::Interface(
                "cannot execute operation while a Portal is active on this session".to_string(),
            ));
        }
        if guard.active_copy && !guard.has_copy_cleanup() {
            return Err(PostgresError::Interface(
                "cannot execute operation while a COPY stream is active on this session"
                    .to_string(),
            ));
        }
        if guard.active_pipeline.is_some() {
            return Err(PostgresError::Interface(
                "cannot execute ordinary session operation while a pipeline scope is active"
                    .to_string(),
            ));
        }
        Ok(())
    }

    /// Synchronously claim `op_gen` inside a Python `asyncio.Future` cancellation callback and spawn
    /// a fresh-socket `CancelRequest` only when `op_gen` is currently in flight on the wire.
    pub fn trigger_async_cancel(&self, op_gen: OperationGeneration) {
        if let super::cancel::SessionCancelClaim::Send { key, hook } =
            Self::claim_cancel_on_shared(&self.shared, Some(op_gen))
        {
            let config = self.shared.config.clone();
            let connector = Arc::clone(&self.shared.cloud_connector);
            let deadline = Instant::now() + config.connect_timeout;
            vertebra_db::runtime::db_runtime_handle().spawn(async move {
                let _ = super::cancel::send_cancel_request_until(
                    &config, &connector, &key, deadline, hook,
                )
                .await;
            });
        }
    }

    /// Return `true` only when an authenticated [`PostgresConnection`] has been published.
    pub fn is_ready(&self) -> bool {
        let guard = self.lock_inner();
        matches!(
            guard.state,
            SessionState::Ready(ref b) if !b.is_closed()
        ) || (matches!(guard.state, SessionState::InFlight { .. }) && !guard.close_after_inflight)
    }

    /// Return `true` when the session is not currently active (`Disconnected`, `Connecting`, or `Closed`), matching Python `client.closed`.
    pub fn is_client_closed(&self) -> bool {
        !self.is_ready()
    }

    /// Return `true` when the session is in the terminal or post-failure `Closed` state.
    pub fn is_closed(&self) -> bool {
        let guard = self.lock_inner();
        match &guard.state {
            SessionState::Closed { .. } => true,
            SessionState::Ready(b) => b.is_closed(),
            SessionState::InFlight { .. } => guard.close_after_inflight,
            _ => false,
        }
    }

    /// Return the current or most recent connection generation (`0` before the first connect attempt).
    pub fn generation(&self) -> u64 {
        let guard = self.lock_inner();
        match &guard.state {
            SessionState::Disconnected => guard.next_generation,
            SessionState::Connecting { generation }
            | SessionState::InFlight { generation }
            | SessionState::Closed { generation } => *generation,
            SessionState::Ready(conn) => conn.generation(),
        }
    }

    /// Return the most recently synchronized [`TransactionStatus`].
    pub fn transaction_status(&self) -> TransactionStatus {
        let guard = self.lock_inner();
        match &guard.state {
            SessionState::Ready(conn) => conn.transaction_status(),
            _ => guard.last_transaction_status,
        }
    }

    /// Return a cloned snapshot of retained `ParameterStatus` entries.
    pub fn parameters(&self) -> BTreeMap<String, String> {
        let guard = self.lock_inner();
        match &guard.state {
            SessionState::Ready(conn) => conn.parameters.clone(),
            _ => guard.parameters.clone(),
        }
    }

    /// Return `true` when the active session advertised CockroachDB `crdb_version` in `ParameterStatus`.
    pub fn is_cockroachdb(&self) -> bool {
        let guard = self.lock_inner();
        if guard.state.is_cockroachdb() {
            return true;
        }
        matches!(
            guard.state,
            SessionState::InFlight { .. } | SessionState::Closed { .. }
        ) && guard.parameters.contains_key("crdb_version")
    }

    /// Mutably borrow the established [`PostgresConnection`] if `Ready` and uniquely owned.
    pub fn connection_mut(&mut self) -> Option<&mut PostgresConnection> {
        let shared = Arc::get_mut(&mut self.shared)?;
        let inner = shared.inner_mut();
        if inner.active_pipeline.is_some() || inner.active_portal.is_some() || inner.active_copy {
            return None;
        }
        match &mut inner.state {
            SessionState::Ready(backing) => Some(&mut **backing),
            _ => None,
        }
    }

    /// Begin a new connection attempt, returning a drop-safe [`ConnectAttempt`].
    pub fn begin_connect(&mut self) -> Result<ConnectAttempt<'_>, PostgresError> {
        let generation = {
            let mut guard = self.lock_inner();
            if matches!(
                guard.state,
                SessionState::Ready(_)
                    | SessionState::InFlight { .. }
                    | SessionState::Connecting { .. }
            ) {
                return Err(PostgresError::Interface(
                    "cannot call connect on an already connected or connecting SessionHandle"
                        .to_string(),
                ));
            }
            guard.next_generation = guard.next_generation.saturating_add(1);
            let generation = guard.next_generation;
            guard.state = SessionState::Connecting { generation };
            guard.retire_pending = false;
            guard.ambient_cancel_failed = false;
            guard.active_pipeline = None;
            generation
        };
        let deadline = Instant::now() + self.shared.config.connect_timeout;
        Ok(ConnectAttempt {
            pending: PendingSession {
                handle: Some(self),
                generation,
            },
            deadline,
        })
    }

    /// Establish a session under the single `connect_timeout` deadline.
    pub async fn connect(&mut self) -> Result<&mut PostgresConnection, PostgresError> {
        let attempt = self.begin_connect()?;
        attempt.run().await
    }

    /// Close the active connection (sending `Terminate` once if direct `Ready`, or releasing if pooled) and mark `Closed`.
    pub async fn close(&mut self) -> Result<(), PostgresError> {
        self.close_shared().await
    }

    /// Close the session on a shared handle, awaiting bounded in-flight drain/retirement when a cancelled task is cleaning up.
    pub async fn close_shared(&self) -> Result<(), PostgresError> {
        match self.begin_close_action()? {
            CloseAction::Immediate(Some(backing)) => backing.close().await,
            CloseAction::Immediate(None) => Ok(()),
            CloseAction::WaitInFlight(notified) => {
                self.wait_close_inflight(notified).await;
                Ok(())
            }
        }
    }

    /// Reserve a startup transition (`Disconnected -> Connecting`) on an `Arc<SessionHandle>`, return `AlreadyReady` if `Ready`, or reject `Connecting`/`Closed`.
    pub fn begin_client_connect(self: &Arc<Self>) -> Result<ClientBeginConnect, PostgresError> {
        let mut guard = self.lock_inner();
        match guard.state {
            SessionState::Disconnected => {
                guard.next_generation = guard.next_generation.saturating_add(1);
                let generation = guard.next_generation;
                guard.state = SessionState::Connecting { generation };
                let deadline = Instant::now() + self.shared.config.connect_timeout;
                Ok(ClientBeginConnect::Attempt(ClientConnectAttempt {
                    session: Some(Arc::clone(self)),
                    generation,
                    deadline,
                }))
            }
            SessionState::Ready(ref b) if !b.is_closed() => Ok(ClientBeginConnect::AlreadyReady),
            SessionState::InFlight { .. } if !guard.close_after_inflight => {
                Ok(ClientBeginConnect::AlreadyReady)
            }
            SessionState::Connecting { .. } => Err(PostgresError::Interface(
                "connection attempt is already in progress".to_string(),
            )),
            SessionState::Ready(_)
            | SessionState::InFlight { .. }
            | SessionState::Closed { .. } => Err(PostgresError::Interface(
                "cannot connect a closed client".to_string(),
            )),
        }
    }

    pub(crate) fn begin_close_action(&self) -> Result<CloseAction, PostgresError> {
        let notify_arc = Arc::clone(&self.shared.inflight_done_notify);
        let mut guard = self.lock_inner();
        if guard.portal_cleanup_inflight || guard.has_copy_cleanup() || guard.closing_inflight {
            guard.close_after_inflight = true;
            let notified = notify_arc.notified_owned();
            let mut pinned = Box::pin(notified);
            pinned.as_mut().enable();
            return Ok(CloseAction::WaitInFlight(pinned));
        }
        if guard.active_copy && !guard.retire_pending {
            return Err(PostgresError::Interface(
                "cannot close session while a COPY stream is active".to_string(),
            ));
        }
        if guard.active_portal.is_some() && !guard.retire_pending {
            return Err(PostgresError::Interface(
                "cannot close session while a Portal is active".to_string(),
            ));
        }
        if guard.active_pipeline.is_some() && !guard.retire_pending {
            return Err(PostgresError::Interface(
                "cannot close session while a pipeline scope is active".to_string(),
            ));
        }
        match guard.state {
            SessionState::Connecting { .. } => Err(PostgresError::Interface(
                "cannot close client while an operation or connect is in progress".to_string(),
            )),
            SessionState::InFlight { .. } => {
                let cancelling = guard.retire_pending
                    || guard.closing_inflight
                    || guard.active_op.as_ref().is_some_and(|op| op.cancel_claimed);
                if !cancelling {
                    return Err(PostgresError::Interface(
                        "cannot close client while an operation or connect is in progress"
                            .to_string(),
                    ));
                }
                guard.close_after_inflight = true;
                let notified = notify_arc.notified_owned();
                let mut pinned = Box::pin(notified);
                pinned.as_mut().enable();
                Ok(CloseAction::WaitInFlight(pinned))
            }
            SessionState::Disconnected => {
                let generation = guard.next_generation;
                guard.state = SessionState::Closed { generation };
                Ok(CloseAction::Immediate(None))
            }
            SessionState::Closed { .. } => Ok(CloseAction::Immediate(None)),
            SessionState::Ready(_) => {
                if guard.active_pipeline.is_some() {
                    return Err(PostgresError::Interface(
                        "cannot close session while a pipeline scope is active".to_string(),
                    ));
                }
                let next_gen = guard.next_generation;
                let prev = std::mem::replace(
                    &mut guard.state,
                    SessionState::Closed {
                        generation: next_gen,
                    },
                );
                guard.pinned_owner = None;
                guard.ambient_cancel_failed = false;
                if let SessionState::Ready(mut backing) = prev {
                    if guard.retire_pending {
                        backing.mark_retire();
                    }
                    guard.state = SessionState::Closed {
                        generation: backing.generation(),
                    };
                    Ok(CloseAction::Immediate(Some(backing)))
                } else {
                    unreachable!("checked Ready")
                }
            }
        }
    }

    /// Synchronously transition to `Closed` and extract any live [`SessionBacking`] for shutdown or pool return.
    pub fn begin_close(&self) -> Result<Option<SessionBacking>, PostgresError> {
        let mut guard = self.lock_inner();
        if guard.active_portal.is_some() {
            return Err(PostgresError::Interface(
                "cannot close session while a Portal is active".to_string(),
            ));
        }
        if guard.active_copy {
            return Err(PostgresError::Interface(
                "cannot close session while a COPY stream is active".to_string(),
            ));
        }
        if guard.active_pipeline.is_some() {
            return Err(PostgresError::Interface(
                "cannot close session while a pipeline scope is active".to_string(),
            ));
        }
        match guard.state {
            SessionState::Connecting { .. } | SessionState::InFlight { .. } => {
                Err(PostgresError::Interface(
                    "cannot close client while an operation or connect is in progress".to_string(),
                ))
            }
            SessionState::Disconnected => {
                let generation = guard.next_generation;
                guard.state = SessionState::Closed { generation };
                Ok(None)
            }
            SessionState::Closed { .. } => Ok(None),
            SessionState::Ready(_) => {
                let next_gen = guard.next_generation;
                let prev = std::mem::replace(
                    &mut guard.state,
                    SessionState::Closed {
                        generation: next_gen,
                    },
                );
                guard.pinned_owner = None;
                guard.ambient_cancel_failed = false;
                if let SessionState::Ready(mut backing) = prev {
                    if guard.retire_pending {
                        backing.mark_retire();
                    }
                    guard.state = SessionState::Closed {
                        generation: backing.generation(),
                    };
                    Ok(Some(backing))
                } else {
                    unreachable!("checked Ready")
                }
            }
        }
    }

    fn validate_pinned_owner(
        guard: &SessionInner,
        owner: Option<TransactionOwner>,
    ) -> Result<(), PostgresError> {
        if let Some(pinned) = guard.pinned_owner {
            match owner {
                Some(req) if req == pinned => Ok(()),
                Some(_) => Err(PostgresError::Interface(
                    "session is pinned by another TransactionOwner".to_string(),
                )),
                None if pinned.id != 0 => Err(PostgresError::Interface(
                    "session is pinned by an explicit TransactionOwner".to_string(),
                )),
                None => Ok(()),
            }
        } else if let Some(req) = owner
            && let SessionState::Ready(ref b) = guard.state
            && req.generation != b.generation()
        {
            Err(PostgresError::Interface(format!(
                "TransactionOwner generation {} does not match session generation {}",
                req.generation,
                b.generation()
            )))
        } else {
            Ok(())
        }
    }

    pub(crate) async fn run_cancellable_operation<T, F>(
        &self,
        op_gen: OperationGeneration,
        access: SessionAccess,
        owner: Option<TransactionOwner>,
        f: F,
    ) -> Result<T, PostgresError>
    where
        F: for<'c> FnOnce(
            &'c mut PostgresConnection,
            &'c mut OperationMeta,
        )
            -> vertebra_db::connection::BoxFuture<'c, Result<T, PostgresError>>,
    {
        self.wait_cleanup_if_needed(
            matches!(access, SessionAccess::RollbackAllowed),
            Some(op_gen),
        )
        .await;
        let (backing, mut meta, cancel_notify) = {
            let mut guard = self.lock_inner();
            guard.reserved_generations.remove(&op_gen.0);
            if guard.pre_cancelled_generations.remove(&op_gen.0) {
                return Err(PostgresError::Interface(
                    "operation was cancelled before wire submission".to_string(),
                ));
            }
            if guard.active_portal.is_some() {
                return Err(PostgresError::Interface(
                    "cannot execute operation while a Portal is active on this session".to_string(),
                ));
            }
            if guard.active_copy {
                return Err(PostgresError::Interface(
                    "cannot execute operation while a COPY stream is active on this session"
                        .to_string(),
                ));
            }
            match access {
                SessionAccess::Ordinary => {
                    if guard.active_pipeline.is_some() {
                        return Err(PostgresError::Interface(
                            "cannot execute ordinary session operation while a pipeline scope is active"
                                .to_string(),
                        ));
                    }
                    if matches!(guard.state, SessionState::InFlight { .. }) {
                        return Err(PostgresError::Interface(
                            "another operation is already in flight on this session".to_string(),
                        ));
                    }
                    if guard.ambient_cancel_failed {
                        return Err(PostgresError::Interface(
                            "ambient transaction failed due to cancellation; call rollback() first"
                                .to_string(),
                        ));
                    }
                    Self::validate_pinned_owner(&guard, owner)?;
                }
                SessionAccess::RollbackAllowed => {
                    if guard.active_pipeline.is_some() {
                        return Err(PostgresError::Interface(
                            "cannot execute raw rollback while a pipeline scope is active"
                                .to_string(),
                        ));
                    }
                    Self::validate_pinned_owner(&guard, owner)?;
                }
                SessionAccess::Pipeline(token) => {
                    let Some(ref active) = guard.active_pipeline else {
                        return Err(PostgresError::Interface(
                            "no active pipeline scope on this session".to_string(),
                        ));
                    };
                    if active.token != token {
                        return Err(PostgresError::Interface(format!(
                            "pipeline scope token {} does not match active scope {}",
                            token.0, active.token.0
                        )));
                    }
                }
                SessionAccess::Portal | SessionAccess::ForcedCleanup => {
                    return Err(PostgresError::Interface(
                        "invalid direct SessionAccess entry".to_string(),
                    ));
                }
            }

            let allow_closed_cleanup = matches!(access, SessionAccess::Pipeline(_))
                || (matches!(access, SessionAccess::RollbackAllowed)
                    && (guard.ambient_cancel_failed || guard.retire_pending));

            match guard.state {
                SessionState::Ready(_) => {
                    let next_gen = guard.next_generation;
                    let prev = std::mem::replace(
                        &mut guard.state,
                        SessionState::InFlight {
                            generation: next_gen,
                        },
                    );
                    let SessionState::Ready(backing) = prev else {
                        unreachable!("checked Ready")
                    };
                    if backing.is_closed() && !allow_closed_cleanup {
                        if matches!(backing, SessionBacking::Pooled(_)) {
                            guard.state = SessionState::Ready(backing);
                        } else {
                            guard.state = SessionState::Closed {
                                generation: backing.generation(),
                            };
                        }
                        return Err(PostgresError::Interface(
                            "session connection is closed".to_string(),
                        ));
                    }
                    let conn_gen = backing.generation();
                    let had_ambient_tx = if let Some(ref pipe) = guard.active_pipeline {
                        pipe.had_ambient_tx
                    } else if matches!(access, SessionAccess::RollbackAllowed) {
                        false
                    } else {
                        backing.transaction_status() != TransactionStatus::Idle
                    };
                    let meta = OperationMeta {
                        next_pipeline_token: guard.next_pipeline_token.saturating_add(1),
                        pre_pinned_owner: guard.pinned_owner,
                        install_pipeline_scope: None,
                        pipeline_already_submitted: guard
                            .active_pipeline
                            .as_ref()
                            .is_some_and(|p| p.submitted),
                        pipeline_already_failed: guard
                            .active_pipeline
                            .as_ref()
                            .is_some_and(|p| p.failed),
                        mark_pipeline_submitted: false,
                        mark_pipeline_failed: None,
                        finish_pipeline_scope: if matches!(access, SessionAccess::Pipeline(_)) {
                            guard.active_pipeline.clone()
                        } else {
                            None
                        },
                        clear_pipeline_scope: None,
                        retire_pending: guard.retire_pending,
                        ambient_cancel_failed: guard.ambient_cancel_failed,
                        force_retire_now: false,
                        cleanup_deadline: None,
                        clear_ambient_cancel_failed: matches!(
                            access,
                            SessionAccess::RollbackAllowed
                        ),
                        pin_owner_on_ok: None,
                        install_portal_on_ok: None,
                        rereserve_op_gen_on_ok: false,
                    };
                    let cancel_notify = Arc::new(tokio::sync::Notify::new());
                    guard.active_op = Some(ActiveOpState {
                        op_gen,
                        key: backing.cancel_key.clone(),
                        had_ambient_tx,
                        cancel_claimed: false,
                        retire_on_finish: guard.retire_pending,
                        cancel_notify: Arc::clone(&cancel_notify),
                    });
                    guard.state = SessionState::InFlight {
                        generation: conn_gen,
                    };
                    (backing, meta, cancel_notify)
                }
                SessionState::InFlight { .. } => {
                    return Err(PostgresError::Interface(
                        "another operation is already in flight on this session".to_string(),
                    ));
                }
                SessionState::Connecting { .. } => {
                    return Err(PostgresError::Interface(
                        "session connection is still in progress".to_string(),
                    ));
                }
                SessionState::Disconnected | SessionState::Closed { .. } => {
                    return Err(PostgresError::Interface(
                        "session is not connected".to_string(),
                    ));
                }
            }
        };

        let mut drop_guard = InFlightDropGuard {
            shared: &self.shared,
            backing: Some(backing),
            disarmed: false,
        };
        let connect_timeout = self.shared.config.connect_timeout;

        let timed_res = {
            let conn: &mut PostgresConnection = drop_guard
                .backing
                .as_mut()
                .expect("InFlightDropGuard holds backing");
            let mut op_fut = f(conn, &mut meta);
            let cancel_drain_timeout = async {
                cancel_notify.notified().await;
                tokio::time::sleep(connect_timeout).await;
            };
            tokio::pin!(cancel_drain_timeout);
            tokio::select! {
                biased;
                res = &mut op_fut => Ok(res),
                () = &mut cancel_drain_timeout => Err(()),
            }
        };

        drop_guard.disarmed = true;
        let mut backing = drop_guard
            .backing
            .take()
            .expect("InFlightDropGuard disarmed with backing");

        let mut result = match timed_res {
            Ok(res) => res,
            Err(()) => {
                backing.mark_closed();
                Err(PostgresError::Operational(
                    "cancelled PostgreSQL operation timed out while draining wire response"
                        .to_string(),
                ))
            }
        };

        if backing.exchange_state != ExchangeState::Idle {
            backing.mark_closed();
        }

        let (retire_socket_now, close_after_first) = {
            let mut guard = self.lock_inner();
            let op_state = guard.active_op.take();
            let op_cancel_claimed = op_state.as_ref().is_some_and(|op| op.cancel_claimed);
            let op_retire = op_state.as_ref().is_some_and(|op| op.retire_on_finish);

            guard.parameters = backing.parameters.clone();
            guard.last_transaction_status = backing.transaction_status();

            if meta.clear_ambient_cancel_failed {
                guard.ambient_cancel_failed = false;
            }

            if let Some((_had_ambient, prev_owner)) = meta.clear_pipeline_scope.take() {
                guard.active_pipeline = None;
                if backing.transaction_status() == TransactionStatus::Idle
                    && !guard.ambient_cancel_failed
                {
                    guard.pinned_owner = None;
                } else {
                    guard.pinned_owner = prev_owner;
                }
            } else if result.is_ok()
                && let Some(mut installed) = meta.install_pipeline_scope.take()
            {
                if op_cancel_claimed || guard.retire_pending {
                    installed.failed = true;
                }
                guard.next_pipeline_token = installed.token.0;
                guard.pinned_owner = Some(installed.scope.owner);
                guard.active_pipeline = Some(installed);
            } else if let Some(ref mut active) = guard.active_pipeline {
                if meta.mark_pipeline_submitted {
                    active.submitted = true;
                }
                if let Some(err) = meta.mark_pipeline_failed.take() {
                    active.failed = true;
                    if active.primary_error.is_none() {
                        active.primary_error = Some(err);
                    }
                }
                if op_cancel_claimed {
                    active.failed = true;
                }
            }

            if result.is_ok()
                && let Some((portal_owner, portal_name)) = meta.install_portal_on_ok.take()
            {
                if !op_cancel_claimed && !guard.retire_pending {
                    guard.active_portal = Some((portal_owner, portal_name));
                    if guard.pinned_owner.is_none() {
                        guard.pinned_owner = Some(portal_owner);
                    }
                }
            } else if result.is_ok()
                && let Some(pin) = meta.pin_owner_on_ok
            {
                guard.pinned_owner = Some(pin);
            } else if backing.transaction_status() == TransactionStatus::Idle
                && guard.active_portal.is_none()
                && guard.active_pipeline.is_none()
                && !guard.ambient_cancel_failed
            {
                guard.pinned_owner = None;
            }

            let retire_requested = guard.retire_pending || op_retire || meta.force_retire_now;
            if retire_requested {
                guard.retire_pending = true;
                backing.mark_retire();
            }
            if meta.rereserve_op_gen_on_ok && result.is_ok() {
                if op_cancel_claimed
                    || retire_requested
                    || guard.close_after_inflight
                    || backing.is_closed()
                {
                    result = Err(PostgresError::Operational(
                        "COPY FROM Arrow was cancelled during target catalog discovery".to_string(),
                    ));
                } else {
                    guard.reserved_generations.insert(op_gen.0);
                }
            }

            let still_in_pipeline = guard.active_pipeline.is_some();
            let still_ambient_failed = guard.ambient_cancel_failed;
            let retire_socket_now = retire_requested
                && !still_in_pipeline
                && (!still_ambient_failed
                    || backing.is_closed()
                    || meta.cleanup_deadline.is_some());

            if retire_socket_now || guard.close_after_inflight {
                guard.closing_inflight = true;
            }
            (retire_socket_now, guard.close_after_inflight)
        };

        if retire_socket_now {
            if let Some(cleanup_dl) = meta.cleanup_deadline {
                if Instant::now() < cleanup_dl {
                    let _ =
                        tokio::time::timeout_at(cleanup_dl, backing.retire_physical_socket()).await;
                } else {
                    let _ = tokio::time::timeout(
                        Duration::from_millis(5),
                        backing.retire_physical_socket(),
                    )
                    .await;
                }
            } else {
                let _ =
                    tokio::time::timeout(connect_timeout, backing.retire_physical_socket()).await;
            }
        }

        let close_lease_now = close_after_first || {
            let guard = self.lock_inner();
            guard.close_after_inflight
        };

        let mut remaining_backing = Some(backing);
        if close_lease_now && let Some(b) = remaining_backing.take() {
            let _ = tokio::time::timeout(connect_timeout, b.close()).await;
        }

        let late_close_backing = {
            let mut guard = self.lock_inner();
            guard.closing_inflight = false;
            let final_close = guard.close_after_inflight || remaining_backing.is_none();
            guard.close_after_inflight = false;

            let late_res = match remaining_backing.take() {
                None => {
                    guard.pinned_owner = None;
                    guard.active_pipeline = None;
                    guard.ambient_cancel_failed = false;
                    let generation = guard.next_generation;
                    guard.state = SessionState::Closed { generation };
                    None
                }
                Some(b) if final_close => {
                    let generation = b.generation();
                    guard.pinned_owner = None;
                    guard.active_pipeline = None;
                    guard.ambient_cancel_failed = false;
                    guard.state = SessionState::Closed { generation };
                    Some(b)
                }
                Some(SessionBacking::Direct(c))
                    if c.is_closed()
                        && !guard.ambient_cancel_failed
                        && guard.active_pipeline.is_none() =>
                {
                    let generation = c.generation();
                    guard.pinned_owner = None;
                    guard.state = SessionState::Closed { generation };
                    None
                }
                Some(b) => {
                    guard.state = SessionState::Ready(b);
                    None
                }
            };
            if meta.rereserve_op_gen_on_ok && !matches!(guard.state, SessionState::Ready(_)) {
                guard.reserved_generations.remove(&op_gen.0);
                guard.pre_cancelled_generations.remove(&op_gen.0);
                if result.is_ok() {
                    result = Err(PostgresError::Interface(
                        "session connection is closed".to_string(),
                    ));
                }
            }
            late_res
        };
        if let Some(b) = late_close_backing {
            let _ = tokio::time::timeout(connect_timeout, b.close()).await;
        }
        self.shared.inflight_done_notify.notify_waiters();
        result
    }

    /// Reserve exclusive operation ownership without holding a `Mutex` across `.await`.
    pub(crate) async fn acquire_operation(
        &self,
    ) -> Result<SessionOperationGuard<'_>, PostgresError> {
        self.acquire_operation_for(None).await
    }

    /// Reserve exclusive operation ownership for a specific [`TransactionOwner`] (or default unpinned caller).
    pub(crate) async fn acquire_operation_for(
        &self,
        owner: Option<TransactionOwner>,
    ) -> Result<SessionOperationGuard<'_>, PostgresError> {
        self.wait_cleanup_if_needed(false, None).await;
        let mut guard = self.lock_inner();
        if guard.active_portal.is_some() {
            return Err(PostgresError::Interface(
                "cannot execute operation while a Portal is active on this session".to_string(),
            ));
        }
        if guard.active_copy {
            return Err(PostgresError::Interface(
                "cannot execute operation while a COPY stream is active on this session"
                    .to_string(),
            ));
        }
        if guard.active_pipeline.is_some() {
            return Err(PostgresError::Interface(
                "cannot execute ordinary session operation while a pipeline scope is active"
                    .to_string(),
            ));
        }
        if matches!(guard.state, SessionState::InFlight { .. }) {
            return Err(PostgresError::Interface(
                "another operation is already in flight on this session".to_string(),
            ));
        }
        if guard.ambient_cancel_failed {
            return Err(PostgresError::Interface(
                "ambient transaction failed due to cancellation; call rollback() first".to_string(),
            ));
        }
        Self::validate_pinned_owner(&guard, owner)?;

        match guard.state {
            SessionState::Ready(_) => {
                let generation = guard.next_generation;
                let prev =
                    std::mem::replace(&mut guard.state, SessionState::InFlight { generation });
                if let SessionState::Ready(backing) = prev {
                    if backing.is_closed() {
                        if matches!(backing, SessionBacking::Pooled(_)) {
                            guard.state = SessionState::Ready(backing);
                        } else {
                            guard.state = SessionState::Closed {
                                generation: backing.generation(),
                            };
                        }
                        return Err(PostgresError::Interface(
                            "session connection is closed".to_string(),
                        ));
                    }
                    guard.state = SessionState::InFlight {
                        generation: backing.generation(),
                    };
                    Ok(SessionOperationGuard {
                        handle: self,
                        backing: Some(backing),
                        portal_mode: false,
                    })
                } else {
                    unreachable!("checked Ready")
                }
            }
            SessionState::InFlight { .. } => Err(PostgresError::Interface(
                "another operation is already in flight on this session".to_string(),
            )),
            SessionState::Connecting { .. } => Err(PostgresError::Interface(
                "session connection is still in progress".to_string(),
            )),
            SessionState::Disconnected | SessionState::Closed { .. } => Err(
                PostgresError::Interface("session is not connected".to_string()),
            ),
        }
    }

    /// Reserve exclusive operation ownership for the active [`Portal`] identified by `(owner, portal_name)`.
    pub(crate) async fn acquire_portal_operation(
        &self,
        owner: TransactionOwner,
        portal_name: &str,
    ) -> Result<SessionOperationGuard<'_>, PostgresError> {
        self.acquire_portal_operation_with_generation(None, owner, portal_name, false)
            .await
            .map(|(g, _)| g)
    }

    pub(crate) async fn acquire_portal_operation_with_generation(
        &self,
        fenced_op_gen: Option<OperationGeneration>,
        owner: TransactionOwner,
        portal_name: &str,
        had_caller_ambient_tx: bool,
    ) -> Result<(SessionOperationGuard<'_>, Arc<tokio::sync::Notify>), PostgresError> {
        let _access = SessionAccess::Portal;
        let mut guard = self.lock_inner();
        if let Some(op_gen) = fenced_op_gen {
            guard.reserved_generations.remove(&op_gen.0);
            if guard.pre_cancelled_generations.remove(&op_gen.0) {
                return Err(PostgresError::Interface(
                    "portal operation was cancelled before wire submission".to_string(),
                ));
            }
        }
        if guard.active_pipeline.is_some() {
            return Err(PostgresError::Interface(
                "cannot execute portal operation while a pipeline scope is active".to_string(),
            ));
        }
        match &guard.active_portal {
            Some((active_owner, active_name))
                if *active_owner == owner && active_name == portal_name => {}
            _ => {
                return Err(PostgresError::Interface(format!(
                    "portal `{portal_name}` is not the active pinned portal on this session"
                )));
            }
        }
        match guard.state {
            SessionState::Ready(_) => {
                let generation = guard.next_generation;
                let prev =
                    std::mem::replace(&mut guard.state, SessionState::InFlight { generation });
                if let SessionState::Ready(backing) = prev {
                    if backing.is_closed() {
                        if matches!(backing, SessionBacking::Pooled(_)) {
                            guard.state = SessionState::Ready(backing);
                        } else {
                            guard.state = SessionState::Closed {
                                generation: backing.generation(),
                            };
                        }
                        return Err(PostgresError::Interface(
                            "session connection is closed".to_string(),
                        ));
                    }
                    let op_gen = match fenced_op_gen {
                        Some(g) => g,
                        None => {
                            guard.next_op_generation = guard.next_op_generation.saturating_add(1);
                            OperationGeneration(guard.next_op_generation)
                        }
                    };
                    let notify = Arc::new(tokio::sync::Notify::new());
                    guard.active_op = Some(ActiveOpState {
                        op_gen,
                        key: backing.cancel_key.clone(),
                        had_ambient_tx: had_caller_ambient_tx,
                        cancel_claimed: false,
                        retire_on_finish: guard.retire_pending,
                        cancel_notify: Arc::clone(&notify),
                    });
                    guard.state = SessionState::InFlight {
                        generation: backing.generation(),
                    };
                    Ok((
                        SessionOperationGuard {
                            handle: self,
                            backing: Some(backing),
                            portal_mode: true,
                        },
                        notify,
                    ))
                } else {
                    unreachable!("checked Ready")
                }
            }
            SessionState::InFlight { .. } => Err(PostgresError::Interface(
                "another operation is already in flight on this session".to_string(),
            )),
            _ => Err(PostgresError::Interface(
                "session is not connected".to_string(),
            )),
        }
    }

    pub(crate) fn begin_portal_drop_cleanup(&self, portal_name: &str, owner: TransactionOwner) {
        let mut guard = self.lock_inner();
        if matches!(
            &guard.active_portal,
            Some((active_owner, active_name)) if *active_owner == owner && active_name == portal_name
        ) {
            guard.portal_cleanup_inflight = true;
        }
    }

    pub(crate) async fn finish_portal_drop_cleanup(
        &self,
        portal_name: &str,
        owner: TransactionOwner,
    ) {
        let close_backing = {
            let mut guard = self.lock_inner();
            if let SessionState::Ready(ref mut backing) = guard.state {
                backing.unregister_portal_name(portal_name);
                guard.last_transaction_status = backing.transaction_status();
            }
            if matches!(
                &guard.active_portal,
                Some((active_owner, active_name)) if *active_owner == owner && active_name == portal_name
            ) {
                guard.active_portal = None;
                if guard.last_transaction_status == TransactionStatus::Idle
                    && !guard.ambient_cancel_failed
                {
                    guard.pinned_owner = None;
                } else if let Some(pinned) = guard.pinned_owner
                    && pinned == owner
                {
                    guard.pinned_owner = None;
                }
            }
            guard.portal_cleanup_inflight = false;
            if guard.close_after_inflight {
                guard.close_after_inflight = false;
                let next_gen = guard.next_generation;
                let prev = std::mem::replace(
                    &mut guard.state,
                    SessionState::Closed {
                        generation: next_gen,
                    },
                );
                if let SessionState::Ready(mut backing) = prev {
                    if guard.retire_pending {
                        backing.mark_retire();
                    }
                    guard.closing_inflight = true;
                    guard.pinned_owner = None;
                    guard.ambient_cancel_failed = false;
                    guard.state = SessionState::Closed {
                        generation: backing.generation(),
                    };
                    Some(backing)
                } else {
                    None
                }
            } else {
                None
            }
        };
        if let Some(b) = close_backing {
            let _ = tokio::time::timeout(self.shared.config.connect_timeout, b.close()).await;
            let mut guard = self.lock_inner();
            guard.closing_inflight = false;
        }
        self.shared.inflight_done_notify.notify_waiters();
    }

    /// Unpin an active [`Portal`] when it completes or closes.
    pub(crate) fn unpin_portal(&self, portal_name: &str, owner: TransactionOwner) {
        let mut guard = self.lock_inner();
        if let SessionState::Ready(ref mut backing) = guard.state {
            backing.unregister_portal_name(portal_name);
            guard.last_transaction_status = backing.transaction_status();
        }
        if matches!(
            &guard.active_portal,
            Some((active_owner, active_name)) if *active_owner == owner && active_name == portal_name
        ) {
            guard.active_portal = None;
            if guard.last_transaction_status == TransactionStatus::Idle
                && !guard.ambient_cancel_failed
            {
                guard.pinned_owner = None;
            } else if let Some(pinned) = guard.pinned_owner
                && pinned == owner
            {
                guard.pinned_owner = None;
            }
        }
    }

    /// Execute an async closure with exclusive access to `(&mut PostgresConnection, PoolerMode)`.
    pub async fn with_connection<F, Fut, T>(&self, f: F) -> Result<T, PostgresError>
    where
        F: FnOnce(&mut PostgresConnection, PoolerMode) -> Fut,
        Fut: std::future::Future<Output = Result<T, PostgresError>>,
    {
        let mut op = self.acquire_operation().await?;
        let conn = op.connection_mut();
        let mode = conn.pooler_capabilities.effective_mode;
        f(conn, mode).await
    }

    async fn run_tx_disposition(
        &self,
        op_gen: OperationGeneration,
        owner: Option<TransactionOwner>,
        cmd: TxDispositionCommand,
    ) -> Result<TransactionDisposition, PostgresError> {
        self.run_cancellable_operation(op_gen, SessionAccess::Ordinary, owner, move |conn, meta| {
            Box::pin(async move {
                match cmd {
                    TxDispositionCommand::Begin => {
                        let disp = conn.begin().await?;
                        if let Some(pin) = owner {
                            meta.pin_owner_on_ok = Some(pin);
                        }
                        Ok(disp)
                    }
                    TxDispositionCommand::Commit => conn.commit().await,
                    TxDispositionCommand::Savepoint(token) => conn.savepoint(token).await,
                    TxDispositionCommand::ReleaseSavepoint(token) => {
                        conn.release_savepoint(token).await
                    }
                    TxDispositionCommand::RollbackToSavepoint(token) => {
                        conn.rollback_to_savepoint(token).await
                    }
                }
            })
        })
        .await
    }

    async fn run_cockroach_restart_command(
        &self,
        owner: TransactionOwner,
        cmd: CockroachRestartCommand,
    ) -> Result<(), PostgresError> {
        let op_gen = self.reserve_operation_generation();
        self.run_cancellable_operation(
            op_gen,
            SessionAccess::Ordinary,
            Some(owner),
            move |conn, _meta| {
                Box::pin(async move {
                    match cmd {
                        CockroachRestartCommand::Savepoint => {
                            conn.savepoint_cockroach_restart().await
                        }
                        CockroachRestartCommand::Release => conn.release_cockroach_restart().await,
                        CockroachRestartCommand::RollbackTo => {
                            conn.rollback_to_cockroach_restart().await
                        }
                    }
                })
            },
        )
        .await
    }

    /// Start an explicit transaction (`BEGIN`) pinned to `owner`.
    pub async fn begin_as(
        &self,
        owner: TransactionOwner,
    ) -> Result<TransactionDisposition, PostgresError> {
        let op_gen = self.reserve_operation_generation();
        self.begin_as_with_generation(op_gen, Some(owner)).await
    }

    pub(crate) async fn begin_as_with_generation(
        &self,
        op_gen: OperationGeneration,
        owner: Option<TransactionOwner>,
    ) -> Result<TransactionDisposition, PostgresError> {
        self.run_tx_disposition(op_gen, owner, TxDispositionCommand::Begin)
            .await
    }

    /// Commit an active transaction (`COMMIT`) pinned to `owner`.
    pub async fn commit_as(
        &self,
        owner: TransactionOwner,
    ) -> Result<TransactionDisposition, PostgresError> {
        let op_gen = self.reserve_operation_generation();
        self.commit_as_with_generation(op_gen, Some(owner)).await
    }

    pub(crate) async fn commit_as_with_generation(
        &self,
        op_gen: OperationGeneration,
        owner: Option<TransactionOwner>,
    ) -> Result<TransactionDisposition, PostgresError> {
        self.run_tx_disposition(op_gen, owner, TxDispositionCommand::Commit)
            .await
    }

    /// Roll back an active transaction (`ROLLBACK`) pinned to `owner`.
    pub async fn rollback_as(
        &self,
        owner: TransactionOwner,
    ) -> Result<TransactionDisposition, PostgresError> {
        let op_gen = self.reserve_operation_generation();
        self.rollback_as_with_generation(op_gen, Some(owner)).await
    }

    /// Roll back the unpinned client transaction (`ROLLBACK`), clearing any ambient cancellation failure and retiring cancel-sent sockets.
    pub async fn rollback_client(&self) -> Result<TransactionDisposition, PostgresError> {
        let op_gen = self.reserve_operation_generation();
        self.rollback_as_with_generation(op_gen, None).await
    }

    pub(crate) async fn rollback_as_with_generation(
        &self,
        op_gen: OperationGeneration,
        owner: Option<TransactionOwner>,
    ) -> Result<TransactionDisposition, PostgresError> {
        self.run_cancellable_operation(
            op_gen,
            SessionAccess::RollbackAllowed,
            owner,
            |conn, meta| {
                Box::pin(async move {
                    if conn.is_closed() && (meta.ambient_cancel_failed || meta.retire_pending) {
                        meta.force_retire_now = true;
                        return Ok(TransactionDisposition::RolledBack);
                    }
                    if (meta.ambient_cancel_failed || meta.retire_pending)
                        && conn.transaction_status() == TransactionStatus::Idle
                    {
                        meta.force_retire_now = true;
                        return Ok(TransactionDisposition::RolledBack);
                    }
                    let res = conn.rollback().await;
                    if meta.ambient_cancel_failed || meta.retire_pending {
                        meta.force_retire_now = true;
                        if res.is_err() && meta.retire_pending {
                            conn.mark_closed();
                            return Ok(TransactionDisposition::RolledBack);
                        }
                    }
                    res
                })
            },
        )
        .await
    }

    /// Create a numeric savepoint (`SAVEPOINT vtb_sp_<token>`) under `owner`.
    pub async fn savepoint_as(
        &self,
        owner: TransactionOwner,
        token: u64,
    ) -> Result<TransactionDisposition, PostgresError> {
        let op_gen = self.reserve_operation_generation();
        self.savepoint_as_with_generation(op_gen, Some(owner), token)
            .await
    }

    pub(crate) async fn savepoint_as_with_generation(
        &self,
        op_gen: OperationGeneration,
        owner: Option<TransactionOwner>,
        token: u64,
    ) -> Result<TransactionDisposition, PostgresError> {
        self.run_tx_disposition(op_gen, owner, TxDispositionCommand::Savepoint(token))
            .await
    }

    /// Release a numeric savepoint (`RELEASE SAVEPOINT vtb_sp_<token>`) under `owner`.
    pub async fn release_savepoint_as(
        &self,
        owner: TransactionOwner,
        token: u64,
    ) -> Result<TransactionDisposition, PostgresError> {
        let op_gen = self.reserve_operation_generation();
        self.release_savepoint_as_with_generation(op_gen, Some(owner), token)
            .await
    }

    pub(crate) async fn release_savepoint_as_with_generation(
        &self,
        op_gen: OperationGeneration,
        owner: Option<TransactionOwner>,
        token: u64,
    ) -> Result<TransactionDisposition, PostgresError> {
        self.run_tx_disposition(op_gen, owner, TxDispositionCommand::ReleaseSavepoint(token))
            .await
    }

    /// Roll back to a numeric savepoint (`ROLLBACK TO SAVEPOINT vtb_sp_<token>`) under `owner`.
    pub async fn rollback_to_savepoint_as(
        &self,
        owner: TransactionOwner,
        token: u64,
    ) -> Result<TransactionDisposition, PostgresError> {
        let op_gen = self.reserve_operation_generation();
        self.rollback_to_savepoint_as_with_generation(op_gen, Some(owner), token)
            .await
    }

    pub(crate) async fn rollback_to_savepoint_as_with_generation(
        &self,
        op_gen: OperationGeneration,
        owner: Option<TransactionOwner>,
        token: u64,
    ) -> Result<TransactionDisposition, PostgresError> {
        self.run_tx_disposition(
            op_gen,
            owner,
            TxDispositionCommand::RollbackToSavepoint(token),
        )
        .await
    }

    /// Create the CockroachDB retry savepoint (`SAVEPOINT cockroach_restart`) under `owner`.
    pub async fn savepoint_cockroach_restart_as(
        &self,
        owner: TransactionOwner,
    ) -> Result<(), PostgresError> {
        self.run_cockroach_restart_command(owner, CockroachRestartCommand::Savepoint)
            .await
    }

    /// Release the CockroachDB retry savepoint (`RELEASE SAVEPOINT cockroach_restart`) under `owner`.
    pub async fn release_cockroach_restart_as(
        &self,
        owner: TransactionOwner,
    ) -> Result<(), PostgresError> {
        self.run_cockroach_restart_command(owner, CockroachRestartCommand::Release)
            .await
    }

    /// Roll back to the CockroachDB retry savepoint (`ROLLBACK TO SAVEPOINT cockroach_restart`) under `owner`.
    pub async fn rollback_to_cockroach_restart_as(
        &self,
        owner: TransactionOwner,
    ) -> Result<(), PostgresError> {
        self.run_cockroach_restart_command(owner, CockroachRestartCommand::RollbackTo)
            .await
    }

    pub(crate) async fn cleanup_deadline_expired_command(
        shared: &Arc<SessionShared>,
        op_gen: OperationGeneration,
        wire_started: bool,
        write_uncertain: bool,
        conn: &mut PostgresConnection,
        meta: &mut OperationMeta,
    ) {
        let claim = Self::claim_deadline_cancel_on_shared(shared, op_gen, wire_started);
        if !wire_started {
            return;
        }
        let cleanup_dl = Instant::now() + shared.config.connect_timeout;
        meta.force_retire_now = true;
        meta.cleanup_deadline = Some(cleanup_dl);

        if let super::cancel::SessionCancelClaim::Send { key, hook } = claim {
            let _ = super::cancel::send_cancel_request_until(
                &shared.config,
                &shared.cloud_connector,
                &key,
                cleanup_dl,
                hook,
            )
            .await;
        }

        if write_uncertain {
            conn.mark_closed();
            return;
        }

        if Instant::now() < cleanup_dl {
            let _ = conn.drain_to_ready_for_query_until(Some(cleanup_dl)).await;
        }
        conn.mark_closed();
    }

    /// Execute an untimed extended query (`CommandBudget::untimed()`).
    pub async fn query(
        &self,
        sql: &str,
        parameters: &[crate::extended::Parameter],
        parameter_oids: Option<&[u32]>,
    ) -> Result<crate::result::QueryResult, PostgresError> {
        self.query_with_deadline(sql, parameters, parameter_oids, CommandBudget::untimed())
            .await
    }

    /// Execute an extended query bounded by one non-renewing [`CommandBudget`].
    pub async fn query_with_deadline(
        &self,
        sql: &str,
        parameters: &[crate::extended::Parameter],
        parameter_oids: Option<&[u32]>,
        budget: CommandBudget,
    ) -> Result<crate::result::QueryResult, PostgresError> {
        let op_gen = self.reserve_operation_generation();
        self.query_as_with_generation_and_budget(
            op_gen,
            None,
            sql,
            parameters,
            parameter_oids,
            budget,
        )
        .await
    }

    /// Execute an extended query under `owner`.
    pub async fn query_as(
        &self,
        owner: Option<TransactionOwner>,
        sql: &str,
        parameters: &[crate::extended::Parameter],
        parameter_oids: Option<&[u32]>,
    ) -> Result<crate::result::QueryResult, PostgresError> {
        let op_gen = self.reserve_operation_generation();
        self.query_as_with_generation(op_gen, owner, sql, parameters, parameter_oids)
            .await
    }

    pub(crate) async fn query_as_with_generation(
        &self,
        op_gen: OperationGeneration,
        owner: Option<TransactionOwner>,
        sql: &str,
        parameters: &[crate::extended::Parameter],
        parameter_oids: Option<&[u32]>,
    ) -> Result<crate::result::QueryResult, PostgresError> {
        self.query_as_with_generation_and_budget(
            op_gen,
            owner,
            sql,
            parameters,
            parameter_oids,
            CommandBudget::untimed(),
        )
        .await
    }

    pub(crate) async fn query_as_with_generation_and_budget(
        &self,
        op_gen: OperationGeneration,
        owner: Option<TransactionOwner>,
        sql: &str,
        parameters: &[crate::extended::Parameter],
        parameter_oids: Option<&[u32]>,
        budget: CommandBudget,
    ) -> Result<crate::result::QueryResult, PostgresError> {
        let sql_owned = sql.to_owned();
        let params_owned = parameters.to_vec();
        let oids_owned = parameter_oids.map(ToOwned::to_owned);
        let shared = Arc::clone(&self.shared);
        self.run_cancellable_operation(op_gen, SessionAccess::Ordinary, owner, move |conn, meta| {
            Box::pin(async move {
                let (res, timed_out, wire_started, write_uncertain) = {
                    let mut dl_guard = conn.enter_session_command_deadline(budget.deadline());
                    let res = dl_guard
                        .query(&sql_owned, &params_owned, oids_owned.as_deref())
                        .await;
                    (
                        res,
                        dl_guard.timed_out(),
                        dl_guard.wire_started(),
                        dl_guard.write_uncertain(),
                    )
                };
                if timed_out {
                    Self::cleanup_deadline_expired_command(
                        &shared,
                        op_gen,
                        wire_started,
                        write_uncertain,
                        conn,
                        meta,
                    )
                    .await;
                }
                res
            })
        })
        .await
    }

    /// Execute an extended query on the shared session without holding a `Mutex` across `.await`.
    pub async fn query_shared(
        &self,
        sql: &str,
        parameters: &[crate::extended::Parameter],
        parameter_oids: Option<&[u32]>,
    ) -> Result<crate::result::QueryResult, PostgresError> {
        self.query_with_deadline(sql, parameters, parameter_oids, CommandBudget::untimed())
            .await
    }

    /// Execute an untimed simple query (`'Q'`, `CommandBudget::untimed()`).
    pub async fn simple_query(
        &self,
        sql: &str,
    ) -> Result<Vec<crate::result::QueryResult>, PostgresError> {
        self.simple_query_with_deadline(sql, CommandBudget::untimed())
            .await
    }

    /// Execute a simple query (`'Q'`) bounded by one non-renewing [`CommandBudget`].
    pub async fn simple_query_with_deadline(
        &self,
        sql: &str,
        budget: CommandBudget,
    ) -> Result<Vec<crate::result::QueryResult>, PostgresError> {
        let op_gen = self.reserve_operation_generation();
        self.simple_query_with_generation_and_budget(op_gen, sql, budget)
            .await
    }

    /// Execute a simple query (`'Q'`) on the shared session without holding a `Mutex` across `.await`.
    pub async fn simple_query_shared(
        &self,
        sql: &str,
    ) -> Result<Vec<crate::result::QueryResult>, PostgresError> {
        self.simple_query_with_deadline(sql, CommandBudget::untimed())
            .await
    }

    pub(crate) async fn simple_query_with_generation_and_budget(
        &self,
        op_gen: OperationGeneration,
        sql: &str,
        budget: CommandBudget,
    ) -> Result<Vec<crate::result::QueryResult>, PostgresError> {
        let sql_owned = sql.to_owned();
        let shared = Arc::clone(&self.shared);
        self.run_cancellable_operation(op_gen, SessionAccess::Ordinary, None, move |conn, meta| {
            Box::pin(async move {
                let (res, timed_out, wire_started, write_uncertain) = {
                    let mut dl_guard = conn.enter_session_command_deadline(budget.deadline());
                    let res = dl_guard.simple_query(&sql_owned).await;
                    (
                        res,
                        dl_guard.timed_out(),
                        dl_guard.wire_started(),
                        dl_guard.write_uncertain(),
                    )
                };
                if timed_out {
                    Self::cleanup_deadline_expired_command(
                        &shared,
                        op_gen,
                        wire_started,
                        write_uncertain,
                        conn,
                        meta,
                    )
                    .await;
                }
                res
            })
        })
        .await
    }

    /// Open a session-retaining named [`Portal`] inside an owned `BEGIN` or nested savepoint [`TransactionScope`].
    pub async fn open_portal(
        self: &Arc<Self>,
        sql: &str,
        parameters: &[crate::extended::Parameter],
        parameter_oids: Option<&[u32]>,
        batch_size: i32,
    ) -> Result<Portal, PostgresError> {
        if batch_size <= 0 {
            return Err(PostgresError::Interface(
                "open_portal requires batch_size >= 1 (batch_size <= 0 is forbidden)".to_string(),
            ));
        }
        if sql.as_bytes().contains(&0) {
            return Err(PostgresError::Data(
                "SQL query string cannot contain embedded NUL byte".to_string(),
            ));
        }
        let op_gen = self.reserve_operation_generation();
        self.open_portal_with_generation(op_gen, sql, parameters, parameter_oids, batch_size)
            .await
    }

    pub(crate) async fn open_portal_with_generation(
        self: &Arc<Self>,
        op_gen: OperationGeneration,
        sql: &str,
        parameters: &[crate::extended::Parameter],
        parameter_oids: Option<&[u32]>,
        batch_size: i32,
    ) -> Result<Portal, PostgresError> {
        self.open_portal_as_with_generation(
            op_gen,
            None,
            sql,
            parameters,
            parameter_oids,
            batch_size,
        )
        .await
    }

    pub(crate) async fn open_portal_as_with_generation(
        self: &Arc<Self>,
        op_gen: OperationGeneration,
        caller_owner: Option<TransactionOwner>,
        sql: &str,
        parameters: &[crate::extended::Parameter],
        parameter_oids: Option<&[u32]>,
        batch_size: i32,
    ) -> Result<Portal, PostgresError> {
        if batch_size <= 0 {
            self.unreserve_operation_generation(op_gen);
            return Err(PostgresError::Interface(
                "open_portal requires batch_size >= 1 (batch_size <= 0 is forbidden)".to_string(),
            ));
        }
        if sql.as_bytes().contains(&0) {
            self.unreserve_operation_generation(op_gen);
            return Err(PostgresError::Data(
                "SQL query string cannot contain embedded NUL byte".to_string(),
            ));
        }
        let sql_owned = sql.to_owned();
        let params_owned = parameters.to_vec();
        let oids_owned = parameter_oids.map(ToOwned::to_owned);
        let session_arc = Arc::clone(self);
        let _ = batch_size;
        self.run_cancellable_operation(
            op_gen,
            SessionAccess::Ordinary,
            caller_owner,
            move |conn, meta| {
                Box::pin(async move {
                    if !conn.pooler_capabilities.supports_scoped_state() {
                        return Err(PostgresError::Interface(
                            "cannot open_portal in PoolerMode::Statement".to_string(),
                        ));
                    }
                    if conn.transaction_status() == TransactionStatus::Failed {
                        return Err(PostgresError::Interface(
                            "cannot open_portal while transaction is aborted ('E')".to_string(),
                        ));
                    }

                    let resolved = crate::metadata::resolve_parameter_metadata(
                        conn,
                        &params_owned,
                        oids_owned.as_deref(),
                    )
                    .await?;

                    let portal_name = conn.next_portal_name();
                    let owner = TransactionOwner::new(
                        0x8000_0000_0000_0000 | conn.next_portal_id,
                        conn.generation(),
                    );
                    let scope = match conn.transaction_status() {
                        TransactionStatus::Idle => {
                            if let Err(err) = conn.begin().await {
                                conn.unregister_portal_name(&portal_name);
                                return Err(err);
                            }
                            TransactionScope::new(owner, TransactionScopeKind::ExplicitTransaction)
                        }
                        TransactionStatus::InTransaction => {
                            let token = conn.next_savepoint_token();
                            if let Err(err) = conn.savepoint(token).await {
                                conn.unregister_portal_name(&portal_name);
                                return Err(err);
                            }
                            TransactionScope::new(
                                owner,
                                TransactionScopeKind::NestedSavepoint { token },
                            )
                        }
                        TransactionStatus::Failed => {
                            conn.unregister_portal_name(&portal_name);
                            return Err(PostgresError::Interface(
                                "cannot open_portal while transaction is aborted ('E')".to_string(),
                            ));
                        }
                    };

                    let setup_res =
                        setup_named_portal_on_conn(conn, &portal_name, &sql_owned, &resolved).await;
                    match setup_res {
                        Ok((columns, codec_ctx, catalog_snapshot)) => {
                            let generation = conn.generation();
                            meta.install_portal_on_ok = Some((owner, portal_name.clone()));
                            Ok(Portal::new(
                                session_arc,
                                portal_name,
                                generation,
                                scope,
                                columns,
                                codec_ctx,
                                catalog_snapshot,
                                DEFAULT_MAX_RESULT_BYTES,
                            ))
                        }
                        Err(err) => {
                            conn.unregister_portal_name(&portal_name);
                            let _ = crate::portal::close_and_rollback_portal_on_conn(
                                conn,
                                &portal_name,
                                &scope,
                                false,
                            )
                            .await;
                            Err(err)
                        }
                    }
                })
            },
        )
        .await
    }

    /// Acquire exclusive session ownership and open a streaming binary `COPY ... TO STDOUT` handle.
    pub async fn copy_to(
        self: &Arc<Self>,
        sql: &str,
    ) -> Result<crate::copy::CopyOut, PostgresError> {
        validate_single_copy_sql(sql)?;
        let op_gen = self.reserve_operation_generation();
        self.copy_to_with_generation_as(op_gen, sql, None).await
    }

    pub(crate) async fn copy_to_with_generation_as(
        self: &Arc<Self>,
        op_gen: OperationGeneration,
        sql: &str,
        owner: Option<TransactionOwner>,
    ) -> Result<crate::copy::CopyOut, PostgresError> {
        if let Err(err) = validate_single_copy_sql(sql) {
            self.unreserve_operation_generation(op_gen);
            return Err(err);
        }
        let mut lease = self.checkout_for_copy(op_gen, owner).await?;
        let start_res = {
            let already_cancelled = lease.cancel_claimed();
            let cancel_notify = lease.cancel_notify();
            let timeout = lease.connect_timeout();
            let conn = lease.connection_mut();
            let timed = {
                let start_fut = conn.start_copy_out(sql);
                tokio::pin!(start_fut);
                let cancel_timeout = async move {
                    if !already_cancelled {
                        cancel_notify.notified().await;
                    }
                    tokio::time::sleep(timeout).await;
                };
                tokio::pin!(cancel_timeout);
                tokio::select! {
                    biased;
                    res = &mut start_fut => Some(res),
                    () = &mut cancel_timeout => None,
                }
            };
            match timed {
                Some(res) => res,
                None => {
                    conn.mark_closed();
                    Err(PostgresError::Operational(
                        "cancelled COPY TO start timed out while draining wire response"
                            .to_string(),
                    ))
                }
            }
        };
        match start_res {
            Ok(cols) => {
                if lease.cancel_claimed() {
                    lease.cancel_drain_and_retire().await;
                    return Err(PostgresError::Operational(
                        "COPY TO was cancelled during start".to_string(),
                    ));
                }
                Ok(crate::copy::CopyOut::new(lease, cols))
            }
            Err(err) => {
                if lease.connection_mut().is_closed() || lease.cancel_claimed() {
                    lease.finish_retired().await;
                } else {
                    lease.finish_clean().await;
                }
                Err(err)
            }
        }
    }

    /// Acquire exclusive session ownership and open a duplex binary `COPY ... FROM STDIN` handle.
    pub async fn copy_from(
        self: &Arc<Self>,
        sql: &str,
    ) -> Result<crate::copy::CopyFromStream, PostgresError> {
        validate_single_copy_sql(sql)?;
        let op_gen = self.reserve_operation_generation();
        self.copy_from_with_generation_as(op_gen, sql, None).await
    }

    pub(crate) async fn copy_from_with_generation_as(
        self: &Arc<Self>,
        op_gen: OperationGeneration,
        sql: &str,
        owner: Option<TransactionOwner>,
    ) -> Result<crate::copy::CopyFromStream, PostgresError> {
        if let Err(err) = validate_single_copy_sql(sql) {
            self.unreserve_operation_generation(op_gen);
            return Err(err);
        }
        let mut lease = self.checkout_for_copy(op_gen, owner).await?;
        let start_res = {
            let already_cancelled = lease.cancel_claimed();
            let cancel_notify = lease.cancel_notify();
            let timeout = lease.connect_timeout();
            let conn = lease.connection_mut();
            let timed = {
                let start_fut = conn.start_copy_in(sql);
                tokio::pin!(start_fut);
                let cancel_timeout = async move {
                    if !already_cancelled {
                        cancel_notify.notified().await;
                    }
                    tokio::time::sleep(timeout).await;
                };
                tokio::pin!(cancel_timeout);
                tokio::select! {
                    biased;
                    res = &mut start_fut => Some(res),
                    () = &mut cancel_timeout => None,
                }
            };
            match timed {
                Some(res) => res,
                None => {
                    conn.mark_closed();
                    Err(PostgresError::Operational(
                        "cancelled COPY FROM start timed out while draining wire response"
                            .to_string(),
                    ))
                }
            }
        };
        match start_res {
            Ok(cols) => {
                let (owns_tx, ctx, catalog) = {
                    let conn = lease.connection_mut();
                    let owns = conn.copy_in_owned_tx;
                    conn.copy_in_owned_tx = false;
                    let ctx = conn.codec_context();
                    let cat = conn.type_catalog.clone();
                    (owns, ctx, cat)
                };
                if lease.cancel_claimed() {
                    crate::copy::abort_copy_in_lease(lease, owns_tx, "COPY FROM cancelled").await;
                    return Err(PostgresError::Operational(
                        "COPY FROM was cancelled during start".to_string(),
                    ));
                }
                match crate::copy::CopyFromStream::new(lease, cols, owns_tx, ctx, catalog) {
                    Ok(stream) => Ok(stream),
                    Err(err) => Err(err),
                }
            }
            Err(err) => {
                if lease.connection_mut().is_closed() || lease.cancel_claimed() {
                    lease.finish_retired().await;
                } else {
                    lease.finish_clean().await;
                }
                Err(err)
            }
        }
    }

    pub(crate) fn ensure_not_in_pipeline_for_copy(&self) -> Result<(), PostgresError> {
        let guard = self.lock_inner();
        if guard.active_pipeline.is_some() {
            return Err(PostgresError::UnsupportedFeature(
                "COPY is not supported while a PostgreSQL pipeline scope is active".to_string(),
            ));
        }
        Ok(())
    }

    pub(crate) async fn checkout_for_copy(
        self: &Arc<Self>,
        op_gen: OperationGeneration,
        owner: Option<TransactionOwner>,
    ) -> Result<CopySessionLease, PostgresError> {
        self.wait_cleanup_if_needed(false, Some(op_gen)).await;
        let mut guard = self.lock_inner();
        guard.reserved_generations.remove(&op_gen.0);
        if guard.pre_cancelled_generations.remove(&op_gen.0) {
            return Err(PostgresError::Interface(
                "COPY operation was cancelled before wire submission".to_string(),
            ));
        }
        if guard.active_pipeline.is_some() {
            return Err(PostgresError::UnsupportedFeature(
                "COPY is not supported while a PostgreSQL pipeline scope is active".to_string(),
            ));
        }
        if guard.active_portal.is_some() {
            return Err(PostgresError::Interface(
                "cannot execute COPY while a Portal is active on this session".to_string(),
            ));
        }
        if guard.active_copy {
            return Err(PostgresError::Interface(
                "another COPY stream is already active on this session".to_string(),
            ));
        }
        if matches!(guard.state, SessionState::InFlight { .. }) {
            return Err(PostgresError::Interface(
                "another operation is already in flight on this session".to_string(),
            ));
        }
        if guard.ambient_cancel_failed {
            return Err(PostgresError::Interface(
                "ambient transaction failed due to cancellation; call rollback() first".to_string(),
            ));
        }
        Self::validate_pinned_owner(&guard, owner)?;

        match guard.state {
            SessionState::Ready(_) => {
                let next_gen = guard.next_generation;
                let prev = std::mem::replace(
                    &mut guard.state,
                    SessionState::InFlight {
                        generation: next_gen,
                    },
                );
                let SessionState::Ready(backing) = prev else {
                    unreachable!("checked Ready")
                };
                if backing.is_closed() {
                    if matches!(backing, SessionBacking::Pooled(_)) {
                        guard.state = SessionState::Ready(backing);
                    } else {
                        guard.state = SessionState::Closed {
                            generation: backing.generation(),
                        };
                    }
                    return Err(PostgresError::Interface(
                        "session connection is closed".to_string(),
                    ));
                }
                let conn_gen = backing.generation();
                let had_ambient_tx = backing.transaction_status() != TransactionStatus::Idle;
                let cancel_notify = Arc::new(tokio::sync::Notify::new());
                guard.active_op = Some(ActiveOpState {
                    op_gen,
                    key: backing.cancel_key.clone(),
                    had_ambient_tx,
                    cancel_claimed: false,
                    retire_on_finish: guard.retire_pending,
                    cancel_notify: Arc::clone(&cancel_notify),
                });
                guard.active_copy = true;
                guard.state = SessionState::InFlight {
                    generation: conn_gen,
                };
                Ok(CopySessionLease {
                    session: Arc::clone(self),
                    backing: Some(backing),
                    op_gen,
                    cancel_notify,
                    ambient_failed_on_retire: false,
                })
            }
            SessionState::InFlight { .. } => Err(PostgresError::Interface(
                "another operation is already in flight on this session".to_string(),
            )),
            SessionState::Connecting { .. } => Err(PostgresError::Interface(
                "session connection is still in progress".to_string(),
            )),
            SessionState::Disconnected | SessionState::Closed { .. } => Err(
                PostgresError::Interface("session is not connected".to_string()),
            ),
        }
    }

    pub(super) fn rollback_connecting(&self, generation: u64) {
        let mut guard = self.lock_inner();
        if matches!(
            guard.state,
            SessionState::Connecting { generation: g } if g == generation
        ) {
            guard.state = SessionState::Closed { generation };
        }
    }

    #[cfg(test)]
    pub(crate) fn pin_portal_for_test(&self, owner: TransactionOwner, portal_name: &str) {
        let mut guard = self.lock_inner();
        guard.active_portal = Some((owner, portal_name.to_string()));
        guard.pinned_owner = Some(owner);
    }

    #[cfg(test)]
    pub(crate) fn portal_pin_state_for_test(&self) -> (bool, bool) {
        let guard = self.lock_inner();
        (guard.active_portal.is_some(), guard.portal_cleanup_inflight)
    }

    #[cfg(test)]
    pub(crate) async fn wait_portal_cleanup_for_test(&self) {
        loop {
            let notified = self.shared.inflight_done_notify.notified();
            {
                let guard = self.lock_inner();
                if guard.active_portal.is_none() && !guard.portal_cleanup_inflight {
                    return;
                }
            }
            notified.await;
        }
    }
}
