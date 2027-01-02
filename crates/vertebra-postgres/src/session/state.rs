use std::collections::BTreeMap;
use std::ops::{Deref, DerefMut};
use std::sync::{Arc, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::time::Instant;

use crate::cloud::material::CloudConnector;
use crate::config::PostgresConfig;
use crate::errors::PostgresError;
use crate::transaction::TransactionOwner;

use super::cancel::{CancelKeyData, OperationGeneration};
use super::pipeline_scope::{ActivePipelineScope, PipelineScopeToken};
use super::{ExchangeState, PostgresConnection, SessionHandle, TransactionStatus};

/// Physical connection backing a [`SessionHandle`] (either direct socket ownership or a pooled lease).
#[derive(Debug)]
#[allow(
    clippy::large_enum_variant,
    reason = "session state owns the active connection inline to avoid per-transition heap allocation"
)]
pub enum SessionBacking {
    /// Direct socket that terminates with `'X'` on `close()`.
    Direct(PostgresConnection),
    /// Borrowed pool lease that resets and returns to [`crate::pool::PostgresPool`] on `close()`.
    Pooled(crate::pool::PooledConnection),
}

impl SessionBacking {
    /// Close or return the underlying connection.
    pub async fn close(self) -> Result<(), PostgresError> {
        match self {
            Self::Direct(mut conn) => conn.close().await,
            Self::Pooled(lease) => lease.release().await,
        }
    }

    pub(crate) fn mark_retire(&mut self) {
        if let Self::Pooled(lease) = self {
            lease.mark_retire();
        }
    }

    pub(crate) async fn retire_physical_socket(&mut self) {
        match self {
            Self::Direct(conn) => {
                let _ = conn.close().await;
            }
            Self::Pooled(lease) => {
                lease.mark_retire();
                let _ = PostgresConnection::close(lease).await;
            }
        }
    }
}

impl Deref for SessionBacking {
    type Target = PostgresConnection;

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Direct(c) => c,
            Self::Pooled(p) => p,
        }
    }
}

impl DerefMut for SessionBacking {
    fn deref_mut(&mut self) -> &mut Self::Target {
        match self {
            Self::Direct(c) => c,
            Self::Pooled(p) => p,
        }
    }
}

/// Centralized session access discriminant preventing ordinary raw escapes during active
/// pipeline scopes or failed-by-cancellation ambient transactions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SessionAccess {
    Ordinary,
    Pipeline(PipelineScopeToken),
    Portal,
    RollbackAllowed,
    ForcedCleanup,
}

/// Optional synchronous test hook executed on a blocking thread immediately before dialing a
/// fresh `CancelRequest` socket (used by deterministic delayed-cancel barrier tests).
pub(crate) type CancelDialHook = Arc<dyn Fn() + Send + Sync>;

#[derive(Debug)]
#[allow(
    clippy::large_enum_variant,
    reason = "session state owns the active connection inline to avoid per-transition heap allocation"
)]
pub(super) enum SessionState {
    Disconnected,
    Connecting { generation: u64 },
    Ready(SessionBacking),
    InFlight { generation: u64 },
    Closed { generation: u64 },
}

impl SessionState {
    pub(super) fn is_cockroachdb(&self) -> bool {
        match self {
            Self::Ready(conn) => conn.parameters.contains_key("crdb_version"),
            _ => false,
        }
    }
}

#[derive(Debug)]
pub(super) struct ActiveOpState {
    pub(super) op_gen: OperationGeneration,
    pub(super) key: Option<CancelKeyData>,
    pub(super) had_ambient_tx: bool,
    pub(super) cancel_claimed: bool,
    pub(super) retire_on_finish: bool,
    pub(super) cancel_notify: Arc<tokio::sync::Notify>,
}

#[derive(Debug)]
pub(crate) struct OperationMeta {
    pub(crate) next_pipeline_token: u64,
    pub(crate) pre_pinned_owner: Option<TransactionOwner>,
    pub(crate) install_pipeline_scope: Option<ActivePipelineScope>,
    pub(crate) pipeline_already_submitted: bool,
    pub(crate) pipeline_already_failed: bool,
    pub(crate) mark_pipeline_submitted: bool,
    pub(crate) mark_pipeline_failed: Option<PostgresError>,
    pub(crate) finish_pipeline_scope: Option<ActivePipelineScope>,
    pub(crate) clear_pipeline_scope: Option<(bool, Option<TransactionOwner>)>,
    pub(crate) retire_pending: bool,
    pub(crate) ambient_cancel_failed: bool,
    pub(crate) force_retire_now: bool,
    pub(crate) cleanup_deadline: Option<Instant>,
    pub(crate) clear_ambient_cancel_failed: bool,
    pub(crate) pin_owner_on_ok: Option<TransactionOwner>,
    pub(crate) install_portal_on_ok: Option<(TransactionOwner, String)>,
    pub(crate) rereserve_op_gen_on_ok: bool,
}

#[derive(Debug)]
pub(crate) struct SessionInner {
    pub(super) state: SessionState,
    pub(super) next_generation: u64,
    pub(super) next_op_generation: u64,
    pub(super) reserved_generations: std::collections::BTreeSet<u64>,
    pub(super) pre_cancelled_generations: std::collections::BTreeSet<u64>,
    pub(super) active_op: Option<ActiveOpState>,
    pub(super) closing_inflight: bool,
    pub(super) close_after_inflight: bool,
    pub(super) portal_cleanup_inflight: bool,
    pub(super) copy_cleanup_inflight: bool,
    pub(super) copy_cleanup_tasks: usize,
    pub(super) active_copy: bool,
    pub(super) parameters: BTreeMap<String, String>,
    pub(super) last_transaction_status: TransactionStatus,
    pub(super) pinned_owner: Option<TransactionOwner>,
    pub(super) active_portal: Option<(TransactionOwner, String)>,
    pub(super) next_pipeline_token: u64,
    pub(crate) active_pipeline: Option<ActivePipelineScope>,
    pub(super) retire_pending: bool,
    pub(super) ambient_cancel_failed: bool,
}

impl SessionInner {
    pub(super) fn new_disconnected() -> Self {
        Self {
            state: SessionState::Disconnected,
            next_generation: 0,
            next_op_generation: 0,
            reserved_generations: std::collections::BTreeSet::new(),
            pre_cancelled_generations: std::collections::BTreeSet::new(),
            active_op: None,
            closing_inflight: false,
            close_after_inflight: false,
            portal_cleanup_inflight: false,
            copy_cleanup_inflight: false,
            copy_cleanup_tasks: 0,
            active_copy: false,
            parameters: BTreeMap::new(),
            last_transaction_status: TransactionStatus::Idle,
            pinned_owner: None,
            active_portal: None,
            next_pipeline_token: 0,
            active_pipeline: None,
            retire_pending: false,
            ambient_cancel_failed: false,
        }
    }

    pub(super) fn new_ready(backing: SessionBacking) -> Self {
        let generation = backing.generation();
        let parameters = backing.parameters.clone();
        let status = backing.transaction_status();
        Self {
            state: SessionState::Ready(backing),
            next_generation: generation,
            next_op_generation: 0,
            reserved_generations: std::collections::BTreeSet::new(),
            pre_cancelled_generations: std::collections::BTreeSet::new(),
            active_op: None,
            closing_inflight: false,
            close_after_inflight: false,
            portal_cleanup_inflight: false,
            copy_cleanup_inflight: false,
            copy_cleanup_tasks: 0,
            active_copy: false,
            parameters,
            last_transaction_status: status,
            pinned_owner: None,
            active_portal: None,
            next_pipeline_token: 0,
            active_pipeline: None,
            retire_pending: false,
            ambient_cancel_failed: false,
        }
    }

    pub(super) fn prune_generation_sets(&mut self) {
        let floor = self.next_op_generation.saturating_sub(4096);
        self.reserved_generations.retain(|&g| g >= floor);
        self.pre_cancelled_generations.retain(|&g| g >= floor);
    }

    pub(super) const fn has_copy_cleanup(&self) -> bool {
        self.copy_cleanup_inflight || self.copy_cleanup_tasks > 0
    }
}

pub(crate) struct SessionShared {
    pub(crate) config: PostgresConfig,
    pub(crate) cloud_connector: Arc<CloudConnector>,
    pub(crate) inner: std::sync::Mutex<SessionInner>,
    pub(crate) cancel_dial_hook: std::sync::Mutex<Option<CancelDialHook>>,
    pub(crate) inflight_done_notify: Arc<tokio::sync::Notify>,
}

impl SessionShared {
    pub(super) fn lock_inner(&self) -> MutexGuard<'_, SessionInner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn inner_mut(&mut self) -> &mut SessionInner {
        self.inner.get_mut().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn lock_cancel_dial_hook(&self) -> MutexGuard<'_, Option<CancelDialHook>> {
        self.cancel_dial_hook
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for SessionShared {
    fn drop(&mut self) {
        let inner = self.inner.get_mut().unwrap_or_else(PoisonError::into_inner);
        let active_pipe = inner.active_pipeline.take();
        let retire_pending = inner.retire_pending || inner.ambient_cancel_failed;
        if active_pipe.is_none() && !retire_pending {
            return;
        }
        let prev = std::mem::replace(
            &mut inner.state,
            SessionState::Closed {
                generation: inner.next_generation,
            },
        );
        let SessionState::Ready(mut backing) = prev else {
            return;
        };
        let _access = SessionAccess::ForcedCleanup;
        if retire_pending {
            backing.mark_retire();
        }
        let timeout = self.config.connect_timeout;
        let cleanup = async move {
            if let Some(pipe) = active_pipe {
                let rb = tokio::time::timeout(
                    timeout,
                    super::pipeline_scope::rollback_pipeline_scope(&mut backing, &pipe.scope),
                )
                .await;
                if !matches!(rb, Ok(Ok(()))) || retire_pending {
                    backing.retire_physical_socket().await;
                }
            } else if retire_pending {
                backing.retire_physical_socket().await;
            }
            let _ = tokio::time::timeout(timeout, backing.close()).await;
        };
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(cleanup);
        } else {
            vertebra_db::runtime::db_runtime_handle().spawn(cleanup);
        }
    }
}

#[allow(
    clippy::large_enum_variant,
    reason = "session state owns the active connection inline to avoid per-transition heap allocation"
)]
pub(crate) enum CloseAction {
    Immediate(Option<SessionBacking>),
    WaitInFlight(std::pin::Pin<Box<tokio::sync::futures::OwnedNotified>>),
}

pub(super) struct InFlightDropGuard<'a> {
    pub(super) shared: &'a Arc<SessionShared>,
    pub(super) backing: Option<SessionBacking>,
    pub(super) disarmed: bool,
}

impl Drop for InFlightDropGuard<'_> {
    fn drop(&mut self) {
        if self.disarmed {
            return;
        }
        if let Some(mut backing) = self.backing.take() {
            backing.mark_closed();
            backing.mark_retire();
            let generation = backing.generation();
            let timeout = self.shared.config.connect_timeout;
            {
                let mut guard = self.shared.lock_inner();
                guard.active_op = None;
                guard.closing_inflight = false;
                guard.close_after_inflight = false;
                guard.active_pipeline = None;
                guard.pinned_owner = None;
                guard.state = SessionState::Closed { generation };
            }
            self.shared.inflight_done_notify.notify_waiters();
            let cleanup = async move {
                let _ = tokio::time::timeout(timeout, backing.close()).await;
            };
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(cleanup);
            } else {
                vertebra_db::runtime::db_runtime_handle().spawn(cleanup);
            }
        }
    }
}

/// Lock-free operation guard checking out [`SessionBacking`] without holding a `Mutex` across `.await`, Python conversion, or GIL reacquisition.
pub(crate) struct SessionOperationGuard<'a> {
    pub(super) handle: &'a SessionHandle,
    pub(super) backing: Option<SessionBacking>,
    pub(super) portal_mode: bool,
}

impl SessionOperationGuard<'_> {
    /// Mutably borrow the checked-out [`PostgresConnection`].
    pub fn connection_mut(&mut self) -> &mut PostgresConnection {
        self.backing.as_mut().expect("SessionOperationGuard active")
    }

    /// Retire the checked-out physical socket boundedly by `connect_timeout` while keeping any
    /// pooled lease slot owned by the session until the client closes.
    pub(crate) async fn retire_socket_bounded(&mut self) {
        if let Some(ref mut backing) = self.backing {
            backing.mark_retire();
            let timeout = self.handle.shared.config.connect_timeout;
            let _ = tokio::time::timeout(timeout, backing.retire_physical_socket()).await;
        }
    }
}

impl Drop for SessionOperationGuard<'_> {
    fn drop(&mut self) {
        let Some(mut backing) = self.backing.take() else {
            return;
        };
        if !self.portal_mode && backing.exchange_state != ExchangeState::Idle {
            backing.mark_closed();
        }
        let close_now = {
            let mut guard = self.handle.lock_inner();
            guard.active_op = None;
            guard.closing_inflight = false;
            let close_requested = guard.close_after_inflight && !guard.portal_cleanup_inflight;
            if close_requested {
                guard.close_after_inflight = false;
            }
            guard.parameters = backing.parameters.clone();
            guard.last_transaction_status = backing.transaction_status();
            if backing.transaction_status() == TransactionStatus::Idle
                && guard.active_portal.is_none()
                && guard.active_pipeline.is_none()
                && !guard.ambient_cancel_failed
            {
                guard.pinned_owner = None;
            }
            if guard.retire_pending {
                backing.mark_retire();
            }
            if close_requested {
                guard.active_portal = None;
                guard.pinned_owner = None;
                guard.ambient_cancel_failed = false;
                guard.state = SessionState::Closed {
                    generation: backing.generation(),
                };
                Some(backing)
            } else {
                if matches!(guard.state, SessionState::InFlight { .. }) {
                    guard.state = SessionState::Ready(backing);
                }
                None
            }
        };
        if let Some(b) = close_now {
            let timeout = self.handle.shared.config.connect_timeout;
            let notify = Arc::clone(&self.handle.shared.inflight_done_notify);
            let task = async move {
                let _ = tokio::time::timeout(timeout, b.close()).await;
                notify.notify_waiters();
            };
            if let Ok(h) = tokio::runtime::Handle::try_current() {
                h.spawn(task);
            } else {
                vertebra_db::runtime::db_runtime_handle().spawn(task);
            }
        } else if !self.handle.lock_inner().portal_cleanup_inflight {
            self.handle.shared.inflight_done_notify.notify_waiters();
        }
    }
}

/// Owned `'static` exclusive session lease held across multi-step `CopyOut` / `CopyFromStream` lifecycles.
pub(crate) struct CopySessionLease {
    pub(super) session: Arc<SessionHandle>,
    pub(super) backing: Option<SessionBacking>,
    pub(super) op_gen: OperationGeneration,
    pub(super) cancel_notify: Arc<tokio::sync::Notify>,
    pub(super) ambient_failed_on_retire: bool,
}

impl CopySessionLease {
    pub(crate) fn cancel_notify(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.cancel_notify)
    }

    pub(crate) fn connect_timeout(&self) -> Duration {
        self.session.shared.config.connect_timeout
    }

    pub(crate) fn connection_mut(&mut self) -> &mut PostgresConnection {
        self.backing.as_mut().expect("CopySessionLease active")
    }

    pub(crate) fn cancel_claimed(&self) -> bool {
        self.session.did_op_claim_cancel(self.op_gen)
    }

    pub(crate) fn mark_ambient_failed_on_retire(&mut self) {
        self.ambient_failed_on_retire = true;
    }

    pub(crate) fn begin_drop_cleanup(&self) {
        let mut guard = self.session.lock_inner();
        guard.copy_cleanup_inflight = true;
    }

    pub(crate) async fn finish_clean(mut self) {
        let Some(mut backing) = self.backing.take() else {
            return;
        };
        if backing.exchange_state != ExchangeState::Idle {
            backing.mark_closed();
        }
        let sole_owner = Arc::strong_count(&self.session) == 1;
        let (close_backing, drop_direct) = {
            let mut guard = self.session.lock_inner();
            let op_state = guard.active_op.take();
            let op_retire = op_state
                .as_ref()
                .is_some_and(|op| op.cancel_claimed || op.retire_on_finish);
            guard.active_copy = false;
            guard.copy_cleanup_inflight = false;
            guard.parameters = backing.parameters.clone();
            guard.last_transaction_status = backing.transaction_status();
            if backing.transaction_status() == TransactionStatus::Idle
                && guard.active_portal.is_none()
                && guard.active_pipeline.is_none()
                && !guard.ambient_cancel_failed
            {
                guard.pinned_owner = None;
            }
            if guard.retire_pending || op_retire {
                guard.retire_pending = true;
                backing.mark_retire();
            }
            let close_now = guard.close_after_inflight || sole_owner;
            guard.close_after_inflight = false;
            if close_now {
                guard.closing_inflight = true;
                guard.pinned_owner = None;
                guard.ambient_cancel_failed = false;
                guard.state = SessionState::Closed {
                    generation: backing.generation(),
                };
                (Some(backing), None)
            } else if matches!(backing, SessionBacking::Direct(ref c) if c.is_closed())
                && !guard.ambient_cancel_failed
            {
                guard.closing_inflight = false;
                guard.pinned_owner = None;
                guard.state = SessionState::Closed {
                    generation: backing.generation(),
                };
                (None, Some(backing))
            } else {
                guard.closing_inflight = false;
                guard.state = SessionState::Ready(backing);
                (None, None)
            }
        };
        drop(drop_direct);
        let timeout = self.session.shared.config.connect_timeout;
        if let Some(b) = close_backing {
            let _ = tokio::time::timeout(timeout, b.close()).await;
            let mut guard = self.session.lock_inner();
            guard.closing_inflight = false;
        }
        self.session.shared.inflight_done_notify.notify_waiters();
    }

    pub(crate) async fn finish_retired(mut self) {
        let Some(mut backing) = self.backing.take() else {
            return;
        };
        backing.mark_retire();
        let timeout = self.session.shared.config.connect_timeout;
        let _ = tokio::time::timeout(timeout, backing.retire_physical_socket()).await;
        let sole_owner = Arc::strong_count(&self.session) == 1;
        let (close_backing, drop_direct) = {
            let mut guard = self.session.lock_inner();
            guard.active_op = None;
            guard.active_copy = false;
            guard.copy_cleanup_inflight = false;
            guard.retire_pending = true;
            guard.parameters = backing.parameters.clone();
            guard.last_transaction_status = backing.transaction_status();
            if self.ambient_failed_on_retire {
                guard.ambient_cancel_failed = true;
            }
            let close_now = guard.close_after_inflight || sole_owner;
            guard.close_after_inflight = false;
            if close_now {
                guard.closing_inflight = true;
                guard.pinned_owner = None;
                guard.ambient_cancel_failed = false;
                guard.state = SessionState::Closed {
                    generation: backing.generation(),
                };
                (Some(backing), None)
            } else if matches!(backing, SessionBacking::Direct(_)) && !guard.ambient_cancel_failed {
                guard.closing_inflight = false;
                guard.pinned_owner = None;
                guard.state = SessionState::Closed {
                    generation: backing.generation(),
                };
                (None, Some(backing))
            } else {
                guard.closing_inflight = false;
                guard.state = SessionState::Ready(backing);
                (None, None)
            }
        };
        drop(drop_direct);
        if let Some(b) = close_backing {
            let _ = tokio::time::timeout(timeout, b.close()).await;
            let mut guard = self.session.lock_inner();
            guard.closing_inflight = false;
        }
        self.session.shared.inflight_done_notify.notify_waiters();
    }

    pub(crate) async fn cancel_drain_and_retire(mut self) {
        let deadline = Instant::now() + self.connect_timeout();
        let cancel_handle = self.session.fenced_cancel_handle(self.op_gen);
        let _ = cancel_handle.cancel_until(deadline).await;
        if let Some(ref mut backing) = self.backing
            && !backing.is_closed()
            && Instant::now() < deadline
        {
            let _ = backing.drain_to_ready_for_query_until(Some(deadline)).await;
        }
        self.finish_retired().await;
    }

    pub(crate) fn spawn_cancel_and_retire_on_drop(self) {
        self.begin_drop_cleanup();
        let task = async move {
            self.cancel_drain_and_retire().await;
        };
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(task);
        } else {
            vertebra_db::runtime::db_runtime_handle().spawn(task);
        }
    }
}

impl Drop for CopySessionLease {
    fn drop(&mut self) {
        let Some(mut backing) = self.backing.take() else {
            return;
        };
        backing.mark_closed();
        backing.mark_retire();
        let sole_owner = Arc::strong_count(&self.session) == 1;
        let timeout = self.session.shared.config.connect_timeout;
        let (close_backing, drop_direct) = {
            let mut guard = self.session.lock_inner();
            guard.active_op = None;
            guard.active_copy = false;
            guard.copy_cleanup_inflight = false;
            guard.retire_pending = true;
            guard.parameters = backing.parameters.clone();
            guard.last_transaction_status = backing.transaction_status();
            if self.ambient_failed_on_retire {
                guard.ambient_cancel_failed = true;
            }
            let close_now = guard.close_after_inflight || sole_owner;
            guard.close_after_inflight = false;
            if close_now {
                guard.closing_inflight = true;
                guard.pinned_owner = None;
                guard.ambient_cancel_failed = false;
                guard.state = SessionState::Closed {
                    generation: backing.generation(),
                };
                (Some(backing), None)
            } else if matches!(backing, SessionBacking::Direct(_)) && !guard.ambient_cancel_failed {
                guard.closing_inflight = false;
                guard.pinned_owner = None;
                guard.state = SessionState::Closed {
                    generation: backing.generation(),
                };
                (None, Some(backing))
            } else {
                guard.closing_inflight = false;
                guard.state = SessionState::Ready(backing);
                (None, None)
            }
        };
        drop(drop_direct);
        if let Some(b) = close_backing {
            let shared = Arc::clone(&self.session.shared);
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
        } else {
            self.session.shared.inflight_done_notify.notify_waiters();
        }
    }
}

/// Generation-fenced RAII tracker keeping [`SessionHandle`] cleanup/close barriers engaged while a
/// non-aborted background COPY close/abort/cancelled step finishes draining or retiring its lease.
#[cfg(feature = "pyo3")]
pub(crate) struct CopyTaskCleanupGuard {
    pub(super) session: Arc<SessionHandle>,
    pub(super) armed: bool,
}

#[cfg(feature = "pyo3")]
impl CopyTaskCleanupGuard {
    pub(crate) async fn finish(mut self) {
        if !self.armed {
            return;
        }
        self.armed = false;
        self.session.finish_copy_task_cleanup_async().await;
    }
}

#[cfg(feature = "pyo3")]
impl Drop for CopyTaskCleanupGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.armed = false;
        self.session.finish_copy_task_cleanup_sync();
    }
}
