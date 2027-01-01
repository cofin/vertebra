//! Bounded physical connection pools (`SyncOraclePool` and `AsyncOraclePool`), DRCP purity/tagging, and session reset.

#[cfg(feature = "pyo3")]
use std::collections::BTreeMap;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
#[cfg(feature = "pyo3")]
use pyo3::types::PyDict;
use tokio::sync::Notify;
#[cfg(feature = "pyo3")]
use vertebra_db::py_async::{
    TaskAwaitable, WireResult, blocking_lane, raw_status, spawn_blocking_completion,
    spawn_rust_db_task_with_attr,
};
#[cfg(feature = "pyo3")]
use vertebra_db::wire_encode::{WireOutputFormat, WireQuery};

#[cfg(feature = "pyo3")]
use crate::client::{
    AsyncOracleClient, ORACLE_COMPLETION_DRAINER_ATTR, SyncOracleClient, build_raw_oracle_options,
    encode_oracle_wire_reply,
};
use crate::client::{OracleWorkerHandle, WorkerCommand};
use crate::config::OracleClientConfig;
#[cfg(feature = "pyo3")]
use crate::cursor::{PreparedExecute, ReplyShape, prepare_execute, shape_reply};
use crate::errors::OracleError;
#[cfg(feature = "pyo3")]
use crate::types::{OracleValueOptions, VectorReturnFormat};

pub(crate) fn is_fatal_transport(err: &OracleError) -> bool {
    let classification = err.classify();
    classification.sqlstate == "08006"
        || matches!(classification.vendor_code, Some(3113 | 3114 | 3135 | 12537))
}

/// Validated connection pool configuration options.
#[derive(Clone, Debug)]
pub struct OraclePoolOptions {
    pub config: OracleClientConfig,
    pub min_size: usize,
    pub max_size: usize,
    pub acquire_timeout: Duration,
    pub reset_timeout: Duration,
    pub close_timeout: Duration,
    pub max_lifetime: Duration,
    pub idle_timeout: Duration,
    pub health_check_interval: Duration,
}

impl OraclePoolOptions {
    pub fn validate(
        config: OracleClientConfig,
        min_size: i64,
        max_size: i64,
        acquire_timeout: f64,
        reset_timeout: f64,
        close_timeout: f64,
        max_lifetime_seconds: f64,
        idle_timeout_seconds: f64,
        health_check_interval_seconds: f64,
    ) -> Result<Self, OracleError> {
        if max_size < 1 {
            return Err(OracleError::Config(
                "Oracle pool max_size must be >= 1".to_owned(),
            ));
        }
        if min_size < 0 {
            return Err(OracleError::Config(
                "Oracle pool min_size must be >= 0".to_owned(),
            ));
        }
        if min_size > max_size {
            return Err(OracleError::Config(
                "Oracle pool min_size cannot exceed max_size".to_owned(),
            ));
        }
        if !acquire_timeout.is_finite() || acquire_timeout <= 0.0 {
            return Err(OracleError::Config(
                "Oracle pool acquire_timeout must be > 0".to_owned(),
            ));
        }
        if !reset_timeout.is_finite() || reset_timeout <= 0.0 {
            return Err(OracleError::Config(
                "Oracle pool reset_timeout must be > 0".to_owned(),
            ));
        }
        if !close_timeout.is_finite() || close_timeout <= 0.0 {
            return Err(OracleError::Config(
                "Oracle pool close_timeout must be > 0".to_owned(),
            ));
        }
        if !max_lifetime_seconds.is_finite() || max_lifetime_seconds <= 0.0 {
            return Err(OracleError::Config(
                "Oracle pool max_lifetime_seconds must be > 0".to_owned(),
            ));
        }
        if !idle_timeout_seconds.is_finite() || idle_timeout_seconds <= 0.0 {
            return Err(OracleError::Config(
                "Oracle pool idle_timeout_seconds must be > 0".to_owned(),
            ));
        }
        if !health_check_interval_seconds.is_finite() || health_check_interval_seconds < 0.0 {
            return Err(OracleError::Config(
                "Oracle pool health_check_interval_seconds must be >= 0".to_owned(),
            ));
        }
        Ok(Self {
            config,
            min_size: min_size as usize,
            max_size: max_size as usize,
            acquire_timeout: Duration::from_secs_f64(acquire_timeout),
            reset_timeout: Duration::from_secs_f64(reset_timeout),
            close_timeout: Duration::from_secs_f64(close_timeout),
            max_lifetime: Duration::from_secs_f64(max_lifetime_seconds),
            idle_timeout: Duration::from_secs_f64(idle_timeout_seconds),
            health_check_interval: Duration::from_secs_f64(health_check_interval_seconds),
        })
    }
}

struct PoolState {
    closed: bool,
    idle: VecDeque<Arc<OracleWorkerHandle>>,
    borrowed: HashMap<u64, Arc<OracleWorkerHandle>>,
    opening: usize,
}

/// Checkout parameters for acquiring a connection from [`OraclePoolCore`].
#[derive(Clone, Debug, Default)]
pub struct OracleCheckoutRequest {
    pub timeout: Option<f64>,
    pub connection_tag: Option<String>,
    pub purity: Option<String>,
    pub client_identifier: Option<String>,
    pub module: Option<String>,
    pub action: Option<String>,
    pub ecid: Option<String>,
}

enum CheckoutSlot {
    Existing(Arc<OracleWorkerHandle>),
    ReservedOpening,
    Wait,
}

pub struct OraclePoolCore {
    options: OraclePoolOptions,
    state: Mutex<PoolState>,
    cvar: Condvar,
    async_notify: Notify,
}

impl OraclePoolCore {
    pub fn new(options: OraclePoolOptions) -> Self {
        Self {
            options,
            state: Mutex::new(PoolState {
                closed: false,
                idle: VecDeque::new(),
                borrowed: HashMap::new(),
                opening: 0,
            }),
            cvar: Condvar::new(),
            async_notify: Notify::new(),
        }
    }

    pub fn min_size(&self) -> usize {
        self.options.min_size
    }

    pub fn max_size(&self) -> usize {
        self.options.max_size
    }

    pub fn size(&self) -> usize {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.idle.len() + guard.borrowed.len() + guard.opening
    }

    pub fn idle_size(&self) -> usize {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.idle.len()
    }

    pub fn borrowed_size(&self) -> usize {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.borrowed.len()
    }

    pub fn is_closed(&self) -> bool {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.closed
    }

    pub fn stats_snapshot(&self) -> (usize, usize, usize, usize, usize, usize, bool) {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let idle = guard.idle.len();
        let borrowed = guard.borrowed.len();
        let opening = guard.opening;
        let size = idle + borrowed + opening;
        (
            self.options.min_size,
            self.options.max_size,
            size,
            idle,
            borrowed,
            opening,
            guard.closed,
        )
    }

    fn notify_all_waiters(&self) {
        self.cvar.notify_all();
        self.async_notify.notify_waiters();
    }

    fn normalize_purity(&self, purity: Option<&str>) -> Result<String, OracleError> {
        let raw = purity.unwrap_or_else(|| self.options.config.purity.as_str());
        let up = raw.trim().to_ascii_uppercase();
        if up != "SELF" && up != "NEW" {
            return Err(OracleError::Config(format!(
                "Invalid DRCP purity `{raw}`; expected 'SELF' or 'NEW'"
            )));
        }
        Ok(up)
    }

    fn resolve_timeout(&self, timeout: Option<f64>) -> Result<Duration, OracleError> {
        if let Some(t) = timeout {
            if !t.is_finite() || t <= 0.0 {
                return Err(OracleError::Config(
                    "Oracle pool acquire timeout must be > 0".to_owned(),
                ));
            }
            Ok(Duration::from_secs_f64(t))
        } else {
            Ok(self.options.acquire_timeout)
        }
    }

    fn sweep_and_try_checkout_locked(
        &self,
        guard: &mut PoolState,
        requested_tag: Option<&str>,
        purity: &str,
    ) -> Result<(CheckoutSlot, Vec<Arc<OracleWorkerHandle>>), OracleError> {
        if guard.closed {
            return Err(OracleError::Interface("Oracle pool is closed".to_owned()));
        }
        let now = Instant::now();
        let mut expired = Vec::new();
        let mut remaining_idle = VecDeque::with_capacity(guard.idle.len());
        while let Some(w) = guard.idle.pop_front() {
            let lifetime_expired = now.duration_since(w.created_at()) >= self.options.max_lifetime;
            let idle_expired = now.duration_since(w.last_used_at()) >= self.options.idle_timeout;
            if w.is_closed() || lifetime_expired || idle_expired {
                expired.push(w);
            } else {
                remaining_idle.push_back(w);
            }
        }
        guard.idle = remaining_idle;

        if !guard.idle.is_empty() {
            let chosen = if purity == "SELF" {
                let matched_pos = requested_tag.and_then(|req_tag| {
                    guard
                        .idle
                        .iter()
                        .position(|w| w.connection_tag().as_deref() == Some(req_tag))
                });
                let (w, tag_matched) = match matched_pos {
                    Some(pos) => (guard.idle.remove(pos).expect("valid index"), true),
                    None => (guard.idle.pop_front().expect("non-empty idle"), false),
                };
                w.set_tag_matched(tag_matched);
                w.set_purity("SELF".to_owned());
                w
            } else {
                let w = guard.idle.pop_front().expect("non-empty idle");
                w.reset_for_new_purity();
                w.set_purity("NEW".to_owned());
                w
            };
            guard.borrowed.insert(chosen.id(), Arc::clone(&chosen));
            return Ok((CheckoutSlot::Existing(chosen), expired));
        }

        if guard.opening + guard.idle.len() + guard.borrowed.len() < self.options.max_size {
            guard.opening += 1;
            return Ok((CheckoutSlot::ReservedOpening, expired));
        }

        Ok((CheckoutSlot::Wait, expired))
    }

    fn finalize_checkout(
        &self,
        slot: CheckoutSlot,
        purity: &str,
        request: &mut OracleCheckoutRequest,
    ) -> Result<Option<Arc<OracleWorkerHandle>>, OracleError> {
        match slot {
            CheckoutSlot::Existing(worker) => {
                let now = Instant::now();
                if self.options.health_check_interval > Duration::ZERO
                    && now.duration_since(worker.last_health_check_at())
                        >= self.options.health_check_interval
                {
                    if worker.dispatch_sync(WorkerCommand::Ping).is_err() {
                        let _ = worker.close_sync();
                        {
                            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                            guard.borrowed.remove(&worker.id());
                        }
                        self.notify_all_waiters();
                        return Ok(None);
                    }
                    worker.touch_health_check();
                }
                worker.set_was_created(false);
                worker.set_requested_tag(request.connection_tag.take());
                worker.touch_last_used();
                worker.stage_session_attrs(
                    request.client_identifier.take(),
                    request.module.take(),
                    request.action.take(),
                    request.ecid.take(),
                );
                Ok(Some(worker))
            }
            CheckoutSlot::ReservedOpening => {
                let spawn_res = OracleWorkerHandle::spawn(self.options.config.clone());
                let worker = match spawn_res {
                    Ok(w) => Arc::new(w),
                    Err(err) => {
                        {
                            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                            guard.opening = guard.opening.saturating_sub(1);
                        }
                        self.notify_all_waiters();
                        return Err(err);
                    }
                };
                if purity == "NEW" {
                    worker.reset_for_new_purity();
                }
                worker.set_purity(purity.to_owned());
                worker.set_tag_matched(false);
                worker.set_was_created(true);
                worker.set_requested_tag(request.connection_tag.take());
                worker.stage_session_attrs(
                    request.client_identifier.take(),
                    request.module.take(),
                    request.action.take(),
                    request.ecid.take(),
                );

                if let Err(err) = worker.dispatch_sync(WorkerCommand::Connect) {
                    let _ = worker.close_sync();
                    {
                        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                        guard.opening = guard.opening.saturating_sub(1);
                    }
                    self.notify_all_waiters();
                    return Err(err);
                }

                let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                guard.opening = guard.opening.saturating_sub(1);
                if guard.closed {
                    drop(guard);
                    let _ = worker.close_sync();
                    self.notify_all_waiters();
                    return Err(OracleError::Interface("Oracle pool is closed".to_owned()));
                }
                guard.borrowed.insert(worker.id(), Arc::clone(&worker));
                Ok(Some(worker))
            }
            CheckoutSlot::Wait => Ok(None),
        }
    }

    pub fn acquire_sync(
        &self,
        mut request: OracleCheckoutRequest,
    ) -> Result<Arc<OracleWorkerHandle>, OracleError> {
        let effective_purity = self.normalize_purity(request.purity.as_deref())?;
        let wait_dur = self.resolve_timeout(request.timeout)?;
        let deadline = Instant::now() + wait_dur;
        if request.connection_tag.is_none() {
            request.connection_tag = self.options.config.connection_tag.clone();
        }

        loop {
            let (slot, expired) = {
                let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                loop {
                    let (slot, expired) = self.sweep_and_try_checkout_locked(
                        &mut guard,
                        request.connection_tag.as_deref(),
                        &effective_purity,
                    )?;
                    if !matches!(slot, CheckoutSlot::Wait) || !expired.is_empty() {
                        break (slot, expired);
                    }
                    let now = Instant::now();
                    if now >= deadline {
                        return Err(OracleError::PoolExhausted(
                            "Oracle connection pool exhausted before acquire_timeout".to_owned(),
                        ));
                    }
                    let remaining = deadline.saturating_duration_since(now);
                    let (next_guard, timeout_res) = self
                        .cvar
                        .wait_timeout(guard, remaining)
                        .unwrap_or_else(|e| e.into_inner());
                    guard = next_guard;
                    if timeout_res.timed_out() && Instant::now() >= deadline {
                        return Err(OracleError::PoolExhausted(
                            "Oracle connection pool exhausted before acquire_timeout".to_owned(),
                        ));
                    }
                }
            };

            for w in expired {
                let _ = w.close_sync();
            }

            if matches!(slot, CheckoutSlot::Wait) {
                continue;
            }

            if let Some(worker) = self.finalize_checkout(slot, &effective_purity, &mut request)? {
                return Ok(worker);
            }
        }
    }

    pub async fn acquire_async(
        self: Arc<Self>,
        mut request: OracleCheckoutRequest,
    ) -> Result<Arc<OracleWorkerHandle>, OracleError> {
        let mut effective_purity = self.normalize_purity(request.purity.as_deref())?;
        let wait_dur = self.resolve_timeout(request.timeout)?;
        let deadline = Instant::now() + wait_dur;
        if request.connection_tag.is_none() {
            request.connection_tag = self.options.config.connection_tag.clone();
        }

        loop {
            let notified = self.async_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let (slot, expired) = {
                let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                self.sweep_and_try_checkout_locked(
                    &mut guard,
                    request.connection_tag.as_deref(),
                    &effective_purity,
                )?
            };

            for w in expired {
                let _ = w.close_sync();
            }

            if !matches!(slot, CheckoutSlot::Wait) {
                let core = Arc::clone(&self);
                #[cfg(feature = "pyo3")]
                let (finalized, returned_purity, returned_request) =
                    blocking_lane::run_async(move || {
                        let res = core.finalize_checkout(slot, &effective_purity, &mut request);
                        (res, effective_purity, request)
                    })
                    .await
                    .map_err(|e| {
                        OracleError::Interface(format!("pool checkout task panicked: {e}"))
                    })?;
                #[cfg(not(feature = "pyo3"))]
                let (finalized, returned_purity, returned_request) =
                    tokio::task::spawn_blocking(move || {
                        let res = core.finalize_checkout(slot, &effective_purity, &mut request);
                        (res, effective_purity, request)
                    })
                    .await
                    .map_err(|e| {
                        OracleError::Interface(format!("pool checkout task panicked: {e}"))
                    })?;

                if let Some(worker) = finalized? {
                    return Ok(worker);
                }
                effective_purity = returned_purity;
                request = returned_request;
                continue;
            }

            let now = Instant::now();
            if now >= deadline {
                return Err(OracleError::PoolExhausted(
                    "Oracle connection pool exhausted before acquire_timeout".to_owned(),
                ));
            }
            let remaining = deadline.saturating_duration_since(now);
            if tokio::time::timeout(remaining, notified).await.is_err()
                && Instant::now() >= deadline
            {
                return Err(OracleError::PoolExhausted(
                    "Oracle connection pool exhausted before acquire_timeout".to_owned(),
                ));
            }
        }
    }

    pub fn release_sync(
        &self,
        worker: &Arc<OracleWorkerHandle>,
        connection_tag: Option<String>,
        discard: bool,
    ) -> Result<(), OracleError> {
        let (was_borrowed, pool_closed) = {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let removed = guard.borrowed.remove(&worker.id()).is_some();
            (removed, guard.closed)
        };

        if !was_borrowed {
            if discard {
                let _ = worker.close_sync();
            }
            return Ok(());
        }

        let now = Instant::now();
        let lifetime_expired = now.duration_since(worker.created_at()) >= self.options.max_lifetime;
        let idle_expired = now.duration_since(worker.last_used_at()) >= self.options.idle_timeout;

        if discard || pool_closed || worker.is_closed() || lifetime_expired || idle_expired {
            let _ = worker.close_sync();
            self.notify_all_waiters();
            return Ok(());
        }

        if worker
            .reset_with_timeout(self.options.reset_timeout)
            .is_err()
            || worker.is_closed()
        {
            let _ = worker.close_sync();
            self.notify_all_waiters();
            return Ok(());
        }

        if let Some(tag) = connection_tag {
            worker.set_connection_tag(Some(tag));
        } else {
            worker.set_connection_tag(None);
            worker.reset_untagged_session_attrs();
        }
        worker.set_tag_matched(false);
        worker.set_was_created(false);
        worker.set_requested_tag(None);
        worker.touch_last_used();

        let should_close = {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if guard.closed
                || guard.idle.len() + guard.borrowed.len() + guard.opening > self.options.max_size
            {
                true
            } else {
                guard.idle.push_back(Arc::clone(worker));
                false
            }
        };

        if should_close {
            let _ = worker.close_sync();
        }
        self.notify_all_waiters();
        Ok(())
    }

    pub fn evict_sync(&self, worker: &Arc<OracleWorkerHandle>) -> Result<(), OracleError> {
        {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.borrowed.remove(&worker.id());
            guard.idle.retain(|w| w.id() != worker.id());
        }
        let _ = worker.close_sync();
        self.notify_all_waiters();
        Ok(())
    }

    pub fn close_sync(&self) -> Result<(), OracleError> {
        let (idle_workers, borrowed_workers) = {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.closed = true;
            let idle: Vec<Arc<OracleWorkerHandle>> = guard.idle.drain(..).collect();
            let borrowed: Vec<Arc<OracleWorkerHandle>> =
                guard.borrowed.drain().map(|(_, w)| w).collect();
            (idle, borrowed)
        };
        self.notify_all_waiters();
        for w in idle_workers.into_iter().chain(borrowed_workers) {
            let _ = w.close_sync();
        }
        Ok(())
    }
}

#[cfg(feature = "pyo3")]
fn build_pool_options_from_py(
    user: Option<String>,
    password: Option<String>,
    dsn: Option<String>,
    host: &str,
    port: i32,
    service_name: &str,
    sid: Option<String>,
    tns_admin: Option<String>,
    connect_descriptor: Option<String>,
    protocol: &str,
    ssl_server_dn_match: bool,
    ssl_server_cert_dn: Option<String>,
    tls_profile: &str,
    wallet_location: Option<String>,
    wallet_password: Option<String>,
    pem_cert_data: Option<Vec<u8>>,
    cwallet_sso_data: Option<Vec<u8>>,
    auth_mode: &str,
    externalauth: bool,
    access_token: Option<String>,
    token_auth_options: Option<BTreeMap<String, String>>,
    cclass: Option<String>,
    purity: &str,
    connection_tag: Option<String>,
    stmtcachesize: i32,
    prefetchrows: i64,
    arraysize: i64,
    call_timeout_ms: Option<i64>,
    connect_timeout: f64,
    enable_lowercase_column_names: bool,
    client_identifier: Option<String>,
    module: Option<String>,
    action: Option<String>,
    ecid: Option<String>,
    min_size: i64,
    max_size: i64,
    acquire_timeout: f64,
    reset_timeout: f64,
    close_timeout: f64,
    max_lifetime_seconds: f64,
    idle_timeout_seconds: f64,
    health_check_interval_seconds: f64,
    enable_reset_relay: bool,
) -> Result<OraclePoolOptions, OracleError> {
    let raw = build_raw_oracle_options(
        user,
        password,
        dsn,
        host.to_owned(),
        port,
        service_name.to_owned(),
        sid,
        tns_admin,
        connect_descriptor,
        protocol.to_owned(),
        ssl_server_dn_match,
        ssl_server_cert_dn,
        tls_profile.to_owned(),
        wallet_location,
        wallet_password,
        pem_cert_data,
        cwallet_sso_data,
        auth_mode.to_owned(),
        externalauth,
        access_token,
        token_auth_options,
        cclass,
        purity.to_owned(),
        connection_tag,
        stmtcachesize,
        prefetchrows,
        arraysize,
        call_timeout_ms,
        connect_timeout,
        enable_lowercase_column_names,
        client_identifier,
        module,
        action,
        ecid,
    );
    let mut cfg = OracleClientConfig::validate(raw)?;
    cfg.enable_reset_relay = enable_reset_relay;
    OraclePoolOptions::validate(
        cfg,
        min_size,
        max_size,
        acquire_timeout,
        reset_timeout,
        close_timeout,
        max_lifetime_seconds,
        idle_timeout_seconds,
        health_check_interval_seconds,
    )
}

#[cfg(feature = "pyo3")]
fn build_stats_dict(py: Python<'_>, core: &OraclePoolCore) -> PyResult<Py<PyDict>> {
    let (min_size, max_size, size, idle, borrowed, opening, closed) = core.stats_snapshot();
    let dict = PyDict::new(py);
    dict.set_item("min_size", min_size)?;
    dict.set_item("max_size", max_size)?;
    dict.set_item("size", size)?;
    dict.set_item("idle", idle)?;
    dict.set_item("idle_size", idle)?;
    dict.set_item("borrowed", borrowed)?;
    dict.set_item("borrowed_size", borrowed)?;
    dict.set_item("opening", opening)?;
    dict.set_item("closed", usize::from(closed))?;
    Ok(dict.unbind())
}

#[cfg(feature = "pyo3")]
struct PoolSingleCallArgs<'a, 'py> {
    sql: &'a str,
    params: Option<&'a Bound<'py, PyAny>>,
    out_binds: Option<&'a Bound<'py, PyAny>>,
    enable_uuid_binary: bool,
    fetch_decimals: bool,
    vector_return_format: &'a str,
    enable_lowercase_column_names: bool,
}

#[cfg(feature = "pyo3")]
fn prepare_pool_single_call(
    py: Python<'_>,
    args: PoolSingleCallArgs<'_, '_>,
) -> PyResult<PreparedExecute> {
    let parsed_format =
        VectorReturnFormat::parse(args.vector_return_format).map_err(|e| e.to_py_err(py))?;
    let options = OracleValueOptions {
        enable_uuid_binary: args.enable_uuid_binary,
        fetch_decimals: args.fetch_decimals,
        vector_return_format: parsed_format,
    };
    prepare_execute(
        py,
        args.sql,
        args.params,
        args.out_binds,
        options,
        args.enable_lowercase_column_names,
    )
}

/// Bounded synchronous physical Oracle connection pool (`vertebra.db.adapters.oracle._native.SyncOraclePool`).
#[cfg(feature = "pyo3")]
#[pyclass(
    name = "SyncOraclePool",
    module = "vertebra.db.adapters.oracle._native",
    frozen,
    immutable_type,
    weakref
)]
pub struct SyncOraclePool {
    inner: Arc<OraclePoolCore>,
}

#[cfg(feature = "pyo3")]
impl SyncOraclePool {
    fn single_call(
        &self,
        py: Python<'_>,
        args: PoolSingleCallArgs<'_, '_>,
        shape: ReplyShape,
    ) -> PyResult<Py<PyAny>> {
        let PreparedExecute {
            cmd,
            facts,
            out_spec,
            out_vars,
            options,
            lowercase,
        } = prepare_pool_single_call(py, args)?;
        let inner = Arc::clone(&self.inner);
        let reply = py
            .detach(|| {
                let worker = inner.acquire_sync(OracleCheckoutRequest::default())?;
                let exec_res = worker.dispatch_sync(cmd);
                let discard =
                    worker.is_closed() || exec_res.as_ref().is_err_and(is_fatal_transport);
                let release_res = inner.release_sync(&worker, None, discard);
                match exec_res {
                    Ok(reply) => {
                        release_res?;
                        Ok(reply)
                    }
                    Err(err) => {
                        let _ = release_res;
                        Err(err)
                    }
                }
            })
            .map_err(|e| e.to_py_err(py))?;
        shape_reply(
            py, reply, facts, options, lowercase, &out_spec, &out_vars, shape,
        )
    }

    fn fetch_wire(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
        enable_lowercase_column_names: bool,
        query: WireQuery,
    ) -> PyResult<Py<PyAny>> {
        let status = raw_status(status)?;
        let prepared = prepare_pool_single_call(
            py,
            PoolSingleCallArgs {
                sql,
                params,
                out_binds: None,
                enable_uuid_binary: true,
                fetch_decimals: false,
                vector_return_format: "list",
                enable_lowercase_column_names,
            },
        )?;
        let lowercase = prepared.lowercase;
        let inner = Arc::clone(&self.inner);
        let encoded = py
            .detach(|| {
                let worker = inner.acquire_sync(OracleCheckoutRequest::default())?;
                let exec_res = worker.dispatch_sync(prepared.cmd);
                let discard =
                    worker.is_closed() || exec_res.as_ref().is_err_and(is_fatal_transport);
                let release_res = inner.release_sync(&worker, None, discard);
                match exec_res {
                    Ok(reply) => {
                        release_res?;
                        Ok(encode_oracle_wire_reply(reply, query, lowercase))
                    }
                    Err(err) => {
                        let _ = release_res;
                        Err(err)
                    }
                }
            })
            .map_err(|e| e.to_py_err(py))?;
        encoded.into_response(py, status)
    }
}

#[cfg(feature = "pyo3")]
macro_rules! impl_oracle_pool_pymethods {
    (
        $pool:ident,
        client = $client:ident,
        acquire_ret = $acquire_ret:ty,
        unit_ret = $unit_ret:ty,
        single_ret = $single_ret:ty,
        single_calls = [ $( $sc_name:ident => $sc_shape:path ),* $(,)? ],
        extra = { $($extra:tt)* }
    ) => {
        #[pymethods]
        impl $pool {
            #[new]
            #[pyo3(signature = (
                *,
                user=None,
                password=None,
                dsn=None,
                host="localhost",
                port=1521,
                service_name="FREEPDB1",
                sid=None,
                tns_admin=None,
                connect_descriptor=None,
                protocol="tcp",
                ssl_server_dn_match=true,
                ssl_server_cert_dn=None,
                tls_profile="compatible",
                wallet_location=None,
                wallet_password=None,
                pem_cert_data=None,
                cwallet_sso_data=None,
                auth_mode="password",
                externalauth=false,
                access_token=None,
                token_auth_options=None,
                cclass=None,
                purity="SELF",
                connection_tag=None,
                stmtcachesize=64,
                prefetchrows=256,
                arraysize=256,
                call_timeout_ms=None,
                connect_timeout=10.0,
                enable_lowercase_column_names=true,
                client_identifier=None,
                module=None,
                action=None,
                ecid=None,
                min_size=1,
                max_size=10,
                acquire_timeout=30.0,
                reset_timeout=10.0,
                close_timeout=30.0,
                max_lifetime_seconds=3600.0,
                idle_timeout_seconds=600.0,
                health_check_interval_seconds=30.0,
                enable_reset_relay=true,
            ))]
            pub fn new(
                py: Python<'_>,
                user: Option<String>,
                password: Option<String>,
                dsn: Option<String>,
                host: &str,
                port: i32,
                service_name: &str,
                sid: Option<String>,
                tns_admin: Option<String>,
                connect_descriptor: Option<String>,
                protocol: &str,
                ssl_server_dn_match: bool,
                ssl_server_cert_dn: Option<String>,
                tls_profile: &str,
                wallet_location: Option<String>,
                wallet_password: Option<String>,
                pem_cert_data: Option<Vec<u8>>,
                cwallet_sso_data: Option<Vec<u8>>,
                auth_mode: &str,
                externalauth: bool,
                access_token: Option<String>,
                token_auth_options: Option<BTreeMap<String, String>>,
                cclass: Option<String>,
                purity: &str,
                connection_tag: Option<String>,
                stmtcachesize: i32,
                prefetchrows: i64,
                arraysize: i64,
                call_timeout_ms: Option<i64>,
                connect_timeout: f64,
                enable_lowercase_column_names: bool,
                client_identifier: Option<String>,
                module: Option<String>,
                action: Option<String>,
                ecid: Option<String>,
                min_size: i64,
                max_size: i64,
                acquire_timeout: f64,
                reset_timeout: f64,
                close_timeout: f64,
                max_lifetime_seconds: f64,
                idle_timeout_seconds: f64,
                health_check_interval_seconds: f64,
                enable_reset_relay: bool,
            ) -> PyResult<Self> {
                let options = build_pool_options_from_py(
                    user,
                    password,
                    dsn,
                    host,
                    port,
                    service_name,
                    sid,
                    tns_admin,
                    connect_descriptor,
                    protocol,
                    ssl_server_dn_match,
                    ssl_server_cert_dn,
                    tls_profile,
                    wallet_location,
                    wallet_password,
                    pem_cert_data,
                    cwallet_sso_data,
                    auth_mode,
                    externalauth,
                    access_token,
                    token_auth_options,
                    cclass,
                    purity,
                    connection_tag,
                    stmtcachesize,
                    prefetchrows,
                    arraysize,
                    call_timeout_ms,
                    connect_timeout,
                    enable_lowercase_column_names,
                    client_identifier,
                    module,
                    action,
                    ecid,
                    min_size,
                    max_size,
                    acquire_timeout,
                    reset_timeout,
                    close_timeout,
                    max_lifetime_seconds,
                    idle_timeout_seconds,
                    health_check_interval_seconds,
                    enable_reset_relay,
                )
                .map_err(|e| e.to_py_err(py))?;
                Ok(Self {
                    inner: Arc::new(OraclePoolCore::new(options)),
                })
            }

            #[getter]
            pub fn min_size(&self) -> usize {
                self.inner.min_size()
            }

            #[getter]
            pub fn max_size(&self) -> usize {
                self.inner.max_size()
            }

            #[getter]
            pub fn size(&self) -> usize {
                self.inner.size()
            }

            #[getter]
            pub fn idle_size(&self) -> usize {
                self.inner.idle_size()
            }

            #[getter]
            pub fn borrowed_size(&self) -> usize {
                self.inner.borrowed_size()
            }

            #[getter]
            pub fn closed(&self) -> bool {
                self.inner.is_closed()
            }

            #[pyo3(signature = (
                *,
                timeout=None,
                connection_tag=None,
                purity=None,
                client_identifier=None,
                module=None,
                action=None,
                ecid=None,
            ))]
            pub fn acquire_from_pool(
                &self,
                py: Python<'_>,
                timeout: Option<f64>,
                connection_tag: Option<String>,
                purity: Option<String>,
                client_identifier: Option<String>,
                module: Option<String>,
                action: Option<String>,
                ecid: Option<String>,
            ) -> PyResult<$acquire_ret> {
                self.acquire(
                    py,
                    timeout,
                    connection_tag,
                    purity,
                    client_identifier,
                    module,
                    action,
                    ecid,
                )
            }

            #[pyo3(signature = (
                client,
                *,
                connection_tag=None,
                discard=false,
            ))]
            pub fn release_to_pool(
                &self,
                py: Python<'_>,
                client: &$client,
                connection_tag: Option<String>,
                discard: bool,
            ) -> PyResult<$unit_ret> {
                self.release(py, client, connection_tag, discard)
            }

            pub fn stats(&self, py: Python<'_>) -> PyResult<Py<PyDict>> {
                build_stats_dict(py, &self.inner)
            }

            $(
                #[pyo3(
                    signature = (
                        sql,
                        params = None,
                        *,
                        out_binds = None,
                        enable_uuid_binary = true,
                        fetch_decimals = false,
                        vector_return_format = "list",
                        enable_lowercase_column_names = true,
                    ),
                    text_signature = "($self, sql, params=(), *, out_binds=None, enable_uuid_binary=True, fetch_decimals=False, vector_return_format='list', enable_lowercase_column_names=True)"
                )]
                pub fn $sc_name(
                    &self,
                    py: Python<'_>,
                    sql: &str,
                    params: Option<&Bound<'_, PyAny>>,
                    out_binds: Option<&Bound<'_, PyAny>>,
                    enable_uuid_binary: bool,
                    fetch_decimals: bool,
                    vector_return_format: &str,
                    enable_lowercase_column_names: bool,
                ) -> PyResult<$single_ret> {
                    self.single_call(
                        py,
                        PoolSingleCallArgs {
                            sql,
                            params,
                            out_binds,
                            enable_uuid_binary,
                            fetch_decimals,
                            vector_return_format,
                            enable_lowercase_column_names,
                        },
                        $sc_shape,
                    )
                }
            )*

            #[pyo3(
                signature = (
                    sql,
                    params = None,
                    *,
                    out_binds = None,
                    enable_uuid_binary = true,
                    fetch_decimals = false,
                    vector_return_format = "list",
                    enable_lowercase_column_names = true,
                    list_names = false,
                ),
                text_signature = "($self, sql, params=(), *, out_binds=None, enable_uuid_binary=True, fetch_decimals=False, vector_return_format='list', enable_lowercase_column_names=True, list_names=False)"
            )]
            pub fn fetch_rows(
                &self,
                py: Python<'_>,
                sql: &str,
                params: Option<&Bound<'_, PyAny>>,
                out_binds: Option<&Bound<'_, PyAny>>,
                enable_uuid_binary: bool,
                fetch_decimals: bool,
                vector_return_format: &str,
                enable_lowercase_column_names: bool,
                list_names: bool,
            ) -> PyResult<$single_ret> {
                let shape = ReplyShape::RowsAndNames { list_names };
                self.single_call(
                    py,
                    PoolSingleCallArgs {
                        sql,
                        params,
                        out_binds,
                        enable_uuid_binary,
                        fetch_decimals,
                        vector_return_format,
                        enable_lowercase_column_names,
                    },
                    shape,
                )
            }

            #[pyo3(signature = (sql, params = None, *, status = 200, enable_lowercase_column_names = true))]
            pub fn fetch_json_bytes(
                &self,
                py: Python<'_>,
                sql: &str,
                params: Option<&Bound<'_, PyAny>>,
                status: i64,
                enable_lowercase_column_names: bool,
            ) -> PyResult<$single_ret> {
                self.fetch_wire(
                    py,
                    sql,
                    params,
                    status,
                    enable_lowercase_column_names,
                    WireQuery::Rows(WireOutputFormat::JsonBytes),
                )
            }

            #[pyo3(signature = (sql, params = None, *, status = 200, enable_lowercase_column_names = true))]
            pub fn fetch_msgpack_bytes(
                &self,
                py: Python<'_>,
                sql: &str,
                params: Option<&Bound<'_, PyAny>>,
                status: i64,
                enable_lowercase_column_names: bool,
            ) -> PyResult<$single_ret> {
                self.fetch_wire(
                    py,
                    sql,
                    params,
                    status,
                    enable_lowercase_column_names,
                    WireQuery::Rows(WireOutputFormat::MsgPackBytes),
                )
            }

            #[pyo3(signature = (sql, params = None, *, status = 200, enable_lowercase_column_names = true))]
            pub fn fetch_raw_json_value(
                &self,
                py: Python<'_>,
                sql: &str,
                params: Option<&Bound<'_, PyAny>>,
                status: i64,
                enable_lowercase_column_names: bool,
            ) -> PyResult<$single_ret> {
                self.fetch_wire(
                    py,
                    sql,
                    params,
                    status,
                    enable_lowercase_column_names,
                    WireQuery::JsonValue,
                )
            }

            $($extra)*
        }
    };
}

#[cfg(feature = "pyo3")]
impl_oracle_pool_pymethods!(
    SyncOraclePool,
    client = SyncOracleClient,
    acquire_ret = SyncOracleClient,
    unit_ret = (),
    single_ret = Py<PyAny>,
    single_calls = [
        fetch_dicts => ReplyShape::Dicts,
        fetch_value => ReplyShape::FirstValue,
        execute_dml => ReplyShape::Dml,
    ],
    extra = {
        #[pyo3(signature = (
            *,
            timeout=None,
            connection_tag=None,
            purity=None,
            client_identifier=None,
            module=None,
            action=None,
            ecid=None,
        ))]
        pub fn acquire(
            &self,
            py: Python<'_>,
            timeout: Option<f64>,
            connection_tag: Option<String>,
            purity: Option<String>,
            client_identifier: Option<String>,
            module: Option<String>,
            action: Option<String>,
            ecid: Option<String>,
        ) -> PyResult<SyncOracleClient> {
            let inner = Arc::clone(&self.inner);
            let request = OracleCheckoutRequest {
                timeout,
                connection_tag,
                purity,
                client_identifier,
                module,
                action,
                ecid,
            };
            let worker = py
                .detach(|| inner.acquire_sync(request))
                .map_err(|e| e.to_py_err(py))?;
            Ok(SyncOracleClient::from_worker(worker))
        }

        #[pyo3(signature = (
            client,
            *,
            connection_tag=None,
            discard=false,
        ))]
        pub fn release(
            &self,
            py: Python<'_>,
            client: &SyncOracleClient,
            connection_tag: Option<String>,
            discard: bool,
        ) -> PyResult<()> {
            let inner = Arc::clone(&self.inner);
            let worker = Arc::clone(client.worker());
            py.detach(|| inner.release_sync(&worker, connection_tag, discard))
                .map_err(|e| e.to_py_err(py))
        }

        pub fn evict(&self, py: Python<'_>, client: &SyncOracleClient) -> PyResult<()> {
            let inner = Arc::clone(&self.inner);
            let worker = Arc::clone(client.worker());
            py.detach(|| inner.evict_sync(&worker))
                .map_err(|e| e.to_py_err(py))
        }

        pub fn close(&self, py: Python<'_>) -> PyResult<()> {
            let inner = Arc::clone(&self.inner);
            py.detach(|| inner.close_sync())
                .map_err(|e| e.to_py_err(py))
        }
    }
);

#[cfg(feature = "pyo3")]
struct AsyncPoolReleaseGuard {
    inner: Arc<OraclePoolCore>,
    worker: Option<Arc<OracleWorkerHandle>>,
}

#[cfg(feature = "pyo3")]
impl AsyncPoolReleaseGuard {
    fn new(inner: Arc<OraclePoolCore>, worker: Arc<OracleWorkerHandle>) -> Self {
        Self {
            inner,
            worker: Some(worker),
        }
    }

    fn worker(&self) -> &Arc<OracleWorkerHandle> {
        self.worker
            .as_ref()
            .expect("guard worker present before disarm")
    }

    fn disarm(mut self) -> (Arc<OraclePoolCore>, Arc<OracleWorkerHandle>) {
        let worker = self.worker.take().expect("guard disarmed once");
        (Arc::clone(&self.inner), worker)
    }
}

#[cfg(feature = "pyo3")]
impl Drop for AsyncPoolReleaseGuard {
    fn drop(&mut self) {
        if let Some(worker) = self.worker.take() {
            let inner = Arc::clone(&self.inner);
            blocking_lane::submit(Box::new(move || {
                let _ = inner.release_sync(&worker, None, true);
            }));
        }
    }
}

/// Bounded asynchronous physical Oracle connection pool (`vertebra.db.adapters.oracle._native.AsyncOraclePool`).
#[cfg(feature = "pyo3")]
#[pyclass(
    name = "AsyncOraclePool",
    module = "vertebra.db.adapters.oracle._native",
    frozen,
    immutable_type,
    weakref
)]
pub struct AsyncOraclePool {
    inner: Arc<OraclePoolCore>,
}

#[cfg(feature = "pyo3")]
impl AsyncOraclePool {
    fn single_call(
        &self,
        py: Python<'_>,
        args: PoolSingleCallArgs<'_, '_>,
        shape: ReplyShape,
    ) -> PyResult<TaskAwaitable> {
        let PreparedExecute {
            cmd,
            facts,
            out_spec,
            out_vars,
            options,
            lowercase,
        } = prepare_pool_single_call(py, args)?;
        let inner = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move {
                let worker = Arc::clone(&inner)
                    .acquire_async(OracleCheckoutRequest::default())
                    .await?;
                let guard = AsyncPoolReleaseGuard::new(inner, worker);
                let exec_res = guard.worker().dispatch_async_raw(cmd).await;
                let discard =
                    guard.worker().is_closed() || exec_res.as_ref().is_err_and(is_fatal_transport);
                let (release_inner, release_worker) = guard.disarm();
                let release_res = blocking_lane::run_async(move || {
                    release_inner.release_sync(&release_worker, None, discard)
                })
                .await
                .map_err(|e| OracleError::Interface(format!("pool release task panicked: {e}")))
                .and_then(|res| res);
                match exec_res {
                    Ok(reply) => {
                        release_res?;
                        Ok(reply)
                    }
                    Err(err) => {
                        let _ = release_res;
                        Err(err)
                    }
                }
            },
            move |py, reply| {
                shape_reply(
                    py, reply, facts, options, lowercase, &out_spec, &out_vars, shape,
                )
            },
            |py, err| err.to_py_err(py),
            ORACLE_COMPLETION_DRAINER_ATTR,
        )
    }

    fn fetch_wire(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
        enable_lowercase_column_names: bool,
        query: WireQuery,
    ) -> PyResult<TaskAwaitable> {
        let status = raw_status(status)?;
        let prepared = prepare_pool_single_call(
            py,
            PoolSingleCallArgs {
                sql,
                params,
                out_binds: None,
                enable_uuid_binary: true,
                fetch_decimals: false,
                vector_return_format: "list",
                enable_lowercase_column_names,
            },
        )?;
        let lowercase = prepared.lowercase;
        let inner = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move {
                let worker = Arc::clone(&inner)
                    .acquire_async(OracleCheckoutRequest::default())
                    .await?;
                let guard = AsyncPoolReleaseGuard::new(inner, worker);
                let exec_res = guard.worker().dispatch_async_raw(prepared.cmd).await;
                let discard =
                    guard.worker().is_closed() || exec_res.as_ref().is_err_and(is_fatal_transport);
                let (release_inner, release_worker) = guard.disarm();
                let release_res = blocking_lane::run_async(move || {
                    release_inner.release_sync(&release_worker, None, discard)
                })
                .await
                .map_err(|e| OracleError::Interface(format!("pool release task panicked: {e}")))
                .and_then(|res| res);
                match exec_res {
                    Ok(reply) => {
                        release_res?;
                        Ok::<WireResult, OracleError>(encode_oracle_wire_reply(
                            reply, query, lowercase,
                        ))
                    }
                    Err(err) => {
                        let _ = release_res;
                        Err(err)
                    }
                }
            },
            move |py, encoded| encoded.into_response(py, status),
            |py, err| err.to_py_err(py),
            ORACLE_COMPLETION_DRAINER_ATTR,
        )
    }
}

#[cfg(feature = "pyo3")]
impl_oracle_pool_pymethods!(
    AsyncOraclePool,
    client = AsyncOracleClient,
    acquire_ret = TaskAwaitable,
    unit_ret = TaskAwaitable,
    single_ret = TaskAwaitable,
    single_calls = [
        fetch_dicts => ReplyShape::Dicts,
        fetch_value => ReplyShape::FirstValue,
        execute_dml => ReplyShape::Dml,
    ],
    extra = {
        #[pyo3(signature = (
            *,
            timeout=None,
            connection_tag=None,
            purity=None,
            client_identifier=None,
            module=None,
            action=None,
            ecid=None,
        ))]
        pub fn acquire(
            &self,
            py: Python<'_>,
            timeout: Option<f64>,
            connection_tag: Option<String>,
            purity: Option<String>,
            client_identifier: Option<String>,
            module: Option<String>,
            action: Option<String>,
            ecid: Option<String>,
        ) -> PyResult<TaskAwaitable> {
            let inner = Arc::clone(&self.inner);
            let request = OracleCheckoutRequest {
                timeout,
                connection_tag,
                purity,
                client_identifier,
                module,
                action,
                ecid,
            };
            spawn_rust_db_task_with_attr(
                py,
                async move { inner.acquire_async(request).await },
                |py, worker| {
                    let client = AsyncOracleClient::from_worker(worker);
                    Ok(Py::new(py, client)?.into_any())
                },
                |py, err| err.to_py_err(py),
                ORACLE_COMPLETION_DRAINER_ATTR,
            )
        }

        #[pyo3(signature = (
            client,
            *,
            connection_tag=None,
            discard=false,
        ))]
        pub fn release(
            &self,
            py: Python<'_>,
            client: &AsyncOracleClient,
            connection_tag: Option<String>,
            discard: bool,
        ) -> PyResult<TaskAwaitable> {
            let inner = Arc::clone(&self.inner);
            let worker = Arc::clone(client.worker());
            spawn_blocking_completion(
                py,
                move || inner.release_sync(&worker, connection_tag, discard),
                |py, ()| Ok(py.None()),
                |py, err| err.to_py_err(py),
                ORACLE_COMPLETION_DRAINER_ATTR,
            )
        }

        pub fn evict(
            &self,
            py: Python<'_>,
            client: &AsyncOracleClient,
        ) -> PyResult<TaskAwaitable> {
            let inner = Arc::clone(&self.inner);
            let worker = Arc::clone(client.worker());
            spawn_blocking_completion(
                py,
                move || inner.evict_sync(&worker),
                |py, ()| Ok(py.None()),
                |py, err| err.to_py_err(py),
                ORACLE_COMPLETION_DRAINER_ATTR,
            )
        }

        pub fn close(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
            let inner = Arc::clone(&self.inner);
            spawn_blocking_completion(
                py,
                move || inner.close_sync(),
                |py, ()| Ok(py.None()),
                |py, err| err.to_py_err(py),
                ORACLE_COMPLETION_DRAINER_ATTR,
            )
        }
    }
);

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::{OraclePoolCore, OraclePoolOptions, is_fatal_transport};
    use crate::client::{OracleWorkerHandle, WorkerCommand};
    use crate::config::{OracleClientConfig, RawOracleOptions};
    use crate::errors::OracleError;

    fn test_pool_core() -> OraclePoolCore {
        let cfg = OracleClientConfig::validate(RawOracleOptions {
            host: "localhost".to_owned(),
            ..Default::default()
        })
        .expect("valid oracle config");
        let opts = OraclePoolOptions::validate(cfg, 0, 2, 5.0, 2.0, 2.0, 60.0, 60.0, 0.0)
            .expect("valid pool options");
        OraclePoolCore::new(opts)
    }

    #[test]
    fn fatal_transport_rule_matches_sqlstate_and_vendor_codes() {
        for code in [3113, 3114, 3135, 12537] {
            let err = OracleError::Server {
                code,
                message: format!("ORA-{code:05}: broken session"),
            };
            assert!(is_fatal_transport(&err), "ORA-{code} should be fatal");
        }
        let transport_err = OracleError::Transport {
            code: None,
            message: "broken pipe".to_owned(),
        };
        assert!(is_fatal_transport(&transport_err));

        let table_missing = OracleError::Server {
            code: 942,
            message: "ORA-00942: table or view does not exist".to_owned(),
        };
        assert!(!is_fatal_transport(&table_missing));

        let unique_violation = OracleError::Server {
            code: 1,
            message: "ORA-00001: unique constraint violated".to_owned(),
        };
        assert!(!is_fatal_transport(&unique_violation));
    }

    #[test]
    fn release_sync_invokes_reset_for_in_transaction_and_may_have_open_txn() {
        let pool = test_pool_core();
        let worker_tx =
            Arc::new(OracleWorkerHandle::spawn(pool.options.config.clone()).expect("spawn worker"));
        {
            let mut guard = pool.state.lock().unwrap_or_else(|e| e.into_inner());
            guard
                .borrowed
                .insert(worker_tx.id(), Arc::clone(&worker_tx));
        }
        worker_tx
            .dispatch_sync(WorkerCommand::Begin)
            .expect("begin marks worker in transaction");
        assert!(worker_tx.is_in_transaction());
        pool.release_sync(&worker_tx, None, false)
            .expect("release rolls back in-transaction worker");
        assert_eq!(worker_tx.reset_rollbacks(), 1);
        assert!(!worker_tx.is_in_transaction());
        assert!(!worker_tx.may_have_open_txn());

        let worker_dirty = Arc::new(
            OracleWorkerHandle::spawn(pool.options.config.clone()).expect("spawn second worker"),
        );
        {
            let mut guard = pool.state.lock().unwrap_or_else(|e| e.into_inner());
            guard
                .borrowed
                .insert(worker_dirty.id(), Arc::clone(&worker_dirty));
        }
        worker_dirty.mark_may_have_open_txn();
        assert!(!worker_dirty.is_in_transaction());
        assert!(worker_dirty.may_have_open_txn());
        pool.release_sync(&worker_dirty, None, false)
            .expect("release rolls back worker with may_have_open_txn");
        assert_eq!(worker_dirty.reset_rollbacks(), 1);
        assert!(!worker_dirty.may_have_open_txn());

        pool.close_sync().expect("close pool");
    }
}
