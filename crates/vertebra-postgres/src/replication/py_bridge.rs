use super::preflight::{ensure_session_capable_pooler, validate_replication_identifier};
use super::{
    OldTupleKind, PgOutputRelationSchema, PgOutputTupleValue, PostgresReplicationConnection,
    ReplicationDedupKey, ReplicationEventDelivery, ReplicationProtocolOptions, ReplicationRecord,
    ReplicationStreamEvent, ReplicationSupervisor, VerifiedReplicationIdentity,
    build_create_publication_sql, build_drop_publication_sql,
};
use crate::async_client::{AsyncPostgresClient, POSTGRES_COMPLETION_DRAINER_ATTR};
use crate::config::{PostgresConfig, RawPostgresOptions};
use crate::errors::{PostgresError, postgres_error_to_py};
use crate::python_values::pg_value_to_python;
use crate::session::statements::PoolerMode;
use crate::sync_client::{
    extract_cloud_auth_options, extract_iam_auth_options, extract_session_gucs, extract_strict_f64,
    extract_strict_i64, extract_strict_opt_i64,
};
use pyo3::exceptions::{PyStopAsyncIteration, PyTypeError, PyValueError};
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyBool, PyBytes, PyDict, PyList, PyString};
use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;
use vertebra_db::py_async::{
    TaskAwaitable, TaskHandle, spawn_rust_db_task_with_attr,
    spawn_rust_db_task_with_attr_and_cancel, spawn_rust_db_task_with_attr_and_future,
};

pub(super) struct CachedReplicationPyTypes {
    pub(super) pg_unchanged_toast: Py<PyAny>,
    replication_identity: Py<PyAny>,
    replication_record: Py<PyAny>,
}

static REPLICATION_PY_TYPES: PyOnceLock<CachedReplicationPyTypes> = PyOnceLock::new();

/// Project a single replication [`PgOutputTupleValue`] into Python without leaking `UnchangedToast`
/// into SQL [`crate::result::PgValue`] or parameter binding codecs.
pub fn pgoutput_tuple_value_to_python(
    py: Python<'_>,
    value: &PgOutputTupleValue,
) -> PyResult<Py<PyAny>> {
    match value {
        PgOutputTupleValue::Null => Ok(py.None()),
        PgOutputTupleValue::UnchangedToast => {
            let py_types = resolve_replication_py_types(py)?;
            Ok(py_types.pg_unchanged_toast.clone_ref(py))
        }
        PgOutputTupleValue::Value(val) => pg_value_to_python(py, val),
    }
}

/// Project a decoded `pgoutput` tuple aligned with `relation` into an ordered Python `dict[str, Any]`.
pub fn pgoutput_tuple_to_python_dict(
    py: Python<'_>,
    relation: &PgOutputRelationSchema,
    tuple: &[PgOutputTupleValue],
) -> PyResult<Py<PyDict>> {
    if relation.columns.len() != tuple.len() {
        return Err(crate::errors::postgres_error_to_py(
            py,
            PostgresError::Protocol(format!(
                "pgoutput tuple width {} does not match relation {}.{} width {}",
                tuple.len(),
                relation.namespace,
                relation.name,
                relation.columns.len()
            )),
        ));
    }
    let out = PyDict::new(py);
    for (col, cell) in relation.columns.iter().zip(tuple.iter()) {
        let py_cell = pgoutput_tuple_value_to_python(py, cell)?;
        out.set_item(col.name.as_str(), py_cell)?;
    }
    Ok(out.unbind())
}

/// Project a [`VerifiedReplicationIdentity`] into `vertebra.db.adapters.postgres.types.PostgresReplicationIdentity`.
pub fn verified_identity_to_python(
    py: Python<'_>,
    identity: &VerifiedReplicationIdentity,
) -> PyResult<Py<PyAny>> {
    let py_types = resolve_replication_py_types(py)?;
    Ok(py_types
        .replication_identity
        .bind(py)
        .call1((
            identity.system_identifier.as_str(),
            identity.database.as_str(),
            identity.slot.as_str(),
            identity.publication_fingerprint.as_str(),
        ))?
        .unbind())
}

fn old_tuple_kind_str(kind: OldTupleKind) -> &'static str {
    match kind {
        OldTupleKind::Key => "key",
        OldTupleKind::Full => "full",
    }
}

fn dedup_key_to_python<'py>(
    py: Python<'py>,
    dedup: &ReplicationDedupKey,
) -> PyResult<Bound<'py, PyDict>> {
    let out = PyDict::new(py);
    out.set_item(
        intern!(py, "system_identifier"),
        dedup.system_identifier.as_str(),
    )?;
    out.set_item(intern!(py, "slot"), dedup.slot.as_str())?;
    out.set_item(intern!(py, "begin_final_lsn"), dedup.begin_final_lsn)?;
    out.set_item(
        intern!(py, "transaction_ordinal"),
        dedup.transaction_ordinal,
    )?;
    if let Some(stream_xid) = dedup.stream_xid {
        out.set_item(intern!(py, "stream_xid"), stream_xid)?;
    }
    Ok(out)
}

fn relation_schema_to_python<'py>(
    py: Python<'py>,
    relation: &PgOutputRelationSchema,
) -> PyResult<Bound<'py, PyDict>> {
    let out = PyDict::new(py);
    out.set_item(intern!(py, "relation_oid"), relation.relation_oid)?;
    out.set_item(intern!(py, "namespace"), relation.namespace.as_str())?;
    out.set_item(intern!(py, "name"), relation.name.as_str())?;
    let mut replica_buf = [0u8; 4];
    let replica_identity = char::from(relation.replica_identity).encode_utf8(&mut replica_buf);
    out.set_item(intern!(py, "replica_identity"), &*replica_identity)?;
    let mut cols = Vec::with_capacity(relation.columns.len());
    for col in relation.columns.iter() {
        let col_dict = PyDict::new(py);
        col_dict.set_item(intern!(py, "is_key"), col.is_key)?;
        col_dict.set_item(intern!(py, "name"), col.name.as_str())?;
        col_dict.set_item(intern!(py, "type_oid"), col.type_oid)?;
        col_dict.set_item(intern!(py, "type_modifier"), col.type_modifier)?;
        cols.push(col_dict);
    }
    out.set_item(intern!(py, "columns"), PyList::new(py, cols)?)?;
    Ok(out)
}

/// Losslessly convert a [`ReplicationStreamEvent`] into `vertebra.db.adapters.postgres.types.PostgresReplicationRecord`.
pub fn replication_stream_event_to_python(
    py: Python<'_>,
    event: &ReplicationStreamEvent,
) -> PyResult<Py<PyAny>> {
    let py_types = resolve_replication_py_types(py)?;
    match event {
        ReplicationStreamEvent::Control {
            identity,
            acknowledged_lsn,
            generation,
        } => {
            let payload = PyDict::new(py);
            payload.set_item(
                intern!(py, "identity"),
                verified_identity_to_python(py, identity)?,
            )?;
            payload.set_item(intern!(py, "acknowledged_lsn"), *acknowledged_lsn)?;
            Ok(py_types
                .replication_record
                .bind(py)
                .call1(("control", payload, py.None(), *generation))?
                .unbind())
        }
        ReplicationStreamEvent::Record { record, generation } => {
            let payload = PyDict::new(py);
            let (kind, commit_end_lsn): (&str, Option<u64>) = match record {
                ReplicationRecord::Begin {
                    dedup,
                    xid,
                    begin_final_lsn,
                    commit_time_pg_us,
                } => {
                    payload.set_item(intern!(py, "dedup"), dedup_key_to_python(py, dedup)?)?;
                    payload.set_item(intern!(py, "xid"), *xid)?;
                    payload.set_item(intern!(py, "begin_final_lsn"), *begin_final_lsn)?;
                    payload.set_item(intern!(py, "commit_time_pg_us"), *commit_time_pg_us)?;
                    ("begin", None)
                }
                ReplicationRecord::Insert {
                    dedup,
                    xid,
                    relation,
                    new_tuple,
                } => {
                    payload.set_item(intern!(py, "dedup"), dedup_key_to_python(py, dedup)?)?;
                    payload.set_item(intern!(py, "xid"), *xid)?;
                    payload.set_item(
                        intern!(py, "relation"),
                        relation_schema_to_python(py, relation)?,
                    )?;
                    payload.set_item(
                        intern!(py, "new_tuple"),
                        pgoutput_tuple_to_python_dict(py, relation, new_tuple)?,
                    )?;
                    ("insert", None)
                }
                ReplicationRecord::Update {
                    dedup,
                    xid,
                    relation,
                    old_kind,
                    old_tuple,
                    new_tuple,
                } => {
                    payload.set_item(intern!(py, "dedup"), dedup_key_to_python(py, dedup)?)?;
                    payload.set_item(intern!(py, "xid"), *xid)?;
                    payload.set_item(
                        intern!(py, "relation"),
                        relation_schema_to_python(py, relation)?,
                    )?;
                    payload.set_item(intern!(py, "old_kind"), old_kind.map(old_tuple_kind_str))?;
                    let old_py = match old_tuple {
                        Some(tuple) => Some(pgoutput_tuple_to_python_dict(py, relation, tuple)?),
                        None => None,
                    };
                    payload.set_item(intern!(py, "old_tuple"), old_py)?;
                    payload.set_item(
                        intern!(py, "new_tuple"),
                        pgoutput_tuple_to_python_dict(py, relation, new_tuple)?,
                    )?;
                    ("update", None)
                }
                ReplicationRecord::Delete {
                    dedup,
                    xid,
                    relation,
                    old_kind,
                    old_tuple,
                } => {
                    payload.set_item(intern!(py, "dedup"), dedup_key_to_python(py, dedup)?)?;
                    payload.set_item(intern!(py, "xid"), *xid)?;
                    payload.set_item(
                        intern!(py, "relation"),
                        relation_schema_to_python(py, relation)?,
                    )?;
                    payload.set_item(intern!(py, "old_kind"), old_tuple_kind_str(*old_kind))?;
                    payload.set_item(
                        intern!(py, "old_tuple"),
                        pgoutput_tuple_to_python_dict(py, relation, old_tuple)?,
                    )?;
                    ("delete", None)
                }
                ReplicationRecord::Truncate {
                    dedup,
                    xid,
                    relations,
                    cascade,
                    restart_identity,
                } => {
                    payload.set_item(intern!(py, "dedup"), dedup_key_to_python(py, dedup)?)?;
                    payload.set_item(intern!(py, "xid"), *xid)?;
                    let mut rel_list = Vec::with_capacity(relations.len());
                    for rel in relations {
                        rel_list.push(relation_schema_to_python(py, rel)?);
                    }
                    payload.set_item(intern!(py, "relations"), PyList::new(py, rel_list)?)?;
                    payload.set_item(intern!(py, "cascade"), *cascade)?;
                    payload.set_item(intern!(py, "restart_identity"), *restart_identity)?;
                    ("truncate", None)
                }
                ReplicationRecord::Message {
                    dedup,
                    xid,
                    transactional,
                    message_lsn,
                    prefix,
                    content,
                } => {
                    let dedup_py = match dedup {
                        Some(key) => Some(dedup_key_to_python(py, key)?),
                        None => None,
                    };
                    payload.set_item(intern!(py, "dedup"), dedup_py)?;
                    payload.set_item(intern!(py, "xid"), *xid)?;
                    payload.set_item(intern!(py, "transactional"), *transactional)?;
                    payload.set_item(intern!(py, "message_lsn"), *message_lsn)?;
                    payload.set_item(intern!(py, "prefix"), prefix.as_str())?;
                    payload.set_item(intern!(py, "content"), PyBytes::new(py, content.as_ref()))?;
                    ("message", None)
                }
                ReplicationRecord::Commit {
                    dedup,
                    xid,
                    flags,
                    commit_lsn,
                    commit_end_lsn,
                    commit_time_pg_us,
                    origin_name,
                    origin_lsn,
                } => {
                    payload.set_item(intern!(py, "dedup"), dedup_key_to_python(py, dedup)?)?;
                    payload.set_item(intern!(py, "xid"), *xid)?;
                    payload.set_item(intern!(py, "flags"), *flags)?;
                    payload.set_item(intern!(py, "commit_lsn"), *commit_lsn)?;
                    payload.set_item(intern!(py, "commit_end_lsn"), *commit_end_lsn)?;
                    payload.set_item(intern!(py, "commit_time_pg_us"), *commit_time_pg_us)?;
                    payload.set_item(intern!(py, "origin_name"), origin_name.as_deref())?;
                    payload.set_item(intern!(py, "origin_lsn"), *origin_lsn)?;
                    ("commit", Some(*commit_end_lsn))
                }
                ReplicationRecord::StreamStart { xid, first_segment } => {
                    payload.set_item(intern!(py, "xid"), *xid)?;
                    payload.set_item(intern!(py, "first_segment"), *first_segment)?;
                    ("stream_start", None)
                }
                ReplicationRecord::StreamStop { xid } => {
                    payload.set_item(intern!(py, "xid"), *xid)?;
                    ("stream_stop", None)
                }
                ReplicationRecord::StreamCommit {
                    dedup,
                    xid,
                    flags,
                    commit_lsn,
                    commit_end_lsn,
                    commit_time_pg_us,
                    origin_name,
                    origin_lsn,
                } => {
                    payload.set_item(intern!(py, "dedup"), dedup_key_to_python(py, dedup)?)?;
                    payload.set_item(intern!(py, "xid"), *xid)?;
                    payload.set_item(intern!(py, "flags"), *flags)?;
                    payload.set_item(intern!(py, "commit_lsn"), *commit_lsn)?;
                    payload.set_item(intern!(py, "commit_end_lsn"), *commit_end_lsn)?;
                    payload.set_item(intern!(py, "commit_time_pg_us"), *commit_time_pg_us)?;
                    payload.set_item(intern!(py, "origin_name"), origin_name.as_deref())?;
                    payload.set_item(intern!(py, "origin_lsn"), *origin_lsn)?;
                    ("stream_commit", Some(*commit_end_lsn))
                }
                ReplicationRecord::StreamAbort { xid, subxact_xid } => {
                    payload.set_item(intern!(py, "xid"), *xid)?;
                    payload.set_item(intern!(py, "subxact_xid"), *subxact_xid)?;
                    ("stream_abort", None)
                }
            };
            Ok(py_types
                .replication_record
                .bind(py)
                .call1((kind, payload, commit_end_lsn, *generation))?
                .unbind())
        }
    }
}

fn extract_strict_lsn(obj: &Bound<'_, PyAny>, field_name: &str) -> PyResult<u64> {
    if obj.is_instance_of::<PyBool>() {
        return Err(PyTypeError::new_err(format!(
            "expected int {field_name}, not bool"
        )));
    }
    let val = obj
        .extract::<i128>()
        .map_err(|_| PyTypeError::new_err(format!("expected int {field_name}")))?;
    u64::try_from(val).map_err(|_| {
        PyValueError::new_err(format!(
            "{field_name} must be in 0..={}, got {val}",
            u64::MAX
        ))
    })
}

pub(crate) fn extract_proto_version(obj: &Bound<'_, PyAny>) -> PyResult<u8> {
    if obj.is_instance_of::<PyBool>() {
        return Err(PyTypeError::new_err("expected int proto_version, not bool"));
    }
    let val = obj
        .extract::<i128>()
        .map_err(|_| PyTypeError::new_err("expected int proto_version"))?;
    match val {
        1 => Ok(1),
        2 => Ok(2),
        _ => Err(PyValueError::new_err(format!(
            "proto_version must be 1 or 2, got {val}"
        ))),
    }
}

pub(super) struct ReplicationNextState {
    next_id: u64,
    claimed: Option<(u64, TaskHandle)>,
    pub(super) in_flight: HashSet<u64>,
}

pub(super) struct ReplicationNextControl {
    pub(super) state: Mutex<ReplicationNextState>,
    retire_done: Notify,
}

impl ReplicationNextControl {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(ReplicationNextState {
                next_id: 0,
                claimed: None,
                in_flight: HashSet::new(),
            }),
            retire_done: Notify::new(),
        })
    }

    pub(super) fn try_claim(
        self: &Arc<Self>,
        py: Python<'_>,
    ) -> PyResult<(u64, ReplicationInFlightGuard)> {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((_, ref handle)) = st.claimed {
            if !handle.is_done() {
                return Err(postgres_error_to_py(
                    py,
                    PostgresError::Interface(
                        "concurrent AsyncPostgresReplication.next() calls are not permitted"
                            .to_string(),
                    ),
                ));
            }
            st.claimed = None;
        }
        st.next_id = st.next_id.wrapping_add(1);
        let id = st.next_id;
        st.in_flight.insert(id);
        Ok((
            id,
            ReplicationInFlightGuard {
                ctl: Arc::clone(self),
                id,
            },
        ))
    }

    pub(super) fn attach_future(&self, id: u64, handle: TaskHandle) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.in_flight.contains(&id) {
            st.claimed = Some((id, handle));
        }
    }

    async fn wait_prior_retired(&self, my_id: u64) {
        loop {
            let notified = self.retire_done.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if !st.in_flight.iter().any(|&other| other != my_id) {
                    return;
                }
            }
            notified.await;
        }
    }
}

pub(super) struct ReplicationInFlightGuard {
    ctl: Arc<ReplicationNextControl>,
    id: u64,
}

impl Drop for ReplicationInFlightGuard {
    fn drop(&mut self) {
        {
            let mut st = self.ctl.state.lock().unwrap_or_else(|e| e.into_inner());
            st.in_flight.remove(&self.id);
            if st
                .claimed
                .as_ref()
                .is_some_and(|(claimed_id, _)| *claimed_id == self.id)
            {
                st.claimed = None;
            }
        }
        self.ctl.retire_done.notify_waiters();
    }
}

struct PendingReplicationOutcome {
    delivery: Option<ReplicationEventDelivery>,
    _guard: ReplicationInFlightGuard,
}

struct PendingReplicationError {
    err: PostgresError,
    _guard: ReplicationInFlightGuard,
}

/// Dedicated non-pooled asynchronous PostgreSQL logical replication stream
/// (`vertebra.db.adapters.postgres._native.AsyncPostgresReplication`).
#[pyclass(
    name = "AsyncPostgresReplication",
    module = "vertebra.db.adapters.postgres._native",
    frozen,
    immutable_type
)]
pub struct AsyncPostgresReplication {
    supervisor: Arc<ReplicationSupervisor>,
    next_ctl: Arc<ReplicationNextControl>,
    published_generation: Arc<AtomicU64>,
}

impl AsyncPostgresReplication {
    /// Wrap an open [`ReplicationSupervisor`] in the frozen Python stream handle.
    pub(crate) fn from_supervisor(supervisor: ReplicationSupervisor) -> Self {
        Self {
            supervisor: Arc::new(supervisor),
            next_ctl: ReplicationNextControl::new(),
            published_generation: Arc::new(AtomicU64::new(0)),
        }
    }

    fn spawn_next_inner<'py>(
        &self,
        py: Python<'py>,
        stop_on_none: bool,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let _ = crate::cursor::ensure_running_loop(py)?;
        let (call_id, guard) = self.next_ctl.try_claim(py)?;
        let ctl_worker = Arc::clone(&self.next_ctl);
        let supervisor = Arc::clone(&self.supervisor);
        let published_gen = Arc::clone(&self.published_generation);

        let awaitable = spawn_rust_db_task_with_attr_and_future(
            py,
            async move {
                ctl_worker.wait_prior_retired(call_id).await;
                match supervisor.next_event().await {
                    Ok(opt_delivery) => Ok(PendingReplicationOutcome {
                        delivery: opt_delivery,
                        _guard: guard,
                    }),
                    Err(err) => Err(PendingReplicationError { err, _guard: guard }),
                }
            },
            move |py, handle, mut outcome| {
                let Some(delivery) = outcome.delivery.take() else {
                    drop(outcome);
                    return if stop_on_none {
                        Err(PyStopAsyncIteration::new_err(()))
                    } else {
                        Ok(py.None())
                    };
                };
                if handle.is_cancelled() {
                    drop(delivery);
                    drop(outcome);
                    return Err(pyo3::exceptions::asyncio::CancelledError::new_err(
                        "AsyncPostgresReplication.next() was cancelled",
                    ));
                }
                let py_record = replication_stream_event_to_python(py, delivery.event())?;
                if handle.is_cancelled() {
                    drop(delivery);
                    drop(outcome);
                    return Err(pyo3::exceptions::asyncio::CancelledError::new_err(
                        "AsyncPostgresReplication.next() was cancelled",
                    ));
                }
                let event = match delivery.publish() {
                    Ok(ev) => ev,
                    Err(err) => {
                        drop(outcome);
                        return Err(postgres_error_to_py(py, err));
                    }
                };
                let generation = match event {
                    ReplicationStreamEvent::Control { generation, .. }
                    | ReplicationStreamEvent::Record { generation, .. } => generation,
                };
                published_gen.store(generation, Ordering::Release);
                drop(outcome);
                Ok(py_record)
            },
            |py, pending_err| postgres_error_to_py(py, pending_err.err),
            POSTGRES_COMPLETION_DRAINER_ATTR,
        )?;
        self.next_ctl
            .attach_future(call_id, awaitable.task_handle());
        Bound::new(py, awaitable)
    }

    fn spawn_aclose_inner<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, TaskAwaitable>> {
        let supervisor = Arc::clone(&self.supervisor);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move { supervisor.shutdown().await },
            |py, ()| Ok(py.None()),
            postgres_error_to_py,
            || {},
            POSTGRES_COMPLETION_DRAINER_ATTR,
        )
    }
}

#[pymethods]
impl AsyncPostgresReplication {
    /// Return a read-only snapshot indicating whether the supervisor is permanently closed (`False` during reconnect backoff).
    #[getter]
    pub fn closed(&self) -> bool {
        self.supervisor.is_closed()
    }

    /// Await the next `PostgresReplicationRecord` (`control`, `begin`, `insert`, `update`, `delete`, `truncate`, `message`, `commit`) or `None` once closed.
    pub fn next<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_next_inner(py, false)
    }

    /// Return the replication stream itself as an asynchronous iterator.
    pub fn __aiter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    /// Await the next `PostgresReplicationRecord` or raise `StopAsyncIteration` once closed.
    pub fn __anext__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_next_inner(py, true)
    }

    /// Acknowledge a published commit boundary `commit_end_lsn` on the active published generation.
    pub fn acknowledge(&self, py: Python<'_>, commit_end_lsn: &Bound<'_, PyAny>) -> PyResult<u64> {
        let lsn = extract_strict_lsn(commit_end_lsn, "commit_end_lsn")?;
        let generation = self.published_generation.load(Ordering::Acquire);
        self.supervisor
            .acknowledge(generation, lsn)
            .map_err(|e| postgres_error_to_py(py, e))
    }

    /// Idempotently shut down the replication supervisor and terminate the active WAL stream cleanly.
    pub fn aclose<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_aclose_inner(py)
    }

    /// Enter an `async with` block resolving to this `AsyncPostgresReplication`.
    pub fn __aenter__<'py>(slf: PyRef<'py, Self>) -> PyResult<Bound<'py, TaskAwaitable>> {
        let py = slf.py();
        let py_self: Py<Self> = slf.into_pyobject(py)?.unbind();
        let awaitable = spawn_rust_db_task_with_attr(
            py,
            async { Ok::<(), PostgresError>(()) },
            move |_py, ()| Ok(py_self.into_any()),
            postgres_error_to_py,
            POSTGRES_COMPLETION_DRAINER_ATTR,
        )?;
        Bound::new(py, awaitable)
    }

    /// Idempotently close the replication stream on `async with` exit without suppressing exceptions.
    #[pyo3(signature = (exc_type = None, exc_val = None, exc_tb = None))]
    pub fn __aexit__<'py>(
        &self,
        py: Python<'py>,
        exc_type: Option<&Bound<'py, PyAny>>,
        exc_val: Option<&Bound<'py, PyAny>>,
        exc_tb: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let _ = (exc_type, exc_val, exc_tb);
        self.spawn_aclose_inner(py)
    }

    /// Create a logical PostgreSQL replication slot over a standalone connection or persistent client.
    #[staticmethod]
    #[pyo3(signature = (config, slot, *, plugin = "pgoutput", temporary = false, if_not_exists = false))]
    pub fn create_replication_slot<'py>(
        py: Python<'py>,
        config: &Bound<'py, PyAny>,
        slot: String,
        plugin: &str,
        temporary: bool,
        if_not_exists: bool,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let pg_config = extract_replication_ddl_config(py, config, "create_replication_slot")?;
        validate_replication_identifier(&slot, "slot").map_err(|e| postgres_error_to_py(py, e))?;
        validate_replication_identifier(plugin, "plugin")
            .map_err(|e| postgres_error_to_py(py, e))?;
        let plugin = plugin.to_owned();
        if temporary {
            if let Ok(client) = config.cast::<AsyncPostgresClient>() {
                let session = Arc::clone(&client.borrow().session);
                let awaitable = spawn_rust_db_task_with_attr(
                    py,
                    async move {
                        PostgresReplicationConnection::create_replication_slot_on_session(
                            &session,
                            &slot,
                            &plugin,
                            true,
                            if_not_exists,
                        )
                        .await
                    },
                    |py, ()| Ok(py.None()),
                    postgres_error_to_py,
                    POSTGRES_COMPLETION_DRAINER_ATTR,
                )?;
                return Bound::new(py, awaitable);
            }
            return Err(postgres_error_to_py(
                py,
                PostgresError::Interface(
                    "temporary PostgreSQL replication slots require a persistent AsyncPostgresClient session because PostgreSQL drops them immediately on disconnect"
                        .to_owned(),
                ),
            ));
        }
        let awaitable = spawn_rust_db_task_with_attr(
            py,
            async move {
                PostgresReplicationConnection::create_replication_slot(
                    &pg_config,
                    &slot,
                    &plugin,
                    false,
                    if_not_exists,
                )
                .await
            },
            |py, ()| Ok(py.None()),
            postgres_error_to_py,
            POSTGRES_COMPLETION_DRAINER_ATTR,
        )?;
        Bound::new(py, awaitable)
    }

    /// Drop a PostgreSQL replication slot over a standalone direct/session connection.
    #[staticmethod]
    #[pyo3(signature = (config, slot, *, if_exists = false, wait = false))]
    pub fn drop_replication_slot<'py>(
        py: Python<'py>,
        config: &Bound<'py, PyAny>,
        slot: String,
        if_exists: bool,
        wait: bool,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let pg_config = extract_replication_ddl_config(py, config, "drop_replication_slot")?;
        validate_replication_identifier(&slot, "slot").map_err(|e| postgres_error_to_py(py, e))?;
        let awaitable = spawn_rust_db_task_with_attr(
            py,
            async move {
                PostgresReplicationConnection::drop_replication_slot(
                    &pg_config, &slot, if_exists, wait,
                )
                .await
            },
            |py, ()| Ok(py.None()),
            postgres_error_to_py,
            POSTGRES_COMPLETION_DRAINER_ATTR,
        )?;
        Bound::new(py, awaitable)
    }

    /// Create a PostgreSQL publication for explicit tables or ALL TABLES over a standalone connection.
    #[staticmethod]
    #[pyo3(signature = (config, publication, *, tables = None, all_tables = false, if_not_exists = false))]
    pub fn create_publication<'py>(
        py: Python<'py>,
        config: &Bound<'py, PyAny>,
        publication: String,
        tables: Option<&Bound<'py, PyAny>>,
        all_tables: bool,
        if_not_exists: bool,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let pg_config = extract_replication_ddl_config(py, config, "create_publication")?;
        let parsed_tables = extract_optional_tables(tables)?;
        let table_refs: Option<Vec<&str>> = parsed_tables
            .as_ref()
            .map(|items| items.iter().map(String::as_str).collect());
        build_create_publication_sql(&publication, table_refs.as_deref(), all_tables)
            .map_err(|e| postgres_error_to_py(py, e))?;
        let awaitable = spawn_rust_db_task_with_attr(
            py,
            async move {
                let refs: Option<Vec<&str>> = parsed_tables
                    .as_ref()
                    .map(|items| items.iter().map(String::as_str).collect());
                PostgresReplicationConnection::create_publication(
                    &pg_config,
                    &publication,
                    refs.as_deref(),
                    all_tables,
                    if_not_exists,
                )
                .await
            },
            |py, ()| Ok(py.None()),
            postgres_error_to_py,
            POSTGRES_COMPLETION_DRAINER_ATTR,
        )?;
        Bound::new(py, awaitable)
    }

    /// Drop a PostgreSQL publication over a standalone direct/session connection.
    #[staticmethod]
    #[pyo3(signature = (config, publication, *, if_exists = false, cascade = false))]
    pub fn drop_publication<'py>(
        py: Python<'py>,
        config: &Bound<'py, PyAny>,
        publication: String,
        if_exists: bool,
        cascade: bool,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let pg_config = extract_replication_ddl_config(py, config, "drop_publication")?;
        build_drop_publication_sql(&publication, if_exists, cascade)
            .map_err(|e| postgres_error_to_py(py, e))?;
        let awaitable = spawn_rust_db_task_with_attr(
            py,
            async move {
                PostgresReplicationConnection::drop_publication(
                    &pg_config,
                    &publication,
                    if_exists,
                    cascade,
                )
                .await
            },
            |py, ()| Ok(py.None()),
            postgres_error_to_py,
            POSTGRES_COMPLETION_DRAINER_ATTR,
        )?;
        Bound::new(py, awaitable)
    }

    fn __repr__(&self) -> String {
        let resume = self.supervisor.resume();
        format!(
            "AsyncPostgresReplication(generation={}, acknowledged_lsn={}, closed={})",
            resume.generation,
            resume.acknowledged_lsn,
            self.supervisor.is_closed(),
        )
    }
}

pub(crate) fn register_pymodule(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<AsyncPostgresReplication>()
}

struct PendingOpenReplicationGuard {
    supervisor: Option<ReplicationSupervisor>,
}

impl PendingOpenReplicationGuard {
    fn new(supervisor: ReplicationSupervisor) -> Self {
        Self {
            supervisor: Some(supervisor),
        }
    }

    fn take_into_py_replication(&mut self) -> AsyncPostgresReplication {
        let supervisor = self
            .supervisor
            .take()
            .expect("PendingOpenReplicationGuard consumed exactly once");
        AsyncPostgresReplication::from_supervisor(supervisor)
    }
}

impl Drop for PendingOpenReplicationGuard {
    fn drop(&mut self) {
        if let Some(supervisor) = self.supervisor.take() {
            supervisor.cancel();
        }
    }
}

pub(crate) fn extract_opt_lsn(obj: &Bound<'_, PyAny>) -> PyResult<Option<u64>> {
    if obj.is_none() {
        return Ok(None);
    }
    extract_strict_lsn(obj, "start_lsn").map(Some)
}

pub(crate) fn extract_replication_queue_capacity(obj: &Bound<'_, PyAny>) -> PyResult<usize> {
    if obj.is_instance_of::<PyBool>() {
        return Err(PyTypeError::new_err(
            "expected int queue_capacity, not bool",
        ));
    }
    let val = obj
        .extract::<i128>()
        .map_err(|_| PyTypeError::new_err("expected int queue_capacity"))?;
    if !(1..=1024).contains(&val) {
        return Err(PyValueError::new_err(format!(
            "replication queue_capacity must be between 1 and 1024, got {val}"
        )));
    }
    Ok(val as usize)
}

fn validate_replication_client_and_identifiers(
    py: Python<'_>,
    session: &crate::session::SessionHandle,
    method: &str,
    slot: &str,
    publication: &str,
) -> PyResult<PostgresConfig> {
    if session.is_closed() {
        return Err(postgres_error_to_py(
            py,
            PostgresError::Interface(format!(
                "cannot call {method}() on a closed PostgreSQL client"
            )),
        ));
    }
    let config = session.config().clone();
    if matches!(
        config.pooler_mode,
        PoolerMode::Transaction | PoolerMode::Statement
    ) {
        return Err(postgres_error_to_py(
            py,
            PostgresError::UnsupportedFeature(format!(
                "PostgreSQL logical replication does not support pooler_mode `{}`",
                config.pooler_mode.as_str()
            )),
        ));
    }
    ensure_session_capable_pooler(&config).map_err(|e| postgres_error_to_py(py, e))?;
    validate_replication_identifier(slot, "slot").map_err(|e| postgres_error_to_py(py, e))?;
    validate_replication_identifier(publication, "publication")
        .map_err(|e| postgres_error_to_py(py, e))?;
    Ok(config)
}

fn validate_replication_pooler_mode(py: Python<'_>, config: &PostgresConfig) -> PyResult<()> {
    if matches!(
        config.pooler_mode,
        PoolerMode::Transaction | PoolerMode::Statement
    ) {
        return Err(postgres_error_to_py(
            py,
            PostgresError::UnsupportedFeature(format!(
                "PostgreSQL logical replication does not support pooler_mode `{}`",
                config.pooler_mode.as_str()
            )),
        ));
    }
    ensure_session_capable_pooler(config).map_err(|e| postgres_error_to_py(py, e))
}

fn apply_config_entry(
    raw: &mut RawPostgresOptions,
    key: &str,
    val: &Bound<'_, PyAny>,
) -> PyResult<()> {
    match key {
        "user" => raw.user = val.extract::<String>()?,
        "database" => raw.database = val.extract::<String>()?,
        "host" => raw.host = val.extract::<String>()?,
        "port" => raw.port = extract_strict_i64(val)?,
        "password" => raw.password = val.extract::<Option<String>>()?,
        "unix_socket" => raw.unix_socket = val.extract::<Option<String>>()?,
        "sslmode" => raw.sslmode = val.extract::<String>()?,
        "tls_profile" => raw.tls_profile = val.extract::<String>()?,
        "ca_pem" => raw.ca_pem = val.extract::<Option<Vec<u8>>>()?,
        "client_cert_pem" => raw.client_cert_pem = val.extract::<Option<Vec<u8>>>()?,
        "client_key_pem" => raw.client_key_pem = val.extract::<Option<Vec<u8>>>()?,
        "server_name" => raw.server_name = val.extract::<Option<String>>()?,
        "channel_binding" => raw.channel_binding = val.extract::<String>()?,
        "connect_timeout" => raw.connect_timeout = extract_strict_f64(val)?,
        "application_name" => raw.application_name = val.extract::<String>()?,
        "session_gucs" => raw.session_gucs = extract_session_gucs(val)?.unwrap_or_default(),
        "keepalives" => raw.keepalives = val.extract::<bool>()?,
        "keepalives_idle" => raw.keepalives_idle = extract_strict_opt_i64(val)?,
        "keepalives_interval" => raw.keepalives_interval = extract_strict_opt_i64(val)?,
        "keepalives_count" => raw.keepalives_count = extract_strict_opt_i64(val)?,
        "cloud_sql_instance" => raw.cloud_sql_instance = val.extract::<Option<String>>()?,
        "cloud_sql_ip_type" => raw.cloud_sql_ip_type = val.extract::<String>()?,
        "alloydb_instance_uri" => raw.alloydb_instance_uri = val.extract::<Option<String>>()?,
        "alloydb_ip_type" => raw.alloydb_ip_type = val.extract::<String>()?,
        "enable_iam_auth" => raw.enable_iam_auth = val.extract::<bool>()?,
        "cloud_auth_options" => {
            raw.cloud_auth_options = extract_cloud_auth_options(val)?.unwrap_or_default();
        }
        "iam_auth_options" => {
            raw.iam_auth_options = extract_iam_auth_options(val)?.unwrap_or_default();
        }
        "pooler_mode" => raw.pooler_mode = val.extract::<String>()?,
        "protocol_level_pooler_cache" => {
            raw.protocol_level_pooler_cache = val.extract::<bool>()?;
        }
        "statement_cache_size" => raw.statement_cache_size = extract_strict_i64(val)?,
        "cockroach_cluster" => raw.cockroach_cluster = val.extract::<Option<String>>()?,
        other => {
            return Err(PyValueError::new_err(format!(
                "unknown PostgreSQL replication config key {other:?}"
            )));
        }
    }
    Ok(())
}

fn extract_replication_ddl_config(
    py: Python<'_>,
    config: &Bound<'_, PyAny>,
    method: &str,
) -> PyResult<PostgresConfig> {
    if let Ok(client) = config.cast::<AsyncPostgresClient>() {
        let client_ref = client.borrow();
        if client_ref.session.is_closed() {
            return Err(postgres_error_to_py(
                py,
                PostgresError::Interface(format!(
                    "cannot call {method}() on a closed PostgreSQL client"
                )),
            ));
        }
        let cfg = client_ref.session.config().clone();
        validate_replication_pooler_mode(py, &cfg)?;
        return Ok(cfg);
    }

    let mut raw = RawPostgresOptions::default();
    if let Ok(dict) = config.cast::<PyDict>() {
        for (k, v) in dict.iter() {
            let key = k
                .extract::<String>()
                .map_err(|_| PyTypeError::new_err("PostgreSQL config mapping keys must be str"))?;
            apply_config_entry(&mut raw, &key, &v)?;
        }
    } else {
        let mapping_abc = crate::bind_plan::abc_mapping_type(py)?;
        if !config.is_instance(&mapping_abc)? {
            return Err(PyTypeError::new_err(
                "expected AsyncPostgresClient or config mapping",
            ));
        }
        let items = config.call_method0("items")?;
        for pair in items.try_iter()? {
            let pair = pair?;
            let (k, v): (Bound<'_, PyAny>, Bound<'_, PyAny>) = pair.extract()?;
            let key = k
                .extract::<String>()
                .map_err(|_| PyTypeError::new_err("PostgreSQL config mapping keys must be str"))?;
            apply_config_entry(&mut raw, &key, &v)?;
        }
    }

    let cfg = PostgresConfig::validate(raw).map_err(|e| postgres_error_to_py(py, e))?;
    validate_replication_pooler_mode(py, &cfg)?;
    Ok(cfg)
}

fn extract_optional_tables(obj: Option<&Bound<'_, PyAny>>) -> PyResult<Option<Vec<String>>> {
    let Some(tables_obj) = obj else {
        return Ok(None);
    };
    if tables_obj.is_none() {
        return Ok(None);
    }
    if tables_obj.is_instance_of::<PyString>() || tables_obj.is_instance_of::<PyBytes>() {
        return Err(PyTypeError::new_err(
            "tables must be a sequence of str, not str or bytes",
        ));
    }
    let iter = tables_obj
        .try_iter()
        .map_err(|_| PyTypeError::new_err("tables must be a sequence of str"))?;
    let mut out = Vec::new();
    for item in iter {
        let item = item?;
        let s = item
            .extract::<String>()
            .map_err(|_| PyTypeError::new_err("each table entry must be a str"))?;
        out.push(s);
    }
    Ok(Some(out))
}

pub(crate) fn spawn_replication_identity<'py>(
    py: Python<'py>,
    session: &Arc<crate::session::SessionHandle>,
    slot: String,
    publication: String,
) -> PyResult<Bound<'py, TaskAwaitable>> {
    let config = validate_replication_client_and_identifiers(
        py,
        session,
        "replication_identity",
        &slot,
        &publication,
    )?;
    let awaitable = spawn_rust_db_task_with_attr(
        py,
        async move { PostgresReplicationConnection::probe_identity(&config, &slot, &publication).await },
        |py, identity| verified_identity_to_python(py, &identity),
        postgres_error_to_py,
        POSTGRES_COMPLETION_DRAINER_ATTR,
    )?;
    Bound::new(py, awaitable)
}

pub(crate) fn spawn_open_replication<'py>(
    py: Python<'py>,
    session: &Arc<crate::session::SessionHandle>,
    slot: String,
    publication: String,
    start_lsn: Option<u64>,
    queue_capacity: usize,
    reconnect: bool,
    proto_version: u8,
    streaming: bool,
) -> PyResult<Bound<'py, TaskAwaitable>> {
    let options = ReplicationProtocolOptions {
        proto_version,
        streaming,
    }
    .validate()
    .map_err(|e| postgres_error_to_py(py, e))?;
    let config = validate_replication_client_and_identifiers(
        py,
        session,
        "open_replication",
        &slot,
        &publication,
    )?;
    let awaitable = spawn_rust_db_task_with_attr(
        py,
        async move {
            let supervisor = ReplicationSupervisor::open_with_options(
                config,
                slot,
                publication,
                start_lsn,
                queue_capacity,
                reconnect,
                options,
            )
            .await?;
            Ok::<PendingOpenReplicationGuard, PostgresError>(PendingOpenReplicationGuard::new(
                supervisor,
            ))
        },
        |py, mut open_guard| {
            let py_repl = open_guard.take_into_py_replication();
            Ok(Py::new(py, py_repl)?.into_any())
        },
        postgres_error_to_py,
        POSTGRES_COMPLETION_DRAINER_ATTR,
    )?;
    Bound::new(py, awaitable)
}

pub(super) fn resolve_replication_py_types(py: Python<'_>) -> PyResult<&CachedReplicationPyTypes> {
    REPLICATION_PY_TYPES.get_or_try_init(py, || {
        let types_mod = py.import("vertebra.db.adapters.postgres.types")?;
        Ok(CachedReplicationPyTypes {
            pg_unchanged_toast: types_mod.getattr("PG_UNCHANGED_TOAST")?.unbind(),
            replication_identity: types_mod.getattr("PostgresReplicationIdentity")?.unbind(),
            replication_record: types_mod.getattr("PostgresReplicationRecord")?.unbind(),
        })
    })
}
