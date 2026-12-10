//! Python binding that inserts a ticket grant into the ingress grant store.

use std::sync::OnceLock;

use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use vertebra_core::bridge::BatchBridge;
use vertebra_core::realtime::{
    GRANT_DIGEST_BYTES, GrantPut, GrantRecord, REALTIME_GRANTS_ENV, SharedGrantTable,
};
use vertebra_core::util::unix_now_ms;

/// Shared grant region named by [`REALTIME_GRANTS_ENV`], opened on first use.
///
/// `None` records an absent variable or a region that failed to open, so later calls skip the
/// attach attempt.
static SHARED_GRANTS: OnceLock<Option<SharedGrantTable>> = OnceLock::new();

fn shared_grants() -> Option<&'static SharedGrantTable> {
    SHARED_GRANTS
        .get_or_init(|| {
            let env_value = std::env::var(REALTIME_GRANTS_ENV).ok()?;
            SharedGrantTable::open(&env_value).ok()
        })
        .as_ref()
}

/// Insert a ticket grant into the ingress grant store of the active topology.
///
/// An embedded worker hands the grant to the `BatchBridge` grant sink. A shared-memory worker
/// writes it to the region named by `VERTEBRA_REALTIME_GRANTS`. Returns `True` when the grant is
/// stored and `False` when the store is full or already holds the digest.
///
/// The embedded bridge path takes a short lock and keeps the GIL; the shared-memory path releases
/// the GIL via `py.detach` so backing off on a busy cache slot never stalls other Python threads.
///
/// # Errors
///
/// Raises `ValueError` for a digest that is not 32 bytes, a field above its limit, or a session
/// above its limit, and `RuntimeError` when no ingress grant store is reachable.
#[pyfunction]
#[pyo3(signature = (digest, mount, audience, origin, topic, session, expires_at_ms, session_expires_at_ms))]
pub fn realtime_grant_put(
    py: Python<'_>,
    digest: &[u8],
    mount: &str,
    audience: &str,
    origin: &str,
    topic: &str,
    session: &Bound<'_, PyAny>,
    expires_at_ms: u64,
    session_expires_at_ms: u64,
) -> PyResult<bool> {
    let digest: [u8; GRANT_DIGEST_BYTES] = digest.try_into().map_err(|_| {
        PyValueError::new_err(format!(
            "grant digest length {} is not {GRANT_DIGEST_BYTES} bytes",
            digest.len()
        ))
    })?;
    let record = crate::transport::with_buffer_slice(py, session, |slice| {
        Ok(GrantRecord {
            digest,
            mount: mount.to_owned(),
            audience: audience.to_owned(),
            origin: origin.to_owned(),
            topic: topic.to_owned(),
            session: slice.to_vec(),
            expires_at_ms,
            session_expires_at_ms,
        })
    })?;
    record
        .validate()
        .map_err(|err| PyValueError::new_err(err.to_string()))?;

    let is_shm = std::env::var("VERTEBRA_TRANSPORT_MODE").as_deref() == Ok("shm");
    let record = match BatchBridge::get().filter(|_| !is_shm) {
        Some(bridge) => match bridge.put_realtime_grant(record) {
            Ok(outcome) => return Ok(outcome == GrantPut::Stored),
            Err(record) => *record,
        },
        None => record,
    };
    let table = shared_grants()
        .ok_or_else(|| PyRuntimeError::new_err("no Vertebra ingress grant store is reachable"))?;
    Ok(py.detach(|| table.put(&record, unix_now_ms())) == GrantPut::Stored)
}

/// Add the realtime functions to the `_vertebra` module.
pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(realtime_grant_put, m)?)
}
