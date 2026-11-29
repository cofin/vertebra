//! Python binding that tells the ingress a discovery document changed.

use bytes::Bytes;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use vertebra_core::bridge::{
    BatchBridge, DiscoveryUpdate, SHM_DISCOVERY_MAX_PATH_BYTES, encode_shm_discovery_frame,
};
use vertebra_core::broker::CHAN_MAX_PAYLOAD_BYTES;

/// Publish a discovery document to the ingress of the active topology.
///
/// An embedded worker hands the document to the `BatchBridge` discovery sink. A shared-memory
/// worker writes a withdraw frame holding `path` and `etag` to the lease-table channel. Returns
/// `True` when the ingress holds the document after the call, and `False` in a shared-memory
/// worker and when no server is running.
///
/// Every step is a bounded copy or a lock-free slot claim, so the call keeps the GIL.
#[pyfunction]
#[pyo3(signature = (path, body, content_type, etag, headers=None, preflight_headers=None))]
pub fn discovery_publish(
    py: Python<'_>,
    path: &str,
    body: &Bound<'_, PyAny>,
    content_type: &str,
    etag: &str,
    headers: Option<Vec<(String, String)>>,
    preflight_headers: Option<Vec<(String, String)>>,
) -> PyResult<bool> {
    if !path.starts_with('/') {
        return Err(PyValueError::new_err("discovery path must start with '/'"));
    }
    if path.len() > SHM_DISCOVERY_MAX_PATH_BYTES {
        return Err(PyValueError::new_err(format!(
            "discovery path length {} exceeds {SHM_DISCOVERY_MAX_PATH_BYTES} byte limit",
            path.len()
        )));
    }
    let frame = encode_shm_discovery_frame(path, etag).map_err(|len| {
        PyValueError::new_err(format!(
            "discovery frame length {len} exceeds {CHAN_MAX_PAYLOAD_BYTES} byte limit"
        ))
    })?;

    if std::env::var("VERTEBRA_TRANSPORT_MODE").as_deref() == Ok("shm") {
        #[cfg(unix)]
        if let Some(table) = crate::broker::resolve_env_lease_table()? {
            table.publish_channel(
                vertebra_core::bridge::SHM_DISCOVERY_CHANNEL,
                &frame,
                vertebra_core::broker::monotonic_now_ns(),
                None,
            );
        }
        #[cfg(not(unix))]
        let _ = frame;
        return Ok(false);
    }

    let Some(bridge) = BatchBridge::get() else {
        return Ok(false);
    };
    crate::transport::with_buffer_slice(py, body, |slice| {
        Ok(bridge.publish_discovery(DiscoveryUpdate {
            path: path.to_owned(),
            body: Bytes::copy_from_slice(slice),
            content_type: content_type.to_owned(),
            etag: etag.to_owned(),
            headers: headers.unwrap_or_default(),
            preflight_headers: preflight_headers.unwrap_or_default(),
        }))
    })
}
