//! Python bindings that publish or withdraw discovery documents on the active ingress.

use bytes::Bytes;
#[cfg(any(unix, windows))]
use pyo3::exceptions::PyOSError;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use vertebra_core::bridge::{
    BatchBridge, DiscoveryUpdate, SHM_DISCOVERY_MAX_PATH_BYTES, encode_shm_discovery_withdraw,
};
#[cfg(any(unix, windows))]
use vertebra_core::bridge::{
    SHM_DISCOVERY_CHANNEL, encode_shm_discovery_publish, encode_shm_discovery_publish_overflow,
    encode_shm_discovery_publish_payload,
};
use vertebra_core::broker::CHAN_MAX_PAYLOAD_BYTES;
#[cfg(any(unix, windows))]
use vertebra_core::broker::{ShmLeaseTable, monotonic_now_ns};
#[cfg(any(unix, windows))]
use vertebra_core::shm::{ShmRegion, shm_unlink_named};
use vertebra_core::util::sha256_hex;

fn validate_discovery_path(path: &str) -> PyResult<()> {
    if !path.starts_with('/') {
        return Err(PyValueError::new_err("discovery path must start with '/'"));
    }
    if path.len() > SHM_DISCOVERY_MAX_PATH_BYTES {
        return Err(PyValueError::new_err(format!(
            "discovery path length {} exceeds {SHM_DISCOVERY_MAX_PATH_BYTES} byte limit",
            path.len()
        )));
    }
    Ok(())
}

fn build_discovery_update(
    path: &str,
    body: Bytes,
    content_type: &str,
    etag: &str,
    headers: Option<Vec<(String, String)>>,
    preflight_headers: Option<Vec<(String, String)>>,
) -> DiscoveryUpdate {
    let resolved_etag = if etag.is_empty() {
        format!("\"{}\"", sha256_hex(&body))
    } else {
        etag.to_owned()
    };
    DiscoveryUpdate {
        path: path.to_owned(),
        body,
        content_type: content_type.to_owned(),
        etag: resolved_etag,
        headers: headers.unwrap_or_default(),
        preflight_headers: preflight_headers.unwrap_or_default(),
    }
}

#[cfg(any(unix, windows))]
fn publish_discovery_shm_with(
    update: &DiscoveryUpdate,
    publish_frame: impl FnOnce(&[u8]) -> bool,
) -> PyResult<bool> {
    if let Ok(frame) = encode_shm_discovery_publish(update) {
        return Ok(publish_frame(&frame));
    }

    let payload = encode_shm_discovery_publish_payload(update).map_err(|len| {
        PyValueError::new_err(format!(
            "discovery publish payload length {len} exceeds wire limits"
        ))
    })?;
    let (name, mut region) =
        ShmRegion::create_overflow_region("ds", payload.len()).map_err(|err| {
            PyOSError::new_err(format!("discovery SHM overflow creation failed: {err}"))
        })?;
    // SAFETY: `region` was freshly created exclusively with at least `payload.len()` bytes.
    unsafe {
        region.as_mut_slice()[..payload.len()].copy_from_slice(&payload);
    }
    drop(region);
    let frame = match encode_shm_discovery_publish_overflow(&name, payload.len()) {
        Ok(frame) => frame,
        Err(len) => {
            let _ = shm_unlink_named(&name);
            return Err(PyValueError::new_err(format!(
                "discovery overflow frame length {len} exceeds {CHAN_MAX_PAYLOAD_BYTES} byte limit"
            )));
        }
    };
    let published = publish_frame(&frame);
    if !published {
        let _ = shm_unlink_named(&name);
    }
    Ok(published)
}

#[cfg(any(unix, windows))]
fn publish_discovery_shm(table: &ShmLeaseTable, update: &DiscoveryUpdate) -> PyResult<bool> {
    publish_discovery_shm_with(update, |frame| {
        table.publish_channel(SHM_DISCOVERY_CHANNEL, frame, monotonic_now_ns(), None)
    })
}

/// Publish a discovery document to the ingress of the active topology.
///
/// An embedded worker hands the document to the `BatchBridge` discovery sink. A shared-memory
/// worker publishes an inline `0x02` frame when it fits in `CHAN_MAX_PAYLOAD_BYTES`, or writes
/// the encoded payload into a `"ds"` SHM overflow region and publishes an `0x03` envelope on
/// `SHM_DISCOVERY_CHANNEL`. When `etag` is empty, a SHA-256 ETag is computed from `body`.
/// Returns `True` when the update was accepted by the active transport, and `False` when no
/// server transport is initialized or the SHM broker channel is full.
///
/// Every step is a bounded copy or a lock-free slot claim, so the call keeps the GIL.
#[pyfunction]
#[pyo3(signature = (path, body, content_type, etag="", headers=None, preflight_headers=None))]
pub fn discovery_publish(
    py: Python<'_>,
    path: &str,
    body: &Bound<'_, PyAny>,
    content_type: &str,
    etag: &str,
    headers: Option<Vec<(String, String)>>,
    preflight_headers: Option<Vec<(String, String)>>,
) -> PyResult<bool> {
    validate_discovery_path(path)?;
    let body_bytes =
        crate::transport::with_buffer_slice(py, body, |slice| Ok(Bytes::copy_from_slice(slice)))?;
    let update = build_discovery_update(
        path,
        body_bytes,
        content_type,
        etag,
        headers,
        preflight_headers,
    );

    if std::env::var("VERTEBRA_TRANSPORT_MODE").as_deref() == Ok("shm") {
        #[cfg(any(unix, windows))]
        if let Some(table) = crate::broker::resolve_env_lease_table()? {
            return publish_discovery_shm(&table, &update);
        }
        #[cfg(not(any(unix, windows)))]
        let _ = update;
        return Ok(false);
    }

    let Some(bridge) = BatchBridge::get() else {
        return Ok(false);
    };
    Ok(bridge.publish_discovery(update))
}

/// Withdraw a discovery document from the ingress cache of the active topology.
///
/// An embedded worker forwards the withdrawal to `BatchBridge::withdraw_discovery`. A
/// shared-memory worker publishes an `0x01` withdraw frame on `SHM_DISCOVERY_CHANNEL`.
/// Returns `False` when no transport is initialized.
#[pyfunction]
#[pyo3(name = "discovery_withdraw", signature = (path, etag=""))]
pub fn discovery_withdraw(path: &str, etag: &str) -> PyResult<bool> {
    validate_discovery_path(path)?;
    let frame = encode_shm_discovery_withdraw(path, etag).map_err(|len| {
        PyValueError::new_err(format!(
            "discovery withdraw frame length {len} exceeds {CHAN_MAX_PAYLOAD_BYTES} byte limit"
        ))
    })?;

    if std::env::var("VERTEBRA_TRANSPORT_MODE").as_deref() == Ok("shm") {
        #[cfg(any(unix, windows))]
        if let Some(table) = crate::broker::resolve_env_lease_table()? {
            return Ok(table.publish_channel(
                SHM_DISCOVERY_CHANNEL,
                &frame,
                monotonic_now_ns(),
                None,
            ));
        }
        #[cfg(not(any(unix, windows)))]
        let _ = frame;
        return Ok(false);
    }

    let Some(bridge) = BatchBridge::get() else {
        return Ok(false);
    };
    Ok(bridge.withdraw_discovery(path.to_owned(), etag.to_owned()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use pyo3::types::PyBytes;
    #[cfg(any(unix, windows))]
    use vertebra_core::bridge::{
        ShmDiscoveryFrame, decode_shm_discovery_event, decode_shm_discovery_publish_payload,
    };

    #[test]
    fn build_update_computes_sha256_etag_when_empty() {
        let body = Bytes::from_static(b"{\"ok\":true}");
        let update = build_discovery_update(
            "/.well-known/mcp.json",
            body.clone(),
            "application/json",
            "",
            Some(vec![("Cache-Control".to_owned(), "no-store".to_owned())]),
            None,
        );
        assert_eq!(update.etag, format!("\"{}\"", sha256_hex(&body)));
        assert_eq!(update.headers.len(), 1);
        assert!(update.preflight_headers.is_empty());

        let explicit = build_discovery_update(
            "/.well-known/mcp.json",
            body,
            "application/json",
            "\"custom\"",
            None,
            None,
        );
        assert_eq!(explicit.etag, "\"custom\"");
    }

    #[test]
    fn validation_rejects_bad_paths_and_withdraw_overflow() {
        Python::attach(|py| {
            let empty_body = PyBytes::new(py, b"{}");
            for bad_path in ["", ".well-known/a.json", &format!("/{}", "a".repeat(180))] {
                let err = discovery_publish(
                    py,
                    bad_path,
                    empty_body.as_any(),
                    "application/json",
                    "",
                    None,
                    None,
                )
                .expect_err("invalid path must fail");
                assert!(err.is_instance_of::<PyValueError>(py));
                assert!(err.to_string().contains("discovery"), "{err}");

                let w_err =
                    discovery_withdraw(bad_path, "").expect_err("invalid withdraw path must fail");
                assert!(w_err.is_instance_of::<PyValueError>(py));
                assert!(w_err.to_string().contains("discovery"), "{w_err}");
            }

            let long_path = format!("/{}", "p".repeat(179));
            let long_etag = "e".repeat(80);
            let w_overflow = discovery_withdraw(&long_path, &long_etag)
                .expect_err("overflowing withdraw frame must fail");
            assert!(w_overflow.is_instance_of::<PyValueError>(py));
            assert!(w_overflow.to_string().contains("discovery"), "{w_overflow}");

            let accepted = discovery_publish(
                py,
                &long_path,
                empty_body.as_any(),
                "application/json",
                &long_etag,
                None,
                None,
            );
            assert!(accepted.is_ok(), "long etag should be accepted for publish");
        });
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn shm_publish_inline_overflow_unlink_and_withdraw_roundtrip() {
        let req_size = ShmLeaseTable::required_size_with_statements(4, 2, 16);
        let region = ShmRegion::create(req_size).unwrap();
        let table = ShmLeaseTable::init_in_region_with_statements(region, 4, 2, 16).unwrap();

        let inline_doc = build_discovery_update(
            "/.well-known/inline.json",
            Bytes::from_static(b"{\"v\":1}"),
            "application/json",
            "",
            Some(vec![("X-Test".to_owned(), "1".to_owned())]),
            Some(vec![(
                "Access-Control-Allow-Origin".to_owned(),
                "*".to_owned(),
            )]),
        );
        assert!(publish_discovery_shm(&table, &inline_doc).unwrap());

        let large_body = Bytes::from(vec![b'x'; 1024]);
        let overflow_doc = build_discovery_update(
            "/.well-known/large.json",
            large_body,
            "application/json",
            "",
            None,
            None,
        );
        assert!(publish_discovery_shm(&table, &overflow_doc).unwrap());

        let withdraw_frame =
            encode_shm_discovery_withdraw("/.well-known/inline.json", &inline_doc.etag).unwrap();
        assert!(table.publish_channel(
            SHM_DISCOVERY_CHANNEL,
            &withdraw_frame,
            monotonic_now_ns(),
            None,
        ));

        let frames = table.drain_channel(SHM_DISCOVERY_CHANNEL);
        assert_eq!(frames.len(), 3);

        assert_eq!(
            decode_shm_discovery_event(&frames[0].payload),
            Some(ShmDiscoveryFrame::Publish(inline_doc.clone()))
        );

        match decode_shm_discovery_event(&frames[1].payload) {
            Some(ShmDiscoveryFrame::PublishOverflow {
                shm_name,
                total_len,
            }) => {
                assert!(shm_name.contains("vtb-ds-"), "unexpected name: {shm_name}");
                let overflow_reg = ShmRegion::open_named(&shm_name, total_len).unwrap();
                // SAFETY: `overflow_reg` holds `total_len` bytes written before publication.
                let decoded = unsafe {
                    decode_shm_discovery_publish_payload(&overflow_reg.as_slice()[..total_len])
                };
                shm_unlink_named(&shm_name).unwrap();
                assert_eq!(decoded, Some(overflow_doc.clone()));
            }
            other => panic!("expected PublishOverflow, got {other:?}"),
        }

        assert_eq!(
            decode_shm_discovery_event(&frames[2].payload),
            Some(ShmDiscoveryFrame::Withdraw {
                path: "/.well-known/inline.json".to_owned(),
                etag: inline_doc.etag,
            })
        );

        let mut unlinked_overflow: Option<(String, usize)> = None;
        let failed_publish = publish_discovery_shm_with(&overflow_doc, |frame| {
            if let Some(ShmDiscoveryFrame::PublishOverflow {
                shm_name,
                total_len,
            }) = decode_shm_discovery_event(frame)
            {
                unlinked_overflow = Some((shm_name, total_len));
            }
            false
        })
        .unwrap();
        assert!(!failed_publish);
        let (unlinked_name, unlinked_len) =
            unlinked_overflow.expect("expected overflow envelope on failed publish");
        assert!(
            ShmRegion::open_named(&unlinked_name, unlinked_len).is_err(),
            "overflow region {unlinked_name} must be unlinked when broker publish fails"
        );
    }
}
