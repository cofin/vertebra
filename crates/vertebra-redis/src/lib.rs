//! `vertebra-redis` — Standalone PyO3 extension (`vertebra.db.adapters.redis._native`) backed by `vertebra-resp`.

pub mod pubsub;
#[cfg(feature = "pyo3")]
pub mod py_client;

pub use vertebra_resp::{
    TlsProfile, client, cluster, codec, config, error, sentinel, streams, tracking, transport,
};

#[cfg(feature = "pyo3")]
use pyo3::prelude::*;

#[cfg(feature = "pyo3")]
pub const FREE_THREADED: bool = cfg!(Py_GIL_DISABLED);

#[cfg(feature = "pyo3")]
fn with_str_or_bytes<R>(
    obj: &Bound<'_, PyAny>,
    name: &str,
    f: impl FnOnce(&[u8]) -> R,
) -> PyResult<R> {
    if let Ok(s) = obj.extract::<&str>() {
        Ok(f(s.as_bytes()))
    } else if let Ok(b) = obj.extract::<&[u8]>() {
        Ok(f(b))
    } else {
        Err(pyo3::exceptions::PyTypeError::new_err(format!(
            "{name} must be str or bytes"
        )))
    }
}

/// Compute CRC16-XMODEM for Redis Cluster keys from raw bytes.
#[must_use]
pub fn crc16_xmodem_bytes(data: &[u8]) -> u16 {
    vertebra_resp::crc16_xmodem(data)
}

/// Compute Redis Cluster hash slot (`0..16383`) supporting `{hash_tag}` extraction from raw bytes.
#[must_use]
pub fn redis_hash_slot_bytes(key: &[u8]) -> u16 {
    vertebra_resp::hash_slot(key)
}

/// Parse a Redis Cluster `MOVED` or `ASK` redirection error into `(kind, slot, host, port)`.
#[must_use]
pub fn parse_cluster_redirect_str(err_msg: &str) -> Option<(String, u16, String, u16)> {
    vertebra_resp::parse_cluster_redirect(err_msg)
}

/// Compute CRC16-XMODEM for Redis Cluster keys.
#[cfg(feature = "pyo3")]
#[pyfunction]
pub fn crc16_xmodem(data: Bound<'_, PyAny>) -> PyResult<u16> {
    with_str_or_bytes(&data, "data", crc16_xmodem_bytes)
}

/// Compute Redis Cluster hash slot (`0..16383`) supporting `{hash_tag}` extraction.
#[cfg(feature = "pyo3")]
#[pyfunction]
pub fn hash_slot(key: Bound<'_, PyAny>) -> PyResult<u16> {
    with_str_or_bytes(&key, "key", redis_hash_slot_bytes)
}

/// Alias for `hash_slot`.
#[cfg(feature = "pyo3")]
#[pyfunction]
pub fn redis_hash_slot(key: Bound<'_, PyAny>) -> PyResult<u16> {
    hash_slot(key)
}

/// Parse a Redis Cluster `MOVED` or `ASK` redirection error into `(kind, slot, host, port)`.
#[cfg(feature = "pyo3")]
#[pyfunction]
pub fn parse_cluster_redirect(
    err_msg: Bound<'_, PyAny>,
) -> PyResult<Option<(String, u16, String, u16)>> {
    let s = if let Ok(st) = err_msg.extract::<&str>() {
        st.to_string()
    } else if let Ok(b) = err_msg.extract::<&[u8]>() {
        std::str::from_utf8(b).unwrap_or("").to_string()
    } else {
        return Err(pyo3::exceptions::PyTypeError::new_err(
            "err_msg must be str or bytes",
        ));
    };
    Ok(parse_cluster_redirect_str(&s))
}

#[cfg(feature = "pyo3")]
#[pymodule(name = "_native", gil_used = false)]
fn _redis(m: &Bound<'_, PyModule>) -> PyResult<()> {
    vertebra_db::py_async::configure_runtime(vertebra_db::py_async::RuntimeConfig {
        label: "redis",
        default_workers: None,
        max_blocking_threads: None,
    });
    vertebra_resp::ensure_rustls_provider();
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add("FREE_THREADED", FREE_THREADED)?;
    m.add("GIL_USED", false)?;
    m.add_function(wrap_pyfunction!(crc16_xmodem, m)?)?;
    m.add_function(wrap_pyfunction!(hash_slot, m)?)?;
    m.add_function(wrap_pyfunction!(redis_hash_slot, m)?)?;
    m.add_function(wrap_pyfunction!(parse_cluster_redirect, m)?)?;
    m.add_class::<py_client::SyncRedisClient>()?;
    m.add_class::<py_client::AsyncRedisClient>()?;
    m.add_class::<py_client::SyncRedisPipeline>()?;
    m.add_class::<py_client::AsyncRedisPipeline>()?;
    m.add_class::<pubsub::SyncRedisListener>()?;
    m.add_class::<pubsub::AsyncRedisListener>()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{crc16_xmodem_bytes, parse_cluster_redirect_str, redis_hash_slot_bytes};

    #[test]
    fn test_redis_hash_slot_and_crc16() {
        assert_eq!(crc16_xmodem_bytes(b"123456789"), 0x31C3);
        assert_eq!(
            redis_hash_slot_bytes(b"{user}:1"),
            redis_hash_slot_bytes(b"{user}:2")
        );
    }

    #[test]
    fn test_parse_cluster_redirect() {
        assert_eq!(
            parse_cluster_redirect_str("MOVED 3999 127.0.0.1:6381"),
            Some(("MOVED".to_string(), 3999, "127.0.0.1".to_string(), 6381))
        );
        assert_eq!(
            parse_cluster_redirect_str("ASK 3999 127.0.0.1:6381"),
            Some(("ASK".to_string(), 3999, "127.0.0.1".to_string(), 6381))
        );
        assert!(parse_cluster_redirect_str("ERR unknown command").is_none());
    }
}
