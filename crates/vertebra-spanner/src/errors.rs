//! Python exception mapping for `vertebra.db.adapters.spanner._native`.
//!
//! Resolves `GoogleCloudAuthError`, `SpannerError`, and `SpannerAbortedError` via
//! `vertebra_db::py_errors` so Python callers catch the exact shared exception hierarchy.

#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
#[cfg(feature = "pyo3")]
use pyo3::types::PyType;
#[cfg(feature = "pyo3")]
use vertebra_db::gcp::{GcpErrorInfo, gax_error_info};
#[cfg(feature = "pyo3")]
use vertebra_db::py_errors::{DbPyExceptionTypes, instantiate_gcp_exc, resolve_db_exceptions};

use crate::client::SpannerError;

#[cfg(feature = "pyo3")]
fn select_spanner_type(types: &DbPyExceptionTypes, code: i32) -> &Py<PyType> {
    match code {
        10 => &types.spanner_aborted,
        16 => &types.google_cloud_auth,
        _ => &types.spanner,
    }
}

#[cfg(feature = "pyo3")]
fn spanner_error_with(py: Python<'_>, types: &DbPyExceptionTypes, err: SpannerError) -> PyErr {
    let info = match err {
        SpannerError::InvalidArgument(msg) => GcpErrorInfo::new(3, msg),
        SpannerError::Auth(msg) => GcpErrorInfo::new(16, msg),
        SpannerError::Client(gax_err) => gax_error_info(&gax_err),
        SpannerError::Gcp(info) => info,
        SpannerError::Protocol(msg) => GcpErrorInfo::new(13, msg),
        SpannerError::Ddl {
            operation,
            code,
            message,
        } => GcpErrorInfo::new(
            code,
            format!("UpdateDatabaseDdl operation {operation} failed: {message}"),
        ),
        SpannerError::DdlTimeout { .. } => GcpErrorInfo::new(4, err.to_string()),
    };
    let ty = select_spanner_type(types, info.code);
    instantiate_gcp_exc(py, ty, &info)
}

impl From<vertebra_db::gcp::StrictTlsConfigError> for SpannerError {
    fn from(err: vertebra_db::gcp::StrictTlsConfigError) -> Self {
        match err {
            vertebra_db::gcp::StrictTlsConfigError::InvalidCaPem(e) => {
                Self::InvalidArgument(format!("invalid Spanner ca_pem certificate: {e}"))
            }
            vertebra_db::gcp::StrictTlsConfigError::Profile(e) => {
                Self::Protocol(format!("invalid Spanner TLS profile config: {e}"))
            }
        }
    }
}

/// Convert a native [`SpannerError`] into a typed Python `SpannerError` / `SpannerAbortedError` / `GoogleCloudAuthError`.
#[cfg(feature = "pyo3")]
pub fn spanner_error_to_py(py: Python<'_>, err: SpannerError) -> PyErr {
    match resolve_db_exceptions(py) {
        Ok(types) => spanner_error_with(py, types, err),
        Err(e) => e,
    }
}

#[cfg(all(test, feature = "pyo3"))]
mod tests {
    use google_cloud_gax::error::rpc::{Code, Status, StatusDetails};
    use pyo3::prelude::*;
    use vertebra_db::py_errors::resolve_db_exceptions;

    use crate::client::SpannerError;

    use super::spanner_error_with;

    #[test]
    fn aborted_status_maps_to_spanner_aborted_error() {
        Python::initialize();
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).expect("types");
            let status = Status::default()
                .set_code(Code::Aborted)
                .set_message("Transaction was aborted")
                .set_details([StatusDetails::RetryInfo(
                    google_cloud_rpc::model::RetryInfo::new().set_retry_delay(
                        google_cloud_wkt::Duration::new(0, 75_000_000).expect("duration"),
                    ),
                )]);
            let gax_err = google_cloud_gax::error::Error::service(status);
            let err = spanner_error_with(py, types, SpannerError::Client(gax_err));
            assert!(err.is_instance(py, types.spanner_aborted.bind(py)));
            assert!(err.is_instance(py, types.spanner.bind(py)));
            let val = err.value(py);
            assert_eq!(val.getattr("code").unwrap().extract::<i32>().unwrap(), 10);
            assert_eq!(
                val.getattr("code_name")
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "ABORTED"
            );
            assert_eq!(
                val.getattr("retry_delay_ms")
                    .unwrap()
                    .extract::<Option<u64>>()
                    .unwrap(),
                Some(75)
            );
            assert_eq!(
                val.getattr("sqlstate")
                    .unwrap()
                    .extract::<Option<String>>()
                    .unwrap()
                    .as_deref(),
                Some("40001")
            );
            assert!(
                val.getattr("is_transient")
                    .unwrap()
                    .extract::<bool>()
                    .unwrap()
            );
        });
    }

    #[test]
    fn ddl_timeout_maps_to_deadline_exceeded() {
        Python::initialize();
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).expect("types");
            let err = spanner_error_with(
                py,
                types,
                SpannerError::DdlTimeout {
                    operation: "operations/op-1".into(),
                    timeout_ms: 500,
                },
            );
            assert!(err.is_instance(py, types.spanner.bind(py)));
            let val = err.value(py);
            assert_eq!(val.getattr("code").unwrap().extract::<i32>().unwrap(), 4);
            assert_eq!(
                val.getattr("code_name")
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "DEADLINE_EXCEEDED"
            );
            assert!(
                val.getattr("is_transient")
                    .unwrap()
                    .extract::<bool>()
                    .unwrap()
            );
        });
    }
}
