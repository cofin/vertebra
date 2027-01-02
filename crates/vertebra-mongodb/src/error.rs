//! MongoDB error classification and mapping to canonical `vertebra._vertebra` exceptions.

use mongodb::error::{ErrorKind, TRANSIENT_TRANSACTION_ERROR, WriteFailure};
#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
#[cfg(feature = "pyo3")]
use vertebra_db::py_errors::{instantiate_db_exc, resolve_db_exceptions};

/// Structured native MongoDB error mapped onto Vertebra's canonical database exception hierarchy.
#[derive(Debug, thiserror::Error)]
pub enum MongoError {
    #[error("{message}")]
    ImproperConfiguration { message: String },
    #[error("{message}")]
    ConnectionFailure {
        message: String,
        vendor_code: Option<i64>,
    },
    #[error("{message}")]
    AuthFailure {
        message: String,
        vendor_code: Option<i64>,
    },
    #[error("{message}")]
    DuplicateKey {
        message: String,
        vendor_code: Option<i64>,
    },
    #[error("{message}")]
    Cancelled {
        message: String,
        vendor_code: Option<i64>,
    },
    #[error("{message}")]
    WriteConflict {
        message: String,
        vendor_code: Option<i64>,
    },
    #[error("{message}")]
    NotFound {
        message: String,
        vendor_code: Option<i64>,
    },
    #[error("{message}")]
    NotSupported {
        message: String,
        vendor_code: Option<i64>,
    },
    #[error("{message}")]
    Programming {
        message: String,
        vendor_code: Option<i64>,
    },
    #[error("{message}")]
    Data { message: String },
    #[error("{message}")]
    Interface { message: String },
    #[error("{message}")]
    Operational {
        message: String,
        vendor_code: Option<i64>,
        is_transient: bool,
    },
}

/// Redact password segments from `mongodb://` and `mongodb+srv://` URIs embedded in error messages.
pub(crate) fn redact_uri_credentials(message: &str) -> String {
    let mut out = String::with_capacity(message.len());
    let mut rest = message;
    while let Some(pos) = find_mongo_scheme(rest) {
        out.push_str(&rest[..pos]);
        let after_scheme = &rest[pos..];
        let scheme_len = if after_scheme.starts_with("mongodb+srv://") {
            "mongodb+srv://".len()
        } else {
            "mongodb://".len()
        };
        out.push_str(&after_scheme[..scheme_len]);
        let tail = &after_scheme[scheme_len..];
        let authority_end = tail
            .find(|c: char| c == '/' || c == '?' || c.is_whitespace())
            .unwrap_or(tail.len());
        let authority = &tail[..authority_end];
        if let Some(at_idx) = authority.rfind('@') {
            let userinfo = &authority[..at_idx];
            if let Some(colon_idx) = userinfo.find(':') {
                out.push_str(&userinfo[..colon_idx]);
                out.push_str(":***@");
            } else {
                out.push_str(userinfo);
                out.push('@');
            }
            out.push_str(&authority[at_idx + 1..]);
        } else {
            out.push_str(authority);
        }
        rest = &tail[authority_end..];
    }
    out.push_str(rest);
    out
}

fn find_mongo_scheme(s: &str) -> Option<usize> {
    let std_pos = s.find("mongodb://");
    let srv_pos = s.find("mongodb+srv://");
    match (std_pos, srv_pos) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

impl MongoError {
    /// Construct an `ImproperConfigurationError`.
    pub fn config(msg: impl Into<String>) -> Self {
        Self::ImproperConfiguration {
            message: redact_uri_credentials(&msg.into()),
        }
    }

    /// Construct a `DataError`.
    pub fn data(msg: impl Into<String>) -> Self {
        Self::Data {
            message: msg.into(),
        }
    }

    /// Construct an `InterfaceError`.
    pub fn interface(msg: impl Into<String>) -> Self {
        Self::Interface {
            message: msg.into(),
        }
    }

    /// Construct a `NotSupportedError`.
    pub fn not_supported(msg: impl Into<String>) -> Self {
        Self::NotSupported {
            message: msg.into(),
            vendor_code: None,
        }
    }

    /// Construct a `ProgrammingError`.
    pub fn programming(msg: impl Into<String>) -> Self {
        Self::Programming {
            message: msg.into(),
            vendor_code: None,
        }
    }

    /// Construct an authentication failure (`OperationalError`, `is_transient = false`).
    pub fn auth(msg: impl Into<String>, code: Option<i64>) -> Self {
        Self::AuthFailure {
            message: redact_uri_credentials(&msg.into()),
            vendor_code: code,
        }
    }

    /// Construct an `OperationalError`.
    pub fn operational(msg: impl Into<String>, code: Option<i64>, transient: bool) -> Self {
        Self::Operational {
            message: redact_uri_credentials(&msg.into()),
            vendor_code: code,
            is_transient: transient,
        }
    }

    /// Classify a numeric MongoDB server error code into a [`MongoError`].
    pub fn classify_command_code(code: i32, message: String, has_transient_label: bool) -> Self {
        classify_command_code(code, message, has_transient_label)
    }

    /// Convert a `mongodb::error::Error` into a structured [`MongoError`].
    pub fn from_driver_error(err: mongodb::error::Error) -> Self {
        from_driver_error(err)
    }

    /// Whether the error represents a transient condition safe for retry.
    pub fn is_transient(&self) -> bool {
        match self {
            Self::ConnectionFailure { .. } | Self::WriteConflict { .. } => true,
            Self::Operational { is_transient, .. } => *is_transient,
            Self::ImproperConfiguration { .. }
            | Self::AuthFailure { .. }
            | Self::DuplicateKey { .. }
            | Self::Cancelled { .. }
            | Self::NotFound { .. }
            | Self::NotSupported { .. }
            | Self::Programming { .. }
            | Self::Data { .. }
            | Self::Interface { .. } => false,
        }
    }

    /// Numeric MongoDB server error code, when available.
    pub fn vendor_code(&self) -> Option<i64> {
        match self {
            Self::ConnectionFailure { vendor_code, .. }
            | Self::AuthFailure { vendor_code, .. }
            | Self::DuplicateKey { vendor_code, .. }
            | Self::Cancelled { vendor_code, .. }
            | Self::WriteConflict { vendor_code, .. }
            | Self::NotFound { vendor_code, .. }
            | Self::NotSupported { vendor_code, .. }
            | Self::Programming { vendor_code, .. }
            | Self::Operational { vendor_code, .. } => *vendor_code,
            Self::ImproperConfiguration { .. } | Self::Data { .. } | Self::Interface { .. } => None,
        }
    }

    /// Instantiate the canonical `vertebra._vertebra` Python exception with metadata attributes.
    #[cfg(feature = "pyo3")]
    pub fn to_py_err(&self, py: Python<'_>) -> PyErr {
        let types = match resolve_db_exceptions(py) {
            Ok(t) => t,
            Err(err) => return err,
        };
        let exc_type = match self {
            Self::ImproperConfiguration { .. } => &types.improper_configuration,
            Self::ConnectionFailure { .. } => &types.connection_failure,
            Self::AuthFailure { .. } | Self::Operational { .. } => &types.operational,
            Self::DuplicateKey { .. } => &types.integrity,
            Self::Cancelled { .. } => &types.query_cancelled,
            Self::WriteConflict { .. } => &types.serialization_failure,
            Self::NotFound { .. } => &types.not_found,
            Self::NotSupported { .. } => &types.not_supported,
            Self::Programming { .. } => &types.programming,
            Self::Data { .. } => &types.data,
            Self::Interface { .. } => &types.interface,
        };
        let message = self.to_string();
        instantiate_db_exc(
            py,
            exc_type,
            &message,
            None,
            self.vendor_code(),
            self.is_transient(),
        )
    }
}

/// Classify a numeric MongoDB server command or write error code into a [`MongoError`].
pub fn classify_command_code(code: i32, message: String, has_transient_label: bool) -> MongoError {
    let message = redact_uri_credentials(&message);
    let vendor_code = Some(i64::from(code));
    match code {
        13 | 18 => MongoError::AuthFailure {
            message,
            vendor_code,
        },
        11000 | 11001 | 12582 => MongoError::DuplicateKey {
            message,
            vendor_code,
        },
        50 | 11601 | 11602 => MongoError::Cancelled {
            message,
            vendor_code,
        },
        112 => MongoError::WriteConflict {
            message,
            vendor_code,
        },
        26 => MongoError::NotFound {
            message,
            vendor_code,
        },
        115 | 303 => MongoError::NotSupported {
            message,
            vendor_code,
        },
        2 | 9 | 14 | 59 => MongoError::Programming {
            message,
            vendor_code,
        },
        _ if has_transient_label => MongoError::WriteConflict {
            message,
            vendor_code,
        },
        _ => MongoError::Operational {
            message,
            vendor_code,
            is_transient: false,
        },
    }
}

/// Map a `mongodb::error::Error` into a structured [`MongoError`].
pub fn from_driver_error(err: mongodb::error::Error) -> MongoError {
    let has_transient_label = err.contains_label(TRANSIENT_TRANSACTION_ERROR);
    match err.kind.as_ref() {
        ErrorKind::Command(cmd) => {
            let msg = if cmd.message.is_empty() {
                cmd.to_string()
            } else {
                cmd.message.clone()
            };
            classify_command_code(cmd.code, msg, has_transient_label)
        }
        ErrorKind::Write(WriteFailure::WriteError(we)) => {
            classify_command_code(we.code, we.message.clone(), has_transient_label)
        }
        ErrorKind::Write(WriteFailure::WriteConcernError(wce)) => {
            classify_command_code(wce.code, wce.message.clone(), has_transient_label)
        }
        ErrorKind::InsertMany(im) => {
            if let Some(errs) = im.write_errors.as_ref().filter(|e| !e.is_empty()) {
                let primary = &errs[0];
                let write_tuples: Vec<(usize, i32, &str)> = errs
                    .iter()
                    .map(|e| (e.index, e.code, e.message.as_str()))
                    .collect();
                let concern_tuples: Vec<(i32, &str)> = im
                    .write_concern_error
                    .as_ref()
                    .map(|wce| vec![(wce.code, wce.message.as_str())])
                    .unwrap_or_default();
                let msg = format_multi_write_errors(&write_tuples, &concern_tuples);
                classify_command_code(primary.code, msg, has_transient_label)
            } else if let Some(wce) = &im.write_concern_error {
                classify_command_code(wce.code, wce.message.clone(), has_transient_label)
            } else if has_transient_label {
                MongoError::WriteConflict {
                    message: redact_uri_credentials(&err.to_string()),
                    vendor_code: None,
                }
            } else {
                MongoError::Operational {
                    message: redact_uri_credentials(&err.to_string()),
                    vendor_code: None,
                    is_transient: false,
                }
            }
        }
        ErrorKind::BulkWrite(bw) => {
            if !bw.write_errors.is_empty() {
                let mut entries: Vec<_> = bw.write_errors.iter().collect();
                entries.sort_by_key(|(idx, _)| **idx);
                let primary = entries[0].1;
                let write_tuples: Vec<(usize, i32, &str)> = entries
                    .iter()
                    .map(|(idx, we)| (**idx, we.code, we.message.as_str()))
                    .collect();
                let concern_tuples: Vec<(i32, &str)> = bw
                    .write_concern_errors
                    .iter()
                    .map(|wce| (wce.code, wce.message.as_str()))
                    .collect();
                let msg = format_multi_write_errors(&write_tuples, &concern_tuples);
                classify_command_code(primary.code, msg, has_transient_label)
            } else if let Some(primary) = bw.write_concern_errors.first() {
                let concern_tuples: Vec<(i32, &str)> = bw
                    .write_concern_errors
                    .iter()
                    .map(|wce| (wce.code, wce.message.as_str()))
                    .collect();
                let msg = format_multi_write_errors(&[], &concern_tuples);
                classify_command_code(primary.code, msg, has_transient_label)
            } else if has_transient_label {
                MongoError::WriteConflict {
                    message: redact_uri_credentials(&err.to_string()),
                    vendor_code: None,
                }
            } else {
                MongoError::Operational {
                    message: redact_uri_credentials(&err.to_string()),
                    vendor_code: None,
                    is_transient: false,
                }
            }
        }
        ErrorKind::Authentication { message, .. } => MongoError::AuthFailure {
            message: redact_uri_credentials(message),
            vendor_code: None,
        },
        ErrorKind::ServerSelection { message, .. }
        | ErrorKind::DnsResolve { message, .. }
        | ErrorKind::ConnectionPoolCleared { message, .. } => MongoError::ConnectionFailure {
            message: redact_uri_credentials(message),
            vendor_code: None,
        },
        ErrorKind::Io(io_err) => MongoError::ConnectionFailure {
            message: redact_uri_credentials(&io_err.to_string()),
            vendor_code: None,
        },
        ErrorKind::InvalidArgument { message, .. }
        | ErrorKind::InvalidTlsConfig { message, .. } => MongoError::ImproperConfiguration {
            message: redact_uri_credentials(message),
        },
        ErrorKind::Bson(bson_err) => MongoError::Data {
            message: bson_err.to_string(),
        },
        ErrorKind::BsonSerialization(ser_err) => MongoError::Data {
            message: ser_err.to_string(),
        },
        ErrorKind::BsonDeserialization(de_err) => MongoError::Data {
            message: de_err.to_string(),
        },
        ErrorKind::Shutdown => MongoError::Interface {
            message: "MongoDB client has been shut down".to_string(),
        },
        ErrorKind::SessionsNotSupported => MongoError::NotSupported {
            message: "MongoDB deployment does not support sessions".to_string(),
            vendor_code: None,
        },
        ErrorKind::IncompatibleServer { message, .. } => MongoError::NotSupported {
            message: redact_uri_credentials(message),
            vendor_code: None,
        },
        _ if has_transient_label => MongoError::WriteConflict {
            message: redact_uri_credentials(&err.to_string()),
            vendor_code: None,
        },
        _ => MongoError::Operational {
            message: redact_uri_credentials(&err.to_string()),
            vendor_code: None,
            is_transient: false,
        },
    }
}

fn format_multi_write_errors(
    write_errors: &[(usize, i32, &str)],
    concern_errors: &[(i32, &str)],
) -> String {
    if write_errors.len() == 1 && concern_errors.is_empty() {
        return write_errors[0].2.to_string();
    }
    if write_errors.is_empty() && concern_errors.len() == 1 {
        return concern_errors[0].1.to_string();
    }
    let mut lines = Vec::with_capacity(write_errors.len() + concern_errors.len());
    for (index, code, message) in write_errors {
        lines.push(format!("[index={index}, code={code}] {message}"));
    }
    for (code, message) in concern_errors {
        lines.push(format!("[write_concern, code={code}] {message}"));
    }
    lines.join("\n")
}

impl From<mongodb::error::Error> for MongoError {
    fn from(err: mongodb::error::Error) -> Self {
        from_driver_error(err)
    }
}

impl From<bson::error::Error> for MongoError {
    fn from(err: bson::error::Error) -> Self {
        Self::Data {
            message: err.to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_classify_command_codes() {
        let cases: &[(i32, &str, bool)] = &[
            (18, "AuthFailure", false),
            (13, "AuthFailure", false),
            (11000, "DuplicateKey", false),
            (11001, "DuplicateKey", false),
            (12582, "DuplicateKey", false),
            (50, "Cancelled", false),
            (11601, "Cancelled", false),
            (11602, "Cancelled", false),
            (112, "WriteConflict", true),
            (26, "NotFound", false),
            (115, "NotSupported", false),
            (303, "NotSupported", false),
            (2, "Programming", false),
            (9, "Programming", false),
            (14, "Programming", false),
            (59, "Programming", false),
            (999, "Operational", false),
        ];

        for &(code, expected_variant, expected_transient) in cases {
            let err = classify_command_code(code, format!("code {code}"), false);
            assert_eq!(err.vendor_code(), Some(i64::from(code)));
            assert_eq!(err.is_transient(), expected_transient);
            let actual_variant = match err {
                MongoError::AuthFailure { .. } => "AuthFailure",
                MongoError::DuplicateKey { .. } => "DuplicateKey",
                MongoError::Cancelled { .. } => "Cancelled",
                MongoError::WriteConflict { .. } => "WriteConflict",
                MongoError::NotFound { .. } => "NotFound",
                MongoError::NotSupported { .. } => "NotSupported",
                MongoError::Programming { .. } => "Programming",
                MongoError::Operational { .. } => "Operational",
                other => panic!("unexpected variant for code {code}: {other:?}"),
            };
            assert_eq!(actual_variant, expected_variant, "code {code}");
        }
    }

    #[test]
    fn test_transient_transaction_label_maps_to_serialization_failure() {
        let err = classify_command_code(251, "NoSuchTransaction".to_string(), true);
        assert!(matches!(err, MongoError::WriteConflict { .. }));
        assert_eq!(err.vendor_code(), Some(251));
        assert!(err.is_transient());

        #[cfg(feature = "pyo3")]
        Python::attach(|py| {
            let py_err = err.to_py_err(py);
            let types = resolve_db_exceptions(py).expect("resolve db exceptions");
            assert!(py_err.is_instance(py, types.serialization_failure.bind(py)));
            let val = py_err.value(py);
            assert_eq!(
                val.getattr("vendor_code")
                    .unwrap()
                    .extract::<i64>()
                    .unwrap(),
                251
            );
            assert!(val.getattr("sqlstate").unwrap().is_none());
            assert!(
                val.getattr("is_transient")
                    .unwrap()
                    .extract::<bool>()
                    .unwrap()
            );
        });
    }

    #[cfg(feature = "pyo3")]
    #[test]
    fn test_to_py_err_sets_canonical_type_and_attributes() {
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).expect("resolve db exceptions");
            let cases: Vec<(MongoError, &Py<pyo3::types::PyType>, Option<i64>, bool)> = vec![
                (
                    MongoError::DuplicateKey {
                        message: "dup".to_string(),
                        vendor_code: Some(11000),
                    },
                    &types.integrity,
                    Some(11000),
                    false,
                ),
                (
                    MongoError::Cancelled {
                        message: "timeout".to_string(),
                        vendor_code: Some(50),
                    },
                    &types.query_cancelled,
                    Some(50),
                    false,
                ),
                (
                    MongoError::ConnectionFailure {
                        message: "net".to_string(),
                        vendor_code: None,
                    },
                    &types.connection_failure,
                    None,
                    true,
                ),
                (
                    MongoError::NotFound {
                        message: "missing".to_string(),
                        vendor_code: Some(26),
                    },
                    &types.not_found,
                    Some(26),
                    false,
                ),
                (
                    MongoError::not_supported("gssapi"),
                    &types.not_supported,
                    None,
                    false,
                ),
                (
                    MongoError::programming("bad syntax"),
                    &types.programming,
                    None,
                    false,
                ),
                (MongoError::data("bad bson"), &types.data, None, false),
                (
                    MongoError::interface("closed"),
                    &types.interface,
                    None,
                    false,
                ),
                (
                    MongoError::config("bad uri"),
                    &types.improper_configuration,
                    None,
                    false,
                ),
                (
                    MongoError::auth("auth failed", Some(18)),
                    &types.operational,
                    Some(18),
                    false,
                ),
                (
                    MongoError::operational("server err", Some(42), true),
                    &types.operational,
                    Some(42),
                    true,
                ),
            ];

            for (err, expected_type, expected_code, expected_transient) in cases {
                let py_err = err.to_py_err(py);
                assert!(
                    py_err.is_instance(py, expected_type.bind(py)),
                    "expected {:?} for {:?}",
                    expected_type.bind(py),
                    err
                );
                let val = py_err.value(py);
                let vendor_code: Option<i64> =
                    val.getattr("vendor_code").unwrap().extract().unwrap();
                assert_eq!(vendor_code, expected_code);
                assert!(val.getattr("sqlstate").unwrap().is_none());
                let is_transient: bool = val.getattr("is_transient").unwrap().extract().unwrap();
                assert_eq!(is_transient, expected_transient);
            }
        });
    }

    #[test]
    fn test_driver_invalid_argument_and_custom_errors() {
        let custom_err = mongodb::error::Error::custom("custom callback error".to_string());
        let mapped = MongoError::from(custom_err);
        assert!(matches!(mapped, MongoError::Operational { .. }));
        assert!(!mapped.is_transient());

        let io_err: mongodb::error::Error =
            std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "connection refused").into();
        let mapped_io = MongoError::from(io_err);
        assert!(matches!(mapped_io, MongoError::ConnectionFailure { .. }));
        assert!(mapped_io.is_transient());

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build tokio runtime");
        let uri_err = rt
            .block_on(async {
                mongodb::options::ClientOptions::parse("mongodb://alice:super-secret@:invalid")
                    .await
            })
            .expect_err("invalid uri must fail");
        let mapped_uri = MongoError::from(uri_err);
        assert!(matches!(
            mapped_uri,
            MongoError::ImproperConfiguration { .. }
        ));
        assert!(
            !mapped_uri.to_string().contains("super-secret"),
            "password leaked in error message: {mapped_uri}"
        );
    }

    #[test]
    fn test_format_multi_write_errors_preserves_all_entries() {
        assert_eq!(
            format_multi_write_errors(&[(0, 11000, "dup key")], &[]),
            "dup key"
        );
        let combined = format_multi_write_errors(
            &[(0, 11000, "dup key a"), (3, 121, "validation failed")],
            &[(64, "wtimeout")],
        );
        assert_eq!(
            combined,
            "[index=0, code=11000] dup key a\n[index=3, code=121] validation failed\n[write_concern, code=64] wtimeout"
        );
    }
}
