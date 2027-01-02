//! Native Sybase (TDS 5.0) error classification and Python `DatabaseError` hierarchy mapping.

use std::io;

#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
use vertebra_core::broker::BrokerError;
use vertebra_db::errors::{DbErrorClass, SqlStateCategory, classify_sqlstate};
#[cfg(feature = "pyo3")]
use vertebra_db::py_errors::{instantiate_db_exc, resolve_db_exceptions};

/// Canonical Vertebra database exception category for a Sybase failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SybaseErrorKind {
    Database,
    Interface,
    Data,
    NotFound,
    Operational,
    ConnectionFailure,
    PoolExhausted,
    QueryCancelled,
    SerializationFailure,
    Integrity,
    Internal,
    Programming,
    NotSupported,
}

impl SybaseErrorKind {
    /// Map this Sybase error category to its canonical [`DbErrorClass`].
    #[must_use]
    pub const fn as_db_error_class(self) -> DbErrorClass {
        match self {
            Self::Database => DbErrorClass::Database,
            Self::Interface => DbErrorClass::Interface,
            Self::Data => DbErrorClass::Data,
            Self::NotFound => DbErrorClass::NotFound,
            Self::Operational => DbErrorClass::Operational,
            Self::ConnectionFailure => DbErrorClass::ConnectionFailure,
            Self::PoolExhausted => DbErrorClass::PoolExhausted,
            Self::QueryCancelled => DbErrorClass::QueryCancelled,
            Self::SerializationFailure => DbErrorClass::SerializationFailure,
            Self::Integrity => DbErrorClass::Integrity,
            Self::Internal => DbErrorClass::Internal,
            Self::Programming => DbErrorClass::Programming,
            Self::NotSupported => DbErrorClass::NotSupported,
        }
    }
}

/// Structured native Sybase error carrying SQLSTATE, message number (`vendor_code`),
/// severity, error state, and retry transience.
#[derive(Clone, Debug, thiserror::Error)]
#[error("{message}")]
pub struct SybaseError {
    pub kind: SybaseErrorKind,
    pub message: String,
    pub sqlstate: Option<String>,
    pub vendor_code: Option<i64>,
    pub is_transient: bool,
    pub severity: Option<u8>,
    pub state: Option<u8>,
}

/// Return `true` when a Sybase error indicates `TDS_DYNAMIC` rejected an untyped `?` placeholder
/// outside a `WHERE` / `SET` / `VALUES` clause or could not resolve its datatype during dynamic
/// prepare (SAP ASE Msg `2782` or `11060`), which can be executed via typed `TDS_LANGUAGE`
/// parameters instead.
pub fn is_untyped_dynamic_param_error(err: &SybaseError) -> bool {
    matches!(err.vendor_code, Some(2782 | 11060))
        || err.message.contains("untyped variable ?")
        || err.message.contains("datatype of a parameter marker")
}

/// Return `true` when a Sybase message severity represents a fatal error (`>= 11`)
/// rather than an informational message or warning (`0..=10`).
pub const fn is_fatal_severity(severity: u8) -> bool {
    severity >= 11
}

impl SybaseError {
    /// Construct a new [`SybaseError`].
    pub fn new(
        kind: SybaseErrorKind,
        message: impl Into<String>,
        sqlstate: Option<&str>,
        vendor_code: Option<i64>,
        is_transient: bool,
    ) -> Self {
        Self {
            kind,
            message: message.into(),
            sqlstate: sqlstate.map(str::to_string),
            vendor_code,
            is_transient,
            severity: None,
            state: None,
        }
    }

    /// Construct a configuration or interface error (`InterfaceError`).
    pub fn config(message: impl Into<String>) -> Self {
        Self::new(
            SybaseErrorKind::Interface,
            message,
            Some("08000"),
            None,
            false,
        )
    }

    /// Construct a wire-protocol framing or parsing error (`OperationalError`).
    pub fn protocol(message: impl Into<String>) -> Self {
        Self::new(
            SybaseErrorKind::Operational,
            message,
            Some("08P01"),
            None,
            false,
        )
    }

    /// Construct a SQL programming or binding error (`ProgrammingError`).
    pub fn programming(message: impl Into<String>) -> Self {
        Self::new(
            SybaseErrorKind::Programming,
            message,
            Some("42000"),
            None,
            false,
        )
    }

    /// Construct a data conversion or range error (`DataError`).
    pub fn data(message: impl Into<String>) -> Self {
        Self::new(SybaseErrorKind::Data, message, Some("22000"), None, false)
    }

    /// Construct a not-found error (`NotFoundError`, SQLSTATE `02000`).
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(
            SybaseErrorKind::NotFound,
            message,
            Some("02000"),
            None,
            false,
        )
    }

    /// Construct a query cancellation or timeout error (`QueryCancelledError`, SQLSTATE `57014`).
    pub fn cancelled(message: impl Into<String>) -> Self {
        Self::new(
            SybaseErrorKind::QueryCancelled,
            message,
            Some("57014"),
            None,
            false,
        )
    }

    /// Construct a pool exhaustion error (`PoolExhaustedError`, SQLSTATE `53300`).
    pub fn pool_exhausted(message: impl Into<String>) -> Self {
        Self::new(
            SybaseErrorKind::PoolExhausted,
            message,
            Some("53300"),
            None,
            true,
        )
    }

    /// Construct an authentication failure (`OperationalError`, SQLSTATE `28000`).
    pub fn auth(message: impl Into<String>) -> Self {
        Self::new(
            SybaseErrorKind::Operational,
            message,
            Some("28000"),
            None,
            false,
        )
    }

    /// Construct a transport or connection failure (`ConnectionFailure`, SQLSTATE `08006`).
    pub fn connection_failure(message: impl Into<String>) -> Self {
        Self::new(
            SybaseErrorKind::ConnectionFailure,
            message,
            Some("08006"),
            None,
            true,
        )
    }

    /// Construct an unsupported feature error (`NotSupportedError`, SQLSTATE `0A000`).
    pub fn not_supported(message: impl Into<String>) -> Self {
        Self::new(
            SybaseErrorKind::NotSupported,
            message,
            Some("0A000"),
            None,
            false,
        )
    }

    /// Classify a Sybase `EED` / `ERROR` server message into a structured [`SybaseError`].
    pub fn from_server_message(
        msgno: i32,
        severity: u8,
        state: u8,
        sqlstate: Option<&str>,
        message: impl Into<String>,
    ) -> Self {
        let mut msg = message.into();
        let normalized_sqlstate = sqlstate
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);

        let (kind, default_sqlstate, is_transient) = match msgno {
            4002 => (SybaseErrorKind::Operational, "28000", false),
            2601 | 2627 => (SybaseErrorKind::Integrity, "23505", false),
            515 => (SybaseErrorKind::Integrity, "23502", false),
            546 | 547 => (SybaseErrorKind::Integrity, "23503", false),
            1205 => (SybaseErrorKind::SerializationFailure, "40001", true),
            2762 => {
                if !msg.contains("SET CHAINED OFF") {
                    msg.push_str(
                        " (DDL is disallowed inside chained transactions; ensure autocommit mode via SET CHAINED OFF)",
                    );
                }
                (SybaseErrorKind::Operational, "25000", false)
            }
            102 | 156 | 207 | 208 | 2812 => (SybaseErrorKind::Programming, "42000", false),
            220 | 241 | 242 | 245 | 247 | 257 | 8115 => (SybaseErrorKind::Data, "22000", false),
            _ => classify_by_sqlstate_or_severity(normalized_sqlstate.as_deref(), severity),
        };

        let resolved_sqlstate = normalized_sqlstate.or_else(|| Some(default_sqlstate.to_string()));

        Self {
            kind,
            message: msg,
            sqlstate: resolved_sqlstate,
            vendor_code: Some(i64::from(msgno)),
            is_transient,
            severity: Some(severity),
            state: Some(state),
        }
    }
}

fn classify_by_sqlstate_or_severity(
    sqlstate: Option<&str>,
    severity: u8,
) -> (SybaseErrorKind, &'static str, bool) {
    if let Some(code) = sqlstate {
        let upper = code.to_ascii_uppercase();
        if upper.starts_with("08") {
            return (SybaseErrorKind::ConnectionFailure, "08006", true);
        }
        if upper.starts_with("40") {
            return (SybaseErrorKind::SerializationFailure, "40001", true);
        }
        match classify_sqlstate(&upper) {
            SqlStateCategory::QueryCancelled => {
                return (SybaseErrorKind::QueryCancelled, "57014", false);
            }
            SqlStateCategory::Data => return (SybaseErrorKind::Data, "22000", false),
            SqlStateCategory::Integrity => return (SybaseErrorKind::Integrity, "23000", false),
            SqlStateCategory::Programming if upper.starts_with("42") => {
                return (SybaseErrorKind::Programming, "42000", false);
            }
            SqlStateCategory::NotSupported => {
                return (SybaseErrorKind::NotSupported, "0A000", false);
            }
            _ => {}
        }
    }
    if severity >= 20 {
        (SybaseErrorKind::ConnectionFailure, "08006", true)
    } else {
        (SybaseErrorKind::Operational, "HY000", false)
    }
}

impl From<io::Error> for SybaseError {
    fn from(err: io::Error) -> Self {
        Self::connection_failure(format!("Sybase transport I/O error: {err}"))
    }
}

impl From<BrokerError> for SybaseError {
    fn from(err: BrokerError) -> Self {
        match err {
            BrokerError::PoolExhausted | BrokerError::InitTimeout => {
                Self::pool_exhausted(err.to_string())
            }
            other => Self::new(
                SybaseErrorKind::Internal,
                other.to_string(),
                Some("XX000"),
                None,
                false,
            ),
        }
    }
}

/// Convert a native [`SybaseError`] into a Python exception from the `vertebra._vertebra`
/// hierarchy carrying `.sqlstate`, `.vendor_code`, and `.is_transient`.
#[cfg(feature = "pyo3")]
pub fn sybase_error_to_py(py: Python<'_>, err: SybaseError) -> PyErr {
    let types = match resolve_db_exceptions(py) {
        Ok(t) => t,
        Err(py_err) => return py_err,
    };
    let ty = err.kind.as_db_error_class().exception_type(types);
    let py_err = instantiate_db_exc(
        py,
        ty,
        &err.message,
        err.sqlstate.as_deref(),
        err.vendor_code,
        err.is_transient,
    );
    let val = py_err.value(py);
    let _ = val.setattr("severity", err.severity);
    let _ = val.setattr("state", err.state);
    py_err
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deadlock_maps_to_transient_serialization_failure() {
        let err =
            SybaseError::from_server_message(1205, 13, 1, None, "Your command was deadlocked");
        assert_eq!(err.kind, SybaseErrorKind::SerializationFailure);
        assert!(err.is_transient);
        assert_eq!(err.vendor_code, Some(1205));
        assert_eq!(err.severity, Some(13));
        assert_eq!(err.state, Some(1));
    }

    #[test]
    fn duplicate_key_maps_to_integrity() {
        for msgno in [2601, 2627, 515, 546, 547] {
            let err = SybaseError::from_server_message(msgno, 14, 1, None, "constraint violation");
            assert_eq!(err.kind, SybaseErrorKind::Integrity);
            assert!(!err.is_transient);
            assert_eq!(err.vendor_code, Some(i64::from(msgno)));
        }
    }

    #[test]
    fn error_2762_maps_to_operational_with_chained_hint() {
        let err = SybaseError::from_server_message(
            2762,
            16,
            1,
            None,
            "The 'CREATE TABLE' command is not allowed within a multi-statement transaction",
        );
        assert_eq!(err.kind, SybaseErrorKind::Operational);
        assert!(!err.is_transient);
        assert!(err.message.contains("autocommit"));
        assert!(err.message.contains("SET CHAINED OFF"));
    }

    #[test]
    fn login_failure_4002_maps_to_non_transient_operational() {
        let err = SybaseError::from_server_message(4002, 14, 1, None, "Login failed.");
        assert_eq!(err.kind, SybaseErrorKind::Operational);
        assert!(!err.is_transient);
        assert_eq!(err.vendor_code, Some(4002));
    }

    #[test]
    fn informational_severity_is_not_fatal() {
        assert!(!is_fatal_severity(0));
        assert!(!is_fatal_severity(10));
        assert!(is_fatal_severity(11));
        assert!(is_fatal_severity(16));
        assert!(is_fatal_severity(20));
    }

    #[test]
    fn cancel_sqlstate_57014_and_cancelled_are_non_transient() {
        let from_sqlstate =
            SybaseError::from_server_message(0, 16, 1, Some("57014"), "Query cancelled");
        assert_eq!(from_sqlstate.kind, SybaseErrorKind::QueryCancelled);
        assert!(!from_sqlstate.is_transient);
        assert_eq!(from_sqlstate.sqlstate.as_deref(), Some("57014"));

        let direct = SybaseError::cancelled("Query timed out");
        assert_eq!(direct.kind, SybaseErrorKind::QueryCancelled);
        assert!(!direct.is_transient);
        assert_eq!(direct.sqlstate.as_deref(), Some("57014"));

        #[cfg(feature = "pyo3")]
        {
            Python::initialize();
            Python::attach(|py| {
                let types = resolve_db_exceptions(py).expect("exception types");
                let py_err = sybase_error_to_py(py, direct);
                assert!(py_err.is_instance(py, types.query_cancelled.bind(py)));
                let is_transient: bool = py_err
                    .value(py)
                    .getattr("is_transient")
                    .unwrap()
                    .extract()
                    .unwrap();
                assert!(!is_transient);
            });
        }
    }

    #[test]
    fn sqlstate_class_and_high_severity_fallbacks() {
        assert_eq!(
            SybaseError::from_server_message(9999, 16, 1, Some("08001"), "conn").kind,
            SybaseErrorKind::ConnectionFailure
        );
        assert_eq!(
            SybaseError::from_server_message(9999, 16, 1, Some("22003"), "data").kind,
            SybaseErrorKind::Data
        );
        assert_eq!(
            SybaseError::from_server_message(9999, 16, 1, Some("23505"), "dup").kind,
            SybaseErrorKind::Integrity
        );
        assert_eq!(
            SybaseError::from_server_message(9999, 16, 1, Some("40001"), "ser").kind,
            SybaseErrorKind::SerializationFailure
        );
        assert_eq!(
            SybaseError::from_server_message(9999, 16, 1, Some("42000"), "prog").kind,
            SybaseErrorKind::Programming
        );
        assert_eq!(
            SybaseError::from_server_message(9999, 16, 1, Some("0A000"), "unsup").kind,
            SybaseErrorKind::NotSupported
        );
        let sev20 = SybaseError::from_server_message(9999, 20, 1, None, "fatal");
        assert_eq!(sev20.kind, SybaseErrorKind::ConnectionFailure);
        assert!(sev20.is_transient);
    }

    #[test]
    fn broker_timeout_and_io_error_conversions() {
        let pool_err: SybaseError = BrokerError::PoolExhausted.into();
        assert_eq!(pool_err.kind, SybaseErrorKind::PoolExhausted);
        assert!(pool_err.is_transient);

        let init_timeout: SybaseError = BrokerError::InitTimeout.into();
        assert_eq!(init_timeout.kind, SybaseErrorKind::PoolExhausted);
        assert!(init_timeout.is_transient);

        let io_err: SybaseError = io::Error::new(io::ErrorKind::BrokenPipe, "closed").into();
        assert_eq!(io_err.kind, SybaseErrorKind::ConnectionFailure);
        assert!(io_err.is_transient);
    }

    #[cfg(feature = "pyo3")]
    #[test]
    fn sybase_error_to_py_populates_canonical_exception_attributes() {
        Python::initialize();
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).expect("exception types");
            let err = SybaseError::from_server_message(2601, 14, 2, Some("23505"), "dup key");
            let py_err = sybase_error_to_py(py, err);
            assert!(py_err.is_instance(py, types.integrity.bind(py)));
            let val = py_err.value(py);
            assert_eq!(
                val.getattr("sqlstate")
                    .unwrap()
                    .extract::<Option<String>>()
                    .unwrap()
                    .as_deref(),
                Some("23505")
            );
            assert_eq!(
                val.getattr("vendor_code")
                    .unwrap()
                    .extract::<Option<i64>>()
                    .unwrap(),
                Some(2601)
            );
            assert!(
                !val.getattr("is_transient")
                    .unwrap()
                    .extract::<bool>()
                    .unwrap()
            );
        });
    }

    #[test]
    fn untyped_dynamic_param_error_matches_2782_and_11060() {
        let msg_2782 = SybaseError::from_server_message(
            2782,
            16,
            1,
            None,
            "The untyped variable ? is allowed only in a WHERE, SET, or VALUES clause.",
        );
        assert!(is_untyped_dynamic_param_error(&msg_2782));

        let msg_11060 = SybaseError::from_server_message(
            11060,
            16,
            1,
            None,
            "The datatype of a parameter marker used in the dynamic prepare statement could not be resolved.",
        );
        assert!(is_untyped_dynamic_param_error(&msg_11060));

        let unrelated = SybaseError::from_server_message(102, 15, 1, None, "Incorrect syntax");
        assert!(!is_untyped_dynamic_param_error(&unrelated));
    }
}
