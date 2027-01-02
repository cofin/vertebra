//! Native IBM Db2 LUW (DRDA) error classification, SQLSTATE/SQLCODE mapping, and canonical
//! Python `DatabaseError` exception translation.

#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
use vertebra_core::broker::BrokerError;
use vertebra_db::errors::{
    DbErrorClass, SqlStateCategory, classify_sqlstate as classify_shared_sqlstate,
};
#[cfg(feature = "pyo3")]
use vertebra_db::py_errors::{instantiate_db_exc, resolve_db_exceptions};

/// Canonical Vertebra database exception category for a Db2 failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Db2ErrorKind {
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

impl Db2ErrorKind {
    /// Map this Db2 error category to its canonical [`DbErrorClass`].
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

/// Structured native IBM Db2 error carrying SQLSTATE, SQLCODE (`vendor_code`), and transience.
#[derive(Clone, Debug, thiserror::Error)]
#[error("{message}")]
pub struct Db2Error {
    pub kind: Db2ErrorKind,
    pub message: String,
    pub sqlstate: Option<String>,
    pub vendor_code: Option<i64>,
    pub is_transient: bool,
}

impl Db2Error {
    /// Construct a new [`Db2Error`].
    pub fn new(
        kind: Db2ErrorKind,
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
        }
    }

    /// Construct a configuration/interface error (`InterfaceError`, SQLSTATE `08000`).
    pub fn config(message: impl Into<String>) -> Self {
        Self::new(Db2ErrorKind::Interface, message, Some("08000"), None, false)
    }

    /// Construct an authentication/authorization error (`InterfaceError`, SQLSTATE `28000`).
    pub fn auth(message: impl Into<String>) -> Self {
        Self::new(Db2ErrorKind::Interface, message, Some("28000"), None, false)
    }

    /// Construct a programming/syntax error (`ProgrammingError`, SQLSTATE `42000`).
    pub fn programming(message: impl Into<String>) -> Self {
        Self::new(
            Db2ErrorKind::Programming,
            message,
            Some("42000"),
            None,
            false,
        )
    }

    /// Construct a data conversion/range error (`DataError`, SQLSTATE `22000`).
    pub fn data(message: impl Into<String>) -> Self {
        Self::new(Db2ErrorKind::Data, message, Some("22000"), None, false)
    }

    /// Construct a `NotFoundError` (SQLSTATE `02000`).
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(Db2ErrorKind::NotFound, message, Some("02000"), None, false)
    }

    /// Construct a `NotSupportedError` (SQLSTATE `0A000`).
    pub fn not_supported(message: impl Into<String>) -> Self {
        Self::new(
            Db2ErrorKind::NotSupported,
            message,
            Some("0A000"),
            None,
            false,
        )
    }

    /// Construct a query cancellation/timeout error (`QueryCancelledError`, SQLSTATE `57014`).
    pub fn cancelled(message: impl Into<String>) -> Self {
        Self::new(
            Db2ErrorKind::QueryCancelled,
            message,
            Some("57014"),
            None,
            false,
        )
    }

    /// Construct a transient connection failure (`ConnectionFailure`, SQLSTATE `08006`).
    pub fn connection_failure(message: impl Into<String>) -> Self {
        Self::new(
            Db2ErrorKind::ConnectionFailure,
            message,
            Some("08006"),
            None,
            true,
        )
    }

    /// Construct a transient pool exhaustion error (`PoolExhaustedError`, SQLSTATE `53300`).
    pub fn pool_exhausted(message: impl Into<String>) -> Self {
        Self::new(
            Db2ErrorKind::PoolExhausted,
            message,
            Some("53300"),
            None,
            true,
        )
    }

    /// Construct an internal driver/protocol error (`InternalError`, SQLSTATE `58004`).
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(Db2ErrorKind::Internal, message, Some("58004"), None, false)
    }
}

/// Classify a Db2 SQLSTATE and optional SQLCODE into `(Db2ErrorKind, is_transient)`.
pub fn classify_sqlstate(sqlstate: &str, sqlcode: Option<i64>) -> (Db2ErrorKind, bool) {
    match sqlcode {
        Some(-952) => return (Db2ErrorKind::QueryCancelled, false),
        Some(-911) => return (Db2ErrorKind::SerializationFailure, true),
        Some(-913) => return (Db2ErrorKind::Operational, true),
        Some(-30082) => return (Db2ErrorKind::Interface, false),
        _ => {}
    }

    let normalized = sqlstate.trim().to_ascii_uppercase();
    match normalized.as_str() {
        "40003" => return (Db2ErrorKind::SerializationFailure, true),
        "53300" => return (Db2ErrorKind::PoolExhausted, true),
        "57011" | "57019" | "57033" => return (Db2ErrorKind::Operational, true),
        _ => {}
    }

    match normalized.get(..2) {
        Some("02") => return (Db2ErrorKind::NotFound, false),
        Some("08") => return (Db2ErrorKind::ConnectionFailure, true),
        Some("28") => return (Db2ErrorKind::Interface, false),
        Some("58") => return (Db2ErrorKind::Internal, false),
        _ => {}
    }

    match classify_shared_sqlstate(&normalized) {
        SqlStateCategory::SerializationFailure if normalized == "40001" => {
            (Db2ErrorKind::SerializationFailure, true)
        }
        SqlStateCategory::QueryCancelled => (Db2ErrorKind::QueryCancelled, false),
        SqlStateCategory::NotSupported => (Db2ErrorKind::NotSupported, false),
        SqlStateCategory::Data => (Db2ErrorKind::Data, false),
        SqlStateCategory::Integrity => (Db2ErrorKind::Integrity, false),
        SqlStateCategory::Programming if normalized.starts_with("42") => {
            (Db2ErrorKind::Programming, false)
        }
        _ => (Db2ErrorKind::Database, false),
    }
}

impl From<justybase_db2::Db2Error> for Db2Error {
    fn from(err: justybase_db2::Db2Error) -> Self {
        let vendor_code = err.sql_code.map(i64::from);
        let message = err.to_string();
        match err.kind {
            justybase_db2::Db2ErrorKind::SqlServer
            | justybase_db2::Db2ErrorKind::ServerResponse => {
                let (kind, is_transient) =
                    classify_sqlstate(err.sql_state.as_deref().unwrap_or(""), vendor_code);
                Self {
                    kind,
                    message,
                    sqlstate: err.sql_state,
                    vendor_code,
                    is_transient,
                }
            }
            justybase_db2::Db2ErrorKind::InvalidConfiguration
            | justybase_db2::Db2ErrorKind::DatabaseNotFound => Self {
                kind: Db2ErrorKind::Interface,
                message,
                sqlstate: err.sql_state.or_else(|| Some("08000".to_string())),
                vendor_code,
                is_transient: false,
            },
            justybase_db2::Db2ErrorKind::AuthenticationFailed
            | justybase_db2::Db2ErrorKind::AuthorizationFailed => Self {
                kind: Db2ErrorKind::Interface,
                message,
                sqlstate: err.sql_state.or_else(|| Some("28000".to_string())),
                vendor_code,
                is_transient: false,
            },
            justybase_db2::Db2ErrorKind::Transport
            | justybase_db2::Db2ErrorKind::ConnectionClosed => Self {
                kind: Db2ErrorKind::ConnectionFailure,
                message,
                sqlstate: err.sql_state.or_else(|| Some("08006".to_string())),
                vendor_code,
                is_transient: true,
            },
            justybase_db2::Db2ErrorKind::ParameterConversion => Self {
                kind: Db2ErrorKind::Data,
                message,
                sqlstate: err.sql_state.or_else(|| Some("22000".to_string())),
                vendor_code,
                is_transient: false,
            },
            justybase_db2::Db2ErrorKind::PoolTimeout
            | justybase_db2::Db2ErrorKind::PoolExhausted => Self {
                kind: Db2ErrorKind::PoolExhausted,
                message,
                sqlstate: err.sql_state.or_else(|| Some("53300".to_string())),
                vendor_code,
                is_transient: true,
            },
            justybase_db2::Db2ErrorKind::Unsupported => Self {
                kind: Db2ErrorKind::NotSupported,
                message,
                sqlstate: err.sql_state.or_else(|| Some("0A000".to_string())),
                vendor_code,
                is_transient: false,
            },
            justybase_db2::Db2ErrorKind::Protocol
            | justybase_db2::Db2ErrorKind::ResourceLimit
            | justybase_db2::Db2ErrorKind::Other => Self {
                kind: Db2ErrorKind::Internal,
                message,
                sqlstate: err.sql_state.or_else(|| Some("58004".to_string())),
                vendor_code,
                is_transient: false,
            },
            _ => Self {
                kind: Db2ErrorKind::Internal,
                message,
                sqlstate: err.sql_state.or_else(|| Some("58004".to_string())),
                vendor_code,
                is_transient: false,
            },
        }
    }
}

impl From<justybase_db2::Db2BatchError> for Db2Error {
    fn from(err: justybase_db2::Db2BatchError) -> Self {
        Self::from(err.cause)
    }
}

impl From<BrokerError> for Db2Error {
    fn from(err: BrokerError) -> Self {
        match err {
            BrokerError::PoolExhausted => {
                Self::pool_exhausted("Db2 SHM connection lease pool exhausted")
            }
            other => Self::internal(other.to_string()),
        }
    }
}

impl From<std::io::Error> for Db2Error {
    fn from(err: std::io::Error) -> Self {
        let is_transient = matches!(
            err.kind(),
            std::io::ErrorKind::TimedOut
                | std::io::ErrorKind::ConnectionReset
                | std::io::ErrorKind::ConnectionAborted
                | std::io::ErrorKind::BrokenPipe
                | std::io::ErrorKind::Interrupted
        );
        Self::new(
            Db2ErrorKind::ConnectionFailure,
            err.to_string(),
            Some("08006"),
            None,
            is_transient,
        )
    }
}

/// Convert a [`Db2Error`] into its canonical Python `vertebra._vertebra` exception instance
/// populated with `.sqlstate`, `.vendor_code`, and `.is_transient`.
#[cfg(feature = "pyo3")]
pub fn db2_error_to_py(py: Python<'_>, err: Db2Error) -> PyErr {
    let types = match resolve_db_exceptions(py) {
        Ok(types) => types,
        Err(py_err) => return py_err,
    };
    let ty = err.kind.as_db_error_class().exception_type(types);
    instantiate_db_exc(
        py,
        ty,
        &err.message,
        err.sqlstate.as_deref(),
        err.vendor_code,
        err.is_transient,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_classify_sqlstate_matrix() {
        let cases = [
            ("02000", Db2ErrorKind::NotFound, false),
            ("08001", Db2ErrorKind::ConnectionFailure, true),
            ("0A000", Db2ErrorKind::NotSupported, false),
            ("22003", Db2ErrorKind::Data, false),
            ("23505", Db2ErrorKind::Integrity, false),
            ("28000", Db2ErrorKind::Interface, false),
            ("40001", Db2ErrorKind::SerializationFailure, true),
            ("40003", Db2ErrorKind::SerializationFailure, true),
            ("42601", Db2ErrorKind::Programming, false),
            ("53300", Db2ErrorKind::PoolExhausted, true),
            ("57014", Db2ErrorKind::QueryCancelled, false),
            ("57011", Db2ErrorKind::Operational, true),
            ("57019", Db2ErrorKind::Operational, true),
            ("57033", Db2ErrorKind::Operational, true),
            ("58004", Db2ErrorKind::Internal, false),
            ("99999", Db2ErrorKind::Database, false),
        ];
        for (state, expected_kind, expected_transient) in cases {
            assert_eq!(
                classify_sqlstate(state, None),
                (expected_kind, expected_transient),
                "unexpected classification for SQLSTATE {state}"
            );
        }
    }

    #[test]
    fn test_classify_sqlcode_overrides() {
        assert_eq!(
            classify_sqlstate("", Some(-911)),
            (Db2ErrorKind::SerializationFailure, true)
        );
        assert_eq!(
            classify_sqlstate("", Some(-913)),
            (Db2ErrorKind::Operational, true)
        );
        assert_eq!(
            classify_sqlstate("", Some(-952)),
            (Db2ErrorKind::QueryCancelled, false)
        );
        assert_eq!(
            classify_sqlstate("08001", Some(-30082)),
            (Db2ErrorKind::Interface, false)
        );
    }

    #[test]
    fn test_short_and_lowercase_sqlstate_safe() {
        assert_eq!(classify_sqlstate("", None), (Db2ErrorKind::Database, false));
        assert_eq!(
            classify_sqlstate("0", None),
            (Db2ErrorKind::Database, false)
        );
        assert_eq!(
            classify_sqlstate(" 0a000 ", None),
            (Db2ErrorKind::NotSupported, false)
        );
        assert_eq!(
            classify_sqlstate("  23505  ", None),
            (Db2ErrorKind::Integrity, false)
        );
    }

    #[test]
    fn test_upstream_error_kind_mapping() {
        let mut sql_err =
            justybase_db2::Db2Error::new(justybase_db2::Db2ErrorKind::SqlServer, "duplicate key");
        sql_err.sql_code = Some(-803);
        sql_err.sql_state = Some("23505".to_string());
        let mapped_sql = Db2Error::from(sql_err);
        assert_eq!(mapped_sql.kind, Db2ErrorKind::Integrity);
        assert_eq!(mapped_sql.sqlstate.as_deref(), Some("23505"));
        assert_eq!(mapped_sql.vendor_code, Some(-803));
        assert!(!mapped_sql.is_transient);

        let mut server_resp = justybase_db2::Db2Error::new(
            justybase_db2::Db2ErrorKind::ServerResponse,
            "interrupted",
        );
        server_resp.sql_code = Some(-952);
        let mapped_resp = Db2Error::from(server_resp);
        assert_eq!(mapped_resp.kind, Db2ErrorKind::QueryCancelled);
        assert_eq!(mapped_resp.vendor_code, Some(-952));

        let cases = [
            (
                justybase_db2::Db2ErrorKind::InvalidConfiguration,
                Db2ErrorKind::Interface,
                false,
            ),
            (
                justybase_db2::Db2ErrorKind::DatabaseNotFound,
                Db2ErrorKind::Interface,
                false,
            ),
            (
                justybase_db2::Db2ErrorKind::AuthenticationFailed,
                Db2ErrorKind::Interface,
                false,
            ),
            (
                justybase_db2::Db2ErrorKind::AuthorizationFailed,
                Db2ErrorKind::Interface,
                false,
            ),
            (
                justybase_db2::Db2ErrorKind::Transport,
                Db2ErrorKind::ConnectionFailure,
                true,
            ),
            (
                justybase_db2::Db2ErrorKind::ConnectionClosed,
                Db2ErrorKind::ConnectionFailure,
                true,
            ),
            (
                justybase_db2::Db2ErrorKind::ParameterConversion,
                Db2ErrorKind::Data,
                false,
            ),
            (
                justybase_db2::Db2ErrorKind::PoolTimeout,
                Db2ErrorKind::PoolExhausted,
                true,
            ),
            (
                justybase_db2::Db2ErrorKind::PoolExhausted,
                Db2ErrorKind::PoolExhausted,
                true,
            ),
            (
                justybase_db2::Db2ErrorKind::Unsupported,
                Db2ErrorKind::NotSupported,
                false,
            ),
            (
                justybase_db2::Db2ErrorKind::Protocol,
                Db2ErrorKind::Internal,
                false,
            ),
            (
                justybase_db2::Db2ErrorKind::ResourceLimit,
                Db2ErrorKind::Internal,
                false,
            ),
            (
                justybase_db2::Db2ErrorKind::Other,
                Db2ErrorKind::Internal,
                false,
            ),
        ];

        for (upstream_kind, expected_kind, expected_transient) in cases {
            let err = Db2Error::from(justybase_db2::Db2Error::new(upstream_kind, "upstream msg"));
            assert_eq!(
                (err.kind, err.is_transient),
                (expected_kind, expected_transient),
                "unexpected mapping for {upstream_kind:?}"
            );
        }
    }

    #[cfg(feature = "pyo3")]
    #[test]
    fn test_db2_error_to_py_sets_attributes() {
        Python::initialize();
        Python::attach(|py| {
            let all_kinds = [
                (Db2ErrorKind::Database, "DatabaseError"),
                (Db2ErrorKind::Interface, "InterfaceError"),
                (Db2ErrorKind::Data, "DataError"),
                (Db2ErrorKind::NotFound, "NotFoundError"),
                (Db2ErrorKind::Operational, "OperationalError"),
                (Db2ErrorKind::ConnectionFailure, "ConnectionFailure"),
                (Db2ErrorKind::PoolExhausted, "PoolExhaustedError"),
                (Db2ErrorKind::QueryCancelled, "QueryCancelledError"),
                (Db2ErrorKind::SerializationFailure, "SerializationFailure"),
                (Db2ErrorKind::Integrity, "IntegrityError"),
                (Db2ErrorKind::Internal, "InternalError"),
                (Db2ErrorKind::Programming, "ProgrammingError"),
                (Db2ErrorKind::NotSupported, "NotSupportedError"),
            ];

            for (kind, expected_name) in all_kinds {
                let err = Db2Error::new(kind, "db2 boom", Some("40001"), Some(-911), true);
                let py_err = db2_error_to_py(py, err);
                let val = py_err.value(py);
                let type_name = val.get_type().name().expect("type name").to_string();
                assert_eq!(type_name, expected_name);
                assert_eq!(
                    val.getattr("sqlstate")
                        .expect("sqlstate")
                        .extract::<String>()
                        .expect("str"),
                    "40001"
                );
                assert_eq!(
                    val.getattr("vendor_code")
                        .expect("vendor_code")
                        .extract::<i64>()
                        .expect("i64"),
                    -911
                );
                assert!(
                    val.getattr("is_transient")
                        .expect("is_transient")
                        .extract::<bool>()
                        .expect("bool")
                );
            }
        });
    }

    #[test]
    fn test_io_error_transience() {
        for kind in [
            std::io::ErrorKind::TimedOut,
            std::io::ErrorKind::ConnectionReset,
            std::io::ErrorKind::ConnectionAborted,
            std::io::ErrorKind::BrokenPipe,
            std::io::ErrorKind::Interrupted,
        ] {
            let err = Db2Error::from(std::io::Error::new(kind, "transient io"));
            assert_eq!(err.kind, Db2ErrorKind::ConnectionFailure);
            assert!(err.is_transient, "{kind:?} should be transient");
        }
        let non_transient = Db2Error::from(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "denied",
        ));
        assert_eq!(non_transient.kind, Db2ErrorKind::ConnectionFailure);
        assert!(!non_transient.is_transient);
    }
}
