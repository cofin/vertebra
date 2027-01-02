//! Structured PostgreSQL error categories, SQLSTATE retention, and diagnostic redaction.

use std::fmt;

pub use vertebra_db::postgres::PgCodecError;

#[cfg(feature = "pyo3")]
use pyo3::exceptions::PyOSError;
#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
#[cfg(feature = "pyo3")]
use pyo3::types::{PyTuple, PyType};
#[cfg(feature = "pyo3")]
use vertebra_db::errors::classify_sqlstate;
#[cfg(feature = "pyo3")]
use vertebra_db::py_errors::{
    DbPyExceptionTypes, instantiate_db_exc_str_vendor, resolve_db_exceptions,
};

/// Sanitized PostgreSQL backend `ErrorResponse` record retaining 5-byte ASCII SQLSTATE and raw diagnostics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerError {
    pub severity: String,
    pub sqlstate: String,
    pub message: String,
    pub diagnostics: Vec<(u8, String)>,
}

impl ServerError {
    /// Look up a specific PostgreSQL `ErrorResponse` field byte (e.g. `b'D'` for detail, `b'n'` for constraint).
    pub fn diagnostic(&self, tag: u8) -> Option<&str> {
        self.diagnostics
            .iter()
            .find_map(|(k, v)| (*k == tag).then_some(v.as_str()))
    }
}

impl fmt::Display for ServerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({}): {}", self.severity, self.sqlstate, self.message)
    }
}

/// Canonical error categories emitted by `vertebra-postgres`.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum PostgresError {
    #[error("invalid PostgreSQL configuration: {0}")]
    Config(String),
    #[error("PostgreSQL interface error: {0}")]
    Interface(String),
    #[error("PostgreSQL data error: {0}")]
    Data(String),
    #[error("Arrow stream producer error: {0}")]
    StreamProducer(String),
    #[error("PostgreSQL operational error: {0}")]
    Operational(String),
    #[error("PostgreSQL connection pool exhausted: {0}")]
    PoolExhausted(String),
    #[error("PostgreSQL authentication error: {0}")]
    Auth(String),
    #[error("unsupported PostgreSQL authentication: {0}")]
    UnsupportedAuth(String),
    #[error("unsupported PostgreSQL feature: {0}")]
    UnsupportedFeature(String),
    #[error("PostgreSQL transport error: {0}")]
    Transport(String),
    #[error("PostgreSQL protocol error: {0}")]
    Protocol(String),
    #[error("{0}")]
    Server(ServerError),
    #[error("{source}")]
    AfterCompletion {
        #[source]
        source: Box<PostgresError>,
        completed_result: crate::result::QueryResult,
    },
    #[error("pipeline validation failed at operation {failing_index}: {source}")]
    PipelineValidation {
        #[source]
        source: Box<PostgresError>,
        failing_index: usize,
    },
    #[error("pipeline failed at operation {}: {}", .0.failing_index, .0.first_error)]
    PipelineAborted(Box<crate::pipeline::PipelineFailure>),
}

impl From<PgCodecError> for PostgresError {
    fn from(err: PgCodecError) -> Self {
        match err {
            PgCodecError::Data(msg) => Self::Data(msg),
            PgCodecError::Protocol(msg) => Self::Protocol(msg),
        }
    }
}

impl PostgresError {
    /// Construct a [`PostgresError::Server`] after validating that `sqlstate` is an exact 5-byte ASCII alphanumeric code.
    pub fn server(
        severity: impl Into<String>,
        sqlstate: &str,
        message: impl Into<String>,
        diagnostics: Vec<(u8, String)>,
    ) -> Result<Self, Self> {
        if sqlstate.len() != 5 || !sqlstate.bytes().all(|b| b.is_ascii_alphanumeric()) {
            return Err(Self::Protocol(format!(
                "invalid 5-byte ASCII SQLSTATE code `{sqlstate}`"
            )));
        }
        Ok(Self::Server(ServerError {
            severity: severity.into(),
            sqlstate: sqlstate.to_owned(),
            message: message.into(),
            diagnostics,
        }))
    }

    /// Return the 5-character SQLSTATE code when this error originated from a server `ErrorResponse`.
    pub fn sqlstate(&self) -> Option<&str> {
        match self {
            Self::Server(err) => Some(err.sqlstate.as_str()),
            Self::AfterCompletion { source, .. } | Self::PipelineValidation { source, .. } => {
                source.sqlstate()
            }
            Self::PipelineAborted(fail) => fail.first_error.sqlstate(),
            _ => None,
        }
    }

    /// Return `true` when this error represents a transient transport, pool, or server condition.
    pub fn is_transient(&self) -> bool {
        match self {
            Self::Transport(_) | Self::PoolExhausted(_) => true,
            Self::Server(err) => {
                err.sqlstate == "40001"
                    || err.sqlstate == "40P01"
                    || (err.sqlstate.starts_with("08") && err.sqlstate != "08P01")
                    || err.sqlstate == "53300"
                    || err.sqlstate.starts_with("57P")
            }
            Self::AfterCompletion { source, .. } | Self::PipelineValidation { source, .. } => {
                source.is_transient()
            }
            Self::PipelineAborted(fail) => fail.first_error.is_transient(),
            _ => false,
        }
    }
}

#[cfg(feature = "pyo3")]
pub(crate) fn resolve_py_exceptions(py: Python<'_>) -> PyResult<&'static DbPyExceptionTypes> {
    resolve_db_exceptions(py)
}

#[cfg(feature = "pyo3")]
pub(crate) fn instantiate_exc(
    py: Python<'_>,
    ty: &Py<PyType>,
    message: &str,
    sqlstate: Option<&str>,
    is_transient: bool,
) -> PyErr {
    let err = instantiate_db_exc_str_vendor(py, ty, message, sqlstate, sqlstate, is_transient);
    let _ = err
        .value(py)
        .setattr(pyo3::intern!(py, "completed_result"), py.None());
    err
}

#[cfg(feature = "pyo3")]
fn attach_server_diagnostics(py: Python<'_>, inst: &Bound<'_, PyAny>, srv: &ServerError) {
    let _ = inst.setattr(pyo3::intern!(py, "severity"), srv.severity.as_str());
    let set_opt = |attr: &Bound<'_, pyo3::types::PyString>, tag: u8| {
        if let Some(val) = srv.diagnostic(tag) {
            let _ = inst.setattr(attr, val);
        } else {
            let _ = inst.setattr(attr, py.None());
        }
    };
    set_opt(pyo3::intern!(py, "detail"), b'D');
    set_opt(pyo3::intern!(py, "hint"), b'H');
    set_opt(pyo3::intern!(py, "schema_name"), b's');
    set_opt(pyo3::intern!(py, "table_name"), b't');
    set_opt(pyo3::intern!(py, "column_name"), b'c');
    set_opt(pyo3::intern!(py, "datatype_name"), b'd');
    set_opt(pyo3::intern!(py, "constraint_name"), b'n');
    set_opt(pyo3::intern!(py, "where_context"), b'W');
    let position_attr = pyo3::intern!(py, "position");
    if let Some(pos_str) = srv.diagnostic(b'P') {
        if let Ok(pos_int) = pos_str.parse::<i32>() {
            let _ = inst.setattr(position_attr, pos_int);
        } else {
            let _ = inst.setattr(position_attr, pos_str);
        }
    } else {
        let _ = inst.setattr(position_attr, py.None());
    }
}

/// Convert a [`PostgresError`] into a canonical `vertebra._vertebra` Python exception.
#[cfg(feature = "pyo3")]
pub fn postgres_error_to_py(py: Python<'_>, err: PostgresError) -> PyErr {
    let types = match resolve_py_exceptions(py) {
        Ok(types) => types,
        Err(import_err) => return import_err,
    };
    let transient = err.is_transient();
    match err {
        PostgresError::Config(msg) => {
            instantiate_exc(py, &types.improper_configuration, &msg, None, transient)
        }
        PostgresError::Interface(msg) => {
            instantiate_exc(py, &types.interface, &msg, None, transient)
        }
        PostgresError::Data(msg) => instantiate_exc(py, &types.data, &msg, None, transient),
        PostgresError::StreamProducer(msg) => PyOSError::new_err(msg),
        PostgresError::Operational(msg) => {
            instantiate_exc(py, &types.operational, &msg, None, transient)
        }
        PostgresError::PoolExhausted(msg) => {
            instantiate_exc(py, &types.pool_exhausted, &msg, None, true)
        }
        PostgresError::UnsupportedAuth(msg) | PostgresError::UnsupportedFeature(msg) => {
            instantiate_exc(py, &types.not_supported, &msg, None, transient)
        }
        PostgresError::Transport(msg) => {
            instantiate_exc(py, &types.connection_failure, &msg, None, transient)
        }
        PostgresError::Protocol(msg) => {
            instantiate_exc(py, &types.connection_failure, &msg, None, transient)
        }
        PostgresError::Auth(msg) => {
            let py_err = instantiate_exc(py, &types.google_cloud_auth, &msg, None, transient);
            let _ = py_err.value(py).setattr(pyo3::intern!(py, "message"), msg);
            py_err
        }
        PostgresError::Server(srv) => {
            let code = srv.sqlstate.as_str();
            let target_ty = classify_sqlstate(code).exception_type(types);
            let py_err = instantiate_exc(py, target_ty, &srv.message, Some(code), transient);
            attach_server_diagnostics(py, py_err.value(py), &srv);
            py_err
        }
        PostgresError::AfterCompletion {
            source,
            completed_result,
        } => {
            let py_err = postgres_error_to_py(py, *source);
            if let Ok(py_res) = crate::python_values::query_result_to_python(py, &completed_result)
            {
                let _ = py_err
                    .value(py)
                    .setattr(pyo3::intern!(py, "completed_result"), py_res);
            }
            py_err
        }
        PostgresError::PipelineValidation {
            source,
            failing_index,
        } => {
            let py_err = postgres_error_to_py(py, *source);
            let _ = py_err
                .value(py)
                .setattr(pyo3::intern!(py, "outcomes"), PyTuple::empty(py));
            let _ = py_err
                .value(py)
                .setattr(pyo3::intern!(py, "failing_index"), failing_index);
            py_err
        }
        PostgresError::PipelineAborted(failure) => {
            let PipelineAbortedParts {
                first_error,
                failing_index,
                outcomes,
            } = PipelineAbortedParts::from(*failure);
            let py_err = postgres_error_to_py(py, first_error);
            if let Ok(py_outcomes) =
                crate::python_values::pipeline_outcomes_to_python(py, &outcomes)
            {
                let _ = py_err
                    .value(py)
                    .setattr(pyo3::intern!(py, "outcomes"), py_outcomes);
            } else {
                let _ = py_err
                    .value(py)
                    .setattr(pyo3::intern!(py, "outcomes"), PyTuple::empty(py));
            }
            let _ = py_err
                .value(py)
                .setattr(pyo3::intern!(py, "failing_index"), failing_index);
            py_err
        }
    }
}

#[cfg(feature = "pyo3")]
struct PipelineAbortedParts {
    first_error: PostgresError,
    failing_index: usize,
    outcomes: Vec<crate::pipeline::PipelineOutcome>,
}

#[cfg(feature = "pyo3")]
impl From<crate::pipeline::PipelineFailure> for PipelineAbortedParts {
    fn from(f: crate::pipeline::PipelineFailure) -> Self {
        Self {
            first_error: f.first_error,
            failing_index: f.failing_index,
            outcomes: f.outcomes,
        }
    }
}
