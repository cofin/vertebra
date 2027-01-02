//! Per-connection Rust worker thread, completion bridge, and out-of-band `break_execution()` cancellation.

#[cfg(feature = "pyo3")]
mod extract;
#[cfg(feature = "pyo3")]
mod py;
mod sql_facts;
mod worker;

#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
#[cfg(feature = "pyo3")]
use pyo3::types::{PyAny, PyDict, PyTuple};

#[cfg(feature = "pyo3")]
pub(crate) use extract::{
    build_raw_oracle_options, extract_bind_args, extract_bind_seq, extract_oracle_arrow_input,
    extract_out_bind_spec, extract_pipeline_ops,
};
#[cfg(feature = "pyo3")]
pub(crate) use py::encode_oracle_wire_reply;
#[cfg(feature = "pyo3")]
pub use py::{AsyncOracleClient, OraclePipelineOutcome, SyncOracleClient};
pub use sql_facts::validate_savepoint_identifier;
#[cfg(feature = "pyo3")]
pub(crate) use sql_facts::{StatementFacts, StatementKind, statement_facts};
pub use worker::{OracleBreakHandle, OracleWorkerHandle, WorkerCommand, WorkerReply};

use crate::errors::OracleError;
#[cfg(feature = "pyo3")]
use crate::types::OracleQueryResult;
use crate::types::{OracleCellValue, OracleColumn};

/// Attribute name used to attach `vertebra.db.adapters.oracle._native`'s `AsyncCompletionQueue` drainer to an `asyncio` event loop.
#[cfg(feature = "pyo3")]
pub const ORACLE_COMPLETION_DRAINER_ATTR: &str = "_vertebra_oracle_completion_drainer";

/// Capability constant indicating whether `oracledb` exposes non-blocking TTC wire pipelining (`false` on `=26.0.0-beta.5`).
pub const ORACLESQL_NATIVE_TTC_PIPELINE_SUPPORTED: bool = false;

/// Owned bind parameter collection lowered on the caller thread before worker dispatch.
#[derive(Clone, Debug)]
pub enum BindArgs {
    Positional(Vec<OracleCellValue>),
    Named(Vec<(String, OracleCellValue)>),
}

impl Default for BindArgs {
    fn default() -> Self {
        Self::Positional(Vec::new())
    }
}

/// Owned output bind declaration for `DML RETURNING INTO` or PL/SQL `OUT` binds.
#[derive(Clone, Debug, Default)]
pub enum OutBindSpec {
    #[default]
    None,
    Positional(Vec<String>),
    Named(Vec<(String, String)>),
}

/// Owned output bind values returned from a worker execution.
#[derive(Clone, Debug, Default)]
pub enum OutBindsPayload {
    #[default]
    None,
    Positional(Vec<OracleCellValue>),
    Named(Vec<(String, OracleCellValue)>),
}

#[cfg(feature = "pyo3")]
impl OutBindsPayload {
    fn into_py_object(
        self,
        py: Python<'_>,
        fetch_decimals: bool,
    ) -> Result<Option<Py<PyAny>>, OracleError> {
        match self {
            Self::None => Ok(None),
            Self::Positional(vals) => {
                let mut py_vals = Vec::with_capacity(vals.len());
                for v in vals {
                    py_vals.push(v.into_py_object(py, fetch_decimals)?);
                }
                let tup = PyTuple::new(py, py_vals)
                    .map_err(|e| OracleError::data_error(e.to_string()))?;
                Ok(Some(tup.into_any().unbind()))
            }
            Self::Named(pairs) => {
                let dict = PyDict::new(py);
                for (k, v) in pairs {
                    let py_val = v.into_py_object(py, fetch_decimals)?;
                    dict.set_item(k, py_val)
                        .map_err(|e| OracleError::data_error(e.to_string()))?;
                }
                Ok(Some(dict.into_any().unbind()))
            }
        }
    }
}

/// Owned worker query/DML result transferable across threads without holding the GIL.
#[derive(Clone, Debug)]
pub struct WorkerQueryOutcome {
    pub columns: Vec<OracleColumn>,
    pub rows: Vec<Vec<OracleCellValue>>,
    pub rowcount: usize,
    pub out_binds: OutBindsPayload,
    pub lastrowid: Option<String>,
    pub fetch_decimals: bool,
}

#[cfg(feature = "pyo3")]
impl WorkerQueryOutcome {
    fn into_py_query_result(self, py: Python<'_>) -> PyResult<OracleQueryResult> {
        let mut py_cols = Vec::with_capacity(self.columns.len());
        for col in self.columns {
            py_cols.push(Py::new(py, col)?);
        }
        let mut py_rows = Vec::with_capacity(self.rows.len());
        for row in self.rows {
            let mut cells = Vec::with_capacity(row.len());
            for cell in row {
                cells.push(
                    cell.into_py_object(py, self.fetch_decimals)
                        .map_err(|e| e.to_py_err(py))?,
                );
            }
            let tup = PyTuple::new(py, cells)?;
            py_rows.push(tup.unbind());
        }
        let out_binds = self
            .out_binds
            .into_py_object(py, self.fetch_decimals)
            .map_err(|e| e.to_py_err(py))?;
        Ok(OracleQueryResult {
            columns: py_cols,
            rows: py_rows,
            rowcount: self.rowcount,
            lastrowid: self.lastrowid,
            out_binds,
        })
    }
}

#[derive(Clone, Debug)]
pub struct PipelineOpSpec {
    pub sql: String,
    pub params: BindArgs,
    pub returns_rows: Option<bool>,
    pub fetch_decimals: bool,
    pub lowercase_column_names: bool,
}

#[derive(Clone, Debug)]
pub enum WorkerPipelineStepOutcome {
    Completed(WorkerQueryOutcome),
    Error(OracleError),
    Skipped,
}

#[cfg(feature = "pyo3")]
impl WorkerPipelineStepOutcome {
    fn into_py_outcome(self, py: Python<'_>) -> PyResult<OraclePipelineOutcome> {
        match self {
            Self::Completed(outcome) => {
                let qres = outcome.into_py_query_result(py)?;
                Ok(OraclePipelineOutcome {
                    status: "completed".to_owned(),
                    result: Some(Py::new(py, qres)?),
                    error: None,
                })
            }
            Self::Error(err) => {
                let py_err = err.to_py_err(py);
                let exc_obj = py_err.value(py).clone().into_any().unbind();
                Ok(OraclePipelineOutcome {
                    status: "error".to_owned(),
                    result: None,
                    error: Some(exc_obj),
                })
            }
            Self::Skipped => Ok(OraclePipelineOutcome {
                status: "skipped".to_owned(),
                result: None,
                error: None,
            }),
        }
    }
}
