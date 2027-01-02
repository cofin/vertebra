//! Asynchronous PEP 249 cursor (`AsyncSnowflakeCursor`) backed by `SnowflakeClient`.

use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};

use pyo3::exceptions::PyStopAsyncIteration;
use pyo3::prelude::*;
use pyo3::types::PyDict;
use vertebra_db::py_async::{
    ReadyAwaitable, TaskAwaitable, ready_err, ready_ok, spawn_rust_db_task_with_attr_and_cancel,
};
use vertebra_db::py_cursor::{
    BufferedExecutingGuard, impl_async_buffered_cursor_methods, lock_state,
};

use crate::SNOWFLAKE_COMPLETION_DRAINER_ATTR;
use crate::async_client::spawn_cancel_request;
use crate::client::{RequestCancelContext, SnowflakeClient};
use crate::codec::{SnowflakeQueryOptions, SnowflakeQueryResult};
use crate::cursor::{
    CursorState, resolve_executemany_params, resolve_params_json, run_executemany_statements,
};
use crate::errors::{SnowflakeError, snowflake_error_to_py};

/// Asynchronous PEP 249 cursor backed by a native Snowflake client.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        name = "AsyncSnowflakeCursor",
        module = "vertebra.db.adapters.snowflake._native",
        frozen,
        immutable_type,
        freelist = 128
    )
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(
        name = "AsyncSnowflakeCursor",
        module = "vertebra.db.adapters.snowflake._native",
        frozen,
        immutable_type
    )
)]
pub struct AsyncSnowflakeCursor {
    client: Arc<SnowflakeClient>,
    opts: SnowflakeQueryOptions,
    param_encoder: Option<Py<PyAny>>,
    state: Arc<Mutex<CursorState>>,
    executing: Arc<AtomicBool>,
}

impl AsyncSnowflakeCursor {
    pub(crate) fn new(
        client: Arc<SnowflakeClient>,
        opts: SnowflakeQueryOptions,
        param_encoder: Option<Py<PyAny>>,
    ) -> Self {
        Self {
            client,
            opts,
            param_encoder,
            state: Arc::new(Mutex::new(CursorState::new())),
            executing: Arc::new(AtomicBool::new(false)),
        }
    }
}

impl_async_buffered_cursor_methods!(AsyncSnowflakeCursor, state, {
    #[getter]
    fn query_metadata(&self, py: Python<'_>) -> Option<Py<PyDict>> {
        lock_state(&self.state)
            .query_metadata
            .as_ref()
            .map(|m| m.clone_ref(py))
    }

    #[getter]
    fn statement_handle(&self) -> Option<String> {
        lock_state(&self.state).statement_handle.clone()
    }

    #[getter]
    fn closed(&self) -> bool {
        lock_state(&self.state).closed
    }

    #[pyo3(signature = (sql, params=None))]
    fn execute<'py>(
        slf: &Bound<'py, Self>,
        sql: &str,
        params: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let py = slf.py();
        let this = slf.get();
        lock_state(&this.state).ensure_open(py)?;
        let guard = BufferedExecutingGuard::try_acquire(py, &this.state, &this.executing)?;
        let (resolved_sql, encoded_params) =
            resolve_params_json(py, sql, params, this.param_encoder.as_ref())?;
        let client = Arc::clone(&this.client);
        let cancel_client = Arc::clone(&this.client);
        let cancel_ctx = Arc::new(RequestCancelContext::new());
        let fut_cancel = Arc::clone(&cancel_ctx);
        let mut exec_opts = this.opts.clone();
        exec_opts.parameters = encoded_params;
        let cursor = slf.clone().unbind();

        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move {
                match client
                    .execute_statement_with_cancel(&resolved_sql, &exec_opts, Some(fut_cancel))
                    .await
                {
                    Ok(res) => Ok((res, guard)),
                    Err(err) => Err((err, guard)),
                }
            },
            move |py, (res, guard): (SnowflakeQueryResult, BufferedExecutingGuard<CursorState>)| {
                guard.settle_with(|state| {
                    if state.closed {
                        state.clear_result();
                        Ok(())
                    } else {
                        state.store_query_result(py, &res)
                    }
                })?;
                Ok(cursor.into_any())
            },
            |py, (err, guard): (SnowflakeError, BufferedExecutingGuard<CursorState>)| {
                guard.clear_and_settle();
                snowflake_error_to_py(py, err)
            },
            spawn_cancel_request(cancel_client, cancel_ctx),
            SNOWFLAKE_COMPLETION_DRAINER_ATTR,
        )
    }

    fn executemany<'py>(
        slf: &Bound<'py, Self>,
        sql: &str,
        seq_of_params: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let py = slf.py();
        let this = slf.get();
        lock_state(&this.state).ensure_open(py)?;
        let guard = BufferedExecutingGuard::try_acquire(py, &this.state, &this.executing)?;
        let statements =
            resolve_executemany_params(py, sql, seq_of_params, this.param_encoder.as_ref())?;
        let client = Arc::clone(&this.client);
        let cancel_client = Arc::clone(&this.client);
        let cancel_ctx = Arc::new(RequestCancelContext::new());
        let fut_cancel = Arc::clone(&cancel_ctx);
        let base_opts = this.opts.clone();
        let cursor = slf.clone().unbind();

        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move {
                if statements.is_empty() {
                    return Ok(((0_i64, None), guard));
                }
                match run_executemany_statements(client, base_opts, statements, Some(fut_cancel))
                    .await
                {
                    Ok(outcome) => Ok((outcome, guard)),
                    Err(err) => Err((err, guard)),
                }
            },
            move |py,
                  ((total, last_result), guard): (
                (i64, Option<SnowflakeQueryResult>),
                BufferedExecutingGuard<CursorState>,
            )| {
                guard.settle_with(|state| {
                    if state.closed {
                        state.clear_result();
                        Ok(())
                    } else {
                        state.store_executemany_result(py, total, last_result.as_ref())
                    }
                })?;
                Ok(cursor.into_any())
            },
            |py, (err, guard): (SnowflakeError, BufferedExecutingGuard<CursorState>)| {
                guard.clear_and_settle();
                snowflake_error_to_py(py, err)
            },
            spawn_cancel_request(cancel_client, cancel_ctx),
            SNOWFLAKE_COMPLETION_DRAINER_ATTR,
        )
    }

    fn cancel<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, TaskAwaitable>> {
        let client = Arc::clone(&self.client);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move { client.cancel_statement(None).await },
            |py, ()| Ok(py.None()),
            snowflake_error_to_py,
            || {},
            SNOWFLAKE_COMPLETION_DRAINER_ATTR,
        )
    }

    fn setinputsizes(&self, sizes: &Bound<'_, PyAny>) {
        let _ = sizes;
    }

    #[pyo3(signature = (size, column=None))]
    fn setoutputsize(&self, size: i64, column: Option<i64>) {
        let _ = (size, column);
    }

    fn __aiter__<'py>(slf: Bound<'py, Self>) -> Bound<'py, Self> {
        slf
    }

    fn __anext__(&self, py: Python<'_>) -> PyResult<Py<ReadyAwaitable>> {
        match lock_state(&self.state).fetchone(py) {
            Ok(Some(row)) => ready_ok(py, row.into_any()),
            Ok(None) => ready_err(py, PyStopAsyncIteration::new_err(())),
            Err(err) => ready_err(py, err),
        }
    }
});

/// Register `AsyncSnowflakeCursor` on `vertebra.db.adapters.snowflake._native`.
pub(crate) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<AsyncSnowflakeCursor>()?;
    Ok(())
}
