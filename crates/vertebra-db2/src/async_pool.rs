//! Asynchronous PyO3 `AsyncDB2Pool` wrapping [`Db2PoolCore`] on `DB2_COMPLETION_DRAINER_ATTR`.

use std::sync::Arc;

use pyo3::prelude::*;
use pyo3::types::PyDict;
use vertebra_db::py_async::{
    ReadyAwaitable, WireResult, construct_py_arrow_delivery, ready_err, ready_ok,
    spawn_rust_db_task_with_attr,
};
use vertebra_db::wire_encode::{WireOutputFormat, WireQuery};

use crate::async_client::{AsyncDB2ArrowStream, AsyncDB2Client};
use crate::cursor::DB2_COMPLETION_DRAINER_ATTR;
use crate::errors::{Db2Error, db2_error_to_py};
use crate::pool::{Db2PoolCore, Db2PoolSettings};
use crate::py_codecs::extract_py_params;
use crate::py_common::{
    Db2ClientCore, build_config_from_kwargs, dml_pair_to_py, encode_db2_wire, outcome_to_dicts,
    outcome_to_first_scalar, outcome_to_rows_and_names, raw_status,
};
use crate::runner::Db2StatementRunner;
use crate::streaming::{Db2OwnedConn, open_arrow_batch_stream, run_to_arrow};

/// Asynchronous bounded IBM Db2 connection pool (`vertebra.db.adapters.db2._native.AsyncDB2Pool`).
#[pyclass(module = "vertebra.db.adapters.db2._native", frozen, immutable_type)]
pub struct AsyncDB2Pool {
    pool: Db2PoolCore,
}

impl AsyncDB2Pool {
    fn check_open(&self) -> Result<(), Db2Error> {
        if self.pool.metrics().closed {
            return Err(Db2Error::config("pool is closed"));
        }
        Ok(())
    }

    fn fetch_wire(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
        query: WireQuery,
    ) -> PyResult<Py<PyAny>> {
        let status = match raw_status(status) {
            Ok(status) => status,
            Err(err) => return ready_err(py, err).map(Py::into_any),
        };
        if let Err(err) = self.check_open() {
            return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any);
        }
        let bound = match extract_py_params(py, params) {
            Ok(p) => p,
            Err(err) => return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any),
        };
        let pool = self.pool.clone();
        let sql_owned = sql.to_string();
        let aw = spawn_rust_db_task_with_attr(
            py,
            async move {
                let mut conn = pool.acquire().await?;
                let res = Db2StatementRunner::run_statement_materializing_lobs(
                    &mut conn, &sql_owned, &bound, false,
                )
                .await;
                conn.return_to_pool().await;
                res.map(|outcome| encode_db2_wire(&outcome, query))
            },
            move |py, encoded: WireResult| encoded.into_response(py, status),
            db2_error_to_py,
            DB2_COMPLETION_DRAINER_ATTR,
        )?;
        Ok(Py::new(py, aw)?.into_any())
    }
}

#[pymethods]
impl AsyncDB2Pool {
    #[new]
    #[pyo3(
        signature = (dsn = None, **kwargs),
        text_signature = "(dsn=None, *, host=None, port=None, database=None, user=None, password=None, application_name=None, current_schema=None, security=None, secmec=None, tls_enabled=None, tls_profile=None, trust_server_certificate=None, ca_pem=None, server_name=None, krb_token=None, krb_principal=None, token_provider=None, connect_timeout_ms=None, query_timeout_ms=None, pool_min_size=None, pool_max_size=None, statement_cache_capacity=None, fetch_batch_size=None, lob_chunk_size=None, enable_lowercase_column_names=None)"
    )]
    fn new(
        py: Python<'_>,
        dsn: Option<&str>,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<Self> {
        let cfg = build_config_from_kwargs(dsn, kwargs).map_err(|e| db2_error_to_py(py, e))?;
        let settings = Db2PoolSettings::from_config(&cfg);
        let pool = Db2PoolCore::new(cfg, settings).map_err(|e| db2_error_to_py(py, e))?;
        Ok(Self { pool })
    }

    #[getter]
    fn min_size(&self) -> u32 {
        self.pool.metrics().min_size
    }

    #[getter]
    fn max_size(&self) -> u32 {
        self.pool.metrics().max_size
    }

    #[getter]
    fn size(&self) -> u32 {
        self.pool.metrics().total_size
    }

    #[getter]
    fn idle_size(&self) -> u32 {
        self.pool.metrics().idle_size
    }

    #[getter]
    fn borrowed_size(&self) -> u32 {
        self.pool.metrics().borrowed_size
    }

    #[getter]
    fn closed(&self) -> bool {
        self.pool.metrics().closed
    }

    fn acquire(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        if let Err(err) = self.check_open() {
            return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any);
        }
        let pool = self.pool.clone();
        let config = Arc::clone(self.pool.config());
        let secrets = Arc::clone(self.pool.secrets());
        let aw = spawn_rust_db_task_with_attr(
            py,
            async move { pool.acquire().await },
            move |py, pooled| {
                let core = Db2ClientCore::from_pooled(config, secrets, pooled);
                Ok(Py::new(py, AsyncDB2Client::from_core(core))?.into_any())
            },
            db2_error_to_py,
            DB2_COMPLETION_DRAINER_ATTR,
        )?;
        Ok(Py::new(py, aw)?.into_any())
    }

    fn release(&self, py: Python<'_>, client: &AsyncDB2Client) -> PyResult<Py<PyAny>> {
        client.core().lease.release(py);
        let core = Arc::clone(client.core());
        let aw = spawn_rust_db_task_with_attr(
            py,
            core.close_async(),
            |py, ()| Ok(py.None()),
            db2_error_to_py,
            DB2_COMPLETION_DRAINER_ATTR,
        )?;
        Ok(Py::new(py, aw)?.into_any())
    }

    fn close(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        if self.pool.metrics().closed {
            return ready_ok(py, py.None()).map(Py::into_any);
        }
        let pool = self.pool.clone();
        let aw = spawn_rust_db_task_with_attr(
            py,
            async move {
                pool.close().await;
                Ok::<(), Db2Error>(())
            },
            |py, ()| Ok(py.None()),
            db2_error_to_py,
            DB2_COMPLETION_DRAINER_ATTR,
        )?;
        Ok(Py::new(py, aw)?.into_any())
    }

    #[pyo3(signature = (sql, params = None, *, list_names = false))]
    fn fetch_rows(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        list_names: bool,
    ) -> PyResult<Py<PyAny>> {
        if let Err(err) = self.check_open() {
            return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any);
        }
        let bound = match extract_py_params(py, params) {
            Ok(p) => p,
            Err(err) => return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any),
        };
        let pool = self.pool.clone();
        let sql_owned = sql.to_string();
        let aw = spawn_rust_db_task_with_attr(
            py,
            async move {
                let mut conn = pool.acquire().await?;
                let res =
                    Db2StatementRunner::run_statement(&mut conn, &sql_owned, &bound, false).await;
                conn.return_to_pool().await;
                res
            },
            move |py, outcome| outcome_to_rows_and_names(py, &outcome, list_names),
            db2_error_to_py,
            DB2_COMPLETION_DRAINER_ATTR,
        )?;
        Ok(Py::new(py, aw)?.into_any())
    }

    #[pyo3(signature = (sql, params = None, *, status = 200))]
    fn fetch_json_bytes(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
    ) -> PyResult<Py<PyAny>> {
        self.fetch_wire(
            py,
            sql,
            params,
            status,
            WireQuery::Rows(WireOutputFormat::JsonBytes),
        )
    }

    #[pyo3(signature = (sql, params = None, *, status = 200))]
    fn fetch_msgpack_bytes(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
    ) -> PyResult<Py<PyAny>> {
        self.fetch_wire(
            py,
            sql,
            params,
            status,
            WireQuery::Rows(WireOutputFormat::MsgPackBytes),
        )
    }

    #[pyo3(signature = (sql, params = None, *, status = 200))]
    fn fetch_raw_json_value(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
    ) -> PyResult<Py<PyAny>> {
        self.fetch_wire(py, sql, params, status, WireQuery::JsonValue)
    }

    #[pyo3(signature = (sql, params = None))]
    fn fetch_dicts(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        if let Err(err) = self.check_open() {
            return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any);
        }
        let bound = match extract_py_params(py, params) {
            Ok(p) => p,
            Err(err) => return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any),
        };
        let pool = self.pool.clone();
        let sql_owned = sql.to_string();
        let aw = spawn_rust_db_task_with_attr(
            py,
            async move {
                let mut conn = pool.acquire().await?;
                let res =
                    Db2StatementRunner::run_statement(&mut conn, &sql_owned, &bound, false).await;
                conn.return_to_pool().await;
                res
            },
            |py, outcome| outcome_to_dicts(py, &outcome),
            db2_error_to_py,
            DB2_COMPLETION_DRAINER_ATTR,
        )?;
        Ok(Py::new(py, aw)?.into_any())
    }

    #[pyo3(signature = (sql, params = None))]
    fn fetch_value(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        if let Err(err) = self.check_open() {
            return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any);
        }
        let bound = match extract_py_params(py, params) {
            Ok(p) => p,
            Err(err) => return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any),
        };
        let pool = self.pool.clone();
        let sql_owned = sql.to_string();
        let aw = spawn_rust_db_task_with_attr(
            py,
            async move {
                let mut conn = pool.acquire().await?;
                let res =
                    Db2StatementRunner::run_statement(&mut conn, &sql_owned, &bound, false).await;
                conn.return_to_pool().await;
                res
            },
            outcome_to_first_scalar,
            db2_error_to_py,
            DB2_COMPLETION_DRAINER_ATTR,
        )?;
        Ok(Py::new(py, aw)?.into_any())
    }

    #[pyo3(signature = (sql, params = None))]
    fn execute_dml(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        if let Err(err) = self.check_open() {
            return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any);
        }
        let bound = match extract_py_params(py, params) {
            Ok(p) => p,
            Err(err) => return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any),
        };
        let pool = self.pool.clone();
        let sql_owned = sql.to_string();
        let aw = spawn_rust_db_task_with_attr(
            py,
            async move {
                let mut conn = pool.acquire().await?;
                let res = Db2StatementRunner::run_dml(&mut conn, &sql_owned, &bound, false).await;
                conn.return_to_pool().await;
                res
            },
            |py, (rc, id)| dml_pair_to_py(py, rc, id),
            db2_error_to_py,
            DB2_COMPLETION_DRAINER_ATTR,
        )?;
        Ok(Py::new(py, aw)?.into_any())
    }

    #[pyo3(signature = (sql, parameters = None, *, threshold_rows = 0))]
    fn select_to_arrow(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
        threshold_rows: usize,
    ) -> PyResult<Py<PyAny>> {
        if let Err(err) = self.check_open() {
            return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any);
        }
        let bound = match extract_py_params(py, parameters) {
            Ok(p) => p,
            Err(err) => return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any),
        };
        let pool = self.pool.clone();
        let chunk_rows = self.pool.config().fetch_batch_size;
        let sql_owned = sql.to_string();
        let aw = spawn_rust_db_task_with_attr(
            py,
            async move {
                let mut conn = pool.acquire().await?;
                let res =
                    run_to_arrow(&mut conn, &sql_owned, &bound, chunk_rows, threshold_rows).await;
                conn.return_to_pool().await;
                res
            },
            construct_py_arrow_delivery,
            db2_error_to_py,
            DB2_COMPLETION_DRAINER_ATTR,
        )?;
        Ok(Py::new(py, aw)?.into_any())
    }

    #[pyo3(signature = (sql, parameters = None, batch_size = 1024))]
    fn stream_arrow_batches(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
        batch_size: usize,
    ) -> PyResult<Py<PyAny>> {
        if let Err(err) = self.check_open() {
            return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any);
        }
        let bound = match extract_py_params(py, parameters) {
            Ok(p) => p,
            Err(err) => return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any),
        };
        let pool = self.pool.clone();
        let sql_owned = sql.to_string();
        let eff_batch = batch_size.max(1);
        let aw = spawn_rust_db_task_with_attr(
            py,
            async move {
                let pooled = pool.acquire().await?;
                open_arrow_batch_stream(Db2OwnedConn::Pooled(pooled), sql_owned, bound, eff_batch)
                    .await
            },
            |py, chan| Ok(Py::new(py, AsyncDB2ArrowStream::new(chan, None))?.into_any()),
            db2_error_to_py,
            DB2_COMPLETION_DRAINER_ATTR,
        )?;
        Ok(Py::new(py, aw)?.into_any())
    }

    fn __aenter__(slf: Py<Self>, py: Python<'_>) -> PyResult<Py<ReadyAwaitable>> {
        match slf.get().check_open() {
            Ok(()) => ready_ok(py, slf.into_any()),
            Err(err) => ready_err(py, db2_error_to_py(py, err)),
        }
    }

    #[pyo3(signature = (exc_type = None, exc_val = None, exc_tb = None))]
    fn __aexit__(
        &self,
        py: Python<'_>,
        exc_type: Option<&Bound<'_, PyAny>>,
        exc_val: Option<&Bound<'_, PyAny>>,
        exc_tb: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let _ = (exc_type, exc_val, exc_tb);
        if self.pool.metrics().closed {
            let ret = false.into_pyobject(py)?.to_owned().into_any().unbind();
            return ready_ok(py, ret).map(Py::into_any);
        }
        let pool = self.pool.clone();
        let aw = spawn_rust_db_task_with_attr(
            py,
            async move {
                pool.close().await;
                Ok::<bool, Db2Error>(false)
            },
            |py, flag| Ok(flag.into_pyobject(py)?.to_owned().into_any().unbind()),
            db2_error_to_py,
            DB2_COMPLETION_DRAINER_ATTR,
        )?;
        Ok(Py::new(py, aw)?.into_any())
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::CString;

    use pyo3::types::PyDict;

    use super::*;

    #[test]
    fn test_async_static_token_pool_forces_max_size_one() {
        Python::initialize();
        Python::attach(|py| {
            let kwargs = PyDict::new(py);
            kwargs.set_item("krb_token", b"t".as_slice()).expect("tok");
            kwargs
                .set_item("pool_max_size", 8_i64)
                .expect("pool_max_size");
            let pool = AsyncDB2Pool::new(py, Some("db2://127.0.0.1:50000/SAMPLE"), Some(&kwargs))
                .expect("pool");
            assert_eq!(pool.max_size(), 1);
            assert_eq!(pool.size(), 0);
            assert!(!pool.closed());
        });
    }

    #[test]
    fn test_async_pool_closed_guard_and_metrics_shape() {
        Python::initialize();
        Python::attach(|py| {
            let pool = Py::new(
                py,
                AsyncDB2Pool::new(py, Some("db2://db2inst1:pw@127.0.0.1:50000/SAMPLE"), None)
                    .expect("pool"),
            )
            .expect("py pool");
            assert_eq!(pool.get().size(), 0);
            assert!(!pool.get().closed());

            let globals = PyDict::new(py);
            globals.set_item("pool", pool).expect("set pool");
            let script = CString::new(concat!(
                "import asyncio\n",
                "async def main():\n",
                "    await pool.close()\n",
                "    assert pool.closed is True\n",
                "    try:\n",
                "        await pool.fetch_value('SELECT 1 FROM SYSIBM.SYSDUMMY1')\n",
                "        raise AssertionError('expected InterfaceError')\n",
                "    except Exception as exc:\n",
                "        assert type(exc).__name__ == 'InterfaceError', type(exc)\n",
                "asyncio.run(main())\n",
            ))
            .expect("cstr");
            py.run(&script, Some(&globals), None)
                .expect("run async pool");
        });
    }
}
