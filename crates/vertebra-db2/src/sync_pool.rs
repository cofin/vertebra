//! Synchronous PyO3 `SyncDB2Pool` wrapping [`Db2PoolCore`] with single-call helpers,
//! `acquire`/`release`, and lazy Arrow batch streaming.

use std::sync::Arc;

use pyo3::prelude::*;
use pyo3::types::PyDict;
use vertebra_db::py_async::construct_py_arrow_delivery;
use vertebra_db::wire_encode::{WireOutputFormat, WireQuery};

use crate::errors::{Db2Error, db2_error_to_py};
use crate::pool::{Db2PoolCore, Db2PoolSettings};
use crate::py_codecs::extract_py_params;
use crate::py_common::{
    Db2ClientCore, build_config_from_kwargs, dml_pair_to_py, encode_db2_wire, outcome_to_dicts,
    outcome_to_first_scalar, outcome_to_rows_and_names, raw_status, run_sync_with_completion_queue,
};
use crate::runner::Db2StatementRunner;
use crate::streaming::{Db2OwnedConn, open_arrow_batch_stream, run_to_arrow};
use crate::sync_client::{SyncDB2ArrowStream, SyncDB2Client};

/// Synchronous bounded IBM Db2 connection pool (`vertebra.db.adapters.db2._native.SyncDB2Pool`).
#[pyclass(module = "vertebra.db.adapters.db2._native", frozen, immutable_type)]
pub struct SyncDB2Pool {
    pool: Db2PoolCore,
}

impl SyncDB2Pool {
    fn check_open(&self, py: Python<'_>) -> PyResult<()> {
        if self.pool.metrics().closed {
            return Err(db2_error_to_py(py, Db2Error::config("pool is closed")));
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
        let status = raw_status(status)?;
        self.check_open(py)?;
        let bound = extract_py_params(py, params).map_err(|err| db2_error_to_py(py, err))?;
        let pool = self.pool.clone();
        let sql_owned = sql.to_string();
        let encoded = run_sync_with_completion_queue(py, async move {
            let mut conn = pool.acquire().await?;
            let res = Db2StatementRunner::run_statement_materializing_lobs(
                &mut conn, &sql_owned, &bound, false,
            )
            .await;
            conn.return_to_pool().await;
            res.map(|outcome| encode_db2_wire(&outcome, query))
        })
        .map_err(|err| db2_error_to_py(py, err))?;
        encoded.into_response(py, status)
    }
}

#[pymethods]
impl SyncDB2Pool {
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

    fn acquire(&self, py: Python<'_>) -> PyResult<SyncDB2Client> {
        self.check_open(py)?;
        let pool = self.pool.clone();
        let pooled = run_sync_with_completion_queue(py, async move { pool.acquire().await })
            .map_err(|err| db2_error_to_py(py, err))?;
        let core = Db2ClientCore::from_pooled(
            Arc::clone(self.pool.config()),
            Arc::clone(self.pool.secrets()),
            pooled,
        );
        Ok(SyncDB2Client::from_core(core))
    }

    fn release(&self, py: Python<'_>, client: &SyncDB2Client) -> PyResult<()> {
        client.core().lease.release(py);
        let core = Arc::clone(client.core());
        run_sync_with_completion_queue(py, core.close_async())
            .map_err(|err| db2_error_to_py(py, err))
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        let pool = self.pool.clone();
        run_sync_with_completion_queue(py, async move {
            pool.close().await;
        });
        Ok(())
    }

    #[pyo3(signature = (sql, params = None, *, list_names = false))]
    fn fetch_rows(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        list_names: bool,
    ) -> PyResult<Py<PyAny>> {
        self.check_open(py)?;
        let bound = extract_py_params(py, params).map_err(|err| db2_error_to_py(py, err))?;
        let pool = self.pool.clone();
        let sql_owned = sql.to_string();
        let outcome = run_sync_with_completion_queue(py, async move {
            let mut conn = pool.acquire().await?;
            let res = Db2StatementRunner::run_statement(&mut conn, &sql_owned, &bound, false).await;
            conn.return_to_pool().await;
            res
        })
        .map_err(|err| db2_error_to_py(py, err))?;
        outcome_to_rows_and_names(py, &outcome, list_names)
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
        self.check_open(py)?;
        let bound = extract_py_params(py, params).map_err(|err| db2_error_to_py(py, err))?;
        let pool = self.pool.clone();
        let sql_owned = sql.to_string();
        let outcome = run_sync_with_completion_queue(py, async move {
            let mut conn = pool.acquire().await?;
            let res = Db2StatementRunner::run_statement(&mut conn, &sql_owned, &bound, false).await;
            conn.return_to_pool().await;
            res
        })
        .map_err(|err| db2_error_to_py(py, err))?;
        outcome_to_dicts(py, &outcome)
    }

    #[pyo3(signature = (sql, params = None))]
    fn fetch_value(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        self.check_open(py)?;
        let bound = extract_py_params(py, params).map_err(|err| db2_error_to_py(py, err))?;
        let pool = self.pool.clone();
        let sql_owned = sql.to_string();
        let outcome = run_sync_with_completion_queue(py, async move {
            let mut conn = pool.acquire().await?;
            let res = Db2StatementRunner::run_statement(&mut conn, &sql_owned, &bound, false).await;
            conn.return_to_pool().await;
            res
        })
        .map_err(|err| db2_error_to_py(py, err))?;
        outcome_to_first_scalar(py, outcome)
    }

    #[pyo3(signature = (sql, params = None))]
    fn execute_dml(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        self.check_open(py)?;
        let bound = extract_py_params(py, params).map_err(|err| db2_error_to_py(py, err))?;
        let pool = self.pool.clone();
        let sql_owned = sql.to_string();
        let (rc, lastrowid) = run_sync_with_completion_queue(py, async move {
            let mut conn = pool.acquire().await?;
            let res = Db2StatementRunner::run_dml(&mut conn, &sql_owned, &bound, false).await;
            conn.return_to_pool().await;
            res
        })
        .map_err(|err| db2_error_to_py(py, err))?;
        dml_pair_to_py(py, rc, lastrowid)
    }

    #[pyo3(signature = (sql, parameters = None, *, threshold_rows = 0))]
    fn select_to_arrow(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
        threshold_rows: usize,
    ) -> PyResult<Py<PyAny>> {
        self.check_open(py)?;
        let bound = extract_py_params(py, parameters).map_err(|err| db2_error_to_py(py, err))?;
        let pool = self.pool.clone();
        let chunk_rows = self.pool.config().fetch_batch_size;
        let sql_owned = sql.to_string();
        let part = run_sync_with_completion_queue(py, async move {
            let mut conn = pool.acquire().await?;
            let res = run_to_arrow(&mut conn, &sql_owned, &bound, chunk_rows, threshold_rows).await;
            conn.return_to_pool().await;
            res
        })
        .map_err(|err| db2_error_to_py(py, err))?;
        construct_py_arrow_delivery(py, part)
    }

    #[pyo3(signature = (sql, parameters = None, batch_size = 1024))]
    fn stream_arrow_batches(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
        batch_size: usize,
    ) -> PyResult<SyncDB2ArrowStream> {
        self.check_open(py)?;
        let bound = extract_py_params(py, parameters).map_err(|err| db2_error_to_py(py, err))?;
        let pool = self.pool.clone();
        let sql_owned = sql.to_string();
        let eff_batch = batch_size.max(1);
        let channel = run_sync_with_completion_queue(py, async move {
            let pooled = pool.acquire().await?;
            open_arrow_batch_stream(Db2OwnedConn::Pooled(pooled), sql_owned, bound, eff_batch).await
        })
        .map_err(|err| db2_error_to_py(py, err))?;
        Ok(SyncDB2ArrowStream::new(channel, None))
    }

    fn __enter__(slf: Py<Self>, py: Python<'_>) -> PyResult<Py<Self>> {
        slf.get().check_open(py)?;
        Ok(slf)
    }

    #[pyo3(signature = (exc_type = None, exc_val = None, exc_tb = None))]
    fn __exit__(
        &self,
        py: Python<'_>,
        exc_type: Option<&Bound<'_, PyAny>>,
        exc_val: Option<&Bound<'_, PyAny>>,
        exc_tb: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<bool> {
        let _ = (exc_type, exc_val, exc_tb);
        self.close(py)?;
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use pyo3::types::PyDict;

    use super::*;

    #[test]
    fn test_static_token_pool_forces_max_size_one() {
        Python::initialize();
        Python::attach(|py| {
            let kwargs = PyDict::new(py);
            kwargs.set_item("krb_token", b"t".as_slice()).expect("tok");
            kwargs
                .set_item("pool_max_size", 8_i64)
                .expect("pool_max_size");
            let pool = SyncDB2Pool::new(py, Some("db2://127.0.0.1:50000/SAMPLE"), Some(&kwargs))
                .expect("pool");
            assert_eq!(pool.max_size(), 1);
            assert_eq!(pool.size(), 0);
            assert!(!pool.closed());
        });
    }

    #[test]
    fn test_sync_pool_closed_guard_and_metrics_shape() {
        Python::initialize();
        Python::attach(|py| {
            let pool = SyncDB2Pool::new(py, Some("db2://db2inst1:pw@127.0.0.1:50000/SAMPLE"), None)
                .expect("pool");
            assert_eq!(pool.size(), 0);
            assert_eq!(pool.idle_size(), 0);
            assert_eq!(pool.borrowed_size(), 0);
            assert!(!pool.closed());

            pool.close(py).expect("close");
            assert!(pool.closed());
            let err = pool
                .fetch_value(py, "SELECT 1 FROM SYSIBM.SYSDUMMY1", None)
                .expect_err("closed guard");
            assert_eq!(
                err.value(py).get_type().name().expect("name").to_string(),
                "InterfaceError"
            );
        });
    }
}
