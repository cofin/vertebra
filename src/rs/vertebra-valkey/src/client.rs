//! PyO3 client and pipeline bindings delegating to `vertebra_resp::py_commands`.

use std::sync::Arc;

use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;
use pyo3::types::PyDict;
use tokio::sync::Notify;
use vertebra_db::py_async::{TaskAwaitable, block_on_db, spawn_rust_db_task_with_attr_and_cancel};
use vertebra_resp::client::py_helpers::{
    PipelineBuilder, extract_bytes_arg, extract_bytes_list, extract_command_arg,
    extract_hset_pairs, extract_pairs_bytes, extract_streams_arg, extract_varargs_bytes,
    extract_zadd_members, parse_optional_keys, slot_map_to_py_dict,
};
use vertebra_resp::config::{RespConfig, await_pending_python_token};
use vertebra_resp::error::RespError;
use vertebra_resp::py_commands::{
    SetOptions, XAddOptions, XAutoClaimOptions, XReadGroupOptions, ZAddOptions, exec_command,
    exec_decrby, exec_del, exec_eval, exec_evalsha, exec_exists, exec_expire, exec_flushdb,
    exec_get, exec_hash_expire, exec_hash_field_query, exec_hdel, exec_hget, exec_hgetall,
    exec_hset, exec_incrby, exec_mget, exec_pexpire, exec_ping, exec_pipeline, exec_pttl,
    exec_publish, exec_scan, exec_scan_unlink_prefix, exec_script_load, exec_set, exec_ttl,
    exec_unlink, exec_xack, exec_xadd, exec_xautoclaim, exec_xdel, exec_xgroup_create, exec_xrange,
    exec_xreadgroup, exec_zadd, reply_bool, reply_bytes_as_str, reply_hgetall, reply_int,
    reply_int_as_bool, reply_int_list, reply_none, reply_opt_bytes, reply_opt_bytes_list,
    reply_pipeline, reply_pttl_strict, reply_pttl_strict_py, reply_resp, reply_scan, reply_str,
    reply_xautoclaim_decoded, reply_xrange_decoded, reply_xreadgroup_decoded,
};

pub use vertebra_resp::client::{
    PipelineDecoder, QueuedCommand, RespEngine, build_hset_cmd, build_script_exec_cmd,
    build_set_cmd, classify_generic_command,
};

use crate::VALKEY_COMPLETION_DRAINER_ATTR;
use crate::config::ValkeyClientConfig;
use crate::pubsub::{AsyncValkeyListener, SyncValkeyListener};

fn exec_sync_valkey<F, T>(py: Python<'_>, engine: &Arc<RespEngine>, fut: F) -> PyResult<T>
where
    F: std::future::Future<Output = Result<T, RespError>> + Send,
    T: Send,
{
    engine
        .effective_config()
        .ensure_python_token_sync(py, false)
        .map_err(|e| e.to_py_err(py))?;
    py.detach(|| block_on_db(fut)).map_err(|e| e.to_py_err(py))
}

fn spawn_valkey_task<'py, F, T, MapOk>(
    py: Python<'py>,
    fut: F,
    map_ok: MapOk,
) -> PyResult<Bound<'py, TaskAwaitable>>
where
    F: std::future::Future<Output = Result<T, RespError>> + Send + 'static,
    T: Send + 'static,
    MapOk: FnOnce(Python<'_>, T) -> PyResult<Py<PyAny>> + Send + 'static,
{
    let cancel_notify = Arc::new(Notify::new());
    let cancel_wait = Arc::clone(&cancel_notify);
    let cancel_trigger = Arc::clone(&cancel_notify);
    spawn_rust_db_task_with_attr_and_cancel(
        py,
        async move {
            tokio::select! {
                res = fut => res,
                () = cancel_wait.notified() => Err(RespError::cancelled("Valkey async operation cancelled")),
            }
        },
        map_ok,
        |py, err| err.to_py_err(py),
        move || cancel_trigger.notify_one(),
        VALKEY_COMPLETION_DRAINER_ATTR,
    )
}

fn spawn_valkey_cmd_task<'py, F, T, MapOk>(
    py: Python<'py>,
    config: &RespConfig,
    fut: F,
    map_ok: MapOk,
) -> PyResult<Bound<'py, TaskAwaitable>>
where
    F: std::future::Future<Output = Result<T, RespError>> + Send + 'static,
    T: Send + 'static,
    MapOk: FnOnce(Python<'_>, T) -> PyResult<Py<PyAny>> + Send + 'static,
{
    let pending_tok = config
        .prepare_python_token_async(py, false)
        .map_err(|e| e.to_py_err(py))?;
    spawn_valkey_task(
        py,
        async move {
            if let Some(rx) = pending_tok {
                await_pending_python_token(rx).await?;
            }
            fut.await
        },
        map_ok,
    )
}

fn resolve_engine_config(
    py: Python<'_>,
    config: Option<&Bound<'_, PyAny>>,
) -> PyResult<Arc<RespConfig>> {
    match config {
        None => RespConfig::from_url_str("valkey://127.0.0.1:6379")
            .map(Arc::new)
            .map_err(|e| e.to_py_err(py)),
        Some(obj) if obj.is_none() => RespConfig::from_url_str("valkey://127.0.0.1:6379")
            .map(Arc::new)
            .map_err(|e| e.to_py_err(py)),
        Some(obj) => {
            if let Ok(cfg) = obj.extract::<ValkeyClientConfig>() {
                Ok(cfg.inner)
            } else if let Ok(url) = obj.extract::<String>() {
                RespConfig::from_url_str(&url)
                    .map(Arc::new)
                    .map_err(|e| e.to_py_err(py))
            } else {
                Err(PyTypeError::new_err(
                    "Expected ValkeyClientConfig or Valkey connection URL str",
                ))
            }
        }
    }
}

fn tracking_stats_dict(py: Python<'_>, engine: &RespEngine) -> PyResult<Py<PyAny>> {
    let (hits, misses, invalidations, entries) = engine.tracking_stats();
    let dict = PyDict::new(py);
    dict.set_item("hits", hits)?;
    dict.set_item("misses", misses)?;
    dict.set_item("invalidations", invalidations)?;
    dict.set_item("entries", entries)?;
    Ok(dict.into_any().unbind())
}

fn extract_optional_bytes_list(obj: Option<&Bound<'_, PyAny>>) -> PyResult<Vec<Vec<u8>>> {
    match obj {
        Some(v) if !v.is_none() => extract_bytes_list(v),
        _ => Ok(Vec::new()),
    }
}

fn extract_optional_bytes_arg(obj: Option<&Bound<'_, PyAny>>) -> PyResult<Option<Vec<u8>>> {
    match obj {
        Some(v) if !v.is_none() => extract_bytes_arg(v).map(Some),
        _ => Ok(None),
    }
}

fn extract_command_args(py: Python<'_>, args: &Bound<'_, PyAny>) -> PyResult<Vec<Vec<u8>>> {
    let items = args.extract::<Vec<Bound<'_, PyAny>>>()?;
    if items.is_empty() {
        return Err(
            RespError::programming("execute_command requires a command name").to_py_err(py),
        );
    }
    let mut cmd = Vec::with_capacity(items.len());
    for item in items {
        cmd.push(extract_command_arg(&item)?);
    }
    Ok(cmd)
}

/// Synchronous native Valkey client releasing the Python GIL across blocking network calls.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        frozen,
        immutable_type,
        weakref,
        freelist = 128,
        module = "vertebra.db.adapters.valkey._native"
    )
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(
        frozen,
        immutable_type,
        weakref,
        module = "vertebra.db.adapters.valkey._native"
    )
)]
pub struct SyncValkeyClient {
    engine: Arc<RespEngine>,
}

#[pymethods]
impl SyncValkeyClient {
    #[new]
    #[pyo3(signature = (config = None))]
    pub fn new(py: Python<'_>, config: Option<&Bound<'_, PyAny>>) -> PyResult<Self> {
        let cfg = resolve_engine_config(py, config)?;
        Ok(Self {
            engine: RespEngine::new(cfg),
        })
    }

    #[staticmethod]
    pub fn from_url(py: Python<'_>, url: String) -> PyResult<Self> {
        let cfg = RespConfig::from_url_str(&url)
            .map(Arc::new)
            .map_err(|e| e.to_py_err(py))?;
        Ok(Self {
            engine: RespEngine::new(cfg),
        })
    }

    #[getter]
    pub fn config(&self) -> ValkeyClientConfig {
        ValkeyClientConfig {
            inner: Arc::clone(&self.engine.config),
        }
    }

    #[getter]
    pub fn closed(&self) -> bool {
        self.engine.is_closed()
    }

    #[getter]
    pub fn resp3_enabled(&self) -> bool {
        self.engine.effective_config().protocol_resp3
    }

    #[getter]
    pub fn tracking_enabled(&self) -> bool {
        self.engine.effective_config().client_tracking_enabled
    }

    #[getter]
    pub fn cluster_enabled(&self) -> bool {
        self.engine.effective_config().cluster_enabled
    }

    pub fn tracking_stats(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        tracking_stats_dict(py, &self.engine)
    }

    pub fn cached_keys(&self) -> Vec<String> {
        self.engine.cached_keys()
    }

    pub fn drain_invalidations(&self) -> Vec<String> {
        self.engine.drain_invalidations()
    }

    #[pyo3(signature = (keys = None))]
    pub fn invalidate_keys(
        &self,
        _py: Python<'_>,
        keys: Option<Bound<'_, PyAny>>,
    ) -> PyResult<usize> {
        let parsed = parse_optional_keys(keys)?;
        Ok(self.engine.invalidate_keys(parsed.as_deref()))
    }

    pub fn slot_map(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        slot_map_to_py_dict(py, self.engine.slot_map())
    }

    pub fn close(&self, py: Python<'_>) {
        let engine = Arc::clone(&self.engine);
        py.detach(|| block_on_db(async move { engine.close().await }));
    }

    pub fn __enter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    #[pyo3(signature = (_exc_type = None, _exc_val = None, _exc_tb = None))]
    pub fn __exit__(
        &self,
        py: Python<'_>,
        _exc_type: Option<&Bound<'_, PyAny>>,
        _exc_val: Option<&Bound<'_, PyAny>>,
        _exc_tb: Option<&Bound<'_, PyAny>>,
    ) -> bool {
        self.close(py);
        false
    }

    pub fn ping(&self, py: Python<'_>) -> PyResult<bool> {
        self.exec(py, exec_ping(Arc::clone(&self.engine)))
    }

    pub fn get(&self, py: Python<'_>, key: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let res = self.exec(
            py,
            exec_get(Arc::clone(&self.engine), extract_bytes_arg(key)?),
        )?;
        reply_opt_bytes(py, res)
    }

    pub fn mget(&self, py: Python<'_>, keys: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let res = self.exec(
            py,
            exec_mget(Arc::clone(&self.engine), extract_bytes_list(keys)?),
        )?;
        reply_opt_bytes_list(py, res)
    }

    #[pyo3(signature = (key, value, *, px = None, ex = None, nx = false, xx = false))]
    pub fn set(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        value: &Bound<'_, PyAny>,
        px: Option<i64>,
        ex: Option<i64>,
        nx: bool,
        xx: bool,
    ) -> PyResult<bool> {
        self.exec(
            py,
            exec_set(
                Arc::clone(&self.engine),
                extract_bytes_arg(key)?,
                extract_bytes_arg(value)?,
                SetOptions { px, ex, nx, xx },
            ),
        )
    }

    #[pyo3(signature = (*keys))]
    pub fn delete(&self, py: Python<'_>, keys: &Bound<'_, PyAny>) -> PyResult<i64> {
        self.exec(
            py,
            exec_del(Arc::clone(&self.engine), extract_varargs_bytes(keys)?, true),
        )
    }

    #[pyo3(signature = (*keys))]
    pub fn unlink(&self, py: Python<'_>, keys: &Bound<'_, PyAny>) -> PyResult<i64> {
        self.exec(
            py,
            exec_unlink(Arc::clone(&self.engine), extract_varargs_bytes(keys)?, true),
        )
    }

    #[pyo3(signature = (*keys))]
    pub fn exists(&self, py: Python<'_>, keys: &Bound<'_, PyAny>) -> PyResult<i64> {
        self.exec(
            py,
            exec_exists(Arc::clone(&self.engine), extract_varargs_bytes(keys)?),
        )
    }

    pub fn expire(&self, py: Python<'_>, key: &Bound<'_, PyAny>, seconds: i64) -> PyResult<bool> {
        let n = self.exec(
            py,
            exec_expire(Arc::clone(&self.engine), extract_bytes_arg(key)?, seconds),
        )?;
        Ok(n > 0)
    }

    pub fn pexpire(&self, py: Python<'_>, key: &Bound<'_, PyAny>, ms: i64) -> PyResult<bool> {
        let n = self.exec(
            py,
            exec_pexpire(Arc::clone(&self.engine), extract_bytes_arg(key)?, ms),
        )?;
        Ok(n > 0)
    }

    pub fn ttl(&self, py: Python<'_>, key: &Bound<'_, PyAny>) -> PyResult<i64> {
        self.exec(
            py,
            exec_ttl(Arc::clone(&self.engine), extract_bytes_arg(key)?),
        )
    }

    pub fn pttl(&self, py: Python<'_>, key: &Bound<'_, PyAny>) -> PyResult<i64> {
        let resp = self.exec(
            py,
            exec_pttl(Arc::clone(&self.engine), extract_bytes_arg(key)?),
        )?;
        reply_pttl_strict(resp).map_err(|e| e.to_py_err(py))
    }

    #[pyo3(signature = (key, amount = 1))]
    pub fn incr(&self, py: Python<'_>, key: &Bound<'_, PyAny>, amount: i64) -> PyResult<i64> {
        self.exec(
            py,
            exec_incrby(Arc::clone(&self.engine), extract_bytes_arg(key)?, amount),
        )
    }

    #[pyo3(signature = (key, amount = 1))]
    pub fn decr(&self, py: Python<'_>, key: &Bound<'_, PyAny>, amount: i64) -> PyResult<i64> {
        self.exec(
            py,
            exec_decrby(Arc::clone(&self.engine), extract_bytes_arg(key)?, amount),
        )
    }

    #[pyo3(signature = (cursor = 0, *, match_pattern = None, count = None))]
    pub fn scan(
        &self,
        py: Python<'_>,
        cursor: u64,
        match_pattern: Option<String>,
        count: Option<u64>,
    ) -> PyResult<Py<PyAny>> {
        let res = self.exec(
            py,
            exec_scan(Arc::clone(&self.engine), cursor, match_pattern, count),
        )?;
        reply_scan(py, res)
    }

    #[pyo3(signature = (prefix, *, count = 200))]
    pub fn scan_unlink_prefix(
        &self,
        py: Python<'_>,
        prefix: &Bound<'_, PyAny>,
        count: u64,
    ) -> PyResult<i64> {
        self.exec(
            py,
            exec_scan_unlink_prefix(Arc::clone(&self.engine), extract_bytes_arg(prefix)?, count),
        )
    }

    #[pyo3(signature = (*, asynchronous = false))]
    pub fn flushdb(&self, py: Python<'_>, asynchronous: bool) -> PyResult<bool> {
        self.exec(py, exec_flushdb(Arc::clone(&self.engine), asynchronous))
    }

    pub fn publish(
        &self,
        py: Python<'_>,
        channel: String,
        message: &Bound<'_, PyAny>,
    ) -> PyResult<i64> {
        self.exec(
            py,
            exec_publish(
                Arc::clone(&self.engine),
                channel,
                extract_bytes_arg(message)?,
            ),
        )
    }

    #[pyo3(signature = (key, mapping, value = None))]
    pub fn hset(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        mapping: &Bound<'_, PyAny>,
        value: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<i64> {
        self.exec(
            py,
            exec_hset(
                Arc::clone(&self.engine),
                extract_bytes_arg(key)?,
                extract_hset_pairs(py, mapping, value)?,
            ),
        )
    }

    pub fn hget(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        field: &Bound<'_, PyAny>,
    ) -> PyResult<Py<PyAny>> {
        let res = self.exec(
            py,
            exec_hget(
                Arc::clone(&self.engine),
                extract_bytes_arg(key)?,
                extract_bytes_arg(field)?,
            ),
        )?;
        reply_opt_bytes(py, res)
    }

    pub fn hgetall(&self, py: Python<'_>, key: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let resp = self.exec(
            py,
            exec_hgetall(Arc::clone(&self.engine), extract_bytes_arg(key)?),
        )?;
        reply_hgetall(py, resp)
    }

    #[pyo3(signature = (key, *fields))]
    pub fn hdel(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        fields: &Bound<'_, PyAny>,
    ) -> PyResult<i64> {
        self.exec(
            py,
            exec_hdel(
                Arc::clone(&self.engine),
                extract_bytes_arg(key)?,
                extract_varargs_bytes(fields)?,
            ),
        )
    }

    #[pyo3(signature = (key, ttl_seconds, *fields, condition = None))]
    pub fn hexpire(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        ttl_seconds: i64,
        fields: &Bound<'_, PyAny>,
        condition: Option<String>,
    ) -> PyResult<Vec<i64>> {
        self.exec_hash_expire_sync(py, "HEXPIRE", key, ttl_seconds, fields, condition)
    }

    #[pyo3(signature = (key, ttl_ms, *fields, condition = None))]
    pub fn hpexpire(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        ttl_ms: i64,
        fields: &Bound<'_, PyAny>,
        condition: Option<String>,
    ) -> PyResult<Vec<i64>> {
        self.exec_hash_expire_sync(py, "HPEXPIRE", key, ttl_ms, fields, condition)
    }

    #[pyo3(signature = (key, unix_time_seconds, *fields, condition = None))]
    pub fn hexpireat(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        unix_time_seconds: i64,
        fields: &Bound<'_, PyAny>,
        condition: Option<String>,
    ) -> PyResult<Vec<i64>> {
        self.exec_hash_expire_sync(py, "HEXPIREAT", key, unix_time_seconds, fields, condition)
    }

    #[pyo3(signature = (key, unix_time_ms, *fields, condition = None))]
    pub fn hpexpireat(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        unix_time_ms: i64,
        fields: &Bound<'_, PyAny>,
        condition: Option<String>,
    ) -> PyResult<Vec<i64>> {
        self.exec_hash_expire_sync(py, "HPEXPIREAT", key, unix_time_ms, fields, condition)
    }

    #[pyo3(signature = (key, *fields))]
    pub fn httl(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        fields: &Bound<'_, PyAny>,
    ) -> PyResult<Vec<i64>> {
        self.exec_hash_query_sync(py, "HTTL", key, fields, true)
    }

    #[pyo3(signature = (key, *fields))]
    pub fn hpttl(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        fields: &Bound<'_, PyAny>,
    ) -> PyResult<Vec<i64>> {
        self.exec_hash_query_sync(py, "HPTTL", key, fields, true)
    }

    #[pyo3(signature = (key, *fields))]
    pub fn hpersist(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        fields: &Bound<'_, PyAny>,
    ) -> PyResult<Vec<i64>> {
        self.exec_hash_query_sync(py, "HPERSIST", key, fields, false)
    }

    pub fn script_load(&self, py: Python<'_>, script: &Bound<'_, PyAny>) -> PyResult<String> {
        self.exec(
            py,
            exec_script_load(Arc::clone(&self.engine), extract_bytes_arg(script)?),
        )
    }

    #[pyo3(signature = (script, keys = None, args = None))]
    pub fn eval(
        &self,
        py: Python<'_>,
        script: &Bound<'_, PyAny>,
        keys: Option<&Bound<'_, PyAny>>,
        args: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let resp = self.exec(
            py,
            exec_eval(
                Arc::clone(&self.engine),
                extract_bytes_arg(script)?,
                extract_optional_bytes_list(keys)?,
                extract_optional_bytes_list(args)?,
            ),
        )?;
        reply_resp(py, resp)
    }

    #[pyo3(signature = (sha1, keys = None, args = None, *, script = None))]
    pub fn evalsha(
        &self,
        py: Python<'_>,
        sha1: String,
        keys: Option<&Bound<'_, PyAny>>,
        args: Option<&Bound<'_, PyAny>>,
        script: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let resp = self.exec(
            py,
            exec_evalsha(
                Arc::clone(&self.engine),
                sha1,
                extract_optional_bytes_list(keys)?,
                extract_optional_bytes_list(args)?,
                extract_optional_bytes_arg(script)?,
            ),
        )?;
        reply_resp(py, resp)
    }

    #[pyo3(signature = (*args))]
    pub fn execute_command(&self, py: Python<'_>, args: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let cmd = extract_command_args(py, args)?;
        let resp = self.exec(py, exec_command(Arc::clone(&self.engine), cmd))?;
        reply_resp(py, resp)
    }

    #[pyo3(signature = (key, group, id = "0", *, mkstream = false))]
    pub fn xgroup_create(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        group: String,
        id: &str,
        mkstream: bool,
    ) -> PyResult<bool> {
        self.exec(
            py,
            exec_xgroup_create(
                Arc::clone(&self.engine),
                extract_bytes_arg(key)?,
                group,
                id.to_string(),
                mkstream,
                false,
            ),
        )
    }

    #[pyo3(signature = (key, fields, *, id = "*", maxlen = None, approximate = true, nomkstream = false))]
    pub fn xadd(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        fields: &Bound<'_, PyAny>,
        id: &str,
        maxlen: Option<u64>,
        approximate: bool,
        nomkstream: bool,
    ) -> PyResult<String> {
        let entry_id = self.exec(
            py,
            exec_xadd(
                Arc::clone(&self.engine),
                extract_bytes_arg(key)?,
                extract_pairs_bytes(py, fields)?,
                XAddOptions {
                    id: id.to_string(),
                    maxlen,
                    approximate,
                    nomkstream,
                },
            ),
        )?;
        Ok(String::from_utf8_lossy(&entry_id).into_owned())
    }

    #[pyo3(signature = (group, consumer, streams, *, count = None, block_ms = None, noack = false))]
    pub fn xreadgroup(
        &self,
        py: Python<'_>,
        group: String,
        consumer: String,
        streams: &Bound<'_, PyAny>,
        count: Option<u64>,
        block_ms: Option<u64>,
        noack: bool,
    ) -> PyResult<Py<PyAny>> {
        let resp = self.exec(
            py,
            exec_xreadgroup(
                Arc::clone(&self.engine),
                group,
                consumer,
                extract_streams_arg(streams)?,
                XReadGroupOptions {
                    count,
                    block_ms,
                    noack,
                },
            ),
        )?;
        reply_xreadgroup_decoded(py, resp)
    }

    #[pyo3(signature = (key, group, *ids))]
    pub fn xack(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        group: String,
        ids: &Bound<'_, PyAny>,
    ) -> PyResult<i64> {
        self.exec(
            py,
            exec_xack(
                Arc::clone(&self.engine),
                extract_bytes_arg(key)?,
                group,
                crate::pubsub::extract_string_args(ids)?,
                false,
            ),
        )
    }

    #[pyo3(signature = (key, group, consumer, min_idle_ms, start_id = "0-0", *, count = None, justid = false))]
    pub fn xautoclaim(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        group: String,
        consumer: String,
        min_idle_ms: u64,
        start_id: &str,
        count: Option<u64>,
        justid: bool,
    ) -> PyResult<Py<PyAny>> {
        let resp = self.exec(
            py,
            exec_xautoclaim(
                Arc::clone(&self.engine),
                extract_bytes_arg(key)?,
                group,
                consumer,
                XAutoClaimOptions {
                    min_idle_ms,
                    start_id: start_id.to_string(),
                    count,
                    justid,
                },
            ),
        )?;
        reply_xautoclaim_decoded(py, resp)
    }

    #[pyo3(signature = (key, min = "-", max = "+", *, count = None))]
    pub fn xrange(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        min: &str,
        max: &str,
        count: Option<u64>,
    ) -> PyResult<Py<PyAny>> {
        let resp = self.exec(
            py,
            exec_xrange(
                Arc::clone(&self.engine),
                extract_bytes_arg(key)?,
                min.to_string(),
                max.to_string(),
                count,
            ),
        )?;
        reply_xrange_decoded(py, resp)
    }

    #[pyo3(signature = (key, *ids))]
    pub fn xdel(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        ids: &Bound<'_, PyAny>,
    ) -> PyResult<i64> {
        self.exec(
            py,
            exec_xdel(
                Arc::clone(&self.engine),
                extract_bytes_arg(key)?,
                crate::pubsub::extract_string_args(ids)?,
                false,
            ),
        )
    }

    #[pyo3(signature = (key, members, *, nx = false, xx = false, gt = false, lt = false, ch = false))]
    pub fn zadd(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        members: &Bound<'_, PyAny>,
        nx: bool,
        xx: bool,
        gt: bool,
        lt: bool,
        ch: bool,
    ) -> PyResult<i64> {
        self.exec(
            py,
            exec_zadd(
                Arc::clone(&self.engine),
                extract_bytes_arg(key)?,
                extract_zadd_members(py, members)?,
                ZAddOptions {
                    nx,
                    xx,
                    gt,
                    lt,
                    ch,
                    allow_empty: false,
                },
            ),
        )
    }

    #[pyo3(signature = (*, transaction = false))]
    pub fn pipeline(&self, transaction: bool) -> SyncValkeyPipeline {
        SyncValkeyPipeline::from_engine(Arc::clone(&self.engine), transaction)
    }

    pub fn listener(&self) -> SyncValkeyListener {
        SyncValkeyListener::from_engine(Arc::clone(&self.engine))
    }
}

impl SyncValkeyClient {
    fn exec<F, T>(&self, py: Python<'_>, fut: F) -> PyResult<T>
    where
        F: std::future::Future<Output = Result<T, RespError>> + Send,
        T: Send,
    {
        exec_sync_valkey(py, &self.engine, fut)
    }

    fn exec_hash_expire_sync(
        &self,
        py: Python<'_>,
        cmd_name: &'static str,
        key: &Bound<'_, PyAny>,
        ttl_val: i64,
        fields: &Bound<'_, PyAny>,
        condition: Option<String>,
    ) -> PyResult<Vec<i64>> {
        self.exec(
            py,
            exec_hash_expire(
                Arc::clone(&self.engine),
                cmd_name,
                extract_bytes_arg(key)?,
                ttl_val,
                extract_varargs_bytes(fields)?,
                condition,
            ),
        )
    }

    fn exec_hash_query_sync(
        &self,
        py: Python<'_>,
        cmd_name: &'static str,
        key: &Bound<'_, PyAny>,
        fields: &Bound<'_, PyAny>,
        read_only: bool,
    ) -> PyResult<Vec<i64>> {
        self.exec(
            py,
            exec_hash_field_query(
                Arc::clone(&self.engine),
                cmd_name,
                extract_bytes_arg(key)?,
                extract_varargs_bytes(fields)?,
                read_only,
            ),
        )
    }
}

/// Asynchronous native Valkey client resolving Python `asyncio.Future`s via Tokio completion queue.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        frozen,
        immutable_type,
        weakref,
        freelist = 128,
        module = "vertebra.db.adapters.valkey._native"
    )
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(
        frozen,
        immutable_type,
        weakref,
        module = "vertebra.db.adapters.valkey._native"
    )
)]
pub struct AsyncValkeyClient {
    engine: Arc<RespEngine>,
}

#[pymethods]
impl AsyncValkeyClient {
    #[new]
    #[pyo3(signature = (config = None))]
    pub fn new(py: Python<'_>, config: Option<&Bound<'_, PyAny>>) -> PyResult<Self> {
        let cfg = resolve_engine_config(py, config)?;
        Ok(Self {
            engine: RespEngine::new(cfg),
        })
    }

    #[staticmethod]
    pub fn from_url(py: Python<'_>, url: String) -> PyResult<Self> {
        let cfg = RespConfig::from_url_str(&url)
            .map(Arc::new)
            .map_err(|e| e.to_py_err(py))?;
        Ok(Self {
            engine: RespEngine::new(cfg),
        })
    }

    #[getter]
    pub fn config(&self) -> ValkeyClientConfig {
        ValkeyClientConfig {
            inner: Arc::clone(&self.engine.config),
        }
    }

    #[getter]
    pub fn closed(&self) -> bool {
        self.engine.is_closed()
    }

    #[getter]
    pub fn resp3_enabled(&self) -> bool {
        self.engine.effective_config().protocol_resp3
    }

    #[getter]
    pub fn tracking_enabled(&self) -> bool {
        self.engine.effective_config().client_tracking_enabled
    }

    #[getter]
    pub fn cluster_enabled(&self) -> bool {
        self.engine.effective_config().cluster_enabled
    }

    pub fn tracking_stats(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        tracking_stats_dict(py, &self.engine)
    }

    pub fn cached_keys(&self) -> Vec<String> {
        self.engine.cached_keys()
    }

    pub fn drain_invalidations(&self) -> Vec<String> {
        self.engine.drain_invalidations()
    }

    #[pyo3(signature = (keys = None))]
    pub fn invalidate_keys(
        &self,
        _py: Python<'_>,
        keys: Option<Bound<'_, PyAny>>,
    ) -> PyResult<usize> {
        let parsed = parse_optional_keys(keys)?;
        Ok(self.engine.invalidate_keys(parsed.as_deref()))
    }

    pub fn slot_map(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        slot_map_to_py_dict(py, self.engine.slot_map())
    }

    pub fn close<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, TaskAwaitable>> {
        let engine = Arc::clone(&self.engine);
        spawn_valkey_task(
            py,
            async move {
                engine.close().await;
                Ok(())
            },
            reply_none,
        )
    }

    pub fn aclose<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.close(py)
    }

    pub fn __aenter__<'py>(slf: Py<Self>, py: Python<'py>) -> PyResult<Bound<'py, TaskAwaitable>> {
        spawn_valkey_task(py, async move { Ok(slf) }, |_py, obj| Ok(obj.into_any()))
    }

    #[pyo3(signature = (_exc_type = None, _exc_val = None, _exc_tb = None))]
    pub fn __aexit__<'py>(
        &self,
        py: Python<'py>,
        _exc_type: Option<&Bound<'_, PyAny>>,
        _exc_val: Option<&Bound<'_, PyAny>>,
        _exc_tb: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let engine = Arc::clone(&self.engine);
        spawn_valkey_task(
            py,
            async move {
                engine.close().await;
                Ok(false)
            },
            reply_bool,
        )
    }

    pub fn ping<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(py, exec_ping(Arc::clone(&self.engine)), reply_bool)
    }

    pub fn get<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_get(Arc::clone(&self.engine), extract_bytes_arg(key)?),
            reply_opt_bytes,
        )
    }

    pub fn mget<'py>(
        &self,
        py: Python<'py>,
        keys: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_mget(Arc::clone(&self.engine), extract_bytes_list(keys)?),
            reply_opt_bytes_list,
        )
    }

    #[pyo3(signature = (key, value, *, px = None, ex = None, nx = false, xx = false))]
    pub fn set<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'_, PyAny>,
        value: &Bound<'_, PyAny>,
        px: Option<i64>,
        ex: Option<i64>,
        nx: bool,
        xx: bool,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_set(
                Arc::clone(&self.engine),
                extract_bytes_arg(key)?,
                extract_bytes_arg(value)?,
                SetOptions { px, ex, nx, xx },
            ),
            reply_bool,
        )
    }

    #[pyo3(signature = (*keys))]
    pub fn delete<'py>(
        &self,
        py: Python<'py>,
        keys: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_del(Arc::clone(&self.engine), extract_varargs_bytes(keys)?, true),
            reply_int,
        )
    }

    #[pyo3(signature = (*keys))]
    pub fn unlink<'py>(
        &self,
        py: Python<'py>,
        keys: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_unlink(Arc::clone(&self.engine), extract_varargs_bytes(keys)?, true),
            reply_int,
        )
    }

    #[pyo3(signature = (*keys))]
    pub fn exists<'py>(
        &self,
        py: Python<'py>,
        keys: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_exists(Arc::clone(&self.engine), extract_varargs_bytes(keys)?),
            reply_int,
        )
    }

    pub fn expire<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'_, PyAny>,
        seconds: i64,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_expire(Arc::clone(&self.engine), extract_bytes_arg(key)?, seconds),
            reply_int_as_bool,
        )
    }

    pub fn pexpire<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'_, PyAny>,
        ms: i64,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_pexpire(Arc::clone(&self.engine), extract_bytes_arg(key)?, ms),
            reply_int_as_bool,
        )
    }

    pub fn ttl<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_ttl(Arc::clone(&self.engine), extract_bytes_arg(key)?),
            reply_int,
        )
    }

    pub fn pttl<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_pttl(Arc::clone(&self.engine), extract_bytes_arg(key)?),
            reply_pttl_strict_py,
        )
    }

    #[pyo3(signature = (key, amount = 1))]
    pub fn incr<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'_, PyAny>,
        amount: i64,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_incrby(Arc::clone(&self.engine), extract_bytes_arg(key)?, amount),
            reply_int,
        )
    }

    #[pyo3(signature = (key, amount = 1))]
    pub fn decr<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'_, PyAny>,
        amount: i64,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_decrby(Arc::clone(&self.engine), extract_bytes_arg(key)?, amount),
            reply_int,
        )
    }

    #[pyo3(signature = (cursor = 0, *, match_pattern = None, count = None))]
    pub fn scan<'py>(
        &self,
        py: Python<'py>,
        cursor: u64,
        match_pattern: Option<String>,
        count: Option<u64>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_scan(Arc::clone(&self.engine), cursor, match_pattern, count),
            reply_scan,
        )
    }

    #[pyo3(signature = (prefix, *, count = 200))]
    pub fn scan_unlink_prefix<'py>(
        &self,
        py: Python<'py>,
        prefix: &Bound<'_, PyAny>,
        count: u64,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_scan_unlink_prefix(Arc::clone(&self.engine), extract_bytes_arg(prefix)?, count),
            reply_int,
        )
    }

    #[pyo3(signature = (*, asynchronous = false))]
    pub fn flushdb<'py>(
        &self,
        py: Python<'py>,
        asynchronous: bool,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_flushdb(Arc::clone(&self.engine), asynchronous),
            reply_bool,
        )
    }

    pub fn publish<'py>(
        &self,
        py: Python<'py>,
        channel: String,
        message: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_publish(
                Arc::clone(&self.engine),
                channel,
                extract_bytes_arg(message)?,
            ),
            reply_int,
        )
    }

    #[pyo3(signature = (key, mapping, value = None))]
    pub fn hset<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'_, PyAny>,
        mapping: &Bound<'_, PyAny>,
        value: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_hset(
                Arc::clone(&self.engine),
                extract_bytes_arg(key)?,
                extract_hset_pairs(py, mapping, value)?,
            ),
            reply_int,
        )
    }

    pub fn hget<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'_, PyAny>,
        field: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_hget(
                Arc::clone(&self.engine),
                extract_bytes_arg(key)?,
                extract_bytes_arg(field)?,
            ),
            reply_opt_bytes,
        )
    }

    pub fn hgetall<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_hgetall(Arc::clone(&self.engine), extract_bytes_arg(key)?),
            reply_hgetall,
        )
    }

    #[pyo3(signature = (key, *fields))]
    pub fn hdel<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'_, PyAny>,
        fields: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_hdel(
                Arc::clone(&self.engine),
                extract_bytes_arg(key)?,
                extract_varargs_bytes(fields)?,
            ),
            reply_int,
        )
    }

    #[pyo3(signature = (key, ttl_seconds, *fields, condition = None))]
    pub fn hexpire<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'_, PyAny>,
        ttl_seconds: i64,
        fields: &Bound<'_, PyAny>,
        condition: Option<String>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.exec_hash_expire_async(py, "HEXPIRE", key, ttl_seconds, fields, condition)
    }

    #[pyo3(signature = (key, ttl_ms, *fields, condition = None))]
    pub fn hpexpire<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'_, PyAny>,
        ttl_ms: i64,
        fields: &Bound<'_, PyAny>,
        condition: Option<String>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.exec_hash_expire_async(py, "HPEXPIRE", key, ttl_ms, fields, condition)
    }

    #[pyo3(signature = (key, unix_time_seconds, *fields, condition = None))]
    pub fn hexpireat<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'_, PyAny>,
        unix_time_seconds: i64,
        fields: &Bound<'_, PyAny>,
        condition: Option<String>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.exec_hash_expire_async(py, "HEXPIREAT", key, unix_time_seconds, fields, condition)
    }

    #[pyo3(signature = (key, unix_time_ms, *fields, condition = None))]
    pub fn hpexpireat<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'_, PyAny>,
        unix_time_ms: i64,
        fields: &Bound<'_, PyAny>,
        condition: Option<String>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.exec_hash_expire_async(py, "HPEXPIREAT", key, unix_time_ms, fields, condition)
    }

    #[pyo3(signature = (key, *fields))]
    pub fn httl<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'_, PyAny>,
        fields: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.exec_hash_query_async(py, "HTTL", key, fields, true)
    }

    #[pyo3(signature = (key, *fields))]
    pub fn hpttl<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'_, PyAny>,
        fields: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.exec_hash_query_async(py, "HPTTL", key, fields, true)
    }

    #[pyo3(signature = (key, *fields))]
    pub fn hpersist<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'_, PyAny>,
        fields: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.exec_hash_query_async(py, "HPERSIST", key, fields, false)
    }

    pub fn script_load<'py>(
        &self,
        py: Python<'py>,
        script: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_script_load(Arc::clone(&self.engine), extract_bytes_arg(script)?),
            reply_str,
        )
    }

    #[pyo3(signature = (script, keys = None, args = None))]
    pub fn eval<'py>(
        &self,
        py: Python<'py>,
        script: &Bound<'_, PyAny>,
        keys: Option<&Bound<'_, PyAny>>,
        args: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_eval(
                Arc::clone(&self.engine),
                extract_bytes_arg(script)?,
                extract_optional_bytes_list(keys)?,
                extract_optional_bytes_list(args)?,
            ),
            reply_resp,
        )
    }

    #[pyo3(signature = (sha1, keys = None, args = None, *, script = None))]
    pub fn evalsha<'py>(
        &self,
        py: Python<'py>,
        sha1: String,
        keys: Option<&Bound<'_, PyAny>>,
        args: Option<&Bound<'_, PyAny>>,
        script: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_evalsha(
                Arc::clone(&self.engine),
                sha1,
                extract_optional_bytes_list(keys)?,
                extract_optional_bytes_list(args)?,
                extract_optional_bytes_arg(script)?,
            ),
            reply_resp,
        )
    }

    #[pyo3(signature = (*args))]
    pub fn execute_command<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let cmd = extract_command_args(py, args)?;
        self.spawn_cmd(py, exec_command(Arc::clone(&self.engine), cmd), reply_resp)
    }

    #[pyo3(signature = (key, group, id = "0", *, mkstream = false))]
    pub fn xgroup_create<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'_, PyAny>,
        group: String,
        id: &str,
        mkstream: bool,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_xgroup_create(
                Arc::clone(&self.engine),
                extract_bytes_arg(key)?,
                group,
                id.to_string(),
                mkstream,
                false,
            ),
            reply_bool,
        )
    }

    #[pyo3(signature = (key, fields, *, id = "*", maxlen = None, approximate = true, nomkstream = false))]
    pub fn xadd<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'_, PyAny>,
        fields: &Bound<'_, PyAny>,
        id: &str,
        maxlen: Option<u64>,
        approximate: bool,
        nomkstream: bool,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_xadd(
                Arc::clone(&self.engine),
                extract_bytes_arg(key)?,
                extract_pairs_bytes(py, fields)?,
                XAddOptions {
                    id: id.to_string(),
                    maxlen,
                    approximate,
                    nomkstream,
                },
            ),
            reply_bytes_as_str,
        )
    }

    #[pyo3(signature = (group, consumer, streams, *, count = None, block_ms = None, noack = false))]
    pub fn xreadgroup<'py>(
        &self,
        py: Python<'py>,
        group: String,
        consumer: String,
        streams: &Bound<'_, PyAny>,
        count: Option<u64>,
        block_ms: Option<u64>,
        noack: bool,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_xreadgroup(
                Arc::clone(&self.engine),
                group,
                consumer,
                extract_streams_arg(streams)?,
                XReadGroupOptions {
                    count,
                    block_ms,
                    noack,
                },
            ),
            reply_xreadgroup_decoded,
        )
    }

    #[pyo3(signature = (key, group, *ids))]
    pub fn xack<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'_, PyAny>,
        group: String,
        ids: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_xack(
                Arc::clone(&self.engine),
                extract_bytes_arg(key)?,
                group,
                crate::pubsub::extract_string_args(ids)?,
                false,
            ),
            reply_int,
        )
    }

    #[pyo3(signature = (key, group, consumer, min_idle_ms, start_id = "0-0", *, count = None, justid = false))]
    pub fn xautoclaim<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'_, PyAny>,
        group: String,
        consumer: String,
        min_idle_ms: u64,
        start_id: &str,
        count: Option<u64>,
        justid: bool,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_xautoclaim(
                Arc::clone(&self.engine),
                extract_bytes_arg(key)?,
                group,
                consumer,
                XAutoClaimOptions {
                    min_idle_ms,
                    start_id: start_id.to_string(),
                    count,
                    justid,
                },
            ),
            reply_xautoclaim_decoded,
        )
    }

    #[pyo3(signature = (key, min = "-", max = "+", *, count = None))]
    pub fn xrange<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'_, PyAny>,
        min: &str,
        max: &str,
        count: Option<u64>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_xrange(
                Arc::clone(&self.engine),
                extract_bytes_arg(key)?,
                min.to_string(),
                max.to_string(),
                count,
            ),
            reply_xrange_decoded,
        )
    }

    #[pyo3(signature = (key, *ids))]
    pub fn xdel<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'_, PyAny>,
        ids: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_xdel(
                Arc::clone(&self.engine),
                extract_bytes_arg(key)?,
                crate::pubsub::extract_string_args(ids)?,
                false,
            ),
            reply_int,
        )
    }

    #[pyo3(signature = (key, members, *, nx = false, xx = false, gt = false, lt = false, ch = false))]
    pub fn zadd<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'_, PyAny>,
        members: &Bound<'_, PyAny>,
        nx: bool,
        xx: bool,
        gt: bool,
        lt: bool,
        ch: bool,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_zadd(
                Arc::clone(&self.engine),
                extract_bytes_arg(key)?,
                extract_zadd_members(py, members)?,
                ZAddOptions {
                    nx,
                    xx,
                    gt,
                    lt,
                    ch,
                    allow_empty: false,
                },
            ),
            reply_int,
        )
    }

    #[pyo3(signature = (*, transaction = false))]
    pub fn pipeline(&self, transaction: bool) -> AsyncValkeyPipeline {
        AsyncValkeyPipeline::from_engine(Arc::clone(&self.engine), transaction)
    }

    pub fn listener(&self) -> AsyncValkeyListener {
        AsyncValkeyListener::from_engine(Arc::clone(&self.engine))
    }
}

impl AsyncValkeyClient {
    fn spawn_cmd<'py, F, T, MapOk>(
        &self,
        py: Python<'py>,
        fut: F,
        map_ok: MapOk,
    ) -> PyResult<Bound<'py, TaskAwaitable>>
    where
        F: std::future::Future<Output = Result<T, RespError>> + Send + 'static,
        T: Send + 'static,
        MapOk: FnOnce(Python<'_>, T) -> PyResult<Py<PyAny>> + Send + 'static,
    {
        spawn_valkey_cmd_task(py, &self.engine.config, fut, map_ok)
    }

    fn exec_hash_expire_async<'py>(
        &self,
        py: Python<'py>,
        cmd_name: &'static str,
        key: &Bound<'_, PyAny>,
        ttl_val: i64,
        fields: &Bound<'_, PyAny>,
        condition: Option<String>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_hash_expire(
                Arc::clone(&self.engine),
                cmd_name,
                extract_bytes_arg(key)?,
                ttl_val,
                extract_varargs_bytes(fields)?,
                condition,
            ),
            reply_int_list,
        )
    }

    fn exec_hash_query_async<'py>(
        &self,
        py: Python<'py>,
        cmd_name: &'static str,
        key: &Bound<'_, PyAny>,
        fields: &Bound<'_, PyAny>,
        read_only: bool,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cmd(
            py,
            exec_hash_field_query(
                Arc::clone(&self.engine),
                cmd_name,
                extract_bytes_arg(key)?,
                extract_varargs_bytes(fields)?,
                read_only,
            ),
            reply_int_list,
        )
    }
}

macro_rules! define_valkey_pipeline {
    ($name:ident, { $($tail:tt)* }) => {
        #[cfg_attr(
            not(Py_GIL_DISABLED),
            pyclass(
                frozen,
                immutable_type,
                weakref,
                freelist = 128,
                module = "vertebra.db.adapters.valkey._native"
            )
        )]
        #[cfg_attr(
            Py_GIL_DISABLED,
            pyclass(frozen, immutable_type, weakref, module = "vertebra.db.adapters.valkey._native")
        )]
        pub struct $name {
            inner: PipelineBuilder,
        }

        impl $name {
            fn from_engine(engine: Arc<RespEngine>, transaction: bool) -> Self {
                Self {
                    inner: PipelineBuilder::new(engine, transaction),
                }
            }
        }

        #[pymethods]
        impl $name {
    #[getter]
    pub fn transaction(&self) -> bool {
        self.inner.transaction
    }

    pub fn __len__(&self) -> usize {
        self.inner.len()
    }

    pub fn clear(slf: Py<Self>, py: Python<'_>) -> Py<Self> {
        slf.borrow(py).inner.clear();
        slf
    }

    pub fn get(slf: Py<Self>, py: Python<'_>, key: &Bound<'_, PyAny>) -> PyResult<Py<Self>> {
        slf.borrow(py).inner.queue_get(key)?;
        Ok(slf)
    }

    #[pyo3(signature = (key, value, *, px = None, ex = None, nx = false, xx = false))]
    pub fn set(
        slf: Py<Self>,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        value: &Bound<'_, PyAny>,
        px: Option<i64>,
        ex: Option<i64>,
        nx: bool,
        xx: bool,
    ) -> PyResult<Py<Self>> {
        slf.borrow(py)
            .inner
            .queue_set(py, key, value, px, ex, nx, xx)?;
        Ok(slf)
    }

    #[pyo3(signature = (*keys))]
    pub fn delete(slf: Py<Self>, py: Python<'_>, keys: &Bound<'_, PyAny>) -> PyResult<Py<Self>> {
        slf.borrow(py)
            .inner
            .queue_multi_key_int("DEL", keys, false)?;
        Ok(slf)
    }

    #[pyo3(signature = (*keys))]
    pub fn unlink(slf: Py<Self>, py: Python<'_>, keys: &Bound<'_, PyAny>) -> PyResult<Py<Self>> {
        slf.borrow(py)
            .inner
            .queue_multi_key_int("UNLINK", keys, false)?;
        Ok(slf)
    }

    #[pyo3(signature = (*keys))]
    pub fn exists(slf: Py<Self>, py: Python<'_>, keys: &Bound<'_, PyAny>) -> PyResult<Py<Self>> {
        slf.borrow(py)
            .inner
            .queue_multi_key_int("EXISTS", keys, true)?;
        Ok(slf)
    }

    pub fn expire(
        slf: Py<Self>,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        seconds: i64,
    ) -> PyResult<Py<Self>> {
        slf.borrow(py)
            .inner
            .queue_expire_like("EXPIRE", key, seconds)?;
        Ok(slf)
    }

    pub fn pexpire(
        slf: Py<Self>,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        ms: i64,
    ) -> PyResult<Py<Self>> {
        slf.borrow(py).inner.queue_expire_like("PEXPIRE", key, ms)?;
        Ok(slf)
    }

    pub fn ttl(slf: Py<Self>, py: Python<'_>, key: &Bound<'_, PyAny>) -> PyResult<Py<Self>> {
        slf.borrow(py).inner.queue_ttl_like("TTL", key)?;
        Ok(slf)
    }

    pub fn pttl(slf: Py<Self>, py: Python<'_>, key: &Bound<'_, PyAny>) -> PyResult<Py<Self>> {
        slf.borrow(py).inner.queue_ttl_like("PTTL", key)?;
        Ok(slf)
    }

    #[pyo3(signature = (key, amount = 1))]
    pub fn incr(
        slf: Py<Self>,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        amount: i64,
    ) -> PyResult<Py<Self>> {
        slf.borrow(py)
            .inner
            .queue_incr_like("INCRBY", key, amount)?;
        Ok(slf)
    }

    #[pyo3(signature = (key, amount = 1))]
    pub fn decr(
        slf: Py<Self>,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        amount: i64,
    ) -> PyResult<Py<Self>> {
        slf.borrow(py)
            .inner
            .queue_incr_like("DECRBY", key, amount)?;
        Ok(slf)
    }

    #[pyo3(signature = (key, mapping, value = None))]
    pub fn hset(
        slf: Py<Self>,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        mapping: &Bound<'_, PyAny>,
        value: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<Self>> {
        slf.borrow(py).inner.queue_hset(py, key, mapping, value)?;
        Ok(slf)
    }

    pub fn hget(
        slf: Py<Self>,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        field: &Bound<'_, PyAny>,
    ) -> PyResult<Py<Self>> {
        slf.borrow(py).inner.queue_hget(key, field)?;
        Ok(slf)
    }

    pub fn hgetall(slf: Py<Self>, py: Python<'_>, key: &Bound<'_, PyAny>) -> PyResult<Py<Self>> {
        slf.borrow(py).inner.queue_hgetall(key)?;
        Ok(slf)
    }

    #[pyo3(signature = (key, *fields))]
    pub fn hdel(
        slf: Py<Self>,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        fields: &Bound<'_, PyAny>,
    ) -> PyResult<Py<Self>> {
        slf.borrow(py).inner.queue_hdel(py, key, fields)?;
        Ok(slf)
    }

    #[pyo3(signature = (key, ttl_seconds, *fields, condition = None))]
    pub fn hexpire(
        slf: Py<Self>,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        ttl_seconds: i64,
        fields: &Bound<'_, PyAny>,
        condition: Option<String>,
    ) -> PyResult<Py<Self>> {
        slf.borrow(py).inner.queue_hash_expire(
            py,
            "HEXPIRE",
            key,
            ttl_seconds,
            fields,
            condition,
        )?;
        Ok(slf)
    }

    #[pyo3(signature = (key, ttl_ms, *fields, condition = None))]
    pub fn hpexpire(
        slf: Py<Self>,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        ttl_ms: i64,
        fields: &Bound<'_, PyAny>,
        condition: Option<String>,
    ) -> PyResult<Py<Self>> {
        slf.borrow(py)
            .inner
            .queue_hash_expire(py, "HPEXPIRE", key, ttl_ms, fields, condition)?;
        Ok(slf)
    }

    #[pyo3(signature = (key, unix_time_seconds, *fields, condition = None))]
    pub fn hexpireat(
        slf: Py<Self>,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        unix_time_seconds: i64,
        fields: &Bound<'_, PyAny>,
        condition: Option<String>,
    ) -> PyResult<Py<Self>> {
        slf.borrow(py).inner.queue_hash_expire(
            py,
            "HEXPIREAT",
            key,
            unix_time_seconds,
            fields,
            condition,
        )?;
        Ok(slf)
    }

    #[pyo3(signature = (key, unix_time_ms, *fields, condition = None))]
    pub fn hpexpireat(
        slf: Py<Self>,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        unix_time_ms: i64,
        fields: &Bound<'_, PyAny>,
        condition: Option<String>,
    ) -> PyResult<Py<Self>> {
        slf.borrow(py).inner.queue_hash_expire(
            py,
            "HPEXPIREAT",
            key,
            unix_time_ms,
            fields,
            condition,
        )?;
        Ok(slf)
    }

    #[pyo3(signature = (key, *fields))]
    pub fn httl(
        slf: Py<Self>,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        fields: &Bound<'_, PyAny>,
    ) -> PyResult<Py<Self>> {
        slf.borrow(py)
            .inner
            .queue_hash_query(py, "HTTL", key, fields, true)?;
        Ok(slf)
    }

    #[pyo3(signature = (key, *fields))]
    pub fn hpttl(
        slf: Py<Self>,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        fields: &Bound<'_, PyAny>,
    ) -> PyResult<Py<Self>> {
        slf.borrow(py)
            .inner
            .queue_hash_query(py, "HPTTL", key, fields, true)?;
        Ok(slf)
    }

    #[pyo3(signature = (key, *fields))]
    pub fn hpersist(
        slf: Py<Self>,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        fields: &Bound<'_, PyAny>,
    ) -> PyResult<Py<Self>> {
        slf.borrow(py)
            .inner
            .queue_hash_query(py, "HPERSIST", key, fields, false)?;
        Ok(slf)
    }

    pub fn publish(
        slf: Py<Self>,
        py: Python<'_>,
        channel: String,
        message: &Bound<'_, PyAny>,
    ) -> PyResult<Py<Self>> {
        slf.borrow(py).inner.queue_publish(channel, message)?;
        Ok(slf)
    }

    #[pyo3(signature = (key, fields, *, id = "*", maxlen = None, approximate = true, nomkstream = false))]
    pub fn xadd(
        slf: Py<Self>,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        fields: &Bound<'_, PyAny>,
        id: &str,
        maxlen: Option<u64>,
        approximate: bool,
        nomkstream: bool,
    ) -> PyResult<Py<Self>> {
        slf.borrow(py)
            .inner
            .queue_xadd(py, key, fields, id, maxlen, approximate, nomkstream)?;
        Ok(slf)
    }

    #[pyo3(signature = (key, group, *ids))]
    pub fn xack(
        slf: Py<Self>,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        group: String,
        ids: &Bound<'_, PyAny>,
    ) -> PyResult<Py<Self>> {
        slf.borrow(py).inner.queue_xack(py, key, group, ids)?;
        Ok(slf)
    }

    #[pyo3(signature = (key, *ids))]
    pub fn xdel(
        slf: Py<Self>,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        ids: &Bound<'_, PyAny>,
    ) -> PyResult<Py<Self>> {
        slf.borrow(py).inner.queue_xdel(py, key, ids)?;
        Ok(slf)
    }

    #[pyo3(signature = (key, members, *, nx = false, xx = false, gt = false, lt = false, ch = false))]
    pub fn zadd(
        slf: Py<Self>,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        members: &Bound<'_, PyAny>,
        nx: bool,
        xx: bool,
        gt: bool,
        lt: bool,
        ch: bool,
    ) -> PyResult<Py<Self>> {
        slf.borrow(py)
            .inner
            .queue_zadd(py, key, members, nx, xx, gt, lt, ch)?;
        Ok(slf)
    }

    #[pyo3(signature = (script, keys = None, args = None))]
    pub fn eval(
        slf: Py<Self>,
        py: Python<'_>,
        script: &Bound<'_, PyAny>,
        keys: Option<&Bound<'_, PyAny>>,
        args: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<Self>> {
        slf.borrow(py).inner.queue_eval(script, keys, args)?;
        Ok(slf)
    }

    #[pyo3(signature = (sha1, keys = None, args = None))]
    pub fn evalsha(
        slf: Py<Self>,
        py: Python<'_>,
        sha1: String,
        keys: Option<&Bound<'_, PyAny>>,
        args: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<Self>> {
        slf.borrow(py).inner.queue_evalsha(sha1, keys, args)?;
        Ok(slf)
    }

    #[pyo3(signature = (*args))]
    pub fn execute_command(
        slf: Py<Self>,
        py: Python<'_>,
        args: &Bound<'_, PyAny>,
    ) -> PyResult<Py<Self>> {
        slf.borrow(py).inner.queue_execute_command(py, args)?;
        Ok(slf)
    }


            $($tail)*
        }
    };
}

define_valkey_pipeline!(SyncValkeyPipeline, {
    pub fn execute(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let queued = self.inner.drain_all();
        let items = exec_sync_valkey(
            py,
            &self.inner.engine,
            exec_pipeline(
                Arc::clone(&self.inner.engine),
                queued,
                self.inner.transaction,
            ),
        )?;
        reply_pipeline(py, items)
    }

    pub fn __enter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    #[pyo3(signature = (_exc_type = None, _exc_val = None, _exc_tb = None))]
    pub fn __exit__(
        &self,
        _exc_type: Option<&Bound<'_, PyAny>>,
        _exc_val: Option<&Bound<'_, PyAny>>,
        _exc_tb: Option<&Bound<'_, PyAny>>,
    ) -> bool {
        self.inner.clear();
        false
    }
});

define_valkey_pipeline!(AsyncValkeyPipeline, {
    pub fn execute<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, TaskAwaitable>> {
        let queued = self.inner.drain_all();
        spawn_valkey_cmd_task(
            py,
            &self.inner.engine.effective_config(),
            exec_pipeline(
                Arc::clone(&self.inner.engine),
                queued,
                self.inner.transaction,
            ),
            reply_pipeline,
        )
    }

    pub fn __aenter__<'py>(slf: Py<Self>, py: Python<'py>) -> PyResult<Bound<'py, TaskAwaitable>> {
        spawn_valkey_task(py, async move { Ok(slf) }, |_py, obj| Ok(obj.into_any()))
    }

    #[pyo3(signature = (_exc_type = None, _exc_val = None, _exc_tb = None))]
    pub fn __aexit__<'py>(
        &self,
        py: Python<'py>,
        _exc_type: Option<&Bound<'_, PyAny>>,
        _exc_val: Option<&Bound<'_, PyAny>>,
        _exc_tb: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.inner.clear();
        spawn_valkey_task(py, async move { Ok(false) }, reply_bool)
    }
});
