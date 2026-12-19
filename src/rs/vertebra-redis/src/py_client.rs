//! PyO3 client and pipeline bindings for Redis delegating to `vertebra_resp::py_commands`.

use std::sync::Arc;

use parking_lot::Mutex;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use vertebra_db::py_async::{TaskAwaitable, block_on_db, spawn_rust_db_task_with_attr};
use vertebra_resp::client::RespEngine;
use vertebra_resp::client::py_helpers::{
    parse_redis_fields, parse_redis_streams_arg, parse_redis_zadd_mapping, py_seq_to_redis_args,
    py_to_redis_arg, slot_map_to_py_dict,
};
use vertebra_resp::config::{
    RedisBuildOptions, RedisTopologyMode, RespConfig, extract_gcp_auth_source, parse_tls_profile,
};
use vertebra_resp::error::RespError;
use vertebra_resp::py_commands::{
    SetOptions, XAddOptions, XAutoClaimOptions, XReadGroupOptions, ZAddOptions,
    ZRangeByScoreOptions, exec_command, exec_connect, exec_del, exec_eval, exec_flushdb, exec_get,
    exec_pttl, exec_publish, exec_raw_pipeline, exec_reconnect, exec_scan, exec_set, exec_spublish,
    exec_unlink, exec_xack, exec_xadd, exec_xautoclaim, exec_xdel, exec_xgroup_create, exec_xrange,
    exec_xreadgroup, exec_zadd, exec_zrangebyscore, exec_zrem, reply_bool, reply_bool_as_none,
    reply_bytes, reply_int, reply_none, reply_opt_bytes, reply_opt_bytes_option,
    reply_pttl_or_missing, reply_pttl_or_missing_py, reply_resp, reply_resp_list, reply_scan,
};

use crate::pubsub::{AsyncRedisListener, SyncRedisListener};

pub const REDIS_COMPLETION_DRAINER_ATTR: &str = "_vertebra_redis_completion_drainer";

/// Reject `SET` option combinations Redis cannot honor before any command is queued.
fn validate_set_options(ex: Option<i64>, px: Option<i64>, nx: bool, xx: bool) -> PyResult<()> {
    if ex.is_some() && px.is_some() {
        return Err(PyValueError::new_err("set() accepts ex or px, not both"));
    }
    if nx && xx {
        return Err(PyValueError::new_err("set() accepts nx or xx, not both"));
    }
    Ok(())
}

fn build_engine_from_args(
    py: Python<'_>,
    url: &str,
    username: Option<String>,
    password: Option<String>,
    client_name: String,
    protocol: u8,
    topology: &str,
    sentinel_master_name: Option<String>,
    sentinel_nodes: Vec<(String, u16)>,
    cluster_nodes: Vec<(String, u16)>,
    max_redirections: usize,
    enable_client_side_caching: bool,
    client_tracking_prefixes: Vec<String>,
    client_cache_capacity: usize,
    client_cache_ttl_seconds: Option<f64>,
    enable_gcp_iam_auth: bool,
    token_cache_capsule: Option<&Bound<'_, PyAny>>,
    max_connections: usize,
    tls_profile: &str,
    sentinel_username: Option<String>,
    sentinel_password: Option<String>,
    shared_pubsub_socket: bool,
    read_from_replicas: bool,
    enable_capa_redirect: bool,
) -> PyResult<Arc<RespEngine>> {
    if sentinel_username.as_deref().is_some_and(|u| !u.is_empty())
        && sentinel_password.as_deref().is_none_or(str::is_empty)
    {
        return Err(RespError::config(
            "sentinel_username requires sentinel_password to be configured",
        )
        .to_py_err(py));
    }
    let mode = RedisTopologyMode::parse(topology).map_err(|e| e.to_py_err(py))?;
    let tls_profile = parse_tls_profile(tls_profile).map_err(|e| e.to_py_err(py))?;
    let gcp_auth = match token_cache_capsule {
        Some(obj) if !obj.is_none() => Some(extract_gcp_auth_source(py, obj)?),
        _ => None,
    };
    let options = RedisBuildOptions {
        sentinel_username,
        sentinel_password,
        shared_pubsub_socket,
        read_from_replicas,
        enable_capa_redirect,
        ..Default::default()
    };
    let cfg = RespConfig::build_redis_with_options(
        url,
        username,
        password,
        client_name,
        protocol,
        mode,
        sentinel_master_name,
        sentinel_nodes,
        cluster_nodes,
        max_redirections,
        enable_client_side_caching,
        client_tracking_prefixes,
        client_cache_capacity,
        client_cache_ttl_seconds,
        enable_gcp_iam_auth,
        gcp_auth,
        max_connections,
        tls_profile,
        options,
    )
    .map_err(|e| e.to_py_err(py))?;
    Ok(RespEngine::new(Arc::new(cfg)))
}

fn extract_id_strings(ids: &Bound<'_, PyAny>) -> PyResult<Vec<String>> {
    let raw = py_seq_to_redis_args(ids)?;
    Ok(raw
        .into_iter()
        .map(|b| String::from_utf8_lossy(&b).into_owned())
        .collect())
}

fn exec_sync<F, T>(py: Python<'_>, fut: F) -> PyResult<T>
where
    F: std::future::Future<Output = Result<T, RespError>> + Send,
    T: Send,
{
    py.detach(|| block_on_db(fut)).map_err(|e| e.to_py_err(py))
}

fn spawn_task<F, T, MapOk>(py: Python<'_>, fut: F, map_ok: MapOk) -> PyResult<TaskAwaitable>
where
    F: std::future::Future<Output = Result<T, RespError>> + Send + 'static,
    T: Send + 'static,
    MapOk: FnOnce(Python<'_>, T) -> PyResult<Py<PyAny>> + Send + 'static,
{
    spawn_rust_db_task_with_attr(
        py,
        fut,
        map_ok,
        |py, err| err.to_py_err(py),
        REDIS_COMPLETION_DRAINER_ATTR,
    )
}

// --- Pipelines ---

#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        name = "SyncRedisPipeline",
        module = "vertebra.db.adapters.redis._native",
        frozen,
        immutable_type,
        weakref,
        freelist = 128
    )
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(
        name = "SyncRedisPipeline",
        module = "vertebra.db.adapters.redis._native",
        frozen,
        immutable_type,
        weakref
    )
)]
pub struct SyncRedisPipeline {
    engine: Arc<RespEngine>,
    commands: Mutex<Vec<Vec<Vec<u8>>>>,
    atomic: bool,
}

#[pymethods]
impl SyncRedisPipeline {
    pub fn execute_command(slf: PyRef<'_, Self>, args: Bound<'_, PyAny>) -> PyResult<Py<Self>> {
        slf.commands.lock().push(py_seq_to_redis_args(&args)?);
        Ok(slf.into())
    }

    pub fn results(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let cmds = std::mem::take(&mut *self.commands.lock());
        let results = exec_sync(
            py,
            exec_raw_pipeline(Arc::clone(&self.engine), cmds, self.atomic),
        )?;
        reply_resp_list(py, results)
    }
}

#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        name = "AsyncRedisPipeline",
        module = "vertebra.db.adapters.redis._native",
        frozen,
        immutable_type,
        weakref,
        freelist = 128
    )
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(
        name = "AsyncRedisPipeline",
        module = "vertebra.db.adapters.redis._native",
        frozen,
        immutable_type,
        weakref
    )
)]
pub struct AsyncRedisPipeline {
    engine: Arc<RespEngine>,
    commands: Mutex<Vec<Vec<Vec<u8>>>>,
    atomic: bool,
}

#[pymethods]
impl AsyncRedisPipeline {
    pub fn execute_command(slf: PyRef<'_, Self>, args: Bound<'_, PyAny>) -> PyResult<Py<Self>> {
        slf.commands.lock().push(py_seq_to_redis_args(&args)?);
        Ok(slf.into())
    }

    pub fn results(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        let cmds = std::mem::take(&mut *self.commands.lock());
        spawn_task(
            py,
            exec_raw_pipeline(Arc::clone(&self.engine), cmds, self.atomic),
            reply_resp_list,
        )
    }

    pub fn submit_results(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        self.results(py)
    }
}

// --- SyncRedisClient ---

#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        name = "SyncRedisClient",
        module = "vertebra.db.adapters.redis._native",
        frozen,
        immutable_type,
        weakref,
        freelist = 128
    )
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(
        name = "SyncRedisClient",
        module = "vertebra.db.adapters.redis._native",
        frozen,
        immutable_type,
        weakref
    )
)]
pub struct SyncRedisClient {
    engine: Arc<RespEngine>,
}

#[pymethods]
impl SyncRedisClient {
    #[new]
    #[pyo3(signature = (
        url,
        username = None,
        password = None,
        client_name = "vertebra".to_string(),
        protocol = 3,
        topology = "standalone",
        sentinel_master_name = None,
        sentinel_nodes = Vec::new(),
        cluster_nodes = Vec::new(),
        max_redirections = 5,
        enable_client_side_caching = false,
        client_tracking_prefixes = Vec::new(),
        client_cache_capacity = 4096,
        client_cache_ttl_seconds = None,
        enable_gcp_iam_auth = false,
        token_cache_capsule = None,
        max_connections = 32,
        tls_profile = "compatible",
        sentinel_username = None,
        sentinel_password = None,
        shared_pubsub_socket = false,
        read_from_replicas = false,
        enable_capa_redirect = false
    ))]
    pub fn new(
        py: Python<'_>,
        url: &str,
        username: Option<String>,
        password: Option<String>,
        client_name: String,
        protocol: u8,
        topology: &str,
        sentinel_master_name: Option<String>,
        sentinel_nodes: Vec<(String, u16)>,
        cluster_nodes: Vec<(String, u16)>,
        max_redirections: usize,
        enable_client_side_caching: bool,
        client_tracking_prefixes: Vec<String>,
        client_cache_capacity: usize,
        client_cache_ttl_seconds: Option<f64>,
        enable_gcp_iam_auth: bool,
        token_cache_capsule: Option<&Bound<'_, PyAny>>,
        max_connections: usize,
        tls_profile: &str,
        sentinel_username: Option<String>,
        sentinel_password: Option<String>,
        shared_pubsub_socket: bool,
        read_from_replicas: bool,
        enable_capa_redirect: bool,
    ) -> PyResult<Self> {
        let engine = build_engine_from_args(
            py,
            url,
            username,
            password,
            client_name,
            protocol,
            topology,
            sentinel_master_name,
            sentinel_nodes,
            cluster_nodes,
            max_redirections,
            enable_client_side_caching,
            client_tracking_prefixes,
            client_cache_capacity,
            client_cache_ttl_seconds,
            enable_gcp_iam_auth,
            token_cache_capsule,
            max_connections,
            tls_profile,
            sentinel_username,
            sentinel_password,
            shared_pubsub_socket,
            read_from_replicas,
            enable_capa_redirect,
        )?;
        Ok(Self { engine })
    }

    #[getter]
    pub fn closed(&self) -> bool {
        self.engine.is_closed()
    }

    pub fn connect(&self, py: Python<'_>) -> PyResult<()> {
        exec_sync(py, exec_connect(Arc::clone(&self.engine)))
    }

    pub fn close(&self) {
        self.engine.close_sync();
    }

    #[pyo3(signature = (password = None))]
    pub fn reconnect(&self, py: Python<'_>, password: Option<&str>) -> PyResult<()> {
        exec_sync(
            py,
            exec_reconnect(Arc::clone(&self.engine), password.map(str::to_string)),
        )
    }

    pub fn get(&self, py: Python<'_>, key: Bound<'_, PyAny>) -> PyResult<Option<Py<PyAny>>> {
        let res = exec_sync(
            py,
            exec_get(Arc::clone(&self.engine), py_to_redis_arg(&key)?),
        )?;
        Ok(reply_opt_bytes_option(py, res))
    }

    #[pyo3(signature = (key, value, ex = None, px = None, nx = false, xx = false))]
    pub fn set(
        &self,
        py: Python<'_>,
        key: Bound<'_, PyAny>,
        value: Bound<'_, PyAny>,
        ex: Option<i64>,
        px: Option<i64>,
        nx: bool,
        xx: bool,
    ) -> PyResult<bool> {
        validate_set_options(ex, px, nx, xx)?;
        exec_sync(
            py,
            exec_set(
                Arc::clone(&self.engine),
                py_to_redis_arg(&key)?,
                py_to_redis_arg(&value)?,
                SetOptions { px, ex, nx, xx },
            ),
        )
    }

    pub fn delete(&self, py: Python<'_>, keys: Bound<'_, PyAny>) -> PyResult<i64> {
        let ks = py_seq_to_redis_args(&keys)?;
        if ks.is_empty() {
            return Ok(0);
        }
        exec_sync(py, exec_del(Arc::clone(&self.engine), ks, false))
    }

    pub fn unlink(&self, py: Python<'_>, keys: Bound<'_, PyAny>) -> PyResult<i64> {
        let ks = py_seq_to_redis_args(&keys)?;
        if ks.is_empty() {
            return Ok(0);
        }
        exec_sync(py, exec_unlink(Arc::clone(&self.engine), ks, false))
    }

    pub fn pttl(&self, py: Python<'_>, key: Bound<'_, PyAny>) -> PyResult<i64> {
        let resp = exec_sync(
            py,
            exec_pttl(Arc::clone(&self.engine), py_to_redis_arg(&key)?),
        )?;
        Ok(reply_pttl_or_missing(resp))
    }

    #[pyo3(signature = (cursor = 0, match_pattern = None, count = None))]
    pub fn scan(
        &self,
        py: Python<'_>,
        cursor: u64,
        match_pattern: Option<String>,
        count: Option<u64>,
    ) -> PyResult<Py<PyAny>> {
        let res = exec_sync(
            py,
            exec_scan(Arc::clone(&self.engine), cursor, match_pattern, count),
        )?;
        reply_scan(py, res)
    }

    pub fn flushdb(&self, py: Python<'_>) -> PyResult<()> {
        let _ = exec_sync(py, exec_flushdb(Arc::clone(&self.engine), false))?;
        Ok(())
    }

    pub fn publish(
        &self,
        py: Python<'_>,
        channel: &str,
        message: Bound<'_, PyAny>,
    ) -> PyResult<i64> {
        exec_sync(
            py,
            exec_publish(
                Arc::clone(&self.engine),
                channel.to_string(),
                py_to_redis_arg(&message)?,
            ),
        )
    }

    pub fn spublish(
        &self,
        py: Python<'_>,
        shard_channel: &str,
        message: Bound<'_, PyAny>,
    ) -> PyResult<i64> {
        exec_sync(
            py,
            exec_spublish(
                Arc::clone(&self.engine),
                shard_channel.to_string(),
                py_to_redis_arg(&message)?,
            ),
        )
    }

    pub fn execute_command(&self, py: Python<'_>, args: Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let val = exec_sync(
            py,
            exec_command(Arc::clone(&self.engine), py_seq_to_redis_args(&args)?),
        )?;
        reply_resp(py, val)
    }

    #[pyo3(signature = (atomic = false))]
    pub fn pipeline(&self, atomic: bool) -> SyncRedisPipeline {
        SyncRedisPipeline {
            engine: Arc::clone(&self.engine),
            commands: Mutex::new(Vec::new()),
            atomic,
        }
    }

    pub fn eval_script(
        &self,
        py: Python<'_>,
        script: &str,
        keys: Bound<'_, PyAny>,
        args: Bound<'_, PyAny>,
    ) -> PyResult<Py<PyAny>> {
        let val = exec_sync(
            py,
            exec_eval(
                Arc::clone(&self.engine),
                script.as_bytes().to_vec(),
                py_seq_to_redis_args(&keys)?,
                py_seq_to_redis_args(&args)?,
            ),
        )?;
        reply_resp(py, val)
    }

    pub fn create_listener(&self) -> SyncRedisListener {
        SyncRedisListener::from_engine(Arc::clone(&self.engine))
    }

    pub fn listener(&self) -> SyncRedisListener {
        self.create_listener()
    }

    pub fn cached_keys(&self) -> Vec<String> {
        self.engine.cached_keys()
    }

    pub fn drain_invalidations(&self) -> Vec<String> {
        self.engine.drain_invalidations()
    }

    pub fn slot_map(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        slot_map_to_py_dict(py, self.engine.slot_map())
    }

    #[pyo3(signature = (stream, group, id = "$", mkstream = false))]
    pub fn xgroup_create(
        &self,
        py: Python<'_>,
        stream: &str,
        group: &str,
        id: &str,
        mkstream: bool,
    ) -> PyResult<bool> {
        exec_sync(
            py,
            exec_xgroup_create(
                Arc::clone(&self.engine),
                stream.as_bytes().to_vec(),
                group.to_string(),
                id.to_string(),
                mkstream,
                true,
            ),
        )
    }

    #[pyo3(signature = (stream, fields, id = "*", maxlen = None, approximate = true))]
    pub fn xadd(
        &self,
        py: Python<'_>,
        stream: &str,
        fields: Bound<'_, PyAny>,
        id: &str,
        maxlen: Option<u64>,
        approximate: bool,
    ) -> PyResult<Py<PyAny>> {
        let entry_id = exec_sync(
            py,
            exec_xadd(
                Arc::clone(&self.engine),
                stream.as_bytes().to_vec(),
                parse_redis_fields(&fields)?,
                XAddOptions {
                    id: id.to_string(),
                    maxlen,
                    approximate,
                    nomkstream: false,
                },
            ),
        )?;
        reply_bytes(py, entry_id)
    }

    #[pyo3(signature = (group, consumer, streams_obj, count = None, block_ms = None))]
    pub fn xreadgroup(
        &self,
        py: Python<'_>,
        group: &str,
        consumer: &str,
        streams_obj: Bound<'_, PyAny>,
        count: Option<u64>,
        block_ms: Option<u64>,
    ) -> PyResult<Py<PyAny>> {
        let val = exec_sync(
            py,
            exec_xreadgroup(
                Arc::clone(&self.engine),
                group.to_string(),
                consumer.to_string(),
                parse_redis_streams_arg(&streams_obj)?,
                XReadGroupOptions {
                    count,
                    block_ms,
                    noack: false,
                },
            ),
        )?;
        reply_resp(py, val)
    }

    pub fn xack(
        &self,
        py: Python<'_>,
        stream: &str,
        group: &str,
        ids: Bound<'_, PyAny>,
    ) -> PyResult<i64> {
        let id_list = extract_id_strings(&ids)?;
        if id_list.is_empty() {
            return Ok(0);
        }
        exec_sync(
            py,
            exec_xack(
                Arc::clone(&self.engine),
                stream.as_bytes().to_vec(),
                group.to_string(),
                id_list,
                true,
            ),
        )
    }

    #[pyo3(signature = (stream, group, consumer, min_idle_ms, start_id = "0-0", count = None))]
    pub fn xautoclaim(
        &self,
        py: Python<'_>,
        stream: &str,
        group: &str,
        consumer: &str,
        min_idle_ms: u64,
        start_id: &str,
        count: Option<u64>,
    ) -> PyResult<Py<PyAny>> {
        let val = exec_sync(
            py,
            exec_xautoclaim(
                Arc::clone(&self.engine),
                stream.as_bytes().to_vec(),
                group.to_string(),
                consumer.to_string(),
                XAutoClaimOptions {
                    min_idle_ms,
                    start_id: start_id.to_string(),
                    count,
                    justid: false,
                },
            ),
        )?;
        reply_resp(py, val)
    }

    #[pyo3(signature = (stream, start = "-", end = "+", count = None))]
    pub fn xrange(
        &self,
        py: Python<'_>,
        stream: &str,
        start: &str,
        end: &str,
        count: Option<u64>,
    ) -> PyResult<Py<PyAny>> {
        let val = exec_sync(
            py,
            exec_xrange(
                Arc::clone(&self.engine),
                stream.as_bytes().to_vec(),
                start.to_string(),
                end.to_string(),
                count,
            ),
        )?;
        reply_resp(py, val)
    }

    pub fn xdel(&self, py: Python<'_>, stream: &str, ids: Bound<'_, PyAny>) -> PyResult<i64> {
        let id_list = extract_id_strings(&ids)?;
        if id_list.is_empty() {
            return Ok(0);
        }
        exec_sync(
            py,
            exec_xdel(
                Arc::clone(&self.engine),
                stream.as_bytes().to_vec(),
                id_list,
                true,
            ),
        )
    }

    pub fn zadd(&self, py: Python<'_>, key: &str, mapping: Bound<'_, PyAny>) -> PyResult<i64> {
        let parsed = parse_redis_zadd_mapping(&mapping)?;
        if parsed.is_empty() {
            return Ok(0);
        }
        exec_sync(
            py,
            exec_zadd(
                Arc::clone(&self.engine),
                key.as_bytes().to_vec(),
                parsed,
                ZAddOptions {
                    allow_empty: true,
                    ..Default::default()
                },
            ),
        )
    }

    #[pyo3(signature = (key, min, max, withscores = false, offset = None, count = None))]
    pub fn zrangebyscore(
        &self,
        py: Python<'_>,
        key: &str,
        min: &str,
        max: &str,
        withscores: bool,
        offset: Option<u64>,
        count: Option<u64>,
    ) -> PyResult<Py<PyAny>> {
        let val = exec_sync(
            py,
            exec_zrangebyscore(
                Arc::clone(&self.engine),
                key.as_bytes().to_vec(),
                min.to_string(),
                max.to_string(),
                ZRangeByScoreOptions {
                    withscores,
                    offset,
                    count,
                },
            ),
        )?;
        reply_resp(py, val)
    }

    pub fn zrem(&self, py: Python<'_>, key: &str, members: Bound<'_, PyAny>) -> PyResult<i64> {
        exec_sync(
            py,
            exec_zrem(
                Arc::clone(&self.engine),
                key.as_bytes().to_vec(),
                py_seq_to_redis_args(&members)?,
            ),
        )
    }
}

// --- AsyncRedisClient ---

#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        name = "AsyncRedisClient",
        module = "vertebra.db.adapters.redis._native",
        frozen,
        immutable_type,
        weakref,
        freelist = 128
    )
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(
        name = "AsyncRedisClient",
        module = "vertebra.db.adapters.redis._native",
        frozen,
        immutable_type,
        weakref
    )
)]
pub struct AsyncRedisClient {
    engine: Arc<RespEngine>,
}

#[pymethods]
impl AsyncRedisClient {
    #[new]
    #[pyo3(signature = (
        url,
        username = None,
        password = None,
        client_name = "vertebra".to_string(),
        protocol = 3,
        topology = "standalone",
        sentinel_master_name = None,
        sentinel_nodes = Vec::new(),
        cluster_nodes = Vec::new(),
        max_redirections = 5,
        enable_client_side_caching = false,
        client_tracking_prefixes = Vec::new(),
        client_cache_capacity = 4096,
        client_cache_ttl_seconds = None,
        enable_gcp_iam_auth = false,
        token_cache_capsule = None,
        max_connections = 32,
        tls_profile = "compatible",
        sentinel_username = None,
        sentinel_password = None,
        shared_pubsub_socket = false,
        read_from_replicas = false,
        enable_capa_redirect = false
    ))]
    pub fn new(
        py: Python<'_>,
        url: &str,
        username: Option<String>,
        password: Option<String>,
        client_name: String,
        protocol: u8,
        topology: &str,
        sentinel_master_name: Option<String>,
        sentinel_nodes: Vec<(String, u16)>,
        cluster_nodes: Vec<(String, u16)>,
        max_redirections: usize,
        enable_client_side_caching: bool,
        client_tracking_prefixes: Vec<String>,
        client_cache_capacity: usize,
        client_cache_ttl_seconds: Option<f64>,
        enable_gcp_iam_auth: bool,
        token_cache_capsule: Option<&Bound<'_, PyAny>>,
        max_connections: usize,
        tls_profile: &str,
        sentinel_username: Option<String>,
        sentinel_password: Option<String>,
        shared_pubsub_socket: bool,
        read_from_replicas: bool,
        enable_capa_redirect: bool,
    ) -> PyResult<Self> {
        let engine = build_engine_from_args(
            py,
            url,
            username,
            password,
            client_name,
            protocol,
            topology,
            sentinel_master_name,
            sentinel_nodes,
            cluster_nodes,
            max_redirections,
            enable_client_side_caching,
            client_tracking_prefixes,
            client_cache_capacity,
            client_cache_ttl_seconds,
            enable_gcp_iam_auth,
            token_cache_capsule,
            max_connections,
            tls_profile,
            sentinel_username,
            sentinel_password,
            shared_pubsub_socket,
            read_from_replicas,
            enable_capa_redirect,
        )?;
        Ok(Self { engine })
    }

    #[getter]
    pub fn closed(&self) -> bool {
        self.engine.is_closed()
    }

    pub fn connect(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        spawn_task(py, exec_connect(Arc::clone(&self.engine)), reply_none)
    }

    pub fn close(&self) {
        self.engine.close_sync();
    }

    #[pyo3(signature = (password = None))]
    pub fn reconnect(&self, py: Python<'_>, password: Option<&str>) -> PyResult<TaskAwaitable> {
        spawn_task(
            py,
            exec_reconnect(Arc::clone(&self.engine), password.map(str::to_string)),
            reply_none,
        )
    }

    pub fn get(&self, py: Python<'_>, key: Bound<'_, PyAny>) -> PyResult<TaskAwaitable> {
        spawn_task(
            py,
            exec_get(Arc::clone(&self.engine), py_to_redis_arg(&key)?),
            reply_opt_bytes,
        )
    }

    #[pyo3(signature = (key, value, ex = None, px = None, nx = false, xx = false))]
    pub fn set(
        &self,
        py: Python<'_>,
        key: Bound<'_, PyAny>,
        value: Bound<'_, PyAny>,
        ex: Option<i64>,
        px: Option<i64>,
        nx: bool,
        xx: bool,
    ) -> PyResult<TaskAwaitable> {
        validate_set_options(ex, px, nx, xx)?;
        spawn_task(
            py,
            exec_set(
                Arc::clone(&self.engine),
                py_to_redis_arg(&key)?,
                py_to_redis_arg(&value)?,
                SetOptions { px, ex, nx, xx },
            ),
            reply_bool,
        )
    }

    pub fn delete(&self, py: Python<'_>, keys: Bound<'_, PyAny>) -> PyResult<TaskAwaitable> {
        spawn_task(
            py,
            exec_del(
                Arc::clone(&self.engine),
                py_seq_to_redis_args(&keys)?,
                false,
            ),
            reply_int,
        )
    }

    pub fn unlink(&self, py: Python<'_>, keys: Bound<'_, PyAny>) -> PyResult<TaskAwaitable> {
        spawn_task(
            py,
            exec_unlink(
                Arc::clone(&self.engine),
                py_seq_to_redis_args(&keys)?,
                false,
            ),
            reply_int,
        )
    }

    pub fn pttl(&self, py: Python<'_>, key: Bound<'_, PyAny>) -> PyResult<TaskAwaitable> {
        spawn_task(
            py,
            exec_pttl(Arc::clone(&self.engine), py_to_redis_arg(&key)?),
            reply_pttl_or_missing_py,
        )
    }

    #[pyo3(signature = (cursor = 0, match_pattern = None, count = None))]
    pub fn scan(
        &self,
        py: Python<'_>,
        cursor: u64,
        match_pattern: Option<String>,
        count: Option<u64>,
    ) -> PyResult<TaskAwaitable> {
        spawn_task(
            py,
            exec_scan(Arc::clone(&self.engine), cursor, match_pattern, count),
            reply_scan,
        )
    }

    pub fn flushdb(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        spawn_task(
            py,
            exec_flushdb(Arc::clone(&self.engine), false),
            reply_bool_as_none,
        )
    }

    pub fn publish(
        &self,
        py: Python<'_>,
        channel: &str,
        message: Bound<'_, PyAny>,
    ) -> PyResult<TaskAwaitable> {
        spawn_task(
            py,
            exec_publish(
                Arc::clone(&self.engine),
                channel.to_string(),
                py_to_redis_arg(&message)?,
            ),
            reply_int,
        )
    }

    pub fn spublish(
        &self,
        py: Python<'_>,
        shard_channel: &str,
        message: Bound<'_, PyAny>,
    ) -> PyResult<TaskAwaitable> {
        spawn_task(
            py,
            exec_spublish(
                Arc::clone(&self.engine),
                shard_channel.to_string(),
                py_to_redis_arg(&message)?,
            ),
            reply_int,
        )
    }

    pub fn execute_command(
        &self,
        py: Python<'_>,
        args: Bound<'_, PyAny>,
    ) -> PyResult<TaskAwaitable> {
        spawn_task(
            py,
            exec_command(Arc::clone(&self.engine), py_seq_to_redis_args(&args)?),
            reply_resp,
        )
    }

    #[pyo3(signature = (atomic = false))]
    pub fn pipeline(&self, atomic: bool) -> AsyncRedisPipeline {
        AsyncRedisPipeline {
            engine: Arc::clone(&self.engine),
            commands: Mutex::new(Vec::new()),
            atomic,
        }
    }

    pub fn eval_script(
        &self,
        py: Python<'_>,
        script: &str,
        keys: Bound<'_, PyAny>,
        args: Bound<'_, PyAny>,
    ) -> PyResult<TaskAwaitable> {
        spawn_task(
            py,
            exec_eval(
                Arc::clone(&self.engine),
                script.as_bytes().to_vec(),
                py_seq_to_redis_args(&keys)?,
                py_seq_to_redis_args(&args)?,
            ),
            reply_resp,
        )
    }

    pub fn create_listener(&self) -> AsyncRedisListener {
        AsyncRedisListener::from_engine(Arc::clone(&self.engine))
    }

    pub fn listener(&self) -> AsyncRedisListener {
        self.create_listener()
    }

    pub fn cached_keys(&self) -> Vec<String> {
        self.engine.cached_keys()
    }

    pub fn drain_invalidations(&self) -> Vec<String> {
        self.engine.drain_invalidations()
    }

    pub fn slot_map(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        slot_map_to_py_dict(py, self.engine.slot_map())
    }

    #[pyo3(signature = (stream, group, id = "$", mkstream = false))]
    pub fn xgroup_create(
        &self,
        py: Python<'_>,
        stream: &str,
        group: &str,
        id: &str,
        mkstream: bool,
    ) -> PyResult<TaskAwaitable> {
        spawn_task(
            py,
            exec_xgroup_create(
                Arc::clone(&self.engine),
                stream.as_bytes().to_vec(),
                group.to_string(),
                id.to_string(),
                mkstream,
                true,
            ),
            reply_bool,
        )
    }

    #[pyo3(signature = (stream, fields, id = "*", maxlen = None, approximate = true))]
    pub fn xadd(
        &self,
        py: Python<'_>,
        stream: &str,
        fields: Bound<'_, PyAny>,
        id: &str,
        maxlen: Option<u64>,
        approximate: bool,
    ) -> PyResult<TaskAwaitable> {
        spawn_task(
            py,
            exec_xadd(
                Arc::clone(&self.engine),
                stream.as_bytes().to_vec(),
                parse_redis_fields(&fields)?,
                XAddOptions {
                    id: id.to_string(),
                    maxlen,
                    approximate,
                    nomkstream: false,
                },
            ),
            reply_bytes,
        )
    }

    #[pyo3(signature = (group, consumer, streams_obj, count = None, block_ms = None))]
    pub fn xreadgroup(
        &self,
        py: Python<'_>,
        group: &str,
        consumer: &str,
        streams_obj: Bound<'_, PyAny>,
        count: Option<u64>,
        block_ms: Option<u64>,
    ) -> PyResult<TaskAwaitable> {
        spawn_task(
            py,
            exec_xreadgroup(
                Arc::clone(&self.engine),
                group.to_string(),
                consumer.to_string(),
                parse_redis_streams_arg(&streams_obj)?,
                XReadGroupOptions {
                    count,
                    block_ms,
                    noack: false,
                },
            ),
            reply_resp,
        )
    }

    pub fn xack(
        &self,
        py: Python<'_>,
        stream: &str,
        group: &str,
        ids: Bound<'_, PyAny>,
    ) -> PyResult<TaskAwaitable> {
        spawn_task(
            py,
            exec_xack(
                Arc::clone(&self.engine),
                stream.as_bytes().to_vec(),
                group.to_string(),
                extract_id_strings(&ids)?,
                true,
            ),
            reply_int,
        )
    }

    #[pyo3(signature = (stream, group, consumer, min_idle_ms, start_id = "0-0", count = None))]
    pub fn xautoclaim(
        &self,
        py: Python<'_>,
        stream: &str,
        group: &str,
        consumer: &str,
        min_idle_ms: u64,
        start_id: &str,
        count: Option<u64>,
    ) -> PyResult<TaskAwaitable> {
        spawn_task(
            py,
            exec_xautoclaim(
                Arc::clone(&self.engine),
                stream.as_bytes().to_vec(),
                group.to_string(),
                consumer.to_string(),
                XAutoClaimOptions {
                    min_idle_ms,
                    start_id: start_id.to_string(),
                    count,
                    justid: false,
                },
            ),
            reply_resp,
        )
    }

    #[pyo3(signature = (stream, start = "-", end = "+", count = None))]
    pub fn xrange(
        &self,
        py: Python<'_>,
        stream: &str,
        start: &str,
        end: &str,
        count: Option<u64>,
    ) -> PyResult<TaskAwaitable> {
        spawn_task(
            py,
            exec_xrange(
                Arc::clone(&self.engine),
                stream.as_bytes().to_vec(),
                start.to_string(),
                end.to_string(),
                count,
            ),
            reply_resp,
        )
    }

    pub fn xdel(
        &self,
        py: Python<'_>,
        stream: &str,
        ids: Bound<'_, PyAny>,
    ) -> PyResult<TaskAwaitable> {
        spawn_task(
            py,
            exec_xdel(
                Arc::clone(&self.engine),
                stream.as_bytes().to_vec(),
                extract_id_strings(&ids)?,
                true,
            ),
            reply_int,
        )
    }

    pub fn zadd(
        &self,
        py: Python<'_>,
        key: &str,
        mapping: Bound<'_, PyAny>,
    ) -> PyResult<TaskAwaitable> {
        spawn_task(
            py,
            exec_zadd(
                Arc::clone(&self.engine),
                key.as_bytes().to_vec(),
                parse_redis_zadd_mapping(&mapping)?,
                ZAddOptions {
                    allow_empty: true,
                    ..Default::default()
                },
            ),
            reply_int,
        )
    }

    #[pyo3(signature = (key, min, max, withscores = false, offset = None, count = None))]
    pub fn zrangebyscore(
        &self,
        py: Python<'_>,
        key: &str,
        min: &str,
        max: &str,
        withscores: bool,
        offset: Option<u64>,
        count: Option<u64>,
    ) -> PyResult<TaskAwaitable> {
        spawn_task(
            py,
            exec_zrangebyscore(
                Arc::clone(&self.engine),
                key.as_bytes().to_vec(),
                min.to_string(),
                max.to_string(),
                ZRangeByScoreOptions {
                    withscores,
                    offset,
                    count,
                },
            ),
            reply_resp,
        )
    }

    pub fn zrem(
        &self,
        py: Python<'_>,
        key: &str,
        members: Bound<'_, PyAny>,
    ) -> PyResult<TaskAwaitable> {
        spawn_task(
            py,
            exec_zrem(
                Arc::clone(&self.engine),
                key.as_bytes().to_vec(),
                py_seq_to_redis_args(&members)?,
            ),
            reply_int,
        )
    }
}
