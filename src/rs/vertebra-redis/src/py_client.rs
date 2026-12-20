//! PyO3 client and pipeline bindings for Redis delegating to `vertebra_resp` macros.

use std::sync::Arc;

use pyo3::prelude::*;
use vertebra_db::py_async::{TaskAwaitable, block_on_db, spawn_rust_db_task_with_attr};
use vertebra_resp::client::RespEngine;
use vertebra_resp::config::{
    RedisBuildOptions, RedisTopologyMode, RespConfig, extract_gcp_auth_source, parse_tls_profile,
};
use vertebra_resp::error::RespError;
use vertebra_resp::py_commands::{exec_raw_pipeline, reply_resp_list};

use crate::pubsub::{AsyncRedisListener, SyncRedisListener};

pub const REDIS_COMPLETION_DRAINER_ATTR: &str = "_vertebra_redis_completion_drainer";

#[allow(
    clippy::too_many_arguments,
    reason = "Matches existing Redis client constructor parameters"
)]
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

vertebra_resp::define_redis_pipeline!(
    SyncRedisPipeline,
    module = "vertebra.db.adapters.redis._native",
    {
        pub fn results(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
            let cmds = std::mem::take(&mut *self.commands.lock());
            let results = exec_sync(
                py,
                exec_raw_pipeline(Arc::clone(&self.engine), cmds, self.atomic),
            )?;
            reply_resp_list(py, results)
        }
    }
);

vertebra_resp::define_redis_pipeline!(
    AsyncRedisPipeline,
    module = "vertebra.db.adapters.redis._native",
    {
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
);

vertebra_resp::define_redis_client!(
    sync,
    struct_name = SyncRedisClient,
    module = "vertebra.db.adapters.redis._native",
    pipeline = SyncRedisPipeline,
    listener = SyncRedisListener,
    build_engine = build_engine_from_args,
    exec_sync = exec_sync,
);

vertebra_resp::define_redis_client!(
    async,
    struct_name = AsyncRedisClient,
    module = "vertebra.db.adapters.redis._native",
    pipeline = AsyncRedisPipeline,
    listener = AsyncRedisListener,
    build_engine = build_engine_from_args,
    spawn_task = spawn_task,
);
