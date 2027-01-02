//! PyO3 client and pipeline bindings delegating to `vertebra_resp` macros.

#[cfg(feature = "pyo3")]
use std::sync::Arc;

#[cfg(feature = "pyo3")]
use pyo3::exceptions::PyTypeError;
#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
#[cfg(feature = "pyo3")]
use tokio::sync::Notify;
#[cfg(feature = "pyo3")]
use vertebra_db::py_async::{TaskAwaitable, block_on_db, spawn_rust_db_task_with_attr_and_cancel};
#[cfg(feature = "pyo3")]
use vertebra_resp::config::{RespConfig, await_pending_python_token};
#[cfg(feature = "pyo3")]
use vertebra_resp::error::RespError;
#[cfg(feature = "pyo3")]
use vertebra_resp::py_commands::{exec_pipeline, reply_bool, reply_none, reply_pipeline};

pub use vertebra_resp::client::{
    PipelineDecoder, QueuedCommand, RespEngine, build_hset_cmd, build_script_exec_cmd,
    build_set_cmd, classify_generic_command,
};

#[cfg(feature = "pyo3")]
use crate::VALKEY_COMPLETION_DRAINER_ATTR;
#[cfg(feature = "pyo3")]
use crate::config::ValkeyClientConfig;
#[cfg(feature = "pyo3")]
use crate::pubsub::{AsyncValkeyListener, SyncValkeyListener};

#[cfg(feature = "pyo3")]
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

#[cfg(feature = "pyo3")]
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

#[cfg(feature = "pyo3")]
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

#[cfg(feature = "pyo3")]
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

#[cfg(feature = "pyo3")]
vertebra_resp::define_valkey_client! {
    /// Synchronous native Valkey client releasing the Python GIL across blocking network calls.
    sync,
    struct_name = SyncValkeyClient,
    module = "vertebra.db.adapters.valkey._native",
    config_ty = ValkeyClientConfig,
    pipeline = SyncValkeyPipeline,
    listener = SyncValkeyListener,
    resolve_config = resolve_engine_config,
    {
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
    }
}

#[cfg(feature = "pyo3")]
impl SyncValkeyClient {
    fn exec<F, T>(&self, py: Python<'_>, fut: F) -> PyResult<T>
    where
        F: std::future::Future<Output = Result<T, RespError>> + Send,
        T: Send,
    {
        exec_sync_valkey(py, &self.engine, fut)
    }
}

#[cfg(feature = "pyo3")]
vertebra_resp::define_valkey_client! {
    /// Asynchronous native Valkey client resolving Python `asyncio.Future`s via Tokio completion queue.
    async,
    struct_name = AsyncValkeyClient,
    module = "vertebra.db.adapters.valkey._native",
    config_ty = ValkeyClientConfig,
    pipeline = AsyncValkeyPipeline,
    listener = AsyncValkeyListener,
    resolve_config = resolve_engine_config,
    {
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
    }
}

#[cfg(feature = "pyo3")]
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
        spawn_valkey_cmd_task(py, &self.engine.effective_config(), fut, map_ok)
    }
}

#[cfg(feature = "pyo3")]
vertebra_resp::define_valkey_pipeline!(
    SyncValkeyPipeline,
    module = "vertebra.db.adapters.valkey._native",
    {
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
    }
);

#[cfg(feature = "pyo3")]
vertebra_resp::define_valkey_pipeline!(
    AsyncValkeyPipeline,
    module = "vertebra.db.adapters.valkey._native",
    {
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

        pub fn __aenter__<'py>(
            slf: Py<Self>,
            py: Python<'py>,
        ) -> PyResult<Bound<'py, TaskAwaitable>> {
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
    }
);
