//! PyO3 Valkey Pub/Sub listener wrappers (`SyncValkeyListener`, `AsyncValkeyListener`).

#[cfg(feature = "pyo3")]
use std::sync::Arc;

#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
#[cfg(feature = "pyo3")]
use tokio::sync::Notify;
#[cfg(feature = "pyo3")]
use vertebra_db::py_async::{TaskAwaitable, block_on_db, spawn_rust_db_task_with_attr_and_cancel};
#[cfg(feature = "pyo3")]
use vertebra_resp::config::await_pending_python_token;
#[cfg(feature = "pyo3")]
use vertebra_resp::error::RespError;
#[cfg(feature = "pyo3")]
pub use vertebra_resp::pubsub::extract_string_args;
pub use vertebra_resp::pubsub::{PendingDeliveryGuard, RespListenerCore, RespPubSubMessage};

#[cfg(feature = "pyo3")]
use crate::VALKEY_COMPLETION_DRAINER_ATTR;

#[cfg(feature = "pyo3")]
fn spawn_valkey_listener_unit<'py, F>(
    py: Python<'py>,
    fut: F,
) -> PyResult<Bound<'py, TaskAwaitable>>
where
    F: std::future::Future<Output = Result<(), RespError>> + Send + 'static,
{
    spawn_rust_db_task_with_attr_and_cancel(
        py,
        fut,
        |py, ()| Ok(py.None()),
        |py, e| e.to_py_err(py),
        || {},
        VALKEY_COMPLETION_DRAINER_ATTR,
    )
}

#[cfg(feature = "pyo3")]
async fn dispatch_sub_op(
    core: &RespListenerCore,
    items: &[String],
    kind: u8,
) -> Result<(), RespError> {
    match kind {
        0 => core.subscribe(items).await,
        1 => core.psubscribe(items).await,
        2 => core.ssubscribe(items).await,
        3 => core.unsubscribe(items).await,
        4 => core.punsubscribe(items).await,
        _ => core.sunsubscribe(items).await,
    }
}

#[cfg(feature = "pyo3")]
vertebra_resp::define_valkey_listener! {
    /// Synchronous Valkey Pub/Sub (`SUBSCRIBE`, `PSUBSCRIBE`, `SSUBSCRIBE`) listener.
    SyncValkeyListener,
    module = "vertebra.db.adapters.valkey._native",
    sub_fn = run_sub,
    sub_ret = PyResult<()>,
    {
        #[pyo3(signature = (timeout_ms = None))]
        pub fn next_message(
            &self,
            py: Python<'_>,
            timeout_ms: Option<u64>,
        ) -> PyResult<Option<Py<PyAny>>> {
            let core = Arc::clone(&self.core);
            let msg = py
                .detach(|| block_on_db(async move { core.next_message(timeout_ms).await }))
                .map_err(|e| e.to_py_err(py))?;
            msg.map(|m| m.to_py_dict(py)).transpose()
        }

        pub fn close(&self, py: Python<'_>) {
            let core = Arc::clone(&self.core);
            py.detach(|| block_on_db(async move { core.close().await }));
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
impl SyncValkeyListener {
    fn run_sub(
        &self,
        py: Python<'_>,
        args: &Bound<'_, PyAny>,
        need_token: bool,
        kind: u8,
    ) -> PyResult<()> {
        let items = extract_string_args(args)?;
        if need_token {
            self.core
                .config()
                .ensure_python_token_sync(py, false)
                .map_err(|e| e.to_py_err(py))?;
        }
        let core = Arc::clone(&self.core);
        py.detach(|| block_on_db(async move { dispatch_sub_op(&core, &items, kind).await }))
            .map_err(|e| e.to_py_err(py))
    }
}

#[cfg(feature = "pyo3")]
vertebra_resp::define_valkey_listener! {
    /// Asynchronous Valkey Pub/Sub listener backed by `DbCompletionDrainer`.
    AsyncValkeyListener,
    module = "vertebra.db.adapters.valkey._native",
    sub_fn = spawn_sub,
    sub_ret = PyResult<Bound<'py, TaskAwaitable>>,
    {
        #[pyo3(signature = (timeout_ms = None))]
        pub fn next_message<'py>(
            &self,
            py: Python<'py>,
            timeout_ms: Option<u64>,
        ) -> PyResult<Bound<'py, TaskAwaitable>> {
            let core = Arc::clone(&self.core);
            let cancel_notify = Arc::new(Notify::new());
            let cancel_wait = Arc::clone(&cancel_notify);
            let cancel_trigger = Arc::clone(&cancel_notify);
            spawn_rust_db_task_with_attr_and_cancel(
                py,
                async move {
                    tokio::select! {
                        biased;
                        () = cancel_wait.notified() => {
                            Err(RespError::cancelled("Valkey next_message cancelled"))
                        }
                        res = core.next_message_guarded(timeout_ms) => res,
                    }
                },
                |py, guard_opt| match guard_opt {
                    Some(guard) => guard.into_py_dict(py),
                    None => Ok(py.None()),
                },
                |py, e| e.to_py_err(py),
                move || cancel_trigger.notify_one(),
                VALKEY_COMPLETION_DRAINER_ATTR,
            )
        }

        pub fn close<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, TaskAwaitable>> {
            let core = Arc::clone(&self.core);
            spawn_valkey_listener_unit(py, async move {
                core.close().await;
                Ok(())
            })
        }

        pub fn aclose<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, TaskAwaitable>> {
            self.close(py)
        }

        pub fn __aenter__<'py>(slf: Py<Self>, py: Python<'py>) -> PyResult<Bound<'py, TaskAwaitable>> {
            spawn_rust_db_task_with_attr_and_cancel(
                py,
                async move { Ok::<Py<Self>, RespError>(slf) },
                |_py, obj| Ok(obj.into_any()),
                |py, e| e.to_py_err(py),
                || {},
                VALKEY_COMPLETION_DRAINER_ATTR,
            )
        }

        #[pyo3(signature = (_exc_type = None, _exc_val = None, _exc_tb = None))]
        pub fn __aexit__<'py>(
            &self,
            py: Python<'py>,
            _exc_type: Option<&Bound<'_, PyAny>>,
            _exc_val: Option<&Bound<'_, PyAny>>,
            _exc_tb: Option<&Bound<'_, PyAny>>,
        ) -> PyResult<Bound<'py, TaskAwaitable>> {
            let core = Arc::clone(&self.core);
            spawn_rust_db_task_with_attr_and_cancel(
                py,
                async move {
                    core.close().await;
                    Ok::<bool, RespError>(false)
                },
                |py, suppressed| Ok(suppressed.into_pyobject(py)?.to_owned().into_any().unbind()),
                |py, e| e.to_py_err(py),
                || {},
                VALKEY_COMPLETION_DRAINER_ATTR,
            )
        }
    }
}

#[cfg(feature = "pyo3")]
impl AsyncValkeyListener {
    fn spawn_sub<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'_, PyAny>,
        need_token: bool,
        kind: u8,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let items = extract_string_args(args)?;
        let pending_tok = if need_token {
            self.core
                .config()
                .prepare_python_token_async(py, false)
                .map_err(|e| e.to_py_err(py))?
        } else {
            None
        };
        let core = Arc::clone(&self.core);
        spawn_valkey_listener_unit(py, async move {
            if let Some(rx) = pending_tok {
                await_pending_python_token(rx).await?;
            }
            dispatch_sub_op(&core, &items, kind).await
        })
    }
}
