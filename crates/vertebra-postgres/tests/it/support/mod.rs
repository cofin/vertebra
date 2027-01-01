//! Loopback scripted PostgreSQL wire server helpers for `vertebra-postgres` integration tests.

#![allow(
    dead_code,
    reason = "shared integration test support module is selectively used across test submodules"
)]

use std::net::SocketAddr;
#[cfg(feature = "pyo3")]
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
#[cfg(feature = "pyo3")]
use std::sync::{Mutex, MutexGuard, PoisonError};

#[cfg(feature = "pyo3")]
use pyo3::exceptions::PyModuleNotFoundError;
#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
#[cfg(feature = "pyo3")]
use pyo3::types::{PyList, PyListMethods, PyTracebackMethods};
use tokio::net::{TcpListener, TcpStream};

pub use vertebra_test_support::wire::pg::{
    frame_auth_cleartext, frame_auth_gss, frame_auth_kerberos, frame_auth_md5, frame_auth_ok,
    frame_auth_sasl, frame_auth_sasl_continue, frame_auth_sasl_final, frame_auth_sspi,
    frame_backend_key_data, frame_error_response, frame_notice_response, frame_parameter_status,
    frame_ready_for_query, parse_sasl_initial, read_ssl_request, read_startup_packet,
    read_tagged_frontend_frame, scram_verify_and_sign, write_frames,
};

/// Spawn a single-accept loopback TCP server and return `(SocketAddr, Arc<AtomicUsize>, JoinHandle)`.
pub async fn spawn_scripted_server<F, Fut>(
    handler: F,
) -> (SocketAddr, Arc<AtomicUsize>, tokio::task::JoinHandle<()>)
where
    F: FnOnce(TcpStream) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback listener");
    let addr = listener.local_addr().expect("listener local_addr");
    let accepts = Arc::new(AtomicUsize::new(0));
    let accepts_clone = Arc::clone(&accepts);
    let handle = tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            accepts_clone.fetch_add(1, Ordering::SeqCst);
            let _ = stream.set_nodelay(true);
            handler(stream).await;
        }
    });
    (addr, accepts, handle)
}

#[cfg(feature = "pyo3")]
static PYTHON_TEST_LOCK: Mutex<()> = Mutex::new(());

/// Serialize embedded-Python integration tests that mutate shared interpreter state (`sys.path`,
/// `ArrowCursor` attributes). Always acquire before `Python::attach` so lock order stays strictly
/// ahead of the GIL.
#[cfg(feature = "pyo3")]
pub fn lock_python_test() -> MutexGuard<'static, ()> {
    PYTHON_TEST_LOCK
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
}

/// Format a [`PyErr`] with its traceback without calling `PyErr::print` (which terminates the
/// process via `Py_Exit` on `SystemExit`).
#[cfg(feature = "pyo3")]
pub fn format_py_err(py: Python<'_>, err: &PyErr) -> String {
    match err.traceback(py).and_then(|tb| tb.format().ok()) {
        Some(tb) => format!("{tb}{err}"),
        None => format!("{err}"),
    }
}

/// RAII guard that snapshots `sys.path`, adds the repository `.venv` site-packages and `python`,
/// and restores `sys.path` in place on drop.
#[cfg(feature = "pyo3")]
pub struct SysPathGuard<'py> {
    path_list: Bound<'py, PyList>,
    saved: Bound<'py, PyList>,
}

#[cfg(feature = "pyo3")]
impl<'py> SysPathGuard<'py> {
    pub fn with_repo_paths(py: Python<'py>) -> Self {
        let sys = py
            .import("sys")
            .unwrap_or_else(|err| panic!("import sys failed: {}", format_py_err(py, &err)));
        let path_list = sys
            .getattr("path")
            .and_then(|any| any.cast_into::<PyList>().map_err(Into::into))
            .unwrap_or_else(|err| panic!("sys.path is not a list: {}", format_py_err(py, &err)));
        let saved = path_list.get_slice(0, path_list.len());
        let guard = Self { path_list, saved };

        let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .ancestors()
            .nth(2)
            .expect("repository root above crates/vertebra-postgres");
        let py_ver = py.version_info();
        let site = py
            .import("site")
            .unwrap_or_else(|err| panic!("import site failed: {}", format_py_err(py, &err)));
        for sp in [
            repo_root.join(".venv/lib").join(format!(
                "python{}.{}/site-packages",
                py_ver.major, py_ver.minor
            )),
            repo_root.join(".venv/Lib/site-packages"),
        ] {
            if sp.is_dir() {
                site.call_method1("addsitedir", (sp.to_string_lossy().as_ref(),))
                    .unwrap_or_else(|err| {
                        panic!(
                            "site.addsitedir({}) failed: {}",
                            sp.display(),
                            format_py_err(py, &err)
                        )
                    });
            }
        }
        let src_py = repo_root.join("python");
        if src_py.is_dir() {
            guard
                .path_list
                .insert(0, src_py.to_string_lossy().as_ref())
                .unwrap_or_else(|err| {
                    panic!(
                        "sys.path.insert(0, {}) failed: {}",
                        src_py.display(),
                        format_py_err(py, &err)
                    )
                });
        }
        guard
    }
}

#[cfg(feature = "pyo3")]
impl Drop for SysPathGuard<'_> {
    fn drop(&mut self) {
        let len = self.path_list.len();
        let _ = self.path_list.set_slice(0, len, &self.saved);
    }
}

#[cfg(feature = "pyo3")]
fn is_missing_module(py: Python<'_>, err: &PyErr, module_name: &str) -> bool {
    err.is_instance_of::<PyModuleNotFoundError>(py)
        && err
            .value(py)
            .getattr("name")
            .ok()
            .and_then(|name| name.extract::<String>().ok())
            .as_deref()
            == Some(module_name)
}

/// Import `vertebra._vertebra` and `pyarrow` for embedded Arrow integration tests.
///
/// Returns `false` only when `vertebra._vertebra` itself raises `ModuleNotFoundError` and
/// `VERTEBRA_REQUIRE_NATIVE_EXT` is not `"1"` (CI `test-rust` runs without staging the
/// `vertebra._vertebra` extension). Any other import error—or missing `vertebra._vertebra` when
/// `VERTEBRA_REQUIRE_NATIVE_EXT=1`—panics with the formatted Python traceback.
#[cfg(feature = "pyo3")]
pub fn require_embedded_arrow_runtime(py: Python<'_>, test_name: &str) -> bool {
    let require_native = std::env::var("VERTEBRA_REQUIRE_NATIVE_EXT").as_deref() == Ok("1");
    if let Err(err) = py.import("vertebra._vertebra") {
        if is_missing_module(py, &err, "vertebra._vertebra") && !require_native {
            eprintln!(
                "skipping {test_name}: vertebra._vertebra is not staged \
                 (set VERTEBRA_REQUIRE_NATIVE_EXT=1 to require it)"
            );
            return false;
        }
        panic!(
            "{test_name}: failed to import vertebra._vertebra: {}",
            format_py_err(py, &err)
        );
    }
    if let Err(err) = py.import("pyarrow") {
        panic!(
            "{test_name}: failed to import pyarrow: {}",
            format_py_err(py, &err)
        );
    }
    true
}
