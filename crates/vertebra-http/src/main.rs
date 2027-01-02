//! `vertebra-server` binary entrypoint.
//!
//! Builds an explicit single-threaded (`current_thread`) or multi-threaded
//! (`multi_thread`) Tokio runtime sized to `config.worker_threads`, supervises
//! `SO_REUSEPORT` embedded worker processes when `Topology::Embedded` runs with
//! `workers > 1`, and spawns free-threaded Python worker pools on `3.14t`/`3.15t`.

use std::process::ExitCode;
use std::sync::Arc;
#[cfg(all(feature = "python", any(unix, windows)))]
use std::sync::PoisonError;
#[cfg(feature = "python")]
use std::thread::JoinHandle;

#[cfg(feature = "python")]
use pyo3::append_to_inittab;
#[cfg(feature = "python")]
use pyo3::exceptions::PyRuntimeError;
#[cfg(feature = "python")]
use pyo3::prelude::*;
#[cfg(feature = "python")]
use pyo3::types::{PyDict, PyTuple};
use tokio::signal;
use tracing::{error, info};
use tracing_subscriber::EnvFilter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

use vertebra_core::bridge::BatchBridge;

#[cfg(not(feature = "python"))]
use vertebra_http::batcher::PendingResponse;
use vertebra_http::{
    batcher::{BatchLimit, RequestBatcher},
    config::{ServerConfig, Topology},
    dispatcher::Dispatcher,
    realtime::{GrantStore, LocalGrantTable, RealtimeIngress},
    routing::{RouteTable, Router},
    server,
};

#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Permanent startup failure whose root cause is already logged; `main` maps it to exit code `78`.
#[derive(Debug)]
struct StartupFailure;

impl std::fmt::Display for StartupFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("worker startup failed")
    }
}

impl std::error::Error for StartupFailure {}

/// Set when an embedded Python worker thread fails with `WorkerStartupError`.
#[cfg(feature = "python")]
static EMBEDDED_STARTUP_FAILED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Build the `tracing` filter directive string from `RUST_LOG` or `VERTEBRA_LOG_LEVEL`.
///
/// A non-blank `RUST_LOG` wins verbatim. Otherwise Vertebra crates (including the
/// `vertebra_server` binary target) follow `VERTEBRA_LOG_LEVEL` while HTTP and TLS
/// dependencies stay at `warn`.
fn build_rust_log_filter(rust_log: Option<&str>, vtb_level: Option<&str>) -> String {
    if let Some(raw) = rust_log.map(str::trim).filter(|raw| !raw.is_empty()) {
        return raw.to_string();
    }
    let normalized = vtb_level.map(|raw| raw.trim().to_ascii_lowercase());
    let lvl = match normalized.as_deref() {
        Some("trace") => "trace",
        Some("debug") => "debug",
        Some("warn" | "warning") => "warn",
        Some("error" | "critical") => "error",
        _ => "info",
    };
    format!(
        "vertebra_server={lvl},vertebra_http={lvl},vertebra_core={lvl},hyper=warn,h2=warn,quinn=warn,rustls=warn,warn"
    )
}

/// Report whether `VERTEBRA_LOG_FORMAT` selects JSON output for Rust tracing.
fn resolve_rust_log_json(vtb_format: Option<&str>) -> bool {
    vtb_format.is_some_and(|raw| raw.trim().eq_ignore_ascii_case("json"))
}

#[cfg(feature = "otel-otlp")]
type TracingGuard = Option<vertebra_http::otlp::OtlpGuard>;
#[cfg(not(feature = "otel-otlp"))]
type TracingGuard = ();

/// Install the global `tracing` subscriber on `stderr` in compact or JSON format,
/// optionally attaching the pure-Rust OTLP gRPC tracing layer when `--features otel-otlp`
/// is enabled and `OTEL_EXPORTER_OTLP[_TRACES]_ENDPOINT` is configured.
fn init_tracing() -> TracingGuard {
    let rust_log = std::env::var("RUST_LOG").ok();
    let vtb_level = std::env::var("VERTEBRA_LOG_LEVEL").ok();
    let vtb_format = std::env::var("VERTEBRA_LOG_FORMAT").ok();
    let filter_spec = build_rust_log_filter(rust_log.as_deref(), vtb_level.as_deref());
    let filter = EnvFilter::try_new(&filter_spec).unwrap_or_else(|_| EnvFilter::new("info"));
    let use_json = resolve_rust_log_json(vtb_format.as_deref());

    #[cfg(feature = "otel-otlp")]
    {
        let (otlp_layer, otlp_guard) = match vertebra_http::otlp::OtlpConfig::from_env() {
            Some(cfg) => match vertebra_http::otlp::build_otlp_layer(&cfg) {
                Ok((layer, guard)) => (Some(layer), Some(guard)),
                Err(err) => {
                    eprintln!("warning: failed to initialize OTLP tracing exporter: {err}");
                    (None, None)
                }
            },
            None => (None, None),
        };
        let base = tracing_subscriber::registry().with(filter).with(otlp_layer);
        if use_json {
            base.with(
                tracing_subscriber::fmt::layer()
                    .with_writer(std::io::stderr)
                    .json(),
            )
            .init();
        } else {
            base.with(
                tracing_subscriber::fmt::layer()
                    .with_writer(std::io::stderr)
                    .compact(),
            )
            .init();
        }
        otlp_guard
    }

    #[cfg(not(feature = "otel-otlp"))]
    {
        if use_json {
            tracing_subscriber::registry()
                .with(filter)
                .with(
                    tracing_subscriber::fmt::layer()
                        .with_writer(std::io::stderr)
                        .json(),
                )
                .init();
        } else {
            tracing_subscriber::registry()
                .with(filter)
                .with(
                    tracing_subscriber::fmt::layer()
                        .with_writer(std::io::stderr)
                        .compact(),
                )
                .init();
        }
    }
}

/// Configure Python root logging from `VERTEBRA_LOG_*` while keeping handlers the app installed.
#[cfg(feature = "python")]
fn configure_embedded_python_logging(py: Python<'_>) {
    let Ok(module) = py.import("vertebra.telemetry.logging_setup") else {
        return;
    };
    let configured = (|| -> PyResult<()> {
        let kwargs = PyDict::new(py);
        kwargs.set_item("preserve_user_handlers", true)?;
        module
            .getattr("configure_logging_from_env")?
            .call((), Some(&kwargs))?;
        Ok(())
    })();
    if let Err(e) = configured {
        error!("failed to configure embedded Python logging: {e}");
    }
}

/// Emit one Python `logging` error record carrying the traceback of `exc`.
#[cfg(feature = "python")]
fn log_python_exception<'py>(
    py: Python<'py>,
    logger_name: &str,
    args: Bound<'py, PyTuple>,
    exc: &Bound<'py, PyAny>,
    extra: Option<Bound<'py, PyDict>>,
) -> PyResult<()> {
    let logger = py
        .import("logging")?
        .call_method1("getLogger", (logger_name,))?;
    let kwargs = PyDict::new(py);
    kwargs.set_item(
        "exc_info",
        (exc.get_type(), exc, exc.getattr("__traceback__")?),
    )?;
    if let Some(extra_dict) = extra {
        kwargs.set_item("extra", extra_dict)?;
    }
    logger.call_method("error", args, Some(&kwargs))?;
    Ok(())
}

/// Log an application import failure once through the `vertebra.server` Python logger.
#[cfg(feature = "python")]
fn log_app_import_failure(py: Python<'_>, app_path: &str, err: &PyErr) -> PyResult<()> {
    let value = err.value(py).as_any();
    let args = (
        "Worker startup failed during import of %r: %s",
        app_path,
        value,
    )
        .into_pyobject(py)?;
    let extra = PyDict::new(py);
    extra.set_item("app_path", app_path)?;
    log_python_exception(py, "vertebra.server", args, value, Some(extra))
}

/// Report whether `err` is the Python `WorkerStartupError` raised by `run_worker`.
#[cfg(feature = "python")]
fn is_worker_startup_error(py: Python<'_>, err: &PyErr) -> bool {
    err.get_type(py)
        .name()
        .is_ok_and(|name| name == "WorkerStartupError")
}

/// Log an embedded worker failure once, unwrapping `WorkerStartupError` to its root cause.
#[cfg(feature = "python")]
fn log_embedded_worker_failure(py: Python<'_>, idx: usize, err: &PyErr) -> PyResult<()> {
    let value = err.value(py).as_any();
    let logger_name = format!("vertebra.worker.{idx}");
    let extra = PyDict::new(py);
    extra.set_item("worker_id", idx)?;
    if !is_worker_startup_error(py, err) {
        let args = ("Python worker thread failed: %s", value).into_pyobject(py)?;
        return log_python_exception(py, &logger_name, args, value, Some(extra));
    }
    let cause = value.getattr("__cause__")?;
    let root = if cause.is_none() {
        value.clone()
    } else {
        cause
    };
    let phase = value.getattr("phase")?;
    let prefix = value.getattr("prefix")?;
    extra.set_item("phase", &phase)?;
    extra.set_item("prefix", &prefix)?;
    let args = (
        "Worker startup failed (%s for %r): %s",
        phase,
        prefix,
        &root,
    )
        .into_pyobject(py)?;
    log_python_exception(py, &logger_name, args, &root, Some(extra))
}

#[cfg(feature = "python")]
fn is_runtime_free_threaded(py: Python<'_>) -> bool {
    let Ok(sys) = py.import("sys") else {
        return false;
    };
    let Ok(check) = sys.getattr("_is_gil_enabled") else {
        return false;
    };
    match check.call0().and_then(|v| v.extract::<bool>()) {
        Ok(gil_enabled) => !gil_enabled,
        Err(_) => false,
    }
}

#[cfg(feature = "python")]
struct EmbeddedPythonWorkers {
    stop_event: Py<PyAny>,
    handles: Vec<JoinHandle<()>>,
    drain_timeout: std::time::Duration,
}

#[cfg(feature = "python")]
impl EmbeddedPythonWorkers {
    fn consumer_count(&self) -> usize {
        self.handles.len().max(1)
    }

    fn shutdown(&mut self) {
        let handles = std::mem::take(&mut self.handles);
        if handles.is_empty() {
            return;
        }
        Python::attach(|py| {
            let _ = self.stop_event.bind(py).call_method0("set");
        });
        if let Some(bridge) = BatchBridge::get() {
            bridge.notify_all_sleeping();
        }
        if self.drain_timeout.is_zero() {
            for handle in handles {
                let _ = handle.join();
            }
            return;
        }
        let expected = handles.len();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<usize>();
        for (idx, handle) in handles.into_iter().enumerate() {
            let tx = done_tx.clone();
            let _ = std::thread::Builder::new()
                .name(format!("vtb-py-join-{idx}"))
                .spawn(move || {
                    let _ = handle.join();
                    let _ = tx.send(idx);
                });
        }
        drop(done_tx);
        let deadline = std::time::Instant::now() + self.drain_timeout;
        let mut joined = 0usize;
        while joined < expected {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            match done_rx.recv_timeout(remaining) {
                Ok(_) => joined += 1,
                Err(
                    std::sync::mpsc::RecvTimeoutError::Timeout
                    | std::sync::mpsc::RecvTimeoutError::Disconnected,
                ) => break,
            }
        }
        if joined < expected {
            tracing::warn!(
                joined,
                total = expected,
                drain_timeout_ms = self.drain_timeout.as_millis() as u64,
                "embedded Python worker threads did not exit within drain_timeout; abandoning stuck threads"
            );
        }
    }
}

#[cfg(feature = "python")]
impl Drop for EmbeddedPythonWorkers {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// Extract routes from a Python Vertebra app and build the Rust RouteTable.
#[cfg(feature = "python")]
fn build_route_table_from_app(py: Python<'_>, app: &Bound<'_, PyAny>) -> PyResult<RouteTable> {
    let mut table = RouteTable::new();

    let app_obj = if app.getattr("handler_index").is_err() && app.is_callable() {
        info!("wrapping raw callable app in ASGI adapter");
        let app_mod = py.import("vertebra.framework.app")?;
        let wrapped = app_mod.getattr("Vertebra")?.call0()?;
        wrapped.getattr("mount")?.call1(("/", app))?;
        wrapped
    } else {
        app.clone()
    };

    if let Ok(ensure_fn) = app_obj.getattr("ensure_dev_welcome_route") {
        let _ = ensure_fn.call0()?;
    }

    if app_obj.hasattr("ingress_route_table")? {
        type IngressRouteSpec = (String, String, u64);
        type IngressMountSpec = (String, usize);

        let table_tuple = app_obj.call_method0("ingress_route_table")?;
        let routes: Vec<IngressRouteSpec> = table_tuple.get_item(0)?.extract()?;
        let mounts: Vec<IngressMountSpec> = table_tuple.get_item(1)?.extract()?;

        for (method, path, handler_id) in routes {
            table.insert_with_id(&method, &path, handler_id);
            info!(method = %method, path = %path, handler_id, "registered route");
        }

        for (prefix, mount_idx) in mounts {
            table.insert_mount_prefix_indexed(&prefix, mount_idx);
            info!(prefix = %prefix, mount_idx, "registered mount prefix");
        }

        return Ok(table);
    }

    let handler_index = app_obj.getattr("handler_index")?;
    let dict = handler_index.cast::<PyDict>()?;

    for (_, info) in dict.iter() {
        let method: String = info.getattr("method")?.extract()?;
        let path: String = info.getattr("path")?.extract()?;
        if let Ok(explicit_id) = info.getattr("id").and_then(|v| v.extract::<u64>()) {
            table.insert_with_id(&method, &path, explicit_id);
        } else {
            table.insert(&method, &path);
        }
        info!(method = %method, path = %path, "registered route");
    }

    let mounts = app_obj.getattr("mounts")?;
    for (mount_idx, mount) in mounts.try_iter()?.enumerate() {
        let mount = mount?;
        let prefix: String = mount.get_item(0)?.extract()?;
        table.insert_mount_prefix_indexed(&prefix, mount_idx);
        info!(prefix = %prefix, mount_idx, "registered mount prefix");
    }

    Ok(table)
}

/// Read `app.discovery_documents` into ingress discovery configs.
///
/// An app without the attribute yields no documents. An item whose fields cannot be read, or
/// whose body is not UTF-8, is logged and skipped.
#[cfg(feature = "python")]
fn collect_discovery_documents(
    app: &Bound<'_, PyAny>,
) -> Vec<vertebra_http::discovery::DiscoveryDocumentConfig> {
    use vertebra_http::discovery::DiscoveryDocumentConfig;

    fn read_item(item: &Bound<'_, PyAny>) -> PyResult<(String, Vec<u8>, DiscoveryDocumentConfig)> {
        let path: String = item.getattr("path")?.extract()?;
        let body: Vec<u8> = item.getattr("body")?.extract()?;
        let config = DiscoveryDocumentConfig {
            content_type: item.getattr("content_type")?.extract()?,
            etag: item.getattr("etag")?.extract()?,
            headers: item.getattr("headers")?.extract()?,
            preflight_headers: item.getattr("preflight_headers")?.extract()?,
            ..DiscoveryDocumentConfig::default()
        };
        Ok((path, body, config))
    }

    let Ok(documents) = app.getattr("discovery_documents") else {
        return Vec::new();
    };
    let Ok(items) = documents.try_iter() else {
        tracing::warn!("app.discovery_documents is not iterable");
        return Vec::new();
    };
    let mut collected = Vec::new();
    for item in items {
        let read = item.and_then(|item| read_item(&item));
        match read {
            Ok((path, body, config)) => match String::from_utf8(body) {
                Ok(body) => collected.push(DiscoveryDocumentConfig {
                    path,
                    body,
                    ..config
                }),
                Err(_) => tracing::warn!(%path, "skipping discovery document with non-UTF-8 body"),
            },
            Err(error) => tracing::warn!(%error, "skipping unreadable discovery document"),
        }
    }
    collected
}

/// Spawn the fallback response reader task when running without the Python feature.
#[cfg(not(feature = "python"))]
fn spawn_response_reader(dispatcher: Arc<Dispatcher>) {
    tokio::spawn(async move {
        let Some(bridge) = BatchBridge::get() else {
            error!("batch bridge not initialized");
            return;
        };
        while let Some(resps) = bridge.recv_responses().await {
            for resp in resps {
                dispatcher.complete(
                    resp.request_id,
                    PendingResponse {
                        status: resp.status,
                        headers_mp: resp.headers_raw,
                        body: resp.body,
                        stream_rx: None,
                    },
                );
            }
        }
    });
}

#[cfg(feature = "python")]
struct PreparedEmbeddedApp {
    app: Py<PyAny>,
    handlers: Py<PyAny>,
    mounts: Py<PyAny>,
    stop_event: Py<PyAny>,
    zpages: Py<PyAny>,
    worker_threads: usize,
}

/// Prepend `.venv/bin` and `VIRTUAL_ENV/bin` to `PATH` while single-threaded before CPython initialization.
#[cfg(feature = "python")]
fn prepare_embedded_python_env(python_bin: &str) {
    let mut prepend_dirs = Vec::new();
    let py_path = std::path::Path::new(python_bin);
    if py_path.components().count() > 1
        && let Some(parent) = py_path.parent()
    {
        prepend_dirs.push(parent.to_path_buf());
    }
    if let Ok(venv) = std::env::var("VIRTUAL_ENV") {
        let root = std::path::PathBuf::from(venv);
        for sub in ["bin", "Scripts"] {
            let dir = root.join(sub);
            if dir.is_dir() {
                prepend_dirs.push(dir);
            }
        }
    }
    if let Ok(cwd) = std::env::current_dir() {
        let dot_venv = cwd.join(".venv");
        for sub in ["bin", "Scripts"] {
            let dir = dot_venv.join(sub);
            if dir.is_dir() {
                prepend_dirs.push(dir);
            }
        }
    }
    if !prepend_dirs.is_empty() {
        let existing = std::env::var_os("PATH").unwrap_or_default();
        let mut combined = prepend_dirs;
        combined.extend(std::env::split_paths(&existing));
        if let Ok(joined) = std::env::join_paths(combined) {
            // SAFETY: invoked in `main()` before spawning the Tokio runtime or any worker threads.
            unsafe {
                std::env::set_var("PATH", joined);
            }
        }
    }
}

/// Ensure the embedded Python interpreter includes `.`, `PYTHONPATH`, and active `.venv`
/// `site-packages` directories on `sys.path`.
#[cfg(feature = "python")]
fn ensure_embedded_python_path(py: Python<'_>) -> PyResult<()> {
    let sys = py.import("sys")?;
    let sys_path = sys.getattr("path")?;
    let site = py.import("site")?;

    let add_path = |p: &str| -> PyResult<()> {
        if p.is_empty() {
            return Ok(());
        }
        let contains: bool = sys_path.call_method1("__contains__", (p,))?.extract()?;
        if !contains {
            sys_path.call_method1("insert", (0, p))?;
        }
        Ok(())
    };

    if let Ok(cwd) = std::env::current_dir()
        && let Some(cwd_str) = cwd.to_str()
    {
        add_path(cwd_str)?;
    }

    if let Ok(py_path) = std::env::var("PYTHONPATH") {
        for entry in std::env::split_paths(&py_path) {
            if let Some(s) = entry.to_str() {
                add_path(s)?;
            }
        }
    }

    let mut venv_roots = Vec::new();
    if let Ok(venv) = std::env::var("VIRTUAL_ENV") {
        venv_roots.push(std::path::PathBuf::from(venv));
    }
    if let Ok(cwd) = std::env::current_dir() {
        let dot_venv = cwd.join(".venv");
        if dot_venv.is_dir() {
            venv_roots.push(dot_venv);
        }
    }

    for root in venv_roots {
        let win_site = root.join("Lib").join("site-packages");
        if win_site.is_dir()
            && let Some(s) = win_site.to_str()
        {
            let _ = site.call_method1("addsitedir", (s,));
        }
        let lib_dir = root.join("lib");
        if let Ok(entries) = std::fs::read_dir(&lib_dir) {
            for entry in entries.flatten() {
                let name = entry.file_name();
                if name.to_string_lossy().starts_with("python") {
                    let site_pkgs = entry.path().join("site-packages");
                    if site_pkgs.is_dir()
                        && let Some(s) = site_pkgs.to_str()
                    {
                        let _ = site.call_method1("addsitedir", (s,));
                    }
                }
            }
        }
    }

    Ok(())
}

/// Initialize the embedded transport and spawn 1 (GIL) or `thread_count` (3.14t/3.15t) Python worker threads.
#[cfg(feature = "python")]
fn spawn_python_workers(
    preloaded_app: Py<PyAny>,
    thread_count: usize,
    drain_timeout: std::time::Duration,
    shutdown_token: tokio_util::sync::CancellationToken,
    worker_failed: Arc<std::sync::atomic::AtomicBool>,
) -> PyResult<EmbeddedPythonWorkers> {
    let prepared = Python::attach(|py| -> PyResult<PreparedEmbeddedApp> {
        ensure_embedded_python_path(py)?;
        let native_mod = py.import("_vertebra")?;
        let sys = py.import("sys")?;
        sys.getattr("modules")?
            .set_item("vertebra._vertebra", &native_mod)?;
        let os_mod = py.import("os")?;
        os_mod
            .getattr("environ")?
            .call_method1("setdefault", ("VERTEBRA_SERVER_ACTIVE", "1"))?;

        let app = preloaded_app.into_bound(py);

        let app_obj = if app.getattr("handler_index").is_err() && app.is_callable() {
            let app_mod = py.import("vertebra.framework.app")?;
            let wrapped = app_mod.getattr("Vertebra")?.call0()?;
            wrapped.getattr("mount")?.call1(("/", &app))?;
            wrapped
        } else {
            app
        };

        if let Ok(ensure_fn) = app_obj.getattr("ensure_dev_welcome_route") {
            let _ = ensure_fn.call0()?;
        }

        native_mod
            .getattr("init_transport")?
            .call((), Some(&PyDict::new(py)))?;

        let handlers = app_obj.getattr("_handlers")?.unbind();
        let builtins = py.import("builtins")?;
        let mounts = builtins
            .getattr("list")?
            .call1((app_obj.getattr("mounts")?,))?
            .unbind();

        let threading = py.import("threading")?;
        let stop_event = threading.getattr("Event")?.call0()?.unbind();

        let platform_mod = py.import("vertebra.server.platform")?;
        let zpages = platform_mod
            .getattr("ZPagesRegistry")?
            .call1(("vertebra-server",))?
            .unbind();

        let free_threaded = is_runtime_free_threaded(py);
        let available_cpus = vertebra_http::config::num_cpus();
        let worker_threads = if free_threaded {
            thread_count.min(available_cpus).max(1)
        } else {
            1
        };

        Ok(PreparedEmbeddedApp {
            app: app_obj.unbind(),
            handlers,
            mounts,
            stop_event,
            zpages,
            worker_threads,
        })
    })?;

    let worker_refs: Vec<_> = Python::attach(|py| {
        (0..prepared.worker_threads)
            .map(|_| {
                (
                    prepared.app.clone_ref(py),
                    prepared.handlers.clone_ref(py),
                    prepared.mounts.clone_ref(py),
                    prepared.stop_event.clone_ref(py),
                    prepared.zpages.clone_ref(py),
                )
            })
            .collect()
    });
    let mut handles: Vec<JoinHandle<()>> = Vec::with_capacity(prepared.worker_threads);
    for (idx, (app_ref, handlers_ref, mounts_ref, stop_ref, zpages_ref)) in
        worker_refs.into_iter().enumerate()
    {
        let worker_threads = prepared.worker_threads;
        let shutdown_token = shutdown_token.clone();
        let worker_failed = Arc::clone(&worker_failed);

        let handle = match std::thread::Builder::new()
            .name(format!("vtb-py-worker-{idx}"))
            .spawn(move || {
                Python::attach(|py| {
                    let result: PyResult<()> = (|| {
                        let runner = py.import("vertebra.server.worker")?;
                        let kwargs = PyDict::new(py);
                        kwargs.set_item("mounts", mounts_ref.bind(py))?;
                        kwargs.set_item("worker_count", worker_threads)?;
                        kwargs.set_item("stop_event", stop_ref.bind(py))?;
                        kwargs.set_item("zpages", zpages_ref.bind(py))?;
                        kwargs.set_item("loop_pool_name", format!("worker-{idx}"))?;
                        if std::env::var("VERTEBRA_LOOP_SHARDS")
                            .ok()
                            .is_none_or(|v| v.trim().is_empty())
                        {
                            kwargs.set_item("loop_shards", 1)?;
                        }
                        kwargs.set_item("app_obj", app_ref.bind(py))?;
                        runner
                            .getattr("run_worker")?
                            .call((handlers_ref.bind(py),), Some(&kwargs))?;
                        Ok(())
                    })();

                    let stop_requested = stop_ref
                        .bind(py)
                        .call_method0("is_set")
                        .and_then(|v| v.extract::<bool>())
                        .unwrap_or(false);

                    match result {
                        Err(e) => {
                            if !worker_failed.swap(true, std::sync::atomic::Ordering::AcqRel) {
                                if is_worker_startup_error(py, &e) {
                                    EMBEDDED_STARTUP_FAILED
                                        .store(true, std::sync::atomic::Ordering::Release);
                                }
                                if let Err(log_err) = log_embedded_worker_failure(py, idx, &e) {
                                    error!(
                                        worker_id = idx,
                                        error = %e,
                                        log_error = %log_err,
                                        "embedded Python worker failed"
                                    );
                                }
                            }
                            let _ = stop_ref.bind(py).call_method0("set");
                            if let Some(bridge) = BatchBridge::get() {
                                bridge.notify_all_sleeping();
                            }
                            shutdown_token.cancel();
                        }
                        Ok(()) if !stop_requested => {
                            error!(
                                "Python worker thread {idx} exited unexpectedly before shutdown"
                            );
                            worker_failed.store(true, std::sync::atomic::Ordering::Release);
                            let _ = stop_ref.bind(py).call_method0("set");
                            if let Some(bridge) = BatchBridge::get() {
                                bridge.notify_all_sleeping();
                            }
                            shutdown_token.cancel();
                        }
                        Ok(()) => {}
                    }
                });
            }) {
            Ok(handle) => handle,
            Err(err) => {
                if !handles.is_empty() {
                    Python::attach(|py| {
                        let _ = prepared.stop_event.bind(py).call_method0("set");
                    });
                    if let Some(bridge) = BatchBridge::get() {
                        bridge.notify_all_sleeping();
                    }
                    for handle in handles {
                        let _ = handle.join();
                    }
                }
                return Err(PyRuntimeError::new_err(format!(
                    "failed to spawn embedded Python worker thread {idx}: {err}"
                )));
            }
        };
        handles.push(handle);
    }

    Ok(EmbeddedPythonWorkers {
        stop_event: prepared.stop_event,
        handles,
        drain_timeout,
    })
}

fn embedded_bridge_consumers(thread_count: usize, free_threaded: bool) -> usize {
    if free_threaded {
        thread_count.min(vertebra_http::config::num_cpus()).max(1)
    } else {
        1
    }
}

/// Spawn paired graceful-shutdown and fast-abort signal futures.
///
/// Once both Unix signal streams are registered, the shared-memory cleanup handler defers to
/// graceful shutdown. First `SIGTERM` fires `graceful` only (entering any configured lame-duck
/// window); repeated `SIGTERM`s are ignored because process managers signal the entire process
/// group and escalate with `SIGKILL`. First `SIGINT` (whether initial or received during a
/// `SIGTERM`-initiated lame-duck window) fires both `graceful` and `fast_abort`; a second
/// `SIGINT` performs immediate shared-memory cleanup and exits with code `130`.
fn spawn_shutdown_signals() -> (
    impl std::future::Future<Output = ()> + Send + 'static,
    impl std::future::Future<Output = ()> + Send + 'static,
) {
    let (graceful_tx, graceful_rx) = tokio::sync::oneshot::channel::<()>();
    let (fast_abort_tx, fast_abort_rx) = tokio::sync::oneshot::channel::<()>();

    tokio::spawn(async move {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};
            match (
                signal(SignalKind::terminate()),
                signal(SignalKind::interrupt()),
            ) {
                (Ok(mut sigterm), Ok(mut sigint)) => {
                    vertebra_core::cleanup::defer_signal_cleanup();
                    let triggered_by_sigint = tokio::select! {
                        _ = sigint.recv() => {
                            info!("ctrl-c received");
                            true
                        }
                        _ = sigterm.recv() => {
                            info!("SIGTERM received");
                            false
                        }
                    };
                    let _ = graceful_tx.send(());
                    if triggered_by_sigint {
                        let _ = fast_abort_tx.send(());
                    } else if sigint.recv().await.is_some() {
                        info!("ctrl-c received during shutdown, fast-aborting lame-duck");
                        let _ = fast_abort_tx.send(());
                    } else {
                        return;
                    }
                    if sigint.recv().await.is_some() {
                        error!("second ctrl-c received, exiting without draining");
                        vertebra_core::cleanup::cleanup_all();
                        vertebra_core::cleanup::cleanup_overflow();
                        std::process::exit(130);
                    }
                }
                _ => {
                    let _ = signal::ctrl_c().await;
                    info!("ctrl-c received");
                    let _ = graceful_tx.send(());
                    let _ = fast_abort_tx.send(());
                }
            }
        }
        #[cfg(not(unix))]
        {
            let _ = signal::ctrl_c().await;
            info!("ctrl-c received");
            let _ = graceful_tx.send(());
            let _ = fast_abort_tx.send(());
        }
    });

    (
        async move {
            let _ = graceful_rx.await;
        },
        async move {
            let _ = fast_abort_rx.await;
        },
    )
}

/// Wait for the first `SIGINT` or `SIGTERM` while preserving second-`SIGINT` immediate exit.
#[cfg(all(feature = "python", unix))]
async fn wait_for_shutdown_signal() {
    let (graceful, _fast_abort) = spawn_shutdown_signals();
    graceful.await;
}

fn build_tokio_runtime(worker_threads: usize) -> std::io::Result<tokio::runtime::Runtime> {
    if worker_threads <= 1 {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
    } else {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(worker_threads)
            .thread_name("vtb-http")
            .enable_all()
            .build()
    }
}

#[cfg(feature = "python")]
fn get_state_attr<'py>(state: &Bound<'py, PyAny>, key: &str) -> Option<Bound<'py, PyAny>> {
    if let Ok(val) = state.call_method1("get", (key,))
        && !val.is_none()
    {
        return Some(val);
    }
    if let Ok(val) = state.getattr(key)
        && !val.is_none()
    {
        return Some(val);
    }
    None
}

#[cfg(feature = "python")]
fn extract_non_empty_string(obj: &Bound<'_, PyAny>) -> Option<String> {
    if obj.is_none() {
        return None;
    }
    obj.extract::<String>().ok().filter(|s| !s.is_empty())
}

#[cfg(feature = "python")]
fn extract_offload_from_plugin(
    plugin: &Bound<'_, PyAny>,
    app_obj: &Bound<'_, PyAny>,
) -> Option<String> {
    if plugin.is_none() {
        return None;
    }
    let _ = plugin.call_method1("ensure_finalized", (app_obj,));
    for attr in ["offload_config_json", "_vertebra_offload_config_json"] {
        if let Ok(val) = plugin.getattr(attr)
            && let Some(json) = extract_non_empty_string(&val)
        {
            return Some(json);
        }
    }
    if let Ok(bundle) = plugin.getattr("offload_bundle")
        && !bundle.is_none()
        && let Ok(rendered) = bundle.call_method0("to_server_config_json")
        && let Some(json) = extract_non_empty_string(&rendered)
    {
        return Some(json);
    }
    None
}

#[cfg(feature = "python")]
fn extract_offload_json_from_app(app_obj: &Bound<'_, PyAny>) -> Option<String> {
    if let Ok(direct) = app_obj.getattr("_vertebra_offload_config_json")
        && let Some(json) = extract_non_empty_string(&direct)
    {
        return Some(json);
    }

    if let Ok(state) = app_obj.getattr("state")
        && !state.is_none()
    {
        let plugin = get_state_attr(&state, "vertebra_plugin");
        if let Some(ref plugin_obj) = plugin {
            let _ = plugin_obj.call_method1("ensure_finalized", (app_obj,));
        }
        if let Some(val) = get_state_attr(&state, "vertebra_offload_config_json")
            && let Some(json) = extract_non_empty_string(&val)
        {
            return Some(json);
        }
        if let Some(ref plugin_obj) = plugin
            && let Some(json) = extract_offload_from_plugin(plugin_obj, app_obj)
        {
            return Some(json);
        }
    }

    if let Ok(extensions) = app_obj.getattr("extensions")
        && !extensions.is_none()
    {
        let flask_plugin = extensions
            .call_method1("get", ("vertebra",))
            .ok()
            .filter(|v| !v.is_none())
            .or_else(|| {
                extensions
                    .get_item("vertebra")
                    .ok()
                    .filter(|v| !v.is_none())
            });
        if let Some(plugin_obj) = flask_plugin
            && let Some(json) = extract_offload_from_plugin(&plugin_obj, app_obj)
        {
            return Some(json);
        }
    }

    for attr in ["vertebra", "vertebra_plugin", "_vertebra_plugin"] {
        if let Ok(plugin_obj) = app_obj.getattr(attr)
            && let Some(json) = extract_offload_from_plugin(&plugin_obj, app_obj)
        {
            return Some(json);
        }
    }

    let py = app_obj.py();
    if let Ok(sys) = py.import("sys")
        && let Ok(modules) = sys.getattr("modules")
        && let Ok(django_conf) = modules.call_method1("get", ("django.conf",))
        && !django_conf.is_none()
        && let Ok(settings) = django_conf.getattr("settings")
        && settings
            .getattr("configured")
            .and_then(|c| c.extract::<bool>())
            .unwrap_or(false)
    {
        for attr in [
            "_vertebra_offload_config_json",
            "VERTEBRA_OFFLOAD_CONFIG_JSON",
        ] {
            if let Ok(val) = settings.getattr(attr)
                && let Some(json) = extract_non_empty_string(&val)
            {
                return Some(json);
            }
        }
        for attr in ["VERTEBRA_PLUGIN", "_vertebra_plugin"] {
            if let Ok(plugin_obj) = settings.getattr(attr)
                && let Some(json) = extract_offload_from_plugin(&plugin_obj, app_obj)
            {
                return Some(json);
            }
        }
    }

    None
}

const REALTIME_SINGLE_INGRESS_ERROR: &str =
    "authorized realtime mounts need one ingress process; use --topology shm or --workers 1";

/// Return `true` when realtime mounts would be split across `SO_REUSEPORT` embedded processes.
fn realtime_needs_single_ingress(config: &ServerConfig) -> bool {
    !config.realtime_mounts.is_empty()
        && config.topology == Topology::Embedded
        && config.workers.count > 1
}

async fn run_server(
    #[allow(
        unused_mut,
        reason = "config is mutated only when the python feature is enabled"
    )]
    mut config: ServerConfig,
) -> Result<(), BoxError> {
    let server_shutdown_token = tokio_util::sync::CancellationToken::new();
    let embedded_worker_failed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let shm_startup_failed = Arc::new(std::sync::atomic::AtomicBool::new(false));

    #[cfg(feature = "python")]
    let (table, app_path, preloaded_app, runtime_free_threaded) = {
        struct LoadedPythonApp {
            table: RouteTable,
            offload_json: Option<String>,
            discovery_documents: Vec<vertebra_http::discovery::DiscoveryDocumentConfig>,
            app: Py<PyAny>,
            runtime_free_threaded: bool,
        }

        let app_path = std::env::var("VERTEBRA_APP").unwrap_or_else(|_| "app:app".to_string());
        let loaded = Python::attach(|py| -> Result<LoadedPythonApp, BoxError> {
            ensure_embedded_python_path(py)?;
            let native_mod = py.import("_vertebra")?;
            let sys = py.import("sys")?;
            sys.getattr("modules")?
                .set_item("vertebra._vertebra", &native_mod)?;
            let os_mod = py.import("os")?;
            os_mod
                .getattr("environ")?
                .call_method1("setdefault", ("VERTEBRA_SERVER_ACTIVE", "1"))?;

            let imported = py
                .import("vertebra.utils.module_loader")
                .and_then(|loader| loader.call_method1("import_app", (app_path.as_str(),)));
            let app_obj = match imported {
                Ok(app_obj) => app_obj,
                Err(err) => {
                    configure_embedded_python_logging(py);
                    if let Err(log_err) = log_app_import_failure(py, &app_path, &err) {
                        error!(
                            app_path = %app_path,
                            error = %err,
                            log_error = %log_err,
                            "worker startup failed during import"
                        );
                    }
                    return Err(StartupFailure.into());
                }
            };
            configure_embedded_python_logging(py);
            let offload_json = extract_offload_json_from_app(&app_obj);
            let table = build_route_table_from_app(py, &app_obj)?;
            let discovery_documents = collect_discovery_documents(&app_obj);
            let runtime_free_threaded = is_runtime_free_threaded(py);
            Ok(LoadedPythonApp {
                table,
                offload_json,
                discovery_documents,
                app: app_obj.unbind(),
                runtime_free_threaded,
            })
        })?;
        let LoadedPythonApp {
            table,
            offload_json,
            discovery_documents,
            app: preloaded_app,
            runtime_free_threaded,
        } = loaded;
        let strict_ft = matches!(
            std::env::var("VERTEBRA_STRICT_FREE_THREADING").as_deref(),
            Ok("1" | "true" | "TRUE" | "True")
        );
        if !runtime_free_threaded {
            if strict_ft {
                return Err(
                    "VERTEBRA_STRICT_FREE_THREADING is set, but Python GIL is enabled at runtime"
                        .into(),
                );
            }
            if config.thread_count > 1 {
                tracing::warn!(
                    configured_threads = config.thread_count,
                    "Python GIL is enabled at runtime after app import; clamping embedded worker threads to 1"
                );
                config.thread_count = 1;
            }
        }
        if std::env::var_os("VERTEBRA_OFFLOAD_CONFIG").is_none()
            && let Some(raw_json) = offload_json
            && let Err(e) = config.apply_offload_json(&raw_json)
        {
            error!("failed to apply extracted Litestar offload config: {e}");
        }
        config.discovery.extend(discovery_documents);
        (table, app_path, preloaded_app, runtime_free_threaded)
    };

    #[cfg(not(feature = "python"))]
    let runtime_free_threaded = false;

    if config.topology == Topology::Embedded {
        BatchBridge::init(embedded_bridge_consumers(
            config.thread_count,
            runtime_free_threaded,
        ))
        .map_err(|err| format!("failed to initialize batch bridge: {err}"))?;
    }

    if realtime_needs_single_ingress(&config) {
        error!("{REALTIME_SINGLE_INGRESS_ERROR}");
        return Err(REALTIME_SINGLE_INGRESS_ERROR.into());
    }

    let config = Arc::new(config);
    let realtime_capacity = RealtimeIngress::capacity(&config.realtime_mounts);
    let mut realtime_grants: Option<Arc<GrantStore>> = None;

    #[cfg(not(feature = "python"))]
    let table = {
        let mut t = RouteTable::new();
        t.insert("GET", "/hello");
        t.insert("POST", "/echo");
        t
    };

    let router = Arc::new(Router::from_table(table)?);
    info!("route table built");

    #[cfg(all(feature = "python", any(unix, windows)))]
    let mut shm_factory: Option<Arc<std::sync::Mutex<vertebra_http::workers::RingFactory>>> = None;
    #[cfg(all(feature = "python", any(unix, windows)))]
    let mut shm_readers: Option<
        Arc<vertebra_http::dispatcher::shm_reader::ResponseReaderRegistry>,
    > = None;
    #[cfg(all(feature = "python", any(unix, windows)))]
    let mut shm_supervisor: Option<tokio::task::JoinHandle<()>> = None;
    #[cfg(feature = "python")]
    let embedded_workers: Option<EmbeddedPythonWorkers>;

    let dispatcher;

    #[cfg(feature = "python")]
    {
        if config.topology == Topology::Shm {
            #[cfg(any(unix, windows))]
            {
                use std::sync::Mutex;
                use vertebra_core::transport::ring_pair::RingPairConfig;
                use vertebra_http::dispatcher::{ShmDispatcher, shm_reader};
                use vertebra_http::workers::{RingFactory, Supervisor};

                let worker_count = config.workers.count.max(1);
                let mut factory = RingFactory::with_broker_config(
                    worker_count,
                    RingPairConfig::for_environment(worker_count),
                    config.workers.broker_pool_size,
                    config.workers.broker_max_overflow,
                    config.workers.broker_stmt_capacity,
                )
                .map_err(|err| format!("failed to create ring factory: {err}"))?;

                info!(
                    workers = worker_count,
                    tokio_threads = config.worker_threads,
                    "spawning multi-process workers with SHM transport"
                );

                let ring_pairs = factory.all_ring_pairs().to_vec();
                let shm = ShmDispatcher::new(ring_pairs.clone(), 65536, config.stream_queue_depth);
                dispatcher = Arc::new(
                    Dispatcher::from_shm(Arc::clone(&shm))
                        .with_backpressure(config.backpressure.clone()),
                );

                shm.spawn_sweeper(server_shutdown_token.clone());

                let readers = shm_reader::ResponseReaderRegistry::spawn_all(
                    ring_pairs,
                    Arc::clone(&dispatcher),
                    server_shutdown_token.clone(),
                );

                if !config.realtime_mounts.is_empty() {
                    let mut nonce = [0u8; 6];
                    vertebra_core::id::fill_random(&mut nonce);
                    let shm_name = format!(
                        "vtb-rtg-{:x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
                        std::process::id(),
                        nonce[0],
                        nonce[1],
                        nonce[2],
                        nonce[3],
                        nonce[4],
                        nonce[5],
                    );
                    let table = vertebra_core::realtime::SharedGrantTable::create(
                        &shm_name,
                        realtime_capacity,
                    )
                    .map_err(|err| format!("failed to create realtime grant region: {err}"))?;
                    factory.set_realtime_grants_env(Some(table.env_value()));
                    realtime_grants = Some(Arc::new(GrantStore::Shared(table)));
                }

                let children = factory
                    .spawn_all(&app_path, &config.workers.python_bin)
                    .map_err(|err| format!("failed to spawn workers: {err}"))?;

                factory.attach_children(children, &app_path, &config.workers.python_bin);

                let factory = Arc::new(Mutex::new(factory));
                let supervisor_handle = Supervisor::spawn_with_readers(
                    Arc::clone(&factory),
                    Arc::clone(&shm),
                    Arc::clone(&dispatcher),
                    Arc::clone(&readers),
                    server_shutdown_token.clone(),
                    Arc::clone(&shm_startup_failed),
                );

                shm_factory = Some(factory);
                shm_readers = Some(readers);
                shm_supervisor = Some(supervisor_handle);
                embedded_workers = None;
                Python::attach(|_| drop(preloaded_app));
            }

            #[cfg(not(any(unix, windows)))]
            {
                BatchBridge::init(embedded_bridge_consumers(
                    config.thread_count,
                    runtime_free_threaded,
                ))
                .map_err(|err| format!("failed to initialize batch bridge: {err}"))?;
                dispatcher = Arc::new(
                    Dispatcher::new(config.stream_queue_depth)
                        .with_backpressure(config.backpressure.clone()),
                );
                dispatcher.spawn_bridge_sweeper(server_shutdown_token.clone());
                embedded_workers = Some(spawn_python_workers(
                    preloaded_app,
                    config.thread_count.max(1),
                    config.drain_timeout,
                    server_shutdown_token.clone(),
                    Arc::clone(&embedded_worker_failed),
                )?);
            }
        } else {
            dispatcher = Arc::new(
                Dispatcher::new(config.stream_queue_depth)
                    .with_backpressure(config.backpressure.clone()),
            );
            dispatcher.spawn_bridge_sweeper(server_shutdown_token.clone());
            embedded_workers = Some(spawn_python_workers(
                preloaded_app,
                config.thread_count.max(1),
                config.drain_timeout,
                server_shutdown_token.clone(),
                Arc::clone(&embedded_worker_failed),
            )?);
        }
        info!(
            app = %app_path,
            bind = %config.bind,
            topology = ?config.topology,
            tokio_threads = config.worker_threads,
            reuse_port = config.reuse_port,
            "vertebra-server starting"
        );
    }

    #[cfg(not(feature = "python"))]
    {
        if config.topology != Topology::Embedded {
            BatchBridge::init(embedded_bridge_consumers(
                config.thread_count,
                runtime_free_threaded,
            ))
            .map_err(|err| format!("failed to initialize batch bridge: {err}"))?;
        }
        dispatcher = Arc::new(
            Dispatcher::new(config.stream_queue_depth)
                .with_backpressure(config.backpressure.clone()),
        );
        spawn_response_reader(Arc::clone(&dispatcher));
        info!(bind = %config.bind, "vertebra-server starting (no python)");
    }

    if realtime_grants.is_none() && !config.realtime_mounts.is_empty() {
        let store = Arc::new(GrantStore::Local(LocalGrantTable::new(realtime_capacity)));
        if let Some(bridge) = BatchBridge::get() {
            let sink_store = Arc::downgrade(&store);
            bridge.set_realtime_grant_sink(Arc::new(move |record| {
                sink_store
                    .upgrade()
                    .map_or(vertebra_core::realtime::GrantPut::Full, |store| {
                        store.put(record, vertebra_core::util::unix_now_ms())
                    })
            }));
        }
        realtime_grants = Some(store);
    }

    #[cfg(feature = "python")]
    let embedded_consumers = embedded_workers
        .as_ref()
        .map_or(config.worker_threads, EmbeddedPythonWorkers::consumer_count);
    #[cfg(not(feature = "python"))]
    let embedded_consumers = config.worker_threads;

    let shard_count = vertebra_http::config::compute_batcher_shard_count(
        config.topology,
        config.workers.count,
        embedded_consumers,
    );
    let collector_shards = RequestBatcher::spawn_pool(
        Arc::clone(&dispatcher),
        BatchLimit::default(),
        shard_count,
        16384,
    );

    let mut state =
        server::ServerState::new(router, dispatcher, Arc::clone(&config), collector_shards);
    if let Some(grants) = realtime_grants.as_ref() {
        state = state.with_realtime(Arc::new(RealtimeIngress::new(
            &config.realtime_mounts,
            Arc::clone(grants),
        )));
    }

    #[cfg(all(feature = "python", any(unix, windows)))]
    if let Some(shm) = state.dispatcher.shm_dispatcher() {
        let broker = Arc::downgrade(&state.pubsub_broker);
        shm.set_pubsub_sink(Arc::new(
            move |topic: &str, payload: bytes::Bytes, idempotency_key: Option<&str>| {
                if let Some(broker) = broker.upgrade() {
                    broker.pubsub_publish(topic, payload, idempotency_key);
                }
            },
        ));
    }

    #[cfg(all(feature = "python", any(unix, windows)))]
    if let Some(factory) = shm_factory.as_ref() {
        let lease_table = Arc::clone(
            factory
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .broker_table(),
        );
        state
            .sse_hub
            .set_detach_sink(Arc::new(move |channel: &str, topic: &str| {
                lease_table.publish_channel(
                    channel.as_bytes(),
                    topic.as_bytes(),
                    vertebra_core::broker::monotonic_now_ns(),
                    None,
                )
            }));
    }

    #[cfg(all(feature = "python", any(unix, windows)))]
    let pubsub_forwarder = shm_factory.as_ref().map(|factory| {
        let broker_table = Arc::clone(
            factory
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .broker_table(),
        );
        state
            .pubsub_broker
            .spawn_shm_channel_forwarder(broker_table, server_shutdown_token.clone())
    });

    #[cfg(all(feature = "python", any(unix, windows)))]
    let discovery_forwarder = shm_factory.as_ref().map(|factory| {
        let broker_table = Arc::clone(
            factory
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .broker_table(),
        );
        state
            .discovery_cache
            .spawn_shm_withdraw_forwarder(broker_table, server_shutdown_token.clone())
    });

    let (signal_graceful, signal_fast_abort) = spawn_shutdown_signals();
    let shutdown_token_for_loop = server_shutdown_token.clone();
    let shutdown_token_for_abort = server_shutdown_token.clone();
    server::run_with_collector_state_and_abort(
        state,
        async move {
            tokio::select! {
                _ = signal_graceful => {}
                _ = shutdown_token_for_loop.cancelled() => {
                    error!("stopping accept loop due to worker failure");
                }
            }
        },
        async move {
            tokio::select! {
                _ = signal_fast_abort => {}
                _ = shutdown_token_for_abort.cancelled() => {}
            }
        },
    )
    .await?;

    server_shutdown_token.cancel();

    if config.topology == Topology::Embedded
        && let Some(bridge) = BatchBridge::get()
    {
        bridge.clear_webtransport_sink();
        bridge.clear_discovery_sink();
    }
    if let Some(bridge) = BatchBridge::get() {
        bridge.clear_realtime_grant_sink();
    }
    if let Some(grants) = realtime_grants
        && let GrantStore::Shared(table) = &*grants
    {
        table.unlink();
    }

    #[cfg(all(feature = "python", any(unix, windows)))]
    if let Some(handle) = pubsub_forwarder {
        let _ = handle.await;
    }

    #[cfg(all(feature = "python", any(unix, windows)))]
    if let Some(handle) = discovery_forwarder {
        let _ = handle.await;
    }

    #[cfg(feature = "python")]
    if let Some(mut pool) = embedded_workers {
        pool.shutdown();
    }

    #[cfg(all(feature = "python", any(unix, windows)))]
    if let Some(handle) = shm_supervisor {
        let _ = handle.await;
    }

    #[cfg(all(feature = "python", any(unix, windows)))]
    if let Some(readers) = shm_readers {
        readers.stop_and_join_all().await;
    }

    #[cfg(all(feature = "python", any(unix, windows)))]
    if let Some(factory) = shm_factory {
        use vertebra_http::workers::RingFactory;

        info!("shutting down multi-process workers");
        let mut factory = factory.lock().unwrap_or_else(PoisonError::into_inner);
        let lifecycles = factory.lifecycles_mut();
        let mut children: Vec<_> = lifecycles
            .iter_mut()
            .filter_map(|l| l.child.take())
            .collect();
        RingFactory::shutdown_workers(&mut children, config.drain_timeout);
    }

    if embedded_worker_failed.load(std::sync::atomic::Ordering::Acquire) {
        #[cfg(feature = "python")]
        if EMBEDDED_STARTUP_FAILED.load(std::sync::atomic::Ordering::Acquire) {
            return Err(StartupFailure.into());
        }
        return Err("embedded Python worker thread terminated unexpectedly".into());
    }

    if shm_startup_failed.load(std::sync::atomic::Ordering::Acquire) {
        return Err(StartupFailure.into());
    }

    Ok(())
}

/// Run the server or embedded supervisor until shutdown, dropping the Tokio runtime on return.
fn run() -> Result<(), BoxError> {
    #[cfg(unix)]
    let is_embedded_child = std::env::var_os("VERTEBRA_EMBEDDED_WORKER").is_some();

    #[cfg(unix)]
    if !is_embedded_child {
        vertebra_http::workers::cleanup_stale_shm();
    }
    #[cfg(windows)]
    vertebra_http::workers::cleanup_stale_shm();
    vertebra_http::workers::install_panic_cleanup_hook();

    let config = ServerConfig::from_env().map_err(|msg| {
        error!("{msg}");
        std::io::Error::new(std::io::ErrorKind::InvalidInput, msg)
    })?;
    config
        .validate_http3()
        .map_err(|msg| std::io::Error::new(std::io::ErrorKind::InvalidInput, msg))?;

    #[cfg(all(feature = "python", unix))]
    if realtime_needs_single_ingress(&config) && !is_embedded_child {
        error!("{REALTIME_SINGLE_INGRESS_ERROR}");
        return Err(REALTIME_SINGLE_INGRESS_ERROR.into());
    }

    #[cfg(all(feature = "python", unix))]
    if config.topology == Topology::Embedded && config.workers.count > 1 && !is_embedded_child {
        let rt = build_tokio_runtime(1)?;
        return rt.block_on(async move {
            let mut supervisor = vertebra_http::workers::EmbeddedSupervisor::new(
                config.workers.count,
                config.workers.broker_pool_size,
                config.workers.broker_max_overflow,
                config.workers.broker_stmt_capacity,
            )?
            .with_drain_timeout(
                config
                    .drain_timeout
                    .saturating_add(config.lame_duck_duration),
            );
            supervisor.spawn_all()?;
            supervisor.run(wait_for_shutdown_signal()).await;
            Ok(())
        });
    }

    #[cfg(feature = "python")]
    {
        prepare_embedded_python_env(&config.workers.python_bin);
        use _vertebra::pymodule_init;
        append_to_inittab!(pymodule_init);
    }

    let rt = build_tokio_runtime(config.worker_threads)?;
    if config.worker_threads > 1 {
        vertebra_core::runtime::set_embedded_runtime_handle(rt.handle().clone());
    }
    rt.block_on(run_server(config))
}

fn emit_fatal_error(err: &dyn std::fmt::Display) {
    error!(error = %err, "vertebra-server failed");
}

fn main() -> ExitCode {
    #[cfg(feature = "otel-otlp")]
    let _otlp_guard = init_tracing();
    #[cfg(not(feature = "otel-otlp"))]
    init_tracing();
    let exit_code = match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) if err.is::<StartupFailure>() => {
            ExitCode::from(vertebra_http::workers::EXIT_STARTUP_FAILURE as u8)
        }
        Err(err) => {
            emit_fatal_error(&err);
            ExitCode::FAILURE
        }
    };
    #[cfg(feature = "otel-otlp")]
    if let Some(guard) = _otlp_guard {
        guard.shutdown();
    }
    exit_code
}

#[cfg(test)]
mod tests {
    use super::{build_rust_log_filter, resolve_rust_log_json};

    fn vtb_filter(lvl: &str) -> String {
        format!(
            "vertebra_server={lvl},vertebra_http={lvl},vertebra_core={lvl},hyper=warn,h2=warn,quinn=warn,rustls=warn,warn"
        )
    }

    #[test]
    fn rust_log_takes_precedence_over_vertebra_level() {
        assert_eq!(build_rust_log_filter(Some("debug"), Some("error")), "debug");
        assert_eq!(
            build_rust_log_filter(Some("  hyper=trace  "), None),
            "hyper=trace"
        );
    }

    #[test]
    fn blank_rust_log_falls_back_to_vertebra_level() {
        assert_eq!(
            build_rust_log_filter(Some("   "), Some("debug")),
            vtb_filter("debug")
        );
        assert_eq!(build_rust_log_filter(Some(""), None), vtb_filter("info"));
    }

    #[test]
    fn vertebra_level_maps_to_tracing_directives() {
        let cases = [
            (Some("trace"), "trace"),
            (Some("debug"), "debug"),
            (Some("info"), "info"),
            (Some("warn"), "warn"),
            (Some("warning"), "warn"),
            (Some(" WARNING "), "warn"),
            (Some("error"), "error"),
            (Some("critical"), "error"),
            (Some("bogus"), "info"),
            (None, "info"),
        ];
        for (input, expected) in cases {
            assert_eq!(
                build_rust_log_filter(None, input),
                vtb_filter(expected),
                "input {input:?}"
            );
        }
    }

    #[test]
    fn default_filter_parses_as_env_filter() {
        let spec = build_rust_log_filter(None, Some("debug"));
        assert!(tracing_subscriber::EnvFilter::try_new(&spec).is_ok());
    }

    #[test]
    fn json_format_detection() {
        let cases = [
            (Some("json"), true),
            (Some(" JSON "), true),
            (Some("plain"), false),
            (Some("auto"), false),
            (Some(""), false),
            (None, false),
        ];
        for (input, expected) in cases {
            assert_eq!(resolve_rust_log_json(input), expected, "input {input:?}");
        }
    }

    #[derive(Clone)]
    struct VecMakeWriter(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    struct VecWriter(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for VecWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .expect("test writer lock")
                .extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for VecMakeWriter {
        type Writer = VecWriter;

        fn make_writer(&'a self) -> Self::Writer {
            VecWriter(std::sync::Arc::clone(&self.0))
        }
    }

    #[test]
    fn fatal_error_formats_json_and_compact_lines() {
        let json_buf = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let json_sub = tracing_subscriber::fmt()
            .with_writer(VecMakeWriter(std::sync::Arc::clone(&json_buf)))
            .json()
            .finish();
        tracing::subscriber::with_default(json_sub, || {
            super::emit_fatal_error(&"invalid bind address");
        });
        let json_line = String::from_utf8(json_buf.lock().expect("json lock").clone())
            .expect("valid utf8 json log");
        let parsed: serde_json::Value =
            serde_json::from_str(json_line.trim()).expect("fatal error emits valid JSON");
        assert_eq!(parsed["level"], "ERROR");
        assert!(parsed["timestamp"].is_string());
        assert_eq!(parsed["fields"]["message"], "vertebra-server failed");
        assert_eq!(parsed["fields"]["error"], "invalid bind address");

        let compact_buf = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let compact_sub = tracing_subscriber::fmt()
            .with_writer(VecMakeWriter(std::sync::Arc::clone(&compact_buf)))
            .with_ansi(false)
            .compact()
            .finish();
        tracing::subscriber::with_default(compact_sub, || {
            super::emit_fatal_error(&"invalid bind address");
        });
        let compact_line = String::from_utf8(compact_buf.lock().expect("compact lock").clone())
            .expect("valid utf8 compact log");
        assert!(compact_line.contains("ERROR"));
        assert!(compact_line.contains("vertebra-server failed"));
        assert!(compact_line.contains("invalid bind address"));
    }

    #[cfg(feature = "python")]
    #[test]
    fn python_worker_error_helpers_attach_extra_fields() {
        use pyo3::prelude::*;

        pyo3::Python::initialize();
        pyo3::Python::attach(|py| {
            let setup = std::ffi::CString::new(concat!(
                "import logging\n",
                "records = []\n",
                "class _Capture(logging.Handler):\n",
                "    def emit(self, record):\n",
                "        records.append(record)\n",
                "handler = _Capture()\n",
                "for name in ('vertebra.server', 'vertebra.worker.2'):\n",
                "    lg = logging.getLogger(name)\n",
                "    lg.handlers = [handler]\n",
                "    lg.propagate = False\n",
                "    lg.setLevel(logging.ERROR)\n",
                "class WorkerStartupError(RuntimeError):\n",
                "    def __init__(self, phase, prefix):\n",
                "        super().__init__(f'{phase}:{prefix}')\n",
                "        self.phase = phase\n",
                "        self.prefix = prefix\n",
            ))
            .expect("valid python setup");
            let globals = pyo3::types::PyDict::new(py);
            py.run(setup.as_c_str(), Some(&globals), None)
                .expect("run python setup");

            let import_err = PyErr::new::<pyo3::exceptions::PyImportError, _>("missing mod");
            super::log_app_import_failure(py, "missing:app", &import_err)
                .expect("log_app_import_failure");

            let startup_cls = globals
                .get_item("WorkerStartupError")
                .expect("lookup")
                .expect("WorkerStartupError");
            let startup_inst = startup_cls
                .call1(("lifespan", "/admin"))
                .expect("instantiate");
            let root = pyo3::exceptions::PyRuntimeError::new_err("lifespan exploded");
            startup_inst
                .setattr("__cause__", root.value(py))
                .expect("set cause");
            let startup_err = PyErr::from_value(startup_inst);
            super::log_embedded_worker_failure(py, 2, &startup_err)
                .expect("log_embedded_worker_failure");

            let records = globals
                .get_item("records")
                .expect("lookup records")
                .expect("records list");
            assert_eq!(records.len().expect("len"), 2);

            let first = records.get_item(0).expect("record 0");
            assert_eq!(
                first
                    .getattr("app_path")
                    .expect("app_path")
                    .extract::<String>()
                    .expect("str"),
                "missing:app"
            );

            let second = records.get_item(1).expect("record 1");
            assert_eq!(
                second
                    .getattr("worker_id")
                    .expect("worker_id")
                    .extract::<usize>()
                    .expect("usize"),
                2
            );
            assert_eq!(
                second
                    .getattr("phase")
                    .expect("phase")
                    .extract::<String>()
                    .expect("str"),
                "lifespan"
            );
            assert_eq!(
                second
                    .getattr("prefix")
                    .expect("prefix")
                    .extract::<String>()
                    .expect("str"),
                "/admin"
            );
        });
    }

    #[test]
    fn build_tokio_runtime_names_multithread_workers_vtb_http() {
        let rt = super::build_tokio_runtime(2).expect("build multi-thread runtime");
        let name = rt.block_on(async {
            tokio::spawn(async { std::thread::current().name().unwrap_or("").to_owned() })
                .await
                .expect("join spawned task")
        });
        assert_eq!(name, "vtb-http");
    }

    #[cfg(feature = "python")]
    #[test]
    fn embedded_python_workers_shutdown_and_drop_are_idempotent() {
        use pyo3::prelude::*;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        Python::initialize();
        let make_pool = |joined: Arc<AtomicBool>| -> (super::EmbeddedPythonWorkers, Py<PyAny>) {
            let stop_event = Python::attach(|py| {
                let threading = py.import("threading").expect("threading");
                threading.call_method0("Event").expect("Event").unbind()
            });
            let event_for_worker = Python::attach(|py| stop_event.clone_ref(py));
            let handle = std::thread::spawn(move || {
                Python::attach(|py| {
                    let _ = event_for_worker.bind(py).call_method1("wait", (5.0_f64,));
                });
                joined.store(true, Ordering::Release);
            });
            (
                super::EmbeddedPythonWorkers {
                    stop_event: Python::attach(|py| stop_event.clone_ref(py)),
                    handles: vec![handle],
                    drain_timeout: std::time::Duration::from_secs(5),
                },
                stop_event,
            )
        };

        let joined_explicit = Arc::new(AtomicBool::new(false));
        let (mut pool, event) = make_pool(Arc::clone(&joined_explicit));
        pool.shutdown();
        assert!(joined_explicit.load(Ordering::Acquire));
        let set_calls = Arc::new(AtomicUsize::new(0));
        let calls_ref = Arc::clone(&set_calls);
        Python::attach(|py| {
            let is_set: bool = event
                .bind(py)
                .call_method0("is_set")
                .expect("is_set")
                .extract()
                .expect("bool");
            assert!(is_set);
            let counter = pyo3::types::PyCFunction::new_closure(
                py,
                None,
                None,
                move |_: &Bound<'_, pyo3::types::PyTuple>, _| {
                    calls_ref.fetch_add(1, Ordering::AcqRel);
                },
            )
            .expect("counter");
            event.bind(py).setattr("set", counter).expect("patch set");
        });
        pool.shutdown();
        drop(pool);
        assert_eq!(set_calls.load(Ordering::Acquire), 0);

        let joined_drop = Arc::new(AtomicBool::new(false));
        let (pool_drop, _) = make_pool(Arc::clone(&joined_drop));
        drop(pool_drop);
        assert!(joined_drop.load(Ordering::Acquire));
    }
}
