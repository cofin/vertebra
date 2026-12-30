use std::future::Future;
use std::sync::OnceLock;

use tokio::runtime::{Builder, Handle, Runtime, RuntimeFlavor};

/// Per-extension Tokio runtime configuration registered during `#[pymodule]` init.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RuntimeConfig {
    pub label: &'static str,
    pub default_workers: Option<usize>,
    pub max_blocking_threads: Option<usize>,
}

static RUNTIME_CONFIG: OnceLock<RuntimeConfig> = OnceLock::new();
pub(super) static EMBEDDED_RUNTIME_HANDLE: OnceLock<Handle> = OnceLock::new();
static SHARED_RUNTIME: OnceLock<Runtime> = OnceLock::new();

/// Register per-wheel runtime naming and worker sizing before [`runtime_handle`] runs.
pub fn configure_runtime(config: RuntimeConfig) {
    crate::blocking_lane::configure_lane(config.label, config.max_blocking_threads);
    let _ = RUNTIME_CONFIG.set(config);
}

/// Register the enclosing `vertebra-server` multi-thread Tokio runtime handle for statically
/// linked workers before `SHARED_RUNTIME` initializes.
///
/// Ignores `current_thread` handles (which would deadlock if joined from the `block_on` thread)
/// and calls made after `SHARED_RUNTIME` has already been initialized. When accepted, this
/// handle takes precedence over `VERTEBRA_IO_THREADS` for statically linked `vertebra-py`.
pub fn set_embedded_runtime_handle(handle: Handle) {
    if handle.runtime_flavor() != RuntimeFlavor::MultiThread || SHARED_RUNTIME.get().is_some() {
        return;
    }
    let _ = EMBEDDED_RUNTIME_HANDLE.set(handle);
}

pub(super) fn format_runtime_thread_name(label: Option<&str>) -> String {
    match label {
        Some(name) if !name.is_empty() => format!("vtb-{name}"),
        _ => String::from("vtb-core-rt"),
    }
}

pub(super) fn resolve_runtime_worker_threads(
    config: Option<&RuntimeConfig>,
    env_override: Option<&str>,
    available_cpus: usize,
) -> usize {
    let default_threads = available_cpus.clamp(2, 4);
    env_override
        .and_then(|v| v.trim().parse::<usize>().ok())
        .or_else(|| config.and_then(|c| c.default_workers))
        .unwrap_or(default_threads)
        .clamp(1, 64)
}

pub(super) fn resolve_max_blocking_threads(config: Option<&RuntimeConfig>) -> Option<usize> {
    config
        .and_then(|c| c.max_blocking_threads)
        .map(|n| n.max(1))
}

/// Return a handle to the shared multi-threaded Tokio runtime.
///
/// Returns the handle registered via [`set_embedded_runtime_handle`] first (taking precedence
/// over `VERTEBRA_IO_THREADS` for statically linked `vertebra-py`). Otherwise lazily builds a
/// per-extension runtime where `VERTEBRA_IO_THREADS` (`1..=64`) overrides the configured default.
pub fn runtime_handle() -> &'static Handle {
    if let Some(handle) = EMBEDDED_RUNTIME_HANDLE.get() {
        return handle;
    }
    SHARED_RUNTIME
        .get_or_init(|| {
            let config = RUNTIME_CONFIG.get();
            let available_cpus = std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(4);
            let env_override = std::env::var("VERTEBRA_IO_THREADS").ok();
            let worker_threads =
                resolve_runtime_worker_threads(config, env_override.as_deref(), available_cpus);
            let thread_name = format_runtime_thread_name(config.map(|c| c.label));
            let mut builder = Builder::new_multi_thread();
            builder
                .worker_threads(worker_threads)
                .enable_all()
                .thread_name(thread_name);
            if let Some(max_blocking) = resolve_max_blocking_threads(config) {
                builder.max_blocking_threads(max_blocking);
            }
            builder
                .build()
                .expect("failed to build vertebra-core tokio runtime")
        })
        .handle()
}

/// Drive a Rust future synchronously on the shared Tokio runtime, re-raising any panic
/// payload from the scoped helper thread when invoked inside an active Tokio runtime.
pub fn block_on_runtime<F>(fut: F) -> F::Output
where
    F: Future + Send,
    F::Output: Send,
{
    if Handle::try_current().is_ok() {
        std::thread::scope(
            |s| match s.spawn(|| runtime_handle().block_on(fut)).join() {
                Ok(output) => output,
                Err(payload) => std::panic::resume_unwind(payload),
            },
        )
    } else {
        runtime_handle().block_on(fut)
    }
}
