//! Shared pure-Rust multi-threaded Tokio runtime holder for Vertebra crates and extensions.

use std::future::Future;
use std::sync::OnceLock;

use tokio::runtime::{Builder, Handle, Runtime, RuntimeFlavor};

/// Per-extension or per-component Tokio runtime configuration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RuntimeConfig {
    pub label: &'static str,
    pub default_workers: Option<usize>,
    pub max_blocking_threads: Option<usize>,
}

static RUNTIME_CONFIG: OnceLock<RuntimeConfig> = OnceLock::new();
static EMBEDDED_RUNTIME_HANDLE: OnceLock<Handle> = OnceLock::new();
static SHARED_RUNTIME: OnceLock<Runtime> = OnceLock::new();

/// Register per-wheel runtime naming and worker sizing before [`runtime_handle`] runs.
pub fn configure_runtime(config: RuntimeConfig) {
    crate::blocking_lane::configure_lane(config.label, config.max_blocking_threads);
    let _ = RUNTIME_CONFIG.set(config);
}

fn can_install_embedded_handle(handle: &Handle, shared_initialized: bool) -> bool {
    handle.runtime_flavor() == RuntimeFlavor::MultiThread && !shared_initialized
}

/// Register the enclosing `vertebra-server` multi-thread Tokio runtime handle for statically
/// linked workers before `SHARED_RUNTIME` initializes.
///
/// Ignores `current_thread` handles (which would deadlock if joined from the `block_on` thread)
/// and calls made after `SHARED_RUNTIME` has already been initialized. When accepted, this
/// handle takes precedence over `VERTEBRA_IO_THREADS` for statically linked `vertebra-py`.
pub fn set_embedded_runtime_handle(handle: Handle) {
    if !can_install_embedded_handle(&handle, SHARED_RUNTIME.get().is_some()) {
        return;
    }
    let _ = EMBEDDED_RUNTIME_HANDLE.set(handle);
}

fn format_runtime_thread_name(label: Option<&str>) -> String {
    match label {
        Some(name) if !name.is_empty() => format!("vtb-{name}"),
        _ => String::from("vtb-core-rt"),
    }
}

fn resolve_runtime_worker_threads(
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

fn resolve_max_blocking_threads(config: Option<&RuntimeConfig>) -> Option<usize> {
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

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{
        EMBEDDED_RUNTIME_HANDLE, RuntimeConfig, block_on_runtime, can_install_embedded_handle,
        format_runtime_thread_name, resolve_max_blocking_threads, resolve_runtime_worker_threads,
        set_embedded_runtime_handle,
    };

    #[test]
    fn format_runtime_thread_name_and_worker_resolution() {
        let labels = [
            "bigquery",
            "databricks",
            "db2",
            "duckdb",
            "lake",
            "mongodb",
            "mssql",
            "mysql",
            "oracle",
            "postgres",
            "py",
            "redis",
            "snowflake",
            "spanner",
            "sqlite",
            "storage",
            "sybase",
            "valkey",
            "wire",
        ];
        for label in labels {
            let formatted = format_runtime_thread_name(Some(label));
            assert_eq!(formatted, format!("vtb-{label}"));
            assert!(
                formatted.len() <= 15,
                "{formatted} exceeds 15-byte OS thread name limit"
            );
        }
        assert_eq!(format_runtime_thread_name(None), "vtb-core-rt");
        assert_eq!(format_runtime_thread_name(Some("")), "vtb-core-rt");

        let blocking = RuntimeConfig {
            label: "sqlite",
            default_workers: Some(1),
            max_blocking_threads: None,
        };
        let async_io = RuntimeConfig {
            label: "postgres",
            default_workers: None,
            max_blocking_threads: None,
        };
        assert_eq!(resolve_runtime_worker_threads(Some(&blocking), None, 48), 1);
        assert_eq!(
            resolve_runtime_worker_threads(Some(&blocking), Some(" 3 "), 48),
            3
        );
        assert_eq!(resolve_runtime_worker_threads(None, Some(" 4\n"), 48), 4);
        assert_eq!(resolve_max_blocking_threads(None), None);
        assert_eq!(resolve_max_blocking_threads(Some(&async_io)), None);
        let capped = RuntimeConfig {
            label: "sqlite",
            default_workers: Some(1),
            max_blocking_threads: Some(0),
        };
        assert_eq!(resolve_max_blocking_threads(Some(&capped)), Some(1));
        let capped_64 = RuntimeConfig {
            label: "sqlite",
            default_workers: Some(1),
            max_blocking_threads: Some(64),
        };
        assert_eq!(resolve_max_blocking_threads(Some(&capped_64)), Some(64));
        let current_rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mt_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        assert!(!can_install_embedded_handle(current_rt.handle(), false));
        assert!(!can_install_embedded_handle(current_rt.handle(), true));
        assert!(can_install_embedded_handle(mt_rt.handle(), false));
        assert!(!can_install_embedded_handle(mt_rt.handle(), true));
        set_embedded_runtime_handle(current_rt.handle().clone());
        assert!(EMBEDDED_RUNTIME_HANDLE.get().is_none());
        assert_eq!(resolve_runtime_worker_threads(Some(&async_io), None, 48), 4);
        assert_eq!(resolve_runtime_worker_threads(Some(&async_io), None, 3), 3);
        assert_eq!(resolve_runtime_worker_threads(None, None, 1), 2);
        assert_eq!(resolve_runtime_worker_threads(None, Some("0"), 8), 1);
        assert_eq!(resolve_runtime_worker_threads(None, Some("128"), 8), 64);
    }

    #[test]
    fn block_on_runtime_nested_and_panic_unwind() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let out = rt.block_on(async {
            block_on_runtime(async {
                tokio::time::sleep(Duration::from_millis(2)).await;
                42_u64
            })
        });
        assert_eq!(out, 42);

        let mt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        set_embedded_runtime_handle(mt.handle().clone());
        assert!(
            EMBEDDED_RUNTIME_HANDLE.get().is_none(),
            "set_embedded_runtime_handle must be ignored once SHARED_RUNTIME is initialized"
        );
        let _guard = mt.enter();
        assert_eq!(block_on_runtime(async { 7_u64 }), 7);

        let panic_payload = std::panic::catch_unwind(|| {
            block_on_runtime(async {
                std::panic::panic_any(String::from("sentinel-core-rt-panic"));
            })
        })
        .expect_err("panic inside nested block_on_runtime must unwind");
        assert_eq!(
            panic_payload.downcast_ref::<String>().map(String::as_str),
            Some("sentinel-core-rt-panic")
        );
    }
}
