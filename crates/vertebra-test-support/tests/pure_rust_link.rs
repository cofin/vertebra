//! Pure-Rust integration verification linking `vertebra-storage` and all 14 database driver
//! crates with `default-features = false` (no `pyo3`, no `libpython`, no `PyInit__native` collision).

#[cfg(any(target_os = "macos", target_os = "linux"))]
use std::process::Command;
use std::sync::OnceLock;

use bytes::Bytes;
use vertebra_test_support::pure_rust_verify::{
    exercise_all_fifteen_pure_rust_crates, roundtrip_memory_storage,
};

static EMBEDDED_TEST_RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();

// Dynamic-linker inspection relies on `otool -L` (macOS) or `ldd` (Linux); Windows lacks both tools
// and verifies absence of `pyo3` via Cargo feature resolution and build-time link checks.
#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn pure_rust_binary_has_zero_libpython_links() {
    let exe = std::env::current_exe().expect("resolve current_exe");

    #[cfg(target_os = "macos")]
    let (tool, output) = (
        "otool -L",
        Command::new("otool")
            .arg("-L")
            .arg(&exe)
            .output()
            .expect("run otool -L"),
    );

    #[cfg(target_os = "linux")]
    let (tool, output) = (
        "ldd",
        Command::new("ldd").arg(&exe).output().expect("run ldd"),
    );

    assert!(
        output.status.success(),
        "{tool} failed for {}: {}",
        exe.display(),
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        !stdout.trim().is_empty(),
        "{tool} produced empty dynamic dependency output for {}",
        exe.display()
    );
    let lower = stdout.to_ascii_lowercase();
    assert!(
        !lower.contains("libpython"),
        "pure-Rust test binary unexpectedly links libpython:\n{stdout}"
    );
    assert!(
        !lower.contains("python.framework"),
        "pure-Rust test binary unexpectedly links Python.framework:\n{stdout}"
    );
}

#[test]
fn embedded_runtime_handle_works_without_pyo3() {
    // Keep the runtime alive in a static OnceLock so the process-global embedded handle never dangles.
    let rt = EMBEDDED_TEST_RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("build multi-thread Tokio runtime")
    });

    vertebra_core::runtime::set_embedded_runtime_handle(rt.handle().clone());
    assert_eq!(
        vertebra_core::runtime::runtime_handle().id(),
        rt.handle().id(),
        "embedded runtime handle must be registered without pyo3"
    );

    let sum = vertebra_db::runtime::block_on_db(async { 20_u64 + 22_u64 });
    assert_eq!(sum, 42);

    let payload = b"vertebra-pure-rust-roundtrip";
    let fetched = roundtrip_memory_storage("pure-rust/check.bin", payload);
    assert_eq!(fetched, Bytes::from_static(payload));
}

#[test]
fn links_all_fifteen_pure_rust_crates() {
    exercise_all_fifteen_pure_rust_crates();
}
