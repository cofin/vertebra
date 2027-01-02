//! Pure-Rust Tokio runtime and blocking-lane re-exports for database driver crates.

pub use vertebra_core::blocking_lane;
pub use vertebra_core::runtime::{
    RuntimeConfig, block_on_runtime, block_on_runtime as block_on_db, configure_runtime,
    runtime_handle, runtime_handle as db_runtime_handle, set_embedded_runtime_handle,
};

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{block_on_db, db_runtime_handle};

    #[test]
    fn block_on_db_and_runtime_handle_work_without_pyo3() {
        let handle = db_runtime_handle();
        assert_eq!(handle.block_on(async { 11_u64 }), 11);

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let out = rt.block_on(async {
            block_on_db(async {
                tokio::time::sleep(Duration::from_millis(2)).await;
                42_u64
            })
        });
        assert_eq!(out, 42);
    }
}
