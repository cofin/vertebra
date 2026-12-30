//! vertebra-bundler: Native OXC bundler integration for Vertebra
//!
//! This crate provides high-performance JavaScript/TypeScript bundling
//! using oxc (the foundation of Rolldown) with PyO3 Python bindings.

pub mod bundler;
pub mod config;
pub mod css;
pub mod declarations;
pub mod errors;
pub mod hmr;
pub(crate) mod linker;
pub mod npm;
pub mod precompress;
pub mod resolver;
pub mod ssr;
pub mod test_runner;

use pyo3::prelude::*;

pub use bundler::Bundler;
pub use config::{BundleConfig, BundleDevConfig, BundleEntrySpec, BundleOutput, BundleResult};
pub use css::minify_css;
pub use declarations::TypeDeclarationGenerator;
pub use errors::BundlerError;
pub use hmr::{HmrEvent, SourceWatcher, SourceWatcherHandle};
pub use npm::{
    NpmInstallConfig, NpmInstallResult, NpmResolvedPackage, install_npm_packages, read_js_lockfile,
};
pub use precompress::precompress_assets;
pub use ssr::{SSRPool, SSRResult};
pub use test_runner::{JsTestCaseResult, JsTestFileResult, JsTestReport, run_js_tests};

/// Python module definition
#[pymodule(name = "_native", gil_used = false)]
fn _bundler(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("FREE_THREADED", cfg!(Py_GIL_DISABLED))?;
    m.add("GIL_USED", false)?;
    m.add_class::<Bundler>()?;
    m.add_class::<BundleConfig>()?;
    m.add_class::<BundleDevConfig>()?;
    m.add_class::<BundleEntrySpec>()?;
    m.add_class::<BundleResult>()?;
    m.add_class::<BundleOutput>()?;
    m.add_class::<SourceWatcherHandle>()?;
    m.add_class::<SSRPool>()?;
    m.add_class::<SSRResult>()?;
    m.add_class::<TypeDeclarationGenerator>()?;
    m.add_class::<NpmInstallConfig>()?;
    m.add_class::<NpmResolvedPackage>()?;
    m.add_class::<NpmInstallResult>()?;
    m.add_class::<JsTestCaseResult>()?;
    m.add_class::<JsTestFileResult>()?;
    m.add_class::<JsTestReport>()?;
    m.add_function(wrap_pyfunction!(css::py_minify_css, m)?)?;
    m.add_function(wrap_pyfunction!(precompress_assets, m)?)?;
    m.add_function(wrap_pyfunction!(install_npm_packages, m)?)?;
    m.add_function(wrap_pyfunction!(read_js_lockfile, m)?)?;
    m.add_function(wrap_pyfunction!(run_js_tests, m)?)?;
    Ok(())
}
