//! Configuration types for the bundler

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use std::collections::BTreeMap;
use std::path::{Component, Path, PathBuf};

/// Validate a bundle entry target string.
pub(crate) fn validate_entry_target(target: &str) -> std::result::Result<(), String> {
    match target {
        "browser" | "service-worker" | "worker" => Ok(()),
        other => Err(format!(
            "Invalid bundle entry target '{other}'; expected 'browser', 'service-worker', or 'worker'"
        )),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RelativePathError {
    Empty,
    AbsoluteOrBackslash,
    Traversal,
    CurDir,
    InvalidSegment,
}

/// Validate a relative POSIX path and return its normal path components.
pub(crate) fn parse_relative_posix_components(
    raw: &str,
    allow_curdir: bool,
) -> std::result::Result<Vec<&std::ffi::OsStr>, RelativePathError> {
    if raw.is_empty() {
        return Err(RelativePathError::Empty);
    }
    if raw.contains('\0') {
        return Err(RelativePathError::InvalidSegment);
    }
    if !allow_curdir && raw.split('/').any(|part| part == ".") {
        return Err(RelativePathError::CurDir);
    }
    let path = Path::new(raw);
    if path.is_absolute() || raw.starts_with('/') || raw.starts_with('\\') || raw.contains('\\') {
        return Err(RelativePathError::AbsoluteOrBackslash);
    }
    let mut segments = Vec::new();
    for component in path.components() {
        match component {
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(RelativePathError::Traversal);
            }
            Component::CurDir => {
                if !allow_curdir {
                    return Err(RelativePathError::CurDir);
                }
            }
            Component::Normal(seg) => {
                if seg
                    .as_encoded_bytes()
                    .last()
                    .is_some_and(|&b| b == b'.' || b == b' ')
                {
                    return Err(RelativePathError::InvalidSegment);
                }
                segments.push(seg);
            }
        }
    }
    Ok(segments)
}

/// Validate a relative output filename, rejecting absolute paths and parent traversal.
pub(crate) fn validate_output_name(name: &str) -> std::result::Result<(), String> {
    if name.trim().is_empty() {
        return Err("Bundle output_name must not be empty".to_string());
    }
    match parse_relative_posix_components(name, true) {
        Ok(segments) if !segments.is_empty() => Ok(()),
        Ok(_) | Err(RelativePathError::Empty) => Err(format!(
            "Bundle output_name '{name}' must contain at least one filename segment"
        )),
        Err(RelativePathError::AbsoluteOrBackslash) => Err(format!(
            "Bundle output_name '{name}' must be a relative POSIX path"
        )),
        Err(RelativePathError::InvalidSegment) => Err(format!(
            "Bundle output_name '{name}' contains an invalid path segment"
        )),
        Err(RelativePathError::Traversal | RelativePathError::CurDir) => Err(format!(
            "Bundle output_name '{name}' must not escape the output directory"
        )),
    }
}

/// Specification for a single bundle entry point and target runtime.
#[pyclass(immutable_type, from_py_object)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BundleEntrySpec {
    /// Entry point source file path
    #[pyo3(get, set)]
    pub entry: String,

    /// Target runtime ("browser", "service-worker", or "worker")
    #[pyo3(get, set)]
    pub target: String,

    /// Optional explicit output filename relative to outdir
    #[pyo3(get, set)]
    pub output_name: Option<String>,

    /// Whether to include a content hash in the output filename (ignored for service-worker)
    #[pyo3(get, set)]
    pub hash: bool,
}

#[pymethods]
impl BundleEntrySpec {
    #[new]
    #[pyo3(signature = (entry, target="browser".to_string(), output_name=None, hash=false))]
    pub fn new(
        entry: String,
        target: String,
        output_name: Option<String>,
        hash: bool,
    ) -> PyResult<Self> {
        validate_entry_target(&target).map_err(PyValueError::new_err)?;
        if let Some(ref name) = output_name {
            validate_output_name(name).map_err(PyValueError::new_err)?;
        }
        Ok(Self {
            entry,
            target,
            output_name,
            hash,
        })
    }

    pub fn __repr__(&self) -> String {
        format!(
            "BundleEntrySpec(entry='{}', target='{}', output_name={:?}, hash={})",
            self.entry, self.target, self.output_name, self.hash
        )
    }
}

/// Configuration for production builds
#[pyclass(immutable_type, from_py_object)]
#[derive(Clone, Debug)]
pub struct BundleConfig {
    /// Entry point file path (used when `entries` is empty)
    #[pyo3(get, set)]
    pub entry: String,

    /// Output directory
    #[pyo3(get, set)]
    pub outdir: String,

    /// Enable minification
    #[pyo3(get, set)]
    pub minify: bool,

    /// Enable source maps
    #[pyo3(get, set)]
    pub sourcemap: bool,

    /// Target environment (es2020, es2022, esnext)
    #[pyo3(get, set)]
    pub target: String,

    /// Optional multi-entry specifications overriding the single `entry` field
    #[pyo3(get, set)]
    pub entries: Vec<BundleEntrySpec>,

    /// Optional project root directory for alias/tsconfig resolution and relative sourcemap paths
    #[pyo3(get, set)]
    pub project_root: Option<String>,

    /// Optional path alias mappings (e.g. `"@/*" -> "src/*"`)
    #[pyo3(get, set)]
    pub aliases: BTreeMap<String, String>,

    /// External module specifiers to preserve as top-level imports
    #[pyo3(get, set)]
    pub external: Vec<String>,

    /// Emit AssetManifest-compatible `manifest.json` in `outdir`
    #[pyo3(get, set)]
    pub manifest: bool,
}

#[pymethods]
impl BundleConfig {
    #[new]
    #[pyo3(signature = (entry="".to_string(), outdir="dist".to_string(), minify=true, sourcemap=false, target="es2022".to_string(), entries=vec![], project_root=None, aliases=None, external=vec![], manifest=false))]
    #[allow(
        clippy::too_many_arguments,
        reason = "PyO3 constructor signature mirrors BundleConfig fields"
    )]
    pub fn new(
        entry: String,
        outdir: String,
        minify: bool,
        sourcemap: bool,
        target: String,
        entries: Vec<BundleEntrySpec>,
        project_root: Option<String>,
        aliases: Option<BTreeMap<String, String>>,
        external: Vec<String>,
        manifest: bool,
    ) -> Self {
        Self {
            entry,
            outdir,
            minify,
            sourcemap,
            target,
            entries,
            project_root,
            aliases: aliases.unwrap_or_default(),
            external,
            manifest,
        }
    }

    pub fn entry_path(&self) -> PathBuf {
        PathBuf::from(&self.entry)
    }

    pub fn output_path(&self) -> PathBuf {
        PathBuf::from(&self.outdir)
    }
}

impl Default for BundleConfig {
    fn default() -> Self {
        Self {
            entry: "src/main.ts".to_string(),
            outdir: "dist".to_string(),
            minify: true,
            sourcemap: false,
            target: "es2022".to_string(),
            entries: Vec::new(),
            project_root: None,
            aliases: BTreeMap::new(),
            external: Vec::new(),
            manifest: false,
        }
    }
}

/// Configuration for development mode with HMR
#[pyclass(immutable_type, from_py_object)]
#[derive(Clone, Debug)]
pub struct BundleDevConfig {
    /// Entry point file path
    #[pyo3(get, set)]
    pub entry: String,

    /// Watch directories
    #[pyo3(get, set)]
    pub watch_dirs: Vec<String>,

    /// HMR WebSocket port
    #[pyo3(get, set)]
    pub hmr_port: u16,

    /// File extensions to watch
    #[pyo3(get, set)]
    pub extensions: Vec<String>,

    /// Debounce delay in milliseconds
    #[pyo3(get, set)]
    pub debounce_ms: u64,
}

#[pymethods]
impl BundleDevConfig {
    #[new]
    #[pyo3(signature = (entry, watch_dirs=vec!["src".to_string()], hmr_port=5173, extensions=vec!["ts".to_string(), "tsx".to_string(), "js".to_string(), "jsx".to_string()], debounce_ms=100))]
    pub fn new(
        entry: String,
        watch_dirs: Vec<String>,
        hmr_port: u16,
        extensions: Vec<String>,
        debounce_ms: u64,
    ) -> Self {
        Self {
            entry,
            watch_dirs,
            hmr_port,
            extensions,
            debounce_ms,
        }
    }
}

impl Default for BundleDevConfig {
    fn default() -> Self {
        Self {
            entry: "src/main.ts".to_string(),
            watch_dirs: vec!["src".to_string()],
            hmr_port: 5173,
            extensions: vec![
                "ts".to_string(),
                "tsx".to_string(),
                "js".to_string(),
                "jsx".to_string(),
            ],
            debounce_ms: 100,
        }
    }
}

/// Result returned from a bundler build
#[pyclass(frozen, immutable_type, from_py_object)]
#[derive(Clone, Debug)]
pub struct BundleResult {
    /// Output files generated
    #[pyo3(get)]
    pub outputs: Vec<BundleOutput>,

    /// Build duration in milliseconds
    #[pyo3(get)]
    pub duration_ms: u64,

    /// Warnings generated during build
    #[pyo3(get)]
    pub warnings: Vec<String>,
}

#[pymethods]
impl BundleResult {
    #[new]
    pub fn new(outputs: Vec<BundleOutput>, duration_ms: u64, warnings: Vec<String>) -> Self {
        Self {
            outputs,
            duration_ms,
            warnings,
        }
    }

    pub fn __repr__(&self) -> String {
        format!(
            "BundleResult(outputs={}, duration_ms={}, warnings={})",
            self.outputs.len(),
            self.duration_ms,
            self.warnings.len()
        )
    }
}

/// Single output file produced by a bundler build
#[pyclass(frozen, immutable_type, from_py_object)]
#[derive(Clone, Debug)]
pub struct BundleOutput {
    /// Output path relative to outdir
    #[pyo3(get)]
    pub path: String,

    /// File size in bytes
    #[pyo3(get)]
    pub size: u64,

    /// Whether this is an entry point
    #[pyo3(get)]
    pub is_entry: bool,

    /// Target runtime ("browser", "service-worker", or "worker")
    #[pyo3(get)]
    pub target: String,
}

#[pymethods]
impl BundleOutput {
    #[new]
    #[pyo3(signature = (path, size, is_entry, target="browser".to_string()))]
    pub fn new(path: String, size: u64, is_entry: bool, target: String) -> Self {
        Self {
            path,
            size,
            is_entry,
            target,
        }
    }

    pub fn __repr__(&self) -> String {
        format!(
            "BundleOutput(path='{}', size={}, is_entry={}, target='{}')",
            self.path, self.size, self.is_entry, self.target
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_bundle_config_defaults() {
        let config = BundleConfig::default();
        assert_eq!(config.entry, "src/main.ts");
        assert_eq!(config.outdir, "dist");
        assert!(config.minify);
        assert!(!config.sourcemap);
        assert_eq!(config.target, "es2022");
        assert!(config.entries.is_empty());
        assert_eq!(config.project_root, None);
        assert!(config.aliases.is_empty());
        assert!(config.external.is_empty());
        assert!(!config.manifest);
    }

    #[test]
    fn test_bundle_config_constructor_overrides() {
        let mut aliases = BTreeMap::new();
        aliases.insert("@/*".to_string(), "src/*".to_string());
        let config = BundleConfig::new(
            "src/index.ts".to_string(),
            "build".to_string(),
            false,
            true,
            "esnext".to_string(),
            vec![],
            Some("/workspace/app".to_string()),
            Some(aliases),
            vec!["react".to_string(), "lodash/*".to_string()],
            true,
        );
        assert_eq!(config.project_root.as_deref(), Some("/workspace/app"));
        assert_eq!(config.aliases.get("@/*").map(String::as_str), Some("src/*"));
        assert_eq!(config.external, vec!["react", "lodash/*"]);
        assert!(config.manifest);
    }

    #[test]
    fn test_bundle_dev_config_defaults() {
        let config = BundleDevConfig::default();
        assert_eq!(config.entry, "src/main.ts");
        assert_eq!(config.watch_dirs, vec!["src"]);
        assert_eq!(config.hmr_port, 5173);
        assert_eq!(config.extensions, vec!["ts", "tsx", "js", "jsx"]);
        assert_eq!(config.debounce_ms, 100);
    }

    #[test]
    fn test_validate_entry_target_and_output_name() {
        assert!(validate_entry_target("browser").is_ok());
        assert!(validate_entry_target("service-worker").is_ok());
        assert!(validate_entry_target("worker").is_ok());

        let invalid_node = validate_entry_target("node").unwrap_err();
        assert_eq!(
            invalid_node,
            "Invalid bundle entry target 'node'; expected 'browser', 'service-worker', or 'worker'"
        );
        let invalid_empty = validate_entry_target("").unwrap_err();
        assert_eq!(
            invalid_empty,
            "Invalid bundle entry target ''; expected 'browser', 'service-worker', or 'worker'"
        );

        let worker_unhashed = BundleEntrySpec::new(
            "src/worker.ts".to_string(),
            "worker".to_string(),
            Some("worker.js".to_string()),
            false,
        )
        .unwrap();
        assert_eq!(worker_unhashed.target, "worker");
        assert!(!worker_unhashed.hash);
        assert_eq!(worker_unhashed.output_name.as_deref(), Some("worker.js"));

        let worker_hashed = BundleEntrySpec::new(
            "src/calc.ts".to_string(),
            "worker".to_string(),
            Some("workers/calc.js".to_string()),
            true,
        )
        .unwrap();
        assert_eq!(worker_hashed.target, "worker");
        assert!(worker_hashed.hash);
        assert_eq!(
            worker_hashed.output_name.as_deref(),
            Some("workers/calc.js")
        );

        assert!(
            BundleEntrySpec::new("src/a.ts".to_string(), "node".to_string(), None, false).is_err()
        );
        assert!(BundleEntrySpec::new("src/a.ts".to_string(), String::new(), None, false).is_err());

        assert!(validate_output_name("sw.js").is_ok());
        assert!(validate_output_name("./sw.js").is_ok());
        assert!(validate_output_name("workers/sw.js").is_ok());
        assert!(validate_output_name("").is_err());
        assert!(validate_output_name(".").is_err());
        assert!(validate_output_name("./").is_err());
        assert!(validate_output_name("./.").is_err());
        assert!(validate_output_name("../sw.js").is_err());
        assert!(validate_output_name("a/../sw.js").is_err());
        assert!(validate_output_name("/abs/sw.js").is_err());
        assert!(validate_output_name("sub\\sw.js").is_err());
    }
}
