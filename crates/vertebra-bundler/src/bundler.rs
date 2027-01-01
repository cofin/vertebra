//! Bundler -- Main bundler implementation using OXC

use crate::config::{
    BundleConfig, BundleDevConfig, BundleEntrySpec, BundleOutput, BundleResult,
    validate_entry_target, validate_output_name,
};
use crate::errors::{BundlerError, Result};
use crate::hmr::{WatcherState, drain_hmr_events};
use crate::linker::{link_module_graph_with_asset_prefix, relative_posix_path};
use crate::resolver::ModuleResolver;
use base64::Engine as _;
use oxc_allocator::Allocator;
use oxc_ast::ast::Program;
use oxc_codegen::{Codegen, CodegenOptions};
use oxc_parser::Parser;
use oxc_semantic::SemanticBuilder;
use oxc_span::SourceType;
use oxc_transformer::{TransformOptions, Transformer};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyType;
use sha2::{Digest, Sha256};
use std::borrow::Cow;
use std::collections::{BTreeMap, HashSet};
use std::fmt::Write as _;
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::sync::Mutex;
use std::time::Instant;

/// Main bundler class exposed to Python via PyO3
#[derive(Default)]
#[pyclass(name = "Bundler", frozen, immutable_type)]
pub struct Bundler {
    config: Option<BundleConfig>,
    dev_config: Option<BundleDevConfig>,
    dev_state: Mutex<WatcherState>,
}

#[pymethods]
impl Bundler {
    /// Create a new Bundler instance, optionally bound to a build and dev configuration.
    #[new]
    #[pyo3(signature = (config=None, *, dev_config=None))]
    pub fn new(config: Option<BundleConfig>, dev_config: Option<BundleDevConfig>) -> Self {
        Self {
            config,
            dev_config,
            ..Self::default()
        }
    }

    /// Construct a Bundler bound to a BundleConfig and optional BundleDevConfig.
    #[classmethod]
    #[pyo3(signature = (config, *, dev_config=None))]
    pub fn from_config(
        _cls: &Bound<'_, PyType>,
        config: BundleConfig,
        dev_config: Option<BundleDevConfig>,
    ) -> Self {
        Self {
            config: Some(config),
            dev_config,
            ..Self::default()
        }
    }

    /// Return the bound production bundle configuration, if any.
    #[getter]
    pub fn config(&self) -> Option<BundleConfig> {
        self.config.clone()
    }

    /// Return the bound dev watcher configuration, if any.
    #[getter]
    pub fn dev_config(&self) -> Option<BundleDevConfig> {
        self.dev_config.clone()
    }

    /// Enter a context manager scope returning this Bundler instance.
    pub fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    /// Exit a context manager scope, stopping any active dev watcher.
    #[pyo3(signature = (_exc_type=None, _exc_value=None, _traceback=None))]
    pub fn __exit__(
        &self,
        py: Python<'_>,
        _exc_type: Option<&Bound<'_, PyAny>>,
        _exc_value: Option<&Bound<'_, PyAny>>,
        _traceback: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<bool> {
        self.stop_dev(py)?;
        Ok(false)
    }

    /// Build a bundle from the bound configuration or an explicit override.
    #[pyo3(signature = (config=None))]
    pub fn build(&self, py: Python<'_>, config: Option<&BundleConfig>) -> PyResult<BundleResult> {
        let effective = config
            .or(self.config.as_ref())
            .ok_or_else(|| {
                PyValueError::new_err(
                    "Bundler.build() requires a BundleConfig passed to Bundler(config) or build(config)",
                )
            })?
            .clone();
        let result = py.detach(|| self.build_internal(&effective))?;
        Ok(result)
    }

    /// Start development mode with HMR using the bound dev configuration or an explicit override.
    #[pyo3(signature = (config=None))]
    pub fn start_dev(&self, py: Python<'_>, config: Option<&BundleDevConfig>) -> PyResult<()> {
        let effective = config
            .or(self.dev_config.as_ref())
            .ok_or_else(|| {
                PyValueError::new_err(
                    "Bundler.start_dev() requires a BundleDevConfig passed to Bundler(dev_config=...) or start_dev(config)",
                )
            })?;
        let watch_dirs: Vec<PathBuf> = effective.watch_dirs.iter().map(PathBuf::from).collect();
        let extensions = effective.extensions.clone();
        let debounce_ms = effective.debounce_ms;
        let hmr_port = effective.hmr_port;

        py.detach(|| {
            let mut dev = self
                .dev_state
                .lock()
                .map_err(|_| BundlerError::Poisoned("bundler dev_state"))?;
            dev.start_dev(watch_dirs, extensions, debounce_ms, hmr_port)
        })?;
        Ok(())
    }

    /// Stop development mode
    pub fn stop_dev(&self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| {
            let mut dev = self
                .dev_state
                .lock()
                .map_err(|_| BundlerError::Poisoned("bundler dev_state"))?;
            dev.stop()
        })?;
        Ok(())
    }

    /// Drain updated file paths from the dev watcher receiver.
    #[pyo3(signature = (timeout_ms=None))]
    pub fn poll_events(&self, py: Python<'_>, timeout_ms: Option<u64>) -> PyResult<Vec<String>> {
        let rx = {
            let dev = self
                .dev_state
                .lock()
                .map_err(|_| BundlerError::Poisoned("bundler dev_state"))?;
            match dev.receiver() {
                Some(rx) => rx,
                None => return Ok(Vec::new()),
            }
        };
        Ok(py.detach(|| drain_hmr_events(&rx, timeout_ms)))
    }

    /// Transform a single TypeScript/JavaScript file
    pub fn transform_file(&self, py: Python<'_>, path: &str, source: &str) -> PyResult<String> {
        let result = py.detach(|| transform_internal(path, source, false, "es2022", false))?;
        Ok(result.0)
    }

    /// Parse a file and return diagnostics
    pub fn check_file(&self, py: Python<'_>, path: &str, source: &str) -> PyResult<Vec<String>> {
        py.detach(|| {
            let allocator = Allocator::default();
            let source_type = SourceType::from_path(path).unwrap_or_default();
            let ret = Parser::new(&allocator, source, source_type).parse();
            let diagnostics: Vec<String> = ret.diagnostics.iter().map(|e| e.to_string()).collect();
            Ok(diagnostics)
        })
    }

    /// Notify connected clients of a type definition change
    #[pyo3(signature = (version=None))]
    pub fn notify_type_change(&self, version: Option<String>) -> PyResult<()> {
        let dev = self
            .dev_state
            .lock()
            .map_err(|_| BundlerError::Poisoned("bundler dev_state"))?;
        dev.notify_type_change(&version.unwrap_or_else(|| "latest".to_string()));
        Ok(())
    }

    /// Trigger a full reload for connected clients
    pub fn notify_reload(&self) -> PyResult<()> {
        let dev = self
            .dev_state
            .lock()
            .map_err(|_| BundlerError::Poisoned("bundler dev_state"))?;
        dev.notify_reload();
        Ok(())
    }

    /// Get the HMR WebSocket URL if in dev mode
    pub fn hmr_url(&self) -> Option<String> {
        self.dev_state.lock().ok().and_then(|dev| dev.hmr_url())
    }

    /// Check if dev mode is active
    pub fn is_dev_mode(&self) -> bool {
        self.dev_state
            .lock()
            .map(|dev| dev.is_dev_mode())
            .unwrap_or(false)
    }
}

struct PlannedOutput {
    rel_path: String,
    contents: Vec<u8>,
    is_entry: bool,
    target: String,
}

fn normalize_relative_output_path(raw: &str) -> String {
    let mut parts = Vec::new();
    for comp in Path::new(raw).components() {
        if let Component::Normal(seg) = comp {
            parts.push(seg.to_string_lossy().into_owned());
        }
    }
    parts.join("/")
}

fn compute_output_rel_path(spec: &BundleEntrySpec, entry_path: &Path, code: &str) -> String {
    let base_rel = match spec.output_name.as_deref() {
        Some(explicit) => {
            let normalized = normalize_relative_output_path(explicit);
            if Path::new(&normalized).extension().is_some() {
                normalized
            } else {
                format!("{normalized}.js")
            }
        }
        None => {
            let entry_stem = entry_path
                .file_stem()
                .map(|s| s.to_string_lossy().to_string())
                .unwrap_or_else(|| "bundle".to_string());
            format!("{entry_stem}.js")
        }
    };

    if spec.target == "service-worker" || !spec.hash {
        return base_rel;
    }

    let digest = Sha256::digest(code.as_bytes());
    let short_hash = hex::encode(&digest[..4]);
    let rel_path = Path::new(&base_rel);
    let stem = rel_path
        .file_stem()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_else(|| "bundle".to_string());
    let ext = rel_path
        .extension()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_else(|| "js".to_string());
    let hashed_name = format!("{stem}.{short_hash}.{ext}");
    match rel_path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => {
            format!("{}/{hashed_name}", parent.to_string_lossy())
        }
        _ => hashed_name,
    }
}

#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct ManifestJsonEntry {
    file: String,
    src: String,
    is_entry: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    target: Option<String>,
    imports: Vec<String>,
    assets: Vec<String>,
    integrity: String,
}

impl Bundler {
    /// Internal build implementation supporting single-entry and multi-entry targets.
    fn build_internal(&self, config: &BundleConfig) -> Result<BundleResult> {
        let start = Instant::now();
        let warnings = Vec::new();

        let single_entry;
        let effective_entries: &[BundleEntrySpec] = if !config.entries.is_empty() {
            &config.entries
        } else if !config.entry.trim().is_empty() {
            single_entry = [BundleEntrySpec {
                entry: config.entry.clone(),
                target: "browser".to_string(),
                output_name: None,
                hash: false,
            }];
            &single_entry
        } else {
            return Err(BundlerError::Transform(
                "BundleConfig requires a non-empty 'entry' or 'entries' list".to_string(),
            ));
        };

        for spec in effective_entries {
            validate_entry_target(&spec.target).map_err(BundlerError::Transform)?;
            if let Some(ref name) = spec.output_name {
                validate_output_name(name).map_err(BundlerError::Transform)?;
            }
        }

        let project_root_opt = config
            .project_root
            .as_deref()
            .map(str::trim)
            .filter(|p| !p.is_empty())
            .map(Path::new);
        let resolver = ModuleResolver::new(project_root_opt, &config.aliases, &config.external);
        let shared_canonical_root = resolver.canonical_root().map(Path::to_path_buf);

        let mut planned: Vec<PlannedOutput> = Vec::new();
        let mut seen_paths: HashSet<String> = HashSet::new();
        let mut seen_asset_paths: HashSet<String> = HashSet::new();
        let mut seen_manifest_sources: HashSet<PathBuf> = HashSet::new();
        let mut manifest_entries: BTreeMap<String, ManifestJsonEntry> = BTreeMap::new();

        for spec in effective_entries {
            let entry_path = PathBuf::from(&spec.entry);
            let canonical_root = match shared_canonical_root.as_deref() {
                Some(root) => Cow::Borrowed(root),
                None => {
                    let raw_root = entry_path
                        .parent()
                        .filter(|p| !p.as_os_str().is_empty())
                        .unwrap_or_else(|| Path::new("."));
                    Cow::Owned(
                        raw_root
                            .canonicalize()
                            .unwrap_or_else(|_| raw_root.to_path_buf()),
                    )
                }
            };
            let asset_url_prefix = match spec.output_name.as_deref() {
                Some(explicit) => {
                    let normalized = normalize_relative_output_path(explicit);
                    let depth = normalized.matches('/').count();
                    if depth == 0 {
                        Cow::Borrowed("./")
                    } else {
                        Cow::Owned("../".repeat(depth))
                    }
                }
                None => Cow::Borrowed("./"),
            };
            let allocator = Allocator::default();
            let mut graph = resolver.build_graph(&allocator, &entry_path)?;
            let linked = link_module_graph_with_asset_prefix(
                &allocator,
                &mut graph,
                config.minify,
                &config.target,
                config.sourcemap,
                &canonical_root,
                &asset_url_prefix,
            )?;

            let mut final_code = linked.code;
            let sourcemap = linked.sourcemap;
            let mut entry_assets = Vec::with_capacity(linked.assets.len());
            let mut seen_entry_assets: HashSet<String> =
                HashSet::with_capacity(linked.assets.len());
            for asset in linked.assets {
                if seen_entry_assets.insert(asset.rel_path.clone()) {
                    entry_assets.push(asset.rel_path.clone());
                }
                if seen_asset_paths.insert(asset.rel_path.clone()) {
                    if !seen_paths.insert(asset.rel_path.clone()) {
                        return Err(BundlerError::Transform(format!(
                            "Duplicate bundle output path detected: '{}'",
                            asset.rel_path
                        )));
                    }
                    planned.push(PlannedOutput {
                        rel_path: asset.rel_path,
                        contents: asset.contents,
                        is_entry: false,
                        target: spec.target.clone(),
                    });
                }
            }

            let output_rel = compute_output_rel_path(spec, &entry_path, &final_code);
            if !seen_paths.insert(output_rel.clone()) {
                return Err(BundlerError::Transform(format!(
                    "Duplicate bundle output path detected: '{output_rel}'"
                )));
            }

            if config.sourcemap
                && let Some(map_str) = sourcemap
            {
                let map_rel = format!("{output_rel}.map");
                if !seen_paths.insert(map_rel.clone()) {
                    return Err(BundlerError::Transform(format!(
                        "Duplicate bundle sourcemap path detected: '{map_rel}'"
                    )));
                }
                let map_basename: Cow<'_, str> = Path::new(&map_rel)
                    .file_name()
                    .map(|s| s.to_string_lossy())
                    .unwrap_or(Cow::Borrowed(&map_rel));
                let _ = writeln!(final_code, "\n//# sourceMappingURL={map_basename}");
                planned.push(PlannedOutput {
                    rel_path: map_rel,
                    contents: map_str.into_bytes(),
                    is_entry: false,
                    target: spec.target.clone(),
                });
            }

            if config.manifest {
                let entry_node = &graph.modules[graph.entry_id];
                if !seen_manifest_sources.insert(entry_node.path.clone()) {
                    return Err(BundlerError::Transform(format!(
                        "Duplicate manifest entry for source '{}'",
                        entry_node.path.display()
                    )));
                }
                let mut entry_key = if entry_node.path.starts_with(canonical_root.as_ref()) {
                    relative_posix_path(canonical_root.as_ref(), &entry_node.path)
                } else {
                    entry_path
                        .file_name()
                        .map(|s| s.to_string_lossy().into_owned())
                        .unwrap_or_else(|| normalize_relative_output_path(&spec.entry))
                };
                if manifest_entries.contains_key(&entry_key) {
                    let fallback = normalize_relative_output_path(&spec.entry);
                    if !fallback.is_empty() && !manifest_entries.contains_key(&fallback) {
                        entry_key = fallback;
                    } else {
                        return Err(BundlerError::Transform(format!(
                            "Duplicate manifest entry key detected: '{entry_key}'"
                        )));
                    }
                }
                let digest = Sha256::digest(final_code.as_bytes());
                let integrity = format!(
                    "sha256-{}",
                    base64::engine::general_purpose::STANDARD.encode(digest)
                );
                manifest_entries.insert(
                    entry_key.clone(),
                    ManifestJsonEntry {
                        file: output_rel.clone(),
                        src: entry_key,
                        is_entry: spec.target == "browser",
                        target: if spec.target == "browser" {
                            None
                        } else {
                            Some(spec.target.clone())
                        },
                        imports: Vec::new(),
                        assets: entry_assets,
                        integrity,
                    },
                );
            }

            planned.push(PlannedOutput {
                rel_path: output_rel,
                contents: final_code.into_bytes(),
                is_entry: true,
                target: spec.target.clone(),
            });
        }

        if config.manifest {
            let manifest_rel = "manifest.json".to_string();
            if !seen_paths.insert(manifest_rel.clone()) {
                return Err(BundlerError::Transform(format!(
                    "Duplicate bundle output path detected: '{manifest_rel}'"
                )));
            }
            let manifest_json = serde_json::to_string_pretty(&manifest_entries).map_err(|e| {
                BundlerError::Transform(format!("Failed to serialize manifest.json: {e}"))
            })?;
            planned.push(PlannedOutput {
                rel_path: manifest_rel,
                contents: manifest_json.into_bytes(),
                is_entry: false,
                target: "browser".to_string(),
            });
        }

        let out_dir = config.output_path();
        fs::create_dir_all(&out_dir)?;

        let mut outputs = Vec::with_capacity(planned.len());
        for item in planned {
            let full_path = out_dir.join(&item.rel_path);
            if let Some(parent) = full_path.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::write(&full_path, &item.contents)?;
            outputs.push(BundleOutput::new(
                item.rel_path,
                item.contents.len() as u64,
                item.is_entry,
                item.target,
            ));
        }

        let duration_ms = start.elapsed().as_millis() as u64;
        Ok(BundleResult::new(outputs, duration_ms, warnings))
    }
}

/// Parse JavaScript/TypeScript source into an OXC AST program, joining parse diagnostics on error.
pub(crate) fn parse_source<'a>(
    allocator: &'a Allocator,
    path: &Path,
    source: &'a str,
    source_type: SourceType,
) -> Result<Program<'a>> {
    let ret = Parser::new(allocator, source, source_type).parse();
    if !ret.diagnostics.is_empty() {
        return Err(BundlerError::Parse {
            path: path.to_string_lossy().into_owned(),
            message: ret
                .diagnostics
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join("; "),
        });
    }
    Ok(ret.program)
}

/// Run OXC semantic analysis and AST transformation using `transform_options`.
pub(crate) fn transform_program<'a>(
    allocator: &'a Allocator,
    path: &Path,
    program: &mut Program<'a>,
    transform_options: &TransformOptions,
) -> Result<()> {
    let semantic_ret = SemanticBuilder::new().build(program);
    let scoping = semantic_ret.semantic.into_scoping();
    let transform_result =
        Transformer::new(allocator, path, transform_options).build_with_scoping(scoping, program);
    if !transform_result.diagnostics.is_empty() {
        let msgs: Vec<String> = transform_result
            .diagnostics
            .iter()
            .map(ToString::to_string)
            .collect();
        return Err(BundlerError::Transform(msgs.join("; ")));
    }
    Ok(())
}

/// Transform TypeScript/JavaScript to ES target, stripping type annotations
fn transform_internal(
    path: &str,
    source: &str,
    minify: bool,
    target: &str,
    sourcemap: bool,
) -> Result<(String, Option<String>)> {
    let allocator = Allocator::default();
    let source_type = SourceType::from_path(path).unwrap_or_default();
    let file_path = Path::new(path);

    let mut program = parse_source(&allocator, file_path, source, source_type)?;
    let transform_options =
        TransformOptions::from_target(target).map_err(BundlerError::Transform)?;
    transform_program(&allocator, file_path, &mut program, &transform_options)?;

    // Generate output code
    let source_map_path = if sourcemap {
        Some(PathBuf::from(file_path.file_name().unwrap_or_default()))
    } else {
        None
    };

    let codegen = Codegen::new()
        .with_options(CodegenOptions {
            minify,
            source_map_path,
            ..CodegenOptions::default()
        })
        .build(&program);

    let map_str = codegen.map.map(|m| m.to_json_string());
    Ok((codegen.code, map_str))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn test_transform_typescript() {
        let ts_source = "const greeting: string = 'hello';\nfunction add(a: number, b: number): number { return a + b; }\n";
        let result = transform_internal("test.ts", ts_source, false, "es2022", false);
        assert!(result.is_ok(), "Transform failed: {:?}", result.err());
        let (output, _) = result.unwrap();
        assert!(
            !output.contains(": string"),
            "Type annotation not stripped: {}",
            output
        );
        assert!(
            !output.contains(": number"),
            "Type annotation not stripped: {}",
            output
        );
        assert!(output.contains("greeting"));
        assert!(output.contains("hello"));
        assert!(output.contains("return a + b"));
    }

    #[test]
    fn test_minify_output() {
        let source = "const   greeting   =   'hello';\n\nconst   x   =   42;\n";
        let result = transform_internal("test.js", source, true, "es2022", false);
        assert!(result.is_ok(), "Minify failed: {:?}", result.err());
        let (output, _) = result.unwrap();
        assert!(output.len() < source.len(), "Minified output not shorter");
        assert!(output.contains("greeting"));
        assert!(output.contains("hello"));
    }

    #[test]
    fn test_build_writes_output_and_sourcemap() {
        let tmp = TempDir::new().unwrap();
        let entry_path = tmp.path().join("main.ts");
        let out_dir = tmp.path().join("dist");

        fs::write(&entry_path, "export const x: number = 42;\n").unwrap();

        let config = BundleConfig {
            entry: entry_path.to_string_lossy().to_string(),
            outdir: out_dir.to_string_lossy().to_string(),
            minify: false,
            sourcemap: true,
            target: "es2022".to_string(),
            entries: Vec::new(),
            ..BundleConfig::default()
        };

        let bundler = Bundler::default();
        let result = bundler.build_internal(&config);
        assert!(result.is_ok(), "Build failed: {:?}", result.err());

        let build_result = result.unwrap();
        assert_eq!(build_result.outputs.len(), 2);
        assert!(
            build_result
                .outputs
                .iter()
                .any(|o| o.path == "main.js" && o.is_entry && o.target == "browser")
        );
        assert!(
            build_result
                .outputs
                .iter()
                .any(|o| o.path == "main.js.map" && !o.is_entry && o.target == "browser")
        );

        let output_file = out_dir.join("main.js");
        assert!(output_file.exists(), "Output file not written");
        let content = fs::read_to_string(&output_file).unwrap();
        assert!(content.contains("42"));
        assert!(!content.contains(": number"));
        assert!(content.contains("//# sourceMappingURL=main.js.map"));

        let map_file = out_dir.join("main.js.map");
        assert!(map_file.exists(), "Sourcemap file not written");
    }

    #[test]
    fn test_build_multi_entry_browser_and_service_worker() {
        let tmp = TempDir::new().unwrap();
        let app_entry = tmp.path().join("app.ts");
        let sw_entry = tmp.path().join("sw.ts");
        let out_dir = tmp.path().join("dist");

        fs::write(&app_entry, "export const appVersion: number = 1;\n").unwrap();
        fs::write(
            &sw_entry,
            "self.addEventListener('install', (e: Event) => { console.log(e); });\n",
        )
        .unwrap();

        let config = BundleConfig::new(
            String::new(),
            out_dir.to_string_lossy().to_string(),
            false,
            true,
            "es2022".to_string(),
            vec![
                BundleEntrySpec {
                    entry: app_entry.to_string_lossy().to_string(),
                    target: "browser".to_string(),
                    output_name: Some("assets/app.js".to_string()),
                    hash: true,
                },
                BundleEntrySpec {
                    entry: sw_entry.to_string_lossy().to_string(),
                    target: "service-worker".to_string(),
                    output_name: Some("sw.js".to_string()),
                    hash: true,
                },
            ],
            None,
            None,
            vec![],
            false,
        );

        let bundler = Bundler::default();
        let res = bundler.build_internal(&config).unwrap();
        assert_eq!(res.outputs.len(), 4);

        let app_out = res
            .outputs
            .iter()
            .find(|o| o.is_entry && o.target == "browser")
            .unwrap();
        assert!(app_out.path.starts_with("assets/app."));
        assert!(app_out.path.ends_with(".js"));
        assert_ne!(app_out.path, "assets/app.js");

        let sw_out = res
            .outputs
            .iter()
            .find(|o| o.is_entry && o.target == "service-worker")
            .unwrap();
        assert_eq!(sw_out.path, "sw.js");
        assert!(out_dir.join("sw.js").exists());
        assert!(out_dir.join("sw.js.map").exists());

        let sw_content = fs::read_to_string(out_dir.join("sw.js")).unwrap();
        assert!(!sw_content.contains("HMR"));
        assert!(!sw_content.contains("import.meta.hot"));
        assert!(sw_content.contains("//# sourceMappingURL=sw.js.map"));
    }

    #[test]
    fn test_build_multi_entry_browser_service_worker_and_worker() {
        let tmp = TempDir::new().unwrap();
        let app_entry = tmp.path().join("app.ts");
        let sw_entry = tmp.path().join("sw.ts");
        let worker_entry = tmp.path().join("worker.ts");
        let calc_worker_entry = tmp.path().join("calc.ts");
        let default_worker_entry = tmp.path().join("background.ts");
        let out_dir = tmp.path().join("dist");

        fs::write(&app_entry, "export const appVersion: number = 1;\n").unwrap();
        fs::write(
            &sw_entry,
            "self.addEventListener('install', (e: Event) => { console.log(e); });\n",
        )
        .unwrap();
        fs::write(
            &worker_entry,
            "self.onmessage = (event: MessageEvent): void => { const value: number = event.data; self.postMessage(value); };\n",
        )
        .unwrap();
        fs::write(
            &calc_worker_entry,
            "const factor: number = 2;\nself.onmessage = (event: MessageEvent): void => { self.postMessage(Number(event.data) * factor); };\n",
        )
        .unwrap();
        fs::write(
            &default_worker_entry,
            "const label: string = 'bg';\nself.postMessage(label);\n",
        )
        .unwrap();

        let config = BundleConfig::new(
            String::new(),
            out_dir.to_string_lossy().to_string(),
            false,
            true,
            "es2022".to_string(),
            vec![
                BundleEntrySpec {
                    entry: app_entry.to_string_lossy().to_string(),
                    target: "browser".to_string(),
                    output_name: Some("assets/app.js".to_string()),
                    hash: true,
                },
                BundleEntrySpec {
                    entry: sw_entry.to_string_lossy().to_string(),
                    target: "service-worker".to_string(),
                    output_name: Some("sw.js".to_string()),
                    hash: true,
                },
                BundleEntrySpec {
                    entry: worker_entry.to_string_lossy().to_string(),
                    target: "worker".to_string(),
                    output_name: Some("worker.js".to_string()),
                    hash: false,
                },
                BundleEntrySpec {
                    entry: calc_worker_entry.to_string_lossy().to_string(),
                    target: "worker".to_string(),
                    output_name: Some("workers/calc.js".to_string()),
                    hash: true,
                },
                BundleEntrySpec {
                    entry: default_worker_entry.to_string_lossy().to_string(),
                    target: "worker".to_string(),
                    output_name: None,
                    hash: false,
                },
            ],
            None,
            None,
            vec![],
            false,
        );

        let bundler = Bundler::default();
        let res = bundler.build_internal(&config).unwrap();
        assert_eq!(res.outputs.len(), 10);

        let app_out = res
            .outputs
            .iter()
            .find(|o| o.is_entry && o.target == "browser")
            .unwrap();
        assert!(app_out.path.starts_with("assets/app."));
        assert!(app_out.path.ends_with(".js"));
        assert_ne!(app_out.path, "assets/app.js");

        let sw_out = res
            .outputs
            .iter()
            .find(|o| o.is_entry && o.target == "service-worker")
            .unwrap();
        assert_eq!(sw_out.path, "sw.js");
        assert!(out_dir.join("sw.js").exists());
        assert!(out_dir.join("sw.js.map").exists());

        let worker_entries: Vec<&BundleOutput> = res
            .outputs
            .iter()
            .filter(|o| o.is_entry && o.target == "worker")
            .collect();
        assert_eq!(worker_entries.len(), 3);

        let worker_maps: Vec<&BundleOutput> = res
            .outputs
            .iter()
            .filter(|o| !o.is_entry && o.target == "worker")
            .collect();
        assert_eq!(worker_maps.len(), 3);
        assert!(worker_maps.iter().all(|o| o.path.ends_with(".map")));

        let unhashed_worker = worker_entries
            .iter()
            .find(|o| o.path == "worker.js")
            .expect("expected unhashed worker.js output");
        assert_eq!(unhashed_worker.target, "worker");
        assert!(out_dir.join("worker.js").exists());
        assert!(out_dir.join("worker.js.map").exists());

        let worker_content = fs::read_to_string(out_dir.join("worker.js")).unwrap();
        assert!(!worker_content.contains("HMR"));
        assert!(!worker_content.contains("import.meta.hot"));
        assert!(!worker_content.contains(": MessageEvent"));
        assert!(!worker_content.contains(": number"));
        assert!(!worker_content.contains(": void"));
        assert!(worker_content.contains("self.postMessage"));
        assert!(worker_content.contains("//# sourceMappingURL=worker.js.map"));

        let default_worker = worker_entries
            .iter()
            .find(|o| o.path == "background.js")
            .expect("expected default-stemmed background.js worker output");
        assert_eq!(default_worker.target, "worker");
        assert!(out_dir.join("background.js").exists());
        assert!(out_dir.join("background.js.map").exists());

        let hashed_worker = worker_entries
            .iter()
            .find(|o| o.path.starts_with("workers/calc."))
            .expect("expected hashed nested workers/calc.<hash>.js output");
        assert_eq!(hashed_worker.target, "worker");
        assert!(hashed_worker.path.ends_with(".js"));
        assert_ne!(hashed_worker.path, "workers/calc.js");
        let hash_segment = hashed_worker
            .path
            .strip_prefix("workers/calc.")
            .and_then(|s| s.strip_suffix(".js"))
            .expect("hashed worker path should match workers/calc.<8-hex>.js");
        assert_eq!(hash_segment.len(), 8);
        assert!(hash_segment.chars().all(|c| c.is_ascii_hexdigit()));

        let hashed_worker_path = out_dir.join(&hashed_worker.path);
        let hashed_map_path = out_dir.join(format!("{}.map", hashed_worker.path));
        assert!(hashed_worker_path.exists());
        assert!(hashed_map_path.exists());
        assert!(
            worker_maps
                .iter()
                .any(|o| o.path == format!("{}.map", hashed_worker.path))
        );

        let hashed_worker_content = fs::read_to_string(&hashed_worker_path).unwrap();
        assert!(!hashed_worker_content.contains("HMR"));
        assert!(!hashed_worker_content.contains("import.meta.hot"));
        assert!(!hashed_worker_content.contains(": number"));
        assert!(!hashed_worker_content.contains(": MessageEvent"));
        assert!(hashed_worker_content.contains("self.postMessage"));
        let expected_map_name = Path::new(&hashed_worker.path)
            .file_name()
            .unwrap()
            .to_string_lossy();
        assert!(
            hashed_worker_content
                .contains(&format!("//# sourceMappingURL={expected_map_name}.map"))
        );
    }

    #[test]
    fn test_build_rejects_invalid_target_and_duplicate_outputs() {
        let tmp = TempDir::new().unwrap();
        let a = tmp.path().join("a.ts");
        let b = tmp.path().join("b.ts");
        let out_dir = tmp.path().join("dist");
        fs::write(&a, "export const a = 1;\n").unwrap();
        fs::write(&b, "export const b = 2;\n").unwrap();

        let bad_target = BundleConfig::new(
            String::new(),
            out_dir.to_string_lossy().to_string(),
            false,
            false,
            "es2022".to_string(),
            vec![BundleEntrySpec {
                entry: a.to_string_lossy().to_string(),
                target: "web-worker".to_string(),
                output_name: None,
                hash: false,
            }],
            None,
            None,
            vec![],
            false,
        );
        let bundler = Bundler::default();
        assert!(matches!(
            bundler.build_internal(&bad_target),
            Err(BundlerError::Transform(_))
        ));

        let empty_target = BundleConfig::new(
            String::new(),
            out_dir.to_string_lossy().to_string(),
            false,
            false,
            "es2022".to_string(),
            vec![BundleEntrySpec {
                entry: a.to_string_lossy().to_string(),
                target: String::new(),
                output_name: None,
                hash: false,
            }],
            None,
            None,
            vec![],
            false,
        );
        assert!(matches!(
            bundler.build_internal(&empty_target),
            Err(BundlerError::Transform(_))
        ));

        let dup_config = BundleConfig::new(
            String::new(),
            out_dir.to_string_lossy().to_string(),
            false,
            false,
            "es2022".to_string(),
            vec![
                BundleEntrySpec {
                    entry: a.to_string_lossy().to_string(),
                    target: "browser".to_string(),
                    output_name: Some("same.js".to_string()),
                    hash: false,
                },
                BundleEntrySpec {
                    entry: b.to_string_lossy().to_string(),
                    target: "service-worker".to_string(),
                    output_name: Some("same.js".to_string()),
                    hash: false,
                },
            ],
            None,
            None,
            vec![],
            false,
        );
        let err = bundler.build_internal(&dup_config).unwrap_err();
        assert!(matches!(err, BundlerError::Transform(_)));
        assert!(!out_dir.join("same.js").exists());

        let dup_worker_config = BundleConfig::new(
            String::new(),
            out_dir.to_string_lossy().to_string(),
            false,
            false,
            "es2022".to_string(),
            vec![
                BundleEntrySpec {
                    entry: a.to_string_lossy().to_string(),
                    target: "service-worker".to_string(),
                    output_name: Some("dup-worker.js".to_string()),
                    hash: false,
                },
                BundleEntrySpec {
                    entry: b.to_string_lossy().to_string(),
                    target: "worker".to_string(),
                    output_name: Some("dup-worker.js".to_string()),
                    hash: false,
                },
            ],
            None,
            None,
            vec![],
            false,
        );
        let err = bundler.build_internal(&dup_worker_config).unwrap_err();
        assert!(matches!(err, BundlerError::Transform(_)));
        assert!(!out_dir.join("dup-worker.js").exists());

        let traversal_config = BundleConfig::new(
            String::new(),
            out_dir.to_string_lossy().to_string(),
            false,
            false,
            "es2022".to_string(),
            vec![BundleEntrySpec {
                entry: a.to_string_lossy().to_string(),
                target: "service-worker".to_string(),
                output_name: Some("../escape.js".to_string()),
                hash: false,
            }],
            None,
            None,
            vec![],
            false,
        );
        assert!(matches!(
            bundler.build_internal(&traversal_config),
            Err(BundlerError::Transform(_))
        ));
    }

    #[test]
    fn test_build_bundles_multifile_graph_aliases_and_node_modules() {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path();
        let out_dir = root.join("dist");

        fs::create_dir_all(root.join("src/utils")).unwrap();
        fs::create_dir_all(root.join("node_modules/pkg-esm")).unwrap();

        fs::write(
            root.join("tsconfig.json"),
            "{\"compilerOptions\":{\"baseUrl\":\".\",\"paths\":{\"@utils/*\":[\"src/utils/*\"]}}}\n",
        )
        .unwrap();
        fs::write(
            root.join("src/helper.ts"),
            "export const fromHelper: string = 'rel-helper';\n",
        )
        .unwrap();
        fs::write(
            root.join("src/utils/format.ts"),
            "export function formatLabel(v: string): string { return `[${v}]`; }\n",
        )
        .unwrap();
        fs::write(
            root.join("node_modules/pkg-esm/package.json"),
            "{\"name\":\"pkg-esm\",\"type\":\"module\",\"exports\":{\".\":\"./index.js\"}}\n",
        )
        .unwrap();
        fs::write(
            root.join("node_modules/pkg-esm/index.js"),
            "export const pkgName = 'pkg-esm-ok';\n",
        )
        .unwrap();
        fs::write(
            root.join("src/entry.ts"),
            "import { fromHelper } from './helper';\n\
             import { formatLabel } from '@utils/format';\n\
             import { pkgName } from 'pkg-esm';\n\
             export const combined = formatLabel(`${fromHelper}:${pkgName}`);\n",
        )
        .unwrap();

        let config = BundleConfig::new(
            String::new(),
            out_dir.to_string_lossy().to_string(),
            false,
            true,
            "es2022".to_string(),
            vec![BundleEntrySpec {
                entry: root.join("src/entry.ts").to_string_lossy().to_string(),
                target: "browser".to_string(),
                output_name: Some("assets/app.js".to_string()),
                hash: true,
            }],
            Some(root.to_string_lossy().to_string()),
            None,
            vec![],
            true,
        );

        let bundler = Bundler::default();
        let res = bundler.build_internal(&config).unwrap();

        let js_out = res
            .outputs
            .iter()
            .find(|o| o.is_entry && o.target == "browser")
            .expect("entry output");
        assert!(js_out.path.starts_with("assets/app."));
        assert!(js_out.path.ends_with(".js"));
        assert_ne!(js_out.path, "assets/app.js");

        let js_content = fs::read_to_string(out_dir.join(&js_out.path)).unwrap();
        assert!(!js_content.contains("import {"));
        assert!(!js_content.contains("from './helper'"));
        assert!(!js_content.contains("from '@utils/format'"));
        assert!(!js_content.contains("from 'pkg-esm'"));
        assert!(js_content.contains("pkg-esm-ok"));
        assert!(js_content.contains("rel-helper"));

        let map_path = out_dir.join(format!("{}.map", js_out.path));
        let map_val: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&map_path).unwrap()).unwrap();
        let sources: Vec<&str> = map_val["sources"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|v| v.as_str())
            .collect();
        assert!(sources.contains(&"src/helper.ts"));
        assert!(sources.contains(&"src/utils/format.ts"));
        assert!(sources.contains(&"node_modules/pkg-esm/index.js"));
        assert!(sources.contains(&"src/entry.ts"));

        let manifest_path = out_dir.join("manifest.json");
        assert!(manifest_path.exists());
        let manifest_val: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&manifest_path).unwrap()).unwrap();
        let entry_manifest = &manifest_val["src/entry.ts"];
        assert_eq!(entry_manifest["file"], js_out.path);
        assert_eq!(entry_manifest["src"], "src/entry.ts");
        assert_eq!(entry_manifest["isEntry"], true);
        assert!(entry_manifest.get("target").is_none());
        let integrity = entry_manifest["integrity"].as_str().unwrap();
        assert!(integrity.starts_with("sha256-"));
    }

    #[test]
    fn test_build_missing_module_fails_loudly() {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path();
        let out_dir = root.join("dist");
        fs::create_dir_all(root.join("src")).unwrap();
        fs::write(
            root.join("src/entry.ts"),
            "import { missing } from './does-not-exist';\nexport const x = missing;\n",
        )
        .unwrap();

        let config = BundleConfig::new(
            root.join("src/entry.ts").to_string_lossy().to_string(),
            out_dir.to_string_lossy().to_string(),
            false,
            true,
            "es2022".to_string(),
            vec![],
            Some(root.to_string_lossy().to_string()),
            None,
            vec![],
            true,
        );

        let bundler = Bundler::default();
        let err = bundler.build_internal(&config).unwrap_err();
        match err {
            BundlerError::Transform(msg) => {
                assert!(
                    msg.contains("./does-not-exist"),
                    "unexpected message: {msg}"
                );
            }
            other => panic!("expected Transform error, got {other:?}"),
        }
        assert!(!out_dir.exists());
    }

    #[test]
    fn test_build_rejects_duplicate_manifest_json_output_name() {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path();
        let out_dir = root.join("dist");
        fs::create_dir_all(root.join("src")).unwrap();
        fs::write(root.join("src/entry.ts"), "export const x = 1;\n").unwrap();

        let config = BundleConfig::new(
            String::new(),
            out_dir.to_string_lossy().to_string(),
            false,
            false,
            "es2022".to_string(),
            vec![BundleEntrySpec {
                entry: root.join("src/entry.ts").to_string_lossy().to_string(),
                target: "browser".to_string(),
                output_name: Some("manifest.json".to_string()),
                hash: false,
            }],
            Some(root.to_string_lossy().to_string()),
            None,
            vec![],
            true,
        );

        let bundler = Bundler::default();
        let err = bundler.build_internal(&config).unwrap_err();
        assert!(matches!(err, BundlerError::Transform(_)));
        assert!(!out_dir.join("manifest.json").exists());
    }

    #[test]
    fn test_invalid_target_returns_error() {
        let ts_source = "const greeting: string = 'hello';\n";
        let result = transform_internal("test.ts", ts_source, false, "invalid_target_12345", false);
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), BundlerError::Transform(_)));
    }

    #[test]
    fn test_build_manifest_guards_colliding_entry_keys_without_project_root() {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path();
        let out_dir = root.join("dist");
        fs::create_dir_all(root.join("frontend")).unwrap();
        fs::create_dir_all(root.join("workers")).unwrap();
        fs::write(root.join("frontend/index.ts"), "export const fe = 1;\n").unwrap();
        fs::write(root.join("workers/index.ts"), "export const wk = 2;\n").unwrap();

        let config = BundleConfig::new(
            String::new(),
            out_dir.to_string_lossy().to_string(),
            false,
            false,
            "es2022".to_string(),
            vec![
                BundleEntrySpec {
                    entry: root.join("frontend/index.ts").to_string_lossy().to_string(),
                    target: "browser".to_string(),
                    output_name: Some("frontend.js".to_string()),
                    hash: false,
                },
                BundleEntrySpec {
                    entry: root.join("workers/index.ts").to_string_lossy().to_string(),
                    target: "worker".to_string(),
                    output_name: Some("worker.js".to_string()),
                    hash: false,
                },
            ],
            None,
            None,
            vec![],
            true,
        );

        let bundler = Bundler::default();
        bundler.build_internal(&config).unwrap();

        let manifest_val: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(out_dir.join("manifest.json")).unwrap())
                .unwrap();
        let obj = manifest_val.as_object().unwrap();
        assert_eq!(
            obj.len(),
            2,
            "expected 2 distinct manifest entries: {obj:?}"
        );
        let files: Vec<&str> = obj.values().filter_map(|v| v["file"].as_str()).collect();
        assert!(files.contains(&"frontend.js"));
        assert!(files.contains(&"worker.js"));

        let dup_same_entry = BundleConfig::new(
            String::new(),
            out_dir.to_string_lossy().to_string(),
            false,
            false,
            "es2022".to_string(),
            vec![
                BundleEntrySpec {
                    entry: root.join("frontend/index.ts").to_string_lossy().to_string(),
                    target: "browser".to_string(),
                    output_name: Some("a.js".to_string()),
                    hash: false,
                },
                BundleEntrySpec {
                    entry: root.join("frontend/index.ts").to_string_lossy().to_string(),
                    target: "worker".to_string(),
                    output_name: Some("b.js".to_string()),
                    hash: false,
                },
            ],
            None,
            None,
            vec![],
            true,
        );
        let err = bundler.build_internal(&dup_same_entry).unwrap_err();
        assert!(matches!(err, BundlerError::Transform(_)));
    }

    #[test]
    fn test_build_bundles_and_fingerprints_wasm_asset_across_entries() {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path();
        let out_dir = root.join("dist");
        fs::create_dir_all(root.join("src")).unwrap();
        let wasm_bytes = [0x00, b'a', b's', b'm', 0x01, 0x00, 0x00, 0x00, 0xde, 0xad];
        fs::write(root.join("src/mod.wasm"), wasm_bytes).unwrap();
        fs::write(
            root.join("src/app.ts"),
            "import wasmUrl from './mod.wasm';\nexport { wasmUrl };\n",
        )
        .unwrap();
        fs::write(
            root.join("src/worker.ts"),
            "import wasmUrl from './mod.wasm';\nexport { wasmUrl };\n",
        )
        .unwrap();

        let config = BundleConfig::new(
            String::new(),
            out_dir.to_string_lossy().to_string(),
            false,
            false,
            "es2022".to_string(),
            vec![
                BundleEntrySpec {
                    entry: root.join("src/app.ts").to_string_lossy().to_string(),
                    target: "browser".to_string(),
                    output_name: Some("app.js".to_string()),
                    hash: false,
                },
                BundleEntrySpec {
                    entry: root.join("src/worker.ts").to_string_lossy().to_string(),
                    target: "worker".to_string(),
                    output_name: Some("worker.js".to_string()),
                    hash: false,
                },
            ],
            Some(root.to_string_lossy().to_string()),
            None,
            vec![],
            true,
        );

        let bundler = Bundler::default();
        let res = bundler.build_internal(&config).unwrap();
        let wasm_outputs: Vec<&BundleOutput> = res
            .outputs
            .iter()
            .filter(|o| o.path.ends_with(".wasm"))
            .collect();
        assert_eq!(wasm_outputs.len(), 1);
        let wasm_rel = &wasm_outputs[0].path;
        assert!(wasm_rel.starts_with("assets/mod."));
        assert_eq!(fs::read(out_dir.join(wasm_rel)).unwrap(), wasm_bytes);

        let app_js = fs::read_to_string(out_dir.join("app.js")).unwrap();
        assert!(app_js.contains(&format!("./{wasm_rel}")));
        let manifest: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(out_dir.join("manifest.json")).unwrap())
                .unwrap();
        assert_eq!(
            manifest["src/app.ts"]["assets"].as_array().unwrap(),
            &vec![serde_json::Value::String(wasm_rel.clone())]
        );
        assert_eq!(
            manifest["src/worker.ts"]["assets"].as_array().unwrap(),
            &vec![serde_json::Value::String(wasm_rel.clone())]
        );
    }
}
