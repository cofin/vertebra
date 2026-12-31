//! ESM/CJS/JSON module-graph linker and combined source map generator.

mod helpers;
mod live_bindings;
mod rewrite;

#[cfg(test)]
mod tests;

use crate::bundler::{parse_source, transform_program};
use crate::errors::{BundlerError, Result};
use crate::resolver::{ModuleFormat, ModuleGraph, ModuleNode};
use helpers::{escape_js_line_separators, is_valid_js_identifier};
use oxc_allocator::Allocator;
use oxc_codegen::{Codegen, CodegenOptions};
use oxc_sourcemap::{ConcatSourceMapBuilder, SourceMap, Token};
use oxc_span::SourceType;
use oxc_transformer::TransformOptions;
use rewrite::rewrite_program;
use rustc_hash::{FxHashMap, FxHashSet};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::borrow::Cow;
use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::path::{Component, Path, PathBuf};

fn append_chunk(code: &mut String, line_offset: &mut u32, chunk: &str) {
    code.push_str(chunk);
    *line_offset += chunk.bytes().filter(|&b| b == b'\n').count() as u32;
}

pub(crate) struct LinkedAsset {
    pub rel_path: String,
    pub contents: Vec<u8>,
}

pub(crate) struct LinkedBundle {
    pub code: String,
    pub sourcemap: Option<String>,
    pub assets: Vec<LinkedAsset>,
    #[cfg(test)]
    pub bundled_paths: Vec<PathBuf>,
}

#[derive(Debug, Clone)]
pub(super) struct ModuleExportSummary {
    pub(super) named: Vec<String>,
    pub(super) has_default: bool,
    pub(super) export_all_internal: Vec<usize>,
    pub(super) export_all_external: Vec<String>,
}

#[cfg(test)]
pub(crate) fn link_module_graph<'a>(
    allocator: &'a Allocator,
    graph: &mut ModuleGraph<'a>,
    minify: bool,
    target: &str,
    sourcemap: bool,
    canonical_root: &Path,
) -> Result<LinkedBundle> {
    link_module_graph_with_asset_prefix(
        allocator,
        graph,
        minify,
        target,
        sourcemap,
        canonical_root,
        "./",
    )
}

pub(crate) fn link_module_graph_with_asset_prefix<'a>(
    allocator: &'a Allocator,
    graph: &mut ModuleGraph<'a>,
    minify: bool,
    target: &str,
    sourcemap: bool,
    canonical_root: &Path,
    asset_url_prefix: &str,
) -> Result<LinkedBundle> {
    let transform_options =
        TransformOptions::from_target(target).map_err(BundlerError::Transform)?;

    let mut external_map: FxHashMap<String, usize> = FxHashMap::default();
    let mut external_list: Vec<String> = Vec::new();
    for module in &graph.modules {
        for edge in &module.imports {
            if edge.target.is_none() && !external_map.contains_key(&edge.specifier) {
                let idx = external_list.len();
                external_map.insert(edge.specifier.clone(), idx);
                external_list.push(edge.specifier.clone());
            }
        }
    }

    let mut code = String::new();
    let mut line_offset: u32 = 0;
    for (idx, specifier) in external_list.iter().enumerate() {
        let escaped =
            escape_js_line_separators(serde_json::to_string(specifier).map_err(|e| {
                BundlerError::Transform(format!("Invalid external specifier: {e}"))
            })?);
        let _ = writeln!(code, "import * as __vtb_ext_{idx} from {escaped};");
        line_offset += 1;
    }

    append_chunk(
        &mut code,
        &mut line_offset,
        "var __vtb_modules = {};\n\
         var __vtb_cache = {};\n\
         var __vtb_def_prop = Object.defineProperty;\n\
         function __vtb_require(id) {\n\
         \x20\x20if (__vtb_cache[id]) return __vtb_cache[id].exports;\n\
         \x20\x20var module = { exports: {} };\n\
         \x20\x20__vtb_cache[id] = module;\n\
         \x20\x20__vtb_modules[id](module, module.exports, __vtb_require);\n\
         \x20\x20return module.exports;\n\
         }\n\
         function __vtb_default(mod) {\n\
         \x20\x20return mod && mod.__esModule ? mod.default : mod;\n\
         }\n\
         function __vtb_export_star(from, to) {\n\
         \x20\x20if (!from || (typeof from !== \"object\" && typeof from !== \"function\")) return;\n\
         \x20\x20var keys = Object.keys(from);\n\
         \x20\x20for (var i = 0; i < keys.length; i++) {\n\
         \x20\x20\x20\x20var k = keys[i];\n\
         \x20\x20\x20\x20if (k !== \"default\" && !Object.prototype.hasOwnProperty.call(to, k)) {\n\
         \x20\x20\x20\x20\x20\x20Object.defineProperty(to, k, {\n\
         \x20\x20\x20\x20\x20\x20\x20\x20enumerable: true,\n\
         \x20\x20\x20\x20\x20\x20\x20\x20configurable: true,\n\
         \x20\x20\x20\x20\x20\x20\x20\x20get: (function(key) { return function() { return from[key]; }; })(k)\n\
         \x20\x20\x20\x20\x20\x20});\n\
         \x20\x20\x20\x20}\n\
         \x20\x20}\n\
         }\n",
    );

    let mut owned_maps: Vec<(SourceMap<'static>, u32)> = Vec::new();
    let mut assets: Vec<LinkedAsset> = Vec::new();
    let mut export_summaries: FxHashMap<usize, ModuleExportSummary> = FxHashMap::default();
    #[cfg(test)]
    let mut bundled_paths = Vec::with_capacity(graph.modules.len());

    for module in &mut graph.modules {
        #[cfg(test)]
        bundled_paths.push(module.path.clone());
        let rel_posix = relative_posix_path(canonical_root, &module.path);
        let lowered = lower_module(
            allocator,
            module,
            &external_map,
            &transform_options,
            minify,
            sourcemap,
            &rel_posix,
            asset_url_prefix,
        )?;
        export_summaries.insert(module.id, lowered.exports);
        if let Some(asset) = lowered.asset {
            assets.push(asset);
        }

        match module.format {
            ModuleFormat::Esm => {
                let _ = write!(
                    code,
                    "__vtb_modules[{}] = function(__vtb_module, __vtb_exports, __vtb_require) {{\n\"use strict\";\n",
                    module.id
                );
                line_offset += 2;
            }
            ModuleFormat::Cjs | ModuleFormat::Json | ModuleFormat::Asset => {
                let _ = writeln!(
                    code,
                    "__vtb_modules[{}] = function(module, exports, require) {{",
                    module.id
                );
                line_offset += 1;
            }
        }

        if let Some(map) = lowered.sourcemap {
            owned_maps.push((map, line_offset));
        }

        append_chunk(&mut code, &mut line_offset, &lowered.code);
        if !lowered.code.is_empty() && !lowered.code.ends_with('\n') {
            code.push('\n');
            line_offset += 1;
        }
        append_chunk(&mut code, &mut line_offset, "};\n");
    }

    let entry_summary = export_summaries.get(&graph.entry_id);
    let mut entry_named = BTreeSet::new();
    let mut entry_external_stars = BTreeSet::new();
    let mut visited_stars = FxHashSet::default();
    collect_transitive_named_exports(
        graph.entry_id,
        &export_summaries,
        &mut visited_stars,
        &mut entry_named,
        &mut entry_external_stars,
    );
    let entry_has_default = entry_summary.is_some_and(|s| s.has_default);

    let has_entry_exports =
        !entry_named.is_empty() || entry_has_default || !entry_external_stars.is_empty();

    if has_entry_exports {
        let _ = writeln!(code, "var __vtb_entry = __vtb_require({});", graph.entry_id);
        for (synthetic_idx, name) in entry_named.iter().enumerate() {
            if is_valid_js_identifier(name) {
                let _ = write!(
                    code,
                    "const __vtb_exp_{synthetic_idx} = __vtb_entry.{name};\nexport {{ __vtb_exp_{synthetic_idx} as {name} }};\n"
                );
            } else {
                let key_json =
                    escape_js_line_separators(serde_json::to_string(name).map_err(|e| {
                        BundlerError::Transform(format!("Invalid export name '{name}': {e}"))
                    })?);
                let _ = write!(
                    code,
                    "const __vtb_exp_{synthetic_idx} = __vtb_entry[{key_json}];\nexport {{ __vtb_exp_{synthetic_idx} as {key_json} }};\n"
                );
            }
        }
        if entry_has_default {
            code.push_str("export default __vtb_entry.default;\n");
        }
        for ext_spec in &entry_external_stars {
            let escaped =
                escape_js_line_separators(serde_json::to_string(ext_spec).map_err(|e| {
                    BundlerError::Transform(format!("Invalid external export specifier: {e}"))
                })?);
            let _ = writeln!(code, "export * from {escaped};");
        }
    } else {
        let _ = writeln!(code, "__vtb_require({});", graph.entry_id);
    }

    let sourcemap_json = if sourcemap {
        let combined = ConcatSourceMapBuilder::from_owned_sourcemaps(owned_maps).into_sourcemap();
        Some(combined.to_json_string())
    } else {
        None
    };

    Ok(LinkedBundle {
        code,
        sourcemap: sourcemap_json,
        assets,
        #[cfg(test)]
        bundled_paths,
    })
}

struct LoweredModule {
    code: String,
    sourcemap: Option<SourceMap<'static>>,
    asset: Option<LinkedAsset>,
    exports: ModuleExportSummary,
}

#[allow(
    clippy::too_many_arguments,
    reason = "module lowering receives flat graph context and asset prefix without intermediate struct allocation"
)]
fn lower_module<'a>(
    allocator: &'a Allocator,
    module: &mut ModuleNode<'a>,
    external_map: &FxHashMap<String, usize>,
    transform_options: &TransformOptions,
    minify: bool,
    sourcemap: bool,
    rel_posix: &str,
    asset_url_prefix: &str,
) -> Result<LoweredModule> {
    if module.format == ModuleFormat::Asset {
        let bytes = module.asset_bytes.take().ok_or_else(|| {
            BundlerError::Transform(format!(
                "Missing binary bytes for asset module '{}'",
                module.path.display()
            ))
        })?;
        let digest = Sha256::digest(&bytes);
        let short_hash = &hex::encode(digest)[..8];
        let stem = module
            .path
            .file_stem()
            .map(|s| s.to_string_lossy().into_owned())
            .unwrap_or_else(|| "asset".to_string());
        let ext = module
            .path
            .extension()
            .map(|s| s.to_string_lossy().to_ascii_lowercase())
            .unwrap_or_else(|| "bin".to_string());
        let asset_rel = format!("assets/{stem}.{short_hash}.{ext}");
        let url_json = escape_js_line_separators(
            serde_json::to_string(&format!("{asset_url_prefix}{asset_rel}")).map_err(|e| {
                BundlerError::Transform(format!("Failed to serialize asset URL: {e}"))
            })?,
        );
        return Ok(LoweredModule {
            code: format!("module.exports = {url_json};"),
            sourcemap: None,
            asset: Some(LinkedAsset {
                rel_path: asset_rel,
                contents: bytes,
            }),
            exports: ModuleExportSummary {
                named: Vec::new(),
                has_default: false,
                export_all_internal: Vec::new(),
                export_all_external: Vec::new(),
            },
        });
    }

    if module.format == ModuleFormat::Json {
        let parsed: Value =
            serde_json::from_str(module.source).map_err(|e| BundlerError::Parse {
                path: module.path.to_string_lossy().into_owned(),
                message: format!("Invalid JSON module: {e}"),
            })?;
        let serialized =
            escape_js_line_separators(serde_json::to_string(&parsed).map_err(|e| {
                BundlerError::Transform(format!("Failed to serialize JSON module: {e}"))
            })?);
        let code = format!("module.exports = {serialized};");
        let map = if sourcemap {
            Some(SourceMap::new(
                None,
                vec![],
                None,
                vec![Some(Cow::Owned(rel_posix.to_string()))],
                vec![Some(Cow::Owned(module.source.to_string()))],
                vec![Token::new(0, 0, 0, 0, Some(0), None)].into_boxed_slice(),
                None,
            ))
        } else {
            None
        };
        return Ok(LoweredModule {
            code,
            sourcemap: map,
            asset: None,
            exports: ModuleExportSummary {
                named: Vec::new(),
                has_default: false,
                export_all_internal: Vec::new(),
                export_all_external: Vec::new(),
            },
        });
    }

    let edge_map: FxHashMap<&str, Option<usize>> = module
        .imports
        .iter()
        .map(|edge| (edge.specifier.as_str(), edge.target))
        .collect();

    let mut program = match module.program.take() {
        Some(program) => program,
        None => {
            let source_type =
                SourceType::from_path(&module.path).unwrap_or_else(|_| SourceType::mjs());
            parse_source(allocator, &module.path, module.source, source_type)?
        }
    };

    transform_program(allocator, &module.path, &mut program, transform_options)?;

    let exports = rewrite_program(
        allocator,
        &mut program,
        &module.path,
        module.format,
        &edge_map,
        external_map,
    )?;

    let source_map_path = if sourcemap {
        Some(PathBuf::from(rel_posix))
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

    Ok(LoweredModule {
        code: codegen.code,
        sourcemap: codegen.map.map(SourceMap::into_owned),
        asset: None,
        exports,
    })
}

fn collect_transitive_named_exports(
    module_id: usize,
    summaries: &FxHashMap<usize, ModuleExportSummary>,
    visited: &mut FxHashSet<usize>,
    out: &mut BTreeSet<String>,
    out_external_stars: &mut BTreeSet<String>,
) {
    if !visited.insert(module_id) {
        return;
    }
    let Some(summary) = summaries.get(&module_id) else {
        return;
    };
    for name in &summary.named {
        out.insert(name.clone());
    }
    for ext_spec in &summary.export_all_external {
        out_external_stars.insert(ext_spec.clone());
    }
    for &dep_id in &summary.export_all_internal {
        collect_transitive_named_exports(dep_id, summaries, visited, out, out_external_stars);
    }
}

pub(crate) fn relative_posix_path(root: &Path, target: &Path) -> String {
    if let Ok(stripped) = target.strip_prefix(root) {
        return path_to_posix(stripped);
    }
    let canonical_target = target
        .canonicalize()
        .unwrap_or_else(|_| target.to_path_buf());
    if let Ok(stripped) = canonical_target.strip_prefix(root) {
        return path_to_posix(stripped);
    }

    let root_comps: Vec<Component<'_>> = root.components().collect();
    let target_comps: Vec<Component<'_>> = canonical_target.components().collect();
    let mut common = 0usize;
    while common < root_comps.len()
        && common < target_comps.len()
        && root_comps[common] == target_comps[common]
    {
        common += 1;
    }

    if common > 0 {
        let mut parts: Vec<String> = Vec::new();
        for comp in &root_comps[common..] {
            if matches!(comp, Component::Normal(_)) {
                parts.push("..".to_string());
            }
        }
        for comp in &target_comps[common..] {
            if let Component::Normal(seg) = comp {
                parts.push(seg.to_string_lossy().into_owned());
            }
        }
        if !parts.is_empty() {
            return parts.join("/");
        }
    }

    canonical_target
        .file_name()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_else(|| path_to_posix(&canonical_target))
}

fn path_to_posix(path: &Path) -> String {
    let parts: Vec<String> = path
        .components()
        .filter_map(|comp| match comp {
            Component::Normal(seg) => Some(seg.to_string_lossy().into_owned()),
            _ => None,
        })
        .collect();
    parts.join("/")
}
