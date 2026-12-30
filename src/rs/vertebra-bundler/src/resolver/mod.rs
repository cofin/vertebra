//! Module resolution and dependency graph construction for vertebra-bundler.

mod exports;
mod package;
mod scanner;
mod tsconfig;

#[cfg(test)]
mod tests;

use crate::config::parse_relative_posix_components;
use crate::errors::{BundlerError, Result};
use oxc_allocator::Allocator;
use oxc_ast::ast::Program;
use package::{CachedPackageJson, resolve_package_entry, split_bare_specifier};
use rustc_hash::{FxHashMap, FxHashSet};
use scanner::inspect_module;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use tsconfig::{CachedTsConfig, load_cached_tsconfig, resolve_from_parsed_tsconfig};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ModuleFormat {
    Esm,
    Cjs,
    Json,
    Asset,
}

pub(crate) fn is_wasm_asset_path(path: &Path) -> bool {
    path.extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| ext.eq_ignore_ascii_case("wasm"))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolvedEdge {
    pub specifier: String,
    pub target: Option<usize>,
}

#[derive(Debug)]
pub(crate) struct ModuleNode<'a> {
    pub id: usize,
    pub path: PathBuf,
    pub source: &'a str,
    pub asset_bytes: Option<Vec<u8>>,
    pub format: ModuleFormat,
    pub imports: Vec<ResolvedEdge>,
    pub program: Option<Program<'a>>,
}

#[derive(Debug)]
pub(crate) struct ModuleGraph<'a> {
    pub entry_id: usize,
    pub modules: Vec<ModuleNode<'a>>,
}

#[derive(Default)]
struct ResolverCaches {
    tsconfig: FxHashMap<PathBuf, CachedTsConfig>,
    package: FxHashMap<PathBuf, CachedPackageJson>,
}

pub(crate) struct ModuleResolver {
    project_root: Option<PathBuf>,
    aliases: Vec<(String, String)>,
    external: Vec<String>,
    caches: RefCell<ResolverCaches>,
}

impl ModuleResolver {
    pub(crate) fn new(
        project_root: Option<&Path>,
        aliases: &BTreeMap<String, String>,
        external: &[String],
    ) -> Self {
        let canonical_root =
            project_root.map(|root| root.canonicalize().unwrap_or_else(|_| root.to_path_buf()));
        let mut sorted_aliases: Vec<(String, String)> = aliases
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        sorted_aliases.sort_by(|a, b| b.0.len().cmp(&a.0.len()).then_with(|| a.0.cmp(&b.0)));

        Self {
            project_root: canonical_root,
            aliases: sorted_aliases,
            external: external.to_vec(),
            caches: RefCell::new(ResolverCaches::default()),
        }
    }

    pub(crate) fn canonical_root(&self) -> Option<&Path> {
        self.project_root.as_deref()
    }

    pub(crate) fn resolve_specifier(
        &self,
        importer: &Path,
        specifier: &str,
    ) -> Result<Option<PathBuf>> {
        self.resolve_specifier_with_canonical(importer, false, specifier)
    }

    fn resolve_specifier_with_canonical(
        &self,
        importer: &Path,
        importer_is_canonical: bool,
        specifier: &str,
    ) -> Result<Option<PathBuf>> {
        if is_external_specifier(specifier, &self.external) {
            return Ok(None);
        }

        let importer_dir = importer_directory(importer, importer_is_canonical);

        if let Some(found) = self.resolve_via_aliases(&importer_dir, specifier) {
            return Ok(Some(found));
        }

        if let Some(found) = self.resolve_via_tsconfig(&importer_dir, specifier) {
            return Ok(Some(found));
        }

        if is_relative_specifier(specifier) {
            if let Some(found) = probe_module_path(&importer_dir.join(specifier)) {
                return Ok(Some(found));
            }
            return Err(missing_module_error(specifier, importer));
        }

        let as_path = Path::new(specifier);
        if as_path.is_absolute() {
            let boundary = self.project_root.as_deref().unwrap_or(&importer_dir);
            if let Some(found) = probe_module_path(as_path)
                && probe_canonical_within_root(&found, boundary)
            {
                return Ok(Some(found));
            }
            return Err(missing_module_error(specifier, importer));
        }

        if let Some((pkg_name, subpath)) = split_bare_specifier(specifier)
            && let Some(found) =
                self.resolve_in_node_modules(&importer_dir, &pkg_name, subpath.as_deref())
        {
            return Ok(Some(found));
        }

        Err(missing_module_error(specifier, importer))
    }

    pub(crate) fn build_graph<'a>(
        &self,
        allocator: &'a Allocator,
        entry: &Path,
    ) -> Result<ModuleGraph<'a>> {
        let canonical_entry = if entry.is_file() {
            entry.canonicalize().map_err(BundlerError::Io)?
        } else if let Some(found) = probe_module_path(entry) {
            found
        } else {
            return Err(BundlerError::Io(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!("Entry point not found: {}", entry.display()),
            )));
        };

        let mut builder = GraphBuilder::new(self, allocator);
        let entry_temp_id = builder.visit(&canonical_entry)?;
        Ok(builder.finish(entry_temp_id))
    }

    fn probe_alias_target(&self, alias_val: &str, candidate: &Path) -> Option<PathBuf> {
        let found = probe_module_path(candidate)?;
        let alias_path = Path::new(alias_val);
        if alias_path.is_absolute() {
            let static_prefix = alias_val.split('*').next().unwrap_or(alias_val);
            let prefix_path = Path::new(static_prefix);
            let boundary = if prefix_path.exists() {
                prefix_path.canonicalize().ok()?
            } else {
                let parent = prefix_path.parent()?;
                parent.canonicalize().ok()?
            };
            if !probe_canonical_within_root(&found, &boundary) {
                return None;
            }
            return Some(found);
        }
        if let Some(root) = self.project_root.as_deref()
            && !probe_canonical_within_root(&found, root)
        {
            return None;
        }
        Some(found)
    }

    fn resolve_via_aliases(&self, importer_dir: &Path, specifier: &str) -> Option<PathBuf> {
        let anchor = self.project_root.as_deref().unwrap_or(importer_dir);
        for (alias_key, alias_val) in &self.aliases {
            if let Some(prefix) = alias_key.strip_suffix("/*") {
                if let Some(rest) = strip_package_subpath(specifier, prefix)
                    && is_safe_relative_subpath(rest)
                {
                    let target = substitute_wildcard(alias_val, rest);
                    let candidate = anchor_target(anchor, &target);
                    if let Some(found) = self.probe_alias_target(alias_val, &candidate) {
                        return Some(found);
                    }
                }
            } else if alias_key.contains('*') {
                if let Some(captured) = match_single_wildcard(alias_key, specifier)
                    && is_safe_relative_subpath(captured)
                {
                    let target = substitute_wildcard(alias_val, captured);
                    let candidate = anchor_target(anchor, &target);
                    if let Some(found) = self.probe_alias_target(alias_val, &candidate) {
                        return Some(found);
                    }
                }
            } else if specifier == alias_key {
                let candidate = anchor_target(anchor, alias_val);
                if let Some(found) = self.probe_alias_target(alias_val, &candidate) {
                    return Some(found);
                }
            } else if alias_key.ends_with('/') {
                if let Some(rest) = specifier.strip_prefix(alias_key)
                    && is_safe_relative_subpath(rest)
                {
                    let candidate = anchor_target(anchor, alias_val).join(rest);
                    if let Some(found) = self.probe_alias_target(alias_val, &candidate) {
                        return Some(found);
                    }
                }
            } else if let Some(rest) = strip_package_subpath(specifier, alias_key)
                && is_safe_relative_subpath(rest)
            {
                let candidate = anchor_target(anchor, alias_val).join(rest);
                if let Some(found) = self.probe_alias_target(alias_val, &candidate) {
                    return Some(found);
                }
            }
        }
        None
    }

    fn resolve_via_tsconfig(&self, importer_dir: &Path, specifier: &str) -> Option<PathBuf> {
        let mut caches = self.caches.borrow_mut();
        let mut saw_root = false;
        let mut cursor = Some(importer_dir);
        while let Some(dir) = cursor {
            if self.project_root.as_deref() == Some(dir) {
                saw_root = true;
            }
            if let Some(parsed_opt) = load_cached_tsconfig(dir, &mut caches.tsconfig) {
                if let Some(cfg) = parsed_opt {
                    return resolve_from_parsed_tsconfig(
                        &cfg,
                        specifier,
                        self.project_root.as_deref(),
                    );
                }
                return None;
            }
            if self.project_root.as_deref() == Some(dir) {
                break;
            }
            cursor = dir.parent();
        }

        if !saw_root
            && let Some(root) = self.project_root.as_deref()
            && let Some(Some(cfg)) = load_cached_tsconfig(root, &mut caches.tsconfig)
        {
            return resolve_from_parsed_tsconfig(&cfg, specifier, self.project_root.as_deref());
        }

        None
    }

    fn resolve_in_node_modules(
        &self,
        importer_dir: &Path,
        pkg_name: &str,
        subpath: Option<&str>,
    ) -> Option<PathBuf> {
        let mut caches = self.caches.borrow_mut();
        let mut saw_root = false;
        let mut cursor = Some(importer_dir);
        while let Some(dir) = cursor {
            if self.project_root.as_deref() == Some(dir) {
                saw_root = true;
            }
            let pkg_dir = dir.join("node_modules").join(pkg_name);
            if pkg_dir.is_dir()
                && let Some(found) = resolve_package_entry(&pkg_dir, subpath, &mut caches.package)
            {
                return Some(found);
            }
            if self.project_root.as_deref() == Some(dir) {
                break;
            }
            cursor = dir.parent();
        }

        if !saw_root && let Some(root) = self.project_root.as_deref() {
            let pkg_dir = root.join("node_modules").join(pkg_name);
            if pkg_dir.is_dir()
                && let Some(found) = resolve_package_entry(&pkg_dir, subpath, &mut caches.package)
            {
                return Some(found);
            }
        }

        None
    }
}

struct PendingNode<'a> {
    path: PathBuf,
    source: &'a str,
    asset_bytes: Option<Vec<u8>>,
    format: ModuleFormat,
    edges: Vec<(String, Option<usize>)>,
    program: Option<Program<'a>>,
}

struct GraphBuilder<'a, 'r> {
    resolver: &'r ModuleResolver,
    allocator: &'a Allocator,
    visited: FxHashMap<PathBuf, usize>,
    pending: Vec<PendingNode<'a>>,
    post_order: Vec<usize>,
}

impl<'a, 'r> GraphBuilder<'a, 'r> {
    fn new(resolver: &'r ModuleResolver, allocator: &'a Allocator) -> Self {
        Self {
            resolver,
            allocator,
            visited: FxHashMap::default(),
            pending: Vec::new(),
            post_order: Vec::new(),
        }
    }

    fn visit(&mut self, canonical_path: &Path) -> Result<usize> {
        if let Some(&existing_id) = self.visited.get(canonical_path) {
            return Ok(existing_id);
        }

        let temp_id = self.pending.len();
        self.visited.insert(canonical_path.to_path_buf(), temp_id);
        self.pending.push(PendingNode {
            path: canonical_path.to_path_buf(),
            source: "",
            asset_bytes: None,
            format: ModuleFormat::Esm,
            edges: Vec::new(),
            program: None,
        });

        if is_wasm_asset_path(canonical_path) {
            let bytes = fs::read(canonical_path).map_err(BundlerError::Io)?;
            let node = &mut self.pending[temp_id];
            node.asset_bytes = Some(bytes);
            node.format = ModuleFormat::Asset;
            self.post_order.push(temp_id);
            return Ok(temp_id);
        }

        let source_raw = fs::read_to_string(canonical_path).map_err(BundlerError::Io)?;
        let source = self.allocator.alloc_str(&source_raw);
        let (format, specifiers, program) = {
            let mut caches = self.resolver.caches.borrow_mut();
            inspect_module(
                self.allocator,
                canonical_path,
                source,
                self.resolver.project_root.as_deref(),
                &mut caches.package,
            )?
        };

        let mut edges = Vec::with_capacity(specifiers.len());
        let mut seen_specifiers = FxHashSet::default();
        for spec in specifiers {
            if !seen_specifiers.insert(spec.clone()) {
                continue;
            }
            let target =
                match self
                    .resolver
                    .resolve_specifier_with_canonical(canonical_path, true, &spec)?
                {
                    Some(dep_path) => Some(self.visit(&dep_path)?),
                    None => None,
                };
            edges.push((spec, target));
        }

        let node = &mut self.pending[temp_id];
        node.source = source;
        node.format = format;
        node.edges = edges;
        node.program = program;

        self.post_order.push(temp_id);
        Ok(temp_id)
    }

    fn finish(self, entry_temp_id: usize) -> ModuleGraph<'a> {
        let count = self.post_order.len();
        let mut remap = vec![0usize; count];
        for (post_idx, &temp_id) in self.post_order.iter().enumerate() {
            remap[temp_id] = post_idx;
        }

        let mut slots: Vec<Option<PendingNode<'a>>> = self.pending.into_iter().map(Some).collect();
        let mut modules = Vec::with_capacity(count);

        for (post_idx, &temp_id) in self.post_order.iter().enumerate() {
            let pending = slots[temp_id]
                .take()
                .expect("every visited node appears once in post_order");
            let imports = pending
                .edges
                .into_iter()
                .map(|(specifier, target)| ResolvedEdge {
                    specifier,
                    target: target.map(|tid| remap[tid]),
                })
                .collect();
            modules.push(ModuleNode {
                id: post_idx,
                path: pending.path,
                source: pending.source,
                asset_bytes: pending.asset_bytes,
                format: pending.format,
                imports,
                program: pending.program,
            });
        }

        ModuleGraph {
            entry_id: remap[entry_temp_id],
            modules,
        }
    }
}

fn missing_module_error(specifier: &str, importer: &Path) -> BundlerError {
    BundlerError::Transform(format!(
        "Cannot resolve module '{specifier}' imported from '{}'",
        importer.display()
    ))
}

fn importer_directory(importer: &Path, importer_is_canonical: bool) -> PathBuf {
    let raw = importer
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    if importer_is_canonical {
        raw.to_path_buf()
    } else {
        raw.canonicalize().unwrap_or_else(|_| raw.to_path_buf())
    }
}

pub(super) fn is_relative_specifier(specifier: &str) -> bool {
    specifier.starts_with("./")
        || specifier.starts_with("../")
        || specifier == "."
        || specifier == ".."
}

pub(super) fn is_safe_relative_subpath(rel: &str) -> bool {
    rel.is_empty() || parse_relative_posix_components(rel, true).is_ok()
}

pub(super) fn probe_canonical_within_root(found: &Path, canonical_root: &Path) -> bool {
    if found.starts_with(canonical_root) {
        return true;
    }
    found
        .canonicalize()
        .is_ok_and(|canonical| canonical.starts_with(canonical_root))
}

pub(super) fn probe_within_root(
    base_dir: &Path,
    rel: &str,
    canonical_root: &Path,
) -> Option<PathBuf> {
    if !is_safe_relative_subpath(rel) {
        return None;
    }
    probe_module_path(&base_dir.join(rel))
        .filter(|found| probe_canonical_within_root(found, canonical_root))
}

fn is_external_specifier(specifier: &str, external: &[String]) -> bool {
    for pattern in external {
        if pattern.is_empty() {
            continue;
        }
        if specifier == pattern {
            return true;
        }
        if let Some(prefix) = pattern.strip_suffix("/*") {
            if strip_package_subpath(specifier, prefix).is_some() {
                return true;
            }
        } else if let Some(prefix) = pattern.strip_suffix('*') {
            if specifier.starts_with(prefix) {
                return true;
            }
        } else if strip_package_subpath(specifier, pattern).is_some() {
            return true;
        }
    }
    false
}

fn strip_package_subpath<'a>(specifier: &'a str, package: &str) -> Option<&'a str> {
    specifier
        .strip_prefix(package)
        .and_then(|rest| rest.strip_prefix('/'))
}

pub(super) fn anchor_target(anchor: &Path, target: &str) -> PathBuf {
    let path = Path::new(target);
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        anchor.join(path)
    }
}

pub(super) fn substitute_wildcard(target: &str, captured: &str) -> String {
    if target.contains('*') {
        target.replace('*', captured)
    } else if captured.is_empty() {
        target.to_string()
    } else if target.ends_with('/') {
        format!("{target}{captured}")
    } else {
        format!("{target}/{captured}")
    }
}

pub(super) fn match_single_wildcard<'a>(pattern: &str, candidate: &'a str) -> Option<&'a str> {
    let (pre, suf) = pattern.split_once('*')?;
    if suf.contains('*') {
        return None;
    }
    if candidate.len() >= pre.len() + suf.len()
        && candidate.starts_with(pre)
        && candidate.ends_with(suf)
    {
        Some(&candidate[pre.len()..candidate.len() - suf.len()])
    } else {
        None
    }
}

pub(super) fn probe_module_path(candidate: &Path) -> Option<PathBuf> {
    if candidate.is_file() {
        return Some(canonical_or_owned(candidate));
    }

    if let Some(ext) = candidate.extension().and_then(|e| e.to_str()) {
        let remaps: &[&str] = match ext {
            "js" => &["ts", "tsx", "mts"],
            "mjs" => &["mts"],
            "jsx" => &["tsx"],
            _ => &[],
        };
        for ts_ext in remaps {
            let swapped = candidate.with_extension(ts_ext);
            if swapped.is_file() {
                return Some(canonical_or_owned(&swapped));
            }
        }
    }

    let base_os = candidate.as_os_str().to_string_lossy();
    for ext in [
        ".ts", ".tsx", ".mts", ".js", ".jsx", ".mjs", ".cjs", ".json",
    ] {
        let with_ext = PathBuf::from(format!("{base_os}{ext}"));
        if with_ext.is_file() {
            return Some(canonical_or_owned(&with_ext));
        }
    }

    if candidate.is_dir() {
        for idx in [
            "index.ts",
            "index.tsx",
            "index.mts",
            "index.js",
            "index.jsx",
            "index.mjs",
            "index.cjs",
            "index.json",
        ] {
            let joined = candidate.join(idx);
            if joined.is_file() {
                return Some(canonical_or_owned(&joined));
            }
        }
    }

    None
}

fn canonical_or_owned(path: &Path) -> PathBuf {
    path.canonicalize().unwrap_or_else(|_| path.to_path_buf())
}
