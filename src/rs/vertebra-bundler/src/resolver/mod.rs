//! Module resolution and dependency graph construction for vertebra-bundler.

mod exports;
mod package;
mod scanner;
mod tsconfig;

#[cfg(test)]
mod tests;

use crate::errors::{BundlerError, Result};
use package::{resolve_package_entry, split_bare_specifier};
use scanner::inspect_module;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::{Component, Path, PathBuf};
use tsconfig::resolve_from_tsconfig;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ModuleFormat {
    Esm,
    Cjs,
    Json,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolvedEdge {
    pub specifier: String,
    pub target: Option<usize>,
}

#[derive(Debug, Clone)]
pub(crate) struct ModuleNode {
    pub id: usize,
    pub path: PathBuf,
    pub source: String,
    pub format: ModuleFormat,
    pub imports: Vec<ResolvedEdge>,
}

#[derive(Debug, Clone)]
pub(crate) struct ModuleGraph {
    pub entry_id: usize,
    pub modules: Vec<ModuleNode>,
}

pub(crate) struct ModuleResolver {
    project_root: Option<PathBuf>,
    aliases: Vec<(String, String)>,
    external: Vec<String>,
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
        }
    }

    pub(crate) fn resolve_specifier(
        &self,
        importer: &Path,
        specifier: &str,
    ) -> Result<Option<PathBuf>> {
        if is_external_specifier(specifier, &self.external) {
            return Ok(None);
        }

        let importer_dir = importer_directory(importer);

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
                && is_within_root(&found, boundary)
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

    pub(crate) fn build_graph(&self, entry: &Path) -> Result<ModuleGraph> {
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

        let mut builder = GraphBuilder::new(self);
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
            if !is_within_root(&found, &boundary) {
                return None;
            }
            return Some(found);
        }
        if let Some(root) = self.project_root.as_deref()
            && !is_within_root(&found, root)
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
        let mut saw_root = false;
        let mut cursor = Some(importer_dir);
        while let Some(dir) = cursor {
            if self.project_root.as_deref() == Some(dir) {
                saw_root = true;
            }
            let tsconfig_path = dir.join("tsconfig.json");
            if tsconfig_path.is_file() {
                if let Some(found) = resolve_from_tsconfig(
                    &tsconfig_path,
                    dir,
                    specifier,
                    self.project_root.as_deref(),
                ) {
                    return Some(found);
                }
                return None;
            }
            if self.project_root.as_deref() == Some(dir) {
                break;
            }
            cursor = dir.parent();
        }

        if !saw_root && let Some(root) = self.project_root.as_deref() {
            let tsconfig_path = root.join("tsconfig.json");
            if tsconfig_path.is_file() {
                return resolve_from_tsconfig(
                    &tsconfig_path,
                    root,
                    specifier,
                    self.project_root.as_deref(),
                );
            }
        }

        None
    }

    fn resolve_in_node_modules(
        &self,
        importer_dir: &Path,
        pkg_name: &str,
        subpath: Option<&str>,
    ) -> Option<PathBuf> {
        let mut saw_root = false;
        let mut cursor = Some(importer_dir);
        while let Some(dir) = cursor {
            if self.project_root.as_deref() == Some(dir) {
                saw_root = true;
            }
            let pkg_dir = dir.join("node_modules").join(pkg_name);
            if pkg_dir.is_dir()
                && let Some(found) = resolve_package_entry(&pkg_dir, subpath)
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
                && let Some(found) = resolve_package_entry(&pkg_dir, subpath)
            {
                return Some(found);
            }
        }

        None
    }
}

struct PendingNode {
    path: PathBuf,
    source: String,
    format: ModuleFormat,
    edges: Vec<(String, Option<usize>)>,
}

struct GraphBuilder<'a> {
    resolver: &'a ModuleResolver,
    visited: HashMap<PathBuf, usize>,
    pending: Vec<PendingNode>,
    post_order: Vec<usize>,
}

impl<'a> GraphBuilder<'a> {
    fn new(resolver: &'a ModuleResolver) -> Self {
        Self {
            resolver,
            visited: HashMap::new(),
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
            source: String::new(),
            format: ModuleFormat::Esm,
            edges: Vec::new(),
        });

        let source = fs::read_to_string(canonical_path).map_err(BundlerError::Io)?;
        let (format, specifiers) = inspect_module(
            canonical_path,
            &source,
            self.resolver.project_root.as_deref(),
        )?;

        let mut edges = Vec::with_capacity(specifiers.len());
        let mut seen_specifiers = HashSet::new();
        for spec in specifiers {
            if !seen_specifiers.insert(spec.clone()) {
                continue;
            }
            let target = match self.resolver.resolve_specifier(canonical_path, &spec)? {
                Some(dep_path) => Some(self.visit(&dep_path)?),
                None => None,
            };
            edges.push((spec, target));
        }

        let node = &mut self.pending[temp_id];
        node.source = source;
        node.format = format;
        node.edges = edges;

        self.post_order.push(temp_id);
        Ok(temp_id)
    }

    fn finish(self, entry_temp_id: usize) -> ModuleGraph {
        let count = self.post_order.len();
        let mut remap = vec![0usize; count];
        for (post_idx, &temp_id) in self.post_order.iter().enumerate() {
            remap[temp_id] = post_idx;
        }

        let mut slots: Vec<Option<PendingNode>> = self.pending.into_iter().map(Some).collect();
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
                format: pending.format,
                imports,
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

fn importer_directory(importer: &Path) -> PathBuf {
    let raw = importer
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    raw.canonicalize().unwrap_or_else(|_| raw.to_path_buf())
}

pub(super) fn is_relative_specifier(specifier: &str) -> bool {
    specifier.starts_with("./")
        || specifier.starts_with("../")
        || specifier == "."
        || specifier == ".."
}

pub(super) fn is_safe_relative_subpath(rel: &str) -> bool {
    if rel.starts_with('/') || rel.starts_with('\\') || rel.contains('\\') {
        return false;
    }
    for component in Path::new(rel).components() {
        if matches!(
            component,
            Component::ParentDir | Component::RootDir | Component::Prefix(_)
        ) {
            return false;
        }
    }
    true
}

pub(super) fn is_within_root(path: &Path, canonical_root: &Path) -> bool {
    path.canonicalize()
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
    probe_module_path(&base_dir.join(rel)).filter(|found| is_within_root(found, canonical_root))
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
