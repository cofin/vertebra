//! Module resolution and dependency graph construction for vertebra-bundler.

use crate::errors::{BundlerError, Result};
use oxc_allocator::Allocator;
use oxc_ast::ast::{
    Argument, ArrayExpressionElement, AssignmentTarget, BindingPattern, BlockStatement,
    CallExpression, Class, ClassElement, Declaration, ExportAllDeclaration, ExportFromDeclaration,
    Expression, ForStatementInit, FormalParameters, ImportDeclaration, ImportDeclarationSpecifier,
    ImportOrExportKind, JSXAttributeItem, JSXAttributeValue, JSXChild, JSXExpression,
    ObjectPropertyKind, PropertyKey, Statement, VariableDeclaration,
};
use oxc_parser::Parser;
use oxc_span::SourceType;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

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
            if let Some(found) = probe_module_path(as_path) {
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

    fn resolve_via_aliases(&self, importer_dir: &Path, specifier: &str) -> Option<PathBuf> {
        let anchor = self.project_root.as_deref().unwrap_or(importer_dir);
        for (alias_key, alias_val) in &self.aliases {
            if let Some(prefix) = alias_key.strip_suffix("/*") {
                if let Some(rest) = strip_package_subpath(specifier, prefix) {
                    let target = substitute_wildcard(alias_val, rest);
                    let candidate = anchor_target(anchor, &target);
                    if let Some(found) = probe_module_path(&candidate) {
                        return Some(found);
                    }
                }
            } else if alias_key.contains('*') {
                if let Some(captured) = match_single_wildcard(alias_key, specifier) {
                    let target = substitute_wildcard(alias_val, captured);
                    let candidate = anchor_target(anchor, &target);
                    if let Some(found) = probe_module_path(&candidate) {
                        return Some(found);
                    }
                }
            } else if specifier == alias_key {
                let candidate = anchor_target(anchor, alias_val);
                if let Some(found) = probe_module_path(&candidate) {
                    return Some(found);
                }
            } else if alias_key.ends_with('/') {
                if let Some(rest) = specifier.strip_prefix(alias_key) {
                    let candidate = anchor_target(anchor, alias_val).join(rest);
                    if let Some(found) = probe_module_path(&candidate) {
                        return Some(found);
                    }
                }
            } else if let Some(rest) = strip_package_subpath(specifier, alias_key) {
                let candidate = anchor_target(anchor, alias_val).join(rest);
                if let Some(found) = probe_module_path(&candidate) {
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
                if let Some(found) = resolve_from_tsconfig(&tsconfig_path, dir, specifier) {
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
                return resolve_from_tsconfig(&tsconfig_path, root, specifier);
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

fn is_relative_specifier(specifier: &str) -> bool {
    specifier.starts_with("./")
        || specifier.starts_with("../")
        || specifier == "."
        || specifier == ".."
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

fn anchor_target(anchor: &Path, target: &str) -> PathBuf {
    let path = Path::new(target);
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        anchor.join(path)
    }
}

fn substitute_wildcard(target: &str, captured: &str) -> String {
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

fn match_single_wildcard<'a>(pattern: &str, candidate: &'a str) -> Option<&'a str> {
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

fn resolve_from_tsconfig(
    tsconfig_path: &Path,
    tsconfig_dir: &Path,
    specifier: &str,
) -> Option<PathBuf> {
    let raw = fs::read_to_string(tsconfig_path).ok()?;
    let cleaned = strip_jsonc(&raw);
    let parsed: Value = serde_json::from_str(&cleaned).ok()?;
    let compiler_options = parsed.get("compilerOptions")?.as_object()?;

    let base_url = compiler_options.get("baseUrl").and_then(|v| v.as_str());
    let base_dir = match base_url {
        Some(base) => tsconfig_dir.join(base),
        None => tsconfig_dir.to_path_buf(),
    };

    if let Some(paths_map) = compiler_options.get("paths").and_then(|v| v.as_object()) {
        let mut matches: Vec<((usize, usize), &str, &Vec<Value>)> = Vec::new();
        for (pattern, targets_val) in paths_map {
            let Some(targets) = targets_val.as_array() else {
                continue;
            };
            if pattern == specifier {
                matches.push(((usize::MAX, usize::MAX), "", targets));
            } else if pattern.contains('*')
                && let Some(captured) = match_single_wildcard(pattern, specifier)
            {
                let prefix_len = pattern.find('*').unwrap_or(0);
                let suffix_len = pattern.len().saturating_sub(prefix_len + 1);
                matches.push(((prefix_len, suffix_len), captured, targets));
            }
        }
        matches.sort_by_key(|a| std::cmp::Reverse(a.0));

        for (_, captured, targets) in matches {
            for target_val in targets {
                let Some(target_str) = target_val.as_str() else {
                    continue;
                };
                let substituted = if target_str.contains('*') {
                    substitute_wildcard(target_str, captured)
                } else {
                    target_str.to_string()
                };
                let candidate = anchor_target(&base_dir, &substituted);
                if let Some(found) = probe_module_path(&candidate) {
                    return Some(found);
                }
            }
        }
    }

    if base_url.is_some()
        && !is_relative_specifier(specifier)
        && !Path::new(specifier).is_absolute()
        && let Some(found) = probe_module_path(&base_dir.join(specifier))
    {
        return Some(found);
    }

    None
}

fn strip_jsonc(input: &str) -> String {
    let mut without_comments = String::with_capacity(input.len());
    let bytes = input.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut in_string = false;

    while i < len {
        let b = bytes[i];
        if in_string {
            let ch = input[i..].chars().next().expect("valid utf8 boundary");
            without_comments.push(ch);
            i += ch.len_utf8();
            if b == b'\\' && i < len {
                let escaped = input[i..].chars().next().expect("valid utf8 boundary");
                without_comments.push(escaped);
                i += escaped.len_utf8();
            } else if b == b'"' {
                in_string = false;
            }
            continue;
        }

        if b == b'"' {
            in_string = true;
            without_comments.push('"');
            i += 1;
        } else if b == b'/' && i + 1 < len && bytes[i + 1] == b'/' {
            i += 2;
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
        } else if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < len && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                if bytes[i] == b'\n' {
                    without_comments.push('\n');
                }
                i += 1;
            }
            i = (i + 2).min(len);
        } else {
            let ch = input[i..].chars().next().expect("valid utf8 boundary");
            without_comments.push(ch);
            i += ch.len_utf8();
        }
    }

    let mut result = String::with_capacity(without_comments.len());
    let clean_bytes = without_comments.as_bytes();
    let clean_len = clean_bytes.len();
    let mut j = 0usize;
    in_string = false;

    while j < clean_len {
        let b = clean_bytes[j];
        if in_string {
            let ch = without_comments[j..]
                .chars()
                .next()
                .expect("valid utf8 boundary");
            result.push(ch);
            j += ch.len_utf8();
            if b == b'\\' && j < clean_len {
                let escaped = without_comments[j..]
                    .chars()
                    .next()
                    .expect("valid utf8 boundary");
                result.push(escaped);
                j += escaped.len_utf8();
            } else if b == b'"' {
                in_string = false;
            }
            continue;
        }

        if b == b'"' {
            in_string = true;
            result.push('"');
            j += 1;
        } else if b == b',' {
            let mut k = j + 1;
            while k < clean_len && clean_bytes[k].is_ascii_whitespace() {
                k += 1;
            }
            if k < clean_len && matches!(clean_bytes[k], b'}' | b']') {
                j += 1;
            } else {
                result.push(',');
                j += 1;
            }
        } else {
            let ch = without_comments[j..]
                .chars()
                .next()
                .expect("valid utf8 boundary");
            result.push(ch);
            j += ch.len_utf8();
        }
    }

    result
}

fn probe_module_path(candidate: &Path) -> Option<PathBuf> {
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

fn split_bare_specifier(spec: &str) -> Option<(String, Option<String>)> {
    if spec.is_empty() {
        return None;
    }
    if spec.starts_with('@') {
        let mut parts = spec.splitn(3, '/');
        let scope = parts.next()?;
        let pkg = parts.next()?;
        if scope.len() <= 1 || pkg.is_empty() {
            return None;
        }
        let rest = parts
            .next()
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        Some((format!("{scope}/{pkg}"), rest))
    } else {
        let mut parts = spec.splitn(2, '/');
        let pkg = parts.next()?;
        if pkg.is_empty() {
            return None;
        }
        let rest = parts
            .next()
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        Some((pkg.to_string(), rest))
    }
}

fn resolve_package_entry(pkg_dir: &Path, subpath: Option<&str>) -> Option<PathBuf> {
    let pkg_json_path = pkg_dir.join("package.json");
    if let Ok(raw) = fs::read_to_string(&pkg_json_path)
        && let Ok(val) = serde_json::from_str::<Value>(&raw)
    {
        if let Some(exports) = val.get("exports")
            && !exports.is_null()
        {
            let key = match subpath {
                Some(s) if !s.is_empty() => format!("./{s}"),
                _ => ".".to_string(),
            };
            if let Some(rel) = resolve_exports_field(exports, &key)
                && let Some(found) = probe_module_path(&pkg_dir.join(rel))
            {
                return Some(found);
            }
            return None;
        }

        if let Some(sub) = subpath
            && !sub.is_empty()
        {
            return probe_module_path(&pkg_dir.join(sub));
        }

        for field in ["module", "browser", "main"] {
            if let Some(rel) = val.get(field).and_then(|v| v.as_str())
                && let Some(found) = probe_module_path(&pkg_dir.join(rel))
            {
                return Some(found);
            }
        }
    }

    if let Some(sub) = subpath
        && !sub.is_empty()
    {
        return probe_module_path(&pkg_dir.join(sub));
    }

    probe_module_path(pkg_dir)
}

fn resolve_exports_field(exports: &Value, key: &str) -> Option<String> {
    match exports {
        Value::String(s) => (key == ".").then(|| s.clone()),
        Value::Object(map) => {
            let is_subpath_map = map.keys().any(|k| k.starts_with('.'));
            if !is_subpath_map {
                return (key == ".")
                    .then(|| resolve_exports_condition(exports))
                    .flatten();
            }

            if let Some(exact) = map.get(key) {
                return resolve_exports_condition(exact);
            }

            let mut best_match: Option<((usize, usize), &str, &Value)> = None;
            for (pattern, target) in map {
                if !pattern.contains('*') {
                    continue;
                }
                if let Some(captured) = match_single_wildcard(pattern, key) {
                    let prefix_len = pattern.find('*').unwrap_or(0);
                    let suffix_len = pattern.len().saturating_sub(prefix_len + 1);
                    let score = (prefix_len, suffix_len);
                    if best_match.is_none_or(|(best_score, _, _)| score > best_score) {
                        best_match = Some((score, captured, target));
                    }
                }
            }

            if let Some((_, captured, target)) = best_match
                && let Some(resolved) = resolve_exports_condition(target)
            {
                return Some(substitute_wildcard(&resolved, captured));
            }
            None
        }
        Value::Array(_) => (key == ".")
            .then(|| resolve_exports_condition(exports))
            .flatten(),
        _ => None,
    }
}

fn resolve_exports_condition(value: &Value) -> Option<String> {
    match value {
        Value::String(s) => Some(s.clone()),
        Value::Array(items) => items.iter().find_map(resolve_exports_condition),
        Value::Object(map) => {
            for condition in ["import", "browser", "module", "require", "default"] {
                if let Some(child) = map.get(condition)
                    && let Some(resolved) = resolve_exports_condition(child)
                {
                    return Some(resolved);
                }
            }
            None
        }
        _ => None,
    }
}

fn inspect_module(
    path: &Path,
    source: &str,
    project_root: Option<&Path>,
) -> Result<(ModuleFormat, Vec<String>)> {
    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        .unwrap_or_default();

    if ext == "json" {
        return Ok((ModuleFormat::Json, Vec::new()));
    }

    let allocator = Allocator::default();
    let source_type = SourceType::from_path(path).unwrap_or_else(|_| SourceType::mjs());
    let ret = Parser::new(&allocator, source, source_type).parse();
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

    let mut scanner = ImportScanner::default();
    scanner.scan_statements(&ret.program.body);

    let format = match ext.as_str() {
        "cjs" | "cts" => ModuleFormat::Cjs,
        "mjs" | "mts" | "ts" | "tsx" | "jsx" => ModuleFormat::Esm,
        _ => classify_js_format(
            path,
            project_root,
            scanner.has_esm_syntax,
            scanner.has_cjs_syntax,
        ),
    };

    Ok((format, scanner.specifiers))
}

fn classify_js_format(
    path: &Path,
    project_root: Option<&Path>,
    has_esm_syntax: bool,
    has_cjs_syntax: bool,
) -> ModuleFormat {
    let pkg_type = nearest_package_type(path, project_root);
    if pkg_type.as_deref() == Some("module") {
        return ModuleFormat::Esm;
    }
    if has_esm_syntax {
        return ModuleFormat::Esm;
    }
    if has_cjs_syntax || pkg_type.as_deref() == Some("commonjs") {
        return ModuleFormat::Cjs;
    }
    ModuleFormat::Esm
}

fn nearest_package_type(path: &Path, project_root: Option<&Path>) -> Option<String> {
    let mut cursor = path.parent();
    while let Some(dir) = cursor {
        let pkg_json = dir.join("package.json");
        if pkg_json.is_file() {
            if let Ok(raw) = fs::read_to_string(&pkg_json)
                && let Ok(val) = serde_json::from_str::<Value>(&raw)
                && let Some(pkg_type) = val.get("type").and_then(|v| v.as_str())
            {
                return Some(pkg_type.to_string());
            }
            return None;
        }
        if project_root == Some(dir) {
            break;
        }
        cursor = dir.parent();
    }
    None
}

#[derive(Default)]
struct ImportScanner {
    specifiers: Vec<String>,
    seen_specifiers: HashSet<String>,
    has_esm_syntax: bool,
    has_cjs_syntax: bool,
}

impl ImportScanner {
    fn record_specifier(&mut self, spec: &str) {
        if self.seen_specifiers.insert(spec.to_string()) {
            self.specifiers.push(spec.to_string());
        }
    }

    fn scan_statements(&mut self, stmts: &[Statement<'_>]) {
        for stmt in stmts {
            self.scan_statement(stmt);
        }
    }

    fn scan_statement(&mut self, stmt: &Statement<'_>) {
        match stmt {
            Statement::ImportDeclaration(decl) => {
                self.has_esm_syntax = true;
                if !is_type_only_import(decl)
                    && let Some(spec) = decl.source.value.as_str()
                {
                    self.record_specifier(spec);
                }
            }
            Statement::ExportFromDeclaration(decl) => {
                self.has_esm_syntax = true;
                if !is_type_only_export_from(decl)
                    && let Some(spec) = decl.source.value.as_str()
                {
                    self.record_specifier(spec);
                }
            }
            Statement::ExportAllDeclaration(decl) => {
                self.has_esm_syntax = true;
                if !is_type_only_export_all(decl)
                    && let Some(spec) = decl.source.value.as_str()
                {
                    self.record_specifier(spec);
                }
            }
            Statement::ExportNamedDeclaration(_) => {
                self.has_esm_syntax = true;
            }
            Statement::ExportDefaultDeclaration(decl) => {
                self.has_esm_syntax = true;
                if let Some(expr) = decl.declaration.as_expression() {
                    self.scan_expression(expr);
                } else {
                    match &decl.declaration {
                        oxc_ast::ast::ExportDefaultDeclarationKind::FunctionDeclaration(func) => {
                            self.scan_formal_parameters(&func.params);
                            if let Some(body) = &func.body {
                                self.scan_statements(&body.statements);
                            }
                        }
                        oxc_ast::ast::ExportDefaultDeclarationKind::ClassDeclaration(class) => {
                            self.scan_class(class);
                        }
                        _ => {}
                    }
                }
            }
            Statement::ExportDeclaration(decl) => {
                self.has_esm_syntax = true;
                self.scan_declaration(&decl.declaration);
            }
            Statement::BlockStatement(block) => self.scan_block(block),
            Statement::DoWhileStatement(stmt) => {
                self.scan_statement(&stmt.body);
                self.scan_expression(&stmt.test);
            }
            Statement::ExpressionStatement(stmt) => self.scan_expression(&stmt.expression),
            Statement::ForInStatement(stmt) => {
                self.scan_expression(&stmt.right);
                self.scan_statement(&stmt.body);
            }
            Statement::ForOfStatement(stmt) => {
                self.scan_expression(&stmt.right);
                self.scan_statement(&stmt.body);
            }
            Statement::ForStatement(stmt) => {
                if let Some(init) = &stmt.init {
                    match init {
                        ForStatementInit::VariableDeclaration(var_decl) => {
                            self.scan_variable_declaration(var_decl);
                        }
                        _ => {
                            if let Some(expr) = init.as_expression() {
                                self.scan_expression(expr);
                            }
                        }
                    }
                }
                if let Some(test) = &stmt.test {
                    self.scan_expression(test);
                }
                if let Some(update) = &stmt.update {
                    self.scan_expression(update);
                }
                self.scan_statement(&stmt.body);
            }
            Statement::IfStatement(stmt) => {
                self.scan_expression(&stmt.test);
                self.scan_statement(&stmt.consequent);
                if let Some(alt) = &stmt.alternate {
                    self.scan_statement(alt);
                }
            }
            Statement::LabeledStatement(stmt) => self.scan_statement(&stmt.body),
            Statement::ReturnStatement(stmt) => {
                if let Some(arg) = &stmt.argument {
                    self.scan_expression(arg);
                }
            }
            Statement::SwitchStatement(stmt) => {
                self.scan_expression(&stmt.discriminant);
                for case in &stmt.cases {
                    if let Some(test) = &case.test {
                        self.scan_expression(test);
                    }
                    self.scan_statements(&case.consequent);
                }
            }
            Statement::ThrowStatement(stmt) => self.scan_expression(&stmt.argument),
            Statement::TryStatement(stmt) => {
                self.scan_block(&stmt.block);
                if let Some(handler) = &stmt.handler {
                    if let Some(param) = &handler.param {
                        self.scan_binding_pattern(&param.pattern);
                    }
                    self.scan_block(&handler.body);
                }
                if let Some(finalizer) = &stmt.finalizer {
                    self.scan_block(finalizer);
                }
            }
            Statement::WhileStatement(stmt) => {
                self.scan_expression(&stmt.test);
                self.scan_statement(&stmt.body);
            }
            Statement::WithStatement(stmt) => {
                self.scan_expression(&stmt.object);
                self.scan_statement(&stmt.body);
            }
            Statement::VariableDeclaration(var_decl) => self.scan_variable_declaration(var_decl),
            Statement::FunctionDeclaration(func) => {
                self.scan_formal_parameters(&func.params);
                if let Some(body) = &func.body {
                    self.scan_statements(&body.statements);
                }
            }
            Statement::ClassDeclaration(class) => self.scan_class(class),
            _ => {}
        }
    }

    fn scan_block(&mut self, block: &BlockStatement<'_>) {
        self.scan_statements(&block.body);
    }

    fn scan_declaration(&mut self, decl: &Declaration<'_>) {
        match decl {
            Declaration::VariableDeclaration(var_decl) => self.scan_variable_declaration(var_decl),
            Declaration::FunctionDeclaration(func) => {
                self.scan_formal_parameters(&func.params);
                if let Some(body) = &func.body {
                    self.scan_statements(&body.statements);
                }
            }
            Declaration::ClassDeclaration(class) => self.scan_class(class),
            _ => {}
        }
    }

    fn scan_variable_declaration(&mut self, var_decl: &VariableDeclaration<'_>) {
        for declarator in &var_decl.declarations {
            self.scan_binding_pattern(&declarator.id);
            if let Some(init) = &declarator.init {
                self.scan_expression(init);
            }
        }
    }

    fn scan_formal_parameters(&mut self, params: &FormalParameters<'_>) {
        for param in &params.items {
            self.scan_binding_pattern(&param.pattern);
            if let Some(init) = &param.initializer {
                self.scan_expression(init);
            }
        }
        if let Some(rest) = &params.rest {
            self.scan_binding_pattern(&rest.rest.argument);
        }
    }

    fn scan_binding_pattern(&mut self, pattern: &BindingPattern<'_>) {
        match pattern {
            BindingPattern::BindingIdentifier(_) => {}
            BindingPattern::ObjectPattern(obj) => {
                for prop in &obj.properties {
                    if prop.computed
                        && let Some(key_expr) = prop.key.as_expression()
                    {
                        self.scan_expression(key_expr);
                    }
                    self.scan_binding_pattern(&prop.value);
                }
                if let Some(rest) = &obj.rest {
                    self.scan_binding_pattern(&rest.argument);
                }
            }
            BindingPattern::ArrayPattern(arr) => {
                for elem in arr.elements.iter().flatten() {
                    self.scan_binding_pattern(elem);
                }
                if let Some(rest) = &arr.rest {
                    self.scan_binding_pattern(&rest.argument);
                }
            }
            BindingPattern::AssignmentPattern(assign) => {
                self.scan_binding_pattern(&assign.left);
                self.scan_expression(&assign.right);
            }
        }
    }

    fn scan_class(&mut self, class: &Class<'_>) {
        if let Some(heritage) = &class.heritage {
            self.scan_expression(&heritage.expression);
        }
        for elem in &class.body.body {
            match elem {
                ClassElement::StaticBlock(block) => self.scan_statements(&block.body),
                ClassElement::MethodDefinition(method) => {
                    if let PropertyKey::PrivateIdentifier(_) = &method.key {
                    } else if method.computed
                        && let Some(expr) = method.key.as_expression()
                    {
                        self.scan_expression(expr);
                    }
                    self.scan_formal_parameters(&method.value.params);
                    if let Some(body) = &method.value.body {
                        self.scan_statements(&body.statements);
                    }
                }
                ClassElement::PropertyDefinition(prop) => {
                    if prop.computed
                        && let Some(expr) = prop.key.as_expression()
                    {
                        self.scan_expression(expr);
                    }
                    if let Some(val) = &prop.value {
                        self.scan_expression(val);
                    }
                }
                ClassElement::AccessorProperty(acc) => {
                    if acc.computed
                        && let Some(expr) = acc.key.as_expression()
                    {
                        self.scan_expression(expr);
                    }
                    if let Some(val) = &acc.value {
                        self.scan_expression(val);
                    }
                }
                _ => {}
            }
        }
    }

    fn scan_expression(&mut self, expr: &Expression<'_>) {
        match expr {
            Expression::Identifier(ident) => {
                if matches!(ident.name.as_str(), "exports" | "module") {
                    self.has_cjs_syntax = true;
                }
            }
            Expression::ImportExpression(import_expr) => {
                if let Expression::StringLiteral(lit) = import_expr.source.without_parentheses() {
                    if let Some(spec) = lit.value.as_str() {
                        self.record_specifier(spec);
                    }
                } else {
                    self.scan_expression(&import_expr.source);
                }
                if let Some(opts) = &import_expr.options {
                    self.scan_expression(opts);
                }
            }
            Expression::CallExpression(call) => self.scan_call_expression(call),
            Expression::NewExpression(new_expr) => {
                self.scan_expression(&new_expr.callee);
                self.scan_arguments(&new_expr.arguments);
            }
            Expression::ArrayExpression(arr) => {
                for elem in &arr.elements {
                    match elem {
                        ArrayExpressionElement::SpreadElement(spread) => {
                            self.scan_expression(&spread.argument);
                        }
                        ArrayExpressionElement::Elision(_) => {}
                        _ => {
                            if let Some(inner) = elem.as_expression() {
                                self.scan_expression(inner);
                            }
                        }
                    }
                }
            }
            Expression::ObjectExpression(obj) => {
                for prop in &obj.properties {
                    match prop {
                        ObjectPropertyKind::ObjectProperty(p) => {
                            if p.computed
                                && let Some(key_expr) = p.key.as_expression()
                            {
                                self.scan_expression(key_expr);
                            }
                            self.scan_expression(&p.value);
                        }
                        ObjectPropertyKind::SpreadProperty(spread) => {
                            self.scan_expression(&spread.argument);
                        }
                    }
                }
            }
            Expression::ArrowFunctionExpression(arrow) => {
                self.scan_formal_parameters(&arrow.params);
                match &arrow.body {
                    oxc_ast::ast::ArrowFunctionBody::FunctionBody(body) => {
                        self.scan_statements(&body.statements);
                    }
                    body => {
                        if let Some(expr) = body.as_expression() {
                            self.scan_expression(expr);
                        }
                    }
                }
            }
            Expression::FunctionExpression(func) => {
                self.scan_formal_parameters(&func.params);
                if let Some(body) = &func.body {
                    self.scan_statements(&body.statements);
                }
            }
            Expression::ClassExpression(class) => self.scan_class(class),
            Expression::AssignmentExpression(assign) => {
                self.check_cjs_assignment_target(&assign.left);
                self.scan_expression(&assign.right);
            }
            Expression::AwaitExpression(await_expr) => self.scan_expression(&await_expr.argument),
            Expression::BinaryExpression(bin) => {
                self.scan_expression(&bin.left);
                self.scan_expression(&bin.right);
            }
            Expression::LogicalExpression(log) => {
                self.scan_expression(&log.left);
                self.scan_expression(&log.right);
            }
            Expression::ConditionalExpression(cond) => {
                self.scan_expression(&cond.test);
                self.scan_expression(&cond.consequent);
                self.scan_expression(&cond.alternate);
            }
            Expression::ParenthesizedExpression(paren) => self.scan_expression(&paren.expression),
            Expression::SequenceExpression(seq) => {
                for inner in &seq.expressions {
                    self.scan_expression(inner);
                }
            }
            Expression::TemplateLiteral(tpl) => {
                for inner in &tpl.expressions {
                    self.scan_expression(inner);
                }
            }
            Expression::TaggedTemplateExpression(tagged) => {
                self.scan_expression(&tagged.tag);
                for inner in &tagged.quasi.expressions {
                    self.scan_expression(inner);
                }
            }
            Expression::UnaryExpression(unary) => self.scan_expression(&unary.argument),
            Expression::YieldExpression(yield_expr) => {
                if let Some(arg) = &yield_expr.argument {
                    self.scan_expression(arg);
                }
            }
            Expression::ChainExpression(chain) => match &chain.expression {
                oxc_ast::ast::ChainElement::CallExpression(call) => self.scan_call_expression(call),
                oxc_ast::ast::ChainElement::TSNonNullExpression(nn) => {
                    self.scan_expression(&nn.expression);
                }
                oxc_ast::ast::ChainElement::StaticMemberExpression(mem) => {
                    self.check_cjs_static_member(&mem.object, mem.property.name.as_str());
                    self.scan_expression(&mem.object);
                }
                oxc_ast::ast::ChainElement::ComputedMemberExpression(mem) => {
                    self.check_cjs_computed_member(&mem.object, &mem.expression);
                    self.scan_expression(&mem.object);
                    self.scan_expression(&mem.expression);
                }
                oxc_ast::ast::ChainElement::PrivateFieldExpression(mem) => {
                    self.scan_expression(&mem.object);
                }
            },
            Expression::StaticMemberExpression(mem) => {
                self.check_cjs_static_member(&mem.object, mem.property.name.as_str());
                self.scan_expression(&mem.object);
            }
            Expression::ComputedMemberExpression(mem) => {
                self.check_cjs_computed_member(&mem.object, &mem.expression);
                self.scan_expression(&mem.object);
                self.scan_expression(&mem.expression);
            }
            Expression::PrivateFieldExpression(mem) => self.scan_expression(&mem.object),
            Expression::JSXElement(elem) => self.scan_jsx_element(elem),
            Expression::JSXFragment(frag) => self.scan_jsx_fragment(frag),
            Expression::TSAsExpression(ts) => self.scan_expression(&ts.expression),
            Expression::TSSatisfiesExpression(ts) => self.scan_expression(&ts.expression),
            Expression::TSTypeAssertion(ts) => self.scan_expression(&ts.expression),
            Expression::TSNonNullExpression(ts) => self.scan_expression(&ts.expression),
            Expression::TSInstantiationExpression(ts) => self.scan_expression(&ts.expression),
            _ => {}
        }
    }

    fn scan_call_expression(&mut self, call: &CallExpression<'_>) {
        if let Expression::Identifier(ident) = call.callee.without_parentheses()
            && ident.name == "require"
        {
            self.has_cjs_syntax = true;
            if call.arguments.len() == 1
                && let Some(arg_expr) = call.arguments[0].as_expression()
                && let Expression::StringLiteral(lit) = arg_expr.without_parentheses()
            {
                if let Some(spec) = lit.value.as_str() {
                    self.record_specifier(spec);
                }
                return;
            }
        }
        self.scan_expression(&call.callee);
        self.scan_arguments(&call.arguments);
    }

    fn scan_arguments(&mut self, args: &[Argument<'_>]) {
        for arg in args {
            match arg {
                Argument::SpreadElement(spread) => self.scan_expression(&spread.argument),
                _ => {
                    if let Some(expr) = arg.as_expression() {
                        self.scan_expression(expr);
                    }
                }
            }
        }
    }

    fn scan_jsx_element(&mut self, elem: &oxc_ast::ast::JSXElement<'_>) {
        self.record_specifier("react/jsx-runtime");
        for attr in &elem.opening_element.attributes {
            match attr {
                JSXAttributeItem::Attribute(a) => {
                    if let Some(val) = &a.value {
                        match val {
                            JSXAttributeValue::ExpressionContainer(container) => {
                                if let Some(expr) = container.expression.as_expression() {
                                    self.scan_expression(expr);
                                }
                            }
                            JSXAttributeValue::Element(inner) => self.scan_jsx_element(inner),
                            JSXAttributeValue::Fragment(frag) => self.scan_jsx_fragment(frag),
                            JSXAttributeValue::StringLiteral(_) => {}
                        }
                    }
                }
                JSXAttributeItem::SpreadAttribute(spread) => {
                    self.scan_expression(&spread.argument);
                }
            }
        }
        for child in &elem.children {
            self.scan_jsx_child(child);
        }
    }

    fn scan_jsx_fragment(&mut self, frag: &oxc_ast::ast::JSXFragment<'_>) {
        self.record_specifier("react/jsx-runtime");
        for child in &frag.children {
            self.scan_jsx_child(child);
        }
    }

    fn scan_jsx_child(&mut self, child: &JSXChild<'_>) {
        match child {
            JSXChild::Element(elem) => self.scan_jsx_element(elem),
            JSXChild::Fragment(frag) => self.scan_jsx_fragment(frag),
            JSXChild::ExpressionContainer(container) => {
                if !matches!(container.expression, JSXExpression::EmptyExpression(_))
                    && let Some(expr) = container.expression.as_expression()
                {
                    self.scan_expression(expr);
                }
            }
            JSXChild::Spread(spread) => self.scan_expression(&spread.expression),
            JSXChild::Text(_) => {}
        }
    }

    fn check_cjs_assignment_target(&mut self, target: &AssignmentTarget<'_>) {
        match target {
            AssignmentTarget::AssignmentTargetIdentifier(ident) => {
                if matches!(ident.name.as_str(), "exports" | "module") {
                    self.has_cjs_syntax = true;
                }
            }
            AssignmentTarget::StaticMemberExpression(mem) => {
                self.check_cjs_static_member(&mem.object, mem.property.name.as_str());
                self.scan_expression(&mem.object);
            }
            AssignmentTarget::ComputedMemberExpression(mem) => {
                self.check_cjs_computed_member(&mem.object, &mem.expression);
                self.scan_expression(&mem.object);
                self.scan_expression(&mem.expression);
            }
            AssignmentTarget::TSAsExpression(ts) => {
                self.scan_expression(&ts.expression);
            }
            AssignmentTarget::TSSatisfiesExpression(ts) => {
                self.scan_expression(&ts.expression);
            }
            AssignmentTarget::TSNonNullExpression(ts) => {
                self.scan_expression(&ts.expression);
            }
            AssignmentTarget::TSTypeAssertion(ts) => {
                self.scan_expression(&ts.expression);
            }
            _ => {}
        }
    }

    fn check_cjs_static_member(&mut self, object: &Expression<'_>, prop: &str) {
        if let Expression::Identifier(ident) = object.without_parentheses()
            && ((ident.name == "module" && prop == "exports") || ident.name == "exports")
        {
            self.has_cjs_syntax = true;
        }
    }

    fn check_cjs_computed_member(&mut self, object: &Expression<'_>, prop: &Expression<'_>) {
        if let Expression::Identifier(ident) = object.without_parentheses()
            && ident.name == "module"
            && let Expression::StringLiteral(lit) = prop.without_parentheses()
            && lit.value == "exports"
        {
            self.has_cjs_syntax = true;
        }
    }
}

fn is_type_only_import(decl: &ImportDeclaration<'_>) -> bool {
    if decl.import_kind == ImportOrExportKind::Type {
        return true;
    }
    let Some(specifiers) = &decl.specifiers else {
        return false;
    };
    if specifiers.is_empty() {
        return false;
    }
    specifiers.iter().all(|spec| match spec {
        ImportDeclarationSpecifier::ImportSpecifier(named) => {
            named.import_kind == ImportOrExportKind::Type
        }
        ImportDeclarationSpecifier::ImportDefaultSpecifier(_)
        | ImportDeclarationSpecifier::ImportNamespaceSpecifier(_) => false,
    })
}

fn is_type_only_export_from(decl: &ExportFromDeclaration<'_>) -> bool {
    if decl.export_kind == ImportOrExportKind::Type {
        return true;
    }
    if decl.specifiers.is_empty() {
        return false;
    }
    decl.specifiers
        .iter()
        .all(|spec| spec.export_kind == ImportOrExportKind::Type)
}

fn is_type_only_export_all(decl: &ExportAllDeclaration<'_>) -> bool {
    decl.export_kind == ImportOrExportKind::Type
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::TempDir;

    fn write_file(path: &Path, content: &str) {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).expect("create parent dirs");
        }
        fs::write(path, content).expect("write test file");
    }

    #[test]
    fn test_relative_extensions_js_remapping_index_and_type_only_omission() {
        let dir = TempDir::new().expect("tempdir");
        let root = dir.path();

        write_file(
            &root.join("src/entry.ts"),
            r#"
import type { OnlyType } from "./missing-type-only";
import { type InlineOnly, type AnotherType } from "./missing-inline-type";
export type { ReExportType } from "./missing-reexport-type";
export { type InlineReExport } from "./missing-inline-reexport";
import { type MixedType, helper } from "./util.js";
import { Component } from "./ui";
import { Widget } from "./Widget";
import { folderVal } from "./nested";

export const out = [helper(), Component(), Widget(), folderVal];
"#,
        );
        write_file(
            &root.join("src/util.ts"),
            "export type MixedType = string;\nexport const helper = () => 1;\n",
        );
        write_file(
            &root.join("src/ui.tsx"),
            "export const Component = () => <div />;\n",
        );
        write_file(
            &root.join("src/Widget.jsx"),
            "export const Widget = () => <span />;\n",
        );
        write_file(
            &root.join("src/nested/index.ts"),
            "export const folderVal = 42;\n",
        );

        let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &["react".to_string()]);
        let graph = resolver
            .build_graph(&root.join("src/entry.ts"))
            .expect("build graph");

        assert_eq!(graph.modules.len(), 5);
        assert_eq!(graph.entry_id, 4);

        let entry = &graph.modules[graph.entry_id];
        assert_eq!(entry.format, ModuleFormat::Esm);
        let edge_specs: Vec<&str> = entry.imports.iter().map(|e| e.specifier.as_str()).collect();
        assert_eq!(
            edge_specs,
            vec!["./util.js", "./ui", "./Widget", "./nested"]
        );

        let widget_node = graph
            .modules
            .iter()
            .find(|m| m.path.ends_with("Widget.jsx"))
            .expect("Widget.jsx node");
        assert_eq!(widget_node.format, ModuleFormat::Esm);
    }

    #[test]
    fn test_tsconfig_jsonc_baseurl_and_wildcard_paths() {
        let dir = TempDir::new().expect("tempdir");
        let root = dir.path();

        write_file(
            &root.join("tsconfig.json"),
            r#"{
  // line comment with trailing comma
  "compilerOptions": {
    /* block comment
       before baseUrl */
    "baseUrl": ".",
    "paths": {
      "@/*": ["src/*",],
      "exact-alias": ["src/exact/target.ts"],
    },
  },
}"#,
        );
        write_file(
            &root.join("src/app.ts"),
            r#"
import { greet } from "@/lib/greet";
import { exact } from "exact-alias";
import { direct } from "src/direct";
export const total = greet() + exact + direct;
"#,
        );
        write_file(
            &root.join("src/lib/greet.ts"),
            "export const greet = () => 1;\n",
        );
        write_file(
            &root.join("src/exact/target.ts"),
            "export const exact = 2;\n",
        );
        write_file(&root.join("src/direct.ts"), "export const direct = 3;\n");

        let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
        let graph = resolver
            .build_graph(&root.join("src/app.ts"))
            .expect("build graph with tsconfig paths");

        assert_eq!(graph.modules.len(), 4);
        let paths: Vec<_> = graph
            .modules
            .iter()
            .map(|m| m.path.file_name().unwrap().to_string_lossy().into_owned())
            .collect();
        assert!(paths.contains(&"greet.ts".to_string()));
        assert!(paths.contains(&"target.ts".to_string()));
        assert!(paths.contains(&"direct.ts".to_string()));
    }

    #[test]
    fn test_explicit_aliases_override_tsconfig() {
        let dir = TempDir::new().expect("tempdir");
        let root = dir.path();

        write_file(
            &root.join("tsconfig.json"),
            r#"{"compilerOptions": {"baseUrl": ".", "paths": {"@/*": ["src/from_tsconfig/*"]}}}"#,
        );
        write_file(
            &root.join("src/from_tsconfig/mod.ts"),
            "export const v = 'ts';\n",
        );
        write_file(
            &root.join("src/from_alias/mod.ts"),
            "export const v = 'alias';\n",
        );
        write_file(
            &root.join("src/entry.ts"),
            "import { v } from '@/mod';\nexport { v };\n",
        );

        let mut aliases = BTreeMap::new();
        aliases.insert("@/*".to_string(), "src/from_alias/*".to_string());

        let resolver = ModuleResolver::new(Some(root), &aliases, &[]);
        let resolved = resolver
            .resolve_specifier(&root.join("src/entry.ts"), "@/mod")
            .expect("resolve")
            .expect("non-external");
        assert_eq!(
            resolved,
            root.join("src/from_alias/mod.ts")
                .canonicalize()
                .expect("canonical")
        );
    }

    #[test]
    fn test_external_passthrough_exact_and_subpath() {
        let dir = TempDir::new().expect("tempdir");
        let root = dir.path();

        write_file(
            &root.join("src/entry.tsx"),
            r#"
import React from "react";
import { jsx } from "react/jsx-runtime";
import { local } from "./local";
export const App = () => [React, jsx, local];
"#,
        );
        write_file(&root.join("src/local.ts"), "export const local = 1;\n");

        let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &["react".to_string()]);
        assert_eq!(
            resolver
                .resolve_specifier(&root.join("src/entry.tsx"), "react")
                .expect("exact external"),
            None
        );
        assert_eq!(
            resolver
                .resolve_specifier(&root.join("src/entry.tsx"), "react/jsx-runtime")
                .expect("subpath external"),
            None
        );

        let graph = resolver
            .build_graph(&root.join("src/entry.tsx"))
            .expect("graph with externals");
        assert_eq!(graph.modules.len(), 2);
        let entry = &graph.modules[graph.entry_id];
        assert_eq!(
            entry.imports[0],
            ResolvedEdge {
                specifier: "react".to_string(),
                target: None
            }
        );
        assert_eq!(
            entry.imports[1],
            ResolvedEdge {
                specifier: "react/jsx-runtime".to_string(),
                target: None,
            }
        );
        assert!(entry.imports[2].target.is_some());
    }

    #[test]
    fn test_node_modules_exports_conditions_and_main_fallback() {
        let dir = TempDir::new().expect("tempdir");
        let root = dir.path();

        write_file(
            &root.join("node_modules/cond-pkg/package.json"),
            r#"{
  "name": "cond-pkg",
  "exports": {
    ".": {
      "import": "./dist/index.mjs",
      "default": "./dist/index.cjs"
    },
    "./sub/*": {
      "default": "./dist/sub/*.js"
    }
  }
}"#,
        );
        write_file(
            &root.join("node_modules/cond-pkg/dist/index.mjs"),
            "export const x = 1;\n",
        );
        write_file(
            &root.join("node_modules/cond-pkg/dist/index.cjs"),
            "module.exports = { x: 1 };\n",
        );
        write_file(
            &root.join("node_modules/cond-pkg/dist/sub/math.js"),
            "export const add = (a, b) => a + b;\n",
        );

        write_file(
            &root.join("node_modules/legacy-pkg/package.json"),
            r#"{"name": "legacy-pkg", "main": "./lib/entry.js"}"#,
        );
        write_file(
            &root.join("node_modules/legacy-pkg/lib/entry.js"),
            "const helper = require('./helper');\nmodule.exports = helper;\n",
        );
        write_file(
            &root.join("node_modules/legacy-pkg/lib/helper.js"),
            "exports.ok = true;\n",
        );

        write_file(
            &root.join("packages/app/src/index.ts"),
            r#"
import { x } from "cond-pkg";
import { add } from "cond-pkg/sub/math";
const legacy = require("legacy-pkg");
export const out = [x, add(1, 2), legacy];
"#,
        );

        let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
        let graph = resolver
            .build_graph(&root.join("packages/app/src/index.ts"))
            .expect("build graph with node_modules");

        assert_eq!(graph.modules.len(), 5);
        let cond_root = graph
            .modules
            .iter()
            .find(|m| m.path.ends_with("dist/index.mjs"))
            .expect("import condition resolved");
        assert_eq!(cond_root.format, ModuleFormat::Esm);

        let cond_sub = graph
            .modules
            .iter()
            .find(|m| m.path.ends_with("dist/sub/math.js"))
            .expect("wildcard exports subpath resolved");
        assert_eq!(cond_sub.format, ModuleFormat::Esm);

        let legacy_entry = graph
            .modules
            .iter()
            .find(|m| m.path.ends_with("lib/entry.js"))
            .expect("main fallback resolved");
        assert_eq!(legacy_entry.format, ModuleFormat::Cjs);

        let legacy_helper = graph
            .modules
            .iter()
            .find(|m| m.path.ends_with("lib/helper.js"))
            .expect("cjs helper resolved");
        assert_eq!(legacy_helper.format, ModuleFormat::Cjs);
    }

    #[test]
    fn test_cycles_canonicalization_and_dynamic_import() {
        let dir = TempDir::new().expect("tempdir");
        let root = dir.path();

        write_file(
            &root.join("src/a.ts"),
            r#"
import { b } from "./b";
import { b as bAgain } from "./sub/../b.ts";
export const load = () => import("./lazy");
export const a = b + bAgain;
"#,
        );
        write_file(
            &root.join("src/b.ts"),
            "import { a } from './a';\nexport const b = 1;\nexport const refA = () => a;\n",
        );
        write_file(
            &root.join("src/lazy.ts"),
            "import data from './data.json';\nexport default data;\n",
        );
        write_file(&root.join("src/data.json"), "{\"ok\": true}\n");
        fs::create_dir_all(root.join("src/sub")).expect("create sub dir");

        let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
        let graph = resolver
            .build_graph(&root.join("src/a.ts"))
            .expect("cyclic graph succeeds");

        assert_eq!(graph.modules.len(), 4);
        let a_node = &graph.modules[graph.entry_id];
        assert!(a_node.path.ends_with("a.ts"));
        assert_eq!(a_node.imports[0].target, a_node.imports[1].target);

        let json_node = graph
            .modules
            .iter()
            .find(|m| m.path.ends_with("data.json"))
            .expect("json node");
        assert_eq!(json_node.format, ModuleFormat::Json);
    }

    #[test]
    fn test_missing_specifier_returns_transform_error() {
        let dir = TempDir::new().expect("tempdir");
        let root = dir.path();
        let entry = root.join("src/entry.ts");
        write_file(&entry, "import './does-not-exist';\n");

        let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
        let err = resolver
            .build_graph(&entry)
            .expect_err("missing module must error");
        let msg = err.to_string();
        assert!(
            matches!(err, BundlerError::Transform(_)),
            "expected Transform error, got {err:?}"
        );
        assert!(
            msg.contains("./does-not-exist"),
            "missing specifier in {msg}"
        );
        assert!(msg.contains("entry.ts"), "missing importer in {msg}");
    }

    #[test]
    fn test_js_format_classification_and_reexports() {
        let dir = TempDir::new().expect("tempdir");
        let root = dir.path();

        write_file(
            &root.join("pkg-esm/package.json"),
            r#"{"name": "pkg-esm", "type": "module"}"#,
        );
        write_file(&root.join("pkg-esm/plain.js"), "export const p = 1;\n");

        write_file(
            &root.join("src/entry.ts"),
            r#"
export { p } from "../pkg-esm/plain.js";
export * from "./star.mjs";
export type * from "./ignored-star";
import "./side-effect.cjs";
"#,
        );
        write_file(&root.join("src/star.mjs"), "export const star = 2;\n");
        write_file(
            &root.join("src/side-effect.cjs"),
            "const inner = require('./cjs-leaf.js');\nmodule.exports = inner;\n",
        );
        write_file(&root.join("src/cjs-leaf.js"), "exports.leaf = 'ok';\n");

        let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
        let graph = resolver
            .build_graph(&root.join("src/entry.ts"))
            .expect("build graph for format and reexport cases");

        assert_eq!(graph.modules.len(), 5);
        let plain_js = graph
            .modules
            .iter()
            .find(|m| m.path.ends_with("plain.js"))
            .expect("plain.js");
        assert_eq!(plain_js.format, ModuleFormat::Esm);

        let cjs_file = graph
            .modules
            .iter()
            .find(|m| m.path.ends_with("side-effect.cjs"))
            .expect("side-effect.cjs");
        assert_eq!(cjs_file.format, ModuleFormat::Cjs);

        let cjs_leaf = graph
            .modules
            .iter()
            .find(|m| m.path.ends_with("cjs-leaf.js"))
            .expect("cjs-leaf.js");
        assert_eq!(cjs_leaf.format, ModuleFormat::Cjs);
    }

    #[test]
    fn test_scoped_node_modules_and_nested_exports_conditions() {
        let dir = TempDir::new().expect("tempdir");
        let root = dir.path();

        write_file(
            &root.join("node_modules/@acme/ui/package.json"),
            r#"{
  "name": "@acme/ui",
  "exports": {
    ".": {
      "import": {
        "browser": "./esm/browser.mjs",
        "default": "./esm/index.mjs"
      }
    },
    "./button": "./esm/button.js"
  }
}"#,
        );
        write_file(
            &root.join("node_modules/@acme/ui/esm/browser.mjs"),
            "export const ui = 'browser';\n",
        );
        write_file(
            &root.join("node_modules/@acme/ui/esm/button.js"),
            "export const Button = () => 'btn';\n",
        );
        write_file(
            &root.join("src/app.ts"),
            "import { ui } from '@acme/ui';\nimport { Button } from '@acme/ui/button';\nexport { ui, Button };\n",
        );

        let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
        let graph = resolver
            .build_graph(&root.join("src/app.ts"))
            .expect("resolve scoped package with nested exports");

        assert_eq!(graph.modules.len(), 3);
        assert!(
            graph
                .modules
                .iter()
                .any(|m| m.path.ends_with("browser.mjs"))
        );
        assert!(graph.modules.iter().any(|m| m.path.ends_with("button.js")));
    }

    #[test]
    fn test_resolver_edge_cases_cjs_exports_null_wildcard_and_param_defaults() {
        let dir = TempDir::new().expect("tempdir");
        let root = dir.path();

        write_file(
            &root.join("node_modules/null-exports/package.json"),
            r#"{"name": "null-exports", "exports": null, "main": "./lib/index.js"}"#,
        );
        write_file(
            &root.join("node_modules/null-exports/lib/index.js"),
            "Object.defineProperty(exports, 'answer', { value: 42 });\n",
        );
        write_file(
            &root.join("node_modules/wild-pkg/package.json"),
            r#"{
  "name": "wild-pkg",
  "exports": {
    "./a/*": "./dist/short/*.js",
    "./a/*.js": "./dist/*/mod.*.js"
  }
}"#,
        );
        write_file(
            &root.join("node_modules/wild-pkg/dist/foo/mod.foo.js"),
            "export const wild = 'tie-broken';\n",
        );
        write_file(
            &root.join("src/param_dep.js"),
            "Object.assign(exports, { ok: true });\n",
        );
        write_file(
            &root.join("src/entry.tsx"),
            r#"
import { wild } from "wild-pkg/a/foo.js";
const defMod = require("null-exports");
export function load(dep = require("./param_dep")) {
    return [wild, defMod, dep, <>hi</>];
}
"#,
        );

        let resolver = ModuleResolver::new(
            Some(root),
            &BTreeMap::new(),
            &[String::new(), "react".to_string()],
        );
        let graph = resolver
            .build_graph(&root.join("src/entry.tsx"))
            .expect("build graph");

        let entry = &graph.modules[graph.entry_id];
        assert!(
            entry
                .imports
                .iter()
                .any(|e| e.specifier == "react/jsx-runtime" && e.target.is_none())
        );
        assert!(
            entry
                .imports
                .iter()
                .any(|e| e.specifier == "./param_dep" && e.target.is_some())
        );
        assert!(
            graph
                .modules
                .iter()
                .any(|m| m.path.ends_with("mod.foo.js") && m.format == ModuleFormat::Esm)
        );
        assert!(
            graph
                .modules
                .iter()
                .any(|m| m.path.ends_with("lib/index.js") && m.format == ModuleFormat::Cjs)
        );
        assert!(
            graph
                .modules
                .iter()
                .any(|m| m.path.ends_with("param_dep.js") && m.format == ModuleFormat::Cjs)
        );

        let missing_err = resolver
            .build_graph(&root.join("src/nonexistent_entry.ts"))
            .expect_err("missing entry returns Io error");
        assert!(matches!(missing_err, BundlerError::Io(_)));
    }
}
