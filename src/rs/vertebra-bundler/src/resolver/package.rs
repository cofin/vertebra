//! Package resolution (`node_modules`, `package.json`, and module format classification).

use super::exports::{OrderedJsonValue, resolve_exports_field};
use super::{
    ModuleFormat, is_safe_relative_subpath, is_within_root, probe_module_path, probe_within_root,
};
use serde_json::Value;
use std::fs;
use std::path::{Path, PathBuf};

pub(super) fn split_bare_specifier(spec: &str) -> Option<(String, Option<String>)> {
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

pub(super) fn resolve_package_entry(pkg_dir: &Path, subpath: Option<&str>) -> Option<PathBuf> {
    let canonical_pkg_dir = pkg_dir.canonicalize().ok()?;

    if let Some(sub) = subpath
        && !sub.is_empty()
        && !is_safe_relative_subpath(sub)
    {
        return None;
    }

    let pkg_json_path = pkg_dir.join("package.json");
    if let Ok(raw) = fs::read_to_string(&pkg_json_path)
        && let Ok(val) = serde_json::from_str::<OrderedJsonValue>(&raw)
    {
        if let Some(exports) = val.get("exports")
            && !exports.is_null()
        {
            let key = match subpath {
                Some(s) if !s.is_empty() => format!("./{s}"),
                _ => ".".to_string(),
            };
            if let Some(rel) = resolve_exports_field(exports, &key)
                && let Some(found) = probe_within_root(pkg_dir, &rel, &canonical_pkg_dir)
            {
                return Some(found);
            }
            return None;
        }

        if let Some(sub) = subpath
            && !sub.is_empty()
        {
            return probe_within_root(pkg_dir, sub, &canonical_pkg_dir);
        }

        for field in ["module", "browser", "main"] {
            if let Some(rel) = val.get(field).and_then(OrderedJsonValue::as_str)
                && let Some(found) = probe_within_root(pkg_dir, rel, &canonical_pkg_dir)
            {
                return Some(found);
            }
        }
    }

    if let Some(sub) = subpath
        && !sub.is_empty()
    {
        return probe_within_root(pkg_dir, sub, &canonical_pkg_dir);
    }

    probe_module_path(pkg_dir).filter(|found| is_within_root(found, &canonical_pkg_dir))
}

pub(super) fn classify_js_format(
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
