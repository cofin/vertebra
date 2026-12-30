//! Package resolution (`node_modules`, `package.json`, and module format classification).

use super::exports::{OrderedJsonValue, resolve_exports_field};
use super::{
    ModuleFormat, is_safe_relative_subpath, probe_canonical_within_root, probe_module_path,
    probe_within_root,
};
use rustc_hash::FxHashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::rc::Rc;

pub(super) enum CachedPackageJson {
    Missing,
    Invalid,
    Parsed(Rc<OrderedJsonValue>),
}

fn load_cached_package_json(
    dir: &Path,
    cache: &mut FxHashMap<PathBuf, CachedPackageJson>,
) -> Option<Option<Rc<OrderedJsonValue>>> {
    if let Some(entry) = cache.get(dir) {
        return match entry {
            CachedPackageJson::Missing => None,
            CachedPackageJson::Invalid => Some(None),
            CachedPackageJson::Parsed(val) => Some(Some(Rc::clone(val))),
        };
    }

    let pkg_json_path = dir.join("package.json");
    if !pkg_json_path.is_file() {
        cache.insert(dir.to_path_buf(), CachedPackageJson::Missing);
        return None;
    }

    if let Ok(raw) = fs::read_to_string(&pkg_json_path)
        && let Ok(val) = serde_json::from_str::<OrderedJsonValue>(&raw)
    {
        let rc = Rc::new(val);
        cache.insert(dir.to_path_buf(), CachedPackageJson::Parsed(Rc::clone(&rc)));
        return Some(Some(rc));
    }

    cache.insert(dir.to_path_buf(), CachedPackageJson::Invalid);
    Some(None)
}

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

pub(super) fn resolve_package_entry(
    pkg_dir: &Path,
    subpath: Option<&str>,
    package_cache: &mut FxHashMap<PathBuf, CachedPackageJson>,
) -> Option<PathBuf> {
    let canonical_pkg_dir = pkg_dir.canonicalize().ok()?;

    if let Some(sub) = subpath
        && !sub.is_empty()
        && !is_safe_relative_subpath(sub)
    {
        return None;
    }

    if let Some(Some(val)) = load_cached_package_json(&canonical_pkg_dir, package_cache) {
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

    probe_module_path(pkg_dir)
        .filter(|found| probe_canonical_within_root(found, &canonical_pkg_dir))
}

pub(super) fn classify_js_format(
    path: &Path,
    project_root: Option<&Path>,
    has_esm_syntax: bool,
    has_cjs_syntax: bool,
    package_cache: &mut FxHashMap<PathBuf, CachedPackageJson>,
) -> ModuleFormat {
    let pkg_type = nearest_package_type(path, project_root, package_cache);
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

fn nearest_package_type(
    path: &Path,
    project_root: Option<&Path>,
    package_cache: &mut FxHashMap<PathBuf, CachedPackageJson>,
) -> Option<String> {
    let mut cursor = path.parent();
    while let Some(dir) = cursor {
        if let Some(parsed_opt) = load_cached_package_json(dir, package_cache) {
            return parsed_opt.and_then(|val| {
                val.get("type")
                    .and_then(OrderedJsonValue::as_str)
                    .map(ToString::to_string)
            });
        }
        if project_root == Some(dir) {
            break;
        }
        cursor = dir.parent();
    }
    None
}
