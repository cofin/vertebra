//! TypeScript `tsconfig.json` JSONC parsing and `paths`/`baseUrl` resolution.

use super::{
    anchor_target, is_relative_specifier, is_safe_relative_subpath, is_within_root,
    match_single_wildcard, probe_module_path, substitute_wildcard,
};
use serde_json::Value;
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::rc::Rc;

pub(super) struct ParsedTsConfig {
    base_dir: PathBuf,
    has_base_url: bool,
    paths: Vec<(String, Vec<String>)>,
}

pub(super) enum CachedTsConfig {
    Missing,
    Invalid,
    Parsed(Rc<ParsedTsConfig>),
}

pub(super) fn load_cached_tsconfig(
    dir: &Path,
    cache: &mut HashMap<PathBuf, CachedTsConfig>,
) -> Option<Option<Rc<ParsedTsConfig>>> {
    if let Some(entry) = cache.get(dir) {
        return match entry {
            CachedTsConfig::Missing => None,
            CachedTsConfig::Invalid => Some(None),
            CachedTsConfig::Parsed(cfg) => Some(Some(Rc::clone(cfg))),
        };
    }

    let tsconfig_path = dir.join("tsconfig.json");
    if !tsconfig_path.is_file() {
        cache.insert(dir.to_path_buf(), CachedTsConfig::Missing);
        return None;
    }

    let parsed = parse_tsconfig(&tsconfig_path, dir);
    match parsed {
        Some(cfg) => {
            let rc = Rc::new(cfg);
            cache.insert(dir.to_path_buf(), CachedTsConfig::Parsed(Rc::clone(&rc)));
            Some(Some(rc))
        }
        None => {
            cache.insert(dir.to_path_buf(), CachedTsConfig::Invalid);
            Some(None)
        }
    }
}

fn parse_tsconfig(tsconfig_path: &Path, tsconfig_dir: &Path) -> Option<ParsedTsConfig> {
    let raw = fs::read_to_string(tsconfig_path).ok()?;
    let cleaned = strip_jsonc(&raw);
    let parsed: Value = serde_json::from_str(&cleaned).ok()?;
    let compiler_options = parsed.get("compilerOptions")?.as_object()?;

    let base_url = compiler_options.get("baseUrl").and_then(Value::as_str);
    let base_dir = match base_url {
        Some(base) => tsconfig_dir.join(base),
        None => tsconfig_dir.to_path_buf(),
    };

    let mut paths = Vec::new();
    if let Some(paths_map) = compiler_options.get("paths").and_then(Value::as_object) {
        for (pattern, targets_val) in paths_map {
            if let Some(targets) = targets_val.as_array() {
                let target_strs: Vec<String> = targets
                    .iter()
                    .filter_map(Value::as_str)
                    .map(ToString::to_string)
                    .collect();
                paths.push((pattern.clone(), target_strs));
            }
        }
    }

    Some(ParsedTsConfig {
        base_dir,
        has_base_url: base_url.is_some(),
        paths,
    })
}

pub(super) fn resolve_from_parsed_tsconfig(
    config: &ParsedTsConfig,
    specifier: &str,
    project_root: Option<&Path>,
) -> Option<PathBuf> {
    if !config.paths.is_empty() {
        let mut matches: Vec<((usize, usize), &str, &[String])> = Vec::new();
        for (pattern, targets) in &config.paths {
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
            if !captured.is_empty() && !is_safe_relative_subpath(captured) {
                continue;
            }
            for target_str in targets {
                let substituted = if target_str.contains('*') {
                    substitute_wildcard(target_str, captured)
                } else {
                    target_str.clone()
                };
                let candidate = anchor_target(&config.base_dir, &substituted);
                if let Some(found) = probe_module_path(&candidate)
                    && project_root.is_none_or(|root| is_within_root(&found, root))
                {
                    return Some(found);
                }
            }
        }
    }

    if config.has_base_url
        && !is_relative_specifier(specifier)
        && !Path::new(specifier).is_absolute()
        && is_safe_relative_subpath(specifier)
        && let Some(found) = probe_module_path(&config.base_dir.join(specifier))
        && project_root.is_none_or(|root| is_within_root(&found, root))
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
