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

    let allocator = Allocator::default();
    let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &["react".to_string()]);
    let graph = resolver
        .build_graph(&allocator, &root.join("src/entry.ts"))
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

    let allocator = Allocator::default();
    let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
    let graph = resolver
        .build_graph(&allocator, &root.join("src/app.ts"))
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

    let allocator = Allocator::default();
    let graph = resolver
        .build_graph(&allocator, &root.join("src/entry.tsx"))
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

    let allocator = Allocator::default();
    let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
    let graph = resolver
        .build_graph(&allocator, &root.join("packages/app/src/index.ts"))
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

    let allocator = Allocator::default();
    let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
    let graph = resolver
        .build_graph(&allocator, &root.join("src/a.ts"))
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

    let allocator = Allocator::default();
    let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
    let err = resolver
        .build_graph(&allocator, &entry)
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

    let allocator = Allocator::default();
    let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
    let graph = resolver
        .build_graph(&allocator, &root.join("src/entry.ts"))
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

    let allocator = Allocator::default();
    let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
    let graph = resolver
        .build_graph(&allocator, &root.join("src/app.ts"))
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

    let allocator = Allocator::default();
    let resolver = ModuleResolver::new(
        Some(root),
        &BTreeMap::new(),
        &[String::new(), "react".to_string()],
    );
    let graph = resolver
        .build_graph(&allocator, &root.join("src/entry.tsx"))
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
        .build_graph(&allocator, &root.join("src/nonexistent_entry.ts"))
        .expect_err("missing entry returns Io error");
    assert!(matches!(missing_err, BundlerError::Io(_)));
}

#[test]
fn test_package_entry_rejects_parent_traversal_leading_slash_and_symlink_escape() {
    let dir = TempDir::new().expect("tempdir");
    let root = dir.path();

    let outside = root.join("secret.js");
    write_file(&outside, "export const secret = 'leaked';\n");

    let project = root.join("project");
    let entry = project.join("src/index.ts");
    write_file(&entry, "export const ok = 1;\n");

    write_file(
        &project.join("node_modules/dotdot-exports/package.json"),
        r#"{"name": "dotdot-exports", "exports": {".": "../../../secret.js"}}"#,
    );
    write_file(
        &project.join("node_modules/dotdot-main/package.json"),
        r#"{"name": "dotdot-main", "main": "../../../secret.js"}"#,
    );
    write_file(
        &project.join("node_modules/abs-exports/package.json"),
        &format!(
            r#"{{"name": "abs-exports", "exports": {{".": "{}"}}}}"#,
            outside.to_string_lossy().replace('\\', "\\\\")
        ),
    );
    write_file(
        &project.join("node_modules/abs-main/package.json"),
        &format!(
            r#"{{"name": "abs-main", "main": "{}"}}"#,
            outside.to_string_lossy().replace('\\', "\\\\")
        ),
    );
    write_file(
        &project.join("node_modules/bare-sub/package.json"),
        r#"{"name": "bare-sub"}"#,
    );

    #[cfg(unix)]
    {
        let symlink_pkg = project.join("node_modules/symlink-pkg");
        write_file(
            &symlink_pkg.join("package.json"),
            r#"{"name": "symlink-pkg", "exports": {".": "./escaped.js"}}"#,
        );
        std::os::unix::fs::symlink(&outside, symlink_pkg.join("escaped.js"))
            .expect("create symlink");
    }

    let resolver = ModuleResolver::new(Some(&project), &BTreeMap::new(), &[]);

    assert!(
        resolver
            .resolve_specifier(&entry, "dotdot-exports")
            .is_err()
    );
    assert!(resolver.resolve_specifier(&entry, "dotdot-main").is_err());
    assert!(resolver.resolve_specifier(&entry, "abs-exports").is_err());
    assert!(resolver.resolve_specifier(&entry, "abs-main").is_err());
    assert!(
        resolver
            .resolve_specifier(&entry, "bare-sub/../../../secret.js")
            .is_err()
    );
    assert!(
        resolver
            .resolve_specifier(&entry, &outside.to_string_lossy())
            .is_err()
    );

    #[cfg(unix)]
    assert!(resolver.resolve_specifier(&entry, "symlink-pkg").is_err());

    let inside_abs = project.join("src/local.ts");
    write_file(&inside_abs, "export const local = 1;\n");
    let resolved_inside = resolver
        .resolve_specifier(&entry, &inside_abs.to_string_lossy())
        .expect("absolute specifier inside project_root succeeds")
        .expect("non-external");
    assert_eq!(resolved_inside, inside_abs.canonicalize().unwrap());
}

#[test]
fn test_node_modules_walk_stops_at_project_root() {
    let dir = TempDir::new().expect("tempdir");
    let outer = dir.path();

    write_file(
        &outer.join("node_modules/parent-only-pkg/package.json"),
        r#"{"name": "parent-only-pkg", "main": "./index.js"}"#,
    );
    write_file(
        &outer.join("node_modules/parent-only-pkg/index.js"),
        "export const leaked = true;\n",
    );

    let project = outer.join("project");
    let entry = project.join("src/index.ts");
    write_file(&entry, "import { leaked } from 'parent-only-pkg';\n");

    let resolver = ModuleResolver::new(Some(&project), &BTreeMap::new(), &[]);
    assert!(
        resolver
            .resolve_specifier(&entry, "parent-only-pkg")
            .is_err(),
        "node_modules lookup must stop at project_root"
    );
}

#[test]
fn test_alias_wildcard_traversal_and_root_escape_rejected() {
    let dir = TempDir::new().expect("tempdir");
    let outer = dir.path();

    let outside = outer.join("outside.ts");
    write_file(&outside, "export const secret = 1;\n");

    let project = outer.join("project");
    let entry = project.join("src/index.ts");
    write_file(&entry, "export const x = 1;\n");
    write_file(&project.join("src/ok.ts"), "export const ok = 1;\n");

    let mut aliases = BTreeMap::new();
    aliases.insert("@/*".to_string(), "src/*".to_string());
    aliases.insert("exact-outside".to_string(), "../outside.ts".to_string());

    let resolver = ModuleResolver::new(Some(&project), &aliases, &[]);

    assert!(resolver.resolve_specifier(&entry, "@/ok").is_ok());
    assert!(
        resolver
            .resolve_specifier(&entry, "@/../../outside")
            .is_err(),
        "wildcard capture with .. must be rejected"
    );
    assert!(
        resolver.resolve_specifier(&entry, "exact-outside").is_err(),
        "alias target outside project_root must be rejected"
    );

    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&outside, project.join("src/linked.ts"))
            .expect("create symlink");
        assert!(
            resolver.resolve_specifier(&entry, "@/linked").is_err(),
            "alias resolving through symlink outside project_root must be rejected"
        );
    }
}

#[test]
fn test_exports_condition_respects_package_definition_order() {
    let dir = TempDir::new().expect("tempdir");
    let root = dir.path();

    write_file(
        &root.join("node_modules/browser-first/package.json"),
        r#"{
  "name": "browser-first",
  "exports": {
    ".": {
      "browser": "./dist/browser.js",
      "import": "./dist/esm.mjs",
      "default": "./dist/default.js"
    }
  }
}"#,
    );
    write_file(
        &root.join("node_modules/browser-first/dist/browser.js"),
        "export const env = 'browser';\n",
    );
    write_file(
        &root.join("node_modules/browser-first/dist/esm.mjs"),
        "export const env = 'import';\n",
    );
    write_file(
        &root.join("node_modules/browser-first/dist/default.js"),
        "export const env = 'default';\n",
    );

    write_file(
        &root.join("node_modules/import-first/package.json"),
        r#"{
  "name": "import-first",
  "exports": {
    ".": {
      "node": "./dist/node.js",
      "import": "./dist/esm.mjs",
      "browser": "./dist/browser.js"
    }
  }
}"#,
    );
    write_file(
        &root.join("node_modules/import-first/dist/node.js"),
        "export const env = 'node';\n",
    );
    write_file(
        &root.join("node_modules/import-first/dist/esm.mjs"),
        "export const env = 'import';\n",
    );
    write_file(
        &root.join("node_modules/import-first/dist/browser.js"),
        "export const env = 'browser';\n",
    );

    let entry = root.join("src/index.ts");
    write_file(&entry, "export const x = 1;\n");

    let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);

    let browser_resolved = resolver
        .resolve_specifier(&entry, "browser-first")
        .expect("resolve browser-first")
        .expect("non-external");
    assert!(
        browser_resolved.ends_with("dist/browser.js"),
        "expected browser condition first, got {}",
        browser_resolved.display()
    );

    let import_resolved = resolver
        .resolve_specifier(&entry, "import-first")
        .expect("resolve import-first")
        .expect("non-external");
    assert!(
        import_resolved.ends_with("dist/esm.mjs"),
        "expected import condition after skipping unsupported node condition, got {}",
        import_resolved.display()
    );
}

#[test]
fn test_tsconfig_and_package_caches_are_per_build_and_isolated() {
    let dir = TempDir::new().expect("tempdir");
    let root = dir.path();

    write_file(
        &root.join("tsconfig.json"),
        r#"{"compilerOptions": {"baseUrl": ".", "paths": {"@/*": ["src/v1/*"]}}}"#,
    );
    write_file(&root.join("src/v1/mod.ts"), "export const v = 1;\n");
    write_file(&root.join("src/v2/mod.ts"), "export const v = 2;\n");

    write_file(
        &root.join("node_modules/cached-pkg/package.json"),
        r#"{"name": "cached-pkg", "main": "./v1.js"}"#,
    );
    write_file(
        &root.join("node_modules/cached-pkg/v1.js"),
        "export const p = 1;\n",
    );
    write_file(
        &root.join("node_modules/cached-pkg/v2.js"),
        "export const p = 2;\n",
    );

    let entry = root.join("src/entry.ts");
    write_file(&entry, "export const x = 1;\n");

    let resolver_build1 = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
    let ts_v1 = resolver_build1
        .resolve_specifier(&entry, "@/mod")
        .expect("resolve tsconfig v1")
        .expect("non-external");
    assert!(ts_v1.ends_with("src/v1/mod.ts"));

    let pkg_v1 = resolver_build1
        .resolve_specifier(&entry, "cached-pkg")
        .expect("resolve pkg v1")
        .expect("non-external");
    assert!(pkg_v1.ends_with("v1.js"));

    // Mutate config files on disk mid-build: same resolver serves cached entries.
    write_file(
        &root.join("tsconfig.json"),
        r#"{"compilerOptions": {"baseUrl": ".", "paths": {"@/*": ["src/v2/*"]}}}"#,
    );
    write_file(
        &root.join("node_modules/cached-pkg/package.json"),
        r#"{"name": "cached-pkg", "main": "./v2.js"}"#,
    );

    let ts_cached = resolver_build1
        .resolve_specifier(&entry, "@/mod")
        .expect("resolve tsconfig cached")
        .expect("non-external");
    assert!(ts_cached.ends_with("src/v1/mod.ts"));

    let pkg_cached = resolver_build1
        .resolve_specifier(&entry, "cached-pkg")
        .expect("resolve pkg cached")
        .expect("non-external");
    assert!(pkg_cached.ends_with("v1.js"));

    // A fresh ModuleResolver (next build) reads updated config files without staleness.
    let resolver_build2 = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
    let ts_v2 = resolver_build2
        .resolve_specifier(&entry, "@/mod")
        .expect("resolve tsconfig v2")
        .expect("non-external");
    assert!(ts_v2.ends_with("src/v2/mod.ts"));

    let pkg_v2 = resolver_build2
        .resolve_specifier(&entry, "cached-pkg")
        .expect("resolve pkg v2")
        .expect("non-external");
    assert!(pkg_v2.ends_with("v2.js"));
}
