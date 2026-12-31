use super::*;
use crate::resolver::ModuleResolver;
use oxc_sourcemap::SourceMap as ParsedSourceMap;
use rquickjs::{CatchResultExt, Context, Module, Object, Runtime};
use std::collections::BTreeMap;
use std::fs;
use tempfile::TempDir;

fn eval_bundle_exports(code: &str) -> rquickjs::Result<serde_json::Value> {
    let rt = Runtime::new()?;
    let ctx = Context::full(&rt)?;
    ctx.with(|ctx| {
        let module = Module::declare(ctx.clone(), "bundle.mjs", code.as_bytes())
            .catch(&ctx)
            .map_err(|_| rquickjs::Error::Unknown)?;
        let (module, promise) = module
            .eval()
            .catch(&ctx)
            .map_err(|_| rquickjs::Error::Unknown)?;
        let _ = promise.finish::<rquickjs::Value<'_>>().catch(&ctx);
        let ns: Object<'_> = module
            .namespace()
            .catch(&ctx)
            .map_err(|_| rquickjs::Error::Unknown)?;
        let json_str: String = ctx
            .json_stringify(ns)?
            .map(|s| s.to_string())
            .transpose()?
            .unwrap_or_else(|| "{}".to_string());
        Ok(serde_json::from_str(&json_str).unwrap_or(serde_json::Value::Null))
    })
}

#[test]
fn test_link_multifile_esm_reexports_and_scope_isolation() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path();
    fs::create_dir_all(root.join("src")).unwrap();

    fs::write(
        root.join("src/leaf.ts"),
        "const helper: string = 'leaf-helper';\n\
         export const leafVal: number = 10;\n\
         export function getLeaf(): string { return helper; }\n\
         export default function leafDefault(): string { return 'def-leaf'; }\n",
    )
    .unwrap();

    fs::write(
        root.join("src/barrel.ts"),
        "export { leafVal as renamedLeaf, getLeaf } from './leaf';\n\
         export * from './leaf';\n\
         export * as leafNs from './leaf';\n",
    )
    .unwrap();

    fs::write(
        root.join("src/entry.ts"),
        "import leafDefault, { renamedLeaf, getLeaf, leafVal, leafNs } from './barrel';\n\
         import directDefault from './leaf';\n\
         const helper: string = 'entry-helper';\n\
         export const summary = {\n\
           renamedLeaf,\n\
           leafVal,\n\
           leafHelper: getLeaf(),\n\
           entryHelper: helper,\n\
           directDefault: directDefault(),\n\
           nsVal: leafNs.leafVal,\n\
           hasBarrelDefault: typeof leafDefault,\n\
         };\n\
         export * from './barrel';\n",
    )
    .unwrap();

    let allocator = Allocator::default();
    let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
    let mut graph = resolver
        .build_graph(&allocator, &root.join("src/entry.ts"))
        .unwrap();
    let linked = link_module_graph(&allocator, &mut graph, false, "es2022", false, root).unwrap();

    assert!(!linked.code.contains("from './"));
    assert!(!linked.code.contains("from \"./"));
    assert_eq!(linked.bundled_paths.len(), 3);

    let result = eval_bundle_exports(&linked.code).expect("eval bundle");

    assert_eq!(result["summary"]["renamedLeaf"], 10);
    assert_eq!(result["summary"]["leafVal"], 10);
    assert_eq!(result["summary"]["leafHelper"], "leaf-helper");
    assert_eq!(result["summary"]["entryHelper"], "entry-helper");
    assert_eq!(result["summary"]["directDefault"], "def-leaf");
    assert_eq!(result["summary"]["nsVal"], 10);
    assert_eq!(result["renamedLeaf"], 10);
    assert_eq!(result["leafVal"], 10);
}

#[test]
fn test_link_mixed_esm_cjs_and_json() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path();
    fs::create_dir_all(root.join("src")).unwrap();

    fs::write(
        root.join("src/cjs_fn.cjs"),
        "const base = require('./data.json');\n\
         module.exports = function(n) { return n + base.offset; };\n",
    )
    .unwrap();

    fs::write(
        root.join("src/cjs_obj.cjs"),
        "exports.label = 'cjs-ok';\nexports.count = 7;\n",
    )
    .unwrap();

    fs::write(
        root.join("src/data.json"),
        "{\"offset\": 5, \"name\": \"vertebra\"}\n",
    )
    .unwrap();

    fs::write(
        root.join("src/entry.ts"),
        "import addOffset from './cjs_fn.cjs';\n\
         import { label, count } from './cjs_obj.cjs';\n\
         import data from './data.json';\n\
         export const out = { sum: addOffset(3), label, count, name: data.name };\n",
    )
    .unwrap();

    let allocator = Allocator::default();
    let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
    let mut graph = resolver
        .build_graph(&allocator, &root.join("src/entry.ts"))
        .unwrap();
    let linked = link_module_graph(&allocator, &mut graph, false, "es2022", false, root).unwrap();

    let result = eval_bundle_exports(&linked.code).unwrap();
    assert_eq!(result["out"]["sum"], 8);
    assert_eq!(result["out"]["label"], "cjs-ok");
    assert_eq!(result["out"]["count"], 7);
    assert_eq!(result["out"]["name"], "vertebra");
}

#[test]
fn test_link_external_specifier_passthrough() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path();
    fs::create_dir_all(root.join("src")).unwrap();

    fs::write(
        root.join("src/local.ts"),
        "export const localVal: number = 42;\n",
    )
    .unwrap();

    fs::write(
        root.join("src/entry.ts"),
        "import React, { useState } from 'react';\n\
         import { localVal } from './local';\n\
         export const view = [React, useState, localVal];\n",
    )
    .unwrap();

    let external = vec!["react".to_string()];
    let allocator = Allocator::default();
    let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &external);
    let mut graph = resolver
        .build_graph(&allocator, &root.join("src/entry.ts"))
        .unwrap();
    let linked = link_module_graph(&allocator, &mut graph, false, "es2022", false, root).unwrap();

    assert!(
        linked
            .code
            .contains("import * as __vtb_ext_0 from \"react\";")
    );
    assert!(!linked.code.contains("./local"));
    assert!(linked.code.contains("42"));
}

#[test]
fn test_link_combined_sourcemap_unminified_and_minified() {
    let tmp = TempDir::new().unwrap();
    let canonical_root = tmp.path().canonicalize().unwrap();
    let root = canonical_root.as_path();
    fs::create_dir_all(root.join("src")).unwrap();

    fs::write(
        root.join("src/helper.ts"),
        "export function computeSecretToken(x: number): number {\n\
           const multiplied: number = x * 3;\n\
           return multiplied + 1;\n\
         }\n",
    )
    .unwrap();

    fs::write(
        root.join("src/entry.ts"),
        "import { computeSecretToken } from './helper';\n\
         export const tokenValue: number = computeSecretToken(10);\n",
    )
    .unwrap();

    let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);

    for minify in [false, true] {
        let allocator = Allocator::default();
        let mut graph = resolver
            .build_graph(&allocator, &root.join("src/entry.ts"))
            .unwrap();
        assert!(graph.modules.iter().all(|m| m.program.is_some()));
        let linked =
            link_module_graph(&allocator, &mut graph, minify, "es2022", true, root).unwrap();
        assert!(graph.modules.iter().all(|m| m.program.is_none()));
        let map_json = linked.sourcemap.as_deref().expect("sourcemap emitted");
        let parsed = ParsedSourceMap::from_json_string(map_json).expect("valid sourcemap JSON");

        let sources: Vec<&str> = parsed.get_sources().flatten().collect();
        assert!(
            sources.contains(&"src/helper.ts"),
            "missing src/helper.ts in sources (minify={minify}): {sources:?}"
        );
        assert!(
            sources.contains(&"src/entry.ts"),
            "missing src/entry.ts in sources (minify={minify}): {sources:?}"
        );

        let lines: Vec<&str> = linked.code.lines().collect();
        let helper_line_idx = lines
            .iter()
            .position(|line| line.contains("multiplied"))
            .expect("helper variable line in generated bundle")
            as u32;

        let helper_col = lines[helper_line_idx as usize]
            .find("multiplied")
            .expect("multiplied token on helper line") as u32;

        let lookup = parsed.generate_lookup_table();
        let token = parsed
            .lookup_token(&lookup, helper_line_idx, helper_col)
            .expect("token lookup for helper line");
        let src_id = token.get_source_id().expect("token has source_id");
        assert_eq!(
            parsed.get_source(src_id),
            Some("src/helper.ts"),
            "mapped token must point back to src/helper.ts (minify={minify})"
        );
        assert_eq!(token.get_src_line(), 1);
    }
}

#[test]
fn test_tsx_jsx_automatic_runtime_external_and_local_quickjs() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path();
    fs::create_dir_all(root.join("src")).unwrap();
    fs::write(
        root.join("src/App.tsx"),
        "export const App = () => <div className=\"hi\">hello</div>;\n",
    )
    .unwrap();

    let ext_allocator = Allocator::default();
    let ext_resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &["react".to_string()]);
    let mut ext_graph = ext_resolver
        .build_graph(&ext_allocator, &root.join("src/App.tsx"))
        .unwrap();
    let ext_linked =
        link_module_graph(&ext_allocator, &mut ext_graph, false, "es2022", false, root).unwrap();
    assert!(
        ext_linked
            .code
            .contains("import * as __vtb_ext_0 from \"react/jsx-runtime\";"),
        "expected external react/jsx-runtime import in:\n{}",
        ext_linked.code
    );
    assert!(
        ext_linked.code.contains("__vtb_ext_0.jsx"),
        "expected _jsx rewritten to __vtb_ext_0.jsx in:\n{}",
        ext_linked.code
    );

    fs::create_dir_all(root.join("node_modules/react")).unwrap();
    fs::write(
        root.join("node_modules/react/package.json"),
        r#"{"name":"react","exports":{"./jsx-runtime":"./jsx-runtime.js"}}"#,
    )
    .unwrap();
    fs::write(
        root.join("node_modules/react/jsx-runtime.js"),
        "export function jsx(type, props) { return { type, props }; }\n\
         export const jsxs = jsx;\n\
         export const Fragment = 'Fragment';\n",
    )
    .unwrap();

    fs::write(
        root.join("src/entry.tsx"),
        "import { App } from './App';\nexport const rendered = App();\n",
    )
    .unwrap();

    let local_allocator = Allocator::default();
    let local_resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
    let mut local_graph = local_resolver
        .build_graph(&local_allocator, &root.join("src/entry.tsx"))
        .unwrap();
    let local_linked = link_module_graph(
        &local_allocator,
        &mut local_graph,
        false,
        "es2022",
        false,
        root,
    )
    .unwrap();
    let result = eval_bundle_exports(&local_linked.code).expect("eval tsx with mock runtime");
    assert_eq!(result["rendered"]["type"], "div");
    assert_eq!(result["rendered"]["props"]["className"], "hi");
    assert_eq!(result["rendered"]["props"]["children"], "hello");
}

#[test]
fn test_unresolved_specifier_fails_loudly_in_linker() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path();
    let entry_path = root.join("src/entry.ts");
    let allocator = Allocator::default();
    let mut graph = ModuleGraph {
        entry_id: 0,
        modules: vec![ModuleNode {
            id: 0,
            path: entry_path,
            source: "import { x } from './dropped';\nexport const y = x;\n",
            asset_bytes: None,
            format: ModuleFormat::Esm,
            imports: Vec::new(),
            program: None,
        }],
    };

    let err = match link_module_graph(&allocator, &mut graph, false, "es2022", false, root) {
        Ok(_) => panic!("missing edge_map specifier must fail loudly"),
        Err(e) => e,
    };
    let msg = err.to_string();
    assert!(matches!(err, BundlerError::Transform(_)));
    assert!(msg.contains("./dropped"), "missing specifier in: {msg}");
    assert!(msg.contains("entry.ts"), "missing module path in: {msg}");
}

#[test]
fn test_dynamic_import_resolves_bundled_module_in_quickjs() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path();
    fs::create_dir_all(root.join("src")).unwrap();
    fs::write(
        root.join("src/lazy.ts"),
        "export const value = 99;\nexport default function greet(name: string) { return `hi ${name}`; }\n",
    )
    .unwrap();
    fs::write(
        root.join("src/entry.ts"),
        "export async function loadLazy() {\n\
           const mod = await import('./lazy');\n\
           return { value: mod.value, msg: mod.default('quickjs') };\n\
         }\n",
    )
    .unwrap();

    let allocator = Allocator::default();
    let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
    let mut graph = resolver
        .build_graph(&allocator, &root.join("src/entry.ts"))
        .unwrap();
    let linked = link_module_graph(&allocator, &mut graph, false, "es2022", false, root).unwrap();

    assert!(linked.code.contains("Promise.resolve().then"));
    let rt = Runtime::new().unwrap();
    let ctx = Context::full(&rt).unwrap();
    let result: serde_json::Value = ctx
        .with(|ctx| {
            let module = Module::declare(ctx.clone(), "bundle.mjs", linked.code.as_bytes())
                .catch(&ctx)
                .map_err(|e| panic!("declare error: {e:?}"))
                .unwrap();
            let (module, promise) = module.eval().catch(&ctx).unwrap();
            let _ = promise.finish::<rquickjs::Value<'_>>().catch(&ctx);
            let ns: Object<'_> = module.namespace().catch(&ctx).unwrap();
            let load_fn: rquickjs::Function<'_> = ns.get("loadLazy").unwrap();
            let call_promise: rquickjs::Promise = load_fn.call(()).unwrap();
            let resolved: rquickjs::Value<'_> = call_promise.finish().catch(&ctx).unwrap();
            let json_str: String = ctx
                .json_stringify(resolved)
                .unwrap()
                .unwrap()
                .to_string()
                .unwrap();
            Ok::<_, rquickjs::Error>(serde_json::from_str(&json_str).unwrap())
        })
        .unwrap();
    assert_eq!(result["value"], 99);
    assert_eq!(result["msg"], "hi quickjs");
}

#[test]
fn test_export_star_before_explicit_override_executes_without_redefine_error() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path();
    fs::create_dir_all(root.join("src")).unwrap();
    fs::write(
        root.join("src/base.ts"),
        "export const foo = 'from-base';\nexport const bar = 'from-base-bar';\n",
    )
    .unwrap();
    fs::write(
        root.join("src/mid.ts"),
        "export * from './base';\nexport const foo = 'override';\n",
    )
    .unwrap();
    fs::write(
        root.join("src/entry.ts"),
        "import { foo as midFoo, bar } from './mid';\n\
         export * from './base';\n\
         export const localOverride = midFoo;\n\
         export const keptBar = bar;\n\
         export const foo = 'entry-override';\n",
    )
    .unwrap();

    let allocator = Allocator::default();
    let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
    let mut graph = resolver
        .build_graph(&allocator, &root.join("src/entry.ts"))
        .unwrap();
    let linked = link_module_graph(&allocator, &mut graph, false, "es2022", false, root).unwrap();

    assert!(linked.code.contains("configurable: true"));
    let result = eval_bundle_exports(&linked.code).expect("eval export * override");
    assert_eq!(result["localOverride"], "override");
    assert_eq!(result["keptBar"], "from-base-bar");
    assert_eq!(result["foo"], "entry-override");
    assert_eq!(result["bar"], "from-base-bar");
}

#[test]
fn test_cyclic_esm_and_mutable_live_bindings_with_shadowing_in_quickjs() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path();
    fs::create_dir_all(root.join("src")).unwrap();
    fs::write(
        root.join("src/a.ts"),
        "import { bFn, count, inc } from './b';\n\
         export function aFn() { return 7; }\n\
         export const fromB = bFn();\n\
         const before = count;\n\
         inc();\n\
         const after = count;\n\
         const shorthandObj = { count };\n\
         const memberHolder = { count: 999 };\n\
         const shadowedParam = (count: number) => ({ count });\n\
         function shadowedVar() { if (true) { var count = 55; } return count; }\n\
         function shadowedLet() { let count = 66; return count; }\n\
         function shadowedCatch() { try { throw new Error('x'); } catch (count) { return typeof count; } }\n\
         export const report = {\n\
           before,\n\
           after,\n\
           shorthandCount: shorthandObj.count,\n\
           memberProp: memberHolder.count,\n\
           shadowParam: shadowedParam(11).count,\n\
           shadowVar: shadowedVar(),\n\
           shadowLet: shadowedLet(),\n\
           shadowCatch: shadowedCatch(),\n\
         };\n\
         export { count as liveCount };\n",
    )
    .unwrap();
    fs::write(
        root.join("src/b.ts"),
        "import { aFn } from './a';\n\
         export let count = 0;\n\
         export function inc() { count += 1; }\n\
         export function bFn() { return aFn() * 2; }\n",
    )
    .unwrap();

    let allocator = Allocator::default();
    let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
    let mut graph = resolver
        .build_graph(&allocator, &root.join("src/a.ts"))
        .unwrap();
    let linked = link_module_graph(&allocator, &mut graph, false, "es2022", false, root).unwrap();

    let result = eval_bundle_exports(&linked.code).expect("eval cyclic live bindings");
    assert_eq!(result["fromB"], 14);
    assert_eq!(result["report"]["before"], 0);
    assert_eq!(result["report"]["after"], 1);
    assert_eq!(result["report"]["shorthandCount"], 1);
    assert_eq!(result["report"]["memberProp"], 999);
    assert_eq!(result["report"]["shadowParam"], 11);
    assert_eq!(result["report"]["shadowVar"], 55);
    assert_eq!(result["report"]["shadowLet"], 66);
    assert_eq!(result["report"]["shadowCatch"], "object");
    assert_eq!(result["liveCount"], 1);
}

#[test]
fn test_transitive_export_all_external_eval_export_cjs_define_property_and_json_separators() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path();
    fs::create_dir_all(root.join("src")).unwrap();

    fs::write(root.join("src/ext_barrel.ts"), "export * from 'ext-pkg';\n").unwrap();
    fs::write(
        root.join("src/side.ts"),
        "export const sideLoaded = true;\n",
    )
    .unwrap();
    fs::write(
        root.join("src/entry_ext.ts"),
        "import './side';\nexport * from './ext_barrel';\n",
    )
    .unwrap();

    let ext_allocator = Allocator::default();
    let ext_resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &["ext-pkg".to_string()]);
    let mut ext_graph = ext_resolver
        .build_graph(&ext_allocator, &root.join("src/entry_ext.ts"))
        .unwrap();
    let ext_linked =
        link_module_graph(&ext_allocator, &mut ext_graph, false, "es2022", false, root).unwrap();
    assert!(
        ext_linked.code.contains("export * from \"ext-pkg\";"),
        "missing transitive export * from ext-pkg:\n{}",
        ext_linked.code
    );
    assert!(
        !ext_linked
            .code
            .contains("var __vtb_imp_0 = __vtb_require(1);\n__vtb_imp_0;"),
        "side-effect import must not emit dead temp var:\n{}",
        ext_linked.code
    );

    fs::write(
        root.join("src/cjs_define.js"),
        "Object.defineProperty(exports, 'answer', { value: 42, enumerable: true });\n",
    )
    .unwrap();
    fs::write(
        root.join("src/sep.json"),
        "{\"text\": \"a\u{2028}b\u{2029}c\"}\n",
    )
    .unwrap();
    fs::write(
        root.join("src/main.ts"),
        "import { answer } from './cjs_define.js';\n\
         import sep from './sep.json';\n\
         function runEval() { return answer; }\n\
         export { runEval as eval };\n\
         export const out = { answer, textLen: sep.text.length, hasSep: sep.text.includes('\\u2028') && sep.text.includes('\\u2029') };\n",
    )
    .unwrap();

    let allocator = Allocator::default();
    let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
    let mut graph = resolver
        .build_graph(&allocator, &root.join("src/main.ts"))
        .unwrap();
    let linked = link_module_graph(&allocator, &mut graph, false, "es2022", false, root).unwrap();

    assert!(!linked.code.contains('\u{2028}'));
    assert!(!linked.code.contains('\u{2029}'));
    assert!(linked.code.contains("\\u2028"));
    assert!(linked.code.contains("\\u2029"));
    assert!(linked.code.contains("as \"eval\""));

    let result = eval_bundle_exports(&linked.code).expect("eval cjs/eval/json bundle");
    assert_eq!(result["out"]["answer"], 42);
    assert_eq!(result["out"]["textLen"], 5);
    assert_eq!(result["out"]["hasSep"], true);
}

#[test]
fn test_importing_object_does_not_rewrite_synthetic_define_property() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path();
    fs::create_dir_all(root.join("src")).unwrap();

    fs::write(
        root.join("src/custom_object.ts"),
        "export const Object = { tag: 'custom-object' };\n",
    )
    .unwrap();
    fs::write(
        root.join("src/entry.ts"),
        "import { Object } from './custom_object';\n\
         export { Object };\n\
         export const tag = Object.tag;\n",
    )
    .unwrap();

    let allocator = Allocator::default();
    let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
    let mut graph = resolver
        .build_graph(&allocator, &root.join("src/entry.ts"))
        .unwrap();
    let linked = link_module_graph(&allocator, &mut graph, false, "es2022", false, root).unwrap();

    assert!(
        !linked.code.contains("__vtb_imp_0.Object.defineProperty"),
        "synthetic Object.defineProperty must not be rewritten:\n{}",
        linked.code
    );
    assert!(linked.code.contains("__vtb_def_prop(__vtb_exports"));

    let result = eval_bundle_exports(&linked.code).expect("eval importing Object");
    assert_eq!(result["Object"]["tag"], "custom-object");
    assert_eq!(result["tag"], "custom-object");
}

#[test]
fn test_esm_use_strict_and_indirect_call_this_is_undefined() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path();
    fs::create_dir_all(root.join("src")).unwrap();

    fs::write(
        root.join("src/receiver.js"),
        "export function getThisType() { return typeof this; }\n\
         export function tagThis(parts) { return typeof this + ':' + parts[0]; }\n",
    )
    .unwrap();
    fs::write(
        root.join("src/entry.js"),
        "import { getThisType, tagThis } from './receiver.js';\n\
         import * as ns from './receiver.js';\n\
         function localStrict() { return typeof this; }\n\
         export const directCallThis = getThisType();\n\
         export const parenCallThis = (getThisType)();\n\
         export const optionalCallThis = getThisType?.();\n\
         export const taggedCallThis = tagThis`ok`;\n\
         export const nsCallThis = ns.getThisType();\n\
         export const localStrictThis = localStrict();\n",
    )
    .unwrap();

    let allocator = Allocator::default();
    let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
    let mut graph = resolver
        .build_graph(&allocator, &root.join("src/entry.js"))
        .unwrap();
    let linked = link_module_graph(&allocator, &mut graph, false, "es2022", false, root).unwrap();

    assert!(
        linked.code.contains("\"use strict\";"),
        "ESM wrapper must emit use strict:\n{}",
        linked.code
    );
    assert!(
        linked.code.contains("(0, __vtb_imp_0.getThisType)()"),
        "direct live-bound call must be indirected:\n{}",
        linked.code
    );

    let result = eval_bundle_exports(&linked.code).expect("eval strict and indirect call");
    assert_eq!(result["directCallThis"], "undefined");
    assert_eq!(result["parenCallThis"], "undefined");
    assert_eq!(result["optionalCallThis"], "undefined");
    assert_eq!(result["taggedCallThis"], "undefined:ok");
    assert_eq!(result["nsCallThis"], "object");
    assert_eq!(result["localStrictThis"], "undefined");
}

#[test]
fn test_cjs_require_parameter_is_named_require() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path();
    fs::create_dir_all(root.join("src")).unwrap();

    fs::write(root.join("src/dep.cjs"), "module.exports = { v: 9 };\n").unwrap();
    fs::write(
        root.join("src/check.cjs"),
        "const dep = require('./dep.cjs');\n\
         module.exports = { requireType: typeof require, depVal: dep.v };\n",
    )
    .unwrap();
    fs::write(
        root.join("src/entry.ts"),
        "import check from './check.cjs';\nexport const out = check;\n",
    )
    .unwrap();

    let allocator = Allocator::default();
    let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
    let mut graph = resolver
        .build_graph(&allocator, &root.join("src/entry.ts"))
        .unwrap();
    let linked = link_module_graph(&allocator, &mut graph, false, "es2022", false, root).unwrap();

    assert!(
        linked
            .code
            .contains("function(module, exports, require) {\n"),
        "CJS wrapper must name 3rd parameter require:\n{}",
        linked.code
    );

    let result = eval_bundle_exports(&linked.code).expect("eval cjs require typeof");
    assert_eq!(result["out"]["requireType"], "function");
    assert_eq!(result["out"]["depVal"], 9);
}

#[test]
fn test_entry_exporting_vtb_runtime_names_avoids_collision() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path();
    fs::create_dir_all(root.join("src")).unwrap();

    fs::write(
        root.join("src/entry.ts"),
        "export const __vtb_entry = 'custom-entry';\n\
         const customRequire = 'custom-require';\n\
         export { customRequire as __vtb_require };\n\
         export const __vtb_modules = 'custom-modules';\n\
         export const __vtb_exp_0 = 'custom-exp-0';\n\
         export const normal = 7;\n",
    )
    .unwrap();

    let allocator = Allocator::default();
    let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
    let mut graph = resolver
        .build_graph(&allocator, &root.join("src/entry.ts"))
        .unwrap();
    let linked = link_module_graph(&allocator, &mut graph, false, "es2022", false, root).unwrap();

    assert!(
        !linked.code.contains("export const __vtb_entry ="),
        "entry export must not collide with var __vtb_entry:\n{}",
        linked.code
    );
    assert!(linked.code.contains("as __vtb_entry }"));
    assert!(linked.code.contains("as __vtb_require }"));
    assert!(linked.code.contains("as __vtb_modules }"));
    assert!(linked.code.contains("as __vtb_exp_0 }"));

    let result = eval_bundle_exports(&linked.code).expect("eval __vtb_* entry exports");
    assert_eq!(result["__vtb_entry"], "custom-entry");
    assert_eq!(result["__vtb_require"], "custom-require");
    assert_eq!(result["__vtb_modules"], "custom-modules");
    assert_eq!(result["__vtb_exp_0"], "custom-exp-0");
    assert_eq!(result["normal"], 7);
}
