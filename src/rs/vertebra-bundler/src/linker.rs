//! ESM/CJS/JSON module-graph linker and combined source map generator.

use crate::errors::{BundlerError, Result};
use crate::resolver::{ModuleFormat, ModuleGraph, ModuleNode};
use oxc_allocator::{Allocator, ArenaBox, ArenaVec, GetAllocator, TakeIn};
use oxc_ast::ast::{
    Argument, ArrayExpressionElement, ArrowFunctionBody, AssignmentOperator, AssignmentTarget,
    AssignmentTargetMaybeDefault, AssignmentTargetProperty, BindingPattern, CallExpression,
    ChainElement, Class, ClassElement, Declaration, ExportDefaultDeclarationKind, Expression,
    ForStatementInit, ForStatementLeft, FormalParameter, FormalParameters, Function, FunctionBody,
    FunctionType, IdentifierName, ImportDeclarationSpecifier, ImportOrExportKind, ModuleExportName,
    NumberBase, ObjectPropertyKind, Program, PropertyKey, PropertyKind, ReturnStatement, Statement,
    SwitchCase, VariableDeclarationKind, VariableDeclarator,
};
use oxc_ast::builder::AstBuilder;
use oxc_codegen::{Codegen, CodegenOptions};
use oxc_parser::Parser;
use oxc_semantic::SemanticBuilder;
use oxc_sourcemap::{ConcatSourceMapBuilder, SourceMap, Token};
use oxc_span::{SPAN, SourceType, Span};
use oxc_transformer::{TransformOptions, Transformer};
use serde_json::Value;
use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::{Component, Path, PathBuf};

pub(crate) struct LinkedBundle {
    pub code: String,
    pub sourcemap: Option<String>,
    #[allow(
        dead_code,
        reason = "Exposed on LinkedBundle for graph consumers and unit test assertions"
    )]
    pub bundled_paths: Vec<PathBuf>,
}

#[derive(Debug, Clone)]
struct ModuleExportSummary {
    named: Vec<String>,
    has_default: bool,
    export_all_internal: Vec<usize>,
    export_all_external: Vec<String>,
}

pub(crate) fn link_module_graph(
    graph: &ModuleGraph,
    minify: bool,
    target: &str,
    sourcemap: bool,
    root_dir: &Path,
) -> Result<LinkedBundle> {
    let transform_options =
        TransformOptions::from_target(target).map_err(BundlerError::Transform)?;
    let canonical_root = root_dir
        .canonicalize()
        .unwrap_or_else(|_| root_dir.to_path_buf());

    let mut external_map: HashMap<String, usize> = HashMap::new();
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
    for (idx, specifier) in external_list.iter().enumerate() {
        let escaped =
            escape_js_line_separators(serde_json::to_string(specifier).map_err(|e| {
                BundlerError::Transform(format!("Invalid external specifier: {e}"))
            })?);
        code.push_str(&format!("import * as __vtb_ext_{idx} from {escaped};\n"));
    }

    code.push_str(
        "var __vtb_modules = {};\n\
         var __vtb_cache = {};\n\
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
    let mut export_summaries: HashMap<usize, ModuleExportSummary> = HashMap::new();
    let mut bundled_paths = Vec::with_capacity(graph.modules.len());

    for module in &graph.modules {
        bundled_paths.push(module.path.clone());
        let rel_posix = relative_posix_path(&canonical_root, &module.path);
        let lowered = lower_module(
            module,
            &external_map,
            &transform_options,
            minify,
            sourcemap,
            &rel_posix,
        )?;
        export_summaries.insert(module.id, lowered.exports);

        let params = match module.format {
            ModuleFormat::Esm => "__vtb_module, __vtb_exports, __vtb_require",
            ModuleFormat::Cjs | ModuleFormat::Json => "module, exports, __vtb_require",
        };
        code.push_str(&format!(
            "__vtb_modules[{}] = function({params}) {{\n",
            module.id
        ));

        let line_offset = code.bytes().filter(|&b| b == b'\n').count() as u32;
        if let Some(map) = lowered.sourcemap {
            owned_maps.push((map, line_offset));
        }

        code.push_str(&lowered.code);
        if !lowered.code.is_empty() && !lowered.code.ends_with('\n') {
            code.push('\n');
        }
        code.push_str("};\n");
    }

    let entry_summary = export_summaries.get(&graph.entry_id);
    let mut entry_named = BTreeSet::new();
    let mut entry_external_stars = BTreeSet::new();
    let mut visited_stars = HashSet::new();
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
        code.push_str(&format!(
            "var __vtb_entry = __vtb_require({});\n",
            graph.entry_id
        ));
        let mut synthetic_idx = 0usize;
        for name in &entry_named {
            if is_valid_js_identifier(name) {
                code.push_str(&format!("export const {name} = __vtb_entry.{name};\n"));
            } else {
                let key_json =
                    escape_js_line_separators(serde_json::to_string(name).map_err(|e| {
                        BundlerError::Transform(format!("Invalid export name '{name}': {e}"))
                    })?);
                let alias = format!("__vtb_exp_{synthetic_idx}");
                synthetic_idx += 1;
                code.push_str(&format!(
                    "const {alias} = __vtb_entry[{key_json}];\nexport {{ {alias} as {key_json} }};\n"
                ));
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
            code.push_str(&format!("export * from {escaped};\n"));
        }
    } else {
        code.push_str(&format!("__vtb_require({});\n", graph.entry_id));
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
        bundled_paths,
    })
}

struct LoweredModule {
    code: String,
    sourcemap: Option<SourceMap<'static>>,
    exports: ModuleExportSummary,
}

fn lower_module(
    module: &ModuleNode,
    external_map: &HashMap<String, usize>,
    transform_options: &TransformOptions,
    minify: bool,
    sourcemap: bool,
    rel_posix: &str,
) -> Result<LoweredModule> {
    if module.format == ModuleFormat::Json {
        let parsed: Value =
            serde_json::from_str(&module.source).map_err(|e| BundlerError::Parse {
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
                vec![Cow::Owned(rel_posix.to_string())],
                vec![Some(Cow::Owned(module.source.clone()))],
                vec![Token::new(0, 0, 0, 0, Some(0), None)].into_boxed_slice(),
                None,
            ))
        } else {
            None
        };
        return Ok(LoweredModule {
            code,
            sourcemap: map,
            exports: ModuleExportSummary {
                named: Vec::new(),
                has_default: false,
                export_all_internal: Vec::new(),
                export_all_external: Vec::new(),
            },
        });
    }

    let edge_map: HashMap<&str, Option<usize>> = module
        .imports
        .iter()
        .map(|edge| (edge.specifier.as_str(), edge.target))
        .collect();

    let allocator = Allocator::default();
    let source_type = SourceType::from_path(&module.path).unwrap_or_else(|_| SourceType::mjs());
    let mut ret = Parser::new(&allocator, &module.source, source_type).parse();
    if !ret.diagnostics.is_empty() {
        return Err(BundlerError::Parse {
            path: module.path.to_string_lossy().into_owned(),
            message: ret
                .diagnostics
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join("; "),
        });
    }

    let semantic_ret = SemanticBuilder::new().build(&ret.program);
    let scoping = semantic_ret.semantic.into_scoping();
    let transform_result = Transformer::new(&allocator, &module.path, transform_options)
        .build_with_scoping(scoping, &mut ret.program);
    if !transform_result.diagnostics.is_empty() {
        let msgs: Vec<String> = transform_result
            .diagnostics
            .iter()
            .map(ToString::to_string)
            .collect();
        return Err(BundlerError::Transform(msgs.join("; ")));
    }

    let exports = rewrite_program(
        &allocator,
        &mut ret.program,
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
        .build(&ret.program);

    Ok(LoweredModule {
        code: codegen.code,
        sourcemap: codegen.map.map(SourceMap::into_owned),
        exports,
    })
}

fn rewrite_program<'a>(
    allocator: &'a Allocator,
    program: &mut Program<'a>,
    module_path: &Path,
    format: ModuleFormat,
    edge_map: &HashMap<&str, Option<usize>>,
    external_map: &HashMap<String, usize>,
) -> Result<ModuleExportSummary> {
    let builder = AstBuilder::new(allocator);
    let rewriter = RequireRewriter {
        builder: &builder,
        edge_map,
        external_map,
    };
    for stmt in &mut program.body {
        rewriter.rewrite_statement(stmt);
    }

    let mut summary = ModuleExportSummary {
        named: Vec::new(),
        has_default: false,
        export_all_internal: Vec::new(),
        export_all_external: Vec::new(),
    };

    if format == ModuleFormat::Cjs {
        return Ok(summary);
    }

    let original_body = std::mem::replace(&mut program.body, ArenaVec::new_in(&builder));
    let mut hoisted_export_stmts = ArenaVec::new_in(&builder);
    let mut import_stmts = ArenaVec::new_in(&builder);
    let mut export_star_stmts = ArenaVec::new_in(&builder);
    let mut body_stmts = ArenaVec::new_in(&builder);
    let mut live_bindings: HashMap<String, LiveBinding> = HashMap::new();
    let mut tmp_counter = 0usize;

    let has_any_esm_export = original_body.iter().any(|s| {
        matches!(
            s,
            Statement::ExportAllDeclaration(_)
                | Statement::ExportDefaultDeclaration(_)
                | Statement::ExportNamedDeclaration(_)
                | Statement::ExportFromDeclaration(_)
                | Statement::ExportDeclaration(_)
        )
    });
    if format == ModuleFormat::Esm || has_any_esm_export {
        hoisted_export_stmts.push(make_esmodule_marker(&builder));
    }

    for mut stmt in original_body {
        match &mut stmt {
            Statement::ImportDeclaration(decl) => {
                if decl.import_kind != ImportOrExportKind::Value {
                    continue;
                }
                let has_value_specifiers = decl.specifiers.as_ref().is_some_and(|specs| {
                    specs.iter().any(|item| match item {
                        ImportDeclarationSpecifier::ImportSpecifier(named) => {
                            named.import_kind == ImportOrExportKind::Value
                        }
                        ImportDeclarationSpecifier::ImportDefaultSpecifier(_)
                        | ImportDeclarationSpecifier::ImportNamespaceSpecifier(_) => true,
                    })
                });
                if !has_value_specifiers
                    && decl
                        .specifiers
                        .as_ref()
                        .is_some_and(|specs| !specs.is_empty())
                {
                    continue;
                }
                let spec = decl.source.value.as_str().unwrap_or_default();
                if !has_value_specifiers {
                    emit_side_effect_import(
                        decl.span,
                        spec,
                        module_path,
                        edge_map,
                        external_map,
                        &builder,
                        &mut import_stmts,
                    )?;
                    continue;
                }
                let dep_expr = resolve_dep_expr(
                    spec,
                    module_path,
                    edge_map,
                    external_map,
                    &builder,
                    &mut tmp_counter,
                    &mut import_stmts,
                )?;
                if let Some(specifiers) = &decl.specifiers {
                    for item in specifiers {
                        match item {
                            ImportDeclarationSpecifier::ImportDefaultSpecifier(def_spec) => {
                                live_bindings.insert(
                                    def_spec.local.name.as_str().to_string(),
                                    LiveBinding::Default {
                                        dep_var: dep_expr.var_name().to_string(),
                                        is_external: dep_expr.is_external,
                                    },
                                );
                            }
                            ImportDeclarationSpecifier::ImportNamespaceSpecifier(ns_spec) => {
                                let local_name = ns_spec.local.name.as_str();
                                import_stmts.push(make_var_stmt(
                                    ns_spec.span,
                                    local_name,
                                    dep_expr.expr_clone(&builder),
                                    &builder,
                                ));
                            }
                            ImportDeclarationSpecifier::ImportSpecifier(named_spec) => {
                                if named_spec.import_kind != ImportOrExportKind::Value {
                                    continue;
                                }
                                let imported = module_export_name_str(&named_spec.imported);
                                let local_name = named_spec.local.name.as_str().to_string();
                                if imported == "default" {
                                    live_bindings.insert(
                                        local_name,
                                        LiveBinding::Default {
                                            dep_var: dep_expr.var_name().to_string(),
                                            is_external: dep_expr.is_external,
                                        },
                                    );
                                } else {
                                    live_bindings.insert(
                                        local_name,
                                        LiveBinding::Named {
                                            dep_var: dep_expr.var_name().to_string(),
                                            imported_name: imported.to_string(),
                                        },
                                    );
                                }
                            }
                        }
                    }
                }
            }
            Statement::ExportDeclaration(decl) => {
                let inner_decl = decl.declaration.take_in(&builder);
                match inner_decl {
                    Declaration::VariableDeclaration(var_decl) => {
                        let mut names = Vec::new();
                        for declarator in &var_decl.declarations {
                            collect_binding_names(&declarator.id, &mut names);
                        }
                        body_stmts.push(Statement::VariableDeclaration(var_decl));
                        for name in names {
                            record_export_name(&mut summary, &name);
                            hoisted_export_stmts
                                .push(make_export_getter_stmt(&name, &name, &builder));
                        }
                    }
                    Declaration::FunctionDeclaration(func) => {
                        let fn_name = func.id.as_ref().map(|id| id.name.as_str().to_string());
                        body_stmts.push(Statement::FunctionDeclaration(func));
                        if let Some(name) = fn_name {
                            record_export_name(&mut summary, &name);
                            hoisted_export_stmts
                                .push(make_export_getter_stmt(&name, &name, &builder));
                        }
                    }
                    Declaration::ClassDeclaration(class) => {
                        let cls_name = class.id.as_ref().map(|id| id.name.as_str().to_string());
                        body_stmts.push(Statement::ClassDeclaration(class));
                        if let Some(name) = cls_name {
                            record_export_name(&mut summary, &name);
                            hoisted_export_stmts
                                .push(make_export_getter_stmt(&name, &name, &builder));
                        }
                    }
                    other => {
                        body_stmts.push(Statement::from(other));
                    }
                }
            }
            Statement::ExportNamedDeclaration(decl) => {
                if decl.export_kind != ImportOrExportKind::Value {
                    continue;
                }
                for spec in &decl.specifiers {
                    if spec.export_kind != ImportOrExportKind::Value {
                        continue;
                    }
                    let local = module_export_name_str(&spec.local);
                    let exported = module_export_name_str(&spec.exported);
                    record_export_name(&mut summary, exported);
                    hoisted_export_stmts.push(make_export_getter_stmt(exported, local, &builder));
                }
            }
            Statement::ExportFromDeclaration(decl) => {
                if decl.export_kind != ImportOrExportKind::Value {
                    continue;
                }
                if !decl.specifiers.is_empty()
                    && decl
                        .specifiers
                        .iter()
                        .all(|item| item.export_kind != ImportOrExportKind::Value)
                {
                    continue;
                }
                let spec = decl.source.value.as_str().unwrap_or_default();
                if decl.specifiers.is_empty() {
                    emit_side_effect_import(
                        decl.span,
                        spec,
                        module_path,
                        edge_map,
                        external_map,
                        &builder,
                        &mut import_stmts,
                    )?;
                    continue;
                }
                let dep_expr = resolve_dep_expr(
                    spec,
                    module_path,
                    edge_map,
                    external_map,
                    &builder,
                    &mut tmp_counter,
                    &mut import_stmts,
                )?;
                for item in &decl.specifiers {
                    if item.export_kind != ImportOrExportKind::Value {
                        continue;
                    }
                    let local = module_export_name_str(&item.local);
                    let exported = module_export_name_str(&item.exported);
                    record_export_name(&mut summary, exported);
                    let getter_body = if local == "default" {
                        if dep_expr.is_external {
                            make_external_default_expr(dep_expr.expr_clone(&builder), &builder)
                        } else {
                            make_default_interop_call(dep_expr.expr_clone(&builder), &builder)
                        }
                    } else {
                        make_prop_access(dep_expr.expr_clone(&builder), local, &builder)
                    };
                    hoisted_export_stmts.push(make_export_expr_getter_stmt(
                        exported,
                        getter_body,
                        &builder,
                    ));
                }
            }
            Statement::ExportAllDeclaration(decl) => {
                if decl.export_kind != ImportOrExportKind::Value {
                    continue;
                }
                let spec = decl.source.value.as_str().unwrap_or_default();
                let dep_expr = resolve_dep_expr(
                    spec,
                    module_path,
                    edge_map,
                    external_map,
                    &builder,
                    &mut tmp_counter,
                    &mut import_stmts,
                )?;
                if let Some(exported) = &decl.exported {
                    let exported_name = module_export_name_str(exported);
                    record_export_name(&mut summary, exported_name);
                    hoisted_export_stmts.push(make_export_expr_getter_stmt(
                        exported_name,
                        dep_expr.expr_clone(&builder),
                        &builder,
                    ));
                } else {
                    match edge_map.get(spec) {
                        Some(Some(dep_id)) => summary.export_all_internal.push(*dep_id),
                        Some(None) => summary.export_all_external.push(spec.to_string()),
                        None => {}
                    }
                    let call = make_export_star_call(dep_expr.expr_clone(&builder), &builder);
                    export_star_stmts.push(Statement::new_expression_statement(
                        decl.span, call, &builder,
                    ));
                }
            }
            Statement::ExportDefaultDeclaration(decl) => {
                summary.has_default = true;
                let span = decl.span;
                let default_decl = decl.declaration.take_in(&builder);
                match default_decl {
                    ExportDefaultDeclarationKind::FunctionDeclaration(mut func) => {
                        if let Some(ref id) = func.id {
                            let fn_name = id.name.as_str().to_string();
                            body_stmts.push(Statement::FunctionDeclaration(func));
                            hoisted_export_stmts
                                .push(make_export_getter_stmt("default", &fn_name, &builder));
                        } else {
                            func.r#type = FunctionType::FunctionExpression;
                            let expr = Expression::FunctionExpression(func);
                            body_stmts
                                .push(make_export_value_assign_stmt("default", expr, &builder));
                        }
                    }
                    ExportDefaultDeclarationKind::ClassDeclaration(mut class) => {
                        if let Some(ref id) = class.id {
                            let cls_name = id.name.as_str().to_string();
                            body_stmts.push(Statement::ClassDeclaration(class));
                            let ident = make_ident_ref(&cls_name, &builder);
                            body_stmts
                                .push(make_export_value_assign_stmt("default", ident, &builder));
                        } else {
                            class.r#type = oxc_ast::ast::ClassType::ClassExpression;
                            let expr = Expression::ClassExpression(class);
                            body_stmts
                                .push(make_export_value_assign_stmt("default", expr, &builder));
                        }
                    }
                    other => {
                        if let Some(expr) = into_expression(other) {
                            body_stmts
                                .push(make_export_value_assign_stmt("default", expr, &builder));
                        } else {
                            let _ = span;
                        }
                    }
                }
            }
            _ => {
                body_stmts.push(stmt);
            }
        }
    }

    if !live_bindings.is_empty() {
        let mut live_rewriter = LiveBindingRewriter::new(&builder, &live_bindings);
        live_rewriter.rewrite_statements(&mut hoisted_export_stmts);
        live_rewriter.push_scope();
        live_rewriter.pre_scan_function_vars(&body_stmts);
        live_rewriter.pre_scan_block_lexicals(&body_stmts);
        live_rewriter.rewrite_statements(&mut body_stmts);
        live_rewriter.pop_scope();
    }

    for s in hoisted_export_stmts {
        program.body.push(s);
    }
    for s in import_stmts {
        program.body.push(s);
    }
    for s in export_star_stmts {
        program.body.push(s);
    }
    for s in body_stmts {
        program.body.push(s);
    }

    Ok(summary)
}

fn into_expression<'a>(kind: ExportDefaultDeclarationKind<'a>) -> Option<Expression<'a>> {
    match kind {
        ExportDefaultDeclarationKind::FunctionDeclaration(_)
        | ExportDefaultDeclarationKind::ClassDeclaration(_)
        | ExportDefaultDeclarationKind::TSInterfaceDeclaration(_) => None,
        _ => Some(kind.into_expression()),
    }
}

enum DepTarget {
    InternalVar(String),
    ExternalVar(String),
}

struct DepExpr {
    target: DepTarget,
    is_external: bool,
}

impl DepExpr {
    fn var_name(&self) -> &str {
        match &self.target {
            DepTarget::InternalVar(name) | DepTarget::ExternalVar(name) => name,
        }
    }

    fn expr_clone<'a>(&self, builder: &AstBuilder<'a>) -> Expression<'a> {
        make_ident_ref(self.var_name(), builder)
    }
}

fn unresolved_specifier_error(specifier: &str, module_path: &Path) -> BundlerError {
    BundlerError::Transform(format!(
        "Unresolved module specifier '{specifier}' in '{}'",
        module_path.display()
    ))
}

fn emit_side_effect_import<'a>(
    span: Span,
    specifier: &str,
    module_path: &Path,
    edge_map: &HashMap<&str, Option<usize>>,
    external_map: &HashMap<String, usize>,
    builder: &AstBuilder<'a>,
    stmts: &mut ArenaVec<'a, Statement<'a>>,
) -> Result<()> {
    match edge_map.get(specifier) {
        Some(Some(dep_id)) => {
            stmts.push(Statement::new_expression_statement(
                span,
                make_require_call(span, *dep_id, builder),
                builder,
            ));
            Ok(())
        }
        Some(None) => {
            if !external_map.contains_key(specifier) {
                return Err(unresolved_specifier_error(specifier, module_path));
            }
            Ok(())
        }
        None => Err(unresolved_specifier_error(specifier, module_path)),
    }
}

fn resolve_dep_expr<'a>(
    specifier: &str,
    module_path: &Path,
    edge_map: &HashMap<&str, Option<usize>>,
    external_map: &HashMap<String, usize>,
    builder: &AstBuilder<'a>,
    tmp_counter: &mut usize,
    stmts: &mut ArenaVec<'a, Statement<'a>>,
) -> Result<DepExpr> {
    match edge_map.get(specifier) {
        Some(Some(dep_id)) => {
            let var_name = format!("__vtb_imp_{}", *tmp_counter);
            *tmp_counter += 1;
            let req_call = make_require_call(SPAN, *dep_id, builder);
            stmts.push(make_var_stmt(SPAN, &var_name, req_call, builder));
            Ok(DepExpr {
                target: DepTarget::InternalVar(var_name),
                is_external: false,
            })
        }
        Some(None) => {
            let ext_idx = external_map
                .get(specifier)
                .copied()
                .ok_or_else(|| unresolved_specifier_error(specifier, module_path))?;
            Ok(DepExpr {
                target: DepTarget::ExternalVar(format!("__vtb_ext_{ext_idx}")),
                is_external: true,
            })
        }
        None => Err(unresolved_specifier_error(specifier, module_path)),
    }
}

fn record_export_name(summary: &mut ModuleExportSummary, name: &str) {
    if name == "default" {
        summary.has_default = true;
    } else if !summary.named.iter().any(|existing| existing == name) {
        summary.named.push(name.to_string());
    }
}

fn collect_transitive_named_exports(
    module_id: usize,
    summaries: &HashMap<usize, ModuleExportSummary>,
    visited: &mut HashSet<usize>,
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

fn collect_binding_names(pattern: &BindingPattern<'_>, out: &mut Vec<String>) {
    match pattern {
        BindingPattern::BindingIdentifier(ident) => {
            out.push(ident.name.as_str().to_string());
        }
        BindingPattern::ObjectPattern(obj) => {
            for prop in &obj.properties {
                collect_binding_names(&prop.value, out);
            }
            if let Some(rest) = &obj.rest {
                collect_binding_names(&rest.argument, out);
            }
        }
        BindingPattern::ArrayPattern(arr) => {
            for elem in arr.elements.iter().flatten() {
                collect_binding_names(elem, out);
            }
            if let Some(rest) = &arr.rest {
                collect_binding_names(&rest.argument, out);
            }
        }
        BindingPattern::AssignmentPattern(assign) => {
            collect_binding_names(&assign.left, out);
        }
    }
}

fn module_export_name_str<'a>(name: &'a ModuleExportName<'a>) -> &'a str {
    match name {
        ModuleExportName::IdentifierName(id) => id.name.as_str(),
        ModuleExportName::IdentifierReference(id) => id.name.as_str(),
        ModuleExportName::StringLiteral(lit) => lit.value.as_str().unwrap_or_default(),
    }
}

fn make_ident_ref<'a>(name: &str, builder: &AstBuilder<'a>) -> Expression<'a> {
    let ident = builder.allocator().alloc_str(name);
    Expression::new_identifier(SPAN, ident, builder)
}

fn make_str_lit<'a>(value: &str, builder: &AstBuilder<'a>) -> Expression<'a> {
    let s = builder.allocator().alloc_str(value);
    Expression::new_string_literal(SPAN, s, None, builder)
}

fn make_require_call<'a>(span: Span, dep_id: usize, builder: &AstBuilder<'a>) -> Expression<'a> {
    let callee = make_ident_ref("__vtb_require", builder);
    let arg = Argument::from(Expression::new_numeric_literal(
        SPAN,
        dep_id as f64,
        None,
        NumberBase::Decimal,
        builder,
    ));
    let args = ArenaVec::from_array_in([arg], builder);
    Expression::new_call_expression(span, callee, None, args, false, builder)
}

fn make_default_interop_call<'a>(
    arg_expr: Expression<'a>,
    builder: &AstBuilder<'a>,
) -> Expression<'a> {
    let callee = make_ident_ref("__vtb_default", builder);
    let args = ArenaVec::from_array_in([Argument::from(arg_expr)], builder);
    Expression::new_call_expression(SPAN, callee, None, args, false, builder)
}

fn make_external_default_expr<'a>(
    ext_expr: Expression<'a>,
    builder: &AstBuilder<'a>,
) -> Expression<'a> {
    make_prop_access(ext_expr, "default", builder)
}

fn make_export_star_call<'a>(
    from_expr: Expression<'a>,
    builder: &AstBuilder<'a>,
) -> Expression<'a> {
    let callee = make_ident_ref("__vtb_export_star", builder);
    let to_expr = make_ident_ref("__vtb_exports", builder);
    let args = ArenaVec::from_array_in(
        [Argument::from(from_expr), Argument::from(to_expr)],
        builder,
    );
    Expression::new_call_expression(SPAN, callee, None, args, false, builder)
}

fn make_prop_access<'a>(
    object: Expression<'a>,
    prop: &str,
    builder: &AstBuilder<'a>,
) -> Expression<'a> {
    if is_valid_js_identifier(prop) {
        let ident = IdentifierName::new(SPAN, builder.allocator().alloc_str(prop), builder);
        Expression::new_static_member_expression(SPAN, object, ident, false, builder)
    } else {
        let key = make_str_lit(prop, builder);
        Expression::new_computed_member_expression(SPAN, object, key, false, builder)
    }
}

fn make_var_stmt<'a>(
    span: Span,
    name: &str,
    init: Expression<'a>,
    builder: &AstBuilder<'a>,
) -> Statement<'a> {
    let binding =
        oxc_ast::ast::BindingIdentifier::new(SPAN, builder.allocator().alloc_str(name), builder);
    let pattern = BindingPattern::BindingIdentifier(ArenaBox::new_in(binding, builder));
    let declarator = VariableDeclarator::new(SPAN, pattern, None, Some(init), false, builder);
    Statement::new_variable_declaration(
        span,
        VariableDeclarationKind::Var,
        ArenaVec::from_array_in([declarator], builder),
        false,
        builder,
    )
}

fn make_esmodule_marker<'a>(builder: &AstBuilder<'a>) -> Statement<'a> {
    let prop_key = PropertyKey::StaticIdentifier(ArenaBox::new_in(
        IdentifierName::new(SPAN, "value", builder),
        builder,
    ));
    let prop = ObjectPropertyKind::ObjectProperty(ArenaBox::new_in(
        oxc_ast::ast::ObjectProperty::new(
            SPAN,
            PropertyKind::Init,
            prop_key,
            Expression::new_boolean_literal(SPAN, true, builder),
            false,
            false,
            false,
            builder,
        ),
        builder,
    ));
    make_define_property_call("__esModule", [prop], builder)
}

fn make_export_getter_stmt<'a>(
    exported: &str,
    local: &str,
    builder: &AstBuilder<'a>,
) -> Statement<'a> {
    let ident = make_ident_ref(local, builder);
    make_export_expr_getter_stmt(exported, ident, builder)
}

fn make_export_expr_getter_stmt<'a>(
    exported: &str,
    return_expr: Expression<'a>,
    builder: &AstBuilder<'a>,
) -> Statement<'a> {
    let enum_prop = ObjectPropertyKind::ObjectProperty(ArenaBox::new_in(
        oxc_ast::ast::ObjectProperty::new(
            SPAN,
            PropertyKind::Init,
            PropertyKey::StaticIdentifier(ArenaBox::new_in(
                IdentifierName::new(SPAN, "enumerable", builder),
                builder,
            )),
            Expression::new_boolean_literal(SPAN, true, builder),
            false,
            false,
            false,
            builder,
        ),
        builder,
    ));

    let config_prop = ObjectPropertyKind::ObjectProperty(ArenaBox::new_in(
        oxc_ast::ast::ObjectProperty::new(
            SPAN,
            PropertyKind::Init,
            PropertyKey::StaticIdentifier(ArenaBox::new_in(
                IdentifierName::new(SPAN, "configurable", builder),
                builder,
            )),
            Expression::new_boolean_literal(SPAN, true, builder),
            false,
            false,
            false,
            builder,
        ),
        builder,
    ));

    let ret_stmt = Statement::ReturnStatement(ArenaBox::new_in(
        ReturnStatement::new(SPAN, Some(return_expr), builder),
        builder,
    ));
    let body = FunctionBody::boxed(
        SPAN,
        ArenaVec::new_in(builder),
        ArenaVec::from_array_in([ret_stmt], builder),
        builder,
    );
    let params = FormalParameters::boxed(
        SPAN,
        oxc_ast::ast::FormalParameterKind::FormalParameter,
        ArenaVec::new_in(builder),
        None::<ArenaBox<'a, oxc_ast::ast::FormalParameterRest<'a>>>,
        builder,
    );
    let getter_fn = Function::boxed(
        SPAN,
        FunctionType::FunctionExpression,
        None,
        false,
        false,
        false,
        None,
        None,
        params,
        None,
        Some(body),
        builder,
    );
    let get_prop = ObjectPropertyKind::ObjectProperty(ArenaBox::new_in(
        oxc_ast::ast::ObjectProperty::new(
            SPAN,
            PropertyKind::Init,
            PropertyKey::StaticIdentifier(ArenaBox::new_in(
                IdentifierName::new(SPAN, "get", builder),
                builder,
            )),
            Expression::FunctionExpression(getter_fn),
            false,
            false,
            false,
            builder,
        ),
        builder,
    ));

    make_define_property_call(exported, [enum_prop, config_prop, get_prop], builder)
}

fn make_define_property_call<'a, const N: usize>(
    prop_name: &str,
    descriptor_props: [ObjectPropertyKind<'a>; N],
    builder: &AstBuilder<'a>,
) -> Statement<'a> {
    let obj_ident = make_ident_ref("Object", builder);
    let callee = make_prop_access(obj_ident, "defineProperty", builder);
    let exports_ident = make_ident_ref("__vtb_exports", builder);
    let key_lit = make_str_lit(prop_name, builder);
    let desc_obj = Expression::new_object_expression(
        SPAN,
        ArenaVec::from_array_in(descriptor_props, builder),
        builder,
    );
    let call = Expression::new_call_expression(
        SPAN,
        callee,
        None,
        ArenaVec::from_array_in(
            [
                Argument::from(exports_ident),
                Argument::from(key_lit),
                Argument::from(desc_obj),
            ],
            builder,
        ),
        false,
        builder,
    );
    Statement::new_expression_statement(SPAN, call, builder)
}

fn make_export_value_assign_stmt<'a>(
    exported: &str,
    value: Expression<'a>,
    builder: &AstBuilder<'a>,
) -> Statement<'a> {
    let exports_ident = make_ident_ref("__vtb_exports", builder);
    let target = if is_valid_js_identifier(exported) || exported == "default" {
        let prop = IdentifierName::new(SPAN, builder.allocator().alloc_str(exported), builder);
        AssignmentTarget::StaticMemberExpression(ArenaBox::new_in(
            oxc_ast::ast::StaticMemberExpression::new(SPAN, exports_ident, prop, false, builder),
            builder,
        ))
    } else {
        let key = make_str_lit(exported, builder);
        AssignmentTarget::ComputedMemberExpression(ArenaBox::new_in(
            oxc_ast::ast::ComputedMemberExpression::new(SPAN, exports_ident, key, false, builder),
            builder,
        ))
    };
    let assign = Expression::new_assignment_expression(
        SPAN,
        AssignmentOperator::Assign,
        target,
        value,
        builder,
    );
    Statement::new_expression_statement(SPAN, assign, builder)
}

struct RequireRewriter<'a, 'b> {
    builder: &'b AstBuilder<'a>,
    edge_map: &'b HashMap<&'b str, Option<usize>>,
    external_map: &'b HashMap<String, usize>,
}

impl<'a, 'b> RequireRewriter<'a, 'b> {
    fn rewrite_statements(&self, stmts: &mut ArenaVec<'a, Statement<'a>>) {
        for stmt in stmts.iter_mut() {
            self.rewrite_statement(stmt);
        }
    }

    fn rewrite_statement(&self, stmt: &mut Statement<'a>) {
        match stmt {
            Statement::BlockStatement(block) => self.rewrite_statements(&mut block.body),
            Statement::DoWhileStatement(s) => {
                self.rewrite_statement(&mut s.body);
                self.rewrite_expression(&mut s.test);
            }
            Statement::ExpressionStatement(s) => self.rewrite_expression(&mut s.expression),
            Statement::ForInStatement(s) => {
                self.rewrite_for_statement_left(&mut s.left);
                self.rewrite_expression(&mut s.right);
                self.rewrite_statement(&mut s.body);
            }
            Statement::ForOfStatement(s) => {
                self.rewrite_for_statement_left(&mut s.left);
                self.rewrite_expression(&mut s.right);
                self.rewrite_statement(&mut s.body);
            }
            Statement::ForStatement(s) => {
                if let Some(init) = &mut s.init {
                    match init {
                        ForStatementInit::VariableDeclaration(v) => {
                            self.rewrite_variable_declaration(v);
                        }
                        _ => {
                            if let Some(expr) = init.as_expression_mut() {
                                self.rewrite_expression(expr);
                            }
                        }
                    }
                }
                if let Some(test) = &mut s.test {
                    self.rewrite_expression(test);
                }
                if let Some(update) = &mut s.update {
                    self.rewrite_expression(update);
                }
                self.rewrite_statement(&mut s.body);
            }
            Statement::IfStatement(s) => {
                self.rewrite_expression(&mut s.test);
                self.rewrite_statement(&mut s.consequent);
                if let Some(alt) = &mut s.alternate {
                    self.rewrite_statement(alt);
                }
            }
            Statement::LabeledStatement(s) => self.rewrite_statement(&mut s.body),
            Statement::ReturnStatement(s) => {
                if let Some(arg) = &mut s.argument {
                    self.rewrite_expression(arg);
                }
            }
            Statement::SwitchStatement(s) => {
                self.rewrite_expression(&mut s.discriminant);
                for case in &mut s.cases {
                    if let Some(test) = &mut case.test {
                        self.rewrite_expression(test);
                    }
                    self.rewrite_statements(&mut case.consequent);
                }
            }
            Statement::ThrowStatement(s) => self.rewrite_expression(&mut s.argument),
            Statement::TryStatement(s) => {
                self.rewrite_statements(&mut s.block.body);
                if let Some(handler) = &mut s.handler {
                    if let Some(param) = &mut handler.param {
                        self.rewrite_binding_pattern(&mut param.pattern);
                    }
                    self.rewrite_statements(&mut handler.body.body);
                }
                if let Some(finalizer) = &mut s.finalizer {
                    self.rewrite_statements(&mut finalizer.body);
                }
            }
            Statement::WhileStatement(s) => {
                self.rewrite_expression(&mut s.test);
                self.rewrite_statement(&mut s.body);
            }
            Statement::WithStatement(s) => {
                self.rewrite_expression(&mut s.object);
                self.rewrite_statement(&mut s.body);
            }
            Statement::VariableDeclaration(v) => self.rewrite_variable_declaration(v),
            Statement::FunctionDeclaration(f) => {
                self.rewrite_formal_parameters(&mut f.params);
                if let Some(body) = &mut f.body {
                    self.rewrite_statements(&mut body.statements);
                }
            }
            Statement::ClassDeclaration(c) => self.rewrite_class(c),
            Statement::ExportDeclaration(d) => self.rewrite_declaration(&mut d.declaration),
            Statement::ExportDefaultDeclaration(d) => match &mut d.declaration {
                ExportDefaultDeclarationKind::FunctionDeclaration(f) => {
                    self.rewrite_formal_parameters(&mut f.params);
                    if let Some(body) = &mut f.body {
                        self.rewrite_statements(&mut body.statements);
                    }
                }
                ExportDefaultDeclarationKind::ClassDeclaration(c) => self.rewrite_class(c),
                _ => {
                    if let Some(expr) = d.declaration.as_expression_mut() {
                        self.rewrite_expression(expr);
                    }
                }
            },
            _ => {}
        }
    }

    fn rewrite_for_statement_left(&self, left: &mut ForStatementLeft<'a>) {
        match left {
            ForStatementLeft::VariableDeclaration(v) => self.rewrite_variable_declaration(v),
            ForStatementLeft::ArrayAssignmentTarget(arr) => {
                for elem in arr.elements.iter_mut().flatten() {
                    self.rewrite_assignment_target_maybe_default(elem);
                }
                if let Some(rest) = &mut arr.rest {
                    self.rewrite_assignment_target(&mut rest.target);
                }
            }
            ForStatementLeft::ObjectAssignmentTarget(obj) => {
                for prop in &mut obj.properties {
                    self.rewrite_assignment_target_property(prop);
                }
                if let Some(rest) = &mut obj.rest {
                    self.rewrite_assignment_target(&mut rest.target);
                }
            }
            ForStatementLeft::StaticMemberExpression(m) => {
                self.rewrite_expression(&mut m.object);
            }
            ForStatementLeft::ComputedMemberExpression(m) => {
                self.rewrite_expression(&mut m.object);
                self.rewrite_expression(&mut m.expression);
            }
            ForStatementLeft::PrivateFieldExpression(m) => {
                self.rewrite_expression(&mut m.object);
            }
            _ => {}
        }
    }

    fn rewrite_declaration(&self, decl: &mut Declaration<'a>) {
        match decl {
            Declaration::VariableDeclaration(v) => self.rewrite_variable_declaration(v),
            Declaration::FunctionDeclaration(f) => {
                self.rewrite_formal_parameters(&mut f.params);
                if let Some(body) = &mut f.body {
                    self.rewrite_statements(&mut body.statements);
                }
            }
            Declaration::ClassDeclaration(c) => self.rewrite_class(c),
            _ => {}
        }
    }

    fn rewrite_variable_declaration(&self, v: &mut oxc_ast::ast::VariableDeclaration<'a>) {
        for declarator in &mut v.declarations {
            self.rewrite_binding_pattern(&mut declarator.id);
            if let Some(init) = &mut declarator.init {
                self.rewrite_expression(init);
            }
        }
    }

    fn rewrite_formal_parameters(&self, params: &mut FormalParameters<'a>) {
        for param in &mut params.items {
            self.rewrite_formal_parameter(param);
        }
        if let Some(rest) = &mut params.rest {
            self.rewrite_binding_pattern(&mut rest.rest.argument);
        }
    }

    fn rewrite_formal_parameter(&self, param: &mut FormalParameter<'a>) {
        self.rewrite_binding_pattern(&mut param.pattern);
        if let Some(init) = &mut param.initializer {
            self.rewrite_expression(init);
        }
    }

    fn rewrite_binding_pattern(&self, pattern: &mut BindingPattern<'a>) {
        match pattern {
            BindingPattern::BindingIdentifier(_) => {}
            BindingPattern::ObjectPattern(obj) => {
                for prop in &mut obj.properties {
                    if prop.computed
                        && let Some(key_expr) = prop.key.as_expression_mut()
                    {
                        self.rewrite_expression(key_expr);
                    }
                    self.rewrite_binding_pattern(&mut prop.value);
                }
                if let Some(rest) = &mut obj.rest {
                    self.rewrite_binding_pattern(&mut rest.argument);
                }
            }
            BindingPattern::ArrayPattern(arr) => {
                for elem in arr.elements.iter_mut().flatten() {
                    self.rewrite_binding_pattern(elem);
                }
                if let Some(rest) = &mut arr.rest {
                    self.rewrite_binding_pattern(&mut rest.argument);
                }
            }
            BindingPattern::AssignmentPattern(assign) => {
                self.rewrite_binding_pattern(&mut assign.left);
                self.rewrite_expression(&mut assign.right);
            }
        }
    }

    fn rewrite_class(&self, class: &mut Class<'a>) {
        if let Some(heritage) = &mut class.heritage {
            self.rewrite_expression(&mut heritage.expression);
        }
        for elem in &mut class.body.body {
            match elem {
                ClassElement::StaticBlock(block) => self.rewrite_statements(&mut block.body),
                ClassElement::MethodDefinition(method) => {
                    if method.computed
                        && let Some(expr) = method.key.as_expression_mut()
                    {
                        self.rewrite_expression(expr);
                    }
                    self.rewrite_formal_parameters(&mut method.value.params);
                    if let Some(body) = &mut method.value.body {
                        self.rewrite_statements(&mut body.statements);
                    }
                }
                ClassElement::PropertyDefinition(prop) => {
                    if prop.computed
                        && let Some(expr) = prop.key.as_expression_mut()
                    {
                        self.rewrite_expression(expr);
                    }
                    if let Some(val) = &mut prop.value {
                        self.rewrite_expression(val);
                    }
                }
                ClassElement::AccessorProperty(acc) => {
                    if acc.computed
                        && let Some(expr) = acc.key.as_expression_mut()
                    {
                        self.rewrite_expression(expr);
                    }
                    if let Some(val) = &mut acc.value {
                        self.rewrite_expression(val);
                    }
                }
                _ => {}
            }
        }
    }

    fn rewrite_expression(&self, expr: &mut Expression<'a>) {
        if let Expression::CallExpression(call) = expr
            && let Some(replacement) = self.try_rewrite_require_call(call)
        {
            *expr = replacement;
            return;
        }
        if let Expression::ImportExpression(import_expr) = expr
            && let Expression::StringLiteral(lit) = import_expr.source.without_parentheses()
            && let Some(specifier) = lit.value.as_str()
        {
            match self.edge_map.get(specifier) {
                Some(Some(dep_id)) => {
                    *expr = make_dynamic_import_promise(import_expr.span, *dep_id, self.builder);
                    return;
                }
                Some(None) => {
                    if let Some(opts) = &mut import_expr.options {
                        self.rewrite_expression(opts);
                    }
                    return;
                }
                None => {}
            }
        }

        match expr {
            Expression::ImportExpression(import_expr) => {
                self.rewrite_expression(&mut import_expr.source);
                if let Some(opts) = &mut import_expr.options {
                    self.rewrite_expression(opts);
                }
            }
            Expression::CallExpression(call) => {
                self.rewrite_expression(&mut call.callee);
                self.rewrite_arguments(&mut call.arguments);
            }
            Expression::NewExpression(new_expr) => {
                self.rewrite_expression(&mut new_expr.callee);
                self.rewrite_arguments(&mut new_expr.arguments);
            }
            Expression::ArrayExpression(arr) => {
                for elem in &mut arr.elements {
                    match elem {
                        ArrayExpressionElement::SpreadElement(spread) => {
                            self.rewrite_expression(&mut spread.argument);
                        }
                        ArrayExpressionElement::Elision(_) => {}
                        _ => {
                            if let Some(inner) = elem.as_expression_mut() {
                                self.rewrite_expression(inner);
                            }
                        }
                    }
                }
            }
            Expression::ObjectExpression(obj) => {
                for prop in &mut obj.properties {
                    match prop {
                        ObjectPropertyKind::ObjectProperty(p) => {
                            if p.computed
                                && let Some(key_expr) = p.key.as_expression_mut()
                            {
                                self.rewrite_expression(key_expr);
                            }
                            self.rewrite_expression(&mut p.value);
                        }
                        ObjectPropertyKind::SpreadProperty(spread) => {
                            self.rewrite_expression(&mut spread.argument);
                        }
                    }
                }
            }
            Expression::ArrowFunctionExpression(arrow) => {
                self.rewrite_formal_parameters(&mut arrow.params);
                match &mut arrow.body {
                    ArrowFunctionBody::FunctionBody(body) => {
                        self.rewrite_statements(&mut body.statements);
                    }
                    body => {
                        if let Some(inner) = body.as_expression_mut() {
                            self.rewrite_expression(inner);
                        }
                    }
                }
            }
            Expression::FunctionExpression(func) => {
                self.rewrite_formal_parameters(&mut func.params);
                if let Some(body) = &mut func.body {
                    self.rewrite_statements(&mut body.statements);
                }
            }
            Expression::ClassExpression(class) => self.rewrite_class(class),
            Expression::AssignmentExpression(assign) => {
                self.rewrite_assignment_target(&mut assign.left);
                self.rewrite_expression(&mut assign.right);
            }
            Expression::AwaitExpression(await_expr) => {
                self.rewrite_expression(&mut await_expr.argument);
            }
            Expression::BinaryExpression(bin) => {
                self.rewrite_expression(&mut bin.left);
                self.rewrite_expression(&mut bin.right);
            }
            Expression::LogicalExpression(log) => {
                self.rewrite_expression(&mut log.left);
                self.rewrite_expression(&mut log.right);
            }
            Expression::ConditionalExpression(cond) => {
                self.rewrite_expression(&mut cond.test);
                self.rewrite_expression(&mut cond.consequent);
                self.rewrite_expression(&mut cond.alternate);
            }
            Expression::ParenthesizedExpression(paren) => {
                self.rewrite_expression(&mut paren.expression);
            }
            Expression::SequenceExpression(seq) => {
                for inner in &mut seq.expressions {
                    self.rewrite_expression(inner);
                }
            }
            Expression::TemplateLiteral(tpl) => {
                for inner in &mut tpl.expressions {
                    self.rewrite_expression(inner);
                }
            }
            Expression::TaggedTemplateExpression(tagged) => {
                self.rewrite_expression(&mut tagged.tag);
                for inner in &mut tagged.quasi.expressions {
                    self.rewrite_expression(inner);
                }
            }
            Expression::UnaryExpression(unary) => self.rewrite_expression(&mut unary.argument),
            Expression::UpdateExpression(update) => match &mut update.argument {
                oxc_ast::ast::SimpleAssignmentTarget::StaticMemberExpression(m) => {
                    self.rewrite_expression(&mut m.object);
                }
                oxc_ast::ast::SimpleAssignmentTarget::ComputedMemberExpression(m) => {
                    self.rewrite_expression(&mut m.object);
                    self.rewrite_expression(&mut m.expression);
                }
                oxc_ast::ast::SimpleAssignmentTarget::PrivateFieldExpression(m) => {
                    self.rewrite_expression(&mut m.object);
                }
                _ => {}
            },
            Expression::YieldExpression(yield_expr) => {
                if let Some(arg) = &mut yield_expr.argument {
                    self.rewrite_expression(arg);
                }
            }
            Expression::ChainExpression(chain) => match &mut chain.expression {
                oxc_ast::ast::ChainElement::CallExpression(call) => {
                    self.rewrite_expression(&mut call.callee);
                    self.rewrite_arguments(&mut call.arguments);
                }
                oxc_ast::ast::ChainElement::ComputedMemberExpression(m) => {
                    self.rewrite_expression(&mut m.object);
                    self.rewrite_expression(&mut m.expression);
                }
                oxc_ast::ast::ChainElement::StaticMemberExpression(m) => {
                    self.rewrite_expression(&mut m.object);
                }
                oxc_ast::ast::ChainElement::PrivateFieldExpression(m) => {
                    self.rewrite_expression(&mut m.object);
                }
                _ => {}
            },
            Expression::StaticMemberExpression(m) => self.rewrite_expression(&mut m.object),
            Expression::ComputedMemberExpression(m) => {
                self.rewrite_expression(&mut m.object);
                self.rewrite_expression(&mut m.expression);
            }
            Expression::PrivateFieldExpression(m) => self.rewrite_expression(&mut m.object),
            _ => {}
        }
    }

    fn rewrite_assignment_target(&self, target: &mut AssignmentTarget<'a>) {
        match target {
            AssignmentTarget::ComputedMemberExpression(m) => {
                self.rewrite_expression(&mut m.object);
                self.rewrite_expression(&mut m.expression);
            }
            AssignmentTarget::StaticMemberExpression(m) => {
                self.rewrite_expression(&mut m.object);
            }
            AssignmentTarget::PrivateFieldExpression(m) => {
                self.rewrite_expression(&mut m.object);
            }
            AssignmentTarget::ArrayAssignmentTarget(arr) => {
                for elem in arr.elements.iter_mut().flatten() {
                    self.rewrite_assignment_target_maybe_default(elem);
                }
                if let Some(rest) = &mut arr.rest {
                    self.rewrite_assignment_target(&mut rest.target);
                }
            }
            AssignmentTarget::ObjectAssignmentTarget(obj) => {
                for prop in &mut obj.properties {
                    self.rewrite_assignment_target_property(prop);
                }
                if let Some(rest) = &mut obj.rest {
                    self.rewrite_assignment_target(&mut rest.target);
                }
            }
            _ => {}
        }
    }

    fn rewrite_assignment_target_maybe_default(
        &self,
        target: &mut AssignmentTargetMaybeDefault<'a>,
    ) {
        match target {
            AssignmentTargetMaybeDefault::AssignmentTargetWithDefault(with_def) => {
                self.rewrite_assignment_target(&mut with_def.binding);
                self.rewrite_expression(&mut with_def.init);
            }
            AssignmentTargetMaybeDefault::ComputedMemberExpression(m) => {
                self.rewrite_expression(&mut m.object);
                self.rewrite_expression(&mut m.expression);
            }
            AssignmentTargetMaybeDefault::StaticMemberExpression(m) => {
                self.rewrite_expression(&mut m.object);
            }
            AssignmentTargetMaybeDefault::PrivateFieldExpression(m) => {
                self.rewrite_expression(&mut m.object);
            }
            AssignmentTargetMaybeDefault::ArrayAssignmentTarget(arr) => {
                for elem in arr.elements.iter_mut().flatten() {
                    self.rewrite_assignment_target_maybe_default(elem);
                }
                if let Some(rest) = &mut arr.rest {
                    self.rewrite_assignment_target(&mut rest.target);
                }
            }
            AssignmentTargetMaybeDefault::ObjectAssignmentTarget(obj) => {
                for prop in &mut obj.properties {
                    self.rewrite_assignment_target_property(prop);
                }
                if let Some(rest) = &mut obj.rest {
                    self.rewrite_assignment_target(&mut rest.target);
                }
            }
            _ => {}
        }
    }

    fn rewrite_assignment_target_property(&self, prop: &mut AssignmentTargetProperty<'a>) {
        match prop {
            AssignmentTargetProperty::AssignmentTargetPropertyIdentifier(ident_prop) => {
                if let Some(init) = &mut ident_prop.init {
                    self.rewrite_expression(init);
                }
            }
            AssignmentTargetProperty::AssignmentTargetPropertyProperty(prop_prop) => {
                if prop_prop.computed
                    && let Some(key_expr) = prop_prop.name.as_expression_mut()
                {
                    self.rewrite_expression(key_expr);
                }
                self.rewrite_assignment_target_maybe_default(&mut prop_prop.binding);
            }
        }
    }

    fn rewrite_arguments(&self, args: &mut ArenaVec<'a, Argument<'a>>) {
        for arg in args.iter_mut() {
            if let Some(expr) = arg.as_expression_mut() {
                self.rewrite_expression(expr);
            } else if let Argument::SpreadElement(spread) = arg {
                self.rewrite_expression(&mut spread.argument);
            }
        }
    }

    fn try_rewrite_require_call(&self, call: &CallExpression<'a>) -> Option<Expression<'a>> {
        let Expression::Identifier(ident) = call.callee.without_parentheses() else {
            return None;
        };
        if ident.name != "require" || call.arguments.len() != 1 {
            return None;
        }
        let arg_expr = call.arguments[0].as_expression()?;
        let Expression::StringLiteral(lit) = arg_expr.without_parentheses() else {
            return None;
        };
        let specifier = lit.value.as_str()?;
        match self.edge_map.get(specifier) {
            Some(Some(dep_id)) => Some(make_require_call(call.span, *dep_id, self.builder)),
            Some(None) => {
                let ext_idx = self.external_map.get(specifier).copied()?;
                Some(make_ident_ref(
                    &format!("__vtb_ext_{ext_idx}"),
                    self.builder,
                ))
            }
            None => None,
        }
    }
}

#[derive(Clone)]
enum LiveBinding {
    Named {
        dep_var: String,
        imported_name: String,
    },
    Default {
        dep_var: String,
        is_external: bool,
    },
}

struct LiveBindingRewriter<'a, 'b> {
    builder: &'b AstBuilder<'a>,
    bindings: &'b HashMap<String, LiveBinding>,
    shadows: HashMap<String, usize>,
    frames: Vec<Vec<String>>,
}

impl<'a, 'b> LiveBindingRewriter<'a, 'b> {
    fn new(builder: &'b AstBuilder<'a>, bindings: &'b HashMap<String, LiveBinding>) -> Self {
        Self {
            builder,
            bindings,
            shadows: HashMap::new(),
            frames: Vec::new(),
        }
    }

    fn push_scope(&mut self) {
        self.frames.push(Vec::new());
    }

    fn pop_scope(&mut self) {
        if let Some(frame) = self.frames.pop() {
            for name in frame {
                if let Some(count) = self.shadows.get_mut(&name) {
                    *count -= 1;
                    if *count == 0 {
                        self.shadows.remove(&name);
                    }
                }
            }
        }
    }

    fn add_shadow(&mut self, name: &str) {
        if !self.bindings.contains_key(name) {
            return;
        }
        if let Some(frame) = self.frames.last_mut() {
            *self.shadows.entry(name.to_string()).or_insert(0) += 1;
            frame.push(name.to_string());
        }
    }

    fn add_pattern_shadows(&mut self, pattern: &BindingPattern<'_>) {
        let mut names = Vec::new();
        collect_binding_names(pattern, &mut names);
        for name in names {
            self.add_shadow(&name);
        }
    }

    fn is_shadowed(&self, name: &str) -> bool {
        self.shadows.contains_key(name)
    }

    fn pre_scan_block_lexicals(&mut self, stmts: &[Statement<'a>]) {
        for stmt in stmts {
            match stmt {
                Statement::VariableDeclaration(v) if v.kind != VariableDeclarationKind::Var => {
                    for declarator in &v.declarations {
                        self.add_pattern_shadows(&declarator.id);
                    }
                }
                Statement::FunctionDeclaration(f) => {
                    if let Some(id) = &f.id {
                        self.add_shadow(id.name.as_str());
                    }
                }
                Statement::ClassDeclaration(c) => {
                    if let Some(id) = &c.id {
                        self.add_shadow(id.name.as_str());
                    }
                }
                _ => {}
            }
        }
    }

    fn pre_scan_switch_lexicals(&mut self, cases: &[SwitchCase<'a>]) {
        for case in cases {
            self.pre_scan_block_lexicals(&case.consequent);
        }
    }

    fn pre_scan_function_vars(&mut self, stmts: &[Statement<'a>]) {
        for stmt in stmts {
            self.pre_scan_stmt_vars(stmt);
        }
    }

    fn pre_scan_stmt_vars(&mut self, stmt: &Statement<'a>) {
        match stmt {
            Statement::VariableDeclaration(v) if v.kind == VariableDeclarationKind::Var => {
                for declarator in &v.declarations {
                    self.add_pattern_shadows(&declarator.id);
                }
            }
            Statement::BlockStatement(block) => self.pre_scan_function_vars(&block.body),
            Statement::IfStatement(s) => {
                self.pre_scan_stmt_vars(&s.consequent);
                if let Some(alt) = &s.alternate {
                    self.pre_scan_stmt_vars(alt);
                }
            }
            Statement::ForStatement(s) => {
                if let Some(ForStatementInit::VariableDeclaration(v)) = &s.init
                    && v.kind == VariableDeclarationKind::Var
                {
                    for declarator in &v.declarations {
                        self.add_pattern_shadows(&declarator.id);
                    }
                }
                self.pre_scan_stmt_vars(&s.body);
            }
            Statement::ForInStatement(s) => {
                if let ForStatementLeft::VariableDeclaration(v) = &s.left
                    && v.kind == VariableDeclarationKind::Var
                {
                    for declarator in &v.declarations {
                        self.add_pattern_shadows(&declarator.id);
                    }
                }
                self.pre_scan_stmt_vars(&s.body);
            }
            Statement::ForOfStatement(s) => {
                if let ForStatementLeft::VariableDeclaration(v) = &s.left
                    && v.kind == VariableDeclarationKind::Var
                {
                    for declarator in &v.declarations {
                        self.add_pattern_shadows(&declarator.id);
                    }
                }
                self.pre_scan_stmt_vars(&s.body);
            }
            Statement::WhileStatement(s) => self.pre_scan_stmt_vars(&s.body),
            Statement::DoWhileStatement(s) => self.pre_scan_stmt_vars(&s.body),
            Statement::LabeledStatement(s) => self.pre_scan_stmt_vars(&s.body),
            Statement::WithStatement(s) => self.pre_scan_stmt_vars(&s.body),
            Statement::SwitchStatement(s) => {
                for case in &s.cases {
                    self.pre_scan_function_vars(&case.consequent);
                }
            }
            Statement::TryStatement(s) => {
                self.pre_scan_function_vars(&s.block.body);
                if let Some(handler) = &s.handler {
                    self.pre_scan_function_vars(&handler.body.body);
                }
                if let Some(finalizer) = &s.finalizer {
                    self.pre_scan_function_vars(&finalizer.body);
                }
            }
            _ => {}
        }
    }

    fn rewrite_statements(&mut self, stmts: &mut ArenaVec<'a, Statement<'a>>) {
        for stmt in stmts.iter_mut() {
            self.rewrite_statement(stmt);
        }
    }

    fn rewrite_statement(&mut self, stmt: &mut Statement<'a>) {
        match stmt {
            Statement::BlockStatement(block) => {
                self.push_scope();
                self.pre_scan_block_lexicals(&block.body);
                self.rewrite_statements(&mut block.body);
                self.pop_scope();
            }
            Statement::DoWhileStatement(s) => {
                self.rewrite_statement(&mut s.body);
                self.rewrite_expression(&mut s.test);
            }
            Statement::ExpressionStatement(s) => self.rewrite_expression(&mut s.expression),
            Statement::ForInStatement(s) => {
                self.rewrite_expression(&mut s.right);
                self.push_scope();
                self.rewrite_for_statement_left(&mut s.left);
                self.rewrite_statement(&mut s.body);
                self.pop_scope();
            }
            Statement::ForOfStatement(s) => {
                self.rewrite_expression(&mut s.right);
                self.push_scope();
                self.rewrite_for_statement_left(&mut s.left);
                self.rewrite_statement(&mut s.body);
                self.pop_scope();
            }
            Statement::ForStatement(s) => {
                self.push_scope();
                if let Some(init) = &mut s.init {
                    match init {
                        ForStatementInit::VariableDeclaration(v) => {
                            if v.kind != VariableDeclarationKind::Var {
                                for declarator in &mut v.declarations {
                                    self.add_pattern_shadows(&declarator.id);
                                }
                            }
                            self.rewrite_variable_declaration(v);
                        }
                        _ => {
                            if let Some(expr) = init.as_expression_mut() {
                                self.rewrite_expression(expr);
                            }
                        }
                    }
                }
                if let Some(test) = &mut s.test {
                    self.rewrite_expression(test);
                }
                if let Some(update) = &mut s.update {
                    self.rewrite_expression(update);
                }
                self.rewrite_statement(&mut s.body);
                self.pop_scope();
            }
            Statement::IfStatement(s) => {
                self.rewrite_expression(&mut s.test);
                self.rewrite_statement(&mut s.consequent);
                if let Some(alt) = &mut s.alternate {
                    self.rewrite_statement(alt);
                }
            }
            Statement::LabeledStatement(s) => self.rewrite_statement(&mut s.body),
            Statement::ReturnStatement(s) => {
                if let Some(arg) = &mut s.argument {
                    self.rewrite_expression(arg);
                }
            }
            Statement::SwitchStatement(s) => {
                self.rewrite_expression(&mut s.discriminant);
                self.push_scope();
                self.pre_scan_switch_lexicals(&s.cases);
                for case in &mut s.cases {
                    if let Some(test) = &mut case.test {
                        self.rewrite_expression(test);
                    }
                    self.rewrite_statements(&mut case.consequent);
                }
                self.pop_scope();
            }
            Statement::ThrowStatement(s) => self.rewrite_expression(&mut s.argument),
            Statement::TryStatement(s) => {
                self.push_scope();
                self.pre_scan_block_lexicals(&s.block.body);
                self.rewrite_statements(&mut s.block.body);
                self.pop_scope();
                if let Some(handler) = &mut s.handler {
                    self.push_scope();
                    if let Some(param) = &mut handler.param {
                        self.rewrite_binding_pattern(&mut param.pattern);
                        self.add_pattern_shadows(&param.pattern);
                    }
                    self.push_scope();
                    self.pre_scan_block_lexicals(&handler.body.body);
                    self.rewrite_statements(&mut handler.body.body);
                    self.pop_scope();
                    self.pop_scope();
                }
                if let Some(finalizer) = &mut s.finalizer {
                    self.push_scope();
                    self.pre_scan_block_lexicals(&finalizer.body);
                    self.rewrite_statements(&mut finalizer.body);
                    self.pop_scope();
                }
            }
            Statement::WhileStatement(s) => {
                self.rewrite_expression(&mut s.test);
                self.rewrite_statement(&mut s.body);
            }
            Statement::WithStatement(s) => {
                self.rewrite_expression(&mut s.object);
                self.rewrite_statement(&mut s.body);
            }
            Statement::VariableDeclaration(v) => self.rewrite_variable_declaration(v),
            Statement::FunctionDeclaration(f) => {
                self.push_scope();
                self.rewrite_formal_parameters(&mut f.params);
                if let Some(body) = &mut f.body {
                    self.push_scope();
                    self.pre_scan_function_vars(&body.statements);
                    self.pre_scan_block_lexicals(&body.statements);
                    self.rewrite_statements(&mut body.statements);
                    self.pop_scope();
                }
                self.pop_scope();
            }
            Statement::ClassDeclaration(c) => self.rewrite_class(c, false),
            _ => {}
        }
    }

    fn rewrite_for_statement_left(&mut self, left: &mut ForStatementLeft<'a>) {
        match left {
            ForStatementLeft::VariableDeclaration(v) => {
                let is_lexical = v.kind != VariableDeclarationKind::Var;
                for declarator in &mut v.declarations {
                    self.rewrite_binding_pattern(&mut declarator.id);
                    if is_lexical {
                        self.add_pattern_shadows(&declarator.id);
                    }
                }
            }
            ForStatementLeft::ArrayAssignmentTarget(arr) => {
                for elem in arr.elements.iter_mut().flatten() {
                    self.rewrite_assignment_target_maybe_default(elem);
                }
                if let Some(rest) = &mut arr.rest {
                    self.rewrite_assignment_target(&mut rest.target);
                }
            }
            ForStatementLeft::ObjectAssignmentTarget(obj) => {
                for prop in &mut obj.properties {
                    self.rewrite_assignment_target_property(prop);
                }
                if let Some(rest) = &mut obj.rest {
                    self.rewrite_assignment_target(&mut rest.target);
                }
            }
            ForStatementLeft::StaticMemberExpression(m) => {
                self.rewrite_expression(&mut m.object);
            }
            ForStatementLeft::ComputedMemberExpression(m) => {
                self.rewrite_expression(&mut m.object);
                self.rewrite_expression(&mut m.expression);
            }
            ForStatementLeft::PrivateFieldExpression(m) => {
                self.rewrite_expression(&mut m.object);
            }
            _ => {}
        }
    }

    fn rewrite_variable_declaration(&mut self, v: &mut oxc_ast::ast::VariableDeclaration<'a>) {
        for declarator in &mut v.declarations {
            self.rewrite_binding_pattern(&mut declarator.id);
            if let Some(init) = &mut declarator.init {
                self.rewrite_expression(init);
            }
        }
    }

    fn rewrite_formal_parameters(&mut self, params: &mut FormalParameters<'a>) {
        for param in &mut params.items {
            self.rewrite_binding_pattern(&mut param.pattern);
            if let Some(init) = &mut param.initializer {
                self.rewrite_expression(init);
            }
            self.add_pattern_shadows(&param.pattern);
        }
        if let Some(rest) = &mut params.rest {
            self.rewrite_binding_pattern(&mut rest.rest.argument);
            self.add_pattern_shadows(&rest.rest.argument);
        }
    }

    fn rewrite_binding_pattern(&mut self, pattern: &mut BindingPattern<'a>) {
        match pattern {
            BindingPattern::BindingIdentifier(_) => {}
            BindingPattern::ObjectPattern(obj) => {
                for prop in &mut obj.properties {
                    if prop.computed
                        && let Some(key_expr) = prop.key.as_expression_mut()
                    {
                        self.rewrite_expression(key_expr);
                    }
                    self.rewrite_binding_pattern(&mut prop.value);
                }
                if let Some(rest) = &mut obj.rest {
                    self.rewrite_binding_pattern(&mut rest.argument);
                }
            }
            BindingPattern::ArrayPattern(arr) => {
                for elem in arr.elements.iter_mut().flatten() {
                    self.rewrite_binding_pattern(elem);
                }
                if let Some(rest) = &mut arr.rest {
                    self.rewrite_binding_pattern(&mut rest.argument);
                }
            }
            BindingPattern::AssignmentPattern(assign) => {
                self.rewrite_binding_pattern(&mut assign.left);
                self.rewrite_expression(&mut assign.right);
            }
        }
    }

    fn rewrite_class(&mut self, class: &mut Class<'a>, is_expression: bool) {
        if let Some(heritage) = &mut class.heritage {
            self.rewrite_expression(&mut heritage.expression);
        }
        self.push_scope();
        if is_expression && let Some(id) = &class.id {
            self.add_shadow(id.name.as_str());
        }
        for elem in &mut class.body.body {
            match elem {
                ClassElement::StaticBlock(block) => {
                    self.push_scope();
                    self.pre_scan_function_vars(&block.body);
                    self.pre_scan_block_lexicals(&block.body);
                    self.rewrite_statements(&mut block.body);
                    self.pop_scope();
                }
                ClassElement::MethodDefinition(method) => {
                    if method.computed
                        && let Some(expr) = method.key.as_expression_mut()
                    {
                        self.rewrite_expression(expr);
                    }
                    self.push_scope();
                    self.rewrite_formal_parameters(&mut method.value.params);
                    if let Some(body) = &mut method.value.body {
                        self.push_scope();
                        self.pre_scan_function_vars(&body.statements);
                        self.pre_scan_block_lexicals(&body.statements);
                        self.rewrite_statements(&mut body.statements);
                        self.pop_scope();
                    }
                    self.pop_scope();
                }
                ClassElement::PropertyDefinition(prop) => {
                    if prop.computed
                        && let Some(expr) = prop.key.as_expression_mut()
                    {
                        self.rewrite_expression(expr);
                    }
                    if let Some(val) = &mut prop.value {
                        self.rewrite_expression(val);
                    }
                }
                ClassElement::AccessorProperty(acc) => {
                    if acc.computed
                        && let Some(expr) = acc.key.as_expression_mut()
                    {
                        self.rewrite_expression(expr);
                    }
                    if let Some(val) = &mut acc.value {
                        self.rewrite_expression(val);
                    }
                }
                _ => {}
            }
        }
        self.pop_scope();
    }

    fn make_live_expr(&self, binding: &LiveBinding) -> Expression<'a> {
        match binding {
            LiveBinding::Named {
                dep_var,
                imported_name,
            } => make_prop_access(
                make_ident_ref(dep_var, self.builder),
                imported_name,
                self.builder,
            ),
            LiveBinding::Default {
                dep_var,
                is_external,
            } => {
                let dep = make_ident_ref(dep_var, self.builder);
                if *is_external {
                    make_external_default_expr(dep, self.builder)
                } else {
                    make_default_interop_call(dep, self.builder)
                }
            }
        }
    }

    fn rewrite_expression(&mut self, expr: &mut Expression<'a>) {
        if let Expression::Identifier(ident) = expr {
            let name = ident.name.as_str();
            if !self.is_shadowed(name)
                && let Some(binding) = self.bindings.get(name)
            {
                *expr = self.make_live_expr(binding);
            }
            return;
        }

        match expr {
            Expression::ImportExpression(import_expr) => {
                self.rewrite_expression(&mut import_expr.source);
                if let Some(opts) = &mut import_expr.options {
                    self.rewrite_expression(opts);
                }
            }
            Expression::CallExpression(call) => {
                self.rewrite_expression(&mut call.callee);
                self.rewrite_arguments(&mut call.arguments);
            }
            Expression::NewExpression(new_expr) => {
                self.rewrite_expression(&mut new_expr.callee);
                self.rewrite_arguments(&mut new_expr.arguments);
            }
            Expression::ArrayExpression(arr) => {
                for elem in &mut arr.elements {
                    match elem {
                        ArrayExpressionElement::SpreadElement(spread) => {
                            self.rewrite_expression(&mut spread.argument);
                        }
                        ArrayExpressionElement::Elision(_) => {}
                        _ => {
                            if let Some(inner) = elem.as_expression_mut() {
                                self.rewrite_expression(inner);
                            }
                        }
                    }
                }
            }
            Expression::ObjectExpression(obj) => {
                for prop in &mut obj.properties {
                    match prop {
                        ObjectPropertyKind::ObjectProperty(p) => {
                            if p.computed
                                && let Some(key_expr) = p.key.as_expression_mut()
                            {
                                self.rewrite_expression(key_expr);
                            }
                            let was_shorthand = p.shorthand;
                            self.rewrite_expression(&mut p.value);
                            if was_shorthand && !matches!(p.value, Expression::Identifier(_)) {
                                p.shorthand = false;
                            }
                        }
                        ObjectPropertyKind::SpreadProperty(spread) => {
                            self.rewrite_expression(&mut spread.argument);
                        }
                    }
                }
            }
            Expression::ArrowFunctionExpression(arrow) => {
                self.push_scope();
                self.rewrite_formal_parameters(&mut arrow.params);
                match &mut arrow.body {
                    ArrowFunctionBody::FunctionBody(body) => {
                        self.push_scope();
                        self.pre_scan_function_vars(&body.statements);
                        self.pre_scan_block_lexicals(&body.statements);
                        self.rewrite_statements(&mut body.statements);
                        self.pop_scope();
                    }
                    body => {
                        if let Some(inner) = body.as_expression_mut() {
                            self.rewrite_expression(inner);
                        }
                    }
                }
                self.pop_scope();
            }
            Expression::FunctionExpression(func) => {
                self.push_scope();
                if let Some(id) = &func.id {
                    self.add_shadow(id.name.as_str());
                }
                self.rewrite_formal_parameters(&mut func.params);
                if let Some(body) = &mut func.body {
                    self.push_scope();
                    self.pre_scan_function_vars(&body.statements);
                    self.pre_scan_block_lexicals(&body.statements);
                    self.rewrite_statements(&mut body.statements);
                    self.pop_scope();
                }
                self.pop_scope();
            }
            Expression::ClassExpression(class) => self.rewrite_class(class, true),
            Expression::AssignmentExpression(assign) => {
                self.rewrite_assignment_target(&mut assign.left);
                self.rewrite_expression(&mut assign.right);
            }
            Expression::AwaitExpression(await_expr) => {
                self.rewrite_expression(&mut await_expr.argument);
            }
            Expression::BinaryExpression(bin) => {
                self.rewrite_expression(&mut bin.left);
                self.rewrite_expression(&mut bin.right);
            }
            Expression::LogicalExpression(log) => {
                self.rewrite_expression(&mut log.left);
                self.rewrite_expression(&mut log.right);
            }
            Expression::ConditionalExpression(cond) => {
                self.rewrite_expression(&mut cond.test);
                self.rewrite_expression(&mut cond.consequent);
                self.rewrite_expression(&mut cond.alternate);
            }
            Expression::ParenthesizedExpression(paren) => {
                self.rewrite_expression(&mut paren.expression);
            }
            Expression::SequenceExpression(seq) => {
                for inner in &mut seq.expressions {
                    self.rewrite_expression(inner);
                }
            }
            Expression::TemplateLiteral(tpl) => {
                for inner in &mut tpl.expressions {
                    self.rewrite_expression(inner);
                }
            }
            Expression::TaggedTemplateExpression(tagged) => {
                self.rewrite_expression(&mut tagged.tag);
                for inner in &mut tagged.quasi.expressions {
                    self.rewrite_expression(inner);
                }
            }
            Expression::UnaryExpression(unary) => self.rewrite_expression(&mut unary.argument),
            Expression::UpdateExpression(update) => match &mut update.argument {
                oxc_ast::ast::SimpleAssignmentTarget::StaticMemberExpression(m) => {
                    self.rewrite_expression(&mut m.object);
                }
                oxc_ast::ast::SimpleAssignmentTarget::ComputedMemberExpression(m) => {
                    self.rewrite_expression(&mut m.object);
                    self.rewrite_expression(&mut m.expression);
                }
                oxc_ast::ast::SimpleAssignmentTarget::PrivateFieldExpression(m) => {
                    self.rewrite_expression(&mut m.object);
                }
                _ => {}
            },
            Expression::YieldExpression(yield_expr) => {
                if let Some(arg) = &mut yield_expr.argument {
                    self.rewrite_expression(arg);
                }
            }
            Expression::ChainExpression(chain) => match &mut chain.expression {
                ChainElement::CallExpression(call) => {
                    self.rewrite_expression(&mut call.callee);
                    self.rewrite_arguments(&mut call.arguments);
                }
                ChainElement::ComputedMemberExpression(m) => {
                    self.rewrite_expression(&mut m.object);
                    self.rewrite_expression(&mut m.expression);
                }
                ChainElement::StaticMemberExpression(m) => {
                    self.rewrite_expression(&mut m.object);
                }
                ChainElement::PrivateFieldExpression(m) => {
                    self.rewrite_expression(&mut m.object);
                }
                _ => {}
            },
            Expression::StaticMemberExpression(m) => self.rewrite_expression(&mut m.object),
            Expression::ComputedMemberExpression(m) => {
                self.rewrite_expression(&mut m.object);
                self.rewrite_expression(&mut m.expression);
            }
            Expression::PrivateFieldExpression(m) => self.rewrite_expression(&mut m.object),
            _ => {}
        }
    }

    fn rewrite_assignment_target(&mut self, target: &mut AssignmentTarget<'a>) {
        match target {
            AssignmentTarget::ComputedMemberExpression(m) => {
                self.rewrite_expression(&mut m.object);
                self.rewrite_expression(&mut m.expression);
            }
            AssignmentTarget::StaticMemberExpression(m) => {
                self.rewrite_expression(&mut m.object);
            }
            AssignmentTarget::PrivateFieldExpression(m) => {
                self.rewrite_expression(&mut m.object);
            }
            AssignmentTarget::ArrayAssignmentTarget(arr) => {
                for elem in arr.elements.iter_mut().flatten() {
                    self.rewrite_assignment_target_maybe_default(elem);
                }
                if let Some(rest) = &mut arr.rest {
                    self.rewrite_assignment_target(&mut rest.target);
                }
            }
            AssignmentTarget::ObjectAssignmentTarget(obj) => {
                for prop in &mut obj.properties {
                    self.rewrite_assignment_target_property(prop);
                }
                if let Some(rest) = &mut obj.rest {
                    self.rewrite_assignment_target(&mut rest.target);
                }
            }
            _ => {}
        }
    }

    fn rewrite_assignment_target_maybe_default(
        &mut self,
        target: &mut AssignmentTargetMaybeDefault<'a>,
    ) {
        match target {
            AssignmentTargetMaybeDefault::AssignmentTargetWithDefault(with_def) => {
                self.rewrite_assignment_target(&mut with_def.binding);
                self.rewrite_expression(&mut with_def.init);
            }
            AssignmentTargetMaybeDefault::ComputedMemberExpression(m) => {
                self.rewrite_expression(&mut m.object);
                self.rewrite_expression(&mut m.expression);
            }
            AssignmentTargetMaybeDefault::StaticMemberExpression(m) => {
                self.rewrite_expression(&mut m.object);
            }
            AssignmentTargetMaybeDefault::PrivateFieldExpression(m) => {
                self.rewrite_expression(&mut m.object);
            }
            AssignmentTargetMaybeDefault::ArrayAssignmentTarget(arr) => {
                for elem in arr.elements.iter_mut().flatten() {
                    self.rewrite_assignment_target_maybe_default(elem);
                }
                if let Some(rest) = &mut arr.rest {
                    self.rewrite_assignment_target(&mut rest.target);
                }
            }
            AssignmentTargetMaybeDefault::ObjectAssignmentTarget(obj) => {
                for prop in &mut obj.properties {
                    self.rewrite_assignment_target_property(prop);
                }
                if let Some(rest) = &mut obj.rest {
                    self.rewrite_assignment_target(&mut rest.target);
                }
            }
            _ => {}
        }
    }

    fn rewrite_assignment_target_property(&mut self, prop: &mut AssignmentTargetProperty<'a>) {
        match prop {
            AssignmentTargetProperty::AssignmentTargetPropertyIdentifier(ident_prop) => {
                if let Some(init) = &mut ident_prop.init {
                    self.rewrite_expression(init);
                }
            }
            AssignmentTargetProperty::AssignmentTargetPropertyProperty(prop_prop) => {
                if prop_prop.computed
                    && let Some(key_expr) = prop_prop.name.as_expression_mut()
                {
                    self.rewrite_expression(key_expr);
                }
                self.rewrite_assignment_target_maybe_default(&mut prop_prop.binding);
            }
        }
    }

    fn rewrite_arguments(&mut self, args: &mut ArenaVec<'a, Argument<'a>>) {
        for arg in args.iter_mut() {
            if let Some(expr) = arg.as_expression_mut() {
                self.rewrite_expression(expr);
            } else if let Argument::SpreadElement(spread) = arg {
                self.rewrite_expression(&mut spread.argument);
            }
        }
    }
}

fn make_dynamic_import_promise<'a>(
    span: Span,
    dep_id: usize,
    builder: &AstBuilder<'a>,
) -> Expression<'a> {
    let promise_ident = make_ident_ref("Promise", builder);
    let resolve_callee = make_prop_access(promise_ident, "resolve", builder);
    let resolved_promise = Expression::new_call_expression(
        SPAN,
        resolve_callee,
        None,
        ArenaVec::new_in(builder),
        false,
        builder,
    );
    let then_callee = make_prop_access(resolved_promise, "then", builder);
    let ret_stmt = Statement::ReturnStatement(ArenaBox::new_in(
        ReturnStatement::new(
            SPAN,
            Some(make_require_call(SPAN, dep_id, builder)),
            builder,
        ),
        builder,
    ));
    let body = FunctionBody::boxed(
        SPAN,
        ArenaVec::new_in(builder),
        ArenaVec::from_array_in([ret_stmt], builder),
        builder,
    );
    let params = FormalParameters::boxed(
        SPAN,
        oxc_ast::ast::FormalParameterKind::FormalParameter,
        ArenaVec::new_in(builder),
        None::<ArenaBox<'a, oxc_ast::ast::FormalParameterRest<'a>>>,
        builder,
    );
    let then_fn = Function::boxed(
        SPAN,
        FunctionType::FunctionExpression,
        None,
        false,
        false,
        false,
        None,
        None,
        params,
        None,
        Some(body),
        builder,
    );
    Expression::new_call_expression(
        span,
        then_callee,
        None,
        ArenaVec::from_array_in(
            [Argument::from(Expression::FunctionExpression(then_fn))],
            builder,
        ),
        false,
        builder,
    )
}

fn escape_js_line_separators(json: String) -> String {
    if json.contains('\u{2028}') || json.contains('\u{2029}') {
        json.replace('\u{2028}', "\\u2028")
            .replace('\u{2029}', "\\u2029")
    } else {
        json
    }
}

pub(crate) fn relative_posix_path(root: &Path, target: &Path) -> String {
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

fn is_valid_js_identifier(name: &str) -> bool {
    if name.is_empty()
        || matches!(
            name,
            "await"
                | "arguments"
                | "break"
                | "case"
                | "catch"
                | "class"
                | "const"
                | "continue"
                | "debugger"
                | "default"
                | "delete"
                | "do"
                | "else"
                | "enum"
                | "eval"
                | "export"
                | "extends"
                | "false"
                | "finally"
                | "for"
                | "function"
                | "if"
                | "import"
                | "in"
                | "instanceof"
                | "new"
                | "null"
                | "return"
                | "super"
                | "switch"
                | "this"
                | "throw"
                | "true"
                | "try"
                | "typeof"
                | "var"
                | "void"
                | "while"
                | "with"
                | "let"
                | "static"
                | "yield"
                | "implements"
                | "interface"
                | "package"
                | "private"
                | "protected"
                | "public"
        )
    {
        return false;
    }
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !(first.is_ascii_alphabetic() || first == '_' || first == '$') {
        return false;
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$')
}

#[cfg(test)]
mod tests {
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

        let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
        let graph = resolver.build_graph(&root.join("src/entry.ts")).unwrap();
        let linked = link_module_graph(&graph, false, "es2022", false, root).unwrap();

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

        let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
        let graph = resolver.build_graph(&root.join("src/entry.ts")).unwrap();
        let linked = link_module_graph(&graph, false, "es2022", false, root).unwrap();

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
        let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &external);
        let graph = resolver.build_graph(&root.join("src/entry.ts")).unwrap();
        let linked = link_module_graph(&graph, false, "es2022", false, root).unwrap();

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
        let root = tmp.path();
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
        let graph = resolver.build_graph(&root.join("src/entry.ts")).unwrap();

        for minify in [false, true] {
            let linked = link_module_graph(&graph, minify, "es2022", true, root).unwrap();
            let map_json = linked.sourcemap.as_deref().expect("sourcemap emitted");
            let parsed = ParsedSourceMap::from_json_string(map_json).expect("valid sourcemap JSON");

            let sources: Vec<&str> = parsed.get_sources().collect();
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

        let ext_resolver =
            ModuleResolver::new(Some(root), &BTreeMap::new(), &["react".to_string()]);
        let ext_graph = ext_resolver.build_graph(&root.join("src/App.tsx")).unwrap();
        let ext_linked = link_module_graph(&ext_graph, false, "es2022", false, root).unwrap();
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

        let local_resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
        let local_graph = local_resolver
            .build_graph(&root.join("src/entry.tsx"))
            .unwrap();
        let local_linked = link_module_graph(&local_graph, false, "es2022", false, root).unwrap();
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
        let graph = ModuleGraph {
            entry_id: 0,
            modules: vec![ModuleNode {
                id: 0,
                path: entry_path,
                source: "import { x } from './dropped';\nexport const y = x;\n".to_string(),
                format: ModuleFormat::Esm,
                imports: Vec::new(),
            }],
        };

        let err = match link_module_graph(&graph, false, "es2022", false, root) {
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

        let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
        let graph = resolver.build_graph(&root.join("src/entry.ts")).unwrap();
        let linked = link_module_graph(&graph, false, "es2022", false, root).unwrap();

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

        let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
        let graph = resolver.build_graph(&root.join("src/entry.ts")).unwrap();
        let linked = link_module_graph(&graph, false, "es2022", false, root).unwrap();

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

        let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
        let graph = resolver.build_graph(&root.join("src/a.ts")).unwrap();
        let linked = link_module_graph(&graph, false, "es2022", false, root).unwrap();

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

        let ext_resolver =
            ModuleResolver::new(Some(root), &BTreeMap::new(), &["ext-pkg".to_string()]);
        let ext_graph = ext_resolver
            .build_graph(&root.join("src/entry_ext.ts"))
            .unwrap();
        let ext_linked = link_module_graph(&ext_graph, false, "es2022", false, root).unwrap();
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

        let resolver = ModuleResolver::new(Some(root), &BTreeMap::new(), &[]);
        let graph = resolver.build_graph(&root.join("src/main.ts")).unwrap();
        let linked = link_module_graph(&graph, false, "es2022", false, root).unwrap();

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
}
