//! ESM/CJS AST lowering and require/dynamic-import rewriting.

use super::ModuleExportSummary;
use super::helpers::{
    collect_binding_names, into_expression, make_default_interop_call, make_dynamic_import_promise,
    make_esmodule_marker, make_export_expr_getter_stmt, make_export_star_call,
    make_export_value_assign_stmt, make_external_default_expr, make_ident_ref, make_prop_access,
    make_require_call, make_require_call_named, make_var_stmt, module_export_name_str,
};
use super::live_bindings::{LiveBinding, LiveBindingRewriter};
use crate::errors::{BundlerError, Result};
use crate::resolver::ModuleFormat;
use oxc_allocator::{Allocator, ArenaVec, TakeIn};
use oxc_ast::ast::{
    CallExpression, Declaration, ExportDefaultDeclarationKind, Expression, FunctionType,
    ImportDeclarationSpecifier, ImportOrExportKind, Program, Statement,
};
use oxc_ast::builder::AstBuilder;
use oxc_ast_visit::{VisitMut, walk_mut};
use oxc_span::{SPAN, Span};
use rustc_hash::FxHashMap;
use smallvec::SmallVec;
use std::path::Path;

struct PendingExportGetter<'a> {
    exported: String,
    return_expr: Expression<'a>,
    rewrite_live: bool,
}

pub(super) fn rewrite_program<'a>(
    allocator: &'a Allocator,
    program: &mut Program<'a>,
    module_path: &Path,
    format: ModuleFormat,
    edge_map: &FxHashMap<&str, Option<usize>>,
    external_map: &FxHashMap<String, usize>,
) -> Result<ModuleExportSummary> {
    let builder = AstBuilder::from_program(allocator, program);
    let require_callee = match format {
        ModuleFormat::Cjs | ModuleFormat::Json | ModuleFormat::Asset => "require",
        ModuleFormat::Esm => "__vtb_require",
    };
    let mut rewriter = RequireRewriter {
        builder: &builder,
        edge_map,
        external_map,
        require_callee,
    };
    rewriter.visit_statements(&mut program.body);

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
    let mut pending_getters: Vec<PendingExportGetter<'a>> = Vec::new();
    let mut import_stmts = ArenaVec::new_in(&builder);
    let mut export_star_stmts = ArenaVec::new_in(&builder);
    let mut body_stmts = ArenaVec::new_in(&builder);
    let mut live_bindings: FxHashMap<&'a str, LiveBinding<'a>> = FxHashMap::default();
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
                                let local_key = allocator.alloc_str(def_spec.local.name.as_str());
                                live_bindings.insert(
                                    local_key,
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
                                let local_key = allocator.alloc_str(named_spec.local.name.as_str());
                                if imported == "default" {
                                    live_bindings.insert(
                                        local_key,
                                        LiveBinding::Default {
                                            dep_var: dep_expr.var_name().to_string(),
                                            is_external: dep_expr.is_external,
                                        },
                                    );
                                } else {
                                    live_bindings.insert(
                                        local_key,
                                        LiveBinding::Named {
                                            dep_var: dep_expr.var_name().to_string(),
                                            imported_name: allocator.alloc_str(imported),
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
                        let mut names: SmallVec<[&str; 8]> = SmallVec::new();
                        for declarator in &var_decl.declarations {
                            collect_binding_names(&declarator.id, &mut names);
                        }
                        for name in names {
                            record_export_name(&mut summary, name);
                            pending_getters.push(PendingExportGetter {
                                exported: name.to_string(),
                                return_expr: make_ident_ref(name, &builder),
                                rewrite_live: false,
                            });
                        }
                        body_stmts.push(Statement::VariableDeclaration(var_decl));
                    }
                    Declaration::FunctionDeclaration(func) => {
                        let fn_name = func.id.as_ref().map(|id| id.name.as_str().to_string());
                        body_stmts.push(Statement::FunctionDeclaration(func));
                        if let Some(name) = fn_name {
                            record_export_name(&mut summary, &name);
                            pending_getters.push(PendingExportGetter {
                                exported: name.clone(),
                                return_expr: make_ident_ref(&name, &builder),
                                rewrite_live: false,
                            });
                        }
                    }
                    Declaration::ClassDeclaration(class) => {
                        let cls_name = class.id.as_ref().map(|id| id.name.as_str().to_string());
                        body_stmts.push(Statement::ClassDeclaration(class));
                        if let Some(name) = cls_name {
                            record_export_name(&mut summary, &name);
                            pending_getters.push(PendingExportGetter {
                                exported: name.clone(),
                                return_expr: make_ident_ref(&name, &builder),
                                rewrite_live: false,
                            });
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
                    pending_getters.push(PendingExportGetter {
                        exported: exported.to_string(),
                        return_expr: make_ident_ref(local, &builder),
                        rewrite_live: true,
                    });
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
                    pending_getters.push(PendingExportGetter {
                        exported: exported.to_string(),
                        return_expr: getter_body,
                        rewrite_live: false,
                    });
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
                    pending_getters.push(PendingExportGetter {
                        exported: exported_name.to_string(),
                        return_expr: dep_expr.expr_clone(&builder),
                        rewrite_live: false,
                    });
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
                            pending_getters.push(PendingExportGetter {
                                exported: "default".to_string(),
                                return_expr: make_ident_ref(&fn_name, &builder),
                                rewrite_live: false,
                            });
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
        for getter in &mut pending_getters {
            if getter.rewrite_live {
                live_rewriter.visit_expression(&mut getter.return_expr);
            }
        }
        live_rewriter.push_scope();
        live_rewriter.pre_scan_function_vars(&body_stmts);
        live_rewriter.pre_scan_block_lexicals(&body_stmts);
        live_rewriter.visit_statements(&mut body_stmts);
        live_rewriter.pop_scope();
    }

    for getter in pending_getters {
        hoisted_export_stmts.push(make_export_expr_getter_stmt(
            &getter.exported,
            getter.return_expr,
            &builder,
        ));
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
    edge_map: &FxHashMap<&str, Option<usize>>,
    external_map: &FxHashMap<String, usize>,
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
    edge_map: &FxHashMap<&str, Option<usize>>,
    external_map: &FxHashMap<String, usize>,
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

struct RequireRewriter<'a, 'b> {
    builder: &'b AstBuilder<'a>,
    edge_map: &'b FxHashMap<&'b str, Option<usize>>,
    external_map: &'b FxHashMap<String, usize>,
    require_callee: &'b str,
}

impl<'a, 'b> RequireRewriter<'a, 'b> {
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
            Some(Some(dep_id)) => Some(make_require_call_named(
                call.span,
                self.require_callee,
                *dep_id,
                self.builder,
            )),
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

impl<'a> VisitMut<'a> for RequireRewriter<'a, '_> {
    fn visit_expression(&mut self, expr: &mut Expression<'a>) {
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
                        self.visit_expression(opts);
                    }
                    return;
                }
                None => {}
            }
        }
        walk_mut::walk_expression(self, expr);
    }
}
