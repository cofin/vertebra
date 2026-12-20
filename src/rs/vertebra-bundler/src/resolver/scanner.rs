//! AST import/require specifier scanner and module format detection.

use super::ModuleFormat;
use super::package::{CachedPackageJson, classify_js_format};
use crate::errors::{BundlerError, Result};
use oxc_allocator::Allocator;
use oxc_ast::ast::{
    CallExpression, ExportAllDeclaration, ExportDeclaration, ExportDefaultDeclaration,
    ExportFromDeclaration, ExportNamedDeclaration, Expression, IdentifierReference,
    ImportDeclaration, ImportDeclarationSpecifier, ImportExpression, ImportOrExportKind,
    JSXElement, JSXFragment, Program, TSType, TSTypeAnnotation,
};
use oxc_ast_visit::{Visit, walk};
use oxc_parser::Parser;
use oxc_span::SourceType;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

pub(super) fn inspect_module<'a>(
    allocator: &'a Allocator,
    path: &Path,
    source: &'a str,
    project_root: Option<&Path>,
    package_cache: &mut HashMap<PathBuf, CachedPackageJson>,
) -> Result<(ModuleFormat, Vec<String>, Option<Program<'a>>)> {
    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        .unwrap_or_default();

    if ext == "json" {
        return Ok((ModuleFormat::Json, Vec::new(), None));
    }

    let source_type = SourceType::from_path(path).unwrap_or_else(|_| SourceType::mjs());
    let ret = Parser::new(allocator, source, source_type).parse();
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
    scanner.visit_program(&ret.program);

    let format = match ext.as_str() {
        "cjs" | "cts" => ModuleFormat::Cjs,
        "mjs" | "mts" | "ts" | "tsx" | "jsx" => ModuleFormat::Esm,
        _ => classify_js_format(
            path,
            project_root,
            scanner.has_esm_syntax,
            scanner.has_cjs_syntax,
            package_cache,
        ),
    };

    Ok((format, scanner.specifiers, Some(ret.program)))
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
}

impl<'a> Visit<'a> for ImportScanner {
    fn visit_import_declaration(&mut self, decl: &ImportDeclaration<'a>) {
        self.has_esm_syntax = true;
        if !is_type_only_import(decl)
            && let Some(spec) = decl.source.value.as_str()
        {
            self.record_specifier(spec);
        }
    }

    fn visit_export_from_declaration(&mut self, decl: &ExportFromDeclaration<'a>) {
        self.has_esm_syntax = true;
        if !is_type_only_export_from(decl)
            && let Some(spec) = decl.source.value.as_str()
        {
            self.record_specifier(spec);
        }
    }

    fn visit_export_all_declaration(&mut self, decl: &ExportAllDeclaration<'a>) {
        self.has_esm_syntax = true;
        if !is_type_only_export_all(decl)
            && let Some(spec) = decl.source.value.as_str()
        {
            self.record_specifier(spec);
        }
    }

    fn visit_export_named_declaration(&mut self, _decl: &ExportNamedDeclaration<'a>) {
        self.has_esm_syntax = true;
    }

    fn visit_export_default_declaration(&mut self, decl: &ExportDefaultDeclaration<'a>) {
        self.has_esm_syntax = true;
        walk::walk_export_default_declaration(self, decl);
    }

    fn visit_export_declaration(&mut self, decl: &ExportDeclaration<'a>) {
        self.has_esm_syntax = true;
        walk::walk_export_declaration(self, decl);
    }

    fn visit_identifier_reference(&mut self, ident: &IdentifierReference<'a>) {
        if matches!(ident.name.as_str(), "exports" | "module") {
            self.has_cjs_syntax = true;
        }
    }

    fn visit_import_expression(&mut self, import_expr: &ImportExpression<'a>) {
        if let Expression::StringLiteral(lit) = import_expr.source.without_parentheses() {
            if let Some(spec) = lit.value.as_str() {
                self.record_specifier(spec);
            }
            if let Some(opts) = &import_expr.options {
                self.visit_expression(opts);
            }
            return;
        }
        walk::walk_import_expression(self, import_expr);
    }

    fn visit_call_expression(&mut self, call: &CallExpression<'a>) {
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
        walk::walk_call_expression(self, call);
    }

    fn visit_jsx_element(&mut self, elem: &JSXElement<'a>) {
        self.record_specifier("react/jsx-runtime");
        walk::walk_jsx_element(self, elem);
    }

    fn visit_jsx_fragment(&mut self, frag: &JSXFragment<'a>) {
        self.record_specifier("react/jsx-runtime");
        walk::walk_jsx_fragment(self, frag);
    }

    fn visit_ts_type(&mut self, _it: &TSType<'a>) {}

    fn visit_ts_type_annotation(&mut self, _it: &TSTypeAnnotation<'a>) {}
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
