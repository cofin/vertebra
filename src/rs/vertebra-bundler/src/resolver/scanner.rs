//! AST import/require specifier scanner and module format detection.

use super::ModuleFormat;
use super::package::{CachedPackageJson, classify_js_format};
use crate::errors::{BundlerError, Result};
use oxc_allocator::Allocator;
use oxc_ast::ast::{
    CallExpression, Class, ExportAllDeclaration, ExportDeclaration, ExportDefaultDeclaration,
    ExportFromDeclaration, ExportNamedDeclaration, Expression, Function, IdentifierReference,
    ImportDeclaration, ImportDeclarationSpecifier, ImportExpression, ImportOrExportKind,
    JSXElement, JSXFragment, Program, PropertyDefinition, TSClassImplements, TSEnumDeclaration,
    TSExternalModuleDeclaration, TSGlobalDeclaration, TSImportEqualsDeclaration,
    TSInterfaceDeclaration, TSNamespaceDeclaration, TSNamespaceExportDeclaration, TSType,
    TSTypeAliasDeclaration, TSTypeAnnotation, TSTypeParameterDeclaration,
    TSTypeParameterInstantiation, VariableDeclaration,
};
use oxc_ast_visit::{Visit, walk};
use oxc_parser::Parser;
use oxc_semantic::ScopeFlags;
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
    if !source_type.is_typescript_definition() {
        scanner.visit_program(&ret.program);
    }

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

    fn visit_variable_declaration(&mut self, it: &VariableDeclaration<'a>) {
        if !it.declare {
            walk::walk_variable_declaration(self, it);
        }
    }

    fn visit_function(&mut self, it: &Function<'a>, flags: ScopeFlags) {
        if !it.declare {
            walk::walk_function(self, it, flags);
        }
    }

    fn visit_class(&mut self, it: &Class<'a>) {
        if !it.declare {
            walk::walk_class(self, it);
        }
    }

    fn visit_property_definition(&mut self, it: &PropertyDefinition<'a>) {
        if !it.declare {
            walk::walk_property_definition(self, it);
        }
    }

    fn visit_ts_enum_declaration(&mut self, it: &TSEnumDeclaration<'a>) {
        if !it.declare {
            walk::walk_ts_enum_declaration(self, it);
        }
    }

    fn visit_ts_external_module_declaration(&mut self, _it: &TSExternalModuleDeclaration<'a>) {}

    fn visit_ts_namespace_declaration(&mut self, it: &TSNamespaceDeclaration<'a>) {
        if !it.declare {
            walk::walk_ts_namespace_declaration(self, it);
        }
    }

    fn visit_ts_global_declaration(&mut self, _it: &TSGlobalDeclaration<'a>) {}

    fn visit_ts_interface_declaration(&mut self, _it: &TSInterfaceDeclaration<'a>) {}

    fn visit_ts_type_alias_declaration(&mut self, _it: &TSTypeAliasDeclaration<'a>) {}

    fn visit_ts_class_implements(&mut self, _it: &TSClassImplements<'a>) {}

    fn visit_ts_type_parameter_declaration(&mut self, _it: &TSTypeParameterDeclaration<'a>) {}

    fn visit_ts_type_parameter_instantiation(&mut self, _it: &TSTypeParameterInstantiation<'a>) {}

    fn visit_ts_namespace_export_declaration(&mut self, _it: &TSNamespaceExportDeclaration<'a>) {}

    fn visit_ts_import_equals_declaration(&mut self, it: &TSImportEqualsDeclaration<'a>) {
        if it.import_kind != ImportOrExportKind::Type {
            walk::walk_ts_import_equals_declaration(self, it);
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    fn scan_ts(source: &str) -> ImportScanner {
        let allocator = Allocator::default();
        let ret = Parser::new(&allocator, source, SourceType::ts()).parse();
        assert!(
            ret.diagnostics.is_empty(),
            "unexpected parse errors: {:?}",
            ret.diagnostics
        );
        let mut scanner = ImportScanner::default();
        scanner.visit_program(&ret.program);
        scanner
    }

    #[test]
    fn skips_ambient_typescript_declarations_and_type_only_nodes() {
        let source = r#"
            declare module "foo" {
                import { Bar } from "types-only";
                export { Baz } from "reexported-types";
                const x: typeof module;
            }
            declare global {
                interface Window {
                    prop: typeof exports;
                }
            }
            declare namespace AmbientNs {
                import Alias = module.Bar;
                const value: typeof module;
                class Inner extends module.Base {}
            }
            interface Foo extends module.Bar {}
            type Alias = typeof exports;
            import type TypeAlias = require("types-only-eq");
            declare class DeclaredClass extends module.Base {}
            declare const declaredValue: typeof module;
            declare function declaredFn(arg: typeof exports): void;
            declare enum DeclaredEnum { A = 1 }
            class Concrete implements module.Qux {
                declare [module.key]: string;
            }
        "#;
        let scanner = scan_ts(source);
        assert!(
            scanner.specifiers.is_empty(),
            "unexpected specifiers: {:?}",
            scanner.specifiers
        );
        assert!(!scanner.has_esm_syntax);
        assert!(!scanner.has_cjs_syntax);
    }

    #[test]
    fn preserves_runtime_imports_alongside_ambient_declarations() {
        let source = r#"
            declare module "virtual:env" {
                import { Secret } from "ambient-only";
            }
            import type { OnlyType } from "type-only";
            import { real } from "./real";
            const cjs = require("./cjs");
            namespace RuntimeNs {
                export const nested = require("./ns-cjs");
            }
            void real;
            void cjs;
            void RuntimeNs;
        "#;
        let scanner = scan_ts(source);
        assert_eq!(scanner.specifiers, vec!["./real", "./cjs", "./ns-cjs"]);
        assert!(scanner.has_esm_syntax);
        assert!(scanner.has_cjs_syntax);
    }

    #[test]
    fn inspect_module_skips_declaration_file_imports() {
        let allocator = Allocator::default();
        let mut cache = HashMap::new();
        let source = r#"import { Foo } from "missing-types"; export declare const x: Foo;"#;
        let (format, specifiers, program) = inspect_module(
            &allocator,
            Path::new("types.d.ts"),
            source,
            None,
            &mut cache,
        )
        .expect("parse .d.ts");
        assert_eq!(format, ModuleFormat::Esm);
        assert!(specifiers.is_empty());
        assert!(program.is_some());
    }
}
