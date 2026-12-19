//! AST import/require specifier scanner and module format detection.

use super::ModuleFormat;
use super::package::classify_js_format;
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
use std::collections::HashSet;
use std::path::Path;

pub(super) fn inspect_module(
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
