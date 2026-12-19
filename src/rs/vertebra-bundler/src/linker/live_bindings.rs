//! Scoped ESM live-binding reference rewriter for linked modules.

use super::helpers::{
    collect_binding_names, make_default_interop_call, make_external_default_expr, make_ident_ref,
    make_indirect_callee, make_prop_access,
};
use super::visit::{MutAstVisitor, walk_expression, walk_for_statement_left, walk_statement};
use oxc_ast::ast::{
    ArrowFunctionBody, BindingPattern, ChainElement, Class, ClassElement, Expression,
    ForStatementInit, ForStatementLeft, FormalParameters, ObjectPropertyKind, Statement,
    SwitchCase, VariableDeclarationKind,
};
use oxc_ast::builder::AstBuilder;
use std::collections::HashMap;

#[derive(Clone)]
pub(super) enum LiveBinding {
    Named {
        dep_var: String,
        imported_name: String,
    },
    Default {
        dep_var: String,
        is_external: bool,
    },
}

pub(super) struct LiveBindingRewriter<'a, 'b> {
    builder: &'b AstBuilder<'a>,
    bindings: &'b HashMap<String, LiveBinding>,
    shadows: HashMap<String, usize>,
    frames: Vec<Vec<String>>,
}

impl<'a, 'b> LiveBindingRewriter<'a, 'b> {
    pub(super) fn new(
        builder: &'b AstBuilder<'a>,
        bindings: &'b HashMap<String, LiveBinding>,
    ) -> Self {
        Self {
            builder,
            bindings,
            shadows: HashMap::new(),
            frames: Vec::new(),
        }
    }

    pub(super) fn push_scope(&mut self) {
        self.frames.push(Vec::new());
    }

    pub(super) fn pop_scope(&mut self) {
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

    pub(super) fn pre_scan_block_lexicals(&mut self, stmts: &[Statement<'a>]) {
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

    pub(super) fn pre_scan_function_vars(&mut self, stmts: &[Statement<'a>]) {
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

    fn rewrite_direct_callee(&mut self, callee: &mut Expression<'a>) {
        if let Expression::Identifier(ident) = callee.without_parentheses() {
            let name = ident.name.as_str();
            if !self.is_shadowed(name)
                && let Some(binding) = self.bindings.get(name)
            {
                let live_expr = self.make_live_expr(binding);
                let needs_indirect = matches!(
                    binding,
                    LiveBinding::Named { .. }
                        | LiveBinding::Default {
                            is_external: true,
                            ..
                        }
                );
                *callee = if needs_indirect {
                    make_indirect_callee(live_expr, self.builder)
                } else {
                    live_expr
                };
                return;
            }
        }
        self.visit_expression(callee);
    }
}

impl<'a> MutAstVisitor<'a> for LiveBindingRewriter<'a, '_> {
    fn visit_statement(&mut self, stmt: &mut Statement<'a>) {
        match stmt {
            Statement::BlockStatement(block) => {
                self.push_scope();
                self.pre_scan_block_lexicals(&block.body);
                self.visit_statements(&mut block.body);
                self.pop_scope();
            }
            Statement::ForInStatement(s) => {
                self.visit_expression(&mut s.right);
                self.push_scope();
                self.visit_for_statement_left(&mut s.left);
                self.visit_statement(&mut s.body);
                self.pop_scope();
            }
            Statement::ForOfStatement(s) => {
                self.visit_expression(&mut s.right);
                self.push_scope();
                self.visit_for_statement_left(&mut s.left);
                self.visit_statement(&mut s.body);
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
                            self.visit_variable_declaration(v);
                        }
                        _ => {
                            if let Some(expr) = init.as_expression_mut() {
                                self.visit_expression(expr);
                            }
                        }
                    }
                }
                if let Some(test) = &mut s.test {
                    self.visit_expression(test);
                }
                if let Some(update) = &mut s.update {
                    self.visit_expression(update);
                }
                self.visit_statement(&mut s.body);
                self.pop_scope();
            }
            Statement::SwitchStatement(s) => {
                self.visit_expression(&mut s.discriminant);
                self.push_scope();
                self.pre_scan_switch_lexicals(&s.cases);
                for case in &mut s.cases {
                    if let Some(test) = &mut case.test {
                        self.visit_expression(test);
                    }
                    self.visit_statements(&mut case.consequent);
                }
                self.pop_scope();
            }
            Statement::TryStatement(s) => {
                self.push_scope();
                self.pre_scan_block_lexicals(&s.block.body);
                self.visit_statements(&mut s.block.body);
                self.pop_scope();
                if let Some(handler) = &mut s.handler {
                    self.push_scope();
                    if let Some(param) = &mut handler.param {
                        self.visit_binding_pattern(&mut param.pattern);
                        self.add_pattern_shadows(&param.pattern);
                    }
                    self.push_scope();
                    self.pre_scan_block_lexicals(&handler.body.body);
                    self.visit_statements(&mut handler.body.body);
                    self.pop_scope();
                    self.pop_scope();
                }
                if let Some(finalizer) = &mut s.finalizer {
                    self.push_scope();
                    self.pre_scan_block_lexicals(&finalizer.body);
                    self.visit_statements(&mut finalizer.body);
                    self.pop_scope();
                }
            }
            Statement::FunctionDeclaration(f) => {
                self.push_scope();
                self.visit_formal_parameters(&mut f.params);
                if let Some(body) = &mut f.body {
                    self.push_scope();
                    self.pre_scan_function_vars(&body.statements);
                    self.pre_scan_block_lexicals(&body.statements);
                    self.visit_statements(&mut body.statements);
                    self.pop_scope();
                }
                self.pop_scope();
            }
            Statement::ClassDeclaration(c) => self.visit_class(c, false),
            _ => walk_statement(self, stmt),
        }
    }

    fn visit_for_statement_left(&mut self, left: &mut ForStatementLeft<'a>) {
        if let ForStatementLeft::VariableDeclaration(v) = left {
            let is_lexical = v.kind != VariableDeclarationKind::Var;
            for declarator in &mut v.declarations {
                self.visit_binding_pattern(&mut declarator.id);
                if is_lexical {
                    self.add_pattern_shadows(&declarator.id);
                }
            }
            return;
        }
        walk_for_statement_left(self, left);
    }

    fn visit_formal_parameters(&mut self, params: &mut FormalParameters<'a>) {
        for param in &mut params.items {
            self.visit_binding_pattern(&mut param.pattern);
            if let Some(init) = &mut param.initializer {
                self.visit_expression(init);
            }
            self.add_pattern_shadows(&param.pattern);
        }
        if let Some(rest) = &mut params.rest {
            self.visit_binding_pattern(&mut rest.rest.argument);
            self.add_pattern_shadows(&rest.rest.argument);
        }
    }

    fn visit_class(&mut self, class: &mut Class<'a>, is_expression: bool) {
        if let Some(heritage) = &mut class.heritage {
            self.visit_expression(&mut heritage.expression);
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
                    self.visit_statements(&mut block.body);
                    self.pop_scope();
                }
                ClassElement::MethodDefinition(method) => {
                    if method.computed
                        && let Some(expr) = method.key.as_expression_mut()
                    {
                        self.visit_expression(expr);
                    }
                    self.push_scope();
                    self.visit_formal_parameters(&mut method.value.params);
                    if let Some(body) = &mut method.value.body {
                        self.push_scope();
                        self.pre_scan_function_vars(&body.statements);
                        self.pre_scan_block_lexicals(&body.statements);
                        self.visit_statements(&mut body.statements);
                        self.pop_scope();
                    }
                    self.pop_scope();
                }
                ClassElement::PropertyDefinition(prop) => {
                    if prop.computed
                        && let Some(expr) = prop.key.as_expression_mut()
                    {
                        self.visit_expression(expr);
                    }
                    if let Some(val) = &mut prop.value {
                        self.visit_expression(val);
                    }
                }
                ClassElement::AccessorProperty(acc) => {
                    if acc.computed
                        && let Some(expr) = acc.key.as_expression_mut()
                    {
                        self.visit_expression(expr);
                    }
                    if let Some(val) = &mut acc.value {
                        self.visit_expression(val);
                    }
                }
                _ => {}
            }
        }
        self.pop_scope();
    }

    fn visit_expression(&mut self, expr: &mut Expression<'a>) {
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
            Expression::CallExpression(call) => {
                self.rewrite_direct_callee(&mut call.callee);
                self.visit_arguments(&mut call.arguments);
            }
            Expression::TaggedTemplateExpression(tagged) => {
                self.rewrite_direct_callee(&mut tagged.tag);
                for inner in &mut tagged.quasi.expressions {
                    self.visit_expression(inner);
                }
            }
            Expression::ChainExpression(chain) => {
                if let ChainElement::CallExpression(call) = &mut chain.expression {
                    self.rewrite_direct_callee(&mut call.callee);
                    self.visit_arguments(&mut call.arguments);
                    return;
                }
                walk_expression(self, expr);
            }
            Expression::ObjectExpression(obj) => {
                for prop in &mut obj.properties {
                    match prop {
                        ObjectPropertyKind::ObjectProperty(p) => {
                            if p.computed
                                && let Some(key_expr) = p.key.as_expression_mut()
                            {
                                self.visit_expression(key_expr);
                            }
                            let was_shorthand = p.shorthand;
                            self.visit_expression(&mut p.value);
                            if was_shorthand && !matches!(p.value, Expression::Identifier(_)) {
                                p.shorthand = false;
                            }
                        }
                        ObjectPropertyKind::SpreadProperty(spread) => {
                            self.visit_expression(&mut spread.argument);
                        }
                    }
                }
            }
            Expression::ArrowFunctionExpression(arrow) => {
                self.push_scope();
                self.visit_formal_parameters(&mut arrow.params);
                match &mut arrow.body {
                    ArrowFunctionBody::FunctionBody(body) => {
                        self.push_scope();
                        self.pre_scan_function_vars(&body.statements);
                        self.pre_scan_block_lexicals(&body.statements);
                        self.visit_statements(&mut body.statements);
                        self.pop_scope();
                    }
                    body => {
                        if let Some(inner) = body.as_expression_mut() {
                            self.visit_expression(inner);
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
                self.visit_formal_parameters(&mut func.params);
                if let Some(body) = &mut func.body {
                    self.push_scope();
                    self.pre_scan_function_vars(&body.statements);
                    self.pre_scan_block_lexicals(&body.statements);
                    self.visit_statements(&mut body.statements);
                    self.pop_scope();
                }
                self.pop_scope();
            }
            Expression::ClassExpression(class) => self.visit_class(class, true),
            _ => walk_expression(self, expr),
        }
    }
}
