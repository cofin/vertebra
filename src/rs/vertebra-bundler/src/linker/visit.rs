//! Shared mutable AST traversal trait for linker rewriters.

use oxc_allocator::ArenaVec;
use oxc_ast::ast::{
    Argument, ArrayExpressionElement, ArrowFunctionBody, AssignmentTarget,
    AssignmentTargetMaybeDefault, AssignmentTargetProperty, BindingPattern, ChainElement, Class,
    ClassElement, Declaration, ExportDefaultDeclarationKind, Expression, ForStatementInit,
    ForStatementLeft, FormalParameters, ObjectPropertyKind, SimpleAssignmentTarget, Statement,
    VariableDeclaration,
};

pub(super) trait MutAstVisitor<'a>: Sized {
    fn visit_statements(&mut self, stmts: &mut ArenaVec<'a, Statement<'a>>) {
        for stmt in stmts.iter_mut() {
            self.visit_statement(stmt);
        }
    }

    fn visit_statement(&mut self, stmt: &mut Statement<'a>) {
        walk_statement(self, stmt);
    }

    fn visit_for_statement_left(&mut self, left: &mut ForStatementLeft<'a>) {
        walk_for_statement_left(self, left);
    }

    fn visit_declaration(&mut self, decl: &mut Declaration<'a>) {
        walk_declaration(self, decl);
    }

    fn visit_variable_declaration(&mut self, v: &mut VariableDeclaration<'a>) {
        walk_variable_declaration(self, v);
    }

    fn visit_formal_parameters(&mut self, params: &mut FormalParameters<'a>) {
        walk_formal_parameters(self, params);
    }

    fn visit_binding_pattern(&mut self, pattern: &mut BindingPattern<'a>) {
        walk_binding_pattern(self, pattern);
    }

    fn visit_class(&mut self, class: &mut Class<'a>, is_expression: bool) {
        let _ = is_expression;
        walk_class(self, class);
    }

    fn visit_expression(&mut self, expr: &mut Expression<'a>) {
        walk_expression(self, expr);
    }

    fn visit_assignment_target(&mut self, target: &mut AssignmentTarget<'a>) {
        walk_assignment_target(self, target);
    }

    fn visit_assignment_target_maybe_default(
        &mut self,
        target: &mut AssignmentTargetMaybeDefault<'a>,
    ) {
        walk_assignment_target_maybe_default(self, target);
    }

    fn visit_assignment_target_property(&mut self, prop: &mut AssignmentTargetProperty<'a>) {
        walk_assignment_target_property(self, prop);
    }

    fn visit_arguments(&mut self, args: &mut ArenaVec<'a, Argument<'a>>) {
        walk_arguments(self, args);
    }
}

pub(super) fn walk_statement<'a, V: MutAstVisitor<'a>>(visitor: &mut V, stmt: &mut Statement<'a>) {
    match stmt {
        Statement::BlockStatement(block) => visitor.visit_statements(&mut block.body),
        Statement::DoWhileStatement(s) => {
            visitor.visit_statement(&mut s.body);
            visitor.visit_expression(&mut s.test);
        }
        Statement::ExpressionStatement(s) => visitor.visit_expression(&mut s.expression),
        Statement::ForInStatement(s) => {
            visitor.visit_for_statement_left(&mut s.left);
            visitor.visit_expression(&mut s.right);
            visitor.visit_statement(&mut s.body);
        }
        Statement::ForOfStatement(s) => {
            visitor.visit_for_statement_left(&mut s.left);
            visitor.visit_expression(&mut s.right);
            visitor.visit_statement(&mut s.body);
        }
        Statement::ForStatement(s) => {
            if let Some(init) = &mut s.init {
                match init {
                    ForStatementInit::VariableDeclaration(v) => {
                        visitor.visit_variable_declaration(v);
                    }
                    _ => {
                        if let Some(expr) = init.as_expression_mut() {
                            visitor.visit_expression(expr);
                        }
                    }
                }
            }
            if let Some(test) = &mut s.test {
                visitor.visit_expression(test);
            }
            if let Some(update) = &mut s.update {
                visitor.visit_expression(update);
            }
            visitor.visit_statement(&mut s.body);
        }
        Statement::IfStatement(s) => {
            visitor.visit_expression(&mut s.test);
            visitor.visit_statement(&mut s.consequent);
            if let Some(alt) = &mut s.alternate {
                visitor.visit_statement(alt);
            }
        }
        Statement::LabeledStatement(s) => visitor.visit_statement(&mut s.body),
        Statement::ReturnStatement(s) => {
            if let Some(arg) = &mut s.argument {
                visitor.visit_expression(arg);
            }
        }
        Statement::SwitchStatement(s) => {
            visitor.visit_expression(&mut s.discriminant);
            for case in &mut s.cases {
                if let Some(test) = &mut case.test {
                    visitor.visit_expression(test);
                }
                visitor.visit_statements(&mut case.consequent);
            }
        }
        Statement::ThrowStatement(s) => visitor.visit_expression(&mut s.argument),
        Statement::TryStatement(s) => {
            visitor.visit_statements(&mut s.block.body);
            if let Some(handler) = &mut s.handler {
                if let Some(param) = &mut handler.param {
                    visitor.visit_binding_pattern(&mut param.pattern);
                }
                visitor.visit_statements(&mut handler.body.body);
            }
            if let Some(finalizer) = &mut s.finalizer {
                visitor.visit_statements(&mut finalizer.body);
            }
        }
        Statement::WhileStatement(s) => {
            visitor.visit_expression(&mut s.test);
            visitor.visit_statement(&mut s.body);
        }
        Statement::WithStatement(s) => {
            visitor.visit_expression(&mut s.object);
            visitor.visit_statement(&mut s.body);
        }
        Statement::VariableDeclaration(v) => visitor.visit_variable_declaration(v),
        Statement::FunctionDeclaration(f) => {
            visitor.visit_formal_parameters(&mut f.params);
            if let Some(body) = &mut f.body {
                visitor.visit_statements(&mut body.statements);
            }
        }
        Statement::ClassDeclaration(c) => visitor.visit_class(c, false),
        Statement::ExportDeclaration(d) => visitor.visit_declaration(&mut d.declaration),
        Statement::ExportDefaultDeclaration(d) => match &mut d.declaration {
            ExportDefaultDeclarationKind::FunctionDeclaration(f) => {
                visitor.visit_formal_parameters(&mut f.params);
                if let Some(body) = &mut f.body {
                    visitor.visit_statements(&mut body.statements);
                }
            }
            ExportDefaultDeclarationKind::ClassDeclaration(c) => visitor.visit_class(c, false),
            _ => {
                if let Some(expr) = d.declaration.as_expression_mut() {
                    visitor.visit_expression(expr);
                }
            }
        },
        _ => {}
    }
}

pub(super) fn walk_for_statement_left<'a, V: MutAstVisitor<'a>>(
    visitor: &mut V,
    left: &mut ForStatementLeft<'a>,
) {
    match left {
        ForStatementLeft::VariableDeclaration(v) => visitor.visit_variable_declaration(v),
        ForStatementLeft::ArrayAssignmentTarget(arr) => {
            for elem in arr.elements.iter_mut().flatten() {
                visitor.visit_assignment_target_maybe_default(elem);
            }
            if let Some(rest) = &mut arr.rest {
                visitor.visit_assignment_target(&mut rest.target);
            }
        }
        ForStatementLeft::ObjectAssignmentTarget(obj) => {
            for prop in &mut obj.properties {
                visitor.visit_assignment_target_property(prop);
            }
            if let Some(rest) = &mut obj.rest {
                visitor.visit_assignment_target(&mut rest.target);
            }
        }
        ForStatementLeft::StaticMemberExpression(m) => visitor.visit_expression(&mut m.object),
        ForStatementLeft::ComputedMemberExpression(m) => {
            visitor.visit_expression(&mut m.object);
            visitor.visit_expression(&mut m.expression);
        }
        ForStatementLeft::PrivateFieldExpression(m) => visitor.visit_expression(&mut m.object),
        _ => {}
    }
}

pub(super) fn walk_declaration<'a, V: MutAstVisitor<'a>>(
    visitor: &mut V,
    decl: &mut Declaration<'a>,
) {
    match decl {
        Declaration::VariableDeclaration(v) => visitor.visit_variable_declaration(v),
        Declaration::FunctionDeclaration(f) => {
            visitor.visit_formal_parameters(&mut f.params);
            if let Some(body) = &mut f.body {
                visitor.visit_statements(&mut body.statements);
            }
        }
        Declaration::ClassDeclaration(c) => visitor.visit_class(c, false),
        _ => {}
    }
}

pub(super) fn walk_variable_declaration<'a, V: MutAstVisitor<'a>>(
    visitor: &mut V,
    v: &mut VariableDeclaration<'a>,
) {
    for declarator in &mut v.declarations {
        visitor.visit_binding_pattern(&mut declarator.id);
        if let Some(init) = &mut declarator.init {
            visitor.visit_expression(init);
        }
    }
}

pub(super) fn walk_formal_parameters<'a, V: MutAstVisitor<'a>>(
    visitor: &mut V,
    params: &mut FormalParameters<'a>,
) {
    for param in &mut params.items {
        visitor.visit_binding_pattern(&mut param.pattern);
        if let Some(init) = &mut param.initializer {
            visitor.visit_expression(init);
        }
    }
    if let Some(rest) = &mut params.rest {
        visitor.visit_binding_pattern(&mut rest.rest.argument);
    }
}

pub(super) fn walk_binding_pattern<'a, V: MutAstVisitor<'a>>(
    visitor: &mut V,
    pattern: &mut BindingPattern<'a>,
) {
    match pattern {
        BindingPattern::BindingIdentifier(_) => {}
        BindingPattern::ObjectPattern(obj) => {
            for prop in &mut obj.properties {
                if prop.computed
                    && let Some(key_expr) = prop.key.as_expression_mut()
                {
                    visitor.visit_expression(key_expr);
                }
                visitor.visit_binding_pattern(&mut prop.value);
            }
            if let Some(rest) = &mut obj.rest {
                visitor.visit_binding_pattern(&mut rest.argument);
            }
        }
        BindingPattern::ArrayPattern(arr) => {
            for elem in arr.elements.iter_mut().flatten() {
                visitor.visit_binding_pattern(elem);
            }
            if let Some(rest) = &mut arr.rest {
                visitor.visit_binding_pattern(&mut rest.argument);
            }
        }
        BindingPattern::AssignmentPattern(assign) => {
            visitor.visit_binding_pattern(&mut assign.left);
            visitor.visit_expression(&mut assign.right);
        }
    }
}

pub(super) fn walk_class<'a, V: MutAstVisitor<'a>>(visitor: &mut V, class: &mut Class<'a>) {
    if let Some(heritage) = &mut class.heritage {
        visitor.visit_expression(&mut heritage.expression);
    }
    for elem in &mut class.body.body {
        match elem {
            ClassElement::StaticBlock(block) => visitor.visit_statements(&mut block.body),
            ClassElement::MethodDefinition(method) => {
                if method.computed
                    && let Some(expr) = method.key.as_expression_mut()
                {
                    visitor.visit_expression(expr);
                }
                visitor.visit_formal_parameters(&mut method.value.params);
                if let Some(body) = &mut method.value.body {
                    visitor.visit_statements(&mut body.statements);
                }
            }
            ClassElement::PropertyDefinition(prop) => {
                if prop.computed
                    && let Some(expr) = prop.key.as_expression_mut()
                {
                    visitor.visit_expression(expr);
                }
                if let Some(val) = &mut prop.value {
                    visitor.visit_expression(val);
                }
            }
            ClassElement::AccessorProperty(acc) => {
                if acc.computed
                    && let Some(expr) = acc.key.as_expression_mut()
                {
                    visitor.visit_expression(expr);
                }
                if let Some(val) = &mut acc.value {
                    visitor.visit_expression(val);
                }
            }
            _ => {}
        }
    }
}

pub(super) fn walk_expression<'a, V: MutAstVisitor<'a>>(
    visitor: &mut V,
    expr: &mut Expression<'a>,
) {
    match expr {
        Expression::ImportExpression(import_expr) => {
            visitor.visit_expression(&mut import_expr.source);
            if let Some(opts) = &mut import_expr.options {
                visitor.visit_expression(opts);
            }
        }
        Expression::CallExpression(call) => {
            visitor.visit_expression(&mut call.callee);
            visitor.visit_arguments(&mut call.arguments);
        }
        Expression::NewExpression(new_expr) => {
            visitor.visit_expression(&mut new_expr.callee);
            visitor.visit_arguments(&mut new_expr.arguments);
        }
        Expression::ArrayExpression(arr) => {
            for elem in &mut arr.elements {
                match elem {
                    ArrayExpressionElement::SpreadElement(spread) => {
                        visitor.visit_expression(&mut spread.argument);
                    }
                    ArrayExpressionElement::Elision(_) => {}
                    _ => {
                        if let Some(inner) = elem.as_expression_mut() {
                            visitor.visit_expression(inner);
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
                            visitor.visit_expression(key_expr);
                        }
                        visitor.visit_expression(&mut p.value);
                    }
                    ObjectPropertyKind::SpreadProperty(spread) => {
                        visitor.visit_expression(&mut spread.argument);
                    }
                }
            }
        }
        Expression::ArrowFunctionExpression(arrow) => {
            visitor.visit_formal_parameters(&mut arrow.params);
            match &mut arrow.body {
                ArrowFunctionBody::FunctionBody(body) => {
                    visitor.visit_statements(&mut body.statements);
                }
                body => {
                    if let Some(inner) = body.as_expression_mut() {
                        visitor.visit_expression(inner);
                    }
                }
            }
        }
        Expression::FunctionExpression(func) => {
            visitor.visit_formal_parameters(&mut func.params);
            if let Some(body) = &mut func.body {
                visitor.visit_statements(&mut body.statements);
            }
        }
        Expression::ClassExpression(class) => visitor.visit_class(class, true),
        Expression::AssignmentExpression(assign) => {
            visitor.visit_assignment_target(&mut assign.left);
            visitor.visit_expression(&mut assign.right);
        }
        Expression::AwaitExpression(await_expr) => {
            visitor.visit_expression(&mut await_expr.argument);
        }
        Expression::BinaryExpression(bin) => {
            visitor.visit_expression(&mut bin.left);
            visitor.visit_expression(&mut bin.right);
        }
        Expression::LogicalExpression(log) => {
            visitor.visit_expression(&mut log.left);
            visitor.visit_expression(&mut log.right);
        }
        Expression::ConditionalExpression(cond) => {
            visitor.visit_expression(&mut cond.test);
            visitor.visit_expression(&mut cond.consequent);
            visitor.visit_expression(&mut cond.alternate);
        }
        Expression::ParenthesizedExpression(paren) => {
            visitor.visit_expression(&mut paren.expression);
        }
        Expression::SequenceExpression(seq) => {
            for inner in &mut seq.expressions {
                visitor.visit_expression(inner);
            }
        }
        Expression::TemplateLiteral(tpl) => {
            for inner in &mut tpl.expressions {
                visitor.visit_expression(inner);
            }
        }
        Expression::TaggedTemplateExpression(tagged) => {
            visitor.visit_expression(&mut tagged.tag);
            for inner in &mut tagged.quasi.expressions {
                visitor.visit_expression(inner);
            }
        }
        Expression::UnaryExpression(unary) => visitor.visit_expression(&mut unary.argument),
        Expression::UpdateExpression(update) => match &mut update.argument {
            SimpleAssignmentTarget::StaticMemberExpression(m) => {
                visitor.visit_expression(&mut m.object);
            }
            SimpleAssignmentTarget::ComputedMemberExpression(m) => {
                visitor.visit_expression(&mut m.object);
                visitor.visit_expression(&mut m.expression);
            }
            SimpleAssignmentTarget::PrivateFieldExpression(m) => {
                visitor.visit_expression(&mut m.object);
            }
            _ => {}
        },
        Expression::YieldExpression(yield_expr) => {
            if let Some(arg) = &mut yield_expr.argument {
                visitor.visit_expression(arg);
            }
        }
        Expression::ChainExpression(chain) => match &mut chain.expression {
            ChainElement::CallExpression(call) => {
                visitor.visit_expression(&mut call.callee);
                visitor.visit_arguments(&mut call.arguments);
            }
            ChainElement::ComputedMemberExpression(m) => {
                visitor.visit_expression(&mut m.object);
                visitor.visit_expression(&mut m.expression);
            }
            ChainElement::StaticMemberExpression(m) => {
                visitor.visit_expression(&mut m.object);
            }
            ChainElement::PrivateFieldExpression(m) => {
                visitor.visit_expression(&mut m.object);
            }
            _ => {}
        },
        Expression::StaticMemberExpression(m) => visitor.visit_expression(&mut m.object),
        Expression::ComputedMemberExpression(m) => {
            visitor.visit_expression(&mut m.object);
            visitor.visit_expression(&mut m.expression);
        }
        Expression::PrivateFieldExpression(m) => visitor.visit_expression(&mut m.object),
        _ => {}
    }
}

pub(super) fn walk_assignment_target<'a, V: MutAstVisitor<'a>>(
    visitor: &mut V,
    target: &mut AssignmentTarget<'a>,
) {
    match target {
        AssignmentTarget::ComputedMemberExpression(m) => {
            visitor.visit_expression(&mut m.object);
            visitor.visit_expression(&mut m.expression);
        }
        AssignmentTarget::StaticMemberExpression(m) => visitor.visit_expression(&mut m.object),
        AssignmentTarget::PrivateFieldExpression(m) => visitor.visit_expression(&mut m.object),
        AssignmentTarget::ArrayAssignmentTarget(arr) => {
            for elem in arr.elements.iter_mut().flatten() {
                visitor.visit_assignment_target_maybe_default(elem);
            }
            if let Some(rest) = &mut arr.rest {
                visitor.visit_assignment_target(&mut rest.target);
            }
        }
        AssignmentTarget::ObjectAssignmentTarget(obj) => {
            for prop in &mut obj.properties {
                visitor.visit_assignment_target_property(prop);
            }
            if let Some(rest) = &mut obj.rest {
                visitor.visit_assignment_target(&mut rest.target);
            }
        }
        _ => {}
    }
}

pub(super) fn walk_assignment_target_maybe_default<'a, V: MutAstVisitor<'a>>(
    visitor: &mut V,
    target: &mut AssignmentTargetMaybeDefault<'a>,
) {
    match target {
        AssignmentTargetMaybeDefault::AssignmentTargetWithDefault(with_def) => {
            visitor.visit_assignment_target(&mut with_def.binding);
            visitor.visit_expression(&mut with_def.init);
        }
        AssignmentTargetMaybeDefault::ComputedMemberExpression(m) => {
            visitor.visit_expression(&mut m.object);
            visitor.visit_expression(&mut m.expression);
        }
        AssignmentTargetMaybeDefault::StaticMemberExpression(m) => {
            visitor.visit_expression(&mut m.object);
        }
        AssignmentTargetMaybeDefault::PrivateFieldExpression(m) => {
            visitor.visit_expression(&mut m.object);
        }
        AssignmentTargetMaybeDefault::ArrayAssignmentTarget(arr) => {
            for elem in arr.elements.iter_mut().flatten() {
                visitor.visit_assignment_target_maybe_default(elem);
            }
            if let Some(rest) = &mut arr.rest {
                visitor.visit_assignment_target(&mut rest.target);
            }
        }
        AssignmentTargetMaybeDefault::ObjectAssignmentTarget(obj) => {
            for prop in &mut obj.properties {
                visitor.visit_assignment_target_property(prop);
            }
            if let Some(rest) = &mut obj.rest {
                visitor.visit_assignment_target(&mut rest.target);
            }
        }
        _ => {}
    }
}

pub(super) fn walk_assignment_target_property<'a, V: MutAstVisitor<'a>>(
    visitor: &mut V,
    prop: &mut AssignmentTargetProperty<'a>,
) {
    match prop {
        AssignmentTargetProperty::AssignmentTargetPropertyIdentifier(ident_prop) => {
            if let Some(init) = &mut ident_prop.init {
                visitor.visit_expression(init);
            }
        }
        AssignmentTargetProperty::AssignmentTargetPropertyProperty(prop_prop) => {
            if prop_prop.computed
                && let Some(key_expr) = prop_prop.name.as_expression_mut()
            {
                visitor.visit_expression(key_expr);
            }
            visitor.visit_assignment_target_maybe_default(&mut prop_prop.binding);
        }
    }
}

pub(super) fn walk_arguments<'a, V: MutAstVisitor<'a>>(
    visitor: &mut V,
    args: &mut ArenaVec<'a, Argument<'a>>,
) {
    for arg in args.iter_mut() {
        if let Some(expr) = arg.as_expression_mut() {
            visitor.visit_expression(expr);
        } else if let Argument::SpreadElement(spread) = arg {
            visitor.visit_expression(&mut spread.argument);
        }
    }
}
