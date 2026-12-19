//! AST builder helpers and JavaScript identifier/escaping utilities for the linker.

use oxc_allocator::{ArenaBox, ArenaVec, GetAllocator};
use oxc_ast::ast::{
    Argument, AssignmentOperator, AssignmentTarget, BindingPattern, ExportDefaultDeclarationKind,
    Expression, FormalParameters, Function, FunctionBody, FunctionType, IdentifierName,
    ModuleExportName, NumberBase, ObjectPropertyKind, PropertyKey, PropertyKind, ReturnStatement,
    Statement, VariableDeclarationKind, VariableDeclarator,
};
use oxc_ast::builder::AstBuilder;
use oxc_span::{SPAN, Span};

pub(super) fn into_expression<'a>(
    kind: ExportDefaultDeclarationKind<'a>,
) -> Option<Expression<'a>> {
    match kind {
        ExportDefaultDeclarationKind::FunctionDeclaration(_)
        | ExportDefaultDeclarationKind::ClassDeclaration(_)
        | ExportDefaultDeclarationKind::TSInterfaceDeclaration(_) => None,
        _ => Some(kind.into_expression()),
    }
}

pub(super) fn collect_binding_names(pattern: &BindingPattern<'_>, out: &mut Vec<String>) {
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

pub(super) fn module_export_name_str<'a>(name: &'a ModuleExportName<'a>) -> &'a str {
    match name {
        ModuleExportName::IdentifierName(id) => id.name.as_str(),
        ModuleExportName::IdentifierReference(id) => id.name.as_str(),
        ModuleExportName::StringLiteral(lit) => lit.value.as_str().unwrap_or_default(),
    }
}

pub(super) fn make_ident_ref<'a>(name: &str, builder: &AstBuilder<'a>) -> Expression<'a> {
    let ident = builder.allocator().alloc_str(name);
    Expression::new_identifier(SPAN, ident, builder)
}

pub(super) fn make_str_lit<'a>(value: &str, builder: &AstBuilder<'a>) -> Expression<'a> {
    let s = builder.allocator().alloc_str(value);
    Expression::new_string_literal(SPAN, s, None, builder)
}

pub(super) fn make_require_call<'a>(
    span: Span,
    dep_id: usize,
    builder: &AstBuilder<'a>,
) -> Expression<'a> {
    make_require_call_named(span, "__vtb_require", dep_id, builder)
}

pub(super) fn make_require_call_named<'a>(
    span: Span,
    callee_name: &str,
    dep_id: usize,
    builder: &AstBuilder<'a>,
) -> Expression<'a> {
    let callee = make_ident_ref(callee_name, builder);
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

pub(super) fn make_indirect_callee<'a>(
    member_expr: Expression<'a>,
    builder: &AstBuilder<'a>,
) -> Expression<'a> {
    let zero = Expression::new_numeric_literal(SPAN, 0.0, None, NumberBase::Decimal, builder);
    let seq = Expression::new_sequence_expression(
        SPAN,
        ArenaVec::from_array_in([zero, member_expr], builder),
        builder,
    );
    Expression::new_parenthesized_expression(SPAN, seq, builder)
}

pub(super) fn make_default_interop_call<'a>(
    arg_expr: Expression<'a>,
    builder: &AstBuilder<'a>,
) -> Expression<'a> {
    let callee = make_ident_ref("__vtb_default", builder);
    let args = ArenaVec::from_array_in([Argument::from(arg_expr)], builder);
    Expression::new_call_expression(SPAN, callee, None, args, false, builder)
}

pub(super) fn make_external_default_expr<'a>(
    ext_expr: Expression<'a>,
    builder: &AstBuilder<'a>,
) -> Expression<'a> {
    make_prop_access(ext_expr, "default", builder)
}

pub(super) fn make_export_star_call<'a>(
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

pub(super) fn make_prop_access<'a>(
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

pub(super) fn make_var_stmt<'a>(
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

pub(super) fn make_esmodule_marker<'a>(builder: &AstBuilder<'a>) -> Statement<'a> {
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

pub(super) fn make_export_expr_getter_stmt<'a>(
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
    let callee = make_ident_ref("__vtb_def_prop", builder);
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

pub(super) fn make_export_value_assign_stmt<'a>(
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

pub(super) fn make_dynamic_import_promise<'a>(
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

pub(super) fn escape_js_line_separators(json: String) -> String {
    if json.contains('\u{2028}') || json.contains('\u{2029}') {
        json.replace('\u{2028}', "\\u2028")
            .replace('\u{2029}', "\\u2029")
    } else {
        json
    }
}

pub(super) fn is_valid_js_identifier(name: &str) -> bool {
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
