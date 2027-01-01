//! Translate captured Rhai filter ASTs into backend-neutral conditions.
//!
//! The walker resolves fields and captures variables into a preorder sequence.
//! A second pass reconstructs the condition tree from node depths. This keeps
//! backend-dependent SQL generation separate from Rhai name resolution.

use rhai::{
    ASTFlags, ASTNode, Dynamic, EvalAltResult, EvalContext, Expr, Expression, FlowControl,
    Position, Stmt, StmtBlock, Token,
};

use super::{Condition, DateUnit, Function, Model, Operator, MAX_MEMBERSHIP_VALUES};

// A literal-unit flag must survive until its parent comparison is built:
// `field == ()`/`field != ()` differ from comparisons to a unit variable.
enum Resolved {
    Value(Condition, bool),
    Operator(Operator),
    Not,
    Negate,
    Positive,
    Function(Function),
    Membership,
    Method(Function, bool),
    Chain,
    ChainTail,
    ChainStep(Function),
    Arguments,
}

// Arity includes the receiver for method and property syntax.
struct FunctionSpec {
    name: &'static str,
    function: Function,
    min_args: usize,
    max_args: usize,
}

const FUNCTIONS: &[FunctionSpec] = &[
    FunctionSpec {
        name: "len",
        function: Function::Length,
        min_args: 1,
        max_args: 1,
    },
    FunctionSpec {
        name: "length",
        function: Function::Length,
        min_args: 1,
        max_args: 1,
    },
    FunctionSpec {
        name: "concat",
        function: Function::Concat,
        min_args: 2,
        max_args: usize::MAX,
    },
    FunctionSpec {
        name: "upper",
        function: Function::Upper,
        min_args: 1,
        max_args: 1,
    },
    FunctionSpec {
        name: "to_upper",
        function: Function::Upper,
        min_args: 1,
        max_args: 1,
    },
    FunctionSpec {
        name: "lower",
        function: Function::Lower,
        min_args: 1,
        max_args: 1,
    },
    FunctionSpec {
        name: "to_lower",
        function: Function::Lower,
        min_args: 1,
        max_args: 1,
    },
    FunctionSpec {
        name: "trim",
        function: Function::Trim,
        min_args: 1,
        max_args: 1,
    },
    FunctionSpec {
        name: "substring",
        function: Function::Substring,
        min_args: 2,
        max_args: 3,
    },
    FunctionSpec {
        name: "replace",
        function: Function::Replace,
        min_args: 3,
        max_args: 3,
    },
    FunctionSpec {
        name: "contains",
        function: Function::Contains,
        min_args: 2,
        max_args: 2,
    },
    FunctionSpec {
        name: "starts_with",
        function: Function::StartsWith,
        min_args: 2,
        max_args: 2,
    },
    FunctionSpec {
        name: "ends_with",
        function: Function::EndsWith,
        min_args: 2,
        max_args: 2,
    },
    FunctionSpec {
        name: "like",
        function: Function::Like,
        min_args: 2,
        max_args: 2,
    },
    FunctionSpec {
        name: "ilike",
        function: Function::ILike,
        min_args: 2,
        max_args: 2,
    },
    FunctionSpec {
        name: "matches",
        function: Function::Matches,
        min_args: 2,
        max_args: 2,
    },
    FunctionSpec {
        name: "round",
        function: Function::Round,
        min_args: 1,
        max_args: 2,
    },
    FunctionSpec {
        name: "floor",
        function: Function::Floor,
        min_args: 1,
        max_args: 1,
    },
    FunctionSpec {
        name: "ceil",
        function: Function::Ceil,
        min_args: 1,
        max_args: 1,
    },
    FunctionSpec {
        name: "ceiling",
        function: Function::Ceil,
        min_args: 1,
        max_args: 1,
    },
    FunctionSpec {
        name: "abs",
        function: Function::Abs,
        min_args: 1,
        max_args: 1,
    },
    FunctionSpec {
        name: "sign",
        function: Function::Sign,
        min_args: 1,
        max_args: 1,
    },
    FunctionSpec {
        name: "coalesce",
        function: Function::Coalesce,
        min_args: 2,
        max_args: usize::MAX,
    },
    FunctionSpec {
        name: "year",
        function: Function::DatePart(DateUnit::Year),
        min_args: 1,
        max_args: 1,
    },
    FunctionSpec {
        name: "month",
        function: Function::DatePart(DateUnit::Month),
        min_args: 1,
        max_args: 1,
    },
    FunctionSpec {
        name: "day",
        function: Function::DatePart(DateUnit::Day),
        min_args: 1,
        max_args: 1,
    },
    FunctionSpec {
        name: "hour",
        function: Function::DatePart(DateUnit::Hour),
        min_args: 1,
        max_args: 1,
    },
    FunctionSpec {
        name: "minute",
        function: Function::DatePart(DateUnit::Minute),
        min_args: 1,
        max_args: 1,
    },
    FunctionSpec {
        name: "second",
        function: Function::DatePart(DateUnit::Second),
        min_args: 1,
        max_args: 1,
    },
    FunctionSpec {
        name: "truncate",
        function: Function::DateTruncate,
        min_args: 2,
        max_args: 2,
    },
    FunctionSpec {
        name: "format",
        function: Function::DateFormat,
        min_args: 2,
        max_args: 2,
    },
    FunctionSpec {
        name: "date",
        function: Function::ParseDate,
        min_args: 1,
        max_args: 1,
    },
    FunctionSpec {
        name: "datetime",
        function: Function::ParseDateTime,
        min_args: 1,
        max_args: 1,
    },
    FunctionSpec {
        name: "today",
        function: Function::CurrentDate,
        min_args: 0,
        max_args: 0,
    },
    FunctionSpec {
        name: "now",
        function: Function::CurrentDateTime,
        min_args: 0,
        max_args: 0,
    },
];

fn function(name: &str, arity: usize) -> Option<Function> {
    let standard = FUNCTIONS
        .iter()
        .find(|spec| spec.name == name && (spec.min_args..=spec.max_args).contains(&arity))
        .map(|spec| spec.function);
    if standard.is_some() || arity != 2 {
        return standard;
    }
    let (operation, unit) = name.split_once('_')?;
    let unit = match unit {
        "years" => DateUnit::Year,
        "months" => DateUnit::Month,
        "days" => DateUnit::Day,
        "hours" => DateUnit::Hour,
        "minutes" => DateUnit::Minute,
        "seconds" => DateUnit::Second,
        _ => return None,
    };
    match operation {
        "add" => Some(Function::DateAdd(unit)),
        "sub" | "subtract" => Some(Function::DateSubtract(unit)),
        "diff" => Some(Function::DateDifference(unit)),
        _ => None,
    }
}

// The boolean distinguishes a method call from a zero-argument property.
fn method(expr: &Expr) -> Option<(Function, bool)> {
    match expr {
        Expr::MethodCall(call, ..) => function(&call.name, call.args.len() + 1).map(|f| (f, true)),
        Expr::Property(property, ..) => function(&property.2, 1).map(|f| (f, false)),
        _ => None,
    }
}

struct Built {
    condition: Condition,
    is_unit_literal: bool,
}

fn field_reference(expr: &Expr) -> Option<&str> {
    let Expr::Custom(custom, ..) = expr else {
        return None;
    };
    if !custom
        .tokens
        .iter()
        .map(|token| token.as_str())
        .eq(["@", "{", "$ident$", "}"])
    {
        return None;
    }
    match custom.inputs.as_slice() {
        [Expr::Variable(info, ..)] => Some(info.1.as_str()),
        _ => None,
    }
}

fn adjacent(left: Position, right: Position) -> bool {
    match (left.line(), left.position(), right.line(), right.position()) {
        (Some(left_line), Some(left_column), Some(right_line), Some(right_column)) => {
            left_line == right_line && left_column.checked_add(1) == Some(right_column)
        }
        _ => true,
    }
}

fn explicit_value(expr: &Expr) -> bool {
    let Expr::Stmt(outer) = expr else {
        return false;
    };
    let [Stmt::Block(inner)] = outer.statements() else {
        return false;
    };
    adjacent(outer.position(), inner.position())
        && adjacent(inner.end_position(), outer.end_position())
}

fn requires_database(expression: &Expression<'_>, model: &Model) -> bool {
    let mut required = false;
    let mut skip_children_of = None;
    expression.walk(&mut Vec::new(), &mut |path| {
        if let Some(depth) = skip_children_of {
            if path.len() > depth {
                return true;
            }
            skip_children_of = None;
        }
        match path.last().copied() {
            Some(ASTNode::Expr(expr)) if explicit_value(expr) => {
                skip_children_of = Some(path.len());
            }
            Some(ASTNode::Expr(expr)) if field_reference(expr).is_some() => {
                required = true;
            }
            Some(ASTNode::Expr(Expr::Variable(info, ..)))
                if info.2.is_empty()
                    && model
                        .fields
                        .iter()
                        .any(|field| field.name == info.1.as_str()) =>
            {
                required = true;
            }
            Some(ASTNode::Expr(Expr::FnCall(call, ..)))
                if matches!(
                    function(&call.name, call.args.len()),
                    Some(
                        Function::CurrentDate
                            | Function::CurrentDateTime
                            | Function::ParseDate
                            | Function::ParseDateTime
                    )
                ) || matches!(call.name.as_str(), "like" | "ilike" | "matches") =>
            {
                required = true;
            }
            _ => {}
        }
        !required
    });
    required
}

// Give an error without a script position the position of the offending node.
pub(super) fn at(mut error: Box<EvalAltResult>, position: Position) -> Box<EvalAltResult> {
    if error.position().is_none() {
        error.set_position(position);
    }
    error
}

fn value_of(
    context: &mut EvalContext,
    block: &StmtBlock,
    model: &Model,
) -> Result<Condition, Box<EvalAltResult>> {
    match block.statements() {
        [Stmt::Expr(expr)] => translate(context, &Expression::from(&**expr), model),
        _ => Err(at(
            "conditional branches must be a single expression".into(),
            block.position(),
        )),
    }
}

// An `if`/`else if`/`else` expression becomes a `CASE`; a missing `else` is NULL, as in Rhai.
fn translate_if(
    context: &mut EvalContext,
    flow: &FlowControl,
    model: &Model,
) -> Result<Condition, Box<EvalAltResult>> {
    // Constant conditions are folded: a true arm ends the chain and a
    // false or NULL arm is dropped without translating its result.
    let mut branches = Vec::new();
    let mut flow = flow;
    let otherwise = loop {
        let when = translate(context, &Expression::from(&flow.expr), model)?;
        match &when {
            Condition::Value(value) if value.is_bool() => {
                if value.as_bool().unwrap_or(false) {
                    break Some(Box::new(value_of(context, &flow.body, model)?));
                }
            }
            Condition::Value(value) if value.is_unit() => {}
            _ => branches.push((when, value_of(context, &flow.body, model)?)),
        }
        match flow.branch.statements() {
            [] => break None,
            [Stmt::If(next, ..)] => flow = next,
            _ => break Some(Box::new(value_of(context, &flow.branch, model)?)),
        }
    };
    if branches.is_empty() {
        return Ok(otherwise.map_or(Condition::Value(Dynamic::UNIT), |result| *result));
    }
    Ok(Condition::Case {
        branches,
        otherwise,
    })
}

// Drop leading NULL constants, stop after the first non-null constant, and
// collapse to a single operand when nothing else can be NULL-checked.
fn fold_coalesce(arguments: Vec<Condition>) -> Condition {
    let mut kept = Vec::new();
    for argument in arguments {
        match &argument {
            Condition::Value(value) if value.is_unit() => continue,
            Condition::Value(_) => {
                kept.push(argument);
                break;
            }
            _ => kept.push(argument),
        }
    }
    match kept.len() {
        0 => Condition::Value(Dynamic::UNIT),
        1 => kept.remove(0),
        _ => Condition::Function {
            function: Function::Coalesce,
            arguments: kept,
        },
    }
}

pub(super) fn translate_filter(
    context: &mut EvalContext,
    expression: &Expression<'_>,
    model: &Model,
) -> Result<Condition, Box<EvalAltResult>> {
    let mut error: Option<Box<EvalAltResult>> = None;
    expression.walk(&mut Vec::new(), &mut |path| {
        match path.last().copied() {
            Some(ASTNode::Expr(expr)) if explicit_value(expr) => {
                error = Some(at(
                    "standalone filter `{{ ... }}` must be a database field, not a Rhai value"
                        .into(),
                    expr.position(),
                ));
            }
            Some(ASTNode::Expr(expr @ Expr::BoolConstant(true, ..))) => {
                error = Some(at(
                    "literal `where true` is not allowed; use `::all` for every row".into(),
                    expr.position(),
                ));
            }
            Some(ASTNode::Expr(expr @ Expr::Variable(info, ..)))
                if !info.2.is_empty()
                    || !model.fields.iter().any(|field| field.name == info.1.as_str()) =>
            {
                error = Some(at(
                    format!(
                        "standalone filter `{}` must be a database field, not a Rhai variable or constant",
                        info.1
                    )
                    .into(),
                    expr.position(),
                ));
            }
            _ => {}
        }
        false
    });
    if let Some(error) = error {
        return Err(error);
    }
    translate(context, expression, model)
}

pub(super) fn translate(
    context: &mut EvalContext,
    expression: &Expression<'_>,
    model: &Model,
) -> Result<Condition, Box<EvalAltResult>> {
    let mut nodes = Vec::new();
    let mut error: Option<Box<EvalAltResult>> = None;
    let mut skip_children_of = None;
    expression.walk(&mut Vec::new(), &mut |path| {
        if let Some(depth) = skip_children_of {
            if path.len() > depth {
                return true;
            }
            skip_children_of = None;
        }
        let Some(ASTNode::Expr(expr)) = path.last().copied() else {
            error = Some("statements are unsupported in database filters".into());
            return false;
        };
        if let Some(name) = field_reference(expr) {
            if !model.fields.iter().any(|field| field.name == name) {
                error = Some(at(
                    format!("unknown field `@{{{name}}}`").into(),
                    expr.position(),
                ));
                return false;
            }
            nodes.push((
                path.len(),
                Resolved::Value(Condition::Field(name.to_owned()), false),
                expr.position(),
            ));
            skip_children_of = Some(path.len());
            return true;
        }
        if !matches!(
            expr,
            Expr::Variable(..)
                | Expr::BoolConstant(..)
                | Expr::IntegerConstant(..)
                | Expr::FloatConstant(..)
                | Expr::CharConstant(..)
                | Expr::StringConstant(..)
                | Expr::Unit(..)
                | Expr::MethodCall(..)
                | Expr::Property(..)
        ) && !matches!(expr, Expr::Dot(pair, ..)
            if matches!(pair.lhs, Expr::MethodCall(..) | Expr::Property(..)))
            && !requires_database(&Expression::from(expr), model)
        {
            match context.eval_expression_tree(&Expression::from(expr)) {
                Ok(value) => {
                    nodes.push((
                        path.len(),
                        Resolved::Value(Condition::Value(value), false),
                        expr.position(),
                    ));
                    skip_children_of = Some(path.len());
                    return true;
                }
                Err(err) => {
                    error = Some(at(err, expr.position()));
                    return false;
                }
            }
        }
        let node: Result<Resolved, Box<EvalAltResult>> = match expr {
            Expr::Variable(info, ..) => {
                let name = info.1.as_str();
                let is_field =
                    info.2.is_empty() && model.fields.iter().any(|field| field.name == name);
                // Resolve only the name actually used in the expression:
                // unrelated scope variables must not trigger collision errors.
                let value = match context.eval_expression_tree(&Expression::from(expr)) {
                    Ok(value) => Some(value),
                    Err(error) if matches!(&*error, EvalAltResult::ErrorVariableNotFound(..)) => {
                        None
                    }
                    Err(err) => {
                        error = Some(at(err, expr.position()));
                        return false;
                    }
                };
                match (is_field, value) {
                    (true, Some(_)) => {
                        Err(format!(
                            "`{name}` is both a model field and a Rhai variable; use `@{{{name}}}` for the field or `{{{{ {name} }}}}` for the Rhai value"
                        ).into())
                    }
                    (true, None) => Ok(Resolved::Value(Condition::Field(name.to_owned()), false)),
                    (false, Some(value)) => Ok(Resolved::Value(Condition::Value(value), false)),
                    (false, None) => Err(format!("unknown field or variable `{name}`").into()),
                }
            }
            Expr::BoolConstant(..)
            | Expr::IntegerConstant(..)
            | Expr::FloatConstant(..)
            | Expr::CharConstant(..)
            | Expr::StringConstant(..)
            | Expr::Unit(..) => match context.eval_expression_tree(&Expression::from(expr)) {
                Ok(value) => Ok(Resolved::Value(
                    Condition::Value(value),
                    matches!(expr, Expr::Unit(..)),
                )),
                Err(err) => {
                    error = Some(at(err, expr.position()));
                    return false;
                }
            },
            Expr::And(..) => Ok(Resolved::Operator(Operator::And)),
            Expr::Stmt(block) => {
                let [Stmt::If(flow, ..)] = block.statements() else {
                    error = Some(at(
                        "unsupported statement in database expression".into(),
                        expr.position(),
                    ));
                    return false;
                };
                match translate_if(context, flow, model) {
                    Ok(case) => {
                        nodes.push((path.len(), Resolved::Value(case, false), expr.position()));
                        skip_children_of = Some(path.len());
                        return true;
                    }
                    Err(err) => {
                        error = Some(at(err, expr.position()));
                        return false;
                    }
                }
            }
            Expr::Or(..) => Ok(Resolved::Operator(Operator::Or)),
            Expr::Coalesce(..) => Ok(Resolved::Function(Function::Coalesce)),
            Expr::Dot(pair, flags, ..) if !flags.contains(ASTFlags::NEGATED) => {
                if method(&pair.lhs).is_some() {
                    Ok(Resolved::ChainTail)
                } else if matches!(&pair.rhs, Expr::Dot(..)) {
                    Ok(Resolved::Chain)
                } else {
                    match method(&pair.rhs) {
                        Some((function, is_method)) => Ok(Resolved::Method(function, is_method)),
                        None => Err("unsupported database function or argument count".into()),
                    }
                }
            }
            Expr::MethodCall(..) | Expr::Property(..)
                if matches!(
                    path.get(path.len().saturating_sub(2)),
                    Some(ASTNode::Expr(Expr::Dot(pair, flags, ..)))
                        if !flags.contains(ASTFlags::NEGATED)
                            && method(&pair.lhs).is_some()
                            && (std::ptr::eq(expr, &pair.lhs) || std::ptr::eq(expr, &pair.rhs))
                ) =>
            {
                match method(expr) {
                    Some((function, _)) => Ok(Resolved::ChainStep(function)),
                    None => Err("unsupported database function or argument count".into()),
                }
            }
            Expr::MethodCall(..) | Expr::Property(..)
                if matches!(
                    path.get(path.len().saturating_sub(2)),
                    Some(ASTNode::Expr(Expr::Dot(pair, flags, ..)))
                        if !flags.contains(ASTFlags::NEGATED)
                            && method(&pair.rhs).is_some()
                            && std::ptr::eq(expr, &pair.rhs)
                ) =>
            {
                match expr {
                    Expr::Property(..) => return true,
                    // The walker visits each argument beneath this node.
                    Expr::MethodCall(..) => Ok(Resolved::Arguments),
                    _ => Err("invalid database function arguments".into()),
                }
            }
            Expr::FnCall(call, ..)
                if matches!(call.op_token, Some(Token::Bang)) && call.args.len() == 1 =>
            {
                Ok(Resolved::Not)
            }
            Expr::FnCall(call, ..)
                if call.args.len() == 1
                    && matches!(call.op_token, Some(Token::Minus | Token::Plus)) =>
            {
                Ok(if matches!(call.op_token, Some(Token::Minus)) {
                    Resolved::Negate
                } else {
                    Resolved::Positive
                })
            }
            Expr::FnCall(call, ..) if call.is_operator_call() && call.args.len() == 2 => {
                let op = match call.op_token.as_ref() {
                    Some(Token::In | Token::NotIn) => {
                        // Rhai rewrites membership to contains(haystack, needle).
                        // For !in it wraps that call in a separate logical NOT.
                        nodes.push((path.len(), Resolved::Membership, expr.position()));
                        return true;
                    }
                    Some(Token::EqualsTo) => Operator::Eq,
                    Some(Token::NotEqualsTo) => Operator::Ne,
                    Some(Token::LessThan) => Operator::Lt,
                    Some(Token::LessThanEqualsTo) => Operator::Le,
                    Some(Token::GreaterThan) => Operator::Gt,
                    Some(Token::GreaterThanEqualsTo) => Operator::Ge,
                    Some(Token::Plus) => Operator::Add,
                    Some(Token::Minus) => Operator::Subtract,
                    Some(Token::Multiply) => Operator::Multiply,
                    Some(Token::Divide) => Operator::Divide,
                    Some(Token::Modulo) => Operator::Remainder,
                    _ => {
                        error = Some(at(
                            format!("unsupported database operator `{}`", call.name).into(),
                            expr.position(),
                        ));
                        return false;
                    }
                };
                Ok(Resolved::Operator(op))
            }
            Expr::FnCall(call, ..) if !call.is_qualified() => {
                if call.name == "contains" && call.args.len() == 2 {
                    nodes.push((path.len(), Resolved::Membership, expr.position()));
                    return true;
                }
                match function(&call.name, call.args.len()) {
                    Some(function) => Ok(Resolved::Function(function)),
                    None => Err(format!(
                        "unsupported database function or argument count `{}`",
                        call.name
                    )
                    .into()),
                }
            }
            _ => {
                error = Some(at(
                    "unsupported expression in database filter".into(),
                    expr.position(),
                ));
                return false;
            }
        };
        match node {
            Ok(node) => {
                nodes.push((path.len(), node, expr.position()));
                true
            }
            Err(err) => {
                error = Some(at(err, expr.position()));
                false
            }
        }
    });
    if let Some(error) = error {
        return Err(error);
    }
    // Walker paths give depths, not child counts. Count each node's direct
    // children before rebuilding the preorder sequence into a condition tree.
    let mut arities = vec![0; nodes.len()];
    let mut parents: Vec<usize> = Vec::new();
    for (index, (depth, ..)) in nodes.iter().enumerate() {
        while parents
            .last()
            .is_some_and(|parent| nodes[*parent].0 >= *depth)
        {
            parents.pop();
        }
        if let Some(parent) = parents.last() {
            arities[*parent] += 1;
        }
        parents.push(index);
    }
    let positions: Vec<Position> = nodes.iter().map(|(.., position)| *position).collect();
    let mut nodes = Nodes {
        items: nodes
            .into_iter()
            .map(|(_, node, _)| node)
            .zip(arities)
            .collect::<Vec<_>>()
            .into_iter(),
        positions,
        index: 0,
    };
    let condition = build(&mut nodes)?;
    if nodes.items.len() > 0 {
        return Err(at(
            "invalid database expression tree".into(),
            nodes.next_position(),
        ));
    }
    Ok(condition.condition)
}

// Preorder nodes with their script positions, so that errors found while
// rebuilding the tree point at the expression that caused them.
struct Nodes {
    items: std::vec::IntoIter<(Resolved, usize)>,
    positions: Vec<Position>,
    index: usize,
}

impl Nodes {
    // Position of the node `next` returns, or the last one when exhausted.
    fn next_position(&self) -> Position {
        self.positions
            .get(self.index)
            .or(self.positions.last())
            .copied()
            .unwrap_or(Position::NONE)
    }
}

impl Iterator for Nodes {
    type Item = (Resolved, usize);

    fn next(&mut self) -> Option<Self::Item> {
        self.index += 1;
        self.items.next()
    }
}

// Consume one preorder subtree, including its recorded direct children.
fn build(nodes: &mut Nodes) -> Result<Built, Box<EvalAltResult>> {
    let position = nodes.next_position();
    build_node(nodes).map_err(|error| at(error, position))
}

fn build_node(nodes: &mut Nodes) -> Result<Built, Box<EvalAltResult>> {
    match nodes.next() {
        Some((Resolved::Value(condition, is_unit_literal), 0)) => Ok(Built {
            condition,
            is_unit_literal,
        }),
        Some((Resolved::Not, 1)) => Ok(Built {
            condition: Condition::Not(Box::new(build(nodes)?.condition)),
            is_unit_literal: false,
        }),
        Some((Resolved::Negate, 1)) => Ok(Built {
            condition: Condition::Binary {
                op: Operator::Subtract,
                left: Box::new(Condition::Value(0_i64.into())),
                right: Box::new(build(nodes)?.condition),
            },
            is_unit_literal: false,
        }),
        Some((Resolved::Positive, 1)) => Ok(Built {
            condition: Condition::Binary {
                op: Operator::Add,
                left: Box::new(Condition::Value(0_i64.into())),
                right: Box::new(build(nodes)?.condition),
            },
            is_unit_literal: false,
        }),
        Some((Resolved::Membership, 2)) => {
            let haystack = build(nodes)?.condition;
            let needle = build(nodes)?.condition;
            let condition = match haystack {
                Condition::Value(ref value) if value.is::<rhai::Array>() => {
                    let values = value.clone_cast::<rhai::Array>();
                    if values.len() > MAX_MEMBERSHIP_VALUES {
                        return Err(format!(
                            "database membership lists cannot exceed {MAX_MEMBERSHIP_VALUES} elements"
                        )
                        .into());
                    }
                    if values.iter().any(rhai::Dynamic::is_unit) {
                        return Err("database membership lists cannot contain (); use an explicit null check".into());
                    }
                    Condition::In {
                        value: Box::new(needle),
                        values,
                    }
                }
                haystack => Condition::Function {
                    function: Function::Contains,
                    arguments: vec![haystack, needle],
                },
            };
            Ok(Built {
                condition,
                is_unit_literal: false,
            })
        }
        Some((Resolved::Function(function), arity)) => {
            let arguments = (0..arity)
                .map(|_| build(nodes).map(|arg| arg.condition))
                .collect::<Result<Vec<_>, _>>()?;
            let condition = if function == Function::Coalesce {
                fold_coalesce(arguments)
            } else {
                Condition::Function {
                    function,
                    arguments,
                }
            };
            Ok(Built {
                condition,
                is_unit_literal: false,
            })
        }
        Some((Resolved::Method(function, is_method), arity))
            if arity == if is_method { 2 } else { 1 } =>
        {
            let mut arguments = vec![build(nodes)?.condition];
            if is_method {
                let Some((Resolved::Arguments, count)) = nodes.next() else {
                    return Err("invalid database function arguments".into());
                };
                for _ in 0..count {
                    arguments.push(build(nodes)?.condition);
                }
            }
            Ok(Built {
                condition: Condition::Function {
                    function,
                    arguments,
                },
                is_unit_literal: false,
            })
        }
        Some((Resolved::Chain, 2)) => {
            let receiver = build(nodes)?.condition;
            Ok(Built {
                condition: build_chain(nodes, receiver)?,
                is_unit_literal: false,
            })
        }
        Some((Resolved::Operator(op), count))
            if count == 2 || (count > 2 && matches!(op, Operator::And | Operator::Or)) =>
        {
            let mut left = build(nodes)?;
            for _ in 1..count {
                let right = build(nodes)?;
                // Only a syntactic unit literal becomes a null check;
                // captured unit values remain ordinary parameters.
                let condition = if matches!(op, Operator::Eq | Operator::Ne)
                    && (right.is_unit_literal || left.is_unit_literal)
                {
                    let value = if right.is_unit_literal {
                        left.condition
                    } else {
                        right.condition
                    };
                    let is_null = Condition::IsNull(Box::new(value));
                    if op == Operator::Ne {
                        Condition::Not(Box::new(is_null))
                    } else {
                        is_null
                    }
                } else {
                    Condition::Binary {
                        op,
                        left: Box::new(left.condition),
                        right: Box::new(right.condition),
                    }
                };
                left = Built {
                    condition,
                    is_unit_literal: false,
                };
            }
            Ok(left)
        }
        _ => Err("invalid database expression tree".into()),
    }
}

fn build_chain(nodes: &mut Nodes, receiver: Condition) -> Result<Condition, Box<EvalAltResult>> {
    let position = nodes.next_position();
    build_chain_node(nodes, receiver).map_err(|error| at(error, position))
}

fn build_chain_node(
    nodes: &mut Nodes,
    receiver: Condition,
) -> Result<Condition, Box<EvalAltResult>> {
    match nodes.next() {
        Some((Resolved::ChainTail, 2)) => {
            let receiver = build_chain(nodes, receiver)?;
            build_chain(nodes, receiver)
        }
        Some((Resolved::ChainStep(function), arity)) => {
            let mut arguments = vec![receiver];
            for _ in 0..arity {
                arguments.push(build(nodes)?.condition);
            }
            Ok(Condition::Function {
                function,
                arguments,
            })
        }
        _ => Err("invalid database method chain".into()),
    }
}
