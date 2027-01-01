use std::collections::HashSet;
use std::sync::Arc;

use rhai::{Dynamic, Engine, EvalAltResult, EvalContext, Map, ParseError};

use crate::contract::{
    guard_mutations, Assignment, AssignmentOp, Backend, Condition, FieldType, Model, Mutation,
    MutationResult, Operator, Read, ReadResult, Selection, SortDirection, SortKey,
};
use crate::expression;
use crate::syntax::{self, SyntaxCaptures};

type RhaiResult = Result<Dynamic, Box<EvalAltResult>>;

/// Default maximum number of records returned by a filtered read.
pub const DEFAULT_ARRAY_LIMIT: usize = 100;

/// Maximum number of elements in one database membership list.
pub const MAX_MEMBERSHIP_VALUES: usize = 500;

/// Register keyed and filtered read syntax on `engine`.
///
/// Rhai supports one custom parser per starting keyword. Registering another
/// custom syntax beginning with `@` replaces this parser. This also registers
/// `like`, `ilike` and `matches` as engine-wide custom operators with the precedence of `in`.
/// Registering it can replace an existing custom operator of the same name.
pub fn register(engine: &mut Engine, backend: Arc<dyn Backend>) -> Result<(), ParseError> {
    register_with_limit(engine, backend, DEFAULT_ARRAY_LIMIT)
}

/// Register database syntax in read-only mode.
///
/// Reads and in-memory drafts remain available, but all database mutations
/// through this registration are rejected before reaching the backend.
/// This does not restrict direct access to the backend or database.
pub fn register_read_only(
    engine: &mut Engine,
    backend: Arc<dyn Backend>,
) -> Result<(), ParseError> {
    register_read_only_with_limit(engine, backend, DEFAULT_ARRAY_LIMIT)
}

/// Register read-only database syntax with a maximum result array length.
pub fn register_read_only_with_limit(
    engine: &mut Engine,
    backend: Arc<dyn Backend>,
    array_limit: usize,
) -> Result<(), ParseError> {
    let backend = guard_mutations(backend, |_, _| Err("database is read-only".into()));
    register_with_limit(engine, backend, array_limit)
}

/// Register database reads with a maximum filtered-result array length.
///
/// The backend is asked for one extra row so the handler can distinguish a
/// complete result at the limit from a result that would be truncated.
pub fn register_with_limit(
    engine: &mut Engine,
    backend: Arc<dyn Backend>,
    array_limit: usize,
) -> Result<(), ParseError> {
    // Rhai parses filter expressions itself, so infix `like` must be available
    // to the engine before the custom syntax captures its expression.
    for operator in ["like", "ilike", "matches"] {
        engine
            .register_custom_operator(operator, 110)
            .map_err(|error| {
                rhai::LexError::ImproperSymbol(operator.into(), error)
                    .into_err(rhai::Position::NONE)
            })?;
    }
    let lookup_backend = Arc::clone(&backend);
    let find_all_backend = Arc::clone(&backend);
    let draft_backend = Arc::clone(&backend);
    let insert_backend = Arc::clone(&backend);
    let keyed_insert_backend = Arc::clone(&backend);
    let keyed_update_backend = Arc::clone(&backend);
    let filtered_update_backend = Arc::clone(&backend);
    let all_update_backend = Arc::clone(&backend);
    let keyed_delete_backend = Arc::clone(&backend);
    let filtered_delete_backend = Arc::clone(&backend);
    let all_delete_backend = Arc::clone(&backend);
    let describe_backend = Arc::clone(&backend);
    let begin_backend = Arc::clone(&backend);
    let commit_backend = Arc::clone(&backend);
    let rollback_backend = Arc::clone(&backend);
    let transaction_backend = Arc::clone(&backend);
    let lazy_backend = Arc::clone(&backend);
    let extend_backend = Arc::clone(&backend);
    let backend_id = Arc::as_ptr(&backend).cast::<()>() as usize;
    engine.register_type_with_name::<LazyRelation>("Relation");
    syntax::register_symbol_rule(
        engine,
        positioned(move |context, captures| {
            let model = capture_expression(&captures, "model")?
                .get_string_value()
                .ok_or("invalid model name")?;
            let metadata = lookup_backend.model(model)?;
            // A dot key is a single literal string; bracket keys are evaluated
            // expressions. Check arity before evaluating any bracket expressions.
            let key_count = if captures
                .captures
                .iter()
                .any(|capture| capture.name == "dot_key")
            {
                1
            } else {
                captures
                    .captures
                    .iter()
                    .filter(|capture| capture.name == "key")
                    .count()
            };
            if key_count != metadata.key_fields.len() || key_count == 0 {
                return Err(format!(
                    "model `{model}` expects {} key components, got {key_count}",
                    metadata.key_fields.len()
                )
                .into());
            }
            let key = if captures
                .captures
                .iter()
                .any(|capture| capture.name == "dot_key")
            {
                vec![Dynamic::from(
                    capture_expression(&captures, "dot_key")?
                        .get_string_value()
                        .ok_or("invalid shorthand key")?
                        .to_owned(),
                )]
            } else {
                captures
                    .captures
                    .iter()
                    .filter(|capture| capture.name == "key")
                    .map(|capture| match &capture.value {
                        syntax::SyntaxCaptureValue::Expression(expr) => {
                            context.eval_expression_tree(expr)
                        }
                        _ => Err("invalid key capture".into()),
                    })
                    .collect::<Result<Vec<_>, _>>()?
            };
            let relations = relation_names(&captures)?;
            let read = if relations.is_empty() {
                Read::Key(key)
            } else {
                Read::With {
                    read: Box::new(Read::Key(key)),
                    relations,
                    max_related: array_limit,
                }
            };
            match lookup_backend.read(model, read, 1)? {
                ReadResult::Record(record) => Ok(record.into()),
                ReadResult::Records(_) => Err("backend returned an array for a keyed read".into()),
                ReadResult::Count(_) => Err("backend returned a count for a keyed read".into()),
            }
        }),
        positioned(move |context, captures| {
            handle_find(context, backend.as_ref(), &captures, array_limit, None)
        }),
        positioned(move |context, captures| {
            handle_find(
                context,
                find_all_backend.as_ref(),
                &captures,
                array_limit,
                None,
            )
        }),
        positioned(move |context, captures| {
            handle_draft(context, draft_backend.as_ref(), &captures)
        }),
        positioned(move |context, captures| {
            handle_insert(context, insert_backend.as_ref(), &captures, false)
        }),
        positioned(move |context, captures| {
            handle_insert(context, keyed_insert_backend.as_ref(), &captures, true)
        }),
        positioned(move |context, captures| {
            handle_update(
                context,
                keyed_update_backend.as_ref(),
                &captures,
                UpdateTarget::Key,
                false,
            )
        }),
        positioned(move |context, captures| {
            handle_update(
                context,
                filtered_update_backend.as_ref(),
                &captures,
                UpdateTarget::Filter,
                false,
            )
        }),
        positioned(move |context, captures| {
            handle_update(
                context,
                all_update_backend.as_ref(),
                &captures,
                UpdateTarget::All,
                true,
            )
        }),
        positioned(move |context, captures| {
            handle_delete(
                context,
                keyed_delete_backend.as_ref(),
                &captures,
                DeleteTarget::Key,
                false,
            )
        }),
        positioned(move |context, captures| {
            handle_delete(
                context,
                filtered_delete_backend.as_ref(),
                &captures,
                DeleteTarget::Filter,
                false,
            )
        }),
        positioned(move |_, captures| {
            let model = model_name(&captures)?;
            handle_mutation_result(
                all_delete_backend.as_ref(),
                model,
                Mutation::Delete {
                    target: None,
                    all: true,
                },
            )
        }),
        positioned(move |context, captures| {
            let name = model_name(&captures)?;
            let model = describe_backend.model(name)?;
            let details = describe_backend.describe(name)?;
            let width = model
                .fields
                .iter()
                .map(|field| field.name.chars().count())
                .max()
                .unwrap_or(0)
                .max("Field".len());
            let mut output = format!("{:<width$} | Info", "Field");
            for field in &model.fields {
                let info = details.iter().find(|detail| detail.name == field.name);
                let script_type = match field.field_type {
                    FieldType::Boolean => "bool",
                    FieldType::Integer => "int",
                    FieldType::Float => "float",
                    FieldType::Decimal => "decimal",
                    FieldType::Uuid => "string (UUID)",
                    FieldType::String => "string",
                    FieldType::Date => "string (date)",
                    FieldType::DateTime => "string (date/time)",
                    FieldType::DateTimeWithOffset => "string (date/time with offset)",
                    _ => "backend-specific",
                };
                let mut properties = vec![script_type.to_owned()];
                if let Some(position) = model.key_fields.iter().position(|key| key == &field.name) {
                    properties.push(format!("primary key {}", position + 1));
                }
                if let Some(nullable) = info.and_then(|detail| detail.nullable) {
                    properties.push(if nullable { "nullable" } else { "not null" }.to_owned());
                }
                if let Some(has_default) = info.and_then(|detail| detail.has_default) {
                    properties.push(
                        if has_default {
                            "default declared"
                        } else {
                            "no default"
                        }
                        .to_owned(),
                    );
                }
                if info.and_then(|detail| detail.generated) == Some(true) {
                    properties.push("generated".to_owned());
                }
                if let Some(required) = info.and_then(|detail| detail.insert_required) {
                    properties.push(
                        if required {
                            "required on insert"
                        } else {
                            "optional on insert"
                        }
                        .to_owned(),
                    );
                }
                output.push_str(&format!(
                    "\n{:<width$} | {}",
                    field.name,
                    properties.join(", ")
                ));
            }
            context.call_native_fn::<()>("print", (output,))?;
            Ok(Dynamic::UNIT)
        }),
        positioned(move |_, _| {
            begin_backend.transaction_begin()?;
            Ok(Dynamic::UNIT)
        }),
        positioned(move |_, _| {
            commit_backend.transaction_commit()?;
            Ok(Dynamic::UNIT)
        }),
        positioned(move |_, _| {
            rollback_backend.transaction_rollback()?;
            Ok(Dynamic::UNIT)
        }),
        positioned(move |context, captures| {
            let body = capture_expression(&captures, "body")?;
            transaction_backend.transaction_begin_block()?;
            match context.eval_expression_tree(body) {
                Ok(value) => {
                    transaction_backend.transaction_finish_block(true)?;
                    Ok(value)
                }
                Err(error) => {
                    if let Err(rollback) = transaction_backend.transaction_finish_block(false) {
                        return Err(
                            format!("{error}; transaction rollback failed: {rollback}").into()
                        );
                    }
                    Err(error)
                }
            }
        }),
        positioned(move |context, captures| {
            handle_lazy(context, lazy_backend.as_ref(), backend_id, &captures)
        }),
        positioned(move |context, captures| {
            handle_extend(
                context,
                extend_backend.as_ref(),
                backend_id,
                &captures,
                array_limit,
            )
        }),
        positioned(move |_, _| Err("`@{field}` is only valid inside a database expression".into())),
    )
}

/// Attach the position of the model name (else the first captured expression)
/// to errors that carry none. Backend errors are created without script
/// context, so this is where they get a position; errors raised at a specific
/// expression keep their own, more precise position.
fn positioned<F>(handler: F) -> impl Fn(&mut EvalContext, SyntaxCaptures<'_>) -> RhaiResult
where
    F: Fn(&mut EvalContext, SyntaxCaptures<'_>) -> RhaiResult,
{
    move |context, captures| {
        let position = captures
            .captures
            .iter()
            .find(|capture| capture.name == "model")
            .or_else(|| captures.captures.first())
            .map_or(rhai::Position::NONE, capture_position);
        handler(context, captures).map_err(|mut error| {
            if error.position().is_none() {
                error.set_position(position);
            }
            error
        })
    }
}

#[derive(Clone, Copy)]
enum UpdateTarget {
    Key,
    Filter,
    All,
}

#[derive(Clone, Copy)]
enum DeleteTarget {
    Key,
    Filter,
}

fn relation_names(
    captures: &syntax::SyntaxCaptures<'_>,
) -> Result<Vec<String>, Box<EvalAltResult>> {
    let mut names: Vec<String> = Vec::new();
    for capture in captures
        .captures
        .iter()
        .filter(|capture| capture.name == "relation")
    {
        let syntax::SyntaxCaptureValue::Expression(expr) = &capture.value else {
            return Err(expression::at(
                "invalid relation".into(),
                capture_position(capture),
            ));
        };
        let name = expr
            .get_string_value()
            .ok_or_else(|| expression::at("invalid relation name".into(), expr.position()))?;
        if names.iter().any(|existing| existing == name) {
            return Err(expression::at(
                format!("duplicate relation `{name}`").into(),
                expr.position(),
            ));
        }
        names.push(name.to_owned());
    }
    Ok(names)
}

fn capture_count(
    context: &mut rhai::EvalContext,
    captures: &syntax::SyntaxCaptures<'_>,
    name: &str,
) -> Result<Option<usize>, Box<EvalAltResult>> {
    let Some(capture) = captures
        .captures
        .iter()
        .find(|capture| capture.name == name)
    else {
        return Ok(None);
    };
    let syntax::SyntaxCaptureValue::Expression(expr) = &capture.value else {
        return Err(format!("invalid {name}").into());
    };
    let value =
        context
            .eval_expression_tree(expr)?
            .as_int()
            .map_err(|_| -> Box<EvalAltResult> {
                expression::at(format!("{name} must be an integer").into(), expr.position())
            })?;
    usize::try_from(value).map(Some).map_err(|_| {
        expression::at(
            format!("{name} must be non-negative").into(),
            expr.position(),
        )
    })
}

/// A read-only selection built by `@@model where ...`, with parameter values
/// captured at construction. `@(relation)` extends and runs it.
#[derive(Clone, Debug)]
struct LazyRelation {
    /// Identifies the backend that built it; a relation cannot run elsewhere.
    backend: usize,
    model: String,
    condition: Option<Condition>,
    order: Vec<SortKey>,
    offset: Option<usize>,
}

fn parse_sort(
    captures: &syntax::SyntaxCaptures<'_>,
    metadata: &Model,
) -> Result<Vec<SortKey>, Box<EvalAltResult>> {
    let mut order: Vec<SortKey> = Vec::new();
    for capture in captures
        .captures
        .iter()
        .filter(|capture| capture.name == "sort")
    {
        use syntax::SyntaxCaptureValue::{Expression, Group, Literal};
        let (expr, direction) = match &capture.value {
            Expression(expr)
            | Group([Literal("+"), Expression(expr)])
            | Group([Expression(expr), Literal("asc")]) => (*expr, SortDirection::Asc),
            Group([Literal("-"), Expression(expr)])
            | Group([Expression(expr), Literal("desc")]) => (*expr, SortDirection::Desc),
            _ => {
                return Err(expression::at(
                    "invalid sort key".into(),
                    capture_position(capture),
                ))
            }
        };
        let field = expr
            .get_string_value()
            .ok_or_else(|| expression::at("invalid sort field".into(), expr.position()))?;
        validate_field(metadata, field, expr.position())?;
        let key = SortKey {
            field: field.to_owned(),
            direction,
        };
        if order.iter().any(|existing| existing.field == key.field) {
            return Err(expression::at(
                format!("duplicate sort field `{}`", key.field).into(),
                expr.position(),
            ));
        }
        order.push(key);
    }
    Ok(order)
}

fn captured_filter(
    context: &mut rhai::EvalContext,
    captures: &syntax::SyntaxCaptures<'_>,
    metadata: &Model,
) -> Result<Option<Condition>, Box<EvalAltResult>> {
    if !captures
        .captures
        .iter()
        .any(|capture| capture.name == "filter")
    {
        return Ok(None);
    }
    let predicate = capture_expression(captures, "filter")?;
    expression::translate_filter(context, predicate, metadata).map(Some)
}

fn handle_lazy(
    context: &mut rhai::EvalContext,
    backend: &dyn Backend,
    backend_id: usize,
    captures: &syntax::SyntaxCaptures<'_>,
) -> Result<Dynamic, Box<EvalAltResult>> {
    let model = model_name(captures)?;
    let metadata = backend.model(model)?;
    Ok(Dynamic::from(LazyRelation {
        backend: backend_id,
        model: model.to_owned(),
        condition: captured_filter(context, captures, &metadata)?,
        order: parse_sort(captures, &metadata)?,
        offset: capture_count(context, captures, "offset")?,
    }))
}

fn handle_extend(
    context: &mut rhai::EvalContext,
    backend: &dyn Backend,
    backend_id: usize,
    captures: &syntax::SyntaxCaptures<'_>,
    array_limit: usize,
) -> Result<Dynamic, Box<EvalAltResult>> {
    let value = context.eval_expression_tree(capture_expression(captures, "lazy")?)?;
    let base = value
        .try_cast::<LazyRelation>()
        .ok_or("`@(...)` requires a lazy relation created with `@@`")?;
    if base.backend != backend_id {
        return Err("lazy relation belongs to a different database backend".into());
    }
    handle_find(context, backend, captures, array_limit, Some(&base))
}

fn handle_find(
    context: &mut rhai::EvalContext,
    backend: &dyn Backend,
    captures: &syntax::SyntaxCaptures<'_>,
    array_limit: usize,
    base: Option<&LazyRelation>,
) -> Result<Dynamic, Box<EvalAltResult>> {
    let model = match base {
        Some(base) => base.model.as_str(),
        None => model_name(captures)?,
    };
    let metadata = backend.model(model)?;
    // `::all` has no filter; every row matches. A lazy relation's filter is
    // combined with the extension's by conjunction.
    let condition = match (
        base.and_then(|base| base.condition.clone()),
        captured_filter(context, captures, &metadata)?,
    ) {
        (Some(left), Some(right)) => Condition::Binary {
            op: Operator::And,
            left: Box::new(left),
            right: Box::new(right),
        },
        (Some(condition), None) | (None, Some(condition)) => condition,
        (None, None) => Condition::Value(Dynamic::from(true)),
    };
    let has = |name: &str| captures.captures.iter().any(|capture| capture.name == name);

    let mut order = parse_sort(captures, &metadata)?;
    let mut offset = capture_count(context, captures, "offset")?;
    if let Some(base) = base {
        if !base.order.is_empty() {
            if !order.is_empty() {
                return Err("the lazy relation already has an order".into());
            }
            order = base.order.clone();
        }
        if base.offset.is_some() {
            if offset.is_some() {
                return Err("the lazy relation already has an offset".into());
            }
            offset = base.offset;
        }
    }
    let limit = capture_count(context, captures, "limit")?;
    let tail = capture_count(context, captures, "tail")?;

    let relations = relation_names(captures)?;
    if has("count") || has("exists") {
        if !relations.is_empty() {
            return Err("count and exists cannot load relations with `with`".into());
        }
        if !order.is_empty() || offset.is_some() {
            return Err("count and exists cannot be ordered or offset".into());
        }
        if has("count") {
            return match backend.read(model, Read::Count(condition), 1)? {
                ReadResult::Count(count) => i64::try_from(count)
                    .map(Dynamic::from)
                    .map_err(|_| "database count is too large".into()),
                _ => Err("backend returned an unexpected result for a count".into()),
            };
        }
        let read = Read::Selection(Selection {
            condition,
            order,
            offset: None,
            limit: Some(1),
        });
        return match backend.read(model, read, 1)? {
            ReadResult::Records(records) => Ok(Dynamic::from(!records.is_empty())),
            _ => Err("backend returned an unexpected result for exists".into()),
        };
    }

    // Positional reads have deterministic primary-key order and tie-breakers.
    if !order.is_empty()
        || offset.is_some()
        || limit.is_some()
        || tail.is_some()
        || has("first")
        || has("last")
    {
        if metadata.key_fields.is_empty() {
            return Err("positional reads require model key fields".into());
        }
        for field in &metadata.key_fields {
            if !order.iter().any(|key| key.field == *field) {
                order.push(SortKey {
                    field: field.clone(),
                    direction: SortDirection::Asc,
                });
            }
        }
    }

    // `last` and `tail` read from the reversed order, then restore the order.
    let reversed = has("last") || tail.is_some();
    if reversed {
        if offset.is_some() {
            return Err("offset cannot be combined with last or tail".into());
        }
        for key in &mut order {
            key.direction = match key.direction {
                SortDirection::Asc => SortDirection::Desc,
                SortDirection::Desc => SortDirection::Asc,
            };
        }
    }
    let single = has("first") || has("last");
    let requested = if single { Some(1) } else { limit.or(tail) };
    // An explicit count is returned exactly; an implicit one detects overflow
    // with one extra row rather than silently truncating.
    let (max_rows, result_limit) = match requested {
        Some(count) if count > array_limit => {
            return Err(format!("requested rows exceed the array limit of {array_limit}").into())
        }
        Some(count) => (count, count),
        None => (
            array_limit
                .checked_add(1)
                .ok_or("database array limit is too large")?,
            array_limit,
        ),
    };
    let read = if order.is_empty() && offset.is_none() && requested.is_none() {
        Read::Filter(condition)
    } else {
        Read::Selection(Selection {
            condition,
            order,
            offset,
            limit: requested,
        })
    };
    let read = if relations.is_empty() {
        read
    } else {
        Read::With {
            read: Box::new(read),
            relations,
            max_related: array_limit,
        }
    };
    match backend.read(model, read, max_rows)? {
        ReadResult::Records(mut records) if records.len() <= result_limit => {
            if reversed {
                records.reverse();
            }
            if single {
                Ok(records.pop().map_or(Dynamic::UNIT, Dynamic::from))
            } else {
                Ok(records
                    .into_iter()
                    .map(Dynamic::from)
                    .collect::<rhai::Array>()
                    .into())
            }
        }
        ReadResult::Records(_) => {
            Err(format!("database result exceeds the array limit of {result_limit}").into())
        }
        ReadResult::Record(_) => Err("backend returned a record for a filtered read".into()),
        _ => Err("backend returned an unexpected result for a filtered read".into()),
    }
}

fn handle_draft(
    context: &mut rhai::EvalContext,
    backend: &dyn Backend,
    captures: &syntax::SyntaxCaptures<'_>,
) -> Result<Dynamic, Box<EvalAltResult>> {
    let metadata = backend.model(model_name(captures)?)?;
    if captures
        .captures
        .iter()
        .any(|capture| capture.name == "patch")
    {
        return Ok(mutation_values(context, captures, &metadata)?.into());
    }
    Ok(Map::new().into())
}

fn handle_insert(
    context: &mut rhai::EvalContext,
    backend: &dyn Backend,
    captures: &syntax::SyntaxCaptures<'_>,
    keyed: bool,
) -> Result<Dynamic, Box<EvalAltResult>> {
    let model = model_name(captures)?;
    let metadata = backend.model(model)?;
    let key = if keyed {
        Some(read_key(context, captures, &metadata)?)
    } else {
        None
    };
    let values = mutation_values(context, captures, &metadata)?;
    if key.is_some() {
        for field in &metadata.key_fields {
            if values.contains_key(field.as_str()) {
                return Err(format!("key field `{field}` is supplied more than once").into());
            }
        }
    }
    handle_mutation_result(backend, model, Mutation::Insert { key, values })
}

fn handle_update(
    context: &mut rhai::EvalContext,
    backend: &dyn Backend,
    captures: &syntax::SyntaxCaptures<'_>,
    target_kind: UpdateTarget,
    all: bool,
) -> Result<Dynamic, Box<EvalAltResult>> {
    let model = model_name(captures)?;
    let metadata = backend.model(model)?;
    let target = match target_kind {
        UpdateTarget::Key => Some(Read::Key(read_key(context, captures, &metadata)?)),
        UpdateTarget::Filter => {
            let filter = capture_expression(captures, "filter")?;
            Some(Read::Filter(expression::translate_filter(
                context, filter, &metadata,
            )?))
        }
        UpdateTarget::All => None,
    };
    let assignments = mutation_assignments(context, captures, &metadata)?;
    if assignments.is_empty() {
        return Err("an update requires at least one assignment".into());
    }
    handle_mutation_result(
        backend,
        model,
        Mutation::Update {
            target,
            assignments,
            all,
        },
    )
}

fn handle_delete(
    context: &mut rhai::EvalContext,
    backend: &dyn Backend,
    captures: &syntax::SyntaxCaptures<'_>,
    target_kind: DeleteTarget,
    all: bool,
) -> Result<Dynamic, Box<EvalAltResult>> {
    let model = model_name(captures)?;
    let metadata = backend.model(model)?;
    let target = match target_kind {
        DeleteTarget::Key => Some(Read::Key(read_key(context, captures, &metadata)?)),
        DeleteTarget::Filter => {
            let filter = capture_expression(captures, "filter")?;
            Some(Read::Filter(expression::translate_filter(
                context, filter, &metadata,
            )?))
        }
    };
    handle_mutation_result(backend, model, Mutation::Delete { target, all })
}

fn model_name<'a>(captures: &'a syntax::SyntaxCaptures<'a>) -> Result<&'a str, Box<EvalAltResult>> {
    capture_expression(captures, "model")?
        .get_string_value()
        .ok_or_else(|| "invalid model name".into())
}

fn read_key(
    context: &mut rhai::EvalContext,
    captures: &syntax::SyntaxCaptures<'_>,
    metadata: &Model,
) -> Result<Vec<Dynamic>, Box<EvalAltResult>> {
    let key_captures: Vec<_> = captures
        .captures
        .iter()
        .filter(|capture| capture.name == "key")
        .collect();
    if key_captures.len() != metadata.key_fields.len() || key_captures.is_empty() {
        return Err(format!(
            "model expects {} key components, got {}",
            metadata.key_fields.len(),
            key_captures.len()
        )
        .into());
    }
    let values = key_captures
        .iter()
        .map(|capture| match &capture.value {
            syntax::SyntaxCaptureValue::Expression(expr) => context.eval_expression_tree(expr),
            _ => Err("invalid key capture".into()),
        })
        .collect::<Result<Vec<_>, _>>()?;
    if let Some(index) = values.iter().position(Dynamic::is_unit) {
        return Err(expression::at(
            "database key cannot be null".into(),
            capture_position(key_captures[index]),
        ));
    }
    Ok(values)
}

fn mutation_values(
    context: &mut rhai::EvalContext,
    captures: &syntax::SyntaxCaptures<'_>,
    metadata: &Model,
) -> Result<Map, Box<EvalAltResult>> {
    let mut values = Map::new();
    if let Some(patch) = captures
        .captures
        .iter()
        .find(|capture| capture.name == "patch")
    {
        let value = match &patch.value {
            syntax::SyntaxCaptureValue::Expression(expr) => context.eval_expression_tree(expr)?,
            _ => return Err("invalid patch capture".into()),
        };
        values = value.try_cast::<Map>().ok_or_else(|| {
            expression::at(
                "insert or update patch must evaluate to a map".into(),
                capture_position(patch),
            )
        })?;
        for field in values.keys() {
            validate_field(metadata, field, capture_position(patch))?;
        }
        return Ok(values);
    }

    let fields: Vec<_> = captures
        .captures
        .iter()
        .filter(|capture| capture.name == "field")
        .collect();
    let assigned_values: Vec<_> = captures
        .captures
        .iter()
        .filter(|capture| capture.name == "value")
        .collect();
    if fields.is_empty() || fields.len() != assigned_values.len() {
        return Err("invalid inline assignments".into());
    }
    let mut seen = HashSet::new();
    for (field, assigned_value) in fields.into_iter().zip(assigned_values) {
        let field_position = capture_position(field);
        let field = match &field.value {
            syntax::SyntaxCaptureValue::Expression(expr) => expr
                .get_string_value()
                .ok_or_else(|| expression::at("invalid assignment field".into(), field_position))?,
            _ => {
                return Err(expression::at(
                    "invalid assignment field".into(),
                    field_position,
                ))
            }
        };
        validate_field(metadata, field, field_position)?;
        if !seen.insert(field.to_owned()) {
            return Err(expression::at(
                format!("field `{field}` is assigned more than once").into(),
                field_position,
            ));
        }
        let value = match &assigned_value.value {
            syntax::SyntaxCaptureValue::Expression(expr) => {
                match expression::translate(context, expr, metadata)? {
                    Condition::Value(value) => value,
                    _ => {
                        return Err(expression::at(
                            "inline assignment values cannot reference database fields".into(),
                            expr.position(),
                        ))
                    }
                }
            }
            _ => {
                return Err(expression::at(
                    "invalid assignment value".into(),
                    capture_position(assigned_value),
                ))
            }
        };
        values.insert(field.into(), value);
    }
    Ok(values)
}

fn mutation_assignments(
    context: &mut rhai::EvalContext,
    captures: &syntax::SyntaxCaptures<'_>,
    metadata: &Model,
) -> Result<Vec<Assignment>, Box<EvalAltResult>> {
    if captures
        .captures
        .iter()
        .any(|capture| capture.name == "patch")
    {
        return Ok(mutation_values(context, captures, metadata)?
            .into_iter()
            .map(|(field, value)| Assignment {
                field: field.to_string(),
                op: AssignmentOp::Set,
                value: Condition::Value(value),
            })
            .collect());
    }

    let fields: Vec<_> = captures
        .captures
        .iter()
        .filter(|capture| capture.name == "field")
        .collect();
    let values: Vec<_> = captures
        .captures
        .iter()
        .filter(|capture| capture.name == "value")
        .collect();
    let operators: Vec<_> = captures
        .branches
        .iter()
        .filter(|branch| branch.label == "op")
        .collect();
    if fields.len() != values.len() || fields.len() != operators.len() {
        return Err("invalid inline assignments".into());
    }
    let mut assignments = Vec::new();
    let mut seen = HashSet::new();
    for ((field, value), operator) in fields.into_iter().zip(values).zip(operators) {
        let syntax::SyntaxCaptureValue::Expression(field) = &field.value else {
            return Err(expression::at(
                "invalid assignment field".into(),
                capture_position(field),
            ));
        };
        let name = field
            .get_string_value()
            .ok_or_else(|| expression::at("invalid assignment field".into(), field.position()))?;
        validate_field(metadata, name, field.position())?;
        if !seen.insert(name.to_owned()) {
            return Err(expression::at(
                format!("field `{name}` is assigned more than once").into(),
                field.position(),
            ));
        }
        let syntax::SyntaxCaptureValue::Expression(value) = &value.value else {
            return Err(expression::at(
                "invalid assignment value".into(),
                capture_position(value),
            ));
        };
        assignments.push(Assignment {
            field: name.to_owned(),
            op: match operator.choice {
                Some(0) => AssignmentOp::Set,
                Some(1) => AssignmentOp::Add,
                Some(2) => AssignmentOp::Sub,
                Some(3) => AssignmentOp::Mul,
                Some(4) => AssignmentOp::Div,
                Some(5) => AssignmentOp::Rem,
                _ => return Err("invalid assignment operator".into()),
            },
            value: expression::translate(context, value, metadata)?,
        });
    }
    Ok(assignments)
}

fn validate_field(
    metadata: &Model,
    field: &str,
    position: rhai::Position,
) -> Result<(), Box<EvalAltResult>> {
    if metadata.fields.iter().any(|item| item.name == field) {
        Ok(())
    } else {
        Err(expression::at(
            format!("unknown database field `{field}`").into(),
            position,
        ))
    }
}

fn capture_position(capture: &syntax::SyntaxNamedCapture<'_>) -> rhai::Position {
    match &capture.value {
        syntax::SyntaxCaptureValue::Expression(expr) => expr.position(),
        _ => rhai::Position::NONE,
    }
}

fn handle_mutation_result(
    backend: &dyn Backend,
    model: &str,
    mutation: Mutation,
) -> Result<Dynamic, Box<EvalAltResult>> {
    let insert = matches!(mutation, Mutation::Insert { .. });
    match (insert, backend.mutate(model, mutation)?) {
        (true, MutationResult::Record(record)) => Ok(record.into()),
        (false, MutationResult::Count(count)) => Ok(i64::try_from(count)
            .map_err(|_| "mutation count exceeds Rhai's integer range")?
            .into()),
        (true, _) => Err("backend returned an unexpected result for an insert".into()),
        (false, _) => Err("backend returned an unexpected result for a mutation".into()),
    }
}

fn capture_expression<'a>(
    captures: &'a syntax::SyntaxCaptures<'a>,
    name: &str,
) -> Result<&'a rhai::Expression<'a>, Box<EvalAltResult>> {
    match captures
        .captures
        .iter()
        .find(|capture| capture.name == name)
    {
        Some(syntax::SyntaxNamedCapture {
            value: syntax::SyntaxCaptureValue::Expression(expr),
            ..
        }) => Ok(expr),
        _ => Err(format!("missing or invalid `{name}` capture").into()),
    }
}
