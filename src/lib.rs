//! Backend-neutral database read syntax.
//!
//! Applications register a backend on a Rhai engine with [`register`].
//!
//! The syntax callbacks resolve model metadata and capture Rhai values before
//! calling the backend. Backends validate native key types and capabilities,
//! execute the resulting request, and report unsupported operations as errors.
//! A keyed read returns one map; a filtered read returns an array subject to a
//! configurable limit. Neither kind returns a live, writable database object.

use std::collections::HashSet;
use std::sync::Arc;

use rhai::{Dynamic, Engine, EvalAltResult, EvalContext, Map, ParseError};
use syntax::SyntaxCaptures;

type RhaiResult = Result<Dynamic, Box<EvalAltResult>>;

#[cfg(all(feature = "db-decimal", feature = "db-big-decimal"))]
compile_error!("enable only one of `db-decimal` or `db-big-decimal`");

pub mod console;
#[cfg(any(
    all(feature = "db-sea-orm", feature = "db-sqlx"),
    all(feature = "db-sea-orm", feature = "db-diesel"),
    all(feature = "db-sqlx", feature = "db-diesel")
))]
compile_error!(
    "enable only one adapter feature: `db-sea-orm`, `db-sqlx` or `db-diesel` (one backend per engine)"
);
#[cfg(feature = "db-diesel")]
pub mod diesel;
mod expression;
#[cfg(any(feature = "db-sqlx", feature = "db-diesel"))]
mod plan;
#[cfg(feature = "db-sea-orm")]
pub mod sea_orm;
#[cfg(any(feature = "db-sea-orm", feature = "db-sqlx", feature = "db-diesel"))]
#[allow(clippy::too_many_arguments)]
mod sql;
#[cfg(feature = "db-sqlx")]
pub mod sqlx;
#[allow(
    clippy::needless_return,
    clippy::too_many_arguments,
    clippy::type_complexity,
    clippy::unnecessary_map_or,
    dead_code,
    non_snake_case
)]
mod syntax {
    include!("database.generated");
}

/// Common field types used for type-directed database parameter conversion.
///
/// Backends retain any additional native type information needed for precision,
/// range, nullability, or backend-specific values.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FieldType {
    /// A boolean.
    Boolean,
    /// An integer.
    Integer,
    /// A floating-point number.
    Float,
    /// An exact decimal number.
    Decimal,
    /// A text string.
    String,
    /// Binary data.
    Bytes,
    /// A date field.
    Date,
    /// A time of day.
    Time,
    /// A date/time without an offset.
    DateTime,
    /// A date/time with timezone or offset information.
    DateTimeWithOffset,
    /// A UUID.
    Uuid,
    /// JSON data, exchanged as JSON text.
    Json,
    /// A PostgreSQL array, exchanged as a Rhai array.
    Array,
    /// A backend-specific or otherwise unclassified type.
    Other,
}

/// Metadata about a field available to queries.
#[derive(Clone, Debug)]
pub struct Field {
    /// Field name.
    pub name: String,
    /// Field type.
    pub field_type: FieldType,
}

/// Metadata needed to interpret names, field types, and key lengths.
#[derive(Clone, Debug)]
pub struct Model {
    /// Fields available to queries.
    pub fields: Vec<Field>,
    /// Key fields in their declared order.
    pub key_fields: Vec<String>,
}

/// Optional information about one field exposed by a backend.
#[derive(Clone, Debug)]
pub struct FieldInfo {
    /// Script-facing field name.
    pub name: String,
    /// Whether the field accepts SQL null, when known.
    pub nullable: Option<bool>,
    /// Whether a default is known to exist.
    pub has_default: Option<bool>,
    /// Whether the backend knows values are generated automatically.
    pub generated: Option<bool>,
    /// Whether a value must be supplied on insert, when known.
    pub insert_required: Option<bool>,
}

/// An operation in a backend-neutral filter expression.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Operator {
    /// Equality.
    Eq,
    /// Inequality.
    Ne,
    /// Less than.
    Lt,
    /// Less than or equal.
    Le,
    /// Greater than.
    Gt,
    /// Greater than or equal.
    Ge,
    /// Boolean conjunction.
    And,
    /// Boolean disjunction.
    Or,
    /// Numeric addition.
    Add,
    /// Numeric subtraction.
    Subtract,
    /// Numeric multiplication.
    Multiply,
    /// Numeric division.
    Divide,
    /// Numeric remainder.
    Remainder,
}

/// A calendar or clock unit used by date/time functions.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DateUnit {
    /// Calendar year.
    Year,
    /// Calendar month.
    Month,
    /// Day.
    Day,
    /// Hour.
    Hour,
    /// Minute.
    Minute,
    /// Second.
    Second,
}

/// A database function with backend-independent meaning.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Function {
    /// String length in Unicode scalar values.
    Length,
    /// Concatenate strings.
    Concat,
    /// Convert a string to uppercase.
    Upper,
    /// Convert a string to lowercase.
    Lower,
    /// Trim whitespace from a string.
    Trim,
    /// Extract a substring using SQL's one-based indexing.
    Substring,
    /// Replace occurrences in a string.
    Replace,
    /// Test whether a string contains a literal substring.
    ///
    /// Database matching follows the backend's `LIKE` and collation behavior.
    Contains,
    /// Test whether a string starts with a literal substring.
    StartsWith,
    /// Test whether a string ends with a literal substring.
    EndsWith,
    /// Match a string against a database `LIKE` pattern.
    ///
    /// Unlike [`Function::Contains`], wildcard characters in the pattern
    /// retain their backend-defined meaning.
    Like,
    /// Match a string against a `LIKE` pattern, ignoring case.
    ///
    /// Uses `ILIKE` on PostgreSQL and `LOWER(..) LIKE LOWER(..)` elsewhere.
    ILike,
    /// Match a string against a regular expression.
    ///
    /// Uses `~` on PostgreSQL and `REGEXP_LIKE(.., 'c')` on MySQL. SQLite has no
    /// built-in regular expressions and rejects it. The pattern syntax is the
    /// database's own.
    Matches,
    /// Round a number.
    Round,
    /// Round a number down.
    Floor,
    /// Round a number up.
    Ceil,
    /// Absolute value.
    Abs,
    /// Sign of a number.
    Sign,
    /// Return the first non-null argument.
    Coalesce,
    /// Extract a calendar or clock component.
    DatePart(DateUnit),
    /// Add calendar or clock units. Month/year overflow clamps to month end.
    DateAdd(DateUnit),
    /// Subtract calendar or clock units. Month/year overflow clamps to month end.
    DateSubtract(DateUnit),
    /// Difference between two values in the given unit.
    ///
    /// Month/year differences count whole units by advancing the earlier
    /// value with month-end clamping; reversing the arguments reverses the
    /// sign. Timestamps use UTC and include fractional seconds.
    DateDifference(DateUnit),
    /// Truncate to the named calendar or clock unit.
    DateTruncate,
    /// Format using the documented common pattern subset.
    DateFormat,
    /// Convert an ISO 8601 string to a date.
    ParseDate,
    /// Convert an ISO 8601 string to a date/time.
    ParseDateTime,
    /// Current date at database execution time.
    CurrentDate,
    /// Current date/time at database execution time.
    CurrentDateTime,
}

/// An unevaluated database expression with Rhai values captured as parameters.
///
/// Field references remain symbolic for the backend to translate. Captured
/// values are not evaluated again while the backend executes the request.
#[derive(Clone, Debug)]
pub enum Condition {
    /// A model field.
    Field(String),
    /// A captured Rhai value.
    Value(Dynamic),
    /// A comparison or logical operation.
    Binary {
        /// Operator to apply.
        op: Operator,
        /// Left operand.
        left: Box<Condition>,
        /// Right operand.
        right: Box<Condition>,
    },
    /// An explicit null check. Literal `!= ()` negates this condition.
    ///
    /// A variable containing `()` is represented as [`Condition::Value`]
    /// instead, so normal SQL null comparison semantics are preserved.
    IsNull(Box<Condition>),
    /// Logical negation.
    Not(Box<Condition>),
    /// Membership in a non-null, bounded list of captured values.
    In {
        /// Expression to compare.
        value: Box<Condition>,
        /// Captured list elements.
        values: Vec<Dynamic>,
    },
    /// A database function applied to its arguments.
    Function {
        /// Function to apply.
        function: Function,
        /// Function arguments.
        arguments: Vec<Condition>,
    },
    /// A conditional (`CASE WHEN ... THEN ... END`) from a Rhai `if` expression.
    ///
    /// Branches are tried in order. Without `otherwise` the result is `NULL`.
    Case {
        /// Condition and result pairs.
        branches: Vec<(Condition, Condition)>,
        /// Result when no condition matches.
        otherwise: Option<Box<Condition>>,
    },
}

/// A read request after parsing and name resolution.
#[derive(Clone, Debug)]
pub enum Read {
    /// A lookup by all key fields, in the order specified by [`Model::key_fields`].
    Key(Vec<Dynamic>),
    /// A filtered read.
    Filter(Condition),
    /// A filtered read with ordering and pagination.
    Selection(Selection),
    /// The number of records matching a filter.
    Count(Condition),
    /// A keyed, filtered or selection read whose records also carry the named
    /// relations. A has-many relation is an array of maps under the relation
    /// name; a has-one or belongs-to relation is a map or `()`. Backends
    /// without relation support must reject this variant.
    With {
        /// The read that selects the parent records.
        read: Box<Read>,
        /// Relation names, unique and in the requested order.
        relations: Vec<String>,
        /// The most related records one relation may return per parent.
        max_related: usize,
    },
}

/// A sort direction.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SortDirection {
    /// Ascending sort.
    Asc,
    /// Descending sort.
    Desc,
}

/// One column sort key.
#[derive(Clone, Debug)]
pub struct SortKey {
    /// Column name.
    pub field: String,
    /// Sort direction.
    pub direction: SortDirection,
}

/// A composable filtered read selection.
#[derive(Clone, Debug)]
pub struct Selection {
    /// Filter expression.
    pub condition: Condition,
    /// Sort keys in requested order.
    pub order: Vec<SortKey>,
    /// Optional row offset.
    pub offset: Option<usize>,
    /// Optional row limit.
    pub limit: Option<usize>,
}

/// An assignment in an update.
#[derive(Clone, Debug)]
pub enum AssignmentOp {
    /// Replace the column value.
    Set,
    /// Add to the column value.
    Add,
    /// Subtract from the column value.
    Sub,
    /// Multiply the column value.
    Mul,
    /// Divide the column value.
    Div,
    /// Take the remainder of the column value.
    Rem,
}

/// A validated update assignment.
#[derive(Clone, Debug)]
pub struct Assignment {
    /// Target column.
    pub field: String,
    /// Assignment operation.
    pub op: AssignmentOp,
    /// Replacement or operand, including symbolic database fields.
    pub value: Condition,
}

/// A backend-neutral mutation.
#[derive(Clone, Debug)]
pub enum Mutation {
    /// Insert values into a model.
    Insert {
        /// Explicitly keyed values that must not overwrite an existing row.
        key: Option<Vec<Dynamic>>,
        /// Column values.
        values: Map,
    },
    /// Update matching rows.
    Update {
        /// Optional key or filter target.
        target: Option<Read>,
        /// Assignments to apply atomically.
        assignments: Vec<Assignment>,
        /// Explicit unrestricted-write intent.
        all: bool,
    },
    /// Delete matching rows.
    Delete {
        /// Optional key or filter target.
        target: Option<Read>,
        /// Explicit unrestricted-write intent.
        all: bool,
    },
}

/// The records returned by a read.
#[derive(Clone, Debug)]
pub enum ReadResult {
    /// One record for a keyed lookup.
    Record(Map),
    /// Records matching a filter.
    Records(Vec<Map>),
    /// The number of records matching a count read.
    Count(u64),
}

/// Records and counts returned by mutations.
#[derive(Clone, Debug)]
pub enum MutationResult {
    /// The stored record returned after an insert.
    Record(Map),
    /// Number of matched or deleted rows.
    Count(u64),
}

/// A backend receiving validated, backend-neutral read requests.
pub trait Backend: Send + Sync + 'static {
    /// Return visible model names for host completion, without a database request.
    ///
    /// Implementations must not expose models unavailable to this backend
    /// session. The default reports that enumeration is unsupported.
    fn model_names(&self) -> Result<Vec<String>, Box<EvalAltResult>> {
        Err("database model enumeration is unsupported".into())
    }

    /// Return locally registered metadata, or an error if it is unavailable.
    ///
    /// This must not issue a database request: the syntax handler uses the
    /// metadata to resolve names and validate key arity before a read.
    fn model(&self, name: &str) -> Result<Model, Box<EvalAltResult>>;

    /// Return locally available descriptive metadata, without fetching records.
    ///
    /// Unknown properties are represented by `None`. Descriptions must not
    /// expose fields omitted from [`Backend::model`].
    fn describe(&self, name: &str) -> Result<Vec<FieldInfo>, Box<EvalAltResult>> {
        Ok(self
            .model(name)?
            .fields
            .into_iter()
            .map(|field| FieldInfo {
                name: field.name,
                nullable: None,
                has_default: None,
                generated: None,
                insert_required: None,
            })
            .collect())
    }

    /// Execute a read. A keyed lookup returns one record or an error. For a
    /// filtered read, return up to `max_rows` records, without silently
    /// truncating before that limit. The caller uses one extra row to detect
    /// overflow. Key value types and backend capabilities must be checked
    /// before making a backend request. For date/time field comparisons,
    /// backends convert ISO 8601 string parameters using the field type.
    /// A backend implementing date/time parsing must permit configuring a
    /// default timezone for timestamps without offsets and reject ambiguous
    /// or nonexistent local times.
    fn read(
        &self,
        model: &str,
        read: Read,
        max_rows: usize,
    ) -> Result<ReadResult, Box<EvalAltResult>>;

    /// Execute a mutation. The default reports unsupported operations.
    fn mutate(
        &self,
        _model: &str,
        _mutation: Mutation,
    ) -> Result<MutationResult, Box<EvalAltResult>> {
        Err("unsupported database mutation".into())
    }

    /// Begin a transaction owned by this backend session.
    fn transaction_begin(&self) -> Result<(), Box<EvalAltResult>> {
        Err("database transactions are unsupported".into())
    }

    /// Commit the session's open transaction.
    fn transaction_commit(&self) -> Result<(), Box<EvalAltResult>> {
        Err("database transactions are unsupported".into())
    }

    /// Roll back the session's open transaction.
    fn transaction_rollback(&self) -> Result<(), Box<EvalAltResult>> {
        Err("database transactions are unsupported".into())
    }

    /// Begin a block transaction, which cannot be closed by manual commands.
    fn transaction_begin_block(&self) -> Result<(), Box<EvalAltResult>> {
        Err("block transactions are unsupported".into())
    }

    /// Finish the current block transaction.
    fn transaction_finish_block(&self, _commit: bool) -> Result<(), Box<EvalAltResult>> {
        Err("block transactions are unsupported".into())
    }
}

struct GuardedBackend<F> {
    backend: Arc<dyn Backend>,
    guard: F,
}

impl<F> Backend for GuardedBackend<F>
where
    F: Fn(&str, &Mutation) -> Result<(), Box<EvalAltResult>> + Send + Sync + 'static,
{
    fn model_names(&self) -> Result<Vec<String>, Box<EvalAltResult>> {
        self.backend.model_names()
    }

    fn model(&self, name: &str) -> Result<Model, Box<EvalAltResult>> {
        self.backend.model(name)
    }

    fn describe(&self, name: &str) -> Result<Vec<FieldInfo>, Box<EvalAltResult>> {
        self.backend.describe(name)
    }

    fn read(
        &self,
        model: &str,
        read: Read,
        max_rows: usize,
    ) -> Result<ReadResult, Box<EvalAltResult>> {
        self.backend.read(model, read, max_rows)
    }

    fn mutate(
        &self,
        model: &str,
        mutation: Mutation,
    ) -> Result<MutationResult, Box<EvalAltResult>> {
        (self.guard)(model, &mutation)?;
        self.backend.mutate(model, mutation)
    }

    fn transaction_begin(&self) -> Result<(), Box<EvalAltResult>> {
        self.backend.transaction_begin()
    }

    fn transaction_commit(&self) -> Result<(), Box<EvalAltResult>> {
        self.backend.transaction_commit()
    }

    fn transaction_rollback(&self) -> Result<(), Box<EvalAltResult>> {
        self.backend.transaction_rollback()
    }

    fn transaction_begin_block(&self) -> Result<(), Box<EvalAltResult>> {
        self.backend.transaction_begin_block()
    }

    fn transaction_finish_block(&self, commit: bool) -> Result<(), Box<EvalAltResult>> {
        self.backend.transaction_finish_block(commit)
    }
}

/// Wrap a backend with a policy invoked before each mutation.
///
/// Returning an error rejects the mutation without calling the wrapped backend.
/// Reads and drafts do not invoke the policy. Script expressions used to build
/// the mutation are evaluated before the policy, and the wrapped backend may
/// perform additional validation after it. This does not restrict direct
/// access to the wrapped backend or replace database permissions.
pub fn guard_mutations<F>(backend: Arc<dyn Backend>, guard: F) -> Arc<dyn Backend>
where
    F: Fn(&str, &Mutation) -> Result<(), Box<EvalAltResult>> + Send + Sync + 'static,
{
    Arc::new(GuardedBackend { backend, guard })
}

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
    syntax::register__rule(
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

/// Rhai version used by this crate.
pub use rhai;
