use std::sync::Arc;

use rhai::{Dynamic, EvalAltResult, Map};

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
