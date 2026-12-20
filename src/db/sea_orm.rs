//! SeaORM 2.x adapter for registered entities.
//!
//! The application supplies its existing pool and registers entity types under
//! script-facing names. Requests are translated using those entity definitions,
//! then run on a dedicated worker while the synchronous caller waits.
//! Only the scalar types and functions implemented below are currently
//! supported; other requests return errors rather than being filtered in memory.

use std::collections::HashMap;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::{mpsc, Arc};

use rhai::{Dynamic, EvalAltResult, Map};
use sea_orm::sea_query::{Alias, BinOper, Expr, ExprTrait, Func, LikeExpr, Value};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ColumnType, DatabaseBackend, DatabaseConnection, EntityTrait,
    IdenStatic, Iterable, ModelTrait, PaginatorTrait, PrimaryKeyToColumn, QueryFilter, QueryOrder,
    QuerySelect,
};

use super::{
    AssignmentOp, Backend, Condition, Field, FieldType, Function, Model, Mutation, MutationResult,
    Operator, Read, ReadResult, SortDirection,
};

enum JobOutput {
    Read(ReadResult),
    Mutation(MutationResult),
}

// Erase the entity-specific query type so different entities share one worker.
type Query = Pin<Box<dyn Future<Output = Result<JobOutput, String>> + Send>>;
// Each request carries its own synchronous response channel.
type Job = (Query, mpsc::SyncSender<Result<JobOutput, String>>);

// Entity-specific metadata and query construction stay behind this interface;
// constructing a query validates it but does not execute it.
trait RegisteredModel: Send + Sync {
    fn metadata(&self) -> Model;
    fn query(&self, db: DatabaseConnection, read: Read, max_rows: usize) -> Result<Query, String>;
    fn mutation(&self, db: DatabaseConnection, mutation: Mutation) -> Result<Query, String>;
}

struct Entity<E>(PhantomData<E>);

impl<E> RegisteredModel for Entity<E>
where
    E: EntityTrait + Send + Sync + 'static,
    E::Model: Send + Sync + 'static,
    E::ActiveModel: Send + 'static,
{
    fn metadata(&self) -> Model {
        Model {
            fields: E::Column::iter()
                .map(|column| Field {
                    name: column.as_str().to_owned(),
                    field_type: common_type(column.def().get_column_type()),
                })
                .collect(),
            key_fields: E::PrimaryKey::iter()
                .map(|key| key.into_column().as_str().to_owned())
                .collect(),
        }
    }

    fn query(&self, db: DatabaseConnection, read: Read, max_rows: usize) -> Result<Query, String> {
        let dialect = database_dialect(&db)?;
        if let Read::Count(condition) = read {
            let query = E::find().filter(expression::<E>(&condition, None, dialect)?);
            return Ok(Box::pin(async move {
                let count = query.count(&db).await.map_err(|error| error.to_string())?;
                Ok(JobOutput::Read(ReadResult::Count(count)))
            }));
        }
        // The entity query returns every model column. Reject unsupported
        // result types before sending any request to the database.
        validate_result_types::<E>()?;
        let mut query = E::find();
        let keyed = match read {
            Read::Count(_) => unreachable!("count reads return before building an entity query"),
            Read::Key(values) => {
                // SeaORM's primary-key iteration supplies the declared order;
                // bind every component rather than treating a partial key as a filter.
                let columns: Vec<_> = E::PrimaryKey::iter()
                    .map(PrimaryKeyToColumn::into_column)
                    .collect();
                if values.len() != columns.len() || values.is_empty() {
                    return Err("invalid number of key components".into());
                }
                for (column, value) in columns.into_iter().zip(values) {
                    if value.is_unit() {
                        return Err(format!("key `{}` cannot be null", column.as_str()));
                    }
                    let value = sql_value(&value, Some(column.def().get_column_type()))?;
                    query = query.filter(Expr::col(column.as_column_ref()).eq(Expr::val(value)));
                }
                true
            }
            Read::Filter(condition) => {
                query = query.filter(expression::<E>(&condition, None, dialect)?);
                // The caller supplies its array limit plus one for overflow detection.
                let limit = u64::try_from(max_rows)
                    .map_err(|_| "database array limit is too large".to_owned())?;
                query = query.limit(limit);
                false
            }
            Read::Selection(selection) => {
                query = query.filter(expression::<E>(&selection.condition, None, dialect)?);
                for sort in selection.order {
                    let column = column::<E>(&sort.field)?;
                    match sort.direction {
                        SortDirection::Asc => query = query.order_by_asc(column),
                        SortDirection::Desc => query = query.order_by_desc(column),
                    }
                }
                if let Some(offset) = selection.offset {
                    let offset = u64::try_from(offset)
                        .map_err(|_| "database offset is too large".to_owned())?;
                    query = query.offset(offset);
                }
                let requested_limit = selection
                    .limit
                    .map(u64::try_from)
                    .transpose()
                    .map_err(|_| "database limit is too large".to_owned())?;
                if let Some(limit) = requested_limit {
                    let fetch = limit.checked_add(1).ok_or("database limit is too large")?;
                    query = query.limit(std::cmp::min(
                        fetch,
                        u64::try_from(max_rows).unwrap_or(u64::MAX),
                    ));
                } else {
                    let limit = u64::try_from(max_rows)
                        .map_err(|_| "database array limit is too large".to_owned())?;
                    query = query.limit(limit);
                }
                false
            }
        };
        Ok(Box::pin(async move {
            if keyed {
                let model = query
                    .one(&db)
                    .await
                    .map_err(|error| error.to_string())?
                    .ok_or_else(|| "record not found".to_owned())?;
                Ok(JobOutput::Read(ReadResult::Record(record::<E>(&model)?)))
            } else {
                let models = query.all(&db).await.map_err(|error| error.to_string())?;
                let records = models
                    .iter()
                    .map(record::<E>)
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(JobOutput::Read(ReadResult::Records(records)))
            }
        }))
    }

    fn mutation(&self, db: DatabaseConnection, mutation: Mutation) -> Result<Query, String> {
        let dialect = database_dialect(&db)?;
        match mutation {
            Mutation::Insert { key, values } => {
                validate_result_types::<E>()?;
                let mut active = E::ActiveModel::default();
                for (name, value) in values {
                    let col = column::<E>(&name)?;
                    let ty = col.def().get_column_type().clone();
                    let native = sql_value(&value, Some(&ty))?;
                    active
                        .try_set(col, native)
                        .map_err(|error| error.to_string())?;
                }
                if let Some(key_values) = key {
                    let columns: Vec<_> = E::PrimaryKey::iter()
                        .map(PrimaryKeyToColumn::into_column)
                        .collect();
                    if key_values.len() != columns.len() {
                        return Err("invalid number of key components".into());
                    }
                    for (col, value) in columns.iter().copied().zip(key_values) {
                        let native = sql_value(&value, Some(col.def().get_column_type()))?;
                        active
                            .try_set(col, native)
                            .map_err(|error| error.to_string())?;
                    }
                }
                Ok(Box::pin(async move {
                    let inserted = E::insert(active)
                        .exec(&db)
                        .await
                        .map_err(|error| error.to_string())?;
                    let model = E::find_by_id(inserted.last_insert_id)
                        .one(&db)
                        .await
                        .map_err(|error| error.to_string())?
                        .ok_or_else(|| "inserted record could not be read".to_owned())?;
                    Ok(JobOutput::Mutation(MutationResult::Record(record::<E>(
                        &model,
                    )?)))
                }))
            }
            Mutation::Update {
                target,
                assignments,
                all,
            } => {
                let mut update = E::update_many();
                for assignment in assignments {
                    let col = column::<E>(&assignment.field)?;
                    if E::PrimaryKey::from_column(col).is_some() {
                        return Err(format!(
                            "primary key field `{}` cannot be updated",
                            assignment.field
                        ));
                    }
                    let ty = col.def().get_column_type().clone();
                    let op = match assignment.op {
                        AssignmentOp::Set => None,
                        AssignmentOp::Add => Some(Operator::Add),
                        AssignmentOp::Sub => Some(Operator::Subtract),
                        AssignmentOp::Mul => Some(Operator::Multiply),
                        AssignmentOp::Div => Some(Operator::Divide),
                        AssignmentOp::Rem => Some(Operator::Remainder),
                    };
                    let value = if let Some(op) = op {
                        Condition::Binary {
                            op,
                            left: Box::new(Condition::Field(assignment.field)),
                            right: Box::new(assignment.value),
                        }
                    } else {
                        assignment.value
                    };
                    let expr = expression::<E>(&value, Some(&ty), dialect)?;
                    update = update.col_expr(col, expr);
                }
                let mut has_filter = false;
                if let Some(target) = target {
                    match target {
                        Read::Key(values) => {
                            let columns: Vec<_> = E::PrimaryKey::iter()
                                .map(PrimaryKeyToColumn::into_column)
                                .collect();
                            if values.len() != columns.len() {
                                return Err("invalid number of key components".into());
                            }
                            for (col, value) in columns.into_iter().zip(values) {
                                let native = sql_value(&value, Some(col.def().get_column_type()))?;
                                update = update
                                    .filter(Expr::col(col.as_column_ref()).eq(Expr::val(native)));
                            }
                            has_filter = true;
                        }
                        Read::Filter(condition) => {
                            update = update.filter(expression::<E>(&condition, None, dialect)?);
                            has_filter = true;
                        }
                        Read::Selection(selection) => {
                            if !selection.order.is_empty()
                                || selection.limit.is_some()
                                || selection.offset.is_some()
                            {
                                return Err("ordered or limited writes are unsupported".into());
                            }
                            update = update.filter(expression::<E>(
                                &selection.condition,
                                None,
                                dialect,
                            )?);
                            has_filter = true;
                        }
                        Read::Count(_) => return Err("a count cannot be a write target".into()),
                    }
                }
                if !all && !has_filter {
                    return Err("unrestricted update requires `all`".into());
                }
                if all && has_filter {
                    return Err("`all` cannot be combined with a targeted update".into());
                }
                Ok(Box::pin(async move {
                    let result = update.exec(&db).await.map_err(|error| error.to_string())?;
                    Ok(JobOutput::Mutation(MutationResult::Count(
                        result.rows_affected,
                    )))
                }))
            }
            Mutation::Delete { target, all } => {
                let mut delete = E::delete_many();
                let mut has_filter = false;
                if let Some(target) = target {
                    match target {
                        Read::Key(values) => {
                            let columns: Vec<_> = E::PrimaryKey::iter()
                                .map(PrimaryKeyToColumn::into_column)
                                .collect();
                            if values.len() != columns.len() {
                                return Err("invalid number of key components".into());
                            }
                            for (col, value) in columns.into_iter().zip(values) {
                                let native = sql_value(&value, Some(col.def().get_column_type()))?;
                                delete = delete
                                    .filter(Expr::col(col.as_column_ref()).eq(Expr::val(native)));
                            }
                            has_filter = true;
                        }
                        Read::Filter(condition) => {
                            delete = delete.filter(expression::<E>(&condition, None, dialect)?);
                            has_filter = true;
                        }
                        Read::Selection(selection) => {
                            if !selection.order.is_empty()
                                || selection.limit.is_some()
                                || selection.offset.is_some()
                            {
                                return Err("ordered or limited writes are unsupported".into());
                            }
                            delete = delete.filter(expression::<E>(
                                &selection.condition,
                                None,
                                dialect,
                            )?);
                            has_filter = true;
                        }
                        Read::Count(_) => return Err("a count cannot be a write target".into()),
                    }
                }
                if !all && !has_filter {
                    return Err("unrestricted delete requires `all`".into());
                }
                if all && has_filter {
                    return Err("`all` cannot be combined with a targeted delete".into());
                }
                Ok(Box::pin(async move {
                    let result = delete.exec(&db).await.map_err(|error| error.to_string())?;
                    Ok(JobOutput::Mutation(MutationResult::Count(
                        result.rows_affected,
                    )))
                }))
            }
        }
    }
}

fn validate_result_types<E: EntityTrait>() -> Result<(), String> {
    for column in E::Column::iter() {
        if !matches!(
            common_type(column.def().get_column_type()),
            FieldType::Boolean | FieldType::Integer | FieldType::Float | FieldType::String
        ) {
            return Err(format!(
                "unsupported SeaORM result type for field `{}`",
                column.as_str()
            ));
        }
    }
    Ok(())
}

fn database_dialect(db: &DatabaseConnection) -> Result<DatabaseBackend, String> {
    if matches!(db.inner, sea_orm::DatabaseConnectionType::Disconnected) {
        Err("database connection is disconnected".into())
    } else {
        Ok(db.get_database_backend())
    }
}

/// A SeaORM backend using one application-provided connection pool.
///
/// The application must keep the runtime driving the pool alive while a
/// synchronous console call waits. Run an async-hosted console on a separate
/// blocking thread, not directly on the runtime thread. In particular,
/// blocking a current-thread runtime that the pool needs can deadlock.
pub struct SeaOrmBackend {
    db: DatabaseConnection,
    models: HashMap<String, Arc<dyn RegisteredModel>>,
    worker: tokio::sync::mpsc::UnboundedSender<Job>,
}

impl SeaOrmBackend {
    /// Start a dedicated worker for queries against an existing SeaORM pool.
    ///
    /// This does not create or own a separate application pool. Worker startup
    /// errors are returned before the backend can be registered.
    pub fn new(db: DatabaseConnection) -> Result<Self, String> {
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel::<Job>();
        let (ready_sender, ready_receiver) = mpsc::sync_channel(1);
        std::thread::Builder::new()
            .name("rhai-db-interop-sea-orm".into())
            .spawn(move || {
                let runtime = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(runtime) => runtime,
                    Err(error) => {
                        let _ = ready_sender.send(Err(error.to_string()));
                        return;
                    }
                };
                if ready_sender.send(Ok(())).is_err() {
                    return;
                }
                // Keep polling while idle so pool connection cleanup can finish.
                runtime.block_on(async move {
                    while let Some((query, sender)) = receiver.recv().await {
                        let _ = sender.send(query.await);
                    }
                });
            })
            .map_err(|error| format!("cannot start database worker: {error}"))?;
        ready_receiver
            .recv()
            .map_err(|error| format!("database worker failed to start: {error}"))??;
        Ok(Self {
            db,
            models: HashMap::new(),
            worker: sender,
        })
    }

    /// Register an application entity under its script-facing model name.
    ///
    /// Key order and field metadata come from the entity. Duplicate names and
    /// entities with no key or more than 16 key components are rejected.
    pub fn register<E>(&mut self, name: impl Into<String>) -> Result<(), String>
    where
        E: EntityTrait + Send + Sync + 'static,
        E::Model: Send + Sync + 'static,
        E::ActiveModel: Send + 'static,
    {
        let name = name.into();
        if self.models.contains_key(&name) {
            return Err(format!("database model `{name}` is already registered"));
        }
        let entity = Entity::<E>(PhantomData);
        let metadata = entity.metadata();
        if metadata.key_fields.is_empty() || metadata.key_fields.len() > 16 {
            return Err(format!(
                "model `{name}` must have between 1 and 16 key fields"
            ));
        }
        self.models.insert(name, Arc::new(entity));
        Ok(())
    }
}

impl Backend for SeaOrmBackend {
    fn model(&self, name: &str) -> Result<Model, Box<EvalAltResult>> {
        self.models
            .get(name)
            .map(|model| model.metadata())
            .ok_or_else(|| format!("unknown database model `{name}`").into())
    }

    fn read(
        &self,
        model: &str,
        read: Read,
        max_rows: usize,
    ) -> Result<ReadResult, Box<EvalAltResult>> {
        let model = self
            .models
            .get(model)
            .ok_or_else(|| format!("unknown database model `{model}`"))?;
        let query = model.query(self.db.clone(), read, max_rows)?;
        // Only the worker polls the future. The calling thread blocks on the
        // response, and receives worker shutdown or query errors explicitly.
        let (sender, receiver) = mpsc::sync_channel(1);
        self.worker
            .send((query, sender))
            .map_err(|error| format!("database worker is unavailable: {error}"))?;
        receiver
            .recv()
            .map_err(|error| format!("database worker failed: {error}"))?
            .map_err(Into::<Box<EvalAltResult>>::into)
            .and_then(|output| match output {
                JobOutput::Read(result) => Ok(result),
                JobOutput::Mutation(_) => {
                    Err("database returned a mutation result for a read".into())
                }
            })
    }

    fn mutate(
        &self,
        model: &str,
        mutation: Mutation,
    ) -> Result<MutationResult, Box<EvalAltResult>> {
        let model = self
            .models
            .get(model)
            .ok_or_else(|| format!("unknown database model `{model}`"))?;
        let query = model.mutation(self.db.clone(), mutation)?;
        let (sender, receiver) = mpsc::sync_channel(1);
        self.worker
            .send((query, sender))
            .map_err(|error| format!("database worker is unavailable: {error}"))?;
        receiver
            .recv()
            .map_err(|error| format!("database worker failed: {error}"))?
            .map_err(Into::<Box<EvalAltResult>>::into)
            .and_then(|output| match output {
                JobOutput::Mutation(result) => Ok(result),
                JobOutput::Read(_) => Err("database returned a read result for a mutation".into()),
            })
    }
}

// Shared metadata is deliberately coarser than SeaORM's native column types.
// Keep using native definitions for parameter conversion and range checks.
fn common_type(column: &ColumnType) -> FieldType {
    match column {
        ColumnType::Boolean => FieldType::Boolean,
        ColumnType::TinyInteger
        | ColumnType::SmallInteger
        | ColumnType::Integer
        | ColumnType::BigInteger
        | ColumnType::TinyUnsigned
        | ColumnType::SmallUnsigned
        | ColumnType::Unsigned
        | ColumnType::BigUnsigned => FieldType::Integer,
        ColumnType::Float | ColumnType::Double => FieldType::Float,
        ColumnType::Decimal(_) | ColumnType::Money(_) => FieldType::Decimal,
        ColumnType::Char(_) | ColumnType::String(_) | ColumnType::Text => FieldType::String,
        ColumnType::Blob | ColumnType::Binary(_) | ColumnType::VarBinary(_) => FieldType::Bytes,
        ColumnType::Date => FieldType::Date,
        ColumnType::Time => FieldType::Time,
        ColumnType::DateTime | ColumnType::Timestamp => FieldType::DateTime,
        ColumnType::TimestampWithTimeZone => FieldType::DateTimeWithOffset,
        ColumnType::Uuid => FieldType::Uuid,
        ColumnType::Json | ColumnType::JsonBinary => FieldType::Json,
        _ => FieldType::Other,
    }
}

fn column<E: EntityTrait>(name: &str) -> Result<E::Column, String> {
    E::Column::iter()
        .find(|column| column.as_str() == name)
        .ok_or_else(|| format!("unknown database field `{name}`"))
}

// Infer a native type from a field, including one nested in COALESCE. This
// supplies parameter and typed-NULL hints without evaluating the SQL expression.
fn field_type<E: EntityTrait>(condition: &Condition) -> Result<Option<ColumnType>, String> {
    match condition {
        Condition::Field(name) => Ok(Some(column::<E>(name)?.def().get_column_type().clone())),
        Condition::Function {
            function: Function::Coalesce,
            arguments,
        } => {
            for argument in arguments {
                if let Some(ty) = field_type::<E>(argument)? {
                    return Ok(Some(ty));
                }
            }
            Ok(None)
        }
        Condition::Function {
            function:
                Function::Trim
                | Function::Substring
                | Function::Replace
                | Function::Concat
                | Function::Upper
                | Function::Lower,
            ..
        } => Ok(Some(ColumnType::Text)),
        Condition::Binary {
            op: Operator::Add,
            left,
            right,
        } => {
            if is_text::<E>(left)? || is_text::<E>(right)? {
                Ok(Some(ColumnType::Text))
            } else {
                Ok(None)
            }
        }
        _ => Ok(None),
    }
}

fn is_text<E: EntityTrait>(condition: &Condition) -> Result<bool, String> {
    Ok(
        matches!(condition, Condition::Value(value) if value.is_string())
            || field_type::<E>(condition)?.is_some_and(|ty| common_type(&ty) == FieldType::String),
    )
}

fn validate_text<E: EntityTrait>(condition: &Condition) -> Result<(), String> {
    match condition {
        Condition::Value(value) if value.is_string() || value.is_unit() => Ok(()),
        _ if field_type::<E>(condition)?
            .is_some_and(|ty| common_type(&ty) == FieldType::String) =>
        {
            Ok(())
        }
        _ => Err("string operations require text operands".into()),
    }
}

fn concat(expressions: Vec<Expr>, dialect: DatabaseBackend) -> Result<Expr, String> {
    if dialect == DatabaseBackend::MySql {
        let mut call = Func::cust(Alias::new("CONCAT"));
        for expression in expressions {
            call = call.arg(expression);
        }
        return Ok(call.into());
    }
    if matches!(dialect, DatabaseBackend::Postgres | DatabaseBackend::Sqlite) {
        let mut expressions = expressions.into_iter();
        let first = expressions
            .next()
            .ok_or("concat requires at least one argument")?;
        return Ok(expressions.fold(first, |left, right| {
            left.binary(BinOper::Custom("||"), right)
        }));
    }
    Err("string concatenation is unsupported by this database".into())
}

fn validate_numeric<E: EntityTrait>(condition: &Condition) -> Result<(), String> {
    match condition {
        Condition::Field(name) => {
            let ty = column::<E>(name)?.def().get_column_type().clone();
            if matches!(common_type(&ty), FieldType::Integer | FieldType::Float) {
                Ok(())
            } else {
                Err(format!("arithmetic requires a numeric field, got `{name}`"))
            }
        }
        Condition::Value(value) if value.is_int() || value.is_float() || value.is_unit() => Ok(()),
        Condition::Binary {
            op:
                Operator::Add
                | Operator::Subtract
                | Operator::Multiply
                | Operator::Divide
                | Operator::Remainder,
            left,
            right,
        } => {
            validate_numeric::<E>(left)?;
            validate_numeric::<E>(right)
        }
        Condition::Function {
            function:
                Function::Length
                | Function::Round
                | Function::Floor
                | Function::Ceil
                | Function::Abs
                | Function::Sign,
            ..
        } => Ok(()),
        Condition::Function {
            function: Function::Coalesce,
            arguments,
        } => {
            for argument in arguments {
                validate_numeric::<E>(argument)?;
            }
            Ok(())
        }
        _ => Err("arithmetic requires numeric operands".into()),
    }
}

fn validate_integer<E: EntityTrait>(condition: &Condition) -> Result<(), String> {
    match condition {
        Condition::Value(value) if value.is_int() || value.is_unit() => Ok(()),
        Condition::Field(_)
            if field_type::<E>(condition)?
                .is_some_and(|ty| common_type(&ty) == FieldType::Integer) =>
        {
            Ok(())
        }
        Condition::Binary {
            op:
                Operator::Add
                | Operator::Subtract
                | Operator::Multiply
                | Operator::Divide
                | Operator::Remainder,
            left,
            right,
        } => {
            validate_integer::<E>(left)?;
            validate_integer::<E>(right)
        }
        _ => Err("round precision requires an integer".into()),
    }
}

// Build SeaQuery expressions only from registered columns and bound values.
// `expected` is an optional native type hint from the surrounding expression.
fn expression<E: EntityTrait>(
    condition: &Condition,
    expected: Option<&ColumnType>,
    dialect: DatabaseBackend,
) -> Result<Expr, String> {
    match condition {
        Condition::Field(name) => Ok(Expr::col(column::<E>(name)?.as_column_ref())),
        Condition::Value(value) => Ok(Expr::val(sql_value(value, expected)?)),
        Condition::IsNull(value) => Ok(expression::<E>(value, None, dialect)?.is_null()),
        Condition::Not(value) => Ok(expression::<E>(value, None, dialect)?.not()),
        Condition::In { value, values } => {
            if values.len() > super::MAX_MEMBERSHIP_VALUES {
                return Err("database membership list is too large".into());
            }
            if values.iter().any(Dynamic::is_unit) {
                return Err("database membership lists cannot contain null".into());
            }
            let ty = field_type::<E>(value)?;
            let operand = expression::<E>(value, None, dialect)?;
            if values.is_empty() {
                return Ok(Expr::val(false));
            }
            let items = values
                .iter()
                .map(|item| sql_value(item, ty.as_ref()).map(Expr::val))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(operand.is_in(items))
        }
        Condition::Binary { op, left, right } => {
            if *op == Operator::Add && (is_text::<E>(left)? || is_text::<E>(right)?) {
                validate_text::<E>(left)?;
                validate_text::<E>(right)?;
                return concat(
                    vec![
                        expression::<E>(left, None, dialect)?,
                        expression::<E>(right, None, dialect)?,
                    ],
                    dialect,
                );
            }
            if matches!(
                op,
                Operator::Add
                    | Operator::Subtract
                    | Operator::Multiply
                    | Operator::Divide
                    | Operator::Remainder
            ) {
                validate_numeric::<E>(left)?;
                validate_numeric::<E>(right)?;
                let left_hint = field_type::<E>(right)?;
                let right_hint = field_type::<E>(left)?;
                let left_null_type = if matches!(&**left, Condition::Value(value) if value.is_unit())
                {
                    left_hint.as_ref()
                } else {
                    None
                };
                let right_null_type = if matches!(&**right, Condition::Value(value) if value.is_unit())
                {
                    right_hint.as_ref()
                } else {
                    None
                };
                let left = expression::<E>(left, left_null_type, dialect)?;
                let right = expression::<E>(right, right_null_type, dialect)?;
                return Ok(match op {
                    Operator::Add => left.binary(BinOper::Add, right),
                    Operator::Subtract => left.binary(BinOper::Sub, right),
                    Operator::Multiply => left.binary(BinOper::Mul, right),
                    Operator::Divide => left.binary(BinOper::Div, right),
                    Operator::Remainder => left.binary(BinOper::Mod, right),
                    _ => unreachable!(),
                });
            }
            // A field on either side determines the opposite parameter's type.
            let left_type = field_type::<E>(left)?;
            let right_type = field_type::<E>(right)?;
            let left = expression::<E>(left, right_type.as_ref(), dialect)?;
            let right = expression::<E>(right, left_type.as_ref(), dialect)?;
            Ok(match op {
                Operator::Eq => left.eq(right),
                Operator::Ne => left.ne(right),
                Operator::Lt => left.lt(right),
                Operator::Le => left.lte(right),
                Operator::Gt => left.gt(right),
                Operator::Ge => left.gte(right),
                Operator::And => left.and(right),
                Operator::Or => left.or(right),
                Operator::Add
                | Operator::Subtract
                | Operator::Multiply
                | Operator::Divide
                | Operator::Remainder => unreachable!("arithmetic handled above"),
            })
        }
        Condition::Function {
            function,
            arguments,
        } => match function {
            Function::Contains | Function::StartsWith | Function::EndsWith | Function::Like => {
                match arguments.as_slice() {
                    [haystack, Condition::Value(needle)] => {
                        let is_text = match haystack {
                            Condition::Value(value) => value.is_string() || value.is_unit(),
                            _ => field_type::<E>(haystack)?
                                .is_some_and(|ty| common_type(&ty) == FieldType::String),
                        };
                        if !is_text {
                            return Err("string matching requires a text expression".into());
                        }
                        let haystack = expression::<E>(haystack, None, dialect)?;
                        if needle.is_unit() {
                            // LIKE NULL remains unknown, including under NOT.
                            Ok(haystack.binary(BinOper::Like, Expr::val(Value::String(None))))
                        } else if needle.is_string() {
                            let text = needle.clone_cast::<String>();
                            if *function != Function::Like {
                                // Containment treats LIKE metacharacters as literal.
                                let escaped = text
                                    .replace('!', "!!")
                                    .replace('%', "!%")
                                    .replace('_', "!_");
                                let pattern = match function {
                                    Function::Contains => format!("%{escaped}%"),
                                    Function::StartsWith => format!("{escaped}%"),
                                    Function::EndsWith => format!("%{escaped}"),
                                    _ => unreachable!(),
                                };
                                Ok(haystack.like(LikeExpr::new(pattern).escape('!')))
                            } else {
                                // A LIKE pattern is passed through without escaping wildcards.
                                Ok(haystack.like(text))
                            }
                        } else {
                            Err("string matching requires a string search value".into())
                        }
                    }
                    _ => Err("SeaORM string matching requires a captured search value".into()),
                }
            }
            Function::Coalesce => {
                let argument_type = field_type::<E>(condition)?;
                let args = arguments
                    .iter()
                    .map(|arg| {
                        let hint = if matches!(arg, Condition::Value(value) if value.is_unit()) {
                            argument_type.as_ref().or(expected)
                        } else {
                            None
                        };
                        expression::<E>(arg, hint, dialect)
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(Func::coalesce(args).into())
            }
            Function::Concat => {
                if arguments.len() < 2 {
                    return Err("concat requires at least two arguments".into());
                }
                let mut expressions = Vec::with_capacity(arguments.len());
                for argument in arguments {
                    validate_text::<E>(argument)?;
                    expressions.push(expression::<E>(argument, None, dialect)?);
                }
                concat(expressions, dialect)
            }
            Function::Trim | Function::Substring | Function::Replace => {
                let (name, valid_arity) = match function {
                    Function::Trim => ("TRIM", arguments.len() == 1),
                    Function::Substring => ("SUBSTR", (2..=3).contains(&arguments.len())),
                    Function::Replace => ("REPLACE", arguments.len() == 3),
                    _ => unreachable!(),
                };
                if !valid_arity {
                    return Err(format!("invalid argument count for {function:?}"));
                }
                validate_text::<E>(&arguments[0])?;
                if *function == Function::Replace {
                    validate_text::<E>(&arguments[1])?;
                    validate_text::<E>(&arguments[2])?;
                } else if *function == Function::Substring {
                    for argument in &arguments[1..] {
                        match argument {
                            Condition::Value(value) if value.is_int() || value.is_unit() => {}
                            Condition::Field(_)
                                if field_type::<E>(argument)?
                                    .is_some_and(|ty| common_type(&ty) == FieldType::Integer) => {}
                            _ => return Err("substring indexes must be integers".into()),
                        }
                    }
                }
                let mut call = Func::cust(Alias::new(name));
                for (index, argument) in arguments.iter().enumerate() {
                    let mut argument = expression::<E>(argument, None, dialect)?;
                    if *function == Function::Substring
                        && index > 0
                        && dialect == DatabaseBackend::Postgres
                    {
                        argument = argument.cast_as(Alias::new("integer"));
                    }
                    call = call.arg(argument);
                }
                Ok(call.into())
            }
            Function::Upper | Function::Lower | Function::Length => {
                let [argument] = arguments.as_slice() else {
                    return Err(format!("invalid argument count for {function:?}"));
                };
                validate_text::<E>(argument)?;
                let argument = expression::<E>(argument, None, dialect)?;
                Ok(match function {
                    Function::Upper => Func::upper(argument),
                    Function::Lower => Func::lower(argument),
                    Function::Length => Func::char_length(argument),
                    _ => unreachable!(),
                }
                .into())
            }
            Function::Round | Function::Floor | Function::Ceil | Function::Abs | Function::Sign => {
                let valid_arity = if *function == Function::Round {
                    (1..=2).contains(&arguments.len())
                } else {
                    arguments.len() == 1
                };
                if !valid_arity {
                    return Err(format!("invalid argument count for {function:?}"));
                }
                validate_numeric::<E>(&arguments[0])?;
                let name = match function {
                    Function::Round => "ROUND",
                    Function::Floor => "FLOOR",
                    Function::Ceil => "CEIL",
                    Function::Abs => "ABS",
                    Function::Sign => "SIGN",
                    _ => unreachable!(),
                };
                let mut value = expression::<E>(&arguments[0], None, dialect)?;
                if *function == Function::Round
                    && arguments.len() == 2
                    && dialect == DatabaseBackend::Postgres
                {
                    value = value.cast_as(Alias::new("numeric"));
                }
                let mut call = Func::cust(Alias::new(name)).arg(value);
                if let Some(precision) = arguments.get(1) {
                    validate_integer::<E>(precision)?;
                    let mut precision = expression::<E>(precision, None, dialect)?;
                    if dialect == DatabaseBackend::Postgres {
                        precision = precision.cast_as(Alias::new("integer"));
                    }
                    call = call.arg(precision);
                }
                Ok(call.into())
            }
            _ => Err(format!(
                "unsupported SeaORM database function: {function:?}"
            )),
        },
    }
}

// Check values against the native type before binding, including integer range.
// When no field supplies a type, retain a supported Rhai scalar's own type.
fn sql_value(value: &Dynamic, expected: Option<&ColumnType>) -> Result<Value, String> {
    macro_rules! integer {
        ($ty:ty, $variant:ident) => {{
            let number = value.as_int().map_err(|_| "expected an integer")?;
            Value::$variant(Some(
                <$ty>::try_from(number).map_err(|_| "integer out of range")?,
            ))
        }};
    }
    if value.is_unit() {
        // A bound NULL keeps normal SQL comparison semantics; only an explicit
        // unit literal equality is translated into IS NULL by the front end.
        return match expected {
            Some(ColumnType::Boolean) => Ok(Value::Bool(None)),
            Some(ColumnType::TinyInteger) => Ok(Value::TinyInt(None)),
            Some(ColumnType::SmallInteger) => Ok(Value::SmallInt(None)),
            Some(ColumnType::Integer) => Ok(Value::Int(None)),
            Some(ColumnType::BigInteger) => Ok(Value::BigInt(None)),
            Some(ColumnType::TinyUnsigned) => Ok(Value::TinyUnsigned(None)),
            Some(ColumnType::SmallUnsigned) => Ok(Value::SmallUnsigned(None)),
            Some(ColumnType::Unsigned) => Ok(Value::Unsigned(None)),
            Some(ColumnType::BigUnsigned) => Ok(Value::BigUnsigned(None)),
            Some(ColumnType::Float) => Ok(Value::Float(None)),
            Some(ColumnType::Double) => Ok(Value::Double(None)),
            Some(ColumnType::Char(_) | ColumnType::String(_) | ColumnType::Text) => {
                Ok(Value::String(None))
            }
            None => Ok(Value::String(None)),
            _ => Err("unsupported null parameter type".into()),
        };
    }
    Ok(match expected {
        Some(ColumnType::Boolean) => {
            Value::Bool(Some(value.as_bool().map_err(|_| "expected a boolean")?))
        }
        Some(ColumnType::TinyInteger) => integer!(i8, TinyInt),
        Some(ColumnType::SmallInteger) => integer!(i16, SmallInt),
        Some(ColumnType::Integer) => integer!(i32, Int),
        Some(ColumnType::BigInteger) => integer!(i64, BigInt),
        Some(ColumnType::TinyUnsigned) => integer!(u8, TinyUnsigned),
        Some(ColumnType::SmallUnsigned) => integer!(u16, SmallUnsigned),
        Some(ColumnType::Unsigned) => integer!(u32, Unsigned),
        Some(ColumnType::BigUnsigned) => integer!(u64, BigUnsigned),
        Some(ColumnType::Float) => {
            let number = value.as_float().map_err(|_| "expected a float")?;
            let converted = number as f32;
            if number.is_finite() && !converted.is_finite() {
                return Err("float out of range".into());
            }
            Value::Float(Some(converted))
        }
        Some(ColumnType::Double) => {
            Value::Double(Some(value.as_float().map_err(|_| "expected a float")?))
        }
        Some(ColumnType::Char(_) | ColumnType::String(_) | ColumnType::Text)
            if value.is_string() =>
        {
            Value::String(Some(value.clone_cast::<String>()))
        }
        Some(ty) => return Err(format!("unsupported value for database field type {ty:?}")),
        None if value.is_string() => Value::String(Some(value.clone_cast::<String>())),
        None if value.is_bool() => {
            Value::Bool(Some(value.as_bool().map_err(|_| "expected a boolean")?))
        }
        None if value.is_int() => {
            Value::BigInt(Some(value.as_int().map_err(|_| "expected an integer")?))
        }
        None if value.is_float() => {
            Value::Double(Some(value.as_float().map_err(|_| "expected a float")?))
        }
        None => {
            return Err(format!(
                "unsupported database value type `{}`",
                value.type_name()
            ))
        }
    })
}

// Return detached Rhai maps; changing them cannot update the SeaORM model.
// Nullable scalar values become unit, and unsigned values must fit Rhai's INT.
fn record<E: EntityTrait>(model: &E::Model) -> Result<Map, String> {
    let mut result = Map::new();
    for column in E::Column::iter() {
        let value = model.get(column);
        let dynamic: Dynamic = match value {
            Value::Bool(value) => value.map(Dynamic::from).unwrap_or(Dynamic::UNIT),
            Value::TinyInt(value) => value
                .map(|v| Dynamic::from(i64::from(v)))
                .unwrap_or(Dynamic::UNIT),
            Value::SmallInt(value) => value
                .map(|v| Dynamic::from(i64::from(v)))
                .unwrap_or(Dynamic::UNIT),
            Value::Int(value) => value
                .map(|v| Dynamic::from(i64::from(v)))
                .unwrap_or(Dynamic::UNIT),
            Value::BigInt(value) => value.map(Dynamic::from).unwrap_or(Dynamic::UNIT),
            Value::TinyUnsigned(value) => value
                .map(|v| Dynamic::from(i64::from(v)))
                .unwrap_or(Dynamic::UNIT),
            Value::SmallUnsigned(value) => value
                .map(|v| Dynamic::from(i64::from(v)))
                .unwrap_or(Dynamic::UNIT),
            Value::Unsigned(value) => value
                .map(|v| Dynamic::from(i64::from(v)))
                .unwrap_or(Dynamic::UNIT),
            Value::BigUnsigned(Some(value)) => {
                Dynamic::from(i64::try_from(value).map_err(|_| "integer out of Rhai range")?)
            }
            Value::BigUnsigned(None) => Dynamic::UNIT,
            Value::Float(value) => value
                .map(|v| Dynamic::from(f64::from(v)))
                .unwrap_or(Dynamic::UNIT),
            Value::Double(value) => value.map(Dynamic::from).unwrap_or(Dynamic::UNIT),
            Value::String(value) => value.map(Dynamic::from).unwrap_or(Dynamic::UNIT),
            Value::Char(value) => value.map(Dynamic::from).unwrap_or(Dynamic::UNIT),
            _ => return Err(format!("unsupported value in field `{}`", column.as_str())),
        };
        result.insert(column.as_str().into(), dynamic);
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_orm::entity::prelude::*;
    use sea_orm::sea_query::{MysqlQueryBuilder, PostgresQueryBuilder, Query, SqliteQueryBuilder};

    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "numbers")]
    struct Model {
        #[sea_orm(primary_key)]
        id: i32,
        amount: f64,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}

    #[test]
    fn numeric_round_uses_native_dialect_signatures() {
        let condition = Condition::Function {
            function: Function::Round,
            arguments: vec![
                Condition::Field("amount".into()),
                Condition::Value(Dynamic::from(2_i64)),
            ],
        };
        let render = |dialect| {
            Query::select()
                .expr(expression::<Entity>(&condition, None, dialect).unwrap())
                .to_owned()
        };
        assert_eq!(
            render(DatabaseBackend::Postgres).to_string(PostgresQueryBuilder),
            r#"SELECT ROUND(CAST("numbers"."amount" AS numeric), CAST(2 AS integer))"#
        );
        assert_eq!(
            render(DatabaseBackend::MySql).to_string(MysqlQueryBuilder),
            "SELECT ROUND(`numbers`.`amount`, 2)"
        );
        assert_eq!(
            render(DatabaseBackend::Sqlite).to_string(SqliteQueryBuilder),
            r#"SELECT ROUND("numbers"."amount", 2)"#
        );
    }
}
