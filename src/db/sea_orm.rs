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
use std::sync::{mpsc, Arc, Mutex};

use chrono::{LocalResult, TimeZone};
use chrono_tz::Tz;
use rhai::{Dynamic, EvalAltResult, Map};
use sea_orm::entity::prelude::{
    Date, DateTime as SeaDateTime, DateTimeWithTimeZone as SeaDateTimeWithTimeZone,
};
use sea_orm::sea_query::{
    Alias, BinOper, Expr, ExprTrait, Func, LikeExpr, Query as SqlQuery, Value,
};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ColumnType, ConnectionTrait, DatabaseBackend,
    DatabaseConnection, DatabaseTransaction, EntityTrait, IdenStatic, Iterable, ModelTrait,
    PaginatorTrait, PrimaryKeyToColumn, PrimaryKeyTrait, QueryFilter, QueryOrder, QuerySelect,
    TransactionTrait,
};

use super::{
    AssignmentOp, Backend, Condition, DateUnit, Field, FieldInfo, FieldType, Function, Model,
    Mutation, MutationResult, Operator, Read, ReadResult, SortDirection,
};

enum JobOutput {
    Read(ReadResult),
    Mutation(MutationResult),
    Transaction(DatabaseTransaction),
    Unit,
}

#[derive(Clone)]
enum QueryConnection {
    Pool(DatabaseConnection),
    Transaction(Arc<DatabaseTransaction>),
}

macro_rules! execute_on {
    ($query:expr, $method:ident, $db:expr) => {
        match &$db {
            QueryConnection::Pool(db) => $query.$method(db).await,
            QueryConnection::Transaction(db) => $query.$method(db.as_ref()).await,
        }
    };
}

// Erase the entity-specific query type so different entities share one worker.
type Query = Pin<Box<dyn Future<Output = Result<JobOutput, String>> + Send>>;
// Each request carries its own synchronous response channel.
type Job = (Query, mpsc::SyncSender<Result<JobOutput, String>>);

// Entity-specific metadata and query construction stay behind this interface;
// constructing a query validates it but does not execute it.
trait RegisteredModel: Send + Sync {
    fn metadata(&self) -> Model;
    fn describe(&self) -> Vec<FieldInfo>;
    fn query(
        &self,
        db: QueryConnection,
        read: Read,
        max_rows: usize,
        timezone: Tz,
    ) -> Result<Query, String>;
    fn mutation(
        &self,
        db: QueryConnection,
        mutation: Mutation,
        timezone: Tz,
    ) -> Result<Query, String>;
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

    fn describe(&self) -> Vec<FieldInfo> {
        E::Column::iter()
            .map(|column| {
                let definition = column.def();
                FieldInfo {
                    name: column.as_str().to_owned(),
                    nullable: Some(definition.is_null()),
                    has_default: definition.get_column_default().map(|_| true),
                    generated: (E::PrimaryKey::from_column(column).is_some()
                        && E::PrimaryKey::auto_increment())
                    .then_some(true),
                    insert_required: None,
                }
            })
            .collect()
    }

    fn query(
        &self,
        db: QueryConnection,
        read: Read,
        max_rows: usize,
        timezone: Tz,
    ) -> Result<Query, String> {
        let dialect = database_dialect(&db)?;
        if let Read::Count(condition) = read {
            let query = E::find().filter(expression::<E>(&condition, None, dialect, timezone)?);
            return Ok(Box::pin(async move {
                let count = execute_on!(query, count, db).map_err(|error| error.to_string())?;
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
                    let value = sql_value(&value, Some(column.def().get_column_type()), timezone)?;
                    query = query.filter(Expr::col(column.as_column_ref()).eq(Expr::val(value)));
                }
                true
            }
            Read::Filter(condition) => {
                query = query.filter(expression::<E>(&condition, None, dialect, timezone)?);
                // The caller supplies its array limit plus one for overflow detection.
                let limit = u64::try_from(max_rows)
                    .map_err(|_| "database array limit is too large".to_owned())?;
                query = query.limit(limit);
                false
            }
            Read::Selection(selection) => {
                query = query.filter(expression::<E>(
                    &selection.condition,
                    None,
                    dialect,
                    timezone,
                )?);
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
                let model = execute_on!(query, one, db)
                    .map_err(|error| error.to_string())?
                    .ok_or_else(|| "record not found".to_owned())?;
                Ok(JobOutput::Read(ReadResult::Record(record::<E>(&model)?)))
            } else {
                let models = execute_on!(query, all, db).map_err(|error| error.to_string())?;
                let records = models
                    .iter()
                    .map(record::<E>)
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(JobOutput::Read(ReadResult::Records(records)))
            }
        }))
    }

    fn mutation(
        &self,
        db: QueryConnection,
        mutation: Mutation,
        timezone: Tz,
    ) -> Result<Query, String> {
        let dialect = database_dialect(&db)?;
        match mutation {
            Mutation::Insert { key, values } => {
                validate_result_types::<E>()?;
                let mut active = E::ActiveModel::default();
                for (name, value) in values {
                    let col = column::<E>(&name)?;
                    let ty = col.def().get_column_type().clone();
                    let native = sql_value(&value, Some(&ty), timezone)?;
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
                        let native =
                            sql_value(&value, Some(col.def().get_column_type()), timezone)?;
                        active
                            .try_set(col, native)
                            .map_err(|error| error.to_string())?;
                    }
                }
                Ok(Box::pin(async move {
                    let inserted = execute_on!(E::insert(active), exec, db)
                        .map_err(|error| error.to_string())?;
                    let model = execute_on!(E::find_by_id(inserted.last_insert_id), one, db)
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
                    let expr = expression::<E>(&value, Some(&ty), dialect, timezone)?;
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
                                let native =
                                    sql_value(&value, Some(col.def().get_column_type()), timezone)?;
                                update = update
                                    .filter(Expr::col(col.as_column_ref()).eq(Expr::val(native)));
                            }
                            has_filter = true;
                        }
                        Read::Filter(condition) => {
                            update = update
                                .filter(expression::<E>(&condition, None, dialect, timezone)?);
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
                                timezone,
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
                    let result =
                        execute_on!(update, exec, db).map_err(|error| error.to_string())?;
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
                                let native =
                                    sql_value(&value, Some(col.def().get_column_type()), timezone)?;
                                delete = delete
                                    .filter(Expr::col(col.as_column_ref()).eq(Expr::val(native)));
                            }
                            has_filter = true;
                        }
                        Read::Filter(condition) => {
                            delete = delete
                                .filter(expression::<E>(&condition, None, dialect, timezone)?);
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
                                timezone,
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
                    let result =
                        execute_on!(delete, exec, db).map_err(|error| error.to_string())?;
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
            FieldType::Boolean
                | FieldType::Integer
                | FieldType::Float
                | FieldType::String
                | FieldType::Date
                | FieldType::DateTime
                | FieldType::DateTimeWithOffset
        ) {
            return Err(format!(
                "unsupported SeaORM result type for field `{}`",
                column.as_str()
            ));
        }
    }
    Ok(())
}

fn database_dialect(db: &QueryConnection) -> Result<DatabaseBackend, String> {
    match db {
        QueryConnection::Pool(db)
            if matches!(db.inner, sea_orm::DatabaseConnectionType::Disconnected) =>
        {
            Err("database connection is disconnected".into())
        }
        QueryConnection::Pool(db) => Ok(db.get_database_backend()),
        QueryConnection::Transaction(db) => Ok(db.get_database_backend()),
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
    transaction: Mutex<Option<(Arc<DatabaseTransaction>, bool)>>,
    timezone: Tz,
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
                    let mut jobs = tokio::task::JoinSet::new();
                    while let Some((query, sender)) = receiver.recv().await {
                        while jobs.try_join_next().is_some() {}
                        jobs.spawn(async move {
                            let _ = sender.send(query.await);
                        });
                    }
                    while jobs.join_next().await.is_some() {}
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
            transaction: Mutex::new(None),
            timezone: chrono_tz::UTC,
        })
    }

    /// Create an isolated console session using the same pool and model registry.
    ///
    /// Register a distinct session for each independently evaluated console;
    /// clones of the same session share its transaction.
    pub fn session(&self) -> Self {
        Self {
            db: self.db.clone(),
            models: self.models.clone(),
            worker: self.worker.clone(),
            transaction: Mutex::new(None),
            timezone: self.timezone,
        }
    }

    /// Set the IANA timezone used to interpret timestamps without an offset.
    ///
    /// Explicit offsets take precedence. Ambiguous and nonexistent local
    /// timestamps are rejected. The default is UTC.
    pub fn set_default_timezone(&mut self, timezone: &str) -> Result<(), String> {
        self.timezone = timezone
            .parse()
            .map_err(|_| format!("unknown IANA timezone `{timezone}`"))?;
        Ok(())
    }

    fn run_job(&self, query: Query) -> Result<JobOutput, String> {
        let (sender, receiver) = mpsc::sync_channel(1);
        self.worker
            .send((query, sender))
            .map_err(|error| format!("database worker is unavailable: {error}"))?;
        receiver
            .recv()
            .map_err(|error| format!("database worker failed: {error}"))?
    }

    /// Begin a manual transaction for this session.
    pub fn begin(&self) -> Result<(), String> {
        self.begin_transaction(false)
    }

    fn begin_transaction(&self, block: bool) -> Result<(), String> {
        let mut current = self.transaction.lock().map_err(|error| error.to_string())?;
        if current.is_some() {
            return Err("a database transaction is already open".into());
        }
        let db = self.db.clone();
        let result = self.run_job(Box::pin(async move {
            db.begin()
                .await
                .map(JobOutput::Transaction)
                .map_err(|error| error.to_string())
        }))?;
        match result {
            JobOutput::Transaction(transaction) => {
                *current = Some((Arc::new(transaction), block));
                Ok(())
            }
            _ => Err("database returned an unexpected transaction result".into()),
        }
    }

    fn finish_transaction(&self, commit: bool, block: bool) -> Result<(), String> {
        self.finish_transaction_if_open(commit, block, false)
            .map(|_| ())
    }

    fn finish_transaction_if_open(
        &self,
        commit: bool,
        block: bool,
        allow_closed: bool,
    ) -> Result<bool, String> {
        let mut current = self.transaction.lock().map_err(|error| error.to_string())?;
        if current.is_none() && allow_closed {
            return Ok(false);
        }
        if current
            .as_ref()
            .is_some_and(|(_, open_block)| *open_block != block)
        {
            return Err("cannot close a block transaction with a manual command".into());
        }
        let transaction = current.take().ok_or("no database transaction is open")?;
        let transaction = match Arc::try_unwrap(transaction.0) {
            Ok(transaction) => transaction,
            Err(transaction) => {
                *current = Some((transaction, block));
                return Err("database transaction is still in use".into());
            }
        };
        let result = self.run_job(Box::pin(async move {
            if commit {
                transaction.commit().await
            } else {
                transaction.rollback().await
            }
            .map(|()| JobOutput::Unit)
            .map_err(|error| {
                if commit {
                    format!("transaction commit failed; outcome may be unknown: {error}")
                } else {
                    format!("transaction rollback failed: {error}")
                }
            })
        }))?;
        match result {
            JobOutput::Unit => Ok(true),
            _ => Err("database returned an unexpected transaction result".into()),
        }
    }

    /// Commit the open manual transaction.
    pub fn commit(&self) -> Result<(), String> {
        self.finish_transaction(true, false)
    }

    /// Roll back the open manual transaction.
    pub fn rollback(&self) -> Result<(), String> {
        self.finish_transaction(false, false)
    }

    /// Roll back an open manual transaction, returning whether one was open.
    ///
    /// Hosts can call this before process exit, which does not run destructors.
    /// It rejects closing a block transaction while that block is executing.
    pub fn rollback_if_open(&self) -> Result<bool, String> {
        self.finish_transaction_if_open(false, false, true)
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

impl Drop for SeaOrmBackend {
    fn drop(&mut self) {
        if let Ok(Some((_, block))) = self.transaction.get_mut() {
            let block = *block;
            if let Err(error) = self.finish_transaction(false, block) {
                eprintln!("database session rollback failed: {error}");
            }
        }
    }
}

impl Backend for SeaOrmBackend {
    fn model_names(&self) -> Result<Vec<String>, Box<EvalAltResult>> {
        let mut names: Vec<_> = self.models.keys().cloned().collect();
        names.sort_unstable();
        Ok(names)
    }

    fn model(&self, name: &str) -> Result<Model, Box<EvalAltResult>> {
        self.models
            .get(name)
            .map(|model| model.metadata())
            .ok_or_else(|| format!("unknown database model `{name}`").into())
    }

    fn describe(&self, name: &str) -> Result<Vec<FieldInfo>, Box<EvalAltResult>> {
        self.models
            .get(name)
            .map(|model| model.describe())
            .ok_or_else(|| format!("unknown database model `{name}`").into())
    }

    fn transaction_begin(&self) -> Result<(), Box<EvalAltResult>> {
        self.begin().map_err(Into::into)
    }

    fn transaction_commit(&self) -> Result<(), Box<EvalAltResult>> {
        self.commit().map_err(Into::into)
    }

    fn transaction_rollback(&self) -> Result<(), Box<EvalAltResult>> {
        self.rollback().map_err(Into::into)
    }

    fn transaction_begin_block(&self) -> Result<(), Box<EvalAltResult>> {
        self.begin_transaction(true).map_err(Into::into)
    }

    fn transaction_finish_block(&self, commit: bool) -> Result<(), Box<EvalAltResult>> {
        self.finish_transaction(commit, true).map_err(Into::into)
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
        let transaction = self.transaction.lock().map_err(|error| error.to_string())?;
        let db = transaction.as_ref().map_or_else(
            || QueryConnection::Pool(self.db.clone()),
            |(transaction, _)| QueryConnection::Transaction(Arc::clone(transaction)),
        );
        let query = model.query(db, read, max_rows, self.timezone)?;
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
                _ => Err("database returned a mutation result for a read".into()),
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
        let transaction = self.transaction.lock().map_err(|error| error.to_string())?;
        let db = transaction.as_ref().map_or_else(
            || QueryConnection::Pool(self.db.clone()),
            |(transaction, _)| QueryConnection::Transaction(Arc::clone(transaction)),
        );
        let query = model.mutation(db, mutation, self.timezone)?;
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
                _ => Err("database returned an unexpected result for a mutation".into()),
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
                | Function::Lower
                | Function::DateFormat,
            ..
        } => Ok(Some(ColumnType::Text)),
        Condition::Function {
            function: Function::DatePart(_) | Function::DateDifference(_),
            ..
        } => Ok(Some(ColumnType::BigInteger)),
        Condition::Function {
            function: Function::ParseDateTime | Function::CurrentDateTime,
            ..
        } => Ok(Some(ColumnType::DateTime)),
        Condition::Function {
            function: Function::DateAdd(_) | Function::DateSubtract(_) | Function::DateTruncate,
            arguments,
        } => match arguments.first() {
            Some(argument) => field_type::<E>(argument),
            None => Ok(None),
        },
        Condition::Function {
            function: Function::CurrentDate | Function::ParseDate,
            ..
        } => Ok(Some(ColumnType::Date)),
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
                | Function::Sign
                | Function::DatePart(_),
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
    timezone: Tz,
) -> Result<Expr, String> {
    match condition {
        Condition::Field(name) => Ok(Expr::col(column::<E>(name)?.as_column_ref())),
        Condition::Value(value) => Ok(Expr::val(sql_value(value, expected, timezone)?)),
        Condition::IsNull(value) => Ok(expression::<E>(value, None, dialect, timezone)?.is_null()),
        Condition::Not(value) => Ok(expression::<E>(value, None, dialect, timezone)?.not()),
        Condition::In { value, values } => {
            if values.len() > super::MAX_MEMBERSHIP_VALUES {
                return Err("database membership list is too large".into());
            }
            if values.iter().any(Dynamic::is_unit) {
                return Err("database membership lists cannot contain null".into());
            }
            let ty = field_type::<E>(value)?;
            let operand = expression::<E>(value, None, dialect, timezone)?;
            if values.is_empty() {
                return Ok(Expr::val(false));
            }
            if dialect == DatabaseBackend::Sqlite && is_timestamp_type(ty.as_ref()) {
                let items = values
                    .iter()
                    .map(|value| sqlite_timestamp_parameter(value, timezone))
                    .collect::<Result<Vec<_>, _>>()?;
                return Ok(sqlite_timestamp_key(operand).is_in(items));
            }
            let items = values
                .iter()
                .map(|item| sql_value(item, ty.as_ref(), timezone).map(Expr::val))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(operand.is_in(items))
        }
        Condition::Binary { op, left, right } => {
            if *op == Operator::Add && (is_text::<E>(left)? || is_text::<E>(right)?) {
                validate_text::<E>(left)?;
                validate_text::<E>(right)?;
                return concat(
                    vec![
                        expression::<E>(left, None, dialect, timezone)?,
                        expression::<E>(right, None, dialect, timezone)?,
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
                let left = expression::<E>(left, left_null_type, dialect, timezone)?;
                let right = expression::<E>(right, right_null_type, dialect, timezone)?;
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
            let timestamp_comparison = dialect == DatabaseBackend::Sqlite
                && matches!(
                    op,
                    Operator::Eq
                        | Operator::Ne
                        | Operator::Lt
                        | Operator::Le
                        | Operator::Gt
                        | Operator::Ge
                )
                && (is_timestamp_type(left_type.as_ref())
                    || is_timestamp_type(right_type.as_ref()));
            let left = if timestamp_comparison {
                sqlite_timestamp_operand::<E>(left, right_type.as_ref(), timezone)?
            } else {
                expression::<E>(left, right_type.as_ref(), dialect, timezone)?
            };
            let right = if timestamp_comparison {
                sqlite_timestamp_operand::<E>(right, left_type.as_ref(), timezone)?
            } else {
                expression::<E>(right, left_type.as_ref(), dialect, timezone)?
            };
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
            Function::CurrentDate => {
                if !arguments.is_empty() {
                    return Err("today requires no arguments".into());
                }
                match dialect {
                    DatabaseBackend::Sqlite => Ok(Expr::cust("CURRENT_DATE")),
                    DatabaseBackend::Postgres => {
                        let timestamp = Func::cust(Alias::new("statement_timestamp"));
                        let utc = Func::cust(Alias::new("timezone"))
                            .arg(Expr::val("UTC"))
                            .arg(timestamp);
                        Ok(Expr::from(utc).cast_as(Alias::new("date")))
                    }
                    _ => Err("current date is unsupported by this database".into()),
                }
            }
            Function::CurrentDateTime => {
                if !arguments.is_empty() {
                    return Err("now requires no arguments".into());
                }
                match dialect {
                    DatabaseBackend::Sqlite => Ok(Func::cust(Alias::new("strftime"))
                        .arg(Expr::val("%Y-%m-%dT%H:%M:%fZ"))
                        .arg(Expr::val("now"))
                        .into()),
                    DatabaseBackend::Postgres => {
                        let timestamp = Expr::from(Func::cust(Alias::new("statement_timestamp")));
                        if matches!(expected, Some(ColumnType::TimestampWithTimeZone)) {
                            Ok(timestamp)
                        } else {
                            Ok(Func::cust(Alias::new("timezone"))
                                .arg(Expr::val("UTC"))
                                .arg(timestamp)
                                .into())
                        }
                    }
                    _ => Err("current timestamp is unsupported by this database".into()),
                }
            }
            Function::ParseDate => {
                let [Condition::Value(value)] = arguments.as_slice() else {
                    return Err("date requires a captured ISO date string".into());
                };
                Ok(Expr::val(sql_value(
                    value,
                    Some(&ColumnType::Date),
                    timezone,
                )?))
            }
            Function::ParseDateTime => {
                let [Condition::Value(value)] = arguments.as_slice() else {
                    return Err("datetime requires a captured ISO date/time string".into());
                };
                let datetime_type = match expected {
                    Some(ColumnType::TimestampWithTimeZone) => ColumnType::TimestampWithTimeZone,
                    _ => ColumnType::DateTime,
                };
                Ok(Expr::val(sql_value(value, Some(&datetime_type), timezone)?))
            }
            Function::DateDifference(unit) => {
                let [left, right] = arguments.as_slice() else {
                    return Err("invalid argument count for date difference".into());
                };
                let left_type = field_type::<E>(left)?;
                let right_type = field_type::<E>(right)?;
                if is_timestamp_type(left_type.as_ref()) || is_timestamp_type(right_type.as_ref()) {
                    for (value, ty) in [(left, &left_type), (right, &right_type)] {
                        match value {
                            Condition::Value(value) if value.is_string() || value.is_unit() => {}
                            _ if is_timestamp_type(ty.as_ref()) => {}
                            _ => {
                                return Err("timestamp difference requires timestamp values".into())
                            }
                        }
                    }
                    if matches!(unit, DateUnit::Month | DateUnit::Year) {
                        return calendar_timestamp_difference::<E>(
                            left,
                            right,
                            *unit,
                            left_type.as_ref(),
                            right_type.as_ref(),
                            dialect,
                            timezone,
                        );
                    }
                    return timestamp_difference::<E>(
                        left,
                        right,
                        *unit,
                        left_type.as_ref(),
                        right_type.as_ref(),
                        dialect,
                        timezone,
                    );
                }
                if !matches!(unit, DateUnit::Day | DateUnit::Month | DateUnit::Year) {
                    return Err("time difference requires timestamp values".into());
                }
                for date in [left, right] {
                    match date {
                        Condition::Value(value) if value.is_string() || value.is_unit() => {}
                        _ if matches!(field_type::<E>(date)?, Some(ColumnType::Date)) => {}
                        _ => return Err("day difference requires date values".into()),
                    }
                }
                let left = expression::<E>(left, Some(&ColumnType::Date), dialect, timezone)?;
                let right = expression::<E>(right, Some(&ColumnType::Date), dialect, timezone)?;
                if matches!(unit, DateUnit::Month | DateUnit::Year) {
                    return calendar_date_difference(left, right, *unit, dialect, false);
                }
                match dialect {
                    DatabaseBackend::Postgres => Ok(left.binary(BinOper::Sub, right)),
                    DatabaseBackend::Sqlite => {
                        let julian =
                            |date| Expr::from(Func::cust(Alias::new("julianday")).arg(date));
                        Ok(julian(left)
                            .binary(BinOper::Sub, julian(right))
                            .cast_as(Alias::new("bigint")))
                    }
                    _ => Err("date difference is unsupported by this database".into()),
                }
            }
            Function::DateAdd(unit) | Function::DateSubtract(unit) => {
                let [date, amount] = arguments.as_slice() else {
                    return Err(format!("invalid argument count for {function:?}"));
                };
                let date_type = field_type::<E>(date)?;
                let subtract = matches!(function, Function::DateSubtract(_));
                if is_timestamp_type(date_type.as_ref()) {
                    validate_integer::<E>(amount)?;
                    return timestamp_add::<E>(
                        date,
                        amount,
                        *unit,
                        subtract,
                        date_type.as_ref(),
                        dialect,
                        timezone,
                    );
                }
                if !matches!(field_type::<E>(date)?, Some(ColumnType::Date)) {
                    return Err("date arithmetic requires a date field".into());
                }
                if !matches!(unit, DateUnit::Day | DateUnit::Month | DateUnit::Year) {
                    return Err("time arithmetic requires a timestamp field".into());
                }
                validate_integer::<E>(amount)?;
                let date = expression::<E>(date, None, dialect, timezone)?;
                let amount = expression::<E>(amount, None, dialect, timezone)?;
                match dialect {
                    DatabaseBackend::Postgres => {
                        let amount = amount.cast_as(Alias::new("integer"));
                        let amount = match unit {
                            DateUnit::Day => amount,
                            DateUnit::Month => {
                                amount.binary(BinOper::Mul, Expr::cust("INTERVAL '1 month'"))
                            }
                            DateUnit::Year => {
                                amount.binary(BinOper::Mul, Expr::cust("INTERVAL '1 year'"))
                            }
                            _ => unreachable!(),
                        };
                        let result =
                            date.binary(if subtract { BinOper::Sub } else { BinOper::Add }, amount);
                        Ok(if *unit == DateUnit::Day {
                            result
                        } else {
                            result.cast_as(Alias::new("date"))
                        })
                    }
                    DatabaseBackend::Sqlite => Ok(sqlite_date_add(date, amount, *unit, subtract)),
                    _ => Err("date arithmetic is unsupported by this database".into()),
                }
            }
            Function::DatePart(unit) => {
                let [argument] = arguments.as_slice() else {
                    return Err(format!("invalid argument count for {function:?}"));
                };
                let argument_type = field_type::<E>(argument)?;
                let is_date = matches!(argument_type, Some(ColumnType::Date));
                let is_datetime = matches!(
                    argument_type,
                    Some(
                        ColumnType::DateTime
                            | ColumnType::Timestamp
                            | ColumnType::TimestampWithTimeZone
                    )
                );
                if !is_date && !is_datetime {
                    return Err("date parts require a date/time field".into());
                }
                if is_date && !matches!(unit, DateUnit::Year | DateUnit::Month | DateUnit::Day) {
                    return Err("time parts require a timestamp field".into());
                }
                let (part, format) = match unit {
                    DateUnit::Year => ("year", "%Y"),
                    DateUnit::Month => ("month", "%m"),
                    DateUnit::Day => ("day", "%d"),
                    DateUnit::Hour => ("hour", "%H"),
                    DateUnit::Minute => ("minute", "%M"),
                    DateUnit::Second => ("second", "%S"),
                };
                let mut argument = expression::<E>(argument, None, dialect, timezone)?;
                if dialect == DatabaseBackend::Postgres
                    && matches!(argument_type, Some(ColumnType::TimestampWithTimeZone))
                {
                    argument = Func::cust(Alias::new("timezone"))
                        .arg(Expr::val("UTC"))
                        .arg(argument)
                        .into();
                }
                let call = match dialect {
                    DatabaseBackend::Sqlite if is_datetime => Func::cust(Alias::new("strftime"))
                        .arg(Expr::val(format))
                        .arg(sqlite_timestamp_seconds(argument))
                        .arg(Expr::val("unixepoch")),
                    DatabaseBackend::Sqlite => Func::cust(Alias::new("strftime"))
                        .arg(Expr::val(format))
                        .arg(argument),
                    DatabaseBackend::Postgres => Func::cust(Alias::new("date_part"))
                        .arg(Expr::val(part))
                        .arg(argument),
                    _ => return Err("date parts are unsupported by this database".into()),
                };
                let part = Expr::from(call);
                let part = if dialect == DatabaseBackend::Postgres && *unit == DateUnit::Second {
                    Func::cust(Alias::new("trunc")).arg(part).into()
                } else {
                    part
                };
                Ok(part.cast_as(Alias::new("bigint")))
            }
            Function::DateTruncate => {
                let [date, unit] = arguments.as_slice() else {
                    return Err("invalid argument count for date truncation".into());
                };
                let Condition::Value(unit) = unit else {
                    return Err("date truncation unit must be a captured string".into());
                };
                if !unit.is_string() {
                    return Err("date truncation unit must be a string".into());
                }
                let unit = unit.clone_cast::<String>();
                let date_type = field_type::<E>(date)?;
                let is_datetime = is_timestamp_type(date_type.as_ref());
                let is_date = matches!(date_type, Some(ColumnType::Date));
                if !is_date && !is_datetime {
                    return Err("date truncation requires a date or timestamp field".into());
                }
                let format = match unit.as_str() {
                    "year" => "%Y-01-01T00:00:00Z",
                    "month" => "%Y-%m-01T00:00:00Z",
                    "day" => "%Y-%m-%dT00:00:00Z",
                    "hour" if is_datetime => "%Y-%m-%dT%H:00:00Z",
                    "minute" if is_datetime => "%Y-%m-%dT%H:%M:00Z",
                    "second" if is_datetime => "%Y-%m-%dT%H:%M:%SZ",
                    _ => return Err(format!("unsupported date truncation unit `{unit}`")),
                };
                let mut date = expression::<E>(date, None, dialect, timezone)?;
                match dialect {
                    DatabaseBackend::Sqlite if is_date => match unit.as_str() {
                        "year" | "month" => Ok(Func::cust(Alias::new("date"))
                            .arg(date)
                            .arg(Expr::val(format!("start of {unit}")))
                            .into()),
                        "day" => Ok(date),
                        _ => unreachable!(),
                    },
                    DatabaseBackend::Sqlite => Ok(Func::cust(Alias::new("strftime"))
                        .arg(Expr::val(format))
                        .arg(sqlite_timestamp_seconds(date))
                        .arg(Expr::val("unixepoch"))
                        .into()),
                    DatabaseBackend::Postgres => {
                        let offset = matches!(date_type, Some(ColumnType::TimestampWithTimeZone));
                        if offset {
                            date = Func::cust(Alias::new("timezone"))
                                .arg(Expr::val("UTC"))
                                .arg(date)
                                .into();
                        } else if is_date {
                            date = date.cast_as(Alias::new("timestamp"));
                        }
                        let truncated = Expr::from(
                            Func::cust(Alias::new("date_trunc"))
                                .arg(Expr::val(unit))
                                .arg(date),
                        );
                        Ok(if offset {
                            Func::cust(Alias::new("timezone"))
                                .arg(Expr::val("UTC"))
                                .arg(truncated)
                                .into()
                        } else if is_date {
                            truncated.cast_as(Alias::new("date"))
                        } else {
                            truncated
                        })
                    }
                    _ => Err("date truncation is unsupported by this database".into()),
                }
            }
            Function::DateFormat => {
                let [date, format] = arguments.as_slice() else {
                    return Err("invalid argument count for date format".into());
                };
                let date_type = field_type::<E>(date)?;
                let is_datetime = is_timestamp_type(date_type.as_ref());
                if !is_datetime && !matches!(date_type, Some(ColumnType::Date)) {
                    return Err("date formatting requires a date or timestamp field".into());
                }
                let Condition::Value(format) = format else {
                    return Err("date format must be a captured string".into());
                };
                if !format.is_string() {
                    return Err("date format must be a string".into());
                }
                let format = format.clone_cast::<String>();
                let postgres_format = postgres_date_format(&format, is_datetime)?;
                let mut date = expression::<E>(date, None, dialect, timezone)?;
                match dialect {
                    DatabaseBackend::Sqlite => {
                        let mut call = Func::cust(Alias::new("strftime")).arg(Expr::val(format));
                        if is_datetime {
                            call = call
                                .arg(sqlite_timestamp_seconds(date))
                                .arg(Expr::val("unixepoch"));
                        } else {
                            call = call.arg(date);
                        }
                        Ok(call.into())
                    }
                    DatabaseBackend::Postgres => {
                        if matches!(date_type, Some(ColumnType::TimestampWithTimeZone)) {
                            date = Func::cust(Alias::new("timezone"))
                                .arg(Expr::val("UTC"))
                                .arg(date)
                                .into();
                        } else if matches!(date_type, Some(ColumnType::Date)) {
                            date = date.cast_as(Alias::new("timestamp"));
                        }
                        Ok(Func::cust(Alias::new("to_char"))
                            .arg(date)
                            .arg(Expr::val(postgres_format))
                            .into())
                    }
                    _ => Err("date formatting is unsupported by this database".into()),
                }
            }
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
                        let haystack = expression::<E>(haystack, None, dialect, timezone)?;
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
                        expression::<E>(arg, hint, dialect, timezone)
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
                    expressions.push(expression::<E>(argument, None, dialect, timezone)?);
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
                    let mut argument = expression::<E>(argument, None, dialect, timezone)?;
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
                let argument = expression::<E>(argument, None, dialect, timezone)?;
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
                let mut value = expression::<E>(&arguments[0], None, dialect, timezone)?;
                if *function == Function::Round
                    && arguments.len() == 2
                    && dialect == DatabaseBackend::Postgres
                {
                    value = value.cast_as(Alias::new("numeric"));
                }
                let mut call = Func::cust(Alias::new(name)).arg(value);
                if let Some(precision) = arguments.get(1) {
                    validate_integer::<E>(precision)?;
                    let mut precision = expression::<E>(precision, None, dialect, timezone)?;
                    if dialect == DatabaseBackend::Postgres {
                        precision = precision.cast_as(Alias::new("integer"));
                    }
                    call = call.arg(precision);
                }
                Ok(call.into())
            }
        },
    }
}

fn sqlite_date_add(date: Expr, amount: Expr, unit: DateUnit, subtract: bool) -> Expr {
    let amount = if subtract {
        Expr::val(0).binary(BinOper::Sub, amount)
    } else {
        amount
    };
    if unit == DateUnit::Day {
        let modifier = amount.binary(BinOper::Custom("||"), Expr::val(" days"));
        return Func::cust(Alias::new("date"))
            .arg(date)
            .arg(modifier)
            .into();
    }
    let inputs = SqlQuery::select()
        .expr_as(date, Alias::new("date_add_value"))
        .expr_as(amount, Alias::new("date_add_amount"))
        .to_owned();
    let date = Expr::col(Alias::new("date_add_value"));
    let amount = Expr::col(Alias::new("date_add_amount"));
    let months = if unit == DateUnit::Year {
        amount.binary(BinOper::Mul, Expr::val(12))
    } else {
        amount
    };
    let shift = months.binary(BinOper::Custom("||"), Expr::val(" months"));
    let first = Expr::from(
        Func::cust(Alias::new("date"))
            .arg(date.clone())
            .arg(Expr::val("start of month"))
            .arg(shift),
    );
    let day = |date| {
        Expr::from(
            Func::cust(Alias::new("strftime"))
                .arg(Expr::val("%d"))
                .arg(date),
        )
        .cast_as(Alias::new("integer"))
    };
    let month = |date| {
        Expr::from(
            Func::cust(Alias::new("strftime"))
                .arg(Expr::val("%m"))
                .arg(date),
        )
    };
    let same_month_after = |days| {
        let later = Func::cust(Alias::new("date"))
            .arg(first.clone())
            .arg(Expr::val(days));
        month(Expr::from(later)).eq(month(first.clone()))
    };
    // Avoid stepping beyond SQLite's maximum date for December 9999.
    let month_length = Expr::case(same_month_after("+30 days"), 31)
        .case(same_month_after("+29 days"), 30)
        .case(same_month_after("+28 days"), 29)
        .finally(28);
    let capped = Expr::from(
        Func::cust(Alias::new("min"))
            .arg(day(date))
            .arg(month_length),
    );
    let modifier = capped
        .binary(BinOper::Sub, Expr::val(1))
        .binary(BinOper::Custom("||"), Expr::val(" days"));
    let result = Func::cust(Alias::new("date")).arg(first).arg(modifier);
    SqlQuery::select()
        .expr(result)
        .from_subquery(inputs, Alias::new("date_add_inputs"))
        .to_owned()
        .into()
}

fn calendar_date_difference(
    left: Expr,
    right: Expr,
    unit: DateUnit,
    dialect: DatabaseBackend,
    timestamp: bool,
) -> Result<Expr, String> {
    let order = left.clone().gte(right.clone());
    let early: Expr = Expr::case(order.clone(), right.clone())
        .finally(left.clone())
        .into();
    let late: Expr = Expr::case(order.clone(), left.clone())
        .finally(right.clone())
        .into();
    let part = |date: Expr, name: &str, format: &str| -> Result<Expr, String> {
        let value = match dialect {
            DatabaseBackend::Sqlite => {
                let date = if timestamp {
                    Expr::from(
                        Func::cust(Alias::new("substr"))
                            .arg(date)
                            .arg(Expr::val(1))
                            .arg(Expr::val(10)),
                    )
                } else {
                    date
                };
                Func::cust(Alias::new("strftime"))
                    .arg(Expr::val(format))
                    .arg(date)
            }
            DatabaseBackend::Postgres => Func::cust(Alias::new("date_part"))
                .arg(Expr::val(name))
                .arg(date.cast_as(Alias::new("timestamp"))),
            _ => return Err("calendar difference is unsupported by this database".into()),
        };
        Ok(Expr::from(value).cast_as(Alias::new("integer")))
    };
    let years = part(late.clone(), "year", "%Y")?
        .binary(BinOper::Sub, part(early.clone(), "year", "%Y")?)
        .binary(BinOper::Mul, Expr::val(12));
    let months = years.binary(
        BinOper::Add,
        part(late.clone(), "month", "%m")?
            .binary(BinOper::Sub, part(early.clone(), "month", "%m")?),
    );
    let candidate = match dialect {
        DatabaseBackend::Sqlite if timestamp => {
            let date = Func::cust(Alias::new("substr"))
                .arg(early.clone())
                .arg(Expr::val(1))
                .arg(Expr::val(10));
            let time = Func::cust(Alias::new("substr"))
                .arg(early)
                .arg(Expr::val(11));
            sqlite_date_add(date.into(), months.clone(), DateUnit::Month, false)
                .binary(BinOper::Custom("||"), time)
        }
        DatabaseBackend::Sqlite => sqlite_date_add(early, months.clone(), DateUnit::Month, false),
        DatabaseBackend::Postgres => early.binary(
            BinOper::Add,
            months
                .clone()
                .binary(BinOper::Mul, Expr::cust("INTERVAL '1 month'")),
        ),
        _ => return Err("calendar difference is unsupported by this database".into()),
    };
    let completed: Expr = Expr::case(
        candidate.gt(late),
        months.clone().binary(BinOper::Sub, Expr::val(1)),
    )
    .finally(months)
    .into();
    let signed: Expr = Expr::case(order, completed.clone())
        .finally(Expr::val(0).binary(BinOper::Sub, completed))
        .into();
    let result = if unit == DateUnit::Year {
        signed.binary(BinOper::Div, Expr::val(12))
    } else {
        signed
    };
    Ok(Expr::case(
        left.is_null().or(right.is_null()),
        Expr::val(Value::BigInt(None)),
    )
    .finally(result)
    .into())
}

fn calendar_timestamp_difference<E: EntityTrait>(
    left: &Condition,
    right: &Condition,
    unit: DateUnit,
    left_type: Option<&ColumnType>,
    right_type: Option<&ColumnType>,
    dialect: DatabaseBackend,
    timezone: Tz,
) -> Result<Expr, String> {
    let normalize = |value: &Condition, ty: Option<&ColumnType>| -> Result<Expr, String> {
        let value = expression::<E>(value, Some(&ColumnType::DateTime), dialect, timezone)?;
        match dialect {
            DatabaseBackend::Sqlite => {
                let (seconds, fraction) = sqlite_timestamp_components(value);
                let date = Func::cust(Alias::new("strftime"))
                    .arg(Expr::val("%Y-%m-%dT%H:%M:%S"))
                    .arg(seconds)
                    .arg(Expr::val("unixepoch"));
                Ok(Expr::from(date)
                    .binary(BinOper::Custom("||"), Expr::val("."))
                    .binary(BinOper::Custom("||"), fraction))
            }
            DatabaseBackend::Postgres => {
                if matches!(ty, Some(ColumnType::TimestampWithTimeZone)) {
                    Ok(Func::cust(Alias::new("timezone"))
                        .arg(Expr::val("UTC"))
                        .arg(value)
                        .into())
                } else {
                    Ok(value)
                }
            }
            _ => Err("timestamp calendar difference is unsupported by this database".into()),
        }
    };
    let inputs = SqlQuery::select()
        .expr_as(normalize(left, left_type)?, Alias::new("left_timestamp"))
        .expr_as(normalize(right, right_type)?, Alias::new("right_timestamp"))
        .to_owned();
    let result = calendar_date_difference(
        Expr::col(Alias::new("left_timestamp")),
        Expr::col(Alias::new("right_timestamp")),
        unit,
        dialect,
        true,
    )?;
    let query = SqlQuery::select()
        .expr(result)
        .from_subquery(inputs, Alias::new("calendar_inputs"))
        .to_owned();
    Ok(Expr::from(query))
}

fn timestamp_difference<E: EntityTrait>(
    left: &Condition,
    right: &Condition,
    unit: DateUnit,
    left_type: Option<&ColumnType>,
    right_type: Option<&ColumnType>,
    dialect: DatabaseBackend,
    timezone: Tz,
) -> Result<Expr, String> {
    let mut left = expression::<E>(left, Some(&ColumnType::DateTime), dialect, timezone)?;
    let mut right = expression::<E>(right, Some(&ColumnType::DateTime), dialect, timezone)?;
    let divisor = match unit {
        DateUnit::Day => 86_400,
        DateUnit::Hour => 3_600,
        DateUnit::Minute => 60,
        DateUnit::Second => 1,
        _ => return Err("unsupported timestamp difference unit".into()),
    };
    match dialect {
        DatabaseBackend::Sqlite => {
            let inputs = SqlQuery::select()
                .expr_as(left, Alias::new("difference_left"))
                .expr_as(right, Alias::new("difference_right"))
                .to_owned();
            let (left_seconds, left_fraction) =
                sqlite_timestamp_components(Expr::col(Alias::new("difference_left")));
            let (right_seconds, right_fraction) =
                sqlite_timestamp_components(Expr::col(Alias::new("difference_right")));
            let delta = left_seconds.binary(BinOper::Sub, right_seconds);
            let adjusted: Expr = Expr::case(
                delta
                    .clone()
                    .gt(Expr::val(0))
                    .and(left_fraction.clone().lt(right_fraction.clone())),
                delta.clone().binary(BinOper::Sub, Expr::val(1)),
            )
            .case(
                delta
                    .clone()
                    .lt(Expr::val(0))
                    .and(left_fraction.gt(right_fraction)),
                delta.clone().binary(BinOper::Add, Expr::val(1)),
            )
            .finally(delta)
            .into();
            Ok(SqlQuery::select()
                .expr(adjusted.binary(BinOper::Div, Expr::val(divisor)))
                .from_subquery(inputs, Alias::new("difference_inputs"))
                .to_owned()
                .into())
        }
        DatabaseBackend::Postgres => {
            let utc = |value| {
                Expr::from(
                    Func::cust(Alias::new("timezone"))
                        .arg(Expr::val("UTC"))
                        .arg(value),
                )
            };
            if matches!(left_type, Some(ColumnType::TimestampWithTimeZone)) {
                left = utc(left);
            }
            if matches!(right_type, Some(ColumnType::TimestampWithTimeZone)) {
                right = utc(right);
            }
            let interval = left.binary(BinOper::Sub, right);
            let seconds = Expr::cust_with_expr("EXTRACT(EPOCH FROM $1)", interval);
            let units = seconds.binary(BinOper::Div, Expr::val(divisor));
            Ok(
                Expr::from(Func::cust(Alias::new("trunc")).arg(units))
                    .cast_as(Alias::new("bigint")),
            )
        }
        _ => Err("timestamp difference is unsupported by this database".into()),
    }
}

fn timestamp_add<E: EntityTrait>(
    date: &Condition,
    amount: &Condition,
    unit: DateUnit,
    subtract: bool,
    date_type: Option<&ColumnType>,
    dialect: DatabaseBackend,
    timezone: Tz,
) -> Result<Expr, String> {
    let mut date = expression::<E>(date, None, dialect, timezone)?;
    let amount = expression::<E>(amount, None, dialect, timezone)?;
    let operation = if subtract { BinOper::Sub } else { BinOper::Add };
    match dialect {
        DatabaseBackend::Sqlite => {
            let inputs = SqlQuery::select()
                .expr_as(date, Alias::new("timestamp_add_value"))
                .expr_as(amount, Alias::new("timestamp_add_amount"))
                .to_owned();
            let (seconds, fraction) =
                sqlite_timestamp_components(Expr::col(Alias::new("timestamp_add_value")));
            let amount = Expr::col(Alias::new("timestamp_add_amount"));
            let base = if matches!(unit, DateUnit::Month | DateUnit::Year) {
                let day = Expr::from(
                    Func::cust(Alias::new("strftime"))
                        .arg(Expr::val("%Y-%m-%d"))
                        .arg(seconds.clone())
                        .arg(Expr::val("unixepoch")),
                );
                let clock = Expr::from(
                    Func::cust(Alias::new("strftime"))
                        .arg(Expr::val("T%H:%M:%S"))
                        .arg(seconds)
                        .arg(Expr::val("unixepoch")),
                );
                sqlite_date_add(day, amount, unit, subtract).binary(BinOper::Custom("||"), clock)
            } else {
                let multiplier = match unit {
                    DateUnit::Day => 86_400,
                    DateUnit::Hour => 3_600,
                    DateUnit::Minute => 60,
                    DateUnit::Second => 1,
                    _ => unreachable!(),
                };
                let delta = amount.binary(BinOper::Mul, Expr::val(multiplier));
                let shifted = seconds.binary(operation, delta);
                Func::cust(Alias::new("strftime"))
                    .arg(Expr::val("%Y-%m-%dT%H:%M:%S"))
                    .arg(shifted)
                    .arg(Expr::val("unixepoch"))
                    .into()
            };
            let fractional = Expr::case(fraction.clone().eq(Expr::val("")), Expr::val(""))
                .finally(Expr::val(".").binary(BinOper::Custom("||"), fraction));
            let result = base
                .binary(BinOper::Custom("||"), fractional)
                .binary(BinOper::Custom("||"), Expr::val("Z"));
            Ok(SqlQuery::select()
                .expr(result)
                .from_subquery(inputs, Alias::new("timestamp_add_inputs"))
                .to_owned()
                .into())
        }
        DatabaseBackend::Postgres => {
            let interval = match unit {
                DateUnit::Year => "INTERVAL '1 year'",
                DateUnit::Month => "INTERVAL '1 month'",
                DateUnit::Day => "INTERVAL '1 day'",
                DateUnit::Hour => "INTERVAL '1 hour'",
                DateUnit::Minute => "INTERVAL '1 minute'",
                DateUnit::Second => "INTERVAL '1 second'",
            };
            let offset = matches!(date_type, Some(ColumnType::TimestampWithTimeZone));
            if offset {
                date = Func::cust(Alias::new("timezone"))
                    .arg(Expr::val("UTC"))
                    .arg(date)
                    .into();
            }
            let shifted = date.binary(
                operation,
                amount
                    .cast_as(Alias::new("integer"))
                    .binary(BinOper::Mul, Expr::cust(interval)),
            );
            Ok(if offset {
                Func::cust(Alias::new("timezone"))
                    .arg(Expr::val("UTC"))
                    .arg(shifted)
                    .into()
            } else {
                shifted
            })
        }
        _ => Err("timestamp arithmetic is unsupported by this database".into()),
    }
}

fn is_timestamp_type(ty: Option<&ColumnType>) -> bool {
    matches!(
        ty,
        Some(ColumnType::DateTime | ColumnType::Timestamp | ColumnType::TimestampWithTimeZone)
    )
}

fn sqlite_timestamp_parameter(value: &Dynamic, timezone: Tz) -> Result<Expr, String> {
    if value.is_unit() {
        return Ok(Expr::val(Value::String(None)));
    }
    if !value.is_string() {
        return Err("expected an ISO date/time string".into());
    }
    let (datetime, _) = parse_iso_datetime(&value.clone_cast::<String>(), timezone)?;
    let timestamp = datetime.and_utc();
    let seconds = timestamp.timestamp();
    let fraction = format!("{:09}", timestamp.timestamp_subsec_nanos());
    let prefix = if seconds < 0 {
        format!("0{:019}", seconds - i64::MIN)
    } else {
        format!("1{seconds:019}")
    };
    Ok(Expr::val(format!(
        "{prefix}.{}",
        fraction.trim_end_matches('0')
    )))
}

fn sqlite_timestamp_operand<E: EntityTrait>(
    condition: &Condition,
    expected: Option<&ColumnType>,
    timezone: Tz,
) -> Result<Expr, String> {
    match condition {
        Condition::Value(value) => sqlite_timestamp_parameter(value, timezone),
        Condition::Function {
            function: Function::ParseDateTime,
            arguments,
        } => match arguments.as_slice() {
            [Condition::Value(value)] => sqlite_timestamp_parameter(value, timezone),
            _ => Err("datetime requires a captured ISO date/time string".into()),
        },
        _ => Ok(sqlite_timestamp_key(expression::<E>(
            condition,
            expected,
            DatabaseBackend::Sqlite,
            timezone,
        )?)),
    }
}

fn sqlite_timestamp_seconds(value: Expr) -> Expr {
    let input = SqlQuery::select()
        .expr_as(value, Alias::new("timestamp_seconds_value"))
        .to_owned();
    let (seconds, _) =
        sqlite_timestamp_components(Expr::col(Alias::new("timestamp_seconds_value")));
    SqlQuery::select()
        .expr(seconds)
        .from_subquery(input, Alias::new("timestamp_seconds_input"))
        .to_owned()
        .into()
}

fn sqlite_timestamp_components(value: Expr) -> (Expr, Expr) {
    let call = |name: &str, arguments: Vec<Expr>| {
        let mut function = Func::cust(Alias::new(name));
        for argument in arguments {
            function = function.arg(argument);
        }
        Expr::from(function)
    };
    let substring = |start, length| {
        call(
            "substr",
            vec![value.clone(), Expr::val(start), Expr::val(length)],
        )
    };
    let integer = call("typeof", vec![value.clone()]).eq(Expr::val("integer"));
    let utc_suffix = substring(-1, 1).eq(Expr::val("Z"));
    let offset_suffix = call("length", vec![value.clone()])
        .gt(Expr::val(16))
        .and(substring(-6, 1).is_in([Expr::val("+"), Expr::val("-")]));
    let suffix = Expr::case(utc_suffix.clone(), Expr::val("Z"))
        .case(offset_suffix.clone(), substring(-6, 6))
        .finally(Expr::val(""));
    let suffix_length = Expr::case(utc_suffix, Expr::val(1))
        .case(offset_suffix, Expr::val(6))
        .finally(Expr::val(0));
    let base: Expr = Expr::case(
        call("length", vec![value.clone()]).eq(Expr::val(10)),
        value
            .clone()
            .binary(BinOper::Custom("||"), Expr::val(" 00:00:00")),
    )
    .case(substring(17, 1).eq(Expr::val(":")), substring(1, 19))
    .finally(substring(1, 16).binary(BinOper::Custom("||"), Expr::val(":00")))
    .into();
    let seconds: Expr = Expr::case(integer.clone(), value.clone())
        .finally(
            call(
                "strftime",
                vec![Expr::val("%s"), base.binary(BinOper::Custom("||"), suffix)],
            )
            .cast_as(Alias::new("bigint")),
        )
        .into();
    let fraction_length = call("length", vec![value.clone()])
        .binary(BinOper::Sub, Expr::val(20))
        .binary(BinOper::Sub, suffix_length);
    let fraction = Expr::case(
        substring(20, 1).eq(Expr::val(".")),
        call(
            "substr",
            vec![value.clone(), Expr::val(21), fraction_length],
        ),
    )
    .finally(Expr::val(""));
    let fraction = call("rtrim", vec![fraction.into(), Expr::val("0")]);
    (seconds, fraction)
}

fn sqlite_timestamp_key(value: Expr) -> Expr {
    let input = SqlQuery::select()
        .expr_as(value, Alias::new("timestamp_key_value"))
        .to_owned();
    let (seconds, fraction) =
        sqlite_timestamp_components(Expr::col(Alias::new("timestamp_key_value")));
    let printf = |value| {
        Expr::from(
            Func::cust(Alias::new("printf"))
                .arg(Expr::val("%019d"))
                .arg(value),
        )
    };
    let negative = Expr::val("0").binary(
        BinOper::Custom("||"),
        printf(seconds.clone().binary(BinOper::Sub, Expr::val(i64::MIN))),
    );
    let positive = Expr::val("1").binary(BinOper::Custom("||"), printf(seconds.clone()));
    let prefix: Expr = Expr::case(seconds.clone().lt(Expr::val(0)), negative)
        .finally(positive)
        .into();
    let key = prefix
        .binary(BinOper::Custom("||"), Expr::val("."))
        .binary(BinOper::Custom("||"), fraction);
    let result = Expr::case(seconds.is_null(), Expr::val(Value::String(None))).finally(key);
    SqlQuery::select()
        .expr(result)
        .from_subquery(input, Alias::new("timestamp_key_input"))
        .to_owned()
        .into()
}

fn postgres_date_format(format: &str, is_datetime: bool) -> Result<String, String> {
    let mut result = String::new();
    let mut literal = String::new();
    let mut chars = format.chars();
    while let Some(ch) = chars.next() {
        if ch != '%' {
            if matches!(ch, '"' | '\\') || ch.is_control() {
                return Err("date format contains an unsupported literal character".into());
            }
            literal.push(ch);
            continue;
        }
        let token = chars.next().ok_or("incomplete date format directive")?;
        if token == '%' {
            literal.push('%');
            continue;
        }
        let translated = match token {
            'Y' => "YYYY",
            'm' => "MM",
            'd' => "DD",
            'H' if is_datetime => "HH24",
            'M' if is_datetime => "MI",
            'S' if is_datetime => "SS",
            _ => return Err(format!("unsupported date format directive `%{token}`")),
        };
        if !literal.is_empty() {
            result.push('"');
            result.push_str(&literal);
            result.push('"');
            literal.clear();
        }
        result.push_str(translated);
    }
    if !literal.is_empty() {
        result.push('"');
        result.push_str(&literal);
        result.push('"');
    }
    Ok(result)
}

// Check values against the native type before binding, including integer range.
// When no field supplies a type, retain a supported Rhai scalar's own type.
fn sql_value(
    value: &Dynamic,
    expected: Option<&ColumnType>,
    timezone: Tz,
) -> Result<Value, String> {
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
            Some(ColumnType::Date) => Ok(Value::ChronoDate(None)),
            Some(ColumnType::DateTime | ColumnType::Timestamp) => Ok(Value::ChronoDateTime(None)),
            Some(ColumnType::TimestampWithTimeZone) => Ok(Value::ChronoDateTimeWithTimeZone(None)),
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
        Some(ColumnType::Date) => {
            if !value.is_string() {
                return Err("expected an ISO date string".into());
            }
            let text = value.clone_cast::<String>();
            let bytes = text.as_bytes();
            if bytes.len() != 10
                || bytes[4] != b'-'
                || bytes[7] != b'-'
                || !bytes
                    .iter()
                    .enumerate()
                    .all(|(index, byte)| index == 4 || index == 7 || byte.is_ascii_digit())
            {
                return Err("expected an ISO date in YYYY-MM-DD format".into());
            }
            let date = Date::parse_from_str(&text, "%Y-%m-%d")
                .map_err(|_| "invalid ISO date".to_owned())?;
            Value::ChronoDate(Some(date))
        }
        Some(ColumnType::DateTime | ColumnType::Timestamp) => {
            if !value.is_string() {
                return Err("expected an ISO date/time string".into());
            }
            let text = value.clone_cast::<String>();
            let (datetime, _) = parse_iso_datetime(&text, timezone)?;
            Value::ChronoDateTime(Some(datetime))
        }
        Some(ColumnType::TimestampWithTimeZone) => {
            if !value.is_string() {
                return Err("expected an ISO date/time string".into());
            }
            let text = value.clone_cast::<String>();
            let (_, datetime) = parse_iso_datetime(&text, timezone)?;
            Value::ChronoDateTimeWithTimeZone(Some(datetime))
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

fn parse_iso_datetime(
    value: &str,
    timezone: Tz,
) -> Result<(SeaDateTime, SeaDateTimeWithTimeZone), String> {
    if let Some((_, fraction)) = value.split_once('.') {
        let digits: String = fraction.chars().take_while(char::is_ascii_digit).collect();
        if digits.len() > 9 && digits.as_bytes()[9..].iter().any(|digit| *digit != b'0') {
            return Err("date/time precision exceeds nanoseconds".into());
        }
    }
    let naive_utc = if let Ok(datetime) = SeaDateTimeWithTimeZone::parse_from_rfc3339(value) {
        datetime.naive_utc()
    } else {
        let local = SeaDateTime::parse_from_str(value, "%Y-%m-%dT%H:%M:%S%.f")
            .or_else(|_| SeaDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S%.f"))
            .map_err(|_| "expected a valid ISO 8601 date/time".to_owned())?;
        match timezone.from_local_datetime(&local) {
            LocalResult::Single(datetime) => datetime.naive_utc(),
            LocalResult::Ambiguous(_, _) => {
                return Err(format!(
                    "ambiguous local date/time in timezone `{timezone}`"
                ));
            }
            LocalResult::None => {
                return Err(format!(
                    "nonexistent local date/time in timezone `{timezone}`"
                ));
            }
        }
    };
    if naive_utc.and_utc().timestamp_subsec_nanos() >= 1_000_000_000 {
        return Err("leap-second date/time values are unsupported".into());
    }
    let utc_text = format!("{}Z", naive_utc.format("%Y-%m-%dT%H:%M:%S%.f"));
    let utc_with_offset = SeaDateTimeWithTimeZone::parse_from_rfc3339(&utc_text)
        .map_err(|_| "invalid ISO 8601 date/time".to_owned())?;
    Ok((naive_utc, utc_with_offset))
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
            Value::ChronoDate(value) => value
                .map(|date| Dynamic::from(date.format("%Y-%m-%d").to_string()))
                .unwrap_or(Dynamic::UNIT),
            Value::ChronoDateTime(value) => value
                .map(|datetime| {
                    Dynamic::from(format!("{}Z", datetime.format("%Y-%m-%dT%H:%M:%S%.f")))
                })
                .unwrap_or(Dynamic::UNIT),
            Value::ChronoDateTimeWithTimeZone(value) => value
                .map(|datetime| Dynamic::from(datetime.to_rfc3339()))
                .unwrap_or(Dynamic::UNIT),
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
        happened_at: DateTime,
        happened_tz: DateTimeWithTimeZone,
        due_date: Date,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}

    #[test]
    fn postgres_second_extraction_truncates_fraction() {
        let condition = Condition::Function {
            function: Function::DatePart(DateUnit::Second),
            arguments: vec![Condition::Field("happened_at".into())],
        };
        let sql = Query::select()
            .expr(
                expression::<Entity>(&condition, None, DatabaseBackend::Postgres, chrono_tz::UTC)
                    .unwrap(),
            )
            .to_string(PostgresQueryBuilder);
        assert_eq!(
            sql,
            r#"SELECT CAST(trunc(date_part('second', "numbers"."happened_at")) AS bigint)"#
        );
    }

    #[test]
    fn postgres_offset_timestamp_parts_use_utc() {
        let condition = Condition::Function {
            function: Function::DatePart(DateUnit::Hour),
            arguments: vec![Condition::Field("happened_tz".into())],
        };
        let sql = Query::select()
            .expr(
                expression::<Entity>(&condition, None, DatabaseBackend::Postgres, chrono_tz::UTC)
                    .unwrap(),
            )
            .to_string(PostgresQueryBuilder);
        assert_eq!(
            sql,
            r#"SELECT CAST(date_part('hour', timezone('UTC', "numbers"."happened_tz")) AS bigint)"#
        );
    }

    #[test]
    fn postgres_month_arithmetic_uses_native_interval() {
        let condition = Condition::Function {
            function: Function::DateAdd(DateUnit::Month),
            arguments: vec![
                Condition::Field("due_date".into()),
                Condition::Value(1_i64.into()),
            ],
        };
        let sql = Query::select()
            .expr(
                expression::<Entity>(&condition, None, DatabaseBackend::Postgres, chrono_tz::UTC)
                    .unwrap(),
            )
            .to_string(PostgresQueryBuilder);
        assert_eq!(
            sql,
            r#"SELECT CAST(("numbers"."due_date" + (CAST(1 AS integer) * (INTERVAL '1 month'))) AS date)"#
        );
    }

    #[test]
    fn sqlite_nested_month_arithmetic_has_bounded_sql_size() {
        for field in ["due_date", "happened_at"] {
            let mut condition = Condition::Field(field.into());
            for _ in 0..6 {
                condition = Condition::Function {
                    function: Function::DateAdd(DateUnit::Month),
                    arguments: vec![condition, Condition::Value(1_i64.into())],
                };
            }
            let sql = Query::select()
                .expr(
                    expression::<Entity>(&condition, None, DatabaseBackend::Sqlite, chrono_tz::UTC)
                        .unwrap(),
                )
                .to_string(SqliteQueryBuilder);
            assert!(sql.len() < 150_000, "{field}");
        }
    }

    #[test]
    fn postgres_today_uses_utc_statement_time() {
        let condition = Condition::Function {
            function: Function::CurrentDate,
            arguments: vec![],
        };
        let sql = Query::select()
            .expr(
                expression::<Entity>(&condition, None, DatabaseBackend::Postgres, chrono_tz::UTC)
                    .unwrap(),
            )
            .to_string(PostgresQueryBuilder);
        assert_eq!(
            sql,
            "SELECT CAST(timezone('UTC', statement_timestamp()) AS date)"
        );
    }

    #[test]
    fn postgres_now_uses_the_expected_timestamp_type() {
        let condition = Condition::Function {
            function: Function::CurrentDateTime,
            arguments: vec![],
        };
        let render = |expected| {
            Query::select()
                .expr(
                    expression::<Entity>(
                        &condition,
                        expected,
                        DatabaseBackend::Postgres,
                        chrono_tz::UTC,
                    )
                    .unwrap(),
                )
                .to_string(PostgresQueryBuilder)
        };
        assert_eq!(
            render(None),
            "SELECT timezone('UTC', statement_timestamp())"
        );
        assert_eq!(
            render(Some(&ColumnType::TimestampWithTimeZone)),
            "SELECT statement_timestamp()"
        );
    }

    #[test]
    fn postgres_date_format_uses_quoted_literals() {
        let condition = Condition::Function {
            function: Function::DateFormat,
            arguments: vec![
                Condition::Field("due_date".into()),
                Condition::Value("date: %d/%m/%Y %%".into()),
            ],
        };
        let sql = Query::select()
            .expr(
                expression::<Entity>(&condition, None, DatabaseBackend::Postgres, chrono_tz::UTC)
                    .unwrap(),
            )
            .to_string(PostgresQueryBuilder);
        assert_eq!(
            sql,
            r#"SELECT to_char(CAST("numbers"."due_date" AS timestamp), '"date: "DD"/"MM"/"YYYY" %"')"#
        );
    }

    #[test]
    fn postgres_offset_timestamp_format_uses_utc() {
        let condition = Condition::Function {
            function: Function::DateFormat,
            arguments: vec![
                Condition::Field("happened_tz".into()),
                Condition::Value("%H:%M:%S".into()),
            ],
        };
        let sql = Query::select()
            .expr(
                expression::<Entity>(&condition, None, DatabaseBackend::Postgres, chrono_tz::UTC)
                    .unwrap(),
            )
            .to_string(PostgresQueryBuilder);
        assert_eq!(
            sql,
            r#"SELECT to_char(timezone('UTC', "numbers"."happened_tz"), 'HH24":"MI":"SS')"#
        );
    }

    #[test]
    fn postgres_offset_timestamp_arithmetic_uses_utc() {
        let condition = Condition::Function {
            function: Function::DateAdd(DateUnit::Hour),
            arguments: vec![
                Condition::Field("happened_tz".into()),
                Condition::Value(1_i64.into()),
            ],
        };
        let sql = Query::select()
            .expr(
                expression::<Entity>(&condition, None, DatabaseBackend::Postgres, chrono_tz::UTC)
                    .unwrap(),
            )
            .to_string(PostgresQueryBuilder);
        assert_eq!(
            sql,
            r#"SELECT timezone('UTC', timezone('UTC', "numbers"."happened_tz") + (CAST(1 AS integer) * (INTERVAL '1 hour')))"#
        );
    }

    #[test]
    fn postgres_date_difference_uses_native_date_subtraction() {
        let condition = Condition::Function {
            function: Function::DateDifference(DateUnit::Day),
            arguments: vec![
                Condition::Field("due_date".into()),
                Condition::Function {
                    function: Function::CurrentDate,
                    arguments: vec![],
                },
            ],
        };
        let sql = Query::select()
            .expr(
                expression::<Entity>(&condition, None, DatabaseBackend::Postgres, chrono_tz::UTC)
                    .unwrap(),
            )
            .to_string(PostgresQueryBuilder);
        assert_eq!(
            sql,
            r#"SELECT "numbers"."due_date" - CAST(timezone('UTC', statement_timestamp()) AS date)"#
        );
    }

    #[test]
    fn postgres_calendar_difference_uses_month_interval_and_null_guard() {
        let condition = Condition::Function {
            function: Function::DateDifference(DateUnit::Year),
            arguments: vec![
                Condition::Field("due_date".into()),
                Condition::Function {
                    function: Function::CurrentDate,
                    arguments: vec![],
                },
            ],
        };
        let sql = Query::select()
            .expr(
                expression::<Entity>(&condition, None, DatabaseBackend::Postgres, chrono_tz::UTC)
                    .unwrap(),
            )
            .to_string(PostgresQueryBuilder);
        assert!(sql.contains("IS NULL"));
        assert!(sql.contains("date_part('year'"));
        assert!(sql.contains("date_part('month'"));
        assert!(sql.contains("INTERVAL '1 month'"));
        assert!(sql.contains(" / 12"));
    }

    #[test]
    fn postgres_timestamp_calendar_difference_normalizes_offsets_to_utc() {
        let condition = Condition::Function {
            function: Function::DateDifference(DateUnit::Month),
            arguments: vec![
                Condition::Field("happened_tz".into()),
                Condition::Field("happened_at".into()),
            ],
        };
        let sql = Query::select()
            .expr(
                expression::<Entity>(&condition, None, DatabaseBackend::Postgres, chrono_tz::UTC)
                    .unwrap(),
            )
            .to_string(PostgresQueryBuilder);
        assert!(sql.contains(r#"timezone('UTC', "numbers"."happened_tz") AS "left_timestamp""#));
        assert!(sql.contains(r#""numbers"."happened_at" AS "right_timestamp""#));
        assert!(sql.contains("INTERVAL '1 month'"));
        assert!(sql.len() < 20_000);
    }

    #[test]
    fn mysql_date_time_operations_report_unsupported() {
        let cases = [
            (
                Function::DatePart(DateUnit::Year),
                vec![Condition::Field("due_date".into())],
            ),
            (
                Function::DateAdd(DateUnit::Month),
                vec![
                    Condition::Field("happened_at".into()),
                    Condition::Value(1_i64.into()),
                ],
            ),
            (
                Function::DateDifference(DateUnit::Year),
                vec![
                    Condition::Field("due_date".into()),
                    Condition::Field("due_date".into()),
                ],
            ),
            (
                Function::DateTruncate,
                vec![
                    Condition::Field("happened_at".into()),
                    Condition::Value("day".into()),
                ],
            ),
            (
                Function::DateFormat,
                vec![
                    Condition::Field("due_date".into()),
                    Condition::Value("%Y".into()),
                ],
            ),
        ];
        for (function, arguments) in cases {
            let condition = Condition::Function {
                function,
                arguments,
            };
            let error =
                expression::<Entity>(&condition, None, DatabaseBackend::MySql, chrono_tz::UTC)
                    .unwrap_err();
            assert!(error.contains("unsupported"), "{function:?}: {error}");
        }
    }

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
                .expr(expression::<Entity>(&condition, None, dialect, chrono_tz::UTC).unwrap())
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
