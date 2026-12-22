//! SeaORM 2.x adapter for registered entities.
//!
//! The application supplies its existing pool and registers entity types under
//! script-facing names. Requests are translated using those entity definitions,
//! then run on a dedicated worker while the synchronous caller waits.
//! Only the scalar types and functions implemented below are currently
//! supported; other requests return errors rather than being filtered in memory.

#[cfg(not(any(feature = "db-sqlite", feature = "db-postgres", feature = "db-mysql")))]
compile_error!(
    "`db-sea-orm` requires a database feature: `db-sqlite`, `db-postgres` or `db-mysql`"
);

use std::any::Any;
use std::collections::HashMap;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::{mpsc, Arc, Mutex, RwLock};

use rhai::{Dynamic, EvalAltResult, Map};
use sea_orm::sea_query::{ColumnRef, Expr, ExprTrait, Value};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ColumnType, ConnectionTrait, DatabaseBackend,
    DatabaseConnection, DatabaseTransaction, EntityTrait, IdenStatic, Iterable, LoaderTrait,
    ModelTrait, PaginatorTrait, PrimaryKeyToColumn, PrimaryKeyTrait, QueryFilter, QueryOrder,
    QuerySelect, TransactionTrait,
};

use super::sql::{self, Columns, Dialect};
use super::{
    AssignmentOp, Backend, Condition, Field, FieldInfo, FieldType, Model, Mutation, MutationResult,
    Operator, Read, ReadResult, SortDirection,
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
        timezone: chrono::FixedOffset,
    ) -> Result<Query, String>;
    fn mutation(
        &self,
        db: QueryConnection,
        mutation: Mutation,
        timezone: chrono::FixedOffset,
    ) -> Result<Query, String>;
    // The loader is a `RelationLoader<E>` behind `Any`; a mismatch is an error.
    fn add_relation(&self, name: String, loader: Box<dyn Any>) -> Result<(), String>;
}

// Loads one relation for every parent through SeaORM's batch loaders and
// returns one Rhai value per parent: an array (has-many) or a map or unit (has-one).
type RelationLoader<E> = Arc<
    dyn Fn(
            Arc<Vec<<E as EntityTrait>::Model>>,
            QueryConnection,
            usize,
        ) -> Pin<Box<dyn Future<Output = Result<Vec<Dynamic>, String>> + Send>>
        + Send
        + Sync,
>;

struct Entity<E: EntityTrait> {
    relations: RwLock<HashMap<String, RelationLoader<E>>>,
    marker: PhantomData<E>,
}

impl<E: EntityTrait> Entity<E> {
    fn new() -> Self {
        Self {
            relations: RwLock::new(HashMap::new()),
            marker: PhantomData,
        }
    }
}

fn load_many<E, R>() -> RelationLoader<E>
where
    E: EntityTrait + sea_orm::Related<R>,
    E::Model: Send + Sync + 'static,
    R: EntityTrait,
    R::Model: Send + Sync + 'static,
{
    Arc::new(|parents, db, cap| {
        Box::pin(async move {
            validate_result_types::<R>(dialect(database_dialect(&db)?)?)?;
            let loaded = match &db {
                QueryConnection::Pool(db) => (*parents).load_many(R::find(), db).await,
                QueryConnection::Transaction(db) => {
                    (*parents).load_many(R::find(), db.as_ref()).await
                }
            }
            .map_err(|error| error.to_string())?;
            loaded
                .into_iter()
                .map(|children| {
                    if children.len() > cap {
                        return Err(format!("related rows exceed the array limit of {cap}"));
                    }
                    children
                        .iter()
                        .map(|child| record::<R>(child).map(Dynamic::from))
                        .collect::<Result<rhai::Array, _>>()
                        .map(Dynamic::from)
                })
                .collect()
        })
    })
}

fn load_one<E, R>() -> RelationLoader<E>
where
    E: EntityTrait + sea_orm::Related<R>,
    E::Model: Send + Sync + 'static,
    R: EntityTrait,
    R::Model: Send + Sync + 'static,
{
    Arc::new(|parents, db, _| {
        Box::pin(async move {
            validate_result_types::<R>(dialect(database_dialect(&db)?)?)?;
            let loaded = match &db {
                QueryConnection::Pool(db) => (*parents).load_one(R::find(), db).await,
                QueryConnection::Transaction(db) => {
                    (*parents).load_one(R::find(), db.as_ref()).await
                }
            }
            .map_err(|error| error.to_string())?;
            loaded
                .into_iter()
                .map(|child| {
                    child.map_or(Ok(Dynamic::UNIT), |child| {
                        record::<R>(&child).map(Dynamic::from)
                    })
                })
                .collect()
        })
    })
}

// Records for the parents, each with the loaded relations under their names.
async fn records_with<E: EntityTrait>(
    models: Vec<E::Model>,
    loaders: &[(String, RelationLoader<E>)],
    db: &QueryConnection,
    cap: usize,
) -> Result<Vec<Map>, String> {
    let mut records = models
        .iter()
        .map(record::<E>)
        .collect::<Result<Vec<_>, _>>()?;
    let models = Arc::new(models);
    for (name, loader) in loaders {
        let values = loader(Arc::clone(&models), db.clone(), cap).await?;
        for (record, value) in records.iter_mut().zip(values) {
            record.insert(name.as_str().into(), value);
        }
    }
    Ok(records)
}

impl<E> RegisteredModel for Entity<E>
where
    E: EntityTrait + Send + Sync + 'static,
    E::Model: Send + Sync + 'static,
    E::ActiveModel: Send + 'static,
{
    fn add_relation(&self, name: String, loader: Box<dyn Any>) -> Result<(), String> {
        if E::Column::iter().any(|column| column.as_str() == name) {
            return Err(format!("relation `{name}` collides with a column name"));
        }
        let loader = loader
            .downcast::<RelationLoader<E>>()
            .map_err(|_| "relation does not belong to this model".to_owned())?;
        let mut relations = self.relations.write().map_err(|error| error.to_string())?;
        if relations.contains_key(&name) {
            return Err(format!("relation `{name}` is already registered"));
        }
        relations.insert(name, *loader);
        Ok(())
    }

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
        timezone: chrono::FixedOffset,
    ) -> Result<Query, String> {
        let dialect = database_dialect(&db)?;
        let (read, loaders, max_related) = match read {
            Read::With {
                read,
                relations,
                max_related,
            } => {
                if matches!(*read, Read::Count(_) | Read::With { .. }) {
                    return Err("`with` applies only to record reads".into());
                }
                let known = self.relations.read().map_err(|error| error.to_string())?;
                let loaders = relations
                    .into_iter()
                    .map(|name| {
                        known
                            .get(&name)
                            .cloned()
                            .map(|loader| (name.clone(), loader))
                            .ok_or_else(|| format!("unknown relation `{name}`"))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                (*read, loaders, max_related)
            }
            read => (read, Vec::new(), 0),
        };
        if let Read::Count(condition) = read {
            let query = E::find().filter(expression::<E>(&condition, None, dialect, timezone)?);
            return Ok(Box::pin(async move {
                let count = execute_on!(query, count, db).map_err(|error| error.to_string())?;
                Ok(JobOutput::Read(ReadResult::Count(count)))
            }));
        }
        // The entity query returns every model column. Reject unsupported
        // result types before sending any request to the database.
        validate_result_types::<E>(self::dialect(dialect)?)?;
        let mut query = E::find();
        let keyed = match read {
            Read::Count(_) | Read::With { .. } => {
                unreachable!("count and relation reads are handled before building the query")
            }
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
                let mut records =
                    records_with::<E>(vec![model], &loaders, &db, max_related).await?;
                let record = records.pop().ok_or("record not found")?;
                Ok(JobOutput::Read(ReadResult::Record(record)))
            } else {
                let models = execute_on!(query, all, db).map_err(|error| error.to_string())?;
                let records = records_with::<E>(models, &loaders, &db, max_related).await?;
                Ok(JobOutput::Read(ReadResult::Records(records)))
            }
        }))
    }

    fn mutation(
        &self,
        db: QueryConnection,
        mutation: Mutation,
        timezone: chrono::FixedOffset,
    ) -> Result<Query, String> {
        let dialect = database_dialect(&db)?;
        match mutation {
            Mutation::Insert { key, values } => {
                validate_result_types::<E>(self::dialect(dialect)?)?;
                let mut active = E::ActiveModel::default();
                for (name, value) in values {
                    let col = column::<E>(&name)?;
                    let ty = col.def().get_column_type().clone();
                    sql::validate_naive_timestamp_write(
                        &EntityColumns::<E>(PhantomData),
                        &Condition::Value(value.clone()),
                        &ty,
                    )?;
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
                        sql::validate_naive_timestamp_write(
                            &EntityColumns::<E>(PhantomData),
                            &Condition::Value(value.clone()),
                            col.def().get_column_type(),
                        )?;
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
                    sql::validate_naive_timestamp_write(
                        &EntityColumns::<E>(PhantomData),
                        &value,
                        &ty,
                    )?;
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
                        Read::With { .. } => {
                            return Err("a write target cannot load relations".into())
                        }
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
                        Read::With { .. } => {
                            return Err("a write target cannot load relations".into())
                        }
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

fn validate_result_types<E: EntityTrait>(dialect: Dialect) -> Result<(), String> {
    for column in E::Column::iter() {
        let ty = column.def().get_column_type().clone();
        let supported = match common_type(&ty) {
            FieldType::Array => dialect == Dialect::Postgres && sql::is_supported_array(&ty),
            _ => sql::is_supported_result(&ty),
        };
        if !supported {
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
    timezone: chrono::FixedOffset,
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
            timezone: sql::utc(),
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

    /// Set the default fixed offset in minutes east of UTC, from -1439 to 1439.
    /// Explicit timestamp offsets take precedence; the default is zero.
    pub fn set_default_timezone(&mut self, offset_minutes: i32) -> Result<(), String> {
        self.timezone = sql::utc_offset(offset_minutes)?;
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
        let entity = Entity::<E>::new();
        let metadata = entity.metadata();
        if metadata.key_fields.is_empty() || metadata.key_fields.len() > 16 {
            return Err(format!(
                "model `{name}` must have between 1 and 16 key fields"
            ));
        }
        self.models.insert(name, Arc::new(entity));
        Ok(())
    }

    /// Register a has-many relation of `model`, loaded by `with` as an array of
    /// maps under `relation`, using SeaORM's batch loader for `E: Related<R>`.
    ///
    /// The relation name must not collide with a column or another relation of
    /// the model. A relation returning more rows than the array limit for any
    /// parent is an error.
    pub fn register_has_many<E, R>(
        &mut self,
        model: &str,
        relation: impl Into<String>,
    ) -> Result<(), String>
    where
        E: EntityTrait + sea_orm::Related<R> + Send + Sync + 'static,
        E::Model: Send + Sync + 'static,
        R: EntityTrait,
        R::Model: Send + Sync + 'static,
    {
        self.add_relation(model, relation.into(), Box::new(load_many::<E, R>()))
    }

    /// Register a has-one or belongs-to relation of `model`, loaded by `with` as
    /// a map, or `()` when there is no related row.
    pub fn register_has_one<E, R>(
        &mut self,
        model: &str,
        relation: impl Into<String>,
    ) -> Result<(), String>
    where
        E: EntityTrait + sea_orm::Related<R> + Send + Sync + 'static,
        E::Model: Send + Sync + 'static,
        R: EntityTrait,
        R::Model: Send + Sync + 'static,
    {
        self.add_relation(model, relation.into(), Box::new(load_one::<E, R>()))
    }

    fn add_relation(
        &mut self,
        model: &str,
        relation: String,
        loader: Box<dyn Any>,
    ) -> Result<(), String> {
        self.models
            .get(model)
            .ok_or_else(|| format!("unknown database model `{model}`"))?
            .add_relation(relation, loader)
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
    sql::common_type(column)
}

fn column<E: EntityTrait>(name: &str) -> Result<E::Column, String> {
    E::Column::iter()
        .find(|column| column.as_str() == name)
        .ok_or_else(|| format!("unknown database field `{name}`"))
}

struct EntityColumns<E>(PhantomData<E>);

impl<E: EntityTrait> Columns for EntityColumns<E> {
    fn column_ref(&self, name: &str) -> Result<ColumnRef, String> {
        Ok(column::<E>(name)?.as_column_ref().into())
    }

    fn column_type(&self, name: &str) -> Result<ColumnType, String> {
        Ok(column::<E>(name)?.def().get_column_type().clone())
    }
}

fn dialect(backend: DatabaseBackend) -> Result<Dialect, String> {
    match backend {
        DatabaseBackend::Sqlite => Ok(Dialect::Sqlite),
        DatabaseBackend::Postgres => Ok(Dialect::Postgres),
        DatabaseBackend::MySql => Ok(Dialect::MySql),
        #[allow(unreachable_patterns)]
        _ => Err("unsupported database backend".into()),
    }
}

fn expression<E: EntityTrait>(
    condition: &Condition,
    expected: Option<&ColumnType>,
    backend: DatabaseBackend,
    timezone: chrono::FixedOffset,
) -> Result<Expr, String> {
    sql::expression(
        &EntityColumns::<E>(PhantomData),
        condition,
        expected,
        dialect(backend)?,
        timezone,
    )
}

fn sql_value(
    value: &Dynamic,
    expected: Option<&ColumnType>,
    timezone: chrono::FixedOffset,
) -> Result<Value, String> {
    sql::sql_value(value, expected, timezone)
}

// Return detached Rhai maps; changing them cannot update the SeaORM model.
// Nullable scalar values become unit, and unsigned values must fit Rhai's INT.
fn record<E: EntityTrait>(model: &E::Model) -> Result<Map, String> {
    let mut result = Map::new();
    for column in E::Column::iter() {
        let dynamic = sql::value_to_dynamic(model.get(column), column.as_str())?;
        result.insert(column.as_str().into(), dynamic);
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DateUnit, Function};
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
                expression::<Entity>(
                    &condition,
                    None,
                    DatabaseBackend::Postgres,
                    chrono::FixedOffset::east_opt(0).unwrap(),
                )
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
                expression::<Entity>(
                    &condition,
                    None,
                    DatabaseBackend::Postgres,
                    chrono::FixedOffset::east_opt(0).unwrap(),
                )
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
                expression::<Entity>(
                    &condition,
                    None,
                    DatabaseBackend::Postgres,
                    chrono::FixedOffset::east_opt(0).unwrap(),
                )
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
                    expression::<Entity>(
                        &condition,
                        None,
                        DatabaseBackend::Sqlite,
                        chrono::FixedOffset::east_opt(0).unwrap(),
                    )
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
                expression::<Entity>(
                    &condition,
                    None,
                    DatabaseBackend::Postgres,
                    chrono::FixedOffset::east_opt(0).unwrap(),
                )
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
                        chrono::FixedOffset::east_opt(0).unwrap(),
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
                expression::<Entity>(
                    &condition,
                    None,
                    DatabaseBackend::Postgres,
                    chrono::FixedOffset::east_opt(0).unwrap(),
                )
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
                expression::<Entity>(
                    &condition,
                    None,
                    DatabaseBackend::Postgres,
                    chrono::FixedOffset::east_opt(0).unwrap(),
                )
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
                expression::<Entity>(
                    &condition,
                    None,
                    DatabaseBackend::Postgres,
                    chrono::FixedOffset::east_opt(0).unwrap(),
                )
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
                expression::<Entity>(
                    &condition,
                    None,
                    DatabaseBackend::Postgres,
                    chrono::FixedOffset::east_opt(0).unwrap(),
                )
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
                expression::<Entity>(
                    &condition,
                    None,
                    DatabaseBackend::Postgres,
                    chrono::FixedOffset::east_opt(0).unwrap(),
                )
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
                expression::<Entity>(
                    &condition,
                    None,
                    DatabaseBackend::Postgres,
                    chrono::FixedOffset::east_opt(0).unwrap(),
                )
                .unwrap(),
            )
            .to_string(PostgresQueryBuilder);
        assert!(sql.contains(r#"timezone('UTC', "numbers"."happened_tz") AS "left_timestamp""#));
        assert!(sql.contains(r#""numbers"."happened_at" AS "right_timestamp""#));
        assert!(sql.contains("INTERVAL '1 month'"));
        assert!(sql.len() < 20_000);
    }

    #[test]
    fn mysql_date_time_operations_render_native_functions() {
        let render = |function, arguments| {
            let condition = Condition::Function {
                function,
                arguments,
            };
            Query::select()
                .expr(
                    expression::<Entity>(
                        &condition,
                        None,
                        DatabaseBackend::MySql,
                        chrono::FixedOffset::east_opt(0).unwrap(),
                    )
                    .unwrap(),
                )
                .to_string(MysqlQueryBuilder)
        };
        assert_eq!(
            render(
                Function::DatePart(DateUnit::Year),
                vec![Condition::Field("due_date".into())]
            ),
            "SELECT CAST(year(`numbers`.`due_date`) AS SIGNED)"
        );
        assert_eq!(
            render(
                Function::DateAdd(DateUnit::Month),
                vec![
                    Condition::Field("happened_at".into()),
                    Condition::Value(1_i64.into()),
                ],
            ),
            "SELECT DATE_ADD(`numbers`.`happened_at`, INTERVAL 1 MONTH)"
        );
        assert_eq!(
            render(
                Function::DateFormat,
                vec![
                    Condition::Field("happened_at".into()),
                    Condition::Value("%H:%M".into()),
                ],
            ),
            "SELECT DATE_FORMAT(`numbers`.`happened_at`, '%H:%i')"
        );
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
                .expr(
                    expression::<Entity>(
                        &condition,
                        None,
                        dialect,
                        chrono::FixedOffset::east_opt(0).unwrap(),
                    )
                    .unwrap(),
                )
                .to_owned()
        };
        assert_eq!(
            render(DatabaseBackend::Postgres).to_string(PostgresQueryBuilder),
            r#"SELECT ROUND(CAST("numbers"."amount" AS numeric), CAST(2 AS integer))"#
        );
        assert_eq!(
            render(DatabaseBackend::MySql).to_string(MysqlQueryBuilder),
            "SELECT CAST(ROUND(CAST(`numbers`.`amount` AS DECIMAL(65,30)), 2) AS DOUBLE)"
        );
        assert_eq!(
            render(DatabaseBackend::Sqlite).to_string(SqliteQueryBuilder),
            r#"SELECT ROUND("numbers"."amount", 2)"#
        );
    }
}
