//! SQLx adapter for SQLite, PostgreSQL and MySQL pools.
//!
//! The application supplies its existing SQLx pool and describes each table
//! with a [`SqlxTable`], so no ORM is required. Requests are translated with
//! `sea-query` from those definitions, bound as parameters, and run on a
//! dedicated worker while the synchronous caller waits. Only the scalar types
//! and functions implemented in the shared translator are supported; other
//! requests return errors rather than being filtered in memory.

#[cfg(not(any(feature = "db-sqlite", feature = "db-postgres", feature = "db-mysql")))]
compile_error!("`db-sqlx` requires a database feature: `db-sqlite`, `db-postgres` or `db-mysql`");

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{mpsc, Arc, Mutex};

#[cfg(feature = "db-sqlite")]
use chrono::{DateTime, FixedOffset};
#[cfg(feature = "db-postgres")]
use chrono::{DateTime as PgDateTime, Utc};
use chrono::{NaiveDate, NaiveDateTime};
use chrono_tz::Tz;
use rhai::{EvalAltResult, Map};
use sea_query::Value;
use sea_query_sqlx::SqlxValues;
use sqlx::Row;
#[cfg(feature = "db-mysql")]
use sqlx::{MySql, MySqlPool};
#[cfg(feature = "db-postgres")]
use sqlx::{PgPool, Postgres};
#[cfg(feature = "db-sqlite")]
use sqlx::{Sqlite, SqlitePool};

pub use super::plan::ColumnType;
/// A table definition for the SQLx adapter.
pub use super::plan::SqlTable as SqlxTable;

use super::plan::{self, Outcome, Plan};
use super::sql::{self, Dialect};
use super::{Backend, FieldInfo, Model, Mutation, MutationResult, Read, ReadResult};

/// An existing SQLx pool for a supported database.
#[derive(Clone)]
pub enum SqlxPool {
    /// A SQLite pool.
    #[cfg(feature = "db-sqlite")]
    Sqlite(SqlitePool),
    /// A PostgreSQL pool.
    #[cfg(feature = "db-postgres")]
    Postgres(PgPool),
    /// A MySQL pool.
    #[cfg(feature = "db-mysql")]
    MySql(MySqlPool),
}

#[cfg(feature = "db-mysql")]
impl From<MySqlPool> for SqlxPool {
    fn from(pool: MySqlPool) -> Self {
        Self::MySql(pool)
    }
}

#[cfg(feature = "db-sqlite")]
impl From<SqlitePool> for SqlxPool {
    fn from(pool: SqlitePool) -> Self {
        Self::Sqlite(pool)
    }
}

#[cfg(feature = "db-postgres")]
impl From<PgPool> for SqlxPool {
    fn from(pool: PgPool) -> Self {
        Self::Postgres(pool)
    }
}

impl SqlxPool {
    fn dialect(&self) -> Dialect {
        match self {
            #[cfg(feature = "db-sqlite")]
            Self::Sqlite(_) => Dialect::Sqlite,
            #[cfg(feature = "db-postgres")]
            Self::Postgres(_) => Dialect::Postgres,
            #[cfg(feature = "db-mysql")]
            Self::MySql(_) => Dialect::MySql,
        }
    }

    fn is_closed(&self) -> bool {
        match self {
            #[cfg(feature = "db-sqlite")]
            Self::Sqlite(pool) => pool.is_closed(),
            #[cfg(feature = "db-postgres")]
            Self::Postgres(pool) => pool.is_closed(),
            #[cfg(feature = "db-mysql")]
            Self::MySql(pool) => pool.is_closed(),
        }
    }
}

enum Tx {
    #[cfg(feature = "db-sqlite")]
    Sqlite(sqlx::Transaction<'static, Sqlite>),
    #[cfg(feature = "db-postgres")]
    Postgres(sqlx::Transaction<'static, Postgres>),
    #[cfg(feature = "db-mysql")]
    MySql(sqlx::Transaction<'static, MySql>),
}

type SharedTx = Arc<tokio::sync::Mutex<Tx>>;

enum JobOutput {
    Read(ReadResult),
    Mutation(MutationResult),
    Transaction(Tx),
    Unit,
}

#[derive(Clone)]
struct Conn {
    pool: SqlxPool,
    transaction: Option<SharedTx>,
}

// Erase the request-specific future so every request shares one worker.
type Query = Pin<Box<dyn Future<Output = Result<JobOutput, String>> + Send>>;
// Each request carries its own synchronous response channel.
type Job = (Query, mpsc::SyncSender<Result<JobOutput, String>>);

struct Prepared {
    sql: String,
    values: SqlxValues,
}

fn db_error(error: sqlx::Error) -> String {
    error.to_string()
}

fn decode<T>(value: Result<Option<T>, sqlx::Error>, name: &str) -> Result<Option<T>, String>
where
    T: Send,
{
    value.map_err(|error| format!("cannot read field `{name}`: {error}"))
}

#[cfg(feature = "db-sqlite")]
fn sqlite_value(
    row: &sqlx::sqlite::SqliteRow,
    name: &str,
    ty: &ColumnType,
) -> Result<Value, String> {
    Ok(match ty {
        ColumnType::Boolean => Value::Bool(decode(row.try_get(name), name)?),
        ColumnType::TinyInteger
        | ColumnType::SmallInteger
        | ColumnType::Integer
        | ColumnType::BigInteger
        | ColumnType::TinyUnsigned
        | ColumnType::SmallUnsigned
        | ColumnType::Unsigned
        | ColumnType::BigUnsigned => {
            Value::BigInt(decode(row.try_get::<Option<i64>, _>(name), name)?)
        }
        ColumnType::Float | ColumnType::Double => Value::Double(decode(row.try_get(name), name)?),
        ColumnType::Char(_) | ColumnType::String(_) | ColumnType::Text => {
            Value::String(decode(row.try_get(name), name)?)
        }
        ColumnType::Date => {
            Value::ChronoDate(decode(row.try_get::<Option<NaiveDate>, _>(name), name)?)
        }
        ColumnType::DateTime | ColumnType::Timestamp => {
            Value::ChronoDateTime(decode(row.try_get::<Option<NaiveDateTime>, _>(name), name)?)
        }
        ColumnType::TimestampWithTimeZone => Value::ChronoDateTimeWithTimeZone(decode(
            row.try_get::<Option<DateTime<FixedOffset>>, _>(name),
            name,
        )?),
        #[cfg(any(feature = "db-decimal", feature = "db-big-decimal"))]
        ColumnType::Decimal(_) => {
            let number = decode(row.try_get::<Option<f64>, _>(name), name)?;
            let number = number
                .map(|number| {
                    rust_decimal::Decimal::try_from(number)
                        .map_err(|error| format!("cannot read field `{name}`: {error}"))
                })
                .transpose()?;
            #[cfg(feature = "db-decimal")]
            let result = Value::Decimal(number);
            #[cfg(all(feature = "db-big-decimal", not(feature = "db-decimal")))]
            let result = Value::BigDecimal(number.map(|n| Box::new(sql::big_decimal(n))));
            result
        }
        #[cfg(feature = "db-uuid")]
        ColumnType::Uuid => Value::Uuid(decode(row.try_get::<Option<uuid::Uuid>, _>(name), name)?),
        ColumnType::Json | ColumnType::JsonBinary => Value::Json(
            decode(row.try_get::<Option<serde_json::Value>, _>(name), name)?.map(Box::new),
        ),
        _ => return Err(format!("unsupported SQLx result type for field `{name}`")),
    })
}

#[cfg(feature = "db-postgres")]
fn postgres_value(
    row: &sqlx::postgres::PgRow,
    name: &str,
    ty: &ColumnType,
) -> Result<Value, String> {
    Ok(match ty {
        ColumnType::Boolean => Value::Bool(decode(row.try_get(name), name)?),
        ColumnType::TinyInteger => Value::TinyInt(decode(row.try_get(name), name)?),
        ColumnType::SmallInteger => Value::SmallInt(decode(row.try_get(name), name)?),
        ColumnType::Integer => Value::Int(decode(row.try_get(name), name)?),
        ColumnType::BigInteger => Value::BigInt(decode(row.try_get(name), name)?),
        ColumnType::Float => Value::Float(decode(row.try_get(name), name)?),
        ColumnType::Double => Value::Double(decode(row.try_get(name), name)?),
        ColumnType::Char(_) | ColumnType::String(_) | ColumnType::Text => {
            Value::String(decode(row.try_get(name), name)?)
        }
        ColumnType::Date => {
            Value::ChronoDate(decode(row.try_get::<Option<NaiveDate>, _>(name), name)?)
        }
        ColumnType::DateTime | ColumnType::Timestamp => {
            Value::ChronoDateTime(decode(row.try_get::<Option<NaiveDateTime>, _>(name), name)?)
        }
        ColumnType::TimestampWithTimeZone => Value::ChronoDateTimeWithTimeZone(
            decode(row.try_get::<Option<PgDateTime<Utc>>, _>(name), name)?
                .map(|datetime| datetime.fixed_offset()),
        ),
        #[cfg(feature = "db-decimal")]
        ColumnType::Decimal(_) => Value::Decimal(decode(
            row.try_get::<Option<rust_decimal::Decimal>, _>(name),
            name,
        )?),
        #[cfg(all(feature = "db-big-decimal", not(feature = "db-decimal")))]
        ColumnType::Decimal(_) => Value::BigDecimal(
            decode(row.try_get::<Option<bigdecimal::BigDecimal>, _>(name), name)?.map(Box::new),
        ),
        #[cfg(feature = "db-uuid")]
        ColumnType::Uuid => Value::Uuid(decode(row.try_get::<Option<uuid::Uuid>, _>(name), name)?),
        ColumnType::Json | ColumnType::JsonBinary => Value::Json(
            decode(row.try_get::<Option<serde_json::Value>, _>(name), name)?.map(Box::new),
        ),
        ColumnType::Array(element) => postgres_array(row, name, element)?,
        _ => return Err(format!("unsupported SQLx result type for field `{name}`")),
    })
}

#[cfg(feature = "db-postgres")]
fn postgres_array(
    row: &sqlx::postgres::PgRow,
    name: &str,
    element: &ColumnType,
) -> Result<Value, String> {
    macro_rules! array {
        ($ty:ty, $kind:ident, $variant:ident) => {
            Value::Array(
                sea_query::ArrayType::$kind,
                decode(row.try_get::<Option<Vec<$ty>>, _>(name), name)?.map(|items| {
                    Box::new(
                        items
                            .into_iter()
                            .map(|item| Value::$variant(Some(item)))
                            .collect(),
                    )
                }),
            )
        };
    }
    Ok(match element {
        ColumnType::Boolean => array!(bool, Bool, Bool),
        ColumnType::SmallInteger => array!(i16, SmallInt, SmallInt),
        ColumnType::Integer => array!(i32, Int, Int),
        ColumnType::BigInteger => array!(i64, BigInt, BigInt),
        ColumnType::Float => array!(f32, Float, Float),
        ColumnType::Double => array!(f64, Double, Double),
        ColumnType::Char(_) | ColumnType::String(_) | ColumnType::Text => {
            array!(String, String, String)
        }
        _ => return Err(format!("unsupported SQLx result type for field `{name}`")),
    })
}

#[cfg(feature = "db-mysql")]
fn mysql_value(row: &sqlx::mysql::MySqlRow, name: &str, ty: &ColumnType) -> Result<Value, String> {
    Ok(match ty {
        ColumnType::Boolean => Value::Bool(decode(row.try_get(name), name)?),
        ColumnType::TinyInteger => Value::TinyInt(decode(row.try_get(name), name)?),
        ColumnType::SmallInteger => Value::SmallInt(decode(row.try_get(name), name)?),
        ColumnType::Integer => Value::Int(decode(row.try_get(name), name)?),
        ColumnType::BigInteger => Value::BigInt(decode(row.try_get(name), name)?),
        ColumnType::TinyUnsigned => Value::TinyUnsigned(decode(row.try_get(name), name)?),
        ColumnType::SmallUnsigned => Value::SmallUnsigned(decode(row.try_get(name), name)?),
        ColumnType::Unsigned => Value::Unsigned(decode(row.try_get(name), name)?),
        ColumnType::BigUnsigned => Value::BigUnsigned(decode(row.try_get(name), name)?),
        ColumnType::Float => Value::Float(decode(row.try_get(name), name)?),
        ColumnType::Double => Value::Double(decode(row.try_get(name), name)?),
        ColumnType::Char(_) | ColumnType::String(_) | ColumnType::Text => {
            Value::String(decode(row.try_get(name), name)?)
        }
        ColumnType::Date => {
            Value::ChronoDate(decode(row.try_get::<Option<NaiveDate>, _>(name), name)?)
        }
        ColumnType::DateTime | ColumnType::Timestamp => {
            Value::ChronoDateTime(decode(row.try_get::<Option<NaiveDateTime>, _>(name), name)?)
        }
        #[cfg(feature = "db-decimal")]
        ColumnType::Decimal(_) => Value::Decimal(decode(
            row.try_get::<Option<rust_decimal::Decimal>, _>(name),
            name,
        )?),
        #[cfg(all(feature = "db-big-decimal", not(feature = "db-decimal")))]
        ColumnType::Decimal(_) => Value::BigDecimal(
            decode(row.try_get::<Option<bigdecimal::BigDecimal>, _>(name), name)?.map(Box::new),
        ),
        #[cfg(feature = "db-uuid")]
        ColumnType::Uuid => Value::Uuid(decode(row.try_get::<Option<uuid::Uuid>, _>(name), name)?),
        ColumnType::Json | ColumnType::JsonBinary => Value::Json(
            decode(row.try_get::<Option<serde_json::Value>, _>(name), name)?.map(Box::new),
        ),
        _ => return Err(format!("unsupported SQLx result type for field `{name}`")),
    })
}

// Return detached Rhai maps; changing them cannot update the database.
fn record<R>(
    row: &R,
    table: &SqlxTable,
    value: fn(&R, &str, &ColumnType) -> Result<Value, String>,
) -> Result<Map, String> {
    let mut result = Map::new();
    for column in &table.columns {
        let native = value(row, &column.name, &column.column_type)?;
        result.insert(
            column.name.as_str().into(),
            sql::value_to_dynamic(native, &column.name)?,
        );
    }
    Ok(result)
}

// Generate the executor-specific request functions for one database. The
// SQLx executor types differ per database, so these cannot be shared.
macro_rules! database_operations {
    (
        $fetch:ident, $count:ident, $execute:ident, $pool:ty, $variant:ident, $value:ident,
        $generated:expr
    ) => {
        async fn $fetch(
            pool: &$pool,
            transaction: Option<&SharedTx>,
            prepared: Prepared,
            table: &SqlxTable,
        ) -> Result<Vec<Map>, String> {
            let Prepared { sql, values } = prepared;
            let query = sqlx::query_with(sqlx::AssertSqlSafe(sql), values);
            let rows = match transaction {
                None => query.fetch_all(pool).await,
                Some(transaction) => {
                    let mut guard = transaction.lock().await;
                    match &mut *guard {
                        Tx::$variant(transaction) => query.fetch_all(&mut **transaction).await,
                        #[allow(unreachable_patterns)]
                        _ => return Err("transaction belongs to another database".into()),
                    }
                }
            }
            .map_err(db_error)?;
            rows.iter().map(|row| record(row, table, $value)).collect()
        }

        async fn $count(
            pool: &$pool,
            transaction: Option<&SharedTx>,
            prepared: Prepared,
        ) -> Result<u64, String> {
            let Prepared { sql, values } = prepared;
            let query = sqlx::query_with(sqlx::AssertSqlSafe(sql), values);
            let row = match transaction {
                None => query.fetch_one(pool).await,
                Some(transaction) => {
                    let mut guard = transaction.lock().await;
                    match &mut *guard {
                        Tx::$variant(transaction) => query.fetch_one(&mut **transaction).await,
                        #[allow(unreachable_patterns)]
                        _ => return Err("transaction belongs to another database".into()),
                    }
                }
            }
            .map_err(db_error)?;
            let count: i64 = row.try_get(0).map_err(db_error)?;
            u64::try_from(count).map_err(|_| "database returned a negative count".to_owned())
        }

        async fn $execute(
            pool: &$pool,
            transaction: Option<&SharedTx>,
            prepared: Prepared,
        ) -> Result<Execution, String> {
            let Prepared { sql, values } = prepared;
            let query = sqlx::query_with(sqlx::AssertSqlSafe(sql), values);
            let result = match transaction {
                None => query.execute(pool).await,
                Some(transaction) => {
                    let mut guard = transaction.lock().await;
                    match &mut *guard {
                        Tx::$variant(transaction) => query.execute(&mut **transaction).await,
                        #[allow(unreachable_patterns)]
                        _ => return Err("transaction belongs to another database".into()),
                    }
                }
            }
            .map_err(db_error)?;
            Ok(Execution {
                affected: result.rows_affected(),
                generated: $generated(&result),
            })
        }
    };
}

/// The outcome of a write.
struct Execution {
    affected: u64,
    /// The last generated id, where the database reports one.
    generated: u64,
}

#[cfg(feature = "db-sqlite")]
database_operations!(
    sqlite_fetch,
    sqlite_count,
    sqlite_execute,
    SqlitePool,
    Sqlite,
    sqlite_value,
    |_: &sqlx::sqlite::SqliteQueryResult| 0
);
#[cfg(feature = "db-postgres")]
database_operations!(
    postgres_fetch,
    postgres_count,
    postgres_execute,
    PgPool,
    Postgres,
    postgres_value,
    |_: &sqlx::postgres::PgQueryResult| 0
);
#[cfg(feature = "db-mysql")]
database_operations!(
    mysql_fetch,
    mysql_count,
    mysql_execute,
    MySqlPool,
    MySql,
    mysql_value,
    |result: &sqlx::mysql::MySqlQueryResult| result.last_insert_id()
);

impl Conn {
    async fn fetch(&self, prepared: Prepared, table: &SqlxTable) -> Result<Vec<Map>, String> {
        let transaction = self.transaction.as_ref();
        match &self.pool {
            #[cfg(feature = "db-sqlite")]
            SqlxPool::Sqlite(pool) => sqlite_fetch(pool, transaction, prepared, table).await,
            #[cfg(feature = "db-postgres")]
            SqlxPool::Postgres(pool) => postgres_fetch(pool, transaction, prepared, table).await,
            #[cfg(feature = "db-mysql")]
            SqlxPool::MySql(pool) => mysql_fetch(pool, transaction, prepared, table).await,
        }
    }

    async fn count(&self, prepared: Prepared) -> Result<u64, String> {
        let transaction = self.transaction.as_ref();
        match &self.pool {
            #[cfg(feature = "db-sqlite")]
            SqlxPool::Sqlite(pool) => sqlite_count(pool, transaction, prepared).await,
            #[cfg(feature = "db-postgres")]
            SqlxPool::Postgres(pool) => postgres_count(pool, transaction, prepared).await,
            #[cfg(feature = "db-mysql")]
            SqlxPool::MySql(pool) => mysql_count(pool, transaction, prepared).await,
        }
    }

    async fn execute(&self, prepared: Prepared) -> Result<Execution, String> {
        let transaction = self.transaction.as_ref();
        match &self.pool {
            #[cfg(feature = "db-sqlite")]
            SqlxPool::Sqlite(pool) => sqlite_execute(pool, transaction, prepared).await,
            #[cfg(feature = "db-postgres")]
            SqlxPool::Postgres(pool) => postgres_execute(pool, transaction, prepared).await,
            #[cfg(feature = "db-mysql")]
            SqlxPool::MySql(pool) => mysql_execute(pool, transaction, prepared).await,
        }
    }
}
fn plan_query(table: &Arc<SqlxTable>, conn: Conn, plan: Plan) -> Result<Query, String> {
    let (sql, values) = plan.statement.build(conn.pool.dialect())?;
    let prepared = Prepared {
        sql,
        values: SqlxValues(values),
    };
    let table = Arc::clone(table);
    let outcome = plan.outcome;
    Ok(Box::pin(async move {
        match outcome {
            Outcome::Count => {
                let count = conn.count(prepared).await?;
                Ok(JobOutput::Read(ReadResult::Count(count)))
            }
            Outcome::Record => {
                let record = conn
                    .fetch(prepared, &table)
                    .await?
                    .pop()
                    .ok_or_else(|| "record not found".to_owned())?;
                Ok(JobOutput::Read(ReadResult::Record(record)))
            }
            Outcome::Records => {
                let records = conn.fetch(prepared, &table).await?;
                Ok(JobOutput::Read(ReadResult::Records(records)))
            }
            Outcome::Inserted => {
                let record = conn
                    .fetch(prepared, &table)
                    .await?
                    .pop()
                    .ok_or_else(|| "inserted record could not be read".to_owned())?;
                Ok(JobOutput::Mutation(MutationResult::Record(record)))
            }
            Outcome::InsertedReadback(readback) => {
                let dialect = conn.pool.dialect();
                let generated = conn.execute(prepared).await?.generated;
                let (sql, values) = readback.select(&table, generated)?.build(dialect)?;
                let prepared = Prepared {
                    sql,
                    values: SqlxValues(values),
                };
                let record = conn
                    .fetch(prepared, &table)
                    .await?
                    .pop()
                    .ok_or_else(|| "inserted record could not be read".to_owned())?;
                Ok(JobOutput::Mutation(MutationResult::Record(record)))
            }
            Outcome::Affected => {
                let count = conn.execute(prepared).await?.affected;
                Ok(JobOutput::Mutation(MutationResult::Count(count)))
            }
        }
    }))
}

fn read_query(
    table: &Arc<SqlxTable>,
    conn: Conn,
    read: Read,
    max_rows: usize,
    timezone: Tz,
) -> Result<Query, String> {
    if conn.pool.is_closed() {
        return Err("database connection is closed".into());
    }
    let plan = plan::read_plan(table, read, max_rows, conn.pool.dialect(), timezone, "SQLx")?;
    plan_query(table, conn, plan)
}

fn mutation_query(
    table: &Arc<SqlxTable>,
    conn: Conn,
    mutation: Mutation,
    timezone: Tz,
) -> Result<Query, String> {
    if conn.pool.is_closed() {
        return Err("database connection is closed".into());
    }
    let plan = plan::mutation_plan(table, mutation, conn.pool.dialect(), timezone, "SQLx")?;
    plan_query(table, conn, plan)
}

/// A SQLx backend using one application-provided connection pool.
///
/// The application must keep the runtime driving the pool alive while a
/// synchronous console call waits. Run an async-hosted console on a separate
/// blocking thread, not directly on the runtime thread. In particular,
/// blocking a current-thread runtime that the pool needs can deadlock.
pub struct SqlxBackend {
    pool: SqlxPool,
    tables: HashMap<String, Arc<SqlxTable>>,
    worker: tokio::sync::mpsc::UnboundedSender<Job>,
    transaction: Mutex<Option<(SharedTx, bool)>>,
    timezone: Tz,
}

impl SqlxBackend {
    /// Start a dedicated worker for queries against an existing SQLx pool.
    ///
    /// This does not create or own a separate application pool. Worker startup
    /// errors are returned before the backend can be registered.
    pub fn new(pool: impl Into<SqlxPool>) -> Result<Self, String> {
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel::<Job>();
        let (ready_sender, ready_receiver) = mpsc::sync_channel(1);
        std::thread::Builder::new()
            .name("rhai-db-interop-sqlx".into())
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
            pool: pool.into(),
            tables: HashMap::new(),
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
            pool: self.pool.clone(),
            tables: self.tables.clone(),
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

    /// Register a table under its script-facing model name.
    ///
    /// Duplicate names, unknown or duplicate fields, and tables with no key or
    /// more than 16 key components are rejected.
    pub fn register(&mut self, name: impl Into<String>, table: SqlxTable) -> Result<(), String> {
        let name = name.into();
        if self.tables.contains_key(&name) {
            return Err(format!("database model `{name}` is already registered"));
        }
        table.validate()?;
        self.tables.insert(name, Arc::new(table));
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

    fn connection(&self) -> Result<Conn, String> {
        let transaction = self.transaction.lock().map_err(|error| error.to_string())?;
        Ok(Conn {
            pool: self.pool.clone(),
            transaction: transaction.as_ref().map(|(tx, _)| Arc::clone(tx)),
        })
    }

    fn table(&self, name: &str) -> Result<&Arc<SqlxTable>, String> {
        self.tables
            .get(name)
            .ok_or_else(|| format!("unknown database model `{name}`"))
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
        let pool = self.pool.clone();
        let result = self.run_job(Box::pin(async move {
            let transaction = match pool {
                #[cfg(feature = "db-sqlite")]
                SqlxPool::Sqlite(pool) => pool.begin().await.map(Tx::Sqlite),
                #[cfg(feature = "db-postgres")]
                SqlxPool::Postgres(pool) => pool.begin().await.map(Tx::Postgres),
                #[cfg(feature = "db-mysql")]
                SqlxPool::MySql(pool) => pool.begin().await.map(Tx::MySql),
            };
            transaction
                .map(JobOutput::Transaction)
                .map_err(|error| error.to_string())
        }))?;
        match result {
            JobOutput::Transaction(transaction) => {
                *current = Some((Arc::new(tokio::sync::Mutex::new(transaction)), block));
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
            Ok(transaction) => transaction.into_inner(),
            Err(transaction) => {
                *current = Some((transaction, block));
                return Err("database transaction is still in use".into());
            }
        };
        let result = self.run_job(Box::pin(async move {
            let finished = match (transaction, commit) {
                #[cfg(feature = "db-sqlite")]
                (Tx::Sqlite(tx), true) => tx.commit().await,
                #[cfg(feature = "db-sqlite")]
                (Tx::Sqlite(tx), false) => tx.rollback().await,
                #[cfg(feature = "db-postgres")]
                (Tx::Postgres(tx), true) => tx.commit().await,
                #[cfg(feature = "db-postgres")]
                (Tx::Postgres(tx), false) => tx.rollback().await,
                #[cfg(feature = "db-mysql")]
                (Tx::MySql(tx), true) => tx.commit().await,
                #[cfg(feature = "db-mysql")]
                (Tx::MySql(tx), false) => tx.rollback().await,
            };
            finished.map(|()| JobOutput::Unit).map_err(|error| {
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
}

impl Drop for SqlxBackend {
    fn drop(&mut self) {
        if let Ok(Some((_, block))) = self.transaction.get_mut() {
            let block = *block;
            if let Err(error) = self.finish_transaction(false, block) {
                eprintln!("database session rollback failed: {error}");
            }
        }
    }
}

impl Backend for SqlxBackend {
    fn model_names(&self) -> Result<Vec<String>, Box<EvalAltResult>> {
        let mut names: Vec<_> = self.tables.keys().cloned().collect();
        names.sort_unstable();
        Ok(names)
    }

    fn model(&self, name: &str) -> Result<Model, Box<EvalAltResult>> {
        Ok(self.table(name)?.metadata())
    }

    fn describe(&self, name: &str) -> Result<Vec<FieldInfo>, Box<EvalAltResult>> {
        Ok(self.table(name)?.describe())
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
        let table = self.table(model)?;
        let query = read_query(table, self.connection()?, read, max_rows, self.timezone)?;
        // Only the worker polls the future. The calling thread blocks on the
        // response, and receives worker shutdown or query errors explicitly.
        match self.run_job(query)? {
            JobOutput::Read(result) => Ok(result),
            _ => Err("database returned a mutation result for a read".into()),
        }
    }

    fn mutate(
        &self,
        model: &str,
        mutation: Mutation,
    ) -> Result<MutationResult, Box<EvalAltResult>> {
        let table = self.table(model)?;
        let query = mutation_query(table, self.connection()?, mutation, self.timezone)?;
        match self.run_job(query)? {
            JobOutput::Mutation(result) => Ok(result),
            _ => Err("database returned an unexpected result for a mutation".into()),
        }
    }
}
