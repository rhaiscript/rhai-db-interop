//! Diesel adapter for SQLite and PostgreSQL connection pools.
//!
//! The application supplies its existing `r2d2` pool and describes each table
//! with a [`DieselTable`], so Diesel's schema macros are not required. Requests
//! are translated with `sea-query` from those definitions, bound as Diesel
//! parameters and run synchronously on a pooled connection. Only the scalar
//! types and functions implemented in the shared translator are supported;
//! other requests return errors rather than being filtered in memory. MySQL is
//! not supported by this adapter.

#[cfg(not(any(feature = "db-sqlite", feature = "db-postgres")))]
compile_error!("`db-diesel` requires the `db-sqlite` and/or `db-postgres` feature");

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

#[cfg(feature = "db-sqlite")]
use chrono::FixedOffset;
#[cfg(feature = "db-postgres")]
use chrono::Utc;
use chrono::{DateTime, NaiveDate, NaiveDateTime};
use chrono_tz::Tz;
use diesel::connection::{LoadConnection, TransactionManager};
#[cfg(feature = "db-postgres")]
use diesel::pg::{Pg, PgConnection};
use diesel::query_builder::{AstPass, Query, QueryFragment, QueryId};
use diesel::r2d2::{ConnectionManager, Pool, PooledConnection};
use diesel::row::Row;
use diesel::sql_types::{
    BigInt, Bool, Date, Double, Float, Integer, Nullable, SmallInt, Text, Timestamp, Untyped,
};
#[cfg(feature = "db-sqlite")]
use diesel::sqlite::{Sqlite, SqliteConnection};
use diesel::{Connection, QueryResult, RunQueryDsl};
use rhai::{EvalAltResult, Map};
use sea_query::Value;

pub use super::plan::ColumnType;
/// A table definition for the Diesel adapter.
pub use super::plan::SqlTable as DieselTable;

use super::plan::{self, Outcome};
use super::sql::{self, Dialect};
use super::{Backend, FieldInfo, Model, Mutation, MutationResult, Read, ReadResult};

/// An existing `r2d2` pool for a supported database.
#[derive(Clone)]
pub enum DieselPool {
    #[cfg(feature = "db-sqlite")]
    Sqlite(Pool<ConnectionManager<SqliteConnection>>),
    #[cfg(feature = "db-postgres")]
    Postgres(Pool<ConnectionManager<PgConnection>>),
}

#[cfg(feature = "db-sqlite")]
impl From<Pool<ConnectionManager<SqliteConnection>>> for DieselPool {
    fn from(pool: Pool<ConnectionManager<SqliteConnection>>) -> Self {
        Self::Sqlite(pool)
    }
}

#[cfg(feature = "db-postgres")]
impl From<Pool<ConnectionManager<PgConnection>>> for DieselPool {
    fn from(pool: Pool<ConnectionManager<PgConnection>>) -> Self {
        Self::Postgres(pool)
    }
}

/// A connection checked out of a [`DieselPool`].
enum Conn {
    #[cfg(feature = "db-sqlite")]
    Sqlite(PooledConnection<ConnectionManager<SqliteConnection>>),
    #[cfg(feature = "db-postgres")]
    Postgres(PooledConnection<ConnectionManager<PgConnection>>),
}

impl DieselPool {
    fn dialect(&self) -> Dialect {
        match self {
            #[cfg(feature = "db-sqlite")]
            Self::Sqlite(_) => Dialect::Sqlite,
            #[cfg(feature = "db-postgres")]
            Self::Postgres(_) => Dialect::Postgres,
        }
    }

    fn get(&self) -> Result<Conn, String> {
        match self {
            #[cfg(feature = "db-sqlite")]
            Self::Sqlite(pool) => pool.get().map(Conn::Sqlite),
            #[cfg(feature = "db-postgres")]
            Self::Postgres(pool) => pool.get().map(Conn::Postgres),
        }
        .map_err(|error| format!("database connection is closed or unavailable: {error}"))
    }
}

/// A bound parameter, already converted to the types Diesel binds.
#[derive(Debug)]
enum Bind {
    Bool(Option<bool>),
    SmallInt(Option<i16>),
    Int(Option<i32>),
    BigInt(Option<i64>),
    Float(Option<f32>),
    Double(Option<f64>),
    Text(Option<String>),
    Date(Option<NaiveDate>),
    Timestamp(Option<NaiveDateTime>),
    #[cfg(feature = "db-postgres")]
    Timestamptz(Option<DateTime<Utc>>),
}

impl Bind {
    fn from_value(value: Value, dialect: Dialect) -> Result<Self, String> {
        let unsigned =
            |value: u64| i64::try_from(value).map_err(|_| "integer out of range".to_owned());
        Ok(match value {
            Value::Bool(v) => Self::Bool(v),
            Value::TinyInt(v) => Self::SmallInt(v.map(i16::from)),
            Value::SmallInt(v) => Self::SmallInt(v),
            Value::Int(v) => Self::Int(v),
            Value::BigInt(v) => Self::BigInt(v),
            Value::TinyUnsigned(v) if dialect == Dialect::Sqlite => {
                Self::SmallInt(v.map(i16::from))
            }
            Value::SmallUnsigned(v) if dialect == Dialect::Sqlite => Self::Int(v.map(i32::from)),
            Value::Unsigned(v) if dialect == Dialect::Sqlite => Self::BigInt(v.map(i64::from)),
            Value::BigUnsigned(v) if dialect == Dialect::Sqlite => {
                Self::BigInt(v.map(unsigned).transpose()?)
            }
            Value::Float(v) => Self::Float(v),
            Value::Double(v) => Self::Double(v),
            Value::String(v) => Self::Text(v),
            Value::Char(v) => Self::Text(v.map(String::from)),
            Value::ChronoDate(v) => Self::Date(v),
            Value::ChronoDateTime(v) => Self::Timestamp(v),
            Value::ChronoDateTimeWithTimeZone(v) => match dialect {
                // SQLite stores offset timestamps as RFC 3339 text.
                Dialect::Sqlite => {
                    Self::Text(v.map(|v| v.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, false)))
                }
                #[cfg(feature = "db-postgres")]
                Dialect::Postgres => Self::Timestamptz(v.map(|v| v.with_timezone(&Utc))),
                _ => return Err("unsupported parameter type".into()),
            },
            _ => return Err("unsupported parameter type".into()),
        })
    }
}

/// A rendered statement whose parameters are bound by Diesel.
///
/// `parts[i]` is followed by the placeholder for `binds[i]`.
#[derive(Debug)]
struct DynQuery {
    parts: Vec<String>,
    binds: Vec<Bind>,
}

impl DynQuery {
    fn new(sql: &str, values: sea_query::Values, dialect: Dialect) -> Result<Self, String> {
        let binds = values
            .0
            .into_iter()
            .map(|value| Bind::from_value(value, dialect))
            .collect::<Result<Vec<_>, _>>()?;
        let mut parts = vec![String::new()];
        let mut quote: Option<char> = None;
        let mut chars = sql.chars().peekable();
        while let Some(c) = chars.next() {
            let current = parts.last_mut().expect("parts is never empty");
            match quote {
                Some(q) => {
                    current.push(c);
                    if c == q {
                        quote = None;
                    }
                }
                None if c == '\'' || c == '"' => {
                    quote = Some(c);
                    current.push(c);
                }
                None if (dialect == Dialect::Sqlite && c == '?')
                    || (dialect == Dialect::Postgres
                        && c == '$'
                        && chars.peek().is_some_and(char::is_ascii_digit)) =>
                {
                    while chars.peek().is_some_and(char::is_ascii_digit) {
                        chars.next();
                    }
                    parts.push(String::new());
                }
                None => current.push(c),
            }
        }
        if parts.len() != binds.len() + 1 {
            return Err("generated SQL does not match its parameters".into());
        }
        Ok(Self { parts, binds })
    }
}

impl QueryId for DynQuery {
    type QueryId = ();
    const HAS_STATIC_QUERY_ID: bool = false;
}

impl Query for DynQuery {
    type SqlType = Untyped;
}

impl<Conn> RunQueryDsl<Conn> for DynQuery {}

// Push the shared parameter types; `$extra` adds the database-specific arms.
macro_rules! push_bind {
    ($out:ident, $bind:expr, { $($extra:tt)* }) => {
        match $bind {
            Bind::Bool(v) => $out.push_bind_param::<Nullable<Bool>, _>(v),
            Bind::SmallInt(v) => $out.push_bind_param::<Nullable<SmallInt>, _>(v),
            Bind::Int(v) => $out.push_bind_param::<Nullable<Integer>, _>(v),
            Bind::BigInt(v) => $out.push_bind_param::<Nullable<BigInt>, _>(v),
            Bind::Float(v) => $out.push_bind_param::<Nullable<Float>, _>(v),
            Bind::Double(v) => $out.push_bind_param::<Nullable<Double>, _>(v),
            Bind::Text(v) => $out.push_bind_param::<Nullable<Text>, _>(v),
            Bind::Date(v) => $out.push_bind_param::<Nullable<Date>, _>(v),
            Bind::Timestamp(v) => $out.push_bind_param::<Nullable<Timestamp>, _>(v),
            $($extra)*
        }
    };
}

#[cfg(feature = "db-sqlite")]
impl QueryFragment<Sqlite> for DynQuery {
    fn walk_ast<'b>(&'b self, mut out: AstPass<'_, 'b, Sqlite>) -> QueryResult<()> {
        out.unsafe_to_cache_prepared();
        for (index, part) in self.parts.iter().enumerate() {
            out.push_sql(part);
            if let Some(bind) = self.binds.get(index) {
                push_bind!(out, bind, {
                    #[cfg(feature = "db-postgres")]
                    Bind::Timestamptz(_) => Err(diesel::result::Error::QueryBuilderError(
                        "offset timestamps are bound as text on SQLite".into(),
                    )),
                })?;
            }
        }
        Ok(())
    }
}

#[cfg(feature = "db-postgres")]
impl QueryFragment<Pg> for DynQuery {
    fn walk_ast<'b>(&'b self, mut out: AstPass<'_, 'b, Pg>) -> QueryResult<()> {
        out.unsafe_to_cache_prepared();
        for (index, part) in self.parts.iter().enumerate() {
            out.push_sql(part);
            if let Some(bind) = self.binds.get(index) {
                push_bind!(out, bind, {
                    Bind::Timestamptz(v) => {
                        out.push_bind_param::<Nullable<diesel::sql_types::Timestamptz>, _>(v)
                    }
                })?;
            }
        }
        Ok(())
    }
}

fn db_error(error: diesel::result::Error) -> String {
    error.to_string()
}

fn read<'a, DB, R, ST, T>(row: &R, name: &str) -> Result<T, String>
where
    DB: diesel::backend::Backend,
    R: Row<'a, DB>,
    T: diesel::deserialize::FromSql<ST, DB>,
{
    row.get_value::<ST, T, _>(name)
        .map_err(|error| format!("cannot read field `{name}`: {error}"))
}

#[cfg(feature = "db-sqlite")]
fn sqlite_value<'a, R: Row<'a, Sqlite>>(
    row: &R,
    name: &str,
    ty: &ColumnType,
) -> Result<Value, String> {
    Ok(match ty {
        ColumnType::Boolean => Value::Bool(read::<Sqlite, _, Nullable<Bool>, _>(row, name)?),
        ColumnType::TinyInteger
        | ColumnType::SmallInteger
        | ColumnType::Integer
        | ColumnType::BigInteger
        | ColumnType::TinyUnsigned
        | ColumnType::SmallUnsigned
        | ColumnType::Unsigned
        | ColumnType::BigUnsigned => {
            Value::BigInt(read::<Sqlite, _, Nullable<BigInt>, _>(row, name)?)
        }
        ColumnType::Float | ColumnType::Double => {
            Value::Double(read::<Sqlite, _, Nullable<Double>, _>(row, name)?)
        }
        ColumnType::Char(_) | ColumnType::String(_) | ColumnType::Text => {
            Value::String(read::<Sqlite, _, Nullable<Text>, _>(row, name)?)
        }
        ColumnType::Date => Value::ChronoDate(read::<Sqlite, _, Nullable<Date>, _>(row, name)?),
        ColumnType::DateTime | ColumnType::Timestamp => {
            Value::ChronoDateTime(read::<Sqlite, _, Nullable<Timestamp>, _>(row, name)?)
        }
        ColumnType::TimestampWithTimeZone => {
            let text: Option<String> = read::<Sqlite, _, Nullable<Text>, _>(row, name)?;
            Value::ChronoDateTimeWithTimeZone(
                text.map(|text| {
                    DateTime::<FixedOffset>::parse_from_rfc3339(&text)
                        .or_else(|_| DateTime::parse_from_str(&text, "%Y-%m-%d %H:%M:%S%.f%:z"))
                        .map_err(|error| format!("cannot read field `{name}`: {error}"))
                })
                .transpose()?,
            )
        }
        _ => return Err(format!("unsupported Diesel result type for field `{name}`")),
    })
}

#[cfg(feature = "db-postgres")]
fn postgres_value<'a, R: Row<'a, Pg>>(
    row: &R,
    name: &str,
    ty: &ColumnType,
) -> Result<Value, String> {
    Ok(match ty {
        ColumnType::Boolean => Value::Bool(read::<Pg, _, Nullable<Bool>, _>(row, name)?),
        ColumnType::TinyInteger | ColumnType::SmallInteger => {
            Value::SmallInt(read::<Pg, _, Nullable<SmallInt>, _>(row, name)?)
        }
        ColumnType::Integer => Value::Int(read::<Pg, _, Nullable<Integer>, _>(row, name)?),
        ColumnType::BigInteger => Value::BigInt(read::<Pg, _, Nullable<BigInt>, _>(row, name)?),
        ColumnType::Float => Value::Float(read::<Pg, _, Nullable<Float>, _>(row, name)?),
        ColumnType::Double => Value::Double(read::<Pg, _, Nullable<Double>, _>(row, name)?),
        ColumnType::Char(_) | ColumnType::String(_) | ColumnType::Text => {
            Value::String(read::<Pg, _, Nullable<Text>, _>(row, name)?)
        }
        ColumnType::Date => Value::ChronoDate(read::<Pg, _, Nullable<Date>, _>(row, name)?),
        ColumnType::DateTime | ColumnType::Timestamp => {
            Value::ChronoDateTime(read::<Pg, _, Nullable<Timestamp>, _>(row, name)?)
        }
        ColumnType::TimestampWithTimeZone => Value::ChronoDateTimeWithTimeZone(
            read::<Pg, _, Nullable<diesel::sql_types::Timestamptz>, Option<DateTime<Utc>>>(
                row, name,
            )?
            .map(|datetime| datetime.fixed_offset()),
        ),
        _ => return Err(format!("unsupported Diesel result type for field `{name}`")),
    })
}

enum Output {
    Count(u64),
    Records(Vec<Map>),
    Affected(u64),
}

// Run one planned statement on a connection of a specific database.
macro_rules! database_run {
    ($name:ident, $conn:ty, $value:ident) => {
        fn $name(
            conn: &mut $conn,
            query: DynQuery,
            table: &DieselTable,
            outcome: &Outcome,
        ) -> Result<Output, String> {
            match outcome {
                Outcome::Affected => RunQueryDsl::execute(query, conn)
                    .map(|count| Output::Affected(count as u64))
                    .map_err(db_error),
                Outcome::Count => {
                    let mut rows =
                        <$conn as LoadConnection>::load(conn, query).map_err(db_error)?;
                    let row = rows
                        .next()
                        .ok_or_else(|| "database returned no count".to_owned())?
                        .map_err(db_error)?;
                    let count: i64 = row
                        .get_value::<BigInt, i64, _>(0usize)
                        .map_err(|error| format!("cannot read count: {error}"))?;
                    u64::try_from(count)
                        .map(Output::Count)
                        .map_err(|_| "database returned a negative count".to_owned())
                }
                Outcome::Record | Outcome::Records | Outcome::Inserted => {
                    let mut records = Vec::new();
                    for row in <$conn as LoadConnection>::load(conn, query).map_err(db_error)? {
                        let row = row.map_err(db_error)?;
                        let mut record = Map::new();
                        for column in &table.columns {
                            let native = $value(&row, &column.name, &column.column_type)?;
                            record.insert(
                                column.name.as_str().into(),
                                sql::value_to_dynamic(native, &column.name)?,
                            );
                        }
                        records.push(record);
                    }
                    Ok(Output::Records(records))
                }
            }
        }
    };
}

#[cfg(feature = "db-sqlite")]
database_run!(sqlite_run, SqliteConnection, sqlite_value);
#[cfg(feature = "db-postgres")]
database_run!(postgres_run, PgConnection, postgres_value);

impl Conn {
    fn run(
        &mut self,
        query: DynQuery,
        table: &DieselTable,
        outcome: &Outcome,
    ) -> Result<Output, String> {
        match self {
            #[cfg(feature = "db-sqlite")]
            Self::Sqlite(conn) => sqlite_run(conn, query, table, outcome),
            #[cfg(feature = "db-postgres")]
            Self::Postgres(conn) => postgres_run(conn, query, table, outcome),
        }
    }

    fn begin(&mut self) -> Result<(), String> {
        match self {
            #[cfg(feature = "db-sqlite")]
            Self::Sqlite(conn) => {
                <SqliteConnection as Connection>::TransactionManager::begin_transaction(&mut **conn)
            }
            #[cfg(feature = "db-postgres")]
            Self::Postgres(conn) => {
                <PgConnection as Connection>::TransactionManager::begin_transaction(&mut **conn)
            }
        }
        .map_err(db_error)
    }

    fn finish(&mut self, commit: bool) -> Result<(), String> {
        macro_rules! finish {
            ($conn:expr, $ty:ty) => {{
                let conn: &mut $ty = &mut **$conn;
                if commit {
                    <$ty as Connection>::TransactionManager::commit_transaction(conn)
                } else {
                    <$ty as Connection>::TransactionManager::rollback_transaction(conn)
                }
            }};
        }
        match self {
            #[cfg(feature = "db-sqlite")]
            Self::Sqlite(conn) => finish!(conn, SqliteConnection),
            #[cfg(feature = "db-postgres")]
            Self::Postgres(conn) => finish!(conn, PgConnection),
        }
        .map_err(|error| {
            if commit {
                format!("transaction commit failed; outcome may be unknown: {error}")
            } else {
                format!("transaction rollback failed: {error}")
            }
        })
    }
}

/// A Diesel backend using one application-provided connection pool.
///
/// Requests run synchronously on the calling thread. A session with an open
/// transaction keeps one pooled connection checked out until it finishes.
pub struct DieselBackend {
    pool: DieselPool,
    tables: HashMap<String, Arc<DieselTable>>,
    transaction: Mutex<Option<(Conn, bool)>>,
    timezone: Tz,
}

impl DieselBackend {
    /// Create a backend over an existing Diesel pool.
    pub fn new(pool: impl Into<DieselPool>) -> Result<Self, String> {
        Ok(Self {
            pool: pool.into(),
            tables: HashMap::new(),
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
    pub fn register(&mut self, name: impl Into<String>, table: DieselTable) -> Result<(), String> {
        let name = name.into();
        if self.tables.contains_key(&name) {
            return Err(format!("database model `{name}` is already registered"));
        }
        table.validate()?;
        self.tables.insert(name, Arc::new(table));
        Ok(())
    }

    fn table(&self, name: &str) -> Result<&Arc<DieselTable>, String> {
        self.tables
            .get(name)
            .ok_or_else(|| format!("unknown database model `{name}`"))
    }

    fn run(&self, table: &DieselTable, plan: plan::Plan) -> Result<Output, String> {
        let dialect = self.pool.dialect();
        let (sql, values) = plan.statement.build(dialect)?;
        let query = DynQuery::new(&sql, values, dialect)?;
        let mut current = self.transaction.lock().map_err(|error| error.to_string())?;
        match current.as_mut() {
            Some((conn, _)) => conn.run(query, table, &plan.outcome),
            None => self.pool.get()?.run(query, table, &plan.outcome),
        }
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
        let mut conn = self.pool.get()?;
        conn.begin()?;
        *current = Some((conn, block));
        Ok(())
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
        let (mut conn, _) = current.take().ok_or("no database transaction is open")?;
        conn.finish(commit)?;
        Ok(true)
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

impl Drop for DieselBackend {
    fn drop(&mut self) {
        if let Ok(Some((conn, _))) = self.transaction.get_mut() {
            if let Err(error) = conn.finish(false) {
                eprintln!("database session rollback failed: {error}");
            }
        }
    }
}

impl Backend for DieselBackend {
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
        let plan = plan::read_plan(
            table,
            read,
            max_rows,
            self.pool.dialect(),
            self.timezone,
            "Diesel",
        )?;
        let keyed = matches!(plan.outcome, Outcome::Record);
        Ok(match self.run(table, plan)? {
            Output::Count(count) => ReadResult::Count(count),
            Output::Records(mut records) if keyed => {
                ReadResult::Record(records.pop().ok_or("record not found")?)
            }
            Output::Records(records) => ReadResult::Records(records),
            Output::Affected(_) => return Err("database returned a write result for a read".into()),
        })
    }

    fn mutate(
        &self,
        model: &str,
        mutation: Mutation,
    ) -> Result<MutationResult, Box<EvalAltResult>> {
        let table = self.table(model)?;
        let plan = plan::mutation_plan(
            table,
            mutation,
            self.pool.dialect(),
            self.timezone,
            "Diesel",
        )?;
        let inserted = matches!(plan.outcome, Outcome::Inserted);
        Ok(match self.run(table, plan)? {
            Output::Affected(count) => MutationResult::Count(count),
            Output::Records(mut records) if inserted => {
                MutationResult::Record(records.pop().ok_or("inserted record could not be read")?)
            }
            _ => return Err("database returned an unexpected result for a mutation".into()),
        })
    }
}
