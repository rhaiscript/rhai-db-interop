//! Minimal stand-ins for the SeaORM connection API, so the SQLx tests can
//! reuse the scripts and assertions of the SeaORM tests unchanged.

use rhai_db_interop::sqlx::{SqlxBackend, SqlxPool};
#[cfg(feature = "db-mysql")]
use sqlx::mysql::{MySqlConnectOptions, MySqlPoolOptions};
#[cfg(feature = "db-postgres")]
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
#[cfg(feature = "db-sqlite")]
use sqlx::sqlite::SqlitePoolOptions;

#[derive(Clone)]
pub enum DatabaseConnection {
    #[cfg(feature = "db-sqlite")]
    Sqlite(sqlx::SqlitePool),
    #[cfg(feature = "db-postgres")]
    Postgres(sqlx::PgPool),
    #[cfg(feature = "db-mysql")]
    MySql(sqlx::MySqlPool),
}

#[derive(Debug)]
#[allow(dead_code)]
pub enum DatabaseBackend {
    Sqlite,
    Postgres,
    MySql,
}

pub struct ExecResult(u64);

impl ExecResult {
    pub fn rows_affected(&self) -> u64 {
        self.0
    }
}

pub struct ConnectOptions {
    url: String,
    schema: Option<String>,
}

impl ConnectOptions {
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            schema: None,
        }
    }

    // Pool sizing is fixed: an in-memory SQLite database exists per connection.
    pub fn max_connections(&mut self, _max: u32) -> &mut Self {
        self
    }

    #[allow(dead_code)]
    pub fn set_schema_search_path(&mut self, schema: &str) -> &mut Self {
        self.schema = Some(schema.to_owned());
        self
    }
}

impl From<&str> for ConnectOptions {
    fn from(url: &str) -> Self {
        Self::new(url)
    }
}

impl From<&ConnectOptions> for ConnectOptions {
    fn from(options: &ConnectOptions) -> Self {
        Self {
            url: options.url.clone(),
            schema: options.schema.clone(),
        }
    }
}

pub fn new_backend(db: DatabaseConnection) -> Result<SqlxBackend, String> {
    SqlxBackend::new(db)
}

impl From<&String> for ConnectOptions {
    fn from(url: &String) -> Self {
        Self::new(url.clone())
    }
}

pub struct Database;

impl Database {
    pub async fn connect(
        options: impl Into<ConnectOptions>,
    ) -> Result<DatabaseConnection, sqlx::Error> {
        let options = options.into();
        #[cfg(feature = "db-postgres")]
        if options.url.starts_with("postgres") {
            let mut connect: PgConnectOptions = options.url.parse()?;
            if let Some(schema) = &options.schema {
                connect = connect.options([("search_path", schema.as_str())]);
            }
            return PgPoolOptions::new()
                .connect_with(connect)
                .await
                .map(DatabaseConnection::Postgres);
        }
        #[cfg(feature = "db-mysql")]
        if options.url.starts_with("mysql") {
            let mut connect: MySqlConnectOptions = options.url.parse()?;
            if let Some(schema) = &options.schema {
                connect = connect.database(schema);
            }
            return MySqlPoolOptions::new()
                .connect_with(connect)
                .await
                .map(DatabaseConnection::MySql);
        }
        #[cfg(feature = "db-sqlite")]
        {
            SqlitePoolOptions::new()
                .max_connections(1)
                .connect(&options.url)
                .await
                .map(DatabaseConnection::Sqlite)
        }
        #[cfg(not(feature = "db-sqlite"))]
        {
            Err(sqlx::Error::Configuration(
                "unsupported test database".into(),
            ))
        }
    }
}

impl DatabaseConnection {
    pub async fn execute_unprepared(&self, sql: &str) -> Result<ExecResult, sqlx::Error> {
        let sql = sqlx::AssertSqlSafe(sql.to_owned());
        match self {
            #[cfg(feature = "db-sqlite")]
            Self::Sqlite(pool) => sqlx::raw_sql(sql)
                .execute(pool)
                .await
                .map(|result| ExecResult(result.rows_affected())),
            #[cfg(feature = "db-postgres")]
            Self::Postgres(pool) => sqlx::raw_sql(sql)
                .execute(pool)
                .await
                .map(|result| ExecResult(result.rows_affected())),
            #[cfg(feature = "db-mysql")]
            Self::MySql(pool) => sqlx::raw_sql(sql)
                .execute(pool)
                .await
                .map(|result| ExecResult(result.rows_affected())),
        }
    }

    pub fn get_database_backend(&self) -> DatabaseBackend {
        match self {
            #[cfg(feature = "db-sqlite")]
            Self::Sqlite(_) => DatabaseBackend::Sqlite,
            #[cfg(feature = "db-postgres")]
            Self::Postgres(_) => DatabaseBackend::Postgres,
            #[cfg(feature = "db-mysql")]
            Self::MySql(_) => DatabaseBackend::MySql,
        }
    }

    pub async fn close(&self) -> Result<(), sqlx::Error> {
        match self {
            #[cfg(feature = "db-sqlite")]
            Self::Sqlite(pool) => pool.close().await,
            #[cfg(feature = "db-postgres")]
            Self::Postgres(pool) => pool.close().await,
            #[cfg(feature = "db-mysql")]
            Self::MySql(pool) => pool.close().await,
        }
        Ok(())
    }

    // A pool that was closed before the backend was created.
    #[cfg(feature = "db-sqlite")]
    pub fn closed() -> Self {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let _guard = runtime.enter();
        let pool = SqlitePoolOptions::new()
            .connect_lazy("sqlite::memory:")
            .unwrap();
        runtime.block_on(pool.close());
        Self::Sqlite(pool)
    }

    #[cfg(feature = "db-sqlite")]
    pub async fn sqlite_math_enabled(&self) -> i64 {
        use sqlx::Row;
        #[cfg_attr(not(feature = "db-postgres"), allow(irrefutable_let_patterns))]
        let Self::Sqlite(pool) = self
        else {
            panic!("not a SQLite database");
        };
        sqlx::query("SELECT sqlite_compileoption_used('ENABLE_MATH_FUNCTIONS') AS enabled")
            .fetch_one(pool)
            .await
            .unwrap()
            .get("enabled")
    }
}

impl From<DatabaseConnection> for SqlxPool {
    fn from(db: DatabaseConnection) -> Self {
        match db {
            #[cfg(feature = "db-sqlite")]
            DatabaseConnection::Sqlite(pool) => pool.into(),
            #[cfg(feature = "db-postgres")]
            DatabaseConnection::Postgres(pool) => pool.into(),
            #[cfg(feature = "db-mysql")]
            DatabaseConnection::MySql(pool) => pool.into(),
        }
    }
}
