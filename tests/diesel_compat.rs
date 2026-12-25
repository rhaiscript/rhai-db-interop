//! Minimal stand-ins for the SeaORM connection API, so the Diesel tests can
//! reuse the scripts and assertions of the SQLx tests unchanged.

use std::time::Duration;

use diesel::connection::SimpleConnection;
#[cfg(feature = "db-postgres")]
use diesel::r2d2::CustomizeConnection;
use diesel::r2d2::{ConnectionManager, Pool};
use diesel::sqlite::SqliteConnection;
#[cfg(feature = "db-mysql")]
use diesel::MysqlConnection;
#[cfg(feature = "db-postgres")]
use diesel::PgConnection;
use rhai_db_interop::diesel::{DieselBackend, DieselPool};

#[derive(Clone)]
pub enum DatabaseConnection {
    Sqlite(Pool<ConnectionManager<SqliteConnection>>),
    #[cfg(feature = "db-postgres")]
    Postgres(Pool<ConnectionManager<PgConnection>>),
    #[cfg(feature = "db-mysql")]
    MySql(Pool<ConnectionManager<MysqlConnection>>),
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

    #[allow(dead_code)]
    pub fn set_schema_search_path(&mut self, schema: &str) -> &mut Self {
        self.schema = Some(schema.to_owned());
        self
    }

    // Pool sizing is fixed: an in-memory SQLite database exists per connection.
    pub fn max_connections(&mut self, _max: u32) -> &mut Self {
        self
    }
}

impl From<&str> for ConnectOptions {
    fn from(url: &str) -> Self {
        Self::new(url)
    }
}

impl From<&String> for ConnectOptions {
    fn from(url: &String) -> Self {
        Self::new(url.clone())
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

pub fn new_backend(db: DatabaseConnection) -> Result<DieselBackend, String> {
    DieselBackend::new(db)
}

pub struct Database;

#[cfg(feature = "db-postgres")]
#[derive(Debug)]
struct SearchPath(String);

#[cfg(feature = "db-postgres")]
impl CustomizeConnection<PgConnection, diesel::r2d2::Error> for SearchPath {
    fn on_acquire(&self, conn: &mut PgConnection) -> Result<(), diesel::r2d2::Error> {
        conn.batch_execute(&format!("SET search_path TO \"{}\"", self.0))
            .map_err(diesel::r2d2::Error::QueryError)
    }
}

impl Database {
    pub async fn connect(
        options: impl Into<ConnectOptions>,
    ) -> Result<DatabaseConnection, diesel::r2d2::PoolError> {
        let options = options.into();
        #[cfg(feature = "db-postgres")]
        if options.url.starts_with("postgres") {
            let mut builder = Pool::builder();
            if let Some(schema) = options.schema {
                builder = builder.connection_customizer(Box::new(SearchPath(schema)));
            }
            return builder
                .build(ConnectionManager::<PgConnection>::new(options.url))
                .map(DatabaseConnection::Postgres);
        }
        #[cfg(feature = "db-mysql")]
        if options.url.starts_with("mysql") {
            let url = match options.schema {
                Some(schema) => format!("{}/{schema}", options.url.rsplit_once('/').unwrap().0),
                None => options.url,
            };
            return Pool::builder()
                .build(ConnectionManager::<MysqlConnection>::new(url))
                .map(DatabaseConnection::MySql);
        }
        let url = options.url.replace("sqlite::memory:", ":memory:");
        Pool::builder()
            .max_size(1)
            .build(ConnectionManager::<SqliteConnection>::new(url))
            .map(DatabaseConnection::Sqlite)
    }
}

impl DatabaseConnection {
    // Single statements report affected rows; scripts run as a batch.
    pub async fn execute_unprepared(&self, sql: &str) -> Result<ExecResult, diesel::result::Error> {
        use diesel::RunQueryDsl;
        let single = !sql.trim().trim_end_matches(';').contains(';');
        macro_rules! run {
            ($pool:expr) => {{
                let mut conn = $pool.get().unwrap();
                if single {
                    diesel::sql_query(sql)
                        .execute(&mut conn)
                        .map(|count| ExecResult(count as u64))
                } else {
                    conn.batch_execute(sql).map(|_| ExecResult(0))
                }
            }};
        }
        match self {
            Self::Sqlite(pool) => run!(pool),
            #[cfg(feature = "db-postgres")]
            Self::Postgres(pool) => run!(pool),
            #[cfg(feature = "db-mysql")]
            Self::MySql(pool) => run!(pool),
        }
    }

    pub fn get_database_backend(&self) -> DatabaseBackend {
        match self {
            Self::Sqlite(_) => DatabaseBackend::Sqlite,
            #[cfg(feature = "db-postgres")]
            Self::Postgres(_) => DatabaseBackend::Postgres,
            #[cfg(feature = "db-mysql")]
            Self::MySql(_) => DatabaseBackend::MySql,
        }
    }

    // Diesel pools have no explicit close; dropping them releases connections.
    pub async fn close(&self) -> Result<(), diesel::result::Error> {
        Ok(())
    }

    // A pool whose connections cannot be established.
    pub fn closed() -> Self {
        Self::Sqlite(
            Pool::builder()
                .max_size(1)
                .connection_timeout(Duration::from_millis(100))
                .build_unchecked(ConnectionManager::<SqliteConnection>::new(
                    "/nonexistent-directory/db.sqlite",
                )),
        )
    }

    pub async fn sqlite_math_enabled(&self) -> i64 {
        #[derive(diesel::QueryableByName)]
        struct Enabled {
            #[diesel(sql_type = diesel::sql_types::BigInt)]
            enabled: i64,
        }
        use diesel::RunQueryDsl;
        #[cfg_attr(not(feature = "db-postgres"), allow(irrefutable_let_patterns))]
        let Self::Sqlite(pool) = self
        else {
            panic!("not a SQLite database");
        };
        let mut conn = pool.get().unwrap();
        diesel::sql_query("SELECT sqlite_compileoption_used('ENABLE_MATH_FUNCTIONS') AS enabled")
            .get_result::<Enabled>(&mut conn)
            .unwrap()
            .enabled
    }
}

impl From<DatabaseConnection> for DieselPool {
    fn from(db: DatabaseConnection) -> Self {
        match db {
            DatabaseConnection::Sqlite(pool) => pool.into(),
            #[cfg(feature = "db-postgres")]
            DatabaseConnection::Postgres(pool) => pool.into(),
            #[cfg(feature = "db-mysql")]
            DatabaseConnection::MySql(pool) => pool.into(),
        }
    }
}
