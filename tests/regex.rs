//! Regex matching (`matches`) is translated in the shared SQL layer, so it is tested once.
#![cfg(feature = "db-sea-orm")]

use std::sync::Arc;

use rhai_db_interop::rhai::{Array, Dynamic, Engine};
use rhai_db_interop::{self as db, sea_orm::SeaOrmBackend};
use sea_orm::{ConnectOptions, ConnectionTrait, Database, DatabaseConnection};

mod words {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "words")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: i32,
        pub w: String,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

fn engine(connection: DatabaseConnection) -> Engine {
    let mut backend = SeaOrmBackend::new(connection).unwrap();
    backend.register::<words::Entity>("words").unwrap();
    let mut engine = Engine::new();
    db::register(&mut engine, Arc::new(backend)).unwrap();
    engine
}

fn check_matches(engine: &Engine) {
    let count = |script: &str| engine.eval::<Array>(script).unwrap().len();
    assert_eq!(count(r#"@words where w matches "^a.c$""#), 2);
    assert_eq!(count(r#"@words where w matches "^A""#), 1);
    assert_eq!(count(r#"@words where !(w matches "^a")"#), 2);
    assert_eq!(count(r#"let p = "(?i)^a"; @words where w matches p"#), 3);
    assert_eq!(count("@words where w matches ()"), 0);
    let error = engine
        .eval::<Dynamic>("@words where w matches 5")
        .unwrap_err();
    assert!(error.to_string().contains("string pattern"), "{error}");
}

const SEED: &str = "INSERT INTO words VALUES (1, 'abc'), (2, 'axc'), (3, 'Abd'), (4, 'zzz')";

#[test]
fn sqlite_rejects_regex() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let connection = runtime
        .block_on(Database::connect("sqlite::memory:"))
        .unwrap();
    runtime
        .block_on(
            connection
                .execute_unprepared("CREATE TABLE words (id INTEGER PRIMARY KEY, w TEXT NOT NULL)"),
        )
        .unwrap();
    let error = engine(connection)
        .eval::<Dynamic>(r#"@words where w matches "^a""#)
        .unwrap_err();
    assert!(
        error.to_string().contains("not supported on SQLite"),
        "{error}"
    );
}

#[test]
#[ignore = "requires RHAI_TEST_POSTGRES_URL pointing to a dedicated test database"]
fn postgres_regex() {
    let url = std::env::var("RHAI_TEST_POSTGRES_URL")
        .expect("set RHAI_TEST_POSTGRES_URL to a dedicated test database");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let schema = format!("rhai_db_regex_{}", std::process::id());
    let admin = runtime.block_on(Database::connect(&url)).unwrap();
    runtime
        .block_on(admin.execute_unprepared(&format!("CREATE SCHEMA {schema}")))
        .unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut options = ConnectOptions::new(url);
        options.set_schema_search_path(&schema);
        let connection = runtime.block_on(Database::connect(options)).unwrap();
        runtime
            .block_on(connection.execute_unprepared(&format!(
                "CREATE TABLE words (id INTEGER PRIMARY KEY, w TEXT NOT NULL); {SEED}"
            )))
            .unwrap();
        check_matches(&engine(connection));
    }));
    runtime
        .block_on(admin.execute_unprepared(&format!("DROP SCHEMA {schema} CASCADE")))
        .unwrap();
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

#[test]
#[cfg(feature = "db-mysql")]
#[ignore = "requires RHAI_TEST_MYSQL_URL pointing to a dedicated test database"]
fn mysql_regex() {
    let url = std::env::var("RHAI_TEST_MYSQL_URL")
        .expect("set RHAI_TEST_MYSQL_URL to a dedicated test database");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let connection = runtime.block_on(Database::connect(url)).unwrap();
    runtime
        .block_on(connection.execute_unprepared("DROP TABLE IF EXISTS words"))
        .unwrap();
    runtime
        .block_on(connection.execute_unprepared(&format!(
            "CREATE TABLE words (id INTEGER PRIMARY KEY, w VARCHAR(20) NOT NULL); {SEED}"
        )))
        .unwrap();
    let engine = engine(connection.clone());
    check_matches(&engine);
    runtime
        .block_on(connection.execute_unprepared("DROP TABLE words"))
        .unwrap();
}
