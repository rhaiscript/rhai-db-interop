//! JSON columns (exchanged as text) and PostgreSQL array columns through SeaORM.

use std::sync::Arc;

use rhai_db_interop::rhai::{Array, Dynamic, Engine, Map};
use rhai_db_interop::{self as db, sea_orm::SeaOrmBackend};
use sea_orm::{ConnectOptions, ConnectionTrait, Database, DatabaseConnection};

mod docs {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "docs")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: i32,
        pub body: Json,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

mod tagged {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "tagged")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: i32,
        pub tags: Vec<String>,
        pub scores: Option<Vec<i32>>,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

fn engine(connection: DatabaseConnection) -> Engine {
    let mut backend = SeaOrmBackend::new(connection).unwrap();
    backend.register::<docs::Entity>("docs").unwrap();
    backend.register::<tagged::Entity>("tagged").unwrap();
    let mut engine = Engine::new();
    db::register(&mut engine, Arc::new(backend)).unwrap();
    engine
}

#[test]
fn sqlite_json_is_text() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let connection = runtime
        .block_on(async {
            let db = Database::connect("sqlite::memory:").await?;
            db.execute_unprepared(
                "CREATE TABLE docs (id INTEGER PRIMARY KEY, body JSON NOT NULL);
                 INSERT INTO docs VALUES (1, '{\"a\":1}');",
            )
            .await?;
            Ok::<_, sea_orm::DbErr>(db)
        })
        .unwrap();
    let engine = engine(connection);

    let record = engine.eval::<Map>("@docs[1]").unwrap();
    assert_eq!(record["body"].clone_cast::<String>(), r#"{"a":1}"#);

    let _ = engine
        .eval::<Dynamic>(r#"@docs[2] do insert body = "[1,2]""#)
        .unwrap();
    let record = engine.eval::<Map>("@docs[2]").unwrap();
    assert_eq!(record["body"].clone_cast::<String>(), "[1,2]");

    let error = engine
        .eval::<Dynamic>(r#"@docs[3] do insert body = "not json""#)
        .unwrap_err();
    assert!(error.to_string().contains("invalid JSON"), "{error}");
}

#[test]
fn sqlite_rejects_arrays() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let connection = runtime
        .block_on(Database::connect("sqlite::memory:"))
        .unwrap();
    let engine = engine(connection);
    let error = engine.eval::<Dynamic>("@tagged[1]").unwrap_err();
    assert!(
        error.to_string().contains("unsupported SeaORM result type"),
        "{error}"
    );
}

#[test]
#[ignore = "requires RHAI_TEST_POSTGRES_URL pointing to a dedicated test database"]
fn postgres_arrays_and_json() {
    let url = std::env::var("RHAI_TEST_POSTGRES_URL")
        .expect("set RHAI_TEST_POSTGRES_URL to a dedicated test database");
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let schema = format!("rhai_db_array_{}", std::process::id());
    let admin = runtime.block_on(Database::connect(&url)).unwrap();
    runtime
        .block_on(admin.execute_unprepared(&format!("CREATE SCHEMA {schema}")))
        .unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut options = ConnectOptions::new(url);
        options.set_schema_search_path(&schema);
        let connection = runtime.block_on(Database::connect(options)).unwrap();
        runtime
            .block_on(connection.execute_unprepared(
                "CREATE TABLE docs (id INTEGER PRIMARY KEY, body JSONB NOT NULL);
                 CREATE TABLE tagged (id INTEGER PRIMARY KEY, tags TEXT[] NOT NULL, scores INTEGER[]);
                 INSERT INTO tagged VALUES (1, '{a,b}', '{1,2,3}'), (2, '{}', NULL);",
            ))
            .unwrap();
        let engine = engine(connection);

        let _ = engine
            .eval::<Dynamic>(r#"@docs[1] do insert body = `{"a": [1, 2]}`"#)
            .unwrap();
        let record = engine.eval::<Map>("@docs[1]").unwrap();
        assert_eq!(record["body"].clone_cast::<String>(), r#"{"a":[1,2]}"#);

        let record = engine.eval::<Map>("@tagged[1]").unwrap();
        let tags = record["tags"].clone_cast::<Array>();
        assert_eq!(tags.len(), 2);
        assert_eq!(tags[1].clone_cast::<String>(), "b");
        assert_eq!(
            record["scores"].clone_cast::<Array>()[2].as_int().unwrap(),
            3
        );
        assert!(engine.eval::<Map>("@tagged[2]").unwrap()["scores"].is_unit());

        let _ = engine
            .eval::<Dynamic>(r#"@tagged[3] do insert tags = ["x", "y", "z"], scores = [7]"#)
            .unwrap();
        let _ = engine
            .eval::<Dynamic>(r#"@tagged[2] do update scores = [4, 5]"#)
            .unwrap();
        let _ = engine
            .eval::<Dynamic>(r#"@tagged[2] do update tags = ["new"]"#)
            .unwrap();
        let record = engine.eval::<Map>("@tagged[2]").unwrap();
        assert_eq!(record["scores"].clone_cast::<Array>().len(), 2);

        let rows = engine
            .eval::<Array>(r#"@tagged where "b" in tags"#)
            .unwrap();
        assert_eq!(rows.len(), 1);
        let rows = engine
            .eval::<Array>(r#"@tagged where "b" !in tags"#)
            .unwrap();
        assert_eq!(rows.len(), 2);
        let rows = engine
            .eval::<Array>(r#"@tagged where tags.contains("z")"#)
            .unwrap();
        assert_eq!(rows.len(), 1);
        let rows = engine.eval::<Array>("@tagged where tags.len == 3").unwrap();
        assert_eq!(rows[0].clone_cast::<Map>()["id"].as_int().unwrap(), 3);
        let rows = engine
            .eval::<Array>("@tagged where tags.length >= 1")
            .unwrap();
        assert_eq!(rows.len(), 3);

        let error = engine
            .eval::<Dynamic>(r#"@tagged[4] do insert tags = [1], scores = []"#)
            .unwrap_err();
        assert!(error.to_string().contains("unsupported value"), "{error}");
        let error = engine
            .eval::<Dynamic>(r#"@tagged[4] do insert tags = "x", scores = []"#)
            .unwrap_err();
        assert!(error.to_string().contains("expected an array"), "{error}");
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
fn mysql_json_is_text() {
    let url = std::env::var("RHAI_TEST_MYSQL_URL")
        .expect("set RHAI_TEST_MYSQL_URL to a dedicated test database");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let connection = runtime.block_on(Database::connect(&url)).unwrap();
    for statement in [
        "DROP TABLE IF EXISTS docs",
        "CREATE TABLE docs (id INT PRIMARY KEY, body JSON NOT NULL)",
        "INSERT INTO docs VALUES (1, '{\"a\": 1}')",
    ] {
        runtime
            .block_on(connection.execute_unprepared(statement))
            .unwrap();
    }
    let engine = engine(connection.clone());
    let record = engine.eval::<Map>("@docs[1]").unwrap();
    assert_eq!(record["body"].clone_cast::<String>(), r#"{"a":1}"#);
    let _ = engine
        .eval::<Dynamic>(r#"@docs[2] do insert body = "[1,2]""#)
        .unwrap();
    let record = engine.eval::<Map>("@docs[2]").unwrap();
    assert_eq!(record["body"].clone_cast::<String>(), "[1,2]");
    runtime
        .block_on(connection.execute_unprepared("DROP TABLE docs"))
        .unwrap();
}
