//! UUID and decimal columns across adapters. Rhai sees UUIDs as strings and
//! decimals as its own `Decimal`.

use std::sync::Arc;

use rhai_db_interop::rhai::{Dynamic, Engine, Map};
use rhai_db_interop::{self as db};
use rust_decimal::Decimal;

const SQLITE: &[&str] = &[
    "CREATE TABLE items (id INTEGER PRIMARY KEY, uid BLOB NOT NULL, price REAL NOT NULL, note REAL)",
    "INSERT INTO items (id, uid, price) VALUES (1, X'67e5504410b1426f9247bb680e5fe0c8', 12.5)",
];
#[cfg(feature = "db-postgres")]
const POSTGRES: &[&str] = &[
    "CREATE TABLE items (id INTEGER PRIMARY KEY, uid UUID NOT NULL, price NUMERIC(40,2) NOT NULL, note NUMERIC(40,30))",
    "INSERT INTO items (id, uid, price) VALUES (1, '67e55044-10b1-426f-9247-bb680e5fe0c8', 12.5)",
];
#[cfg(feature = "db-mysql")]
const MYSQL: &[&str] = &[
    "DROP TABLE IF EXISTS items",
    "CREATE TABLE items (id INT PRIMARY KEY, uid BINARY(16) NOT NULL, price DECIMAL(40,2) NOT NULL, note DECIMAL(40,30))",
    "INSERT INTO items (id, uid, price) VALUES (1, UNHEX('67e5504410b1426f9247bb680e5fe0c8'), 12.5)",
];

fn check(engine: &Engine) {
    let record = engine.eval::<Map>("@items[1]").unwrap();
    assert_eq!(
        record["uid"].clone_cast::<String>(),
        "67e55044-10b1-426f-9247-bb680e5fe0c8"
    );
    assert_eq!(
        record["price"].clone_cast::<Decimal>(),
        "12.5".parse::<Decimal>().unwrap()
    );
    assert!(record["note"].is_unit());

    engine
        .run(
            r#"@items[2] do insert uid = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", price = parse_decimal("0.10")"#,
        )
        .unwrap();
    engine
        .run(r#"@items[3] do insert uid = "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A12", price = 7"#)
        .unwrap();
    let record = engine.eval::<Map>("@items[2]").unwrap();
    assert_eq!(
        record["uid"].clone_cast::<String>(),
        "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"
    );
    assert_eq!(
        record["price"].clone_cast::<Decimal>(),
        "0.1".parse::<Decimal>().unwrap()
    );

    let uid = engine.eval::<String>(r#"@items[3].uid"#).unwrap();
    assert_eq!(uid, "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12");
    assert!(engine
        .eval::<bool>(r#"@items where uid == "67e55044-10b1-426f-9247-bb680e5fe0c8" exists"#)
        .unwrap());
    assert!(engine
        .eval::<bool>(r#"@items where price > parse_decimal("10") exists"#)
        .unwrap());
    assert!(!engine
        .eval::<bool>(r#"@items where price > 12.5 exists"#)
        .unwrap());

    let error = engine
        .eval::<Dynamic>(r#"@items[4] do insert uid = "nope", price = 1"#)
        .unwrap_err();
    assert!(error.to_string().contains("invalid UUID"), "{error}");
    let error = engine
        .eval::<Dynamic>(
            r#"@items[4] do insert uid = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a13", price = "x""#,
        )
        .unwrap_err();
    assert!(error.to_string().contains("expected a decimal"), "{error}");
}

// Defines the SQLite, PostgreSQL and MySQL tests over the adapter items in scope:
// `Database`, `ConnectOptions`, `DatabaseConnection` and `engine`.
macro_rules! cases {
    () => {
        #[test]
        fn sqlite() {
            let runtime = tokio::runtime::Runtime::new().unwrap();
            let connection = runtime
                .block_on(Database::connect("sqlite::memory:"))
                .unwrap();
            for statement in SQLITE {
                runtime
                    .block_on(connection.execute_unprepared(statement))
                    .unwrap();
            }
            super::check(&engine(connection));
        }

        #[test]
        #[cfg(feature = "db-postgres")]
        #[ignore = "requires RHAI_TEST_POSTGRES_URL pointing to a dedicated test database"]
        fn postgres() {
            let url = std::env::var("RHAI_TEST_POSTGRES_URL")
                .expect("set RHAI_TEST_POSTGRES_URL to a dedicated test database");
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .unwrap();
            let schema = format!("rhai_db_decimal_uuid_{}", std::process::id());
            let admin = runtime.block_on(Database::connect(&url)).unwrap();
            runtime
                .block_on(admin.execute_unprepared(&format!("CREATE SCHEMA {schema}")))
                .unwrap();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let mut options = ConnectOptions::new(url);
                options.set_schema_search_path(&schema);
                let connection = runtime.block_on(Database::connect(options)).unwrap();
                for statement in POSTGRES {
                    runtime
                        .block_on(connection.execute_unprepared(statement))
                        .unwrap();
                }
                let engine = engine(connection.clone());
                super::check(&engine);
                #[cfg(all(feature = "db-decimal", feature = "db-diesel"))]
                {
                    runtime
                        .block_on(connection.execute_unprepared(
                            "UPDATE items SET note = 0.123456789012345678901234567891 WHERE id = 1",
                        ))
                        .unwrap();
                    let error = engine.eval::<Map>("@items[1]").unwrap_err();
                    assert!(
                        error.to_string().contains("cannot read field `note`"),
                        "{error}"
                    );
                }
                #[cfg(feature = "db-big-decimal")]
                {
                    runtime
                        .block_on(connection.execute_unprepared(
                            "UPDATE items SET price = 999999999999999999999999999999 WHERE id = 1",
                        ))
                        .unwrap();
                    let error = engine.eval::<Map>("@items[1]").unwrap_err();
                    assert!(
                        error.to_string().contains("decimal out of Rhai range"),
                        "{error}"
                    );
                }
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
        fn mysql() {
            let url = std::env::var("RHAI_TEST_MYSQL_URL")
                .expect("set RHAI_TEST_MYSQL_URL to a dedicated test database");
            let runtime = tokio::runtime::Runtime::new().unwrap();
            let connection = runtime.block_on(Database::connect(&url)).unwrap();
            for statement in MYSQL {
                runtime
                    .block_on(connection.execute_unprepared(statement))
                    .unwrap();
            }
            let engine = engine(connection.clone());
            super::check(&engine);
            #[cfg(all(feature = "db-decimal", feature = "db-diesel"))]
            {
                runtime
                    .block_on(connection.execute_unprepared(
                        "UPDATE items SET note = 0.123456789012345678901234567891 WHERE id = 1",
                    ))
                    .unwrap();
                let error = engine.eval::<Map>("@items[1]").unwrap_err();
                assert!(
                    error.to_string().contains("cannot read field `note`"),
                    "{error}"
                );
            }
            #[cfg(feature = "db-big-decimal")]
            {
                runtime
                    .block_on(connection.execute_unprepared(
                        "UPDATE items SET price = 999999999999999999999999999999 WHERE id = 1",
                    ))
                    .unwrap();
                let error = engine.eval::<Map>("@items[1]").unwrap_err();
                assert!(
                    error.to_string().contains("decimal out of Rhai range"),
                    "{error}"
                );
            }
            runtime
                .block_on(connection.execute_unprepared("DROP TABLE items"))
                .unwrap();
        }
    };
}

#[cfg(feature = "db-sea-orm")]
mod sea_orm_tests {
    use super::*;
    use rhai_db_interop::sea_orm::SeaOrmBackend;
    #[allow(unused_imports)]
    use sea_orm::{ConnectOptions, ConnectionTrait, Database, DatabaseConnection};

    mod items {
        use sea_orm::entity::prelude::*;

        #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
        #[sea_orm(table_name = "items")]
        pub struct Model {
            #[sea_orm(primary_key, auto_increment = false)]
            pub id: i32,
            pub uid: Uuid,
            #[cfg(feature = "db-decimal")]
            pub price: Decimal,
            #[cfg(all(feature = "db-big-decimal", not(feature = "db-decimal")))]
            pub price: BigDecimal,
            #[cfg(feature = "db-decimal")]
            pub note: Option<Decimal>,
            #[cfg(all(feature = "db-big-decimal", not(feature = "db-decimal")))]
            pub note: Option<BigDecimal>,
        }

        #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
        pub enum Relation {}

        impl ActiveModelBehavior for ActiveModel {}
    }

    fn engine(connection: DatabaseConnection) -> Engine {
        let mut backend = SeaOrmBackend::new(connection).unwrap();
        backend.register::<items::Entity>("items").unwrap();
        let mut engine = Engine::new();
        db::register(&mut engine, Arc::new(backend)).unwrap();
        engine
    }

    cases!();
}

#[cfg(feature = "db-sqlx")]
mod sqlx_tests {
    use super::*;
    #[allow(unused_imports)]
    use crate::sqlx_compat::{new_backend, ConnectOptions, Database, DatabaseConnection};
    use rhai_db_interop::sqlx::{ColumnType, SqlxTable};

    fn engine(connection: DatabaseConnection) -> Engine {
        let mut backend = new_backend(connection).unwrap();
        backend
            .register(
                "items",
                SqlxTable::new("items")
                    .column("id", ColumnType::Integer)
                    .column("uid", ColumnType::Uuid)
                    .column("price", ColumnType::Decimal(None))
                    .column("note", ColumnType::Decimal(None))
                    .nullable()
                    .primary_key(["id"]),
            )
            .unwrap();
        let mut engine = Engine::new();
        db::register(&mut engine, Arc::new(backend)).unwrap();
        engine
    }

    cases!();
}

#[cfg(feature = "db-diesel")]
mod diesel_tests {
    use super::*;
    #[allow(unused_imports)]
    use crate::diesel_compat::{new_backend, ConnectOptions, Database, DatabaseConnection};
    use rhai_db_interop::diesel::{ColumnType, DieselTable};

    fn engine(connection: DatabaseConnection) -> Engine {
        let mut backend = new_backend(connection).unwrap();
        backend
            .register(
                "items",
                DieselTable::new("items")
                    .column("id", ColumnType::Integer)
                    .column("uid", ColumnType::Uuid)
                    .column("price", ColumnType::Decimal(None))
                    .column("note", ColumnType::Decimal(None))
                    .nullable()
                    .primary_key(["id"]),
            )
            .unwrap();
        let mut engine = Engine::new();
        db::register(&mut engine, Arc::new(backend)).unwrap();
        engine
    }

    cases!();
}
