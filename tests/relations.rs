//! The `with` clause on the SeaORM adapter, using SeaORM's batch loaders.

use std::sync::Arc;

use rhai_db_interop::rhai::{Array, Engine, Map};
use rhai_db_interop::{self as db, sea_orm::SeaOrmBackend};
use sea_orm::{ConnectOptions, ConnectionTrait, Database, DatabaseConnection};

mod author {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "authors")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: i32,
        pub name: String,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {
        #[sea_orm(has_many = "super::post::Entity")]
        Post,
    }

    impl Related<super::post::Entity> for Entity {
        fn to() -> RelationDef {
            Relation::Post.def()
        }
    }

    impl ActiveModelBehavior for ActiveModel {}
}

mod post {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "posts")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: i32,
        pub author_id: Option<i32>,
        pub title: String,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {
        #[sea_orm(
            belongs_to = "super::author::Entity",
            from = "Column::AuthorId",
            to = "super::author::Column::Id"
        )]
        Author,
    }

    impl Related<super::author::Entity> for Entity {
        fn to() -> RelationDef {
            Relation::Author.def()
        }
    }

    impl ActiveModelBehavior for ActiveModel {}
}

mod shipment {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "shipments")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub a: i32,
        #[sea_orm(primary_key, auto_increment = false)]
        pub b: i32,
        pub label: String,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {
        #[sea_orm(has_many = "super::parcel::Entity")]
        Parcel,
    }

    impl Related<super::parcel::Entity> for Entity {
        fn to() -> RelationDef {
            Relation::Parcel.def()
        }
    }

    impl ActiveModelBehavior for ActiveModel {}
}

mod parcel {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "parcels")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: i32,
        pub shipment_a: i32,
        pub shipment_b: i32,
        pub note: String,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {
        #[sea_orm(
            belongs_to = "super::shipment::Entity",
            from = "(Column::ShipmentA, Column::ShipmentB)",
            to = "(super::shipment::Column::A, super::shipment::Column::B)"
        )]
        Shipment,
    }

    impl Related<super::shipment::Entity> for Entity {
        fn to() -> RelationDef {
            Relation::Shipment.def()
        }
    }

    impl ActiveModelBehavior for ActiveModel {}
}

// Plain SQL accepted by SQLite, PostgreSQL and MySQL.
const SCHEMA: &str = "CREATE TABLE authors (id INTEGER PRIMARY KEY, name TEXT NOT NULL);
     CREATE TABLE posts (id INTEGER PRIMARY KEY, author_id INTEGER, title TEXT NOT NULL);
     CREATE TABLE shipments (a INTEGER NOT NULL, b INTEGER NOT NULL, label TEXT NOT NULL, PRIMARY KEY (a, b));
     CREATE TABLE parcels (id INTEGER PRIMARY KEY, shipment_a INTEGER NOT NULL, shipment_b INTEGER NOT NULL, note TEXT NOT NULL);
     INSERT INTO authors VALUES (1, 'Ann'), (2, 'Bea'), (3, 'Cal');
     INSERT INTO posts VALUES (10, 1, 'a1'), (11, 1, 'a2'), (12, 2, 'b1'), (13, NULL, 'orphan');
     INSERT INTO shipments VALUES (1, 1, 'one'), (1, 2, 'two'), (2, 1, 'three');
     INSERT INTO parcels VALUES (100, 1, 1, 'p1'), (101, 1, 1, 'p2'), (102, 2, 1, 'p3');";

fn backend(connection: DatabaseConnection) -> SeaOrmBackend {
    let mut backend = SeaOrmBackend::new(connection).unwrap();
    backend.register::<author::Entity>("authors").unwrap();
    backend.register::<post::Entity>("posts").unwrap();
    backend.register::<shipment::Entity>("shipments").unwrap();
    backend.register::<parcel::Entity>("parcels").unwrap();
    backend
        .register_has_many::<author::Entity, post::Entity>("authors", "posts")
        .unwrap();
    backend
        .register_has_one::<post::Entity, author::Entity>("posts", "author")
        .unwrap();
    backend
        .register_has_many::<shipment::Entity, parcel::Entity>("shipments", "parcels")
        .unwrap();
    backend
        .register_has_one::<parcel::Entity, shipment::Entity>("parcels", "shipment")
        .unwrap();
    backend
}

fn engine_for(backend: SeaOrmBackend, cap: usize) -> Engine {
    let mut engine = Engine::new();
    db::register_with_limit(&mut engine, Arc::new(backend), cap).unwrap();
    engine
}

fn engine(cap: usize) -> Engine {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let connection = runtime
        .block_on(Database::connect("sqlite::memory:"))
        .unwrap();
    runtime
        .block_on(connection.execute_unprepared(SCHEMA))
        .unwrap();
    // The runtime must outlive the pool's worker; leak it for the test process.
    std::mem::forget(runtime);
    engine_for(backend(connection), cap)
}

// Scenarios shared by every database, including a composite-key relation.
fn check_relations(engine: &Engine) {
    let counts: Vec<i64> = engine
        .eval::<Array>("@authors::all order -id with posts")
        .unwrap()
        .iter()
        .map(|author| {
            author.clone_cast::<Map>()["posts"]
                .clone_cast::<Array>()
                .len() as i64
        })
        .collect();
    assert_eq!(counts, [0, 1, 2]);
    assert_eq!(
        engine
            .eval::<String>("(@posts[10] with author).author.name")
            .unwrap(),
        "Ann"
    );
    assert!(engine
        .eval::<bool>("(@posts[13] with author).author == ()")
        .unwrap());
    assert_eq!(
        engine
            .eval::<i64>("(@shipments[1, 1] with parcels).parcels.len()")
            .unwrap(),
        2
    );
    assert_eq!(
        engine
            .eval::<i64>("(@shipments[1, 2] with parcels).parcels.len()")
            .unwrap(),
        0
    );
    assert_eq!(
        engine
            .eval::<String>("(@parcels[102] with shipment).shipment.label")
            .unwrap(),
        "three"
    );
    check_lazy(engine);
}

#[test]
fn sqlite_relations_including_composite_keys() {
    check_relations(&engine(100));
}

#[test]
#[ignore = "requires RHAI_TEST_POSTGRES_URL pointing to a dedicated test database"]
fn postgres_relations_including_composite_keys() {
    let url = std::env::var("RHAI_TEST_POSTGRES_URL")
        .expect("set RHAI_TEST_POSTGRES_URL to a dedicated test database");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let schema = format!("rhai_db_relations_{}", std::process::id());
    let admin = runtime.block_on(Database::connect(&url)).unwrap();
    runtime
        .block_on(admin.execute_unprepared(&format!("CREATE SCHEMA {schema}")))
        .unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut options = ConnectOptions::new(url);
        options.set_schema_search_path(&schema);
        let connection = runtime.block_on(Database::connect(options)).unwrap();
        runtime
            .block_on(connection.execute_unprepared(SCHEMA))
            .unwrap();
        check_relations(&engine_for(backend(connection), 100));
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
fn mysql_relations_including_composite_keys() {
    let url = std::env::var("RHAI_TEST_MYSQL_URL")
        .expect("set RHAI_TEST_MYSQL_URL to a dedicated test database");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let connection = runtime.block_on(Database::connect(url)).unwrap();
    let drop = "DROP TABLE IF EXISTS parcels; DROP TABLE IF EXISTS shipments; DROP TABLE IF EXISTS posts; DROP TABLE IF EXISTS authors";
    runtime
        .block_on(connection.execute_unprepared(drop))
        .unwrap();
    runtime
        .block_on(connection.execute_unprepared(SCHEMA))
        .unwrap();
    check_relations(&engine_for(backend(connection.clone()), 100));
    runtime
        .block_on(connection.execute_unprepared(drop))
        .unwrap();
}

fn check_lazy(engine: &Engine) {
    // The filter value is captured at construction and combined with the extension's.
    let ids: Vec<i64> = engine
        .eval::<Array>(
            "let min = 2; let q = @@authors where id >= min order id; min = 99; \
             @(q) where id < 4 with posts",
        )
        .unwrap()
        .iter()
        .map(|author| author.clone_cast::<Map>()["id"].as_int().unwrap())
        .collect();
    assert_eq!(ids, [2, 3]);
    assert_eq!(
        engine
            .eval::<i64>(
                "let q = @@authors where id >= 2; \
                 (@(q) order id with posts first).posts.len() + @(q) count"
            )
            .unwrap(),
        1 + 2
    );
    assert!(engine
        .eval::<bool>("let q = @@authors where id == 3; @(q) exists")
        .unwrap());
    assert!(!engine
        .eval::<bool>("let q = @@authors where id == 3; @(q) where id == 1 exists")
        .unwrap());
}

#[test]
fn sqlite_lazy_relations_run_against_the_database_and_compose_with_relations() {
    check_lazy(&engine(100));
}

#[test]
fn lazy_relations_reuse_and_respect_the_row_cap() {
    let engine = engine(2);
    // One relation runs repeatedly; each run applies the cap on its own.
    assert_eq!(
        engine
            .eval::<i64>(
                "let q = @@authors where id >= 2; \
                 @(q).len() + @(q).len()"
            )
            .unwrap(),
        4
    );
    assert!(engine
        .eval::<Array>("let q = @@authors::all; @(q)")
        .unwrap_err()
        .to_string()
        .contains("array limit"));
    assert_eq!(
        engine
            .eval::<i64>("let q = @@authors::all; @(q) count")
            .unwrap(),
        3
    );
}

#[test]
fn has_many_nests_an_array_per_parent_and_keeps_order() {
    let engine = engine(100);
    let authors: Array = engine.eval("@authors::all order -id with posts").unwrap();
    assert_eq!(authors.len(), 3);
    let counts: Vec<usize> = authors
        .iter()
        .map(|author| {
            author.clone_cast::<Map>()["posts"]
                .clone_cast::<Array>()
                .len()
        })
        .collect();
    assert_eq!(counts, [0, 1, 2]);
    assert_eq!(
        engine
            .eval::<String>("(@authors[1] with posts).posts[1].title")
            .unwrap(),
        "a2"
    );
}

#[test]
fn has_one_is_a_map_or_unit_and_first_keeps_its_relation() {
    let engine = engine(100);
    assert_eq!(
        engine
            .eval::<String>("(@posts[10] with author).author.name")
            .unwrap(),
        "Ann"
    );
    assert!(engine
        .eval::<bool>("(@posts[13] with author).author == ()")
        .unwrap());
    assert_eq!(
        engine
            .eval::<String>("(@authors where id > 1 order id with posts first).name")
            .unwrap(),
        "Bea"
    );
    assert_eq!(
        engine
            .eval::<i64>("(@posts where id > 10 order id with author limit 2).len()")
            .unwrap(),
        2
    );
}

#[test]
fn several_relations_and_invalid_uses_are_rejected_clearly() {
    let engine = engine(100);
    let rejects = |script: &str, expected: &str| {
        let error = engine
            .eval::<rhai_db_interop::rhai::Dynamic>(script)
            .unwrap_err();
        assert!(error.to_string().contains(expected), "{script}: {error}");
    };
    rejects("@authors::all with nope", "unknown relation `nope`");
    rejects("@authors::all with posts, posts", "duplicate relation");
    rejects(
        "@authors where id > 0 with posts count",
        "cannot load relations",
    );
    rejects(
        "@authors where id > 0 with posts exists",
        "cannot load relations",
    );
}

#[test]
fn related_rows_over_the_array_limit_are_an_error() {
    let engine = engine(1);
    let error = engine
        .eval::<Array>("@authors::all with posts")
        .unwrap_err();
    assert!(error.to_string().contains("array limit"), "{error}");
}

#[test]
fn relation_names_cannot_collide_with_columns() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let connection = runtime
        .block_on(Database::connect("sqlite::memory:"))
        .unwrap();
    let mut backend = SeaOrmBackend::new(connection).unwrap();
    backend.register::<author::Entity>("authors").unwrap();
    backend.register::<post::Entity>("posts").unwrap();
    assert!(backend
        .register_has_many::<author::Entity, post::Entity>("authors", "name")
        .is_err());
    assert!(backend
        .register_has_many::<author::Entity, post::Entity>("missing", "posts")
        .is_err());
}
