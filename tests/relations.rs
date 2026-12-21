//! The `with` clause on the SeaORM adapter, using SeaORM's batch loaders.

use std::sync::Arc;

use rhai_db_interop::rhai::{Array, Engine, Map};
use rhai_db_interop::{self as db, sea_orm::SeaOrmBackend};
use sea_orm::{ConnectionTrait, Database};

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

fn engine(cap: usize) -> Engine {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let connection = runtime
        .block_on(Database::connect("sqlite::memory:"))
        .unwrap();
    runtime
        .block_on(connection.execute_unprepared(
            "CREATE TABLE authors (id INTEGER PRIMARY KEY, name TEXT NOT NULL);
             CREATE TABLE posts (id INTEGER PRIMARY KEY, author_id INTEGER, title TEXT NOT NULL);
             INSERT INTO authors VALUES (1, 'Ann'), (2, 'Bea'), (3, 'Cal');
             INSERT INTO posts VALUES (10, 1, 'a1'), (11, 1, 'a2'), (12, 2, 'b1'), (13, NULL, 'orphan');",
        ))
        .unwrap();
    let mut backend = SeaOrmBackend::new(connection).unwrap();
    backend.register::<author::Entity>("authors").unwrap();
    backend.register::<post::Entity>("posts").unwrap();
    backend
        .register_has_many::<author::Entity, post::Entity>("authors", "posts")
        .unwrap();
    backend
        .register_has_one::<post::Entity, author::Entity>("posts", "author")
        .unwrap();
    // The runtime must outlive the pool's worker; leak it for the test process.
    std::mem::forget(runtime);
    let mut engine = Engine::new();
    db::register_with_limit(&mut engine, Arc::new(backend), cap).unwrap();
    engine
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
