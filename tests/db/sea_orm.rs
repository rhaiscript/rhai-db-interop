use std::io::Write;
use std::sync::Arc;

use rhai_db_interop::db::{
    self, sea_orm::SeaOrmBackend, Assignment, AssignmentOp, Backend, Condition, Mutation,
    MutationResult, Read, Selection, SortDirection, SortKey,
};
use rhai_db_interop::rhai::{Dynamic, Engine, Map};
use sea_orm::{ConnectionTrait, Database, DatabaseBackend, DatabaseConnection, Statement};

mod users {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "users")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: i32,
        pub name: String,
        pub age: i32,
        pub active: bool,
        pub email: Option<String>,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

mod orders {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "orders")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub account: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: i32,
        pub status: String,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

mod multi_keys {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "multi_keys")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub k1: i32,
        #[sea_orm(primary_key, auto_increment = false)]
        pub k2: i32,
        #[sea_orm(primary_key, auto_increment = false)]
        pub k3: i32,
        #[sea_orm(primary_key, auto_increment = false)]
        pub k4: i32,
        #[sea_orm(primary_key, auto_increment = false)]
        pub k5: i32,
        pub value: i32,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

mod blobs {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "blobs")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: i32,
        pub payload: Vec<u8>,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

mod numbers {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "numbers")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: i32,
        pub amount: Option<f64>,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

async fn setup() -> (DatabaseConnection, Arc<SeaOrmBackend>) {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.execute_unprepared(
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, age INTEGER NOT NULL, active BOOLEAN NOT NULL, email TEXT);
         INSERT INTO users VALUES (42, 'Ann', 30, 1, NULL), (43, 'Bea', 18, 1, 'bea@example.test'), (44, 'Cal', 12, 0, NULL);
         CREATE TABLE orders (account TEXT NOT NULL, id INTEGER NOT NULL, status TEXT NOT NULL, PRIMARY KEY (account, id));
         INSERT INTO orders VALUES ('acme', 42, 'ready');",
    )
    .await
    .unwrap();
    let mut backend = SeaOrmBackend::new(db.clone()).unwrap();
    backend.register::<users::Entity>("users").unwrap();
    backend.register::<orders::Entity>("orders").unwrap();
    // No blobs table is created: an unsupported result type must fail before
    // query execution, rather than producing a missing-table database error.
    backend.register::<blobs::Entity>("blobs").unwrap();
    (db, Arc::new(backend))
}

fn engine(backend: Arc<SeaOrmBackend>, cap: usize) -> Engine {
    let mut engine = Engine::new();
    db::register_with_limit(&mut engine, backend, cap).unwrap();
    engine
}

#[test]
fn sqlite_selection_order_limit_and_offset() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let (_db, backend) = runtime.block_on(setup());
    let engine = engine(backend, 100);

    let records = engine
        .eval::<rhai_db_interop::rhai::Array>("@users where active order age offset 1 limit 2")
        .unwrap();
    assert_eq!(records.len(), 1);
    let first = records[0].clone_cast::<Map>();
    assert_eq!(first.get("age").unwrap().as_int().unwrap(), 30);

    assert!(engine
        .eval::<Dynamic>("@users where active limit -1")
        .is_err());
}

#[test]
fn sqlite_orders_by_explicit_direction() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let (_db, backend) = runtime.block_on(setup());
    let engine = engine(backend, 100);
    let rows = engine
        .eval::<rhai_db_interop::rhai::Array>(
            "@users::all order active desc, age asc offset 0 limit 3",
        )
        .unwrap();
    let ages: Vec<_> = rows
        .into_iter()
        .map(|row| row.cast::<Map>()["age"].as_int().unwrap())
        .collect();
    assert_eq!(ages, [18, 30, 12]);
    assert_eq!(
        engine
            .eval::<i64>("@users where active order age desc first.age")
            .unwrap(),
        30
    );
}

#[test]
fn unsafe_standalone_filters_cannot_mutate_sqlite_rows() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let (_db, backend) = runtime.block_on(setup());
    let engine = engine(backend, 100);
    let rows = || {
        engine
            .eval::<rhai_db_interop::rhai::Array>("@users::all order id")
            .unwrap()
            .into_iter()
            .map(|row| {
                let row = row.cast::<Map>();
                (
                    row["id"].as_int().unwrap(),
                    row["age"].as_int().unwrap(),
                    row["active"].as_bool().unwrap(),
                )
            })
            .collect::<Vec<_>>()
    };
    let original = rows();
    for (script, message) in [
        ("@users where true", "literal `where true` is not allowed"),
        (
            "@users where (true) count",
            "literal `where true` is not allowed",
        ),
        (
            "@users where true do update age = 99",
            "literal `where true` is not allowed",
        ),
        (
            "@users where (true) do delete",
            "literal `where true` is not allowed",
        ),
        (
            "let activ = true; @users where activ do update age = 99",
            "standalone filter `activ` must be a database field",
        ),
        (
            "const activ = true; @users where (activ) do delete",
            "standalone filter `activ` must be a database field",
        ),
    ] {
        let error = engine.eval::<Dynamic>(script).unwrap_err().to_string();
        assert!(error.contains(message), "{script}: {error}");
        assert_eq!(rows(), original, "{script}");
    }

    engine.run("@users where false do delete").unwrap();
    assert_eq!(rows(), original);
    engine
        .run("@users where active do update age = age + 1")
        .unwrap();
    assert_eq!(
        rows(),
        vec![(42, 31, true), (43, 19, true), (44, 12, false)]
    );
    engine
        .run("let minimum = 30; @users where age > minimum do update active = false")
        .unwrap();
    assert_eq!(
        rows(),
        vec![(42, 31, false), (43, 19, true), (44, 12, false)]
    );
    engine
        .run("let cond = true; @users where cond == true do update age = age + 1")
        .unwrap();
    assert_eq!(
        rows(),
        vec![(42, 32, false), (43, 20, true), (44, 13, false)]
    );
}

#[test]
fn positional_reads_use_composite_keys_as_tiebreakers() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let (db, backend) = runtime.block_on(setup());
    runtime
        .block_on(db.execute_unprepared(
            "INSERT INTO orders VALUES ('zzz', 5, 'ready'), ('aaa', 7, 'ready'), ('aaa', 3, 'ready');",
        ))
        .unwrap();
    let engine = engine(backend, 100);
    let first = engine.eval::<Map>("@orders first").unwrap();
    assert_eq!(first["account"].clone_cast::<String>(), "aaa");
    assert_eq!(first["id"].as_int().unwrap(), 3);
    let records = engine
        .eval::<rhai_db_interop::rhai::Array>("@orders order status tail 2")
        .unwrap();
    let accounts: Vec<_> = records
        .into_iter()
        .map(|record| record.cast::<Map>()["account"].clone_cast::<String>())
        .collect();
    assert_eq!(accounts, ["acme", "zzz"]);
}

#[test]
fn sqlite_dsl_insert_update_and_delete_actions() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let (_db, backend) = runtime.block_on(setup());
    let engine = engine(backend, 100);

    let draft = engine
        .eval::<Map>("@users::new => #{ id: 50, name: \"Eve\", age: 20, active: true }")
        .unwrap();
    assert_eq!(draft.len(), 4);
    assert!(engine.eval::<Map>("@users::new").unwrap().is_empty());

    engine
        .run("let t = #{ id: 51, name: \"Fay\", age: 21, active: true }; @users do insert => t")
        .unwrap();
    engine
        .run("@users do insert id = 52, name = \"Gus\", age = 22, active = false")
        .unwrap();
    engine.run("@users[42] do update => #{ age: 31 }").unwrap();
    engine
        .run("@users[43] do update age = 19, name = \"Bee\"")
        .unwrap();
    let ann = engine.eval::<Map>("@users[42]").unwrap();
    assert_eq!(ann.get("age").unwrap().as_int().unwrap(), 31);
    let bee = engine.eval::<Map>("@users[43]").unwrap();
    assert_eq!(bee.get("name").unwrap().clone_cast::<String>(), "Bee");

    engine.run("@users[51] do delete").unwrap();
    engine.run("@users where age > 20 do delete").unwrap();
    assert!(engine.eval::<Dynamic>("@users[51]").is_err());

    assert!(engine
        .run("@users where age > 0 order age do delete")
        .is_err());
    engine.run("@users::all do update active = true").unwrap();

    let ordered = engine
        .eval::<rhai_db_interop::rhai::Array>("@users::all order -age, name limit 2")
        .unwrap();
    assert_eq!(ordered.len(), 2);
    assert_eq!(
        ordered[0]
            .clone_cast::<Map>()
            .get("age")
            .unwrap()
            .as_int()
            .unwrap(),
        19
    );
    let first = engine.eval::<Map>("@users::all order age first").unwrap();
    assert_eq!(first.get("age").unwrap().as_int().unwrap(), 12);
    let last = engine.eval::<Map>("@users::all order age last").unwrap();
    assert_eq!(last.get("age").unwrap().as_int().unwrap(), 19);
    let tail = engine
        .eval::<rhai_db_interop::rhai::Array>("@users::all order age tail 2")
        .unwrap();
    let ages: Vec<_> = tail
        .iter()
        .map(|row| {
            row.clone_cast::<Map>()
                .get("age")
                .unwrap()
                .as_int()
                .unwrap()
        })
        .collect();
    assert_eq!(ages, vec![12, 19]);
    assert!(engine
        .eval::<Dynamic>("@users::all order age offset 1 last")
        .is_err());
    assert!(engine
        .eval::<Dynamic>("@users::all order age, -age")
        .is_err());
    assert_eq!(
        engine.eval::<i64>("@users where active count").unwrap(),
        engine
            .eval::<rhai_db_interop::rhai::Array>("@users where active")
            .unwrap()
            .len() as i64
    );
    assert!(engine.eval::<bool>("@users where age > 15 exists").unwrap());
    assert!(!engine.eval::<bool>("@users where age > 99 exists").unwrap());
    assert!(engine.eval::<Dynamic>("@users::all limit 1000").is_err());
    let plus = engine.eval::<Map>("@users::all order +age first").unwrap();
    assert_eq!(plus.get("age").unwrap().as_int().unwrap(), 12);
    let shorthand = engine
        .eval::<rhai_db_interop::rhai::Array>("@users order -age limit 1")
        .unwrap();
    assert_eq!(shorthand.len(), 1);
    assert!(engine.eval::<Dynamic>("@users").is_err());
    assert!(engine.run("@users do delete").is_err());
}

#[test]
fn sqlite_update_expressions_use_database_fields_atomically() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let (_db, backend) = runtime.block_on(setup());
    let engine = engine(backend, 100);

    assert_eq!(
        engine
            .eval::<i64>("let step = 2; @users[42] do update age = age + step * 2")
            .unwrap(),
        1
    );
    assert_eq!(engine.eval::<i64>("@users[42].age").unwrap(), 34);
    assert_eq!(
        engine
            .eval::<rhai_db_interop::rhai::Array>("@users where age - 4 == 30")
            .unwrap()
            .len(),
        1
    );
    assert!(engine
        .run("let age = 1; @users[42] do update age = age + 1")
        .unwrap_err()
        .to_string()
        .contains("both a model field and a Rhai variable"));
    assert!(engine
        .run("@users[42] do update age = name + 1")
        .unwrap_err()
        .to_string()
        .contains("text operands"));
    assert_eq!(
        engine
            .eval::<rhai_db_interop::rhai::Array>("@users where age / 2.0 > 14.0")
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        engine
            .eval::<rhai_db_interop::rhai::Array>("@users where -age < -25")
            .unwrap()
            .len(),
        1
    );
    for (script, count) in [
        ("@users where age / 2 == 9", 1),
        ("@users where age / 2.0 == 9.0", 1),
        ("@users where age % 5 == 4", 1),
        ("@users where age / 0 == ()", 3),
        ("let n = (); @users where age + n == ()", 3),
    ] {
        assert_eq!(
            engine
                .eval::<rhai_db_interop::rhai::Array>(script)
                .unwrap()
                .len(),
            count,
            "{script}"
        );
    }
}

#[test]
fn sqlite_compound_assignments_are_atomic_and_validate_before_writing() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let (_db, backend) = runtime.block_on(setup());
    let engine = engine(backend, 100);

    assert_eq!(
        engine
            .eval::<i64>("@users[42] do update age += 2, name += \"!\"")
            .unwrap(),
        1
    );
    assert_eq!(engine.eval::<i64>("@users[42].age").unwrap(), 32);
    assert_eq!(engine.eval::<String>("@users[42].name").unwrap(), "Ann!");
    for (script, expected) in [
        ("@users[42] do update age -= 5", 27),
        ("@users[42] do update age *= 2", 54),
        ("@users[42] do update age /= 4", 13),
        ("@users[42] do update age %= 5", 3),
        ("@users[42] do update age += age * 2", 9),
    ] {
        assert_eq!(engine.eval::<i64>(script).unwrap(), 1);
        assert_eq!(engine.eval::<i64>("@users[42].age").unwrap(), expected);
    }

    for script in [
        "@users[42] do update age += 1, missing = 2",
        "@users[42] do update age += 1, age -= 2",
        "@users[42] do update age += 1, id += 2",
        "@users[42] do update age += 1, active *= 2",
        "@users[42] do update age += \"wrong\"",
        "@users[42] do update name = \"changed\", age /= 0",
    ] {
        assert!(engine.run(script).is_err(), "{script}");
        assert_eq!(engine.eval::<i64>("@users[42].age").unwrap(), 9);
        assert_eq!(engine.eval::<String>("@users[42].name").unwrap(), "Ann!");
    }
    assert_eq!(
        engine
            .eval::<i64>("@users where active do update age += 1")
            .unwrap(),
        2
    );
    assert_eq!(
        engine
            .eval::<i64>("@users::all do update age -= 1")
            .unwrap(),
        3
    );
    assert_eq!(engine.eval::<i64>("@users[42].age").unwrap(), 9);
    assert_eq!(engine.eval::<i64>("@users[43].age").unwrap(), 18);
    assert_eq!(engine.eval::<i64>("@users[44].age").unwrap(), 11);
}

#[test]
fn sqlite_supports_more_than_four_key_components() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let (db, _) = runtime.block_on(setup());
    runtime
        .block_on(db.execute_unprepared(
            "CREATE TABLE multi_keys (k1 INTEGER NOT NULL, k2 INTEGER NOT NULL, k3 INTEGER NOT NULL, k4 INTEGER NOT NULL, k5 INTEGER NOT NULL, value INTEGER NOT NULL, PRIMARY KEY (k1, k2, k3, k4, k5));
             INSERT INTO multi_keys VALUES (1, 2, 3, 4, 5, 10);",
        ))
        .unwrap();
    let mut backend = SeaOrmBackend::new(db).unwrap();
    backend
        .register::<multi_keys::Entity>("multi_keys")
        .unwrap();
    let engine = engine(Arc::new(backend), 100);
    assert_eq!(
        engine
            .eval::<i64>("@multi_keys[1, 2, 3, 4, 5].value")
            .unwrap(),
        10
    );
    assert_eq!(
        engine
            .eval::<i64>("@multi_keys[1, 2, 3, 4, 5] do update value += 2")
            .unwrap(),
        1
    );
    assert_eq!(
        engine
            .eval::<i64>("@multi_keys[1, 2, 3, 4, 5].value")
            .unwrap(),
        12
    );
    let inserted = engine
        .eval::<Map>("@multi_keys[6, 7, 8, 9, 10] do insert value = 20")
        .unwrap();
    assert_eq!(inserted["value"].as_int().unwrap(), 20);
    assert_eq!(
        engine
            .eval::<i64>("@multi_keys[6, 7, 8, 9, 10] do delete")
            .unwrap(),
        1
    );
    assert!(engine.run("@multi_keys[6, 7, 8, 9, 10]").is_err());
}

#[test]
fn sqlite_membership_binds_arrays_and_rejects_nulls() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let (_db, backend) = runtime.block_on(setup());
    let engine = engine(backend, 100);
    for (script, count) in [
        ("@users where age in [12, 30]", 2),
        ("let ages = [12, 30]; @users where age !in ages", 1),
        ("@users where age in []", 0),
        ("@users where age !in []", 3),
        (
            "let names = [\"Ann\", \"Cal\"]; @users where name in names",
            2,
        ),
        (
            "let ages = []; for n in 0..500 { ages.push(n); } @users where age in ages",
            3,
        ),
    ] {
        assert_eq!(
            engine
                .eval::<rhai_db_interop::rhai::Array>(script)
                .unwrap()
                .len(),
            count,
            "{script}"
        );
    }
    for (script, message) in [
        ("@users where age in [12, ()]", "cannot contain"),
        (
            "let ages = [12, ()]; @users where age !in ages",
            "cannot contain",
        ),
        (
            "let ages = []; for n in 0..501 { ages.push(n); } @users where age in ages",
            "cannot exceed",
        ),
    ] {
        assert!(
            engine
                .eval::<Dynamic>(script)
                .unwrap_err()
                .to_string()
                .contains(message),
            "{script}"
        );
    }
}

#[test]
fn sqlite_string_functions_execute_on_columns() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let (_db, backend) = runtime.block_on(setup());
    let engine = engine(backend, 100);
    for (script, count) in [
        ("@users where name.starts_with(\"A\")", 1),
        ("@users where name.ends_with(\"a\")", 1),
        ("@users where name.trim == \"Ann\"", 1),
        ("@users where name.substring(1, 2) == \"An\"", 1),
        ("@users where name.replace(\"A\", \"B\") == \"Bnn\"", 1),
        ("@users where name.concat(\"!\") == \"Ann!\"", 1),
        ("@users where name + \"!\" == \"Ann!\"", 1),
        ("@users where name + \"!\" + \"?\" == \"Ann!?\"", 1),
        ("@users where email.concat(\"!\") == ()", 2),
        ("@users where lower(name) == \"ann\"", 1),
        ("@users where name.len == 3", 3),
        ("@users where email.ends_with(\"test\")", 1),
    ] {
        assert_eq!(
            engine
                .eval::<rhai_db_interop::rhai::Array>(script)
                .unwrap()
                .len(),
            count,
            "{script}"
        );
    }
}

#[test]
fn sqlite_numeric_functions_in_filters_and_updates() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let db = runtime
        .block_on(Database::connect("sqlite::memory:"))
        .unwrap();
    runtime
        .block_on(db.execute_unprepared(
            "CREATE TABLE numbers (id INTEGER PRIMARY KEY, amount REAL);
             INSERT INTO numbers VALUES (1, 2.45), (2, -2.45), (3, 0), (4, NULL);",
        ))
        .unwrap();
    let math_enabled: i64 = runtime
        .block_on(db.query_one_raw(Statement::from_string(
            DatabaseBackend::Sqlite,
            "SELECT sqlite_compileoption_used('ENABLE_MATH_FUNCTIONS') AS enabled",
        )))
        .unwrap()
        .unwrap()
        .try_get("", "enabled")
        .unwrap();
    let mut backend = SeaOrmBackend::new(db).unwrap();
    backend.register::<numbers::Entity>("numbers").unwrap();
    let engine = engine(Arc::new(backend), 100);

    for (script, count) in [
        ("@numbers where amount.round == 2.0 count", 1),
        ("@numbers where amount.round(1) == 2.5 count", 1),
        ("@numbers where round(amount, 1) == -2.5 count", 1),
        ("@numbers where amount.round(-1) == 2.0 count", 1),
        ("@numbers where amount.round(id) == 2.5 count", 1),
        (
            "let precision = (); @numbers where amount.round(precision) == () count",
            4,
        ),
        ("@numbers where amount.abs == 2.45 count", 2),
        ("@numbers where sign(amount) == -1 count", 1),
        ("@numbers where amount.sign == 0 count", 1),
        ("@numbers where amount.abs + 1.0 > 3.0 count", 2),
        ("@numbers where (amount ?? 0.0).abs == 0.0 count", 2),
        ("@numbers where amount.abs == () count", 1),
    ] {
        assert_eq!(engine.eval::<i64>(script).unwrap(), count, "{script}");
    }
    for (script, count, function) in [
        ("@numbers where amount.floor == -3.0 count", 1, "FLOOR"),
        ("@numbers where amount.ceil == -2.0 count", 1, "CEIL"),
        ("@numbers where amount.ceiling == 3.0 count", 1, "CEIL"),
        ("@numbers where amount.floor == () count", 1, "FLOOR"),
    ] {
        if math_enabled == 1 {
            assert_eq!(engine.eval::<i64>(script).unwrap(), count, "{script}");
        } else {
            let error = engine.eval::<i64>(script).unwrap_err().to_string();
            assert!(
                error.contains(&format!("no such function: {function}")),
                "{error}"
            );
        }
    }

    engine
        .run("@numbers[2] do update amount = round(abs(amount), 1)")
        .unwrap();
    assert_eq!(engine.eval::<f64>("@numbers[2].amount").unwrap(), 2.5);
    for (script, message) in [
        (
            "@numbers[1] do update amount = abs(id == 1)",
            "numeric operands",
        ),
        (
            "@numbers[1] do update amount = amount.round(1.5)",
            "round precision requires an integer",
        ),
        (
            "@numbers[1] do update amount = amount.round(amount)",
            "round precision requires an integer",
        ),
    ] {
        let error = engine.run(script).unwrap_err().to_string();
        assert!(error.contains(message), "{script}: {error}");
        assert_eq!(engine.eval::<f64>("@numbers[1].amount").unwrap(), 2.45);
    }
}

#[test]
fn disconnected_pool_returns_an_error_without_panicking() {
    let mut backend = SeaOrmBackend::new(DatabaseConnection::default()).unwrap();
    backend.register::<users::Entity>("users").unwrap();
    let engine = engine(Arc::new(backend), 100);
    for script in ["@users[42]", "@users[42] do update age = age + 1"] {
        assert!(engine
            .eval::<Dynamic>(script)
            .unwrap_err()
            .to_string()
            .contains("disconnected"));
    }
}

#[test]
fn sqlite_mutation_contract_insert_update_and_delete() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let (_db, backend) = runtime.block_on(setup());

    let mut values = Map::new();
    values.insert("id".into(), Dynamic::from(45_i64));
    values.insert("name".into(), Dynamic::from("Dee"));
    values.insert("age".into(), Dynamic::from(25_i64));
    values.insert("active".into(), Dynamic::from(true));
    values.insert("email".into(), Dynamic::UNIT);
    let inserted = backend
        .mutate(
            "users",
            Mutation::Insert {
                key: Some(vec![Dynamic::from(45_i64)]),
                values,
            },
        )
        .unwrap();
    assert!(matches!(inserted, MutationResult::Record(ref record)
        if record.get("name").is_some_and(|value| value.clone_cast::<String>() == "Dee")));

    let updated = backend
        .mutate(
            "users",
            Mutation::Update {
                target: Some(rhai_db_interop::db::Read::Key(vec![Dynamic::from(45_i64)])),
                assignments: vec![Assignment {
                    field: "age".into(),
                    op: AssignmentOp::Add,
                    value: Condition::Value(Dynamic::from(5_i64)),
                }],
                all: false,
            },
        )
        .unwrap();
    assert!(matches!(updated, MutationResult::Count(1)));

    let deleted = backend
        .mutate(
            "users",
            Mutation::Delete {
                target: Some(rhai_db_interop::db::Read::Key(vec![Dynamic::from(45_i64)])),
                all: false,
            },
        )
        .unwrap();
    assert!(matches!(deleted, MutationResult::Count(1)));

    assert!(backend
        .mutate(
            "users",
            Mutation::Update {
                target: None,
                assignments: vec![Assignment {
                    field: "active".into(),
                    op: AssignmentOp::Set,
                    value: Condition::Value(Dynamic::from(false)),
                }],
                all: false,
            },
        )
        .is_err());
}

#[test]
fn sqlite_mutations_reject_ordering_limit_and_offset() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let (_db, backend) = runtime.block_on(setup());

    for selection in [
        Selection {
            condition: Condition::Field("active".into()),
            order: vec![SortKey {
                field: "age".into(),
                direction: SortDirection::Desc,
            }],
            offset: None,
            limit: None,
        },
        Selection {
            condition: Condition::Field("active".into()),
            order: Vec::new(),
            offset: None,
            limit: Some(1),
        },
        Selection {
            condition: Condition::Field("active".into()),
            order: Vec::new(),
            offset: Some(1),
            limit: None,
        },
    ] {
        assert!(backend
            .mutate(
                "users",
                Mutation::Delete {
                    target: Some(Read::Selection(selection)),
                    all: false,
                },
            )
            .unwrap_err()
            .to_string()
            .contains("ordered or limited writes are unsupported"));
    }

    let records = backend
        .read("users", Read::Filter(Condition::Field("active".into())), 10)
        .unwrap();
    assert!(
        matches!(records, rhai_db_interop::db::ReadResult::Records(records) if records.len() == 2)
    );
}

#[test]
fn sqlite_reads_with_an_application_pool() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let (db, backend) = runtime.block_on(setup());
    let engine = engine(backend, 100);

    assert_eq!(engine.eval::<String>("@users[42].name").unwrap(), "Ann");
    assert_eq!(
        engine
            .eval::<String>("@orders[\"acme\", 42].status")
            .unwrap(),
        "ready"
    );
    assert!(engine
        .eval::<Dynamic>("@users[999]")
        .unwrap_err()
        .to_string()
        .contains("not found"));
    for script in [
        "@users[2147483648]",
        "@users[-2147483649]",
        "@users[\"42\"]",
        "@users[()]",
        "@orders[\"acme\"]",
        "@orders.acme[42]",
        "@users",
        "@users[42,]",
        "let age = 18; @users where age > 10",
    ] {
        assert!(engine.eval::<Dynamic>(script).is_err(), "{script}");
    }
    assert!(engine
        .eval::<Dynamic>("@blobs[1]")
        .unwrap_err()
        .to_string()
        .contains("unsupported SeaORM result type"));
    let records = engine
        .eval::<rhai_db_interop::rhai::Array>(
            "let minimum = 17; @users where active && age > minimum",
        )
        .unwrap();
    assert_eq!(records.len(), 2);
    let record = records[0].clone_cast::<Map>();
    assert!(record.contains_key("name"));

    // A literal unit equality is IS NULL; a captured unit compared to a
    // column is a bound NULL. Entirely column-free comparisons run in Rhai.
    assert_eq!(
        engine
            .eval::<rhai_db_interop::rhai::Array>("@users where email == ()")
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        engine
            .eval::<rhai_db_interop::rhai::Array>("let value = (); @users where email == value")
            .unwrap()
            .len(),
        0
    );
    for (script, count) in [
        ("@users where email != ()", 1),
        ("@users where () != email", 1),
        ("let value = (); @users where email != value", 0),
        (
            "@users where email != () && email in [\"bea@example.test\"]",
            1,
        ),
    ] {
        assert_eq!(
            engine
                .eval::<rhai_db_interop::rhai::Array>(script)
                .unwrap()
                .len(),
            count,
            "{script}"
        );
    }
    assert_eq!(
        engine
            .eval::<rhai_db_interop::rhai::Array>("let a = (); let b = (); @users where a == b")
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        engine
            .eval::<rhai_db_interop::rhai::Array>(
                "@users where (email ?? \"unknown\") == \"unknown\""
            )
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        engine
            .eval::<rhai_db_interop::rhai::Array>(
                "let value = (); @users where (age ?? value) > 10",
            )
            .unwrap()
            .len(),
        3
    );
    runtime
        .block_on(async {
            tokio::time::timeout(std::time::Duration::from_secs(5), db.close()).await
        })
        .expect("pool close timed out")
        .unwrap();
    assert!(engine.eval::<Dynamic>("@users[42]").is_err());
}

#[test]
fn sqlite_filter_cap_errors_instead_of_truncating() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let (_db, backend) = runtime.block_on(setup());
    let one = engine(backend.clone(), 1);
    assert_eq!(
        one.eval::<rhai_db_interop::rhai::Array>("@users where age == 30")
            .unwrap()
            .len(),
        1
    );
    assert!(one
        .eval::<Dynamic>("@users where active")
        .unwrap_err()
        .to_string()
        .contains("array limit"));
    let zero = engine(backend, 0);
    assert!(zero
        .eval::<rhai_db_interop::rhai::Array>("@users where age == 0")
        .unwrap()
        .is_empty());
    assert!(zero.eval::<Dynamic>("@users where age == 30").is_err());
}

#[test]
fn sqlite_default_cap_allows_100_and_rejects_101() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let (db, backend) = runtime.block_on(setup());
    runtime
        .block_on(db.execute_unprepared(
            "WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 101)
             INSERT INTO users SELECT 1000 + n, 'test', n, 1, NULL FROM seq;",
        ))
        .unwrap();
    let mut engine = Engine::new();
    db::register(&mut engine, backend).unwrap();
    // The limit itself succeeds; one additional row must report overflow.
    assert_eq!(
        engine
            .eval::<rhai_db_interop::rhai::Array>("@users where age <= 100 && id >= 1000")
            .unwrap()
            .len(),
        100
    );
    assert!(engine
        .eval::<Dynamic>("@users where id >= 1000")
        .unwrap_err()
        .to_string()
        .contains("array limit"));
}

#[test]
fn sqlite_string_containment_uses_like_and_escapes_wildcards() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let (db, backend) = runtime.block_on(setup());
    runtime
        .block_on(db.execute_unprepared(
            "INSERT INTO users VALUES (50, 'A%_!', 20, 1, NULL), (51, 'AXY!', 20, 1, NULL);",
        ))
        .unwrap();
    let engine = engine(backend, 100);
    for script in [
        "@users where \"%\" in name",
        "@users where \"_\" in name",
        "@users where name.contains(\"%_!\")",
        "let needle = \"%\"; @users where needle in name",
    ] {
        let records = engine.eval::<rhai_db_interop::rhai::Array>(script).unwrap();
        assert_eq!(records.len(), 1, "{script}");
        assert_eq!(records[0].clone_cast::<Map>()["id"].as_int().unwrap(), 50);
    }
    // Raw patterns retain both wildcards; substring searches above do not.
    for (script, count) in [
        ("@users where name like \"A%_!\"", 2),
        ("let pattern = \"A%_!\"; @users where name like pattern", 2),
        ("@users where name like \"An_\" && active", 1),
        ("@users where !(name like \"A%\")", 2),
        ("@users where email like \"%\"", 1),
        ("@users where name like ()", 0),
        ("let pattern = (); @users where name like pattern", 0),
        ("@users where name like \"Ann%' OR 1=1 --\"", 0),
    ] {
        let records = engine.eval::<rhai_db_interop::rhai::Array>(script).unwrap();
        assert_eq!(records.len(), count, "{script}");
    }
    // SQLite's default LIKE is ASCII case-insensitive, unlike Rhai contains.
    assert_eq!(
        engine
            .eval::<rhai_db_interop::rhai::Array>("@users where \"a\" in name")
            .unwrap()
            .len(),
        5
    );
    assert_eq!(
        engine
            .eval::<rhai_db_interop::rhai::Array>("@users where \"%\" !in name")
            .unwrap()
            .len(),
        4
    );
    assert_eq!(
        engine
            .eval::<rhai_db_interop::rhai::Array>("@users where \"x\" !in email")
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        engine
            .eval::<rhai_db_interop::rhai::Array>("let needle = (); @users where needle !in name")
            .unwrap()
            .len(),
        0
    );
    assert!(engine
        .eval::<Dynamic>("@users where name in email")
        .unwrap_err()
        .to_string()
        .contains("captured search value"));
    for script in [
        "@users where 42 in name",
        "@users where \"a\" in age",
        "@users where name.contains(42)",
        "@users where name like 42",
        "@users where age like \"1%\"",
        "@users where name like email",
        "@users where name like",
    ] {
        assert!(engine.eval::<Dynamic>(script).is_err(), "{script}");
    }
}

#[test]
fn pool_closes_after_the_last_console_is_dropped() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let (db, backend) = runtime.block_on(setup());
    let engine = engine(backend, 100);
    assert_eq!(engine.eval::<String>("@users[42].name").unwrap(), "Ann");
    drop(engine);
    runtime
        .block_on(async {
            tokio::time::timeout(std::time::Duration::from_secs(5), db.close()).await
        })
        .expect("pool close timed out")
        .unwrap();
}

#[test]
fn engine_script_uses_the_registered_pool() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let (_db, backend) = runtime.block_on(setup());
    let mut script = tempfile::Builder::new().suffix(".rhai").tempfile().unwrap();
    writeln!(
        script,
        "if @users[42].name != \"Ann\" {{ throw \"lookup failed\"; }}"
    )
    .unwrap();
    writeln!(
        script,
        "if (@users where active).len() != 2 {{ throw \"filter failed\"; }}"
    )
    .unwrap();
    engine(backend, 100)
        .run_file(script.path().to_owned())
        .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn sqlite_pool_works_from_a_blocking_console_thread() {
    let (_db, backend) = setup().await;
    // The runtime remains free to drive the application pool while Rhai blocks.
    let result = tokio::task::spawn_blocking(move || {
        let engine = engine(backend, 100);
        engine.eval::<String>("@users[42].name")
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(result, "Ann");
}
