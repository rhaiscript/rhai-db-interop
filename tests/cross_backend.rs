use std::io::Write;
use std::sync::{Arc, Barrier};
use std::time::{SystemTime, UNIX_EPOCH};

use rhai_db_interop::rhai::{Array, Dynamic, Engine, Map};
use rhai_db_interop::{self as db, sea_orm::SeaOrmBackend};
use sea_orm::{
    ConnectOptions, ConnectionTrait, Database, DatabaseConnection, EntityTrait, QueryOrder,
};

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

mod blobs {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "blobs")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: i32,
        pub payload: Option<Vec<u8>>,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

async fn populate(db: &DatabaseConnection, float_type: &str, binary_type: &str) {
    for sql in [
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, age INTEGER NOT NULL CHECK (age >= 0), active BOOLEAN NOT NULL, email TEXT DEFAULT 'default@example.test')".to_owned(),
        "INSERT INTO users VALUES (42, 'Ann', 30, TRUE, NULL), (43, 'Bea', 18, TRUE, 'bea@example.test'), (44, 'Cal', 12, FALSE, NULL), (45, 'A%_!', 20, TRUE, NULL)".to_owned(),
        "CREATE TABLE orders (account TEXT NOT NULL, id INTEGER NOT NULL, status TEXT NOT NULL, PRIMARY KEY (account, id))".to_owned(),
        "INSERT INTO orders VALUES ('acme', 1, 'ready'), ('acme', 2, 'pending'), ('beta', 1, 'ready')".to_owned(),
        format!("CREATE TABLE numbers (id INTEGER PRIMARY KEY, amount {float_type})"),
        "INSERT INTO numbers VALUES (1, 2.45), (2, -2.45), (3, 0), (4, NULL)".to_owned(),
        format!("CREATE TABLE blobs (id INTEGER PRIMARY KEY, payload {binary_type})"),
    ] {
        db.execute_unprepared(&sql).await.unwrap();
    }
}

fn exercise_write_state(runtime: &tokio::runtime::Runtime, db: &DatabaseConnection) {
    let mut backend = SeaOrmBackend::new(db.clone()).unwrap();
    backend.register::<users::Entity>("users").unwrap();
    let mut engine = Engine::new();
    db::register(&mut engine, Arc::new(backend)).unwrap();
    let snapshot = || {
        runtime
            .block_on(
                users::Entity::find()
                    .order_by_asc(users::Column::Id)
                    .all(db),
            )
            .unwrap()
    };
    let original = snapshot();
    runtime
        .block_on(db.execute_unprepared(
            "INSERT INTO users VALUES (60, 'Alpha', 10, TRUE, NULL), \
             (61, 'Beta', 20, FALSE, 'beta@example.test'), \
             (62, 'Gamma', 30, TRUE, NULL)",
        ))
        .unwrap();
    let mut expected = snapshot();
    for (script, message) in [
        (
            "@users where id >= 60 do update age = age - 15",
            Some("CHECK"),
        ),
        (
            "@users[60] do insert name = \"duplicate\", age = 1, active = true",
            None,
        ),
        (
            "@users where id >= 60 do update => #{ age: 99, missing: 1 }",
            Some("missing"),
        ),
        ("@users where id >= 60 do update => #{}", Some("assignment")),
        ("@users where id >= 60 do delete limit 1", None),
    ] {
        let error = engine.run(script).unwrap_err().to_string();
        if let Some(message) = message {
            assert!(
                error.to_uppercase().contains(&message.to_uppercase()),
                "{script}: {error}"
            );
        }
        assert_eq!(snapshot(), expected, "{script}");
    }

    assert_eq!(
        engine
            .eval::<i64>("@users where id >= 60 && active do update age += 2, name = name + \"!\"")
            .unwrap(),
        2
    );
    for row in &mut expected {
        if row.id >= 60 && row.active {
            row.age += 2;
            row.name.push('!');
        }
    }
    assert_eq!(snapshot(), expected);

    assert_eq!(
        engine
            .eval::<i64>("@users where id >= 60 && email == () && age > 15 do delete")
            .unwrap(),
        1
    );
    expected.retain(|row| row.id != 62);
    assert_eq!(snapshot(), expected);

    for script in [
        "@users where id == 999 do update age = 99",
        "@users where id == 999 do delete",
        "@users where id in [] do update age = 99",
        "@users where id in [] do delete",
    ] {
        assert_eq!(engine.eval::<i64>(script).unwrap(), 0, "{script}");
        assert_eq!(snapshot(), expected, "{script}");
    }
    assert_eq!(
        engine
            .eval::<i64>("@users where id >= 60 do delete")
            .unwrap(),
        2
    );
    assert_eq!(snapshot(), original);
}

fn exercise_mutation_guard(runtime: &tokio::runtime::Runtime, db: &DatabaseConnection) {
    let mut backend = SeaOrmBackend::new(db.clone()).unwrap();
    backend.register::<users::Entity>("users").unwrap();
    let backend = Arc::new(backend);
    let mut engine = Engine::new();
    db::register_read_only_with_limit(&mut engine, backend, 2).unwrap();
    let snapshot = || {
        runtime
            .block_on(
                users::Entity::find()
                    .order_by_asc(users::Column::Id)
                    .all(db),
            )
            .unwrap()
    };
    let original = snapshot();
    assert_eq!(engine.eval::<String>("@users[42].name").unwrap(), "Ann");
    engine.run("@users::new").unwrap();
    assert!(engine.run("@users where active").is_err());
    for script in [
        "@users[50] do insert name = \"Eve\", age = 20, active = true",
        "@users[42] do update age = 99",
        "@users where active do delete",
        "@users::all do delete",
    ] {
        let error = engine.run(script).unwrap_err().to_string();
        assert!(error.contains("database is read-only"), "{script}: {error}");
        assert_eq!(snapshot(), original, "{script}");
    }
}

fn exercise_read_state(runtime: &tokio::runtime::Runtime, db: &DatabaseConnection) {
    runtime
        .block_on(db.execute_unprepared(
            "INSERT INTO users VALUES (60, 'O''Reilly', 18, TRUE, NULL), \
             (61, 'Another', 18, FALSE, 'other@example.test')",
        ))
        .unwrap();
    let rows = runtime
        .block_on(
            users::Entity::find()
                .order_by_asc(users::Column::Id)
                .all(db),
        )
        .unwrap();
    let expected = |predicate: &dyn Fn(&users::Model) -> bool| {
        rows.iter()
            .filter(|row| predicate(row))
            .map(|row| i64::from(row.id))
            .collect::<Vec<_>>()
    };
    let mut backend = SeaOrmBackend::new(db.clone()).unwrap();
    backend.register::<users::Entity>("users").unwrap();
    let mut engine = Engine::new();
    db::register(&mut engine, Arc::new(backend)).unwrap();
    let ids = |script: &str| {
        engine
            .eval::<Array>(script)
            .unwrap()
            .into_iter()
            .map(|row| row.cast::<Map>()["id"].as_int().unwrap())
            .collect::<Vec<_>>()
    };

    for (script, expected) in [
        (
            "@users where email == () || age < 20 order id",
            expected(&|row| row.email.is_none() || row.age < 20),
        ),
        (
            "@users where age >= 18 && age <= 20 || id == 44 order id",
            expected(&|row| (18..=20).contains(&row.age) || row.id == 44),
        ),
        (
            "@users where !(age < 20 || active == false) order id",
            expected(&|row| row.age >= 20 && row.active),
        ),
        (
            "@users where email != \"bea@example.test\" order id",
            expected(&|row| {
                row.email
                    .as_deref()
                    .is_some_and(|email| email != "bea@example.test")
            }),
        ),
        (
            "@users where age in [18, 30, 30] order id",
            expected(&|row| [18, 30].contains(&row.age)),
        ),
        (
            "let needle = \"O'Reilly\"; @users where name == needle order id",
            expected(&|row| row.name == "O'Reilly"),
        ),
        (
            "let needle = \"' OR 1=1 --\"; @users where name == needle order id",
            Vec::new(),
        ),
    ] {
        assert_eq!(ids(script), expected, "{script}");
    }

    assert_eq!(
        ids("@users where age == 18 order age offset 1 limit 2"),
        [60, 61]
    );
    assert!(ids("@users::all order age limit 0").is_empty());
    assert!(ids("@users::all order age tail 0").is_empty());
    assert!(ids("@users::all order age offset 99").is_empty());
    assert!(engine
        .eval::<Dynamic>("@users where id == 999 first")
        .unwrap()
        .is_unit());
    assert!(!engine
        .eval::<bool>("@users where id == 999 exists")
        .unwrap());
}

fn exercise_script_state(runtime: &tokio::runtime::Runtime, db: &DatabaseConnection) {
    let snapshot = || {
        runtime
            .block_on(
                users::Entity::find()
                    .order_by_asc(users::Column::Id)
                    .all(db),
            )
            .unwrap()
    };
    let mut backend = SeaOrmBackend::new(db.clone()).unwrap();
    backend.register::<users::Entity>("users").unwrap();
    let backend = Arc::new(backend);
    let mut expected = snapshot();
    let mut script = tempfile::Builder::new().suffix(".rhai").tempfile().unwrap();
    writeln!(script, "@users[42] do update age += 2;").unwrap();
    writeln!(script, "@users where id == 44 do delete;").unwrap();
    let mut engine = Engine::new();
    db::register(&mut engine, backend).unwrap();
    engine.run_file(script.path().to_owned()).unwrap();
    expected.iter_mut().find(|row| row.id == 42).unwrap().age += 2;
    expected.retain(|row| row.id != 44);
    assert_eq!(snapshot(), expected);
}

fn exercise_post_insert_failure(
    runtime: &tokio::runtime::Runtime,
    db: &DatabaseConnection,
    postgres: bool,
) {
    let sql = if postgres {
        "CREATE FUNCTION move_inserted_user() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN UPDATE users SET id = NEW.id + 100 WHERE id = NEW.id; RETURN NULL; END $$; \
         CREATE TRIGGER move_inserted_user AFTER INSERT ON users \
         FOR EACH ROW EXECUTE FUNCTION move_inserted_user()"
    } else {
        "CREATE TRIGGER move_inserted_user AFTER INSERT ON users BEGIN \
         UPDATE users SET id = NEW.id + 100 WHERE id = NEW.id; END"
    };
    runtime.block_on(db.execute_unprepared(sql)).unwrap();
    let mut backend = SeaOrmBackend::new(db.clone()).unwrap();
    backend.register::<users::Entity>("users").unwrap();
    let mut engine = Engine::new();
    db::register(&mut engine, Arc::new(backend)).unwrap();

    let error = engine
        .run("@users[70] do insert name = \"inserted\", age = 20, active = true")
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("inserted record could not be read"),
        "{error}"
    );
    let inserted = runtime
        .block_on(users::Entity::find_by_id(170).one(db))
        .unwrap()
        .expect("the insert committed despite the reported read error");
    assert_eq!(inserted.name, "inserted");
    assert!(runtime
        .block_on(users::Entity::find_by_id(70).one(db))
        .unwrap()
        .is_none());
}

fn exercise_foreign_key_failure(runtime: &tokio::runtime::Runtime, db: &DatabaseConnection) {
    runtime
        .block_on(db.execute_unprepared(
            if db.get_database_backend() == sea_orm::DatabaseBackend::MySql {
                "CREATE TABLE user_refs (user_id INTEGER NOT NULL, FOREIGN KEY (user_id) REFERENCES users(id))"
            } else {
                "CREATE TABLE user_refs (user_id INTEGER NOT NULL REFERENCES users(id))"
            },
        ))
        .unwrap();
    runtime
        .block_on(db.execute_unprepared("INSERT INTO user_refs VALUES (43)"))
        .unwrap();
    let snapshot = || {
        runtime
            .block_on(
                users::Entity::find()
                    .order_by_asc(users::Column::Id)
                    .all(db),
            )
            .unwrap()
    };
    let original = snapshot();
    let mut backend = SeaOrmBackend::new(db.clone()).unwrap();
    backend.register::<users::Entity>("users").unwrap();
    let mut engine = Engine::new();
    db::register(&mut engine, Arc::new(backend)).unwrap();
    let error = engine
        .run("@users where id == 42 || id == 43 do delete")
        .unwrap_err()
        .to_string();
    assert!(error.to_lowercase().contains("foreign key"), "{error}");
    assert_eq!(snapshot(), original);
}

fn exercise_concurrent_updates(runtime: &tokio::runtime::Runtime, db: &DatabaseConnection) {
    let mut backend = SeaOrmBackend::new(db.clone()).unwrap();
    backend.register::<users::Entity>("users").unwrap();
    let backend = Arc::new(backend);
    let barrier = Arc::new(Barrier::new(8));
    std::thread::scope(|scope| {
        for _ in 0..4 {
            let backend = backend.clone();
            let barrier = barrier.clone();
            scope.spawn(move || {
                let mut engine = Engine::new();
                db::register(&mut engine, backend).unwrap();
                barrier.wait();
                for _ in 0..10 {
                    assert_eq!(
                        engine.eval::<i64>("@users[42] do update age += 1").unwrap(),
                        1
                    );
                }
            });
        }
        for _ in 0..4 {
            let db = db.clone();
            let barrier = barrier.clone();
            scope.spawn(move || {
                barrier.wait();
                for _ in 0..10 {
                    let result = runtime
                        .block_on(
                            db.execute_unprepared("UPDATE users SET age = age + 1 WHERE id = 42"),
                        )
                        .unwrap();
                    assert_eq!(result.rows_affected(), 1);
                }
            });
        }
    });
    let row = runtime
        .block_on(users::Entity::find_by_id(42).one(db))
        .unwrap()
        .unwrap();
    assert_eq!(row.age, 110);
}

fn exercise(db: DatabaseConnection, postgres: bool) {
    let is_mysql = db.get_database_backend() == sea_orm::DatabaseBackend::MySql;
    let mut backend = SeaOrmBackend::new(db.clone()).unwrap();
    backend.register::<users::Entity>("users").unwrap();
    backend.register::<numbers::Entity>("numbers").unwrap();
    backend.register::<orders::Entity>("orders").unwrap();
    backend.register::<blobs::Entity>("blobs").unwrap();
    let backend = Arc::new(backend);
    let mut engine = Engine::new();
    db::register(&mut engine, backend.clone()).unwrap();

    assert_eq!(
        engine
            .eval::<String>("@orders[\"acme\", 1].status")
            .unwrap(),
        "ready"
    );
    for script in [
        "@users[2147483648]",
        "@users[\"42\"]",
        "@users[()]",
        "@orders[\"acme\"]",
        "@orders[\"acme\", 999]",
    ] {
        assert!(engine.eval::<Dynamic>(script).is_err(), "{script}");
    }
    let ids = |script: &str| {
        engine
            .eval::<Array>(script)
            .unwrap()
            .into_iter()
            .map(|row| row.cast::<Map>()["id"].as_int().unwrap())
            .collect::<Vec<_>>()
    };
    assert_eq!(ids("@users::all order age offset 1 limit 2"), [43, 45]);
    assert_eq!(ids("@users::all order age tail 2"), [45, 42]);
    assert_eq!(
        engine.eval::<i64>("@users::all order age last.id").unwrap(),
        42
    );
    assert!(engine
        .eval::<bool>("@users where age == 18 exists")
        .unwrap());
    assert!(!engine
        .eval::<bool>("@users where age == 99 exists")
        .unwrap());
    let mut limited = Engine::new();
    db::register_with_limit(&mut limited, backend, 2).unwrap();
    assert_eq!(
        limited
            .eval::<Array>("@users where age < 20")
            .unwrap()
            .len(),
        2
    );
    assert!(limited
        .eval::<Dynamic>("@users where active")
        .unwrap_err()
        .to_string()
        .contains("array limit"));
    assert!(limited.eval::<Dynamic>("@users::all limit 3").is_err());

    let rows = || {
        engine
            .eval::<Array>("@users::all order id")
            .unwrap()
            .into_iter()
            .map(|row| {
                let row = row.cast::<Map>();
                (
                    row["id"].as_int().unwrap(),
                    row["name"].clone_cast::<String>(),
                    row["age"].as_int().unwrap(),
                    row["active"].as_bool().unwrap(),
                    row["email"].clone().try_cast::<String>(),
                )
            })
            .collect::<Vec<_>>()
    };
    let original = rows();
    for script in [
        "@users where true do update age = 99",
        "@users where (true) do delete",
        "@users where active order age do delete",
        "@users[42] do update age = 99, missing = 1",
        "@users[42] do update age = 99, id = 100",
        "@users[42] do update age = 99, age = 98",
        "@users[42] do update age = 99, active = 1",
        "@users[42] do update name = \"bad\", age = 2147483648",
        "@users[42] do update name = \"bad\", age = -1",
        "@users[42] do update name = \"bad\", age = ()",
        "@users::all do update age = age - 15",
        "@users[()] do update age = 99",
        "@users[()] do delete",
        "@users[50] do insert id = 51, name = \"bad\", age = 20, active = true",
        "@users[50] do insert => #{ id: 50, name: \"bad\", age: 20, active: true }",
    ] {
        assert!(engine.run(script).is_err(), "{script}");
        assert_eq!(rows(), original, "{script}");
    }
    assert_eq!(
        engine.eval::<i64>("@users[42] do update age = 30").unwrap(),
        1
    );
    assert_eq!(
        engine
            .eval::<i64>("@users[999] do update age = 30")
            .unwrap(),
        0
    );
    assert_eq!(rows(), original);
    let error = engine
        .run("@blobs[1] do insert => #{}")
        .unwrap_err()
        .to_string();
    assert!(error.contains("unsupported"), "{error}");
    assert_eq!(engine.eval::<i64>("@blobs::all count").unwrap(), 0);

    for (script, expected) in [
        ("@users where active count", 3),
        ("@users where age in [12, 30] count", 2),
        ("@users where age !in [12, 30] count", 2),
        ("@users where age in [] count", 0),
        ("@users where age !in [] count", 4),
        ("@users where email == () count", 3),
        ("@users where email != () count", 1),
        ("let n = (); @users where email == n count", 0),
        ("@users where age + 2 > 30 count", 1),
        ("@users where age / 2 == 9 count", 1),
        ("@users where age / 2.0 == 9.0 count", 1),
        ("@users where age % 5 == 2 count", 1),
        ("@users where name.starts_with(\"A\") count", 2),
        ("@users where name.ends_with(\"a\") count", 1),
        ("@users where name.contains(\"%_!\") count", 1),
        ("@users where name like \"A%\" count", 2),
        ("@users where name ilike \"a%\" count", 2),
        ("@users where name ilike () count", 0),
        ("@users where name.trim == \"Ann\" count", 1),
        ("@users where name.substring(1, 2) == \"An\" count", 1),
        (
            "let n = 2; @users where substring(name, 1, n) == \"An\" count",
            1,
        ),
        ("@users where name.substring(age) == \"\" count", 4),
        (
            "@users where name.replace(\"A\", \"B\") == \"Bnn\" count",
            1,
        ),
        ("@users where name + \"!\" == \"Ann!\" count", 1),
        ("@users where email.concat(\"!\") == () count", 3),
        ("@users where lower(name) == \"ann\" count", 1),
        ("@users where name.len == 3 count", 3),
        ("@numbers where amount.round(1) == 2.5 count", 1),
        ("@numbers where amount.round(id) == 2.5 count", 1),
        ("let n = (); @numbers where amount.round(n) == () count", 4),
        ("@numbers where amount.abs == 2.45 count", 2),
        ("@numbers where sign(amount) == -1 count", 1),
        ("@numbers where (amount ?? 0.0).abs == 0.0 count", 2),
        (
            "@users where (if age >= 18 { \"adult\" } else { \"minor\" }) == \"adult\" count",
            3,
        ),
        (
            "@users where (if age > 25 { 3 } else if age > 15 { 2 } else { 1 }) == 2 count",
            2,
        ),
        ("@users where (if age > 25 { 1 }) == 1 count", 1),
        ("@users where (if true { age } else { 0 }) == 30 count", 1),
        (
            "@users where (if false { 1 } else if age > 25 { 2 }) == 2 count",
            1,
        ),
        ("@users where (() ?? age) == 30 count", 1),
        ("@users where (5 ?? age) == 5 count", 4),
        ("@users where (if age > 25 { 1 }) == () count", 3),
        (
            "let big = 25; @users where (if age > big { \"x\" } else { name }) == \"Bea\" count",
            1,
        ),
    ] {
        assert_eq!(engine.eval::<i64>(script).unwrap(), expected, "{script}");
    }
    for script in [
        "@users where age in [12, ()]",
        "@users where age like \"1%\"",
        "@users where name.contains(42)",
        "@numbers where amount.round(1.5) == 2.5",
    ] {
        assert!(engine.run(script).is_err(), "{script}");
    }

    let expected = if postgres { 3 } else { 1 };
    assert_eq!(
        engine
            .eval::<i64>("@numbers where amount.round(-1) == 0.0 count")
            .unwrap(),
        expected
    );
    if postgres {
        for (script, expected) in [
            ("@numbers where amount.floor == -3.0 count", 1),
            ("@numbers where amount.ceil == -2.0 count", 1),
            ("@numbers where amount.ceiling == 3.0 count", 1),
        ] {
            assert_eq!(engine.eval::<i64>(script).unwrap(), expected, "{script}");
        }
    }

    let row = engine
        .eval::<Map>("@users where active order age desc first")
        .unwrap();
    assert_eq!(row["id"].as_int().unwrap(), 42);
    let inserted = engine
        .eval::<Map>("@users[50] do insert name = \"Eve\", age = 20, active = true")
        .unwrap();
    assert_eq!(inserted["name"].clone_cast::<String>(), "Eve");
    assert_eq!(
        inserted["email"].clone_cast::<String>(),
        "default@example.test"
    );
    let inserted = engine
        .eval::<Map>(
            "@users[51] do insert name = \"O'Reilly %_!\", age = 21, active = false, email = ()",
        )
        .unwrap();
    assert!(inserted["email"].is_unit());
    assert_eq!(
        engine.eval::<String>("@users[51].name").unwrap(),
        "O'Reilly %_!"
    );
    assert_eq!(
        engine
            .eval::<i64>("@users where name == \"O'Reilly %_!\" count")
            .unwrap(),
        1
    );
    assert_eq!(engine.eval::<i64>("@users[51] do delete").unwrap(), 1);
    let inserted = engine
        .eval::<Map>("@orders[\"beta\", 2] do insert status = \"new\"")
        .unwrap();
    assert_eq!(inserted["status"].clone_cast::<String>(), "new");
    assert_eq!(
        engine
            .eval::<i64>("@orders[\"beta\", 2] do update status = \"done\"")
            .unwrap(),
        1
    );
    assert_eq!(
        engine
            .eval::<String>("@orders[\"beta\", 2].status")
            .unwrap(),
        "done"
    );
    assert_eq!(
        engine
            .eval::<i64>("@orders[\"beta\", 2] do delete")
            .unwrap(),
        1
    );
    assert_eq!(
        engine
            .eval::<i64>("@users[42] do update age += 2, name += \"!\"")
            .unwrap(),
        1
    );
    assert_eq!(engine.eval::<i64>("@users[42].age").unwrap(), 32);
    assert_eq!(engine.eval::<String>("@users[42].name").unwrap(), "Ann!");
    assert!(engine
        .run("@users[42] do update name = \"bad\", age += \"wrong\"")
        .is_err());
    assert_eq!(engine.eval::<String>("@users[42].name").unwrap(), "Ann!");
    assert_eq!(engine.eval::<i64>("@users[42].age").unwrap(), 32);
    for script in [
        "@users[42] do insert name = \"duplicate\", age = 1, active = true",
        "@users[42] do update name = \"bad\", age = age / 0",
    ] {
        assert!(engine.run(script).is_err(), "{script}");
        assert_eq!(engine.eval::<String>("@users[42].name").unwrap(), "Ann!");
        assert_eq!(engine.eval::<i64>("@users[42].age").unwrap(), 32);
    }
    for (script, expected) in [
        ("@users[42] do update age -= 5", 27),
        ("@users[42] do update age *= 2", 54),
        ("@users[42] do update age /= 4", 13),
        ("@users[42] do update age %= 5", 3),
    ] {
        assert_eq!(engine.eval::<i64>(script).unwrap(), 1);
        assert_eq!(engine.eval::<i64>("@users[42].age").unwrap(), expected);
    }
    assert_eq!(
        engine
            .eval::<i64>("@users where active do update age += 1")
            .unwrap(),
        4
    );
    // MySQL takes a 64-bit start.
    if postgres && !is_mysql {
        assert!(engine
            .run("@users where name.substring(2147483648) == \"\"")
            .is_err());
    }
    assert_eq!(engine.eval::<i64>("@users[50] do delete").unwrap(), 1);
    assert!(engine.eval::<Dynamic>("@users[50]").is_err());

    engine
        .run("@numbers[2] do update amount = round(abs(amount), 1)")
        .unwrap();
    assert_eq!(engine.eval::<f64>("@numbers[2].amount").unwrap(), 2.5);
    let result = engine.run("@numbers[1] do update amount = amount / 0");
    if postgres {
        assert!(result.is_err());
        assert_eq!(engine.eval::<f64>("@numbers[1].amount").unwrap(), 2.45);
    } else {
        result.unwrap();
        assert!(engine
            .eval::<Dynamic>("@numbers[1].amount")
            .unwrap()
            .is_unit());
    }
}

fn with_sqlite(test: impl FnOnce(&tokio::runtime::Runtime, DatabaseConnection)) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let db = runtime
        .block_on(Database::connect("sqlite::memory:"))
        .unwrap();
    runtime.block_on(populate(&db, "REAL", "BLOB"));
    test(&runtime, db);
}

fn with_postgres(test: impl FnOnce(&tokio::runtime::Runtime, DatabaseConnection)) {
    let url = std::env::var("RHAI_TEST_POSTGRES_URL")
        .expect("set RHAI_TEST_POSTGRES_URL to a dedicated test database");
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let admin = runtime.block_on(Database::connect(&url)).unwrap();
    let schema = format!(
        "rhai_db_test_{}_{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    runtime
        .block_on(admin.execute_unprepared(&format!("CREATE SCHEMA {schema}")))
        .unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut options = ConnectOptions::new(url);
        options.set_schema_search_path(&schema);
        let db = runtime.block_on(Database::connect(options)).unwrap();
        runtime.block_on(populate(&db, "DOUBLE PRECISION", "BYTEA"));
        test(&runtime, db);
    }));
    runtime
        .block_on(admin.execute_unprepared(&format!("DROP SCHEMA {schema} CASCADE")))
        .unwrap();
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

#[cfg(feature = "db-mysql")]
fn with_mysql(test: impl FnOnce(&tokio::runtime::Runtime, DatabaseConnection)) {
    with_mysql_schema(true, test);
}

// A database without the shared tables.
#[cfg(feature = "db-mysql")]
fn with_mysql_empty(test: impl FnOnce(&tokio::runtime::Runtime, DatabaseConnection)) {
    with_mysql_schema(false, test);
}

#[cfg(feature = "db-mysql")]
fn with_mysql_schema(
    populated: bool,
    test: impl FnOnce(&tokio::runtime::Runtime, DatabaseConnection),
) {
    let url = std::env::var("RHAI_TEST_MYSQL_URL")
        .expect("set RHAI_TEST_MYSQL_URL to a dedicated test server");
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let admin = runtime.block_on(Database::connect(&url)).unwrap();
    let schema = format!(
        "rhai_db_test_{}_{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    runtime
        .block_on(admin.execute_unprepared(&format!("CREATE DATABASE {schema}")))
        .unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let (server, _) = url.rsplit_once('/').unwrap();
        let db = runtime
            .block_on(Database::connect(ConnectOptions::new(format!(
                "{server}/{schema}"
            ))))
            .unwrap();
        if populated {
            runtime.block_on(populate_mysql(&db));
        }
        test(&runtime, db);
    }));
    runtime
        .block_on(admin.execute_unprepared(&format!("DROP DATABASE {schema}")))
        .unwrap();
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

#[cfg(feature = "db-mysql")]
async fn populate_mysql(db: &DatabaseConnection) {
    for sql in [
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR(255) NOT NULL, age INTEGER NOT NULL CHECK (age >= 0), active BOOLEAN NOT NULL, email VARCHAR(255) DEFAULT 'default@example.test')",
        "INSERT INTO users VALUES (42, 'Ann', 30, TRUE, NULL), (43, 'Bea', 18, TRUE, 'bea@example.test'), (44, 'Cal', 12, FALSE, NULL), (45, 'A%_!', 20, TRUE, NULL)",
        "CREATE TABLE orders (account VARCHAR(255) NOT NULL, id INTEGER NOT NULL, status VARCHAR(255) NOT NULL, PRIMARY KEY (account, id))",
        "INSERT INTO orders VALUES ('acme', 1, 'ready'), ('acme', 2, 'pending'), ('beta', 1, 'ready')",
        "CREATE TABLE numbers (id INTEGER PRIMARY KEY, amount DOUBLE)",
        "INSERT INTO numbers VALUES (1, 2.45), (2, -2.45), (3, 0), (4, NULL)",
        "CREATE TABLE blobs (id INTEGER PRIMARY KEY, payload BLOB)",
    ] {
        db.execute_unprepared(sql).await.unwrap();
    }
}

fn exercise_transactions(db: DatabaseConnection) {
    let mut backend = SeaOrmBackend::new(db).unwrap();
    backend.register::<users::Entity>("users").unwrap();
    let session = Arc::new(backend.session());
    let mut engine = Engine::new();
    db::register(&mut engine, session.clone()).unwrap();

    engine
        .run("@>begin; @users[42] do update age = 31")
        .unwrap();
    assert_eq!(engine.eval::<i64>("@users[42].age").unwrap(), 31);
    engine.run("@>rollback").unwrap();
    assert_eq!(engine.eval::<i64>("@users[42].age").unwrap(), 30);
    assert!(engine
        .run("@>transaction { @users[42] do update age = 32; throw \"stop\"; }")
        .is_err());
    assert_eq!(engine.eval::<i64>("@users[42].age").unwrap(), 30);
    engine
        .run("@>transaction { @users[42] do update age = 33; }")
        .unwrap();
    assert_eq!(engine.eval::<i64>("@users[42].age").unwrap(), 33);
    engine
        .run("@>begin; @users[42] do update age = 34")
        .unwrap();
    drop(engine);
    drop(session);
    let mut observer = Engine::new();
    db::register(&mut observer, Arc::new(backend.session())).unwrap();
    assert_eq!(observer.eval::<i64>("@users[42].age").unwrap(), 33);
}

#[test]
fn sqlite_transactions() {
    with_sqlite(|_, db| exercise_transactions(db));
}

#[test]
#[ignore = "requires RHAI_TEST_POSTGRES_URL pointing to a dedicated test database"]
fn postgres_transactions() {
    with_postgres(|_, db| exercise_transactions(db));
}

#[test]
fn sqlite_cross_backend_contract() {
    with_sqlite(|_, db| exercise(db, false));
}

#[test]
fn sqlite_write_state() {
    with_sqlite(|runtime, db| exercise_write_state(runtime, &db));
}

#[test]
fn sqlite_mutation_guard() {
    with_sqlite(|runtime, db| exercise_mutation_guard(runtime, &db));
}

#[test]
fn sqlite_read_state() {
    with_sqlite(|runtime, db| exercise_read_state(runtime, &db));
}

#[test]
fn sqlite_script_state() {
    with_sqlite(|runtime, db| exercise_script_state(runtime, &db));
}

#[test]
fn sqlite_insert_post_write_failure() {
    with_sqlite(|runtime, db| exercise_post_insert_failure(runtime, &db, false));
}

#[test]
fn sqlite_foreign_key_failure() {
    with_sqlite(|runtime, db| exercise_foreign_key_failure(runtime, &db));
}

#[test]
fn sqlite_concurrent_updates() {
    with_sqlite(|runtime, db| exercise_concurrent_updates(runtime, &db));
}

#[test]
#[ignore = "requires RHAI_TEST_POSTGRES_URL pointing to a dedicated test database"]
fn postgres_cross_backend_contract() {
    with_postgres(|_, db| exercise(db, true));
}

#[test]
#[ignore = "requires RHAI_TEST_POSTGRES_URL pointing to a dedicated test database"]
fn postgres_iso_date_time_reads_and_writes() {
    with_postgres(super::sea_orm::exercise_date_time_fields);
}

#[test]
#[ignore = "requires RHAI_TEST_POSTGRES_URL pointing to a dedicated test database"]
fn postgres_configured_timezone() {
    with_postgres(super::sea_orm::exercise_configured_timezone);
}

#[test]
#[ignore = "requires RHAI_TEST_POSTGRES_URL pointing to a dedicated test database"]
fn postgres_write_state() {
    with_postgres(|runtime, db| exercise_write_state(runtime, &db));
}

#[test]
#[ignore = "requires RHAI_TEST_POSTGRES_URL pointing to a dedicated test database"]
fn postgres_mutation_guard() {
    with_postgres(|runtime, db| exercise_mutation_guard(runtime, &db));
}

#[test]
#[ignore = "requires RHAI_TEST_POSTGRES_URL pointing to a dedicated test database"]
fn postgres_read_state() {
    with_postgres(|runtime, db| exercise_read_state(runtime, &db));
}

#[test]
#[ignore = "requires RHAI_TEST_POSTGRES_URL pointing to a dedicated test database"]
fn postgres_script_state() {
    with_postgres(|runtime, db| exercise_script_state(runtime, &db));
}

#[test]
#[ignore = "requires RHAI_TEST_POSTGRES_URL pointing to a dedicated test database"]
fn postgres_insert_post_write_failure() {
    with_postgres(|runtime, db| exercise_post_insert_failure(runtime, &db, true));
}

#[test]
#[ignore = "requires RHAI_TEST_POSTGRES_URL pointing to a dedicated test database"]
fn postgres_foreign_key_failure() {
    with_postgres(|runtime, db| exercise_foreign_key_failure(runtime, &db));
}

#[test]
#[ignore = "requires RHAI_TEST_POSTGRES_URL pointing to a dedicated test database"]
fn postgres_concurrent_updates() {
    with_postgres(|runtime, db| exercise_concurrent_updates(runtime, &db));
}

#[test]
#[ignore = "requires RHAI_TEST_POSTGRES_URL pointing to a dedicated test database"]
fn postgres_script_failure_state() {
    with_postgres(|runtime, db| {
        let mut expected = runtime
            .block_on(
                users::Entity::find()
                    .order_by_asc(users::Column::Id)
                    .all(&db),
            )
            .unwrap();
        let mut backend = SeaOrmBackend::new(db.clone()).unwrap();
        backend.register::<users::Entity>("users").unwrap();
        let mut engine = Engine::new();
        db::register(&mut engine, Arc::new(backend)).unwrap();
        let mut script = tempfile::Builder::new().suffix(".rhai").tempfile().unwrap();
        writeln!(script, "@users[42] do update age += 1;").unwrap();
        writeln!(script, "@users[43] do update age = -1;").unwrap();
        let error = engine
            .run_file(script.path().to_owned())
            .unwrap_err()
            .to_string();
        assert!(error.to_lowercase().contains("check"), "{error}");
        let rows = runtime
            .block_on(
                users::Entity::find()
                    .order_by_asc(users::Column::Id)
                    .all(&db),
            )
            .unwrap();
        expected.iter_mut().find(|row| row.id == 42).unwrap().age += 1;
        assert_eq!(rows, expected);
    });
}

#[test]
#[ignore = "unresolved: shared-pool errors can be reported after a write commits"]
fn postgres_shared_pool_concurrency() {
    with_postgres(|runtime, db| {
        let (successes, errors) = std::thread::scope(|scope| {
            let mut workers = Vec::new();
            for _ in 0..4 {
                let db = db.clone();
                workers.push(scope.spawn(move || {
                    let mut backend = SeaOrmBackend::new(db).unwrap();
                    backend.register::<users::Entity>("users").unwrap();
                    let mut engine = Engine::new();
                    db::register(&mut engine, Arc::new(backend)).unwrap();
                    let mut successes = 0;
                    let mut errors = Vec::new();
                    for _ in 0..10 {
                        match engine.eval::<i64>("@users[42] do update age += 1") {
                            Ok(1) => successes += 1,
                            Ok(count) => panic!("unexpected update count: {count}"),
                            Err(error) => errors.push(error.to_string()),
                        }
                    }
                    (successes, errors)
                }));
            }
            workers
                .into_iter()
                .map(|worker| worker.join().unwrap())
                .fold((0, Vec::new()), |(count, mut errors), (n, failures)| {
                    errors.extend(failures);
                    (count + n, errors)
                })
        });
        let row = runtime
            .block_on(users::Entity::find_by_id(42).one(&db))
            .unwrap()
            .unwrap();
        let failed = errors.len();
        assert_eq!(
            row.age,
            30 + successes,
            "database changed despite reported errors; {successes} successes, {failed} errors: {errors:?}"
        );
        if !errors.is_empty() {
            eprintln!("{failed} updates reported errors without changing the row: {errors:?}");
        }
    });
}

#[test]
#[ignore = "diagnostic: compares shared-pool behavior without the console backend"]
fn postgres_pool_cross_runtime_control() {
    with_postgres(|runtime, db| {
        let (successes, errors) = std::thread::scope(|scope| {
            let barrier = Arc::new(Barrier::new(4));
            let mut workers = Vec::new();
            for _ in 0..4 {
                let db = db.clone();
                let barrier = barrier.clone();
                workers.push(scope.spawn(move || {
                    let worker = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap();
                    barrier.wait();
                    worker.block_on(async {
                        let mut successes = 0;
                        let mut errors = Vec::new();
                        for _ in 0..10 {
                            match db
                                .execute_unprepared("UPDATE users SET age = age + 1 WHERE id = 42")
                                .await
                            {
                                Ok(result) if result.rows_affected() == 1 => successes += 1,
                                Ok(result) => {
                                    panic!("unexpected update count: {}", result.rows_affected())
                                }
                                Err(error) => errors.push(error.to_string()),
                            }
                        }
                        (successes, errors)
                    })
                }));
            }
            workers
                .into_iter()
                .map(|worker| worker.join().unwrap())
                .fold((0, Vec::new()), |(count, mut errors), (n, failures)| {
                    errors.extend(failures);
                    (count + n, errors)
                })
        });
        let row = runtime
            .block_on(users::Entity::find_by_id(42).one(&db))
            .unwrap()
            .unwrap();
        assert_eq!(
            row.age,
            30 + successes,
            "direct SeaORM writes changed the database despite errors; {successes} successes: {errors:?}"
        );
        if !errors.is_empty() {
            eprintln!("direct SeaORM writes reported errors without changing the row: {errors:?}");
        }
    });
}

#[cfg(feature = "db-mysql")]
mod mysql {
    use super::*;

    #[test]
    #[ignore = "requires RHAI_TEST_MYSQL_URL pointing to a dedicated test server"]
    fn mysql_transactions() {
        with_mysql(|_, db| exercise_transactions(db));
    }

    #[test]
    #[ignore = "requires RHAI_TEST_MYSQL_URL pointing to a dedicated test server"]
    fn mysql_unchanged_update_counts_matched_rows() {
        with_mysql(|_, db| {
            let mut backend = SeaOrmBackend::new(db).unwrap();
            backend.register::<users::Entity>("users").unwrap();
            let mut engine = Engine::new();
            db::register(&mut engine, Arc::new(backend)).unwrap();
            assert_eq!(
                engine
                    .eval::<i64>("@users[42] do update age = age")
                    .unwrap(),
                1
            );
        });
    }

    #[test]
    #[ignore = "requires RHAI_TEST_MYSQL_URL pointing to a dedicated test server"]
    fn mysql_write_state() {
        with_mysql(|runtime, db| exercise_write_state(runtime, &db));
    }

    #[test]
    #[ignore = "requires RHAI_TEST_MYSQL_URL pointing to a dedicated test server"]
    fn mysql_mutation_guard() {
        with_mysql(|runtime, db| exercise_mutation_guard(runtime, &db));
    }

    #[test]
    #[ignore = "requires RHAI_TEST_MYSQL_URL pointing to a dedicated test server"]
    fn mysql_read_state() {
        with_mysql(|runtime, db| exercise_read_state(runtime, &db));
    }

    #[test]
    #[ignore = "requires RHAI_TEST_MYSQL_URL pointing to a dedicated test server"]
    fn mysql_script_state() {
        with_mysql(|runtime, db| exercise_script_state(runtime, &db));
    }

    #[test]
    #[ignore = "requires RHAI_TEST_MYSQL_URL pointing to a dedicated test server"]
    fn mysql_foreign_key_failure() {
        with_mysql(|runtime, db| exercise_foreign_key_failure(runtime, &db));
    }

    #[test]
    #[ignore = "requires RHAI_TEST_MYSQL_URL pointing to a dedicated test server"]
    fn mysql_concurrent_updates() {
        with_mysql(|runtime, db| exercise_concurrent_updates(runtime, &db));
    }

    #[test]
    #[ignore = "requires RHAI_TEST_MYSQL_URL pointing to a dedicated test server"]
    fn mysql_date_time() {
        with_mysql_empty(super::super::sea_orm::exercise_mysql_date_time);
    }

    #[test]
    #[ignore = "requires RHAI_TEST_MYSQL_URL pointing to a dedicated test server"]
    fn mysql_cross_backend_contract() {
        with_mysql(|_, db| exercise(db, true));
    }
}
