use std::io::Write;
use std::sync::{Arc, Mutex};

use rhai_db_interop::rhai::{Dynamic, Engine, Map};
use rhai_db_interop::{
    self as db, sea_orm::SeaOrmBackend, Assignment, AssignmentOp, Backend, Condition, Mutation,
    MutationResult, Read, Selection, SortDirection, SortKey,
};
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

mod events {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "events")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: i32,
        pub on_day: Option<Date>,
        pub on_year: Option<i32>,
        pub occurred_at: Option<DateTime>,
        pub occurred_at_tz: Option<DateTimeWithTimeZone>,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

// Events without the time zone aware column that MySQL lacks.
#[cfg(feature = "db-mysql")]
mod naive_events {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "events")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: i32,
        pub on_day: Option<Date>,
        pub on_year: Option<i32>,
        pub occurred_at: Option<DateTime>,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

mod described_defaults {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "described_defaults")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        #[sea_orm(default_value = "new")]
        pub status: String,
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

async fn transaction_backend() -> SeaOrmBackend {
    let mut options = sea_orm::ConnectOptions::new("sqlite::memory:");
    options.max_connections(1);
    let db = Database::connect(options).await.unwrap();
    db.execute_unprepared(
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, age INTEGER NOT NULL, active BOOLEAN NOT NULL, email TEXT);
         INSERT INTO users VALUES (42, 'Ann', 30, 1, NULL);",
    )
    .await
    .unwrap();
    let mut backend = SeaOrmBackend::new(db).unwrap();
    backend.register::<users::Entity>("users").unwrap();
    backend
}

// Runs `lines` through a REPL over a fresh session and returns its output.
fn repl_output(
    engine: &Engine,
    backend: Arc<dyn Backend>,
    session: &Arc<SeaOrmBackend>,
    lines: &str,
) -> String {
    let mut output = Vec::new();
    db::console::Repl::new(engine, backend)
        .prompt("")
        .on_exit(|| session.rollback_if_open())
        .run(lines.as_bytes(), &mut output)
        .unwrap();
    String::from_utf8(output).unwrap()
}

#[test]
fn sqlite_repl_runs_transaction_workflows_and_cleans_up_on_exit() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let backend = runtime.block_on(transaction_backend());
    let session = Arc::new(backend.session());
    let other = engine(Arc::new(backend.session()), 100);
    let mode = db::console::ReadOnlyMode::new(false);
    let guarded = db::console::read_only(session.clone(), &mode);
    let mut engine = Engine::new();
    db::register(&mut engine, guarded.clone()).unwrap();

    // Lookup, preview and rollback, with a failing line in the middle that
    // leaves the session and its transaction usable.
    let out = repl_output(
        &engine,
        guarded.clone(),
        &session,
        "@users[42].age\n@>begin\n@users[42] do update age = 31\n@users[99].age\n\
         @users[42].age\n@>rollback\n@users[42].age\n",
    );
    assert_eq!(
        out.lines().collect::<Vec<_>>(),
        [
            "30",
            "1",
            "error: Runtime error: record not found (line 1, position 2)",
            "31",
            "30"
        ],
        "{out}"
    );

    // Insert and update commit; results print as tables, with NULL for ().
    let out = repl_output(
        &engine,
        guarded.clone(),
        &session,
        "@>transaction { @users[7] do insert name = \"Zed\", age = 5, active = false }\n\
         @users::all order id\n",
    );
    assert!(out.contains("NULL"), "{out}");
    assert!(out.contains("Zed"), "{out}");

    // Exiting with a transaction open (end of input) rolls it back, and says so.
    let out = repl_output(
        &engine,
        guarded.clone(),
        &session,
        "@>begin\n@users[42] do update age = 77\n",
    );
    assert!(out.contains("rolled back the open transaction"), "{out}");
    assert_eq!(other.eval::<i64>("@users[42].age").unwrap(), 30);
    assert_eq!(other.eval::<i64>("@users[7].age").unwrap(), 5);

    // The read-only switch applies mid-session through `:readonly`.
    let mut output = Vec::new();
    db::console::Repl::new(&engine, guarded)
        .prompt("")
        .read_only(mode)
        .run(
            ":readonly on\n@users[42] do update age = 1\n:readonly off\n@users[42] do update age = 2\n"
                .as_bytes(),
            &mut output,
        )
        .unwrap();
    let out = String::from_utf8(output).unwrap();
    assert!(out.contains("read-only is on"), "{out}");
    assert!(out.contains("read-only mode"), "{out}");
    assert!(out.contains("read-only is off"), "{out}");
    assert_eq!(other.eval::<i64>("@users[42].age").unwrap(), 2);
}

#[test]
fn describe_uses_entity_metadata_without_querying_a_table() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (connection, _) = runtime.block_on(setup());
    let mut backend = SeaOrmBackend::new(connection).unwrap();
    backend.register::<users::Entity>("users").unwrap();
    backend.register::<blobs::Entity>("blobs").unwrap();
    backend
        .register::<described_defaults::Entity>("defaults")
        .unwrap();
    let mut engine = engine(Arc::new(backend), 100);
    let output = Arc::new(Mutex::new(Vec::new()));
    let printed = output.clone();
    engine.on_print(move |text| printed.lock().unwrap().push(text.to_owned()));
    engine
        .run("@users describe; @blobs describe; @defaults describe")
        .unwrap();
    let output = output.lock().unwrap();
    assert!(output[0].contains("id     | int, primary key 1, not null"));
    assert!(output[0].contains("email  | string, nullable"));
    assert!(output[1].contains("payload"));
    assert!(output[2].contains("id     | int, primary key 1, not null, generated"));
    assert!(output[2].contains("status | string, not null, default declared"));
}

#[test]
fn model_names_support_host_completion_without_querying_tables() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let db = runtime
        .block_on(Database::connect("sqlite::memory:"))
        .unwrap();
    let mut backend = SeaOrmBackend::new(db).unwrap();
    backend.register::<users::Entity>("users").unwrap();
    backend.register::<orders::Entity>("orders").unwrap();
    let session = Arc::new(backend.session());
    let guarded = db::guard_mutations(session, |_, _| Err("read only".into()));

    assert_eq!(guarded.model_names().unwrap(), ["orders", "users"]);
    assert!(guarded
        .model("users")
        .unwrap()
        .fields
        .iter()
        .any(|field| field.name == "email"));
    assert!(guarded.model("missing").is_err());
}

#[test]
fn sqlite_console_transactions_span_evaluations_and_roll_back_on_drop() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let backend = runtime.block_on(transaction_backend());
    let session = Arc::new(backend.session());
    let other = engine(Arc::new(backend.session()), 100);
    let engine = engine(session.clone(), 100);

    assert!(!session.rollback_if_open().unwrap());
    assert!(engine.run("@>commit").is_err());
    engine.run("@>begin").unwrap();
    assert!(engine.run("@>begin").is_err());
    assert!(other.run("@>commit").is_err());
    engine.run("@users[42] do update age = 31").unwrap();
    assert_eq!(engine.eval::<i64>("@users[42].age").unwrap(), 31);
    engine.run("@>rollback").unwrap();
    assert_eq!(other.eval::<i64>("@users[42].age").unwrap(), 30);

    engine
        .run("@>begin; @users[42] do update age = 31")
        .unwrap();
    assert!(session.rollback_if_open().unwrap());
    assert!(!session.rollback_if_open().unwrap());
    assert_eq!(other.eval::<i64>("@users[42].age").unwrap(), 30);

    engine
        .run("@>begin; @users[42] do update age = 32; @>commit")
        .unwrap();
    assert_eq!(other.eval::<i64>("@users[42].age").unwrap(), 32);
    engine
        .run("@>begin; @users[42] do update age = 33")
        .unwrap();
    drop(engine);
    drop(session);
    assert_eq!(other.eval::<i64>("@users[42].age").unwrap(), 32);
}

#[test]
fn host_can_combine_metadata_confirmation_printing_and_session_cleanup() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let backend = runtime.block_on(transaction_backend());
    let session = Arc::new(backend.session());
    let approved = Arc::new(AtomicBool::new(false));
    let policy = approved.clone();
    let guarded = db::guard_mutations(session.clone(), move |_, _| {
        if policy.load(Ordering::SeqCst) {
            Ok(())
        } else {
            Err("write not confirmed".into())
        }
    });
    assert_eq!(guarded.model_names().unwrap(), ["users"]);
    assert!(guarded
        .model("users")
        .unwrap()
        .fields
        .iter()
        .any(|f| f.name == "age"));

    let mut engine = Engine::new();
    db::register_with_limit(&mut engine, guarded, 100).unwrap();
    let output = Arc::new(Mutex::new(Vec::new()));
    let printed = output.clone();
    engine.on_print(move |text| printed.lock().unwrap().push(text.to_owned()));
    engine.run("@users describe; @>begin").unwrap();
    assert!(output.lock().unwrap()[0].contains("age"));
    assert!(engine.run("@users[42] do update age = 31").is_err());
    assert_eq!(engine.eval::<i64>("@users[42].age").unwrap(), 30);

    approved.store(true, Ordering::SeqCst);
    engine.run("@users[42] do update age = 31").unwrap();
    assert_eq!(engine.eval::<i64>("@users[42].age").unwrap(), 31);
    assert!(session.rollback_if_open().unwrap());
    assert_eq!(engine.eval::<i64>("@users[42].age").unwrap(), 30);
}

#[test]
fn sqlite_block_transactions_commit_values_and_rollback_errors() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let backend = runtime.block_on(transaction_backend());
    let session = Arc::new(backend.session());
    let mut engine = engine(session.clone(), 100);
    engine.register_fn("host_cleanup", move || {
        session
            .rollback_if_open()
            .map_err(Box::<rhai::EvalAltResult>::from)
    });
    assert_eq!(
        engine
            .eval::<i64>("@>transaction { @users[42] do update age = 35; 42 }")
            .unwrap(),
        42
    );
    assert_eq!(engine.eval::<i64>("@users[42].age").unwrap(), 35);
    assert!(engine
        .run("@>transaction { @users[42] do update age = 36; throw \"stop\"; }")
        .is_err());
    assert_eq!(engine.eval::<i64>("@users[42].age").unwrap(), 35);
    assert!(engine
        .run("@>transaction { @users[42] do update age = 37; @>commit; }")
        .is_err());
    assert_eq!(engine.eval::<i64>("@users[42].age").unwrap(), 35);
    assert!(engine.run("@>transaction { @>begin; }").is_err());
    assert!(engine.run("@>transaction { host_cleanup(); }").is_err());
    assert!(engine.run("@>rollback").is_err());
}

#[test]
fn sqlite_configured_offset_parses_local_times() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let db = runtime
        .block_on(Database::connect("sqlite::memory:"))
        .unwrap();
    exercise_configured_timezone(&runtime, db);
}

#[test]
fn sqlite_timestamp_predicates_compare_instants_without_losing_precision() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let db = runtime
        .block_on(Database::connect("sqlite::memory:"))
        .unwrap();
    runtime
        .block_on(db.execute_unprepared(
            "CREATE TABLE events (
                id INTEGER PRIMARY KEY, on_day DATE, on_year INTEGER,
                occurred_at DATETIME, occurred_at_tz DATETIME
            );
            INSERT INTO events (id, occurred_at) VALUES
                (1, '2024-02-29T12:30:45Z'),
                (2, '2024-02-29 12:30:45'),
                (3, '2024-02-29T13:30:45+01:00'),
                (4, 1709209845),
                (5, '2024-02-29T12:30:45.123456789Z'),
                (6, '2024-02-29T12:30:45.123456790Z'),
                (7, '2024-02-29T12:30:45.1Z'),
                (8, '2024-02-29T12:30:45.10Z'),
                (9, NULL),
                (10, -1),
                (11, '1969-12-31T23:59:59.5Z'),
                (12, 0),
                (13, '2024-02-29T12:30:45.1234567891Z');
            UPDATE events SET occurred_at_tz = '2024-02-29T12:30:45Z'
                WHERE id IN (1, 2, 3, 4);",
        ))
        .unwrap();
    let mut backend = SeaOrmBackend::new(db.clone()).unwrap();
    backend.register::<events::Entity>("events").unwrap();
    let engine = engine(Arc::new(backend), 100);
    for (script, expected) in [
        ("@events where occurred_at == \"2024-02-29T12:30:45Z\" count", 4),
        ("@events where occurred_at == \"2024-02-29T12:30:45.1Z\" count", 2),
        ("@events where occurred_at == \"2024-02-29T12:30:45.123456789Z\" count", 1),
        ("@events where occurred_at == \"2024-02-29T12:30:45.1234567890Z\" count", 1),
        ("@events where occurred_at > \"2024-02-29T12:30:45.123456789Z\" count", 2),
        ("@events where occurred_at >= \"2024-02-29T12:30:45.123456789Z\" count", 3),
        ("@events where occurred_at != \"2024-02-29T12:30:45Z\" count", 8),
        ("@events where occurred_at < \"1970-01-01T00:00:00Z\" count", 2),
        ("@events where occurred_at <= \"1969-12-31T23:59:59Z\" count", 1),
        ("@events where occurred_at == \"1969-12-31T23:59:59Z\" count", 1),
        ("@events where occurred_at == () count", 1),
        ("let x = (); @events where occurred_at == x count", 0),
        ("@events where occurred_at == occurred_at_tz count", 4),
        ("@events where occurred_at == datetime(\"2024-02-29T13:30:45+01:00\") count", 4),
        ("@events where occurred_at in [\"2024-02-29T12:30:45Z\", \"1970-01-01T00:00:00Z\"] count", 5),
        ("@events where occurred_at !in [\"2024-02-29T12:30:45Z\", \"1970-01-01T00:00:00Z\"] count", 7),
    ] {
        assert_eq!(engine.eval::<i64>(script).unwrap(), expected, "{script}");
    }
    assert!(engine
        .run("@events where occurred_at == \"2024-02-29T12:30:45.1234567891Z\" count")
        .is_err());
    assert!(engine
        .run("@events where occurred_at == \"2016-12-31T23:59:60Z\" count")
        .is_err());
    assert_eq!(
        engine
            .eval::<i64>(
                "@events where occurred_at == \"2024-02-29T12:30:45Z\" do update on_year = 11"
            )
            .unwrap(),
        4
    );
    runtime
        .block_on(db.execute_unprepared(
            "INSERT INTO events (id, occurred_at) VALUES
                (14, '0000-01-01T00:00:00Z'),
                (15, -62167219200),
                (16, '9999-12-31T23:59:59Z'),
                (17, '2024-02-29T12:30:45.999999999Z'),
                (18, '2024-02-29T23:59:59.999999999Z');",
        ))
        .unwrap();
    assert_eq!(
        engine
            .eval::<i64>("@events where occurred_at == \"0000-01-01T00:00:00Z\" count")
            .unwrap(),
        2
    );
    assert_eq!(
        engine
            .eval::<i64>("@events where occurred_at == \"9999-12-31T23:59:59Z\" count")
            .unwrap(),
        1
    );
    for (script, expected) in [
        ("@events where id == 4 && occurred_at.year == 2024 count", 1),
        ("@events where id == 3 && occurred_at.hour == 12 count", 1),
        ("@events where id == 17 && occurred_at.second == 45 count", 1),
        (
            "@events where id == 17 && occurred_at.format(\"%H:%M:%S\") == \"12:30:45\" count",
            1,
        ),
        (
            "@events where id == 4 && occurred_at.truncate(\"hour\") == \"2024-02-29T12:00:00Z\" count",
            1,
        ),
        (
            "@events where id == 17 && occurred_at.truncate(\"second\") == \"2024-02-29T12:30:45Z\" count",
            1,
        ),
        (
            "@events where id == 4 && occurred_at.format(\"%H:%M:%S\") == \"12:30:45\" count",
            1,
        ),
        (
            "@events where id == 17 && occurred_at.add_seconds(1) == \"2024-02-29T12:30:46.999999999Z\" count",
            1,
        ),
        (
            "@events where id == 17 && occurred_at.add_years(1) == \"2025-02-28T12:30:45.999999999Z\" count",
            1,
        ),
        (
            "@events where id == 17 && occurred_at.diff_seconds(\"2024-02-29T12:30:46Z\") == 0 count",
            1,
        ),
        (
            "@events where id == 17 && occurred_at.diff_seconds(\"2024-02-29T12:30:46.999999999Z\") == -1 count",
            1,
        ),
        (
            "@events where id == 17 && occurred_at.diff_minutes(\"2024-02-29T12:31:45Z\") == 0 count",
            1,
        ),
        (
            "@events where id == 4 && occurred_at.diff_hours(\"2024-02-29T10:30:45Z\") == 2 count",
            1,
        ),
        (
            "@events where id == 4 && occurred_at.diff_months(\"2024-01-31T12:30:45Z\") == 1 count",
            1,
        ),
        (
            "@events where id == 3 && occurred_at.diff_months(occurred_at_tz) == 0 count",
            1,
        ),
        (
            "@events where id == 17 && occurred_at.diff_months(\"2024-01-31T12:30:45.999999999Z\") == 1 count",
            1,
        ),
        (
            "@events where id == 17 && occurred_at.diff_months(\"2024-01-31T12:30:46Z\") == 0 count",
            1,
        ),
        (
            "@events where id == 18 && occurred_at.diff_months(\"2024-01-31T23:59:59.999999999Z\") == 1 count",
            1,
        ),
        (
            "@events where id == 4 && occurred_at.add_months(12) == \"2025-02-28T12:30:45Z\" count",
            1,
        ),
        (
            "@events where id == 4 && occurred_at.add_hours(1) == \"2024-02-29T13:30:45Z\" count",
            1,
        ),
        (
            "@events where id == 3 && occurred_at.sub_minutes(30) == \"2024-02-29T12:00:45Z\" count",
            1,
        ),
        (
            "@events where id == 1 && occurred_at.add_days(-1) == \"2024-02-28T12:30:45Z\" count",
            1,
        ),
        (
            "@events where id == 9 && occurred_at.add_seconds(1) == () count",
            1,
        ),
    ] {
        assert_eq!(engine.eval::<i64>(script).unwrap(), expected, "{script}");
    }
    assert_eq!(
        engine
            .eval::<i64>("@events[17] do update occurred_at = occurred_at.add_seconds(1)")
            .unwrap(),
        1
    );
    assert_eq!(
        engine.eval::<String>("@events[17].occurred_at").unwrap(),
        "2024-02-29T12:30:46.999999999"
    );
    assert_eq!(
        engine
            .eval::<i64>("@events where on_year == 11 count")
            .unwrap(),
        4
    );
    assert_eq!(
        engine
            .eval::<i64>(
                "let dates = []; for n in 0..500 { dates.push(\"2024-02-29T12:30:45Z\"); } \
                 @events where occurred_at in dates count",
            )
            .unwrap(),
        4
    );
}

pub(super) fn exercise_configured_timezone(
    runtime: &tokio::runtime::Runtime,
    db: DatabaseConnection,
) {
    let (datetime, datetime_tz) = match db.get_database_backend() {
        DatabaseBackend::Sqlite => ("DATETIME", "DATETIME"),
        DatabaseBackend::Postgres => ("TIMESTAMP", "TIMESTAMPTZ"),
        other => panic!("unsupported test database: {other:?}"),
    };
    runtime
        .block_on(db.execute_unprepared(&format!(
            "CREATE TABLE events (
                id INTEGER PRIMARY KEY, on_day DATE, on_year INTEGER,
                occurred_at {datetime}, occurred_at_tz {datetime_tz}
            )"
        )))
        .unwrap();
    let mut backend = SeaOrmBackend::new(db).unwrap();
    backend.register::<events::Entity>("events").unwrap();
    backend.set_default_timezone(1439).unwrap();
    backend.set_default_timezone(-1439).unwrap();
    backend.set_default_timezone(330).unwrap();
    for offset in [-1440, 1440, i32::MIN, i32::MAX] {
        assert!(backend.set_default_timezone(offset).is_err());
    }
    let positive_engine = engine(Arc::new(backend.session()), 100);
    backend.set_default_timezone(-300).unwrap();
    let engine = engine(Arc::new(backend.session()), 100);
    engine
        .run(
            "@events[1] do insert occurred_at = \"2024-01-15T12:00:00\", \
             occurred_at_tz = \"2024-07-15T12:00:00\"",
        )
        .unwrap();
    assert_eq!(
        engine.eval::<String>("@events[1].occurred_at").unwrap(),
        "2024-01-15T12:00:00"
    );
    assert_eq!(
        engine.eval::<String>("@events[1].occurred_at_tz").unwrap(),
        "2024-07-15T17:00:00+00:00"
    );
    positive_engine
        .run("@events[2] do insert occurred_at = \"2024-01-15T12:00:00\", occurred_at_tz = \"2024-01-15T12:00:00\"")
        .unwrap();
    assert_eq!(
        positive_engine
            .eval::<String>("@events[2].occurred_at")
            .unwrap(),
        "2024-01-15T12:00:00"
    );
    assert_eq!(
        positive_engine
            .eval::<String>("@events[2].occurred_at_tz")
            .unwrap(),
        "2024-01-15T06:30:00+00:00"
    );
    engine
        .run("let value = @events[1].occurred_at; @events[1] do update occurred_at = value")
        .unwrap();
    assert_eq!(
        engine.eval::<String>("@events[1].occurred_at").unwrap(),
        "2024-01-15T12:00:00"
    );
    for script in [
        "@events[3] do insert occurred_at = \"2024-01-15T12:00:00Z\"",
        "@events[1] do update occurred_at = datetime(\"2024-01-15T12:00:00Z\")",
        "@events[1] do update occurred_at = occurred_at_tz",
    ] {
        let error = engine.run(script).unwrap_err();
        assert!(
            error.to_string().contains("cannot accept an offset"),
            "{script}: {error}"
        );
    }
    assert_eq!(
        engine
            .eval::<i64>(
                "@events where id == 1 && occurred_at == datetime(\"2024-01-15T12:00:00\") count",
            )
            .unwrap(),
        1
    );
    assert_eq!(
        engine
            .eval::<i64>("@events where occurred_at_tz in [\"2024-07-15T12:00:00\"] count",)
            .unwrap(),
        1
    );
    for script in [
        "@events where id == 1 && occurred_at_tz.diff_hours(\"2024-07-15T12:00:00\") == 0 count",
        "@events where id == 1 && occurred_at_tz.diff_months(\"2024-07-15T12:00:00\") == 0 count",
        "@events where id == 1 && occurred_at.diff_hours(\"2024-01-15T12:00:00\") == 0 count",
    ] {
        assert_eq!(engine.eval::<i64>(script).unwrap(), 1, "{script}");
    }
    engine
        .run("@events[1] do update occurred_at_tz = datetime(\"2024-07-15T11:00:00\").add_hours(1).truncate(\"second\")")
        .unwrap();
    assert_eq!(
        engine.eval::<String>("@events[1].occurred_at_tz").unwrap(),
        "2024-07-15T17:00:00+00:00"
    );
    let error = engine
        .run("@events[1] do update occurred_at = \"2024-03-10T02:30:00-05:00\"")
        .unwrap_err();
    assert!(
        error.to_string().contains("cannot accept an offset"),
        "{error}"
    );
    assert_eq!(
        engine.eval::<String>("@events[1].occurred_at").unwrap(),
        "2024-01-15T12:00:00"
    );
    engine
        .run("@events[1] do update occurred_at_tz = \"2024-11-03T01:30:00-04:00\"")
        .unwrap();
    assert_eq!(
        engine.eval::<String>("@events[1].occurred_at_tz").unwrap(),
        "2024-11-03T05:30:00+00:00"
    );
}

#[test]
fn read_only_sessions_reject_writes_in_transactions() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let backend = runtime.block_on(transaction_backend());
    let session = Arc::new(backend.session());
    let mut engine = Engine::new();
    db::register_read_only(&mut engine, session).unwrap();
    assert!(engine
        .run("@>transaction { @users[42] do update age = 31; }")
        .is_err());
    assert_eq!(engine.eval::<i64>("@users[42].age").unwrap(), 30);
    engine.run("@>begin").unwrap();
    assert!(engine.run("@users[42] do update age = 31").is_err());
    engine.run("@>rollback").unwrap();
}

#[test]
fn waiting_session_does_not_block_another_sessions_commit() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let backend = runtime.block_on(transaction_backend());
    let writer = engine(Arc::new(backend.session()), 100);
    let reader = Arc::new(backend.session());
    writer
        .run("@>begin; @users[42] do update age = 31")
        .unwrap();

    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (result_tx, result_rx) = std::sync::mpsc::channel();
    let thread = std::thread::spawn(move || {
        let reader = engine(reader, 100);
        started_tx.send(()).unwrap();
        result_tx
            .send(reader.eval::<i64>("@users[42].age"))
            .unwrap();
    });
    started_rx.recv().unwrap();
    assert!(result_rx
        .recv_timeout(std::time::Duration::from_millis(100))
        .is_err());
    writer.run("@>commit").unwrap();
    assert_eq!(
        result_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap()
            .unwrap(),
        31
    );
    thread.join().unwrap();
}

pub(super) fn exercise_date_time_fields(runtime: &tokio::runtime::Runtime, db: DatabaseConnection) {
    let (datetime_type, datetime_tz_type) = match db.get_database_backend() {
        DatabaseBackend::Sqlite => ("DATETIME", "DATETIME"),
        DatabaseBackend::Postgres => ("TIMESTAMP", "TIMESTAMPTZ"),
        backend => panic!("unsupported test database backend: {backend:?}"),
    };
    runtime
        .block_on(db.execute_unprepared(&format!(
            "CREATE TABLE events (
            id INTEGER PRIMARY KEY,
            on_day DATE,
            on_year INTEGER,
            occurred_at {datetime_type},
            occurred_at_tz {datetime_tz_type}
        )"
        )))
        .unwrap();
    runtime
        .block_on(db.execute_unprepared(
            "INSERT INTO events (id, on_day, occurred_at, occurred_at_tz) VALUES
                (1, '2024-02-29', '2024-02-29 12:30:45', '2024-02-29T12:30:45+00:00'),
                (2, NULL, NULL, NULL)",
        ))
        .unwrap();
    let mut backend = SeaOrmBackend::new(db).unwrap();
    backend.register::<events::Entity>("events").unwrap();
    let engine = engine(Arc::new(backend), 100);

    assert_eq!(
        engine.eval::<String>("@events[1].on_day").unwrap(),
        "2024-02-29"
    );
    assert_eq!(
        engine
            .eval::<i64>("@events where on_day == \"2024-02-29\" count")
            .unwrap(),
        1
    );
    for (script, expected) in [
        ("@events where occurred_at.year == 2024 count", 1),
        ("@events where occurred_at.month == 2 count", 1),
        ("@events where occurred_at.day == 29 count", 1),
        ("@events where occurred_at.hour == 12 count", 1),
        ("@events where occurred_at.minute == 30 count", 1),
        ("@events where occurred_at.second == 45 count", 1),
        ("@events where occurred_at_tz.hour == 12 count", 1),
        (
            "@events where occurred_at == datetime(\"2024-02-29T12:30:45Z\") count",
            1,
        ),
        (
            "@events where occurred_at_tz == datetime(\"2024-02-29T13:30:45+01:00\") count",
            1,
        ),
        (
            "@events where occurred_at.format(\"%Y-%m-%d %H:%M:%S\") == \"2024-02-29 12:30:45\" count",
            1,
        ),
        (
            "@events where occurred_at.add_minutes(1) == \"2024-02-29T12:31:45Z\" count",
            1,
        ),
        (
            "@events where occurred_at.add_months(1).add_months(1).add_months(1).add_months(1).add_months(1).add_months(1) == \"2024-08-29T12:30:45Z\" count",
            1,
        ),
        (
            "@events where occurred_at.add_months(1).truncate(\"second\").add_months(1).truncate(\"second\").add_months(1).diff_seconds(\"2024-05-29T12:30:45Z\") == 0 count",
            1,
        ),
        (
            "@events where occurred_at_tz.sub_hours(1) == \"2024-02-29T11:30:45Z\" count",
            1,
        ),
        (
            "@events where occurred_at_tz.truncate(\"minute\") == \"2024-02-29T12:30:00Z\" count",
            1,
        ),
        (
            "@events where occurred_at_tz.diff_minutes(\"2024-02-29T12:29:45Z\") == 1 count",
            1,
        ),
        (
            "@events where occurred_at.diff_months(\"2024-01-31T12:30:45Z\") == 1 count",
            1,
        ),
        (
            "@events where occurred_at.diff_months(\"2024-01-31T12:30:45.1Z\") == 0 count",
            1,
        ),
        (
            "@events where occurred_at_tz.diff_months(\"2024-03-31T13:30:45+01:00\") == -1 count",
            1,
        ),
        (
            "@events where occurred_at.diff_years(\"2023-02-28T12:30:45Z\") == 1 count",
            1,
        ),
        (
            "@events where occurred_at.diff_years(\"2025-02-28T12:30:45Z\") == -1 count",
            1,
        ),
        (
            "@events where occurred_at.diff_months(()) == () count",
            2,
        ),
    ] {
        assert_eq!(engine.eval::<i64>(script).unwrap(), expected, "{script}");
    }
    assert_eq!(
        engine
            .eval::<i64>("@events where on_day in [\"2024-02-29\"] count")
            .unwrap(),
        1
    );
    for (script, expected) in [
        ("@events where on_day.year == 2024 count", 1),
        ("@events where on_day.month == 2 count", 1),
        ("@events where on_day.day == 29 count", 1),
        ("@events where on_day.year + 1 == 2025 count", 1),
        ("@events where on_day.year == () count", 1),
        (
            "@events where on_day.truncate(\"month\") == \"2024-02-01\" count",
            1,
        ),
        ("@events where on_day == date(\"2024-02-29\") count", 1),
        (
            "@events where on_day.add_days(1) == date(\"2024-03-01\") count",
            1,
        ),
        (
            "@events where on_day.diff_days(\"2024-03-01\") == -1 count",
            1,
        ),
        (
            "@events where on_day.diff_days(date(\"2024-02-28\")) == 1 count",
            1,
        ),
        (
            "@events where on_day.diff_months(\"2024-01-31\") == 1 count",
            1,
        ),
        (
            "@events where on_day.diff_months(\"2024-03-31\") == -1 count",
            1,
        ),
        (
            "@events where on_day.diff_months(\"2024-03-28\") == 0 count",
            1,
        ),
        (
            "@events where diff_months(add_months(on_day, 1), \"2024-01-31\") == 1 count",
            1,
        ),
        (
            "@events where on_day.add_months(1).diff_months(\"2024-01-31\") == 1 count",
            1,
        ),
        (
            "@events where on_day.add_months(1).sub_days(1).day == 28 count",
            1,
        ),
        (
            "@events where on_day.add_months(1).add_months(1).add_months(1).add_months(1).add_months(1).add_months(1) == \"2024-08-29\" count",
            1,
        ),
        (
            "@events where on_day.diff_years(\"2023-02-28\") == 1 count",
            1,
        ),
        (
            "@events where on_day.diff_years(\"2020-02-29\") == 4 count",
            1,
        ),
        (
            "@events where on_day.diff_years(\"2025-02-28\") == -1 count",
            1,
        ),
        (
            "@events where on_day.diff_years(\"2025-02-27\") == 0 count",
            1,
        ),
        (
            "@events where on_day.diff_months(\"2024-01-31\") == () count",
            1,
        ),
        ("@events where on_day.diff_years(()) == () count", 2),
        (
            "@events where on_day.diff_days(\"2024-02-01\") == () count",
            1,
        ),
        (
            "@events where on_day.format(\"date: %d/%m/%Y %%\") == \"date: 29/02/2024 %\" count",
            1,
        ),
        ("@events where on_day.format(\"%Y\") == () count", 1),
        (
            "@events where on_day.add_days(1) == \"2024-03-01\" count",
            1,
        ),
        (
            "@events where on_day.sub_days(1) == \"2024-02-28\" count",
            1,
        ),
        (
            "@events where on_day.add_days(-1) == \"2024-02-28\" count",
            1,
        ),
        ("@events where on_day.add_days(1) == () count", 1),
        (
            "@events where on_day.add_months(12) == \"2025-02-28\" count",
            1,
        ),
        (
            "@events where on_day.add_years(1) == \"2025-02-28\" count",
            1,
        ),
        (
            "@events where on_day.sub_years(1) == \"2023-02-28\" count",
            1,
        ),
        ("@events where on_day.add_months(1) == () count", 1),
    ] {
        assert_eq!(engine.eval::<i64>(script).unwrap(), expected, "{script}");
    }
    assert!(engine.run("@events where on_day.hour == 0 count").is_err());
    assert!(engine.run("@events where id.year == 2024 count").is_err());
    for script in [
        "@events where on_day.format(\"%H\") == \"12\" count",
        "@events where on_day.truncate(\"hour\") == on_day count",
        "@events where occurred_at.truncate(\"week\") == occurred_at count",
        "@events where on_day.format(\"%\") == \"\" count",
        "@events where id.format(\"%Y\") == \"2024\" count",
        "@events where on_day.format(id) == \"2024\" count",
        "@events where on_day == date(\"2023-02-29\") count",
        "@events where on_day == date(id) count",
        "@events where occurred_at == datetime(\"invalid\") count",
        "@events where occurred_at == datetime(id) count",
        "@events where on_day.add_months(1).not_a_function() == 0 count",
        "@events where on_day.not_a_function().year == 0 count",
        "@events where on_day.not_a_function().add_days(1).year == 0 count",
        "@events where on_day.diff_days(\"2023-02-29\") == 0 count",
        "@events where on_day.diff_days(occurred_at) == 0 count",
        "@events where on_day.diff_months(\"2023-02-29\") == 0 count",
    ] {
        assert!(engine.run(script).is_err(), "{script}");
    }
    assert!(engine
        .run("@events where on_day.add_days(\"1\") == on_day count")
        .is_err());
    assert_eq!(
        engine
            .eval::<i64>("let days = (); @events where on_day.add_days(days) == () count")
            .unwrap(),
        2
    );
    assert_eq!(
        engine
            .eval::<i64>("@events[1] do update on_year = on_day.year")
            .unwrap(),
        1
    );
    assert_eq!(engine.eval::<i64>("@events[1].on_year").unwrap(), 2024);
    for script in [
        "@events[1] do update on_year = on_day.diff_hours(\"2024-02-28\")",
        "@events[1] do update on_year = occurred_at.diff_days(on_day)",
        "@events[1] do update on_year = occurred_at.add_months(1.5).year",
        "@events[1] do update on_year = on_day.format(\"%Q\")",
    ] {
        assert!(engine.run(script).is_err(), "{script}");
        assert_eq!(engine.eval::<i64>("@events[1].on_year").unwrap(), 2024);
    }
    assert_eq!(
        engine.eval::<String>("@events[1].occurred_at").unwrap(),
        "2024-02-29T12:30:45"
    );
    assert_eq!(
        engine.eval::<String>("@events[1].occurred_at_tz").unwrap(),
        "2024-02-29T12:30:45+00:00"
    );
    assert_eq!(
        engine
            .eval::<i64>("@events where occurred_at == \"2024-02-29T12:30:45Z\" count")
            .unwrap(),
        1
    );
    assert_eq!(
        engine
            .eval::<i64>("@events where occurred_at_tz == \"2024-02-29T07:30:45-05:00\" count")
            .unwrap(),
        1
    );
    assert_eq!(
        engine
            .eval::<i64>("@events where occurred_at_tz == \"2024-02-29T12:30:45Z\" count")
            .unwrap(),
        1
    );
    assert_eq!(
        engine
            .eval::<i64>("@events[2] do update occurred_at = \"2025-01-03T13:00:00\"")
            .unwrap(),
        1
    );
    assert_eq!(
        engine.eval::<String>("@events[2].occurred_at").unwrap(),
        "2025-01-03T13:00:00"
    );
    assert_eq!(
        engine
            .eval::<i64>("@events[2] do update occurred_at_tz = \"2025-01-03T13:00:00\"")
            .unwrap(),
        1
    );
    assert_eq!(
        engine.eval::<String>("@events[2].occurred_at_tz").unwrap(),
        "2025-01-03T13:00:00+00:00"
    );
    engine
        .eval::<Map>("@events[5] do insert occurred_at_tz = \"2000-02-29T12:00:00+02:00\"")
        .unwrap();
    assert_eq!(
        engine.eval::<String>("@events[5].occurred_at_tz").unwrap(),
        "2000-02-29T10:00:00+00:00"
    );
    for invalid in ["2024-02-29", "2024-02-30T12:00:00", "not-a-date"] {
        let script = format!("@events[2] do update occurred_at = \"{invalid}\"");
        assert!(engine.run(&script).is_err(), "{script}");
    }
    assert_eq!(
        engine
            .eval::<i64>("@events where on_day == () count")
            .unwrap(),
        2
    );
    assert_eq!(
        engine
            .eval::<i64>("@events[2] do update on_day = \"2025-01-03\"")
            .unwrap(),
        1
    );
    assert_eq!(
        engine.eval::<String>("@events[2].on_day").unwrap(),
        "2025-01-03"
    );
    assert_eq!(
        engine
            .eval::<String>("(@events[3] do insert on_day = \"2000-02-29\").on_day")
            .unwrap(),
        "2000-02-29"
    );
    for invalid in ["2023-02-29", "2024-2-29", "2024-01-01T00:00:00"] {
        let script = format!("@events[1] do update on_day = \"{invalid}\"");
        assert!(engine.run(&script).is_err(), "{script}");
        let script = format!("@events where on_day == \"{invalid}\" count");
        assert!(engine.eval::<i64>(&script).is_err(), "{script}");
        let script = format!("@events[4] do insert on_day = \"{invalid}\"");
        assert!(engine.run(&script).is_err(), "{script}");
        assert_eq!(
            engine.eval::<i64>("@events where id == 4 count").unwrap(),
            0
        );
        assert_eq!(
            engine.eval::<String>("@events[1].on_day").unwrap(),
            "2024-02-29"
        );
    }
    assert_eq!(
        engine
            .eval::<i64>("@events[2] do update on_day = ()")
            .unwrap(),
        1
    );
    assert_eq!(
        engine
            .eval::<i64>("@events where on_day == () count")
            .unwrap(),
        2
    );
    assert_eq!(
        engine
            .eval::<i64>("@events[1] do update on_day = on_day.add_days(1)")
            .unwrap(),
        1
    );
    assert_eq!(
        engine.eval::<String>("@events[1].on_day").unwrap(),
        "2024-03-01"
    );
    engine
        .eval::<Map>("@events[6] do insert on_day = \"2024-01-31\"")
        .unwrap();
    assert_eq!(
        engine
            .eval::<i64>("@events where id == 6 && on_day.add_months(1) == \"2024-02-29\" count")
            .unwrap(),
        1
    );
    assert_eq!(
        engine
            .eval::<i64>("@events[6] do update on_day = on_day.add_months(1)")
            .unwrap(),
        1
    );
    assert_eq!(
        engine.eval::<String>("@events[6].on_day").unwrap(),
        "2024-02-29"
    );
    engine
        .eval::<Map>("@events[7] do insert on_day = \"9999-12-31\"")
        .unwrap();
    assert_eq!(
        engine
            .eval::<i64>("@events where id == 7 && on_day.add_months(0) == on_day count")
            .unwrap(),
        1
    );
    assert_eq!(
        engine
            .eval::<i64>("@events[6] do update on_day = today()")
            .unwrap(),
        1
    );
    assert_eq!(
        engine
            .eval::<i64>("@events where id == 6 && on_day == today() count")
            .unwrap(),
        1
    );
    assert_eq!(
        engine
            .eval::<i64>("@events where id == 6 && on_day.add_days(1) == today().add_days(1) count")
            .unwrap(),
        1
    );
    assert_eq!(
        engine
            .eval::<i64>("@events[1] do update occurred_at = now(), occurred_at_tz = now()")
            .unwrap(),
        1
    );
    for script in [
        "@events where id == 1 && occurred_at <= now() count",
        "@events where id == 1 && occurred_at_tz <= now() count",
        "@events where id == 1 && now().year == today().year count",
    ] {
        assert_eq!(engine.eval::<i64>(script).unwrap(), 1, "{script}");
    }
}

#[test]
fn sqlite_iso_date_reads_and_writes() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let db = runtime
        .block_on(Database::connect("sqlite::memory:"))
        .unwrap();
    exercise_date_time_fields(&runtime, db);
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
fn sqlite_explicit_fields_and_values_disambiguate_names() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let (_db, backend) = runtime.block_on(setup());
    let engine = engine(backend, 100);

    // `age` is both a field and a variable; each explicit form picks one side.
    assert_eq!(
        engine
            .eval::<rhai_db_interop::rhai::Array>("let age = 30; @users where @{age} == {{age}}")
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        engine
            .eval::<rhai_db_interop::rhai::Array>(
                "let age = 1000; @users where @{age} < {{age + 1}}"
            )
            .unwrap()
            .len(),
        engine
            .eval::<rhai_db_interop::rhai::Array>("@users::all")
            .unwrap()
            .len()
    );
    assert_eq!(
        engine
            .eval::<i64>("let age = 2; @users[42] do update age = @{age} + {{age}}")
            .unwrap(),
        1
    );
    assert_eq!(engine.eval::<i64>("@users[42].age").unwrap(), 32);
    assert!(engine
        .run("@users where @{nope} == 1")
        .unwrap_err()
        .to_string()
        .contains("unknown field `@{nope}`"));
    assert!(engine
        .run("let x = true; @users where {{x}}")
        .unwrap_err()
        .to_string()
        .contains("standalone filter"));
    assert!(engine
        .run("@{age}")
        .unwrap_err()
        .to_string()
        .contains("only valid inside a database expression"));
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
            .eval::<i64>("@users[42] do update age = if age > 30 { age - 10 } else { 0 }")
            .unwrap(),
        1
    );
    assert_eq!(engine.eval::<i64>("@users[42].age").unwrap(), 24);
    assert_eq!(
        engine.eval::<i64>("@users[42] do update age = 34").unwrap(),
        1
    );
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
                target: Some(rhai_db_interop::Read::Key(vec![Dynamic::from(45_i64)])),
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
                target: Some(rhai_db_interop::Read::Key(vec![Dynamic::from(45_i64)])),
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
    assert!(matches!(records, rhai_db_interop::ReadResult::Records(records) if records.len() == 2));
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

#[tokio::test(flavor = "current_thread")]
async fn sqlite_transactions_work_from_a_blocking_console_thread() {
    let backend = Arc::new(transaction_backend().await);
    let result = tokio::task::spawn_blocking(move || {
        let session = Arc::new(backend.session());
        let console = engine(session.clone(), 100);
        console
            .run("@>begin; @users[42] do update age = 31")
            .unwrap();
        assert_eq!(console.eval::<i64>("@users[42].age").unwrap(), 31);
        drop(console);
        drop(session);
        engine(Arc::new(backend.session()), 100).eval::<i64>("@users[42].age")
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(result, 30);
}

// MySQL has no time zone aware column type, so only naive timestamps and dates
// are exercised.
#[cfg(feature = "db-mysql")]
pub(super) fn exercise_mysql_date_time(runtime: &tokio::runtime::Runtime, db: DatabaseConnection) {
    runtime
        .block_on(db.execute_unprepared(
            "CREATE TABLE events (
                id INTEGER PRIMARY KEY, on_day DATE, on_year INTEGER, occurred_at DATETIME(6)
            );
            INSERT INTO events (id, on_day, occurred_at) VALUES
                (1, '2024-02-29', '2024-02-29 12:30:45'),
                (2, NULL, NULL)",
        ))
        .unwrap();
    let mut backend = SeaOrmBackend::new(db).unwrap();
    backend.register::<naive_events::Entity>("events").unwrap();
    let engine = engine(Arc::new(backend), 100);

    assert_eq!(
        engine.eval::<String>("@events[1].on_day").unwrap(),
        "2024-02-29"
    );
    assert_eq!(
        engine.eval::<String>("@events[1].occurred_at").unwrap(),
        "2024-02-29T12:30:45"
    );
    for (script, expected) in [
        ("@events where occurred_at.year == 2024 count", 1),
        ("@events where occurred_at.month == 2 count", 1),
        ("@events where occurred_at.day == 29 count", 1),
        ("@events where occurred_at.hour == 12 count", 1),
        ("@events where occurred_at.minute == 30 count", 1),
        ("@events where occurred_at.second == 45 count", 1),
        (
            "@events where occurred_at == datetime(\"2024-02-29T13:30:45+01:00\") count",
            1,
        ),
        (
            "@events where occurred_at.format(\"%Y-%m-%d %H:%M:%S\") == \"2024-02-29 12:30:45\" count",
            1,
        ),
        (
            "@events where occurred_at.add_minutes(1) == \"2024-02-29T12:31:45Z\" count",
            1,
        ),
        (
            "@events where occurred_at.sub_hours(1) == \"2024-02-29T11:30:45Z\" count",
            1,
        ),
        (
            "@events where occurred_at.add_months(6) == \"2024-08-29T12:30:45Z\" count",
            1,
        ),
        (
            "@events where occurred_at.truncate(\"minute\") == \"2024-02-29T12:30:00Z\" count",
            1,
        ),
        (
            "@events where occurred_at.truncate(\"month\") == \"2024-02-01T00:00:00Z\" count",
            1,
        ),
        (
            "@events where occurred_at.diff_minutes(\"2024-02-29T12:29:45Z\") == 1 count",
            1,
        ),
        (
            "@events where occurred_at.diff_seconds(\"2024-02-29T12:30:46Z\") == -1 count",
            1,
        ),
        (
            "@events where occurred_at.diff_seconds(\"2024-02-29T12:30:44.5Z\") == 0 count",
            1,
        ),
        (
            "@events where occurred_at.diff_seconds(\"2024-02-29T12:30:45.5Z\") == 0 count",
            1,
        ),
        (
            "@events where occurred_at.diff_months(\"2024-01-31T12:30:45Z\") == 1 count",
            1,
        ),
        (
            "@events where occurred_at.diff_months(\"2024-01-31T12:30:45.1Z\") == 0 count",
            1,
        ),
        (
            "@events where occurred_at.diff_years(\"2025-02-28T12:30:45Z\") == -1 count",
            1,
        ),
        ("@events where occurred_at.diff_months(()) == () count", 2),
        ("@events where on_day.year == 2024 count", 1),
        ("@events where on_day.month == 2 count", 1),
        ("@events where on_day.day == 29 count", 1),
        (
            "@events where on_day.truncate(\"month\") == \"2024-02-01\" count",
            1,
        ),
        (
            "@events where on_day.truncate(\"year\") == \"2024-01-01\" count",
            1,
        ),
        (
            "@events where on_day.add_days(1) == date(\"2024-03-01\") count",
            1,
        ),
        (
            "@events where on_day.sub_days(1) == \"2024-02-28\" count",
            1,
        ),
        (
            "@events where on_day.add_months(12) == \"2025-02-28\" count",
            1,
        ),
        (
            "@events where on_day.add_years(1) == \"2025-02-28\" count",
            1,
        ),
        (
            "@events where on_day.diff_days(\"2024-03-01\") == -1 count",
            1,
        ),
        (
            "@events where on_day.diff_months(\"2024-01-31\") == 1 count",
            1,
        ),
        (
            "@events where on_day.diff_months(\"2024-03-31\") == -1 count",
            1,
        ),
        (
            "@events where on_day.diff_months(\"2024-03-28\") == 0 count",
            1,
        ),
        (
            "@events where on_day.diff_years(\"2020-02-29\") == 4 count",
            1,
        ),
        (
            "@events where on_day.diff_years(\"2025-02-27\") == 0 count",
            1,
        ),
        (
            "@events where on_day.format(\"date: %d/%m/%Y %%\") == \"date: 29/02/2024 %\" count",
            1,
        ),
        ("@events where on_day.format(\"%Y\") == () count", 1),
        ("@events where on_day.add_days(1) == () count", 1),
    ] {
        assert_eq!(engine.eval::<i64>(script).unwrap(), expected, "{script}");
    }
    for script in [
        "@events where on_day.format(\"%H\") == \"12\" count",
        "@events where on_day.truncate(\"hour\") == on_day count",
        "@events where occurred_at.truncate(\"week\") == occurred_at count",
        "@events where on_day == date(\"2023-02-29\") count",
        "@events where occurred_at == datetime(\"invalid\") count",
    ] {
        assert!(engine.run(script).is_err(), "{script}");
    }
    assert_eq!(
        engine
            .eval::<i64>("@events[1] do update on_year = on_day.year")
            .unwrap(),
        1
    );
    assert_eq!(engine.eval::<i64>("@events[1].on_year").unwrap(), 2024);
    assert_eq!(
        engine
            .eval::<i64>("@events[2] do update occurred_at = \"2025-01-03T13:00:00\"")
            .unwrap(),
        1
    );
    assert_eq!(
        engine.eval::<String>("@events[2].occurred_at").unwrap(),
        "2025-01-03T13:00:00"
    );
    assert_eq!(
        engine
            .eval::<i64>("@events[1] do update occurred_at = now()")
            .unwrap(),
        1
    );
    for script in [
        "@events where id == 1 && occurred_at <= now() count",
        "@events where id == 1 && now().year == today().year count",
        "@events where id == 1 && on_day < today() count",
    ] {
        assert_eq!(engine.eval::<i64>(script).unwrap(), 1, "{script}");
    }
}
