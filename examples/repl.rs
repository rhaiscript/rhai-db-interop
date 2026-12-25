//! A small interactive console over an in-memory SQLite database.
//!
//! ```sh
//! cargo run --example repl --features db-sea-orm,db-sqlite
//! ```
//!
//! It wires every `db::console` helper to a [`Repl`]: read-only mode
//! (`:readonly`), a confirmation policy that declines whole-table writes until
//! `:allow-broad on`, completion (`:models`, `:fields`), syntax help (`:syntax`),
//! table output, and
//! rollback of an open transaction when the session ends.

use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use rhai_db_interop::console::{self, ReadOnlyMode, Repl};
use rhai_db_interop::rhai::Engine;
use rhai_db_interop::{self as db, sea_orm::SeaOrmBackend};
use sea_orm::{ConnectOptions, ConnectionTrait, Database};

mod user {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "users")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: i32,
        pub name: String,
        pub age: i32,
        pub active: bool,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime = tokio::runtime::Runtime::new()?;
    // One connection keeps the in-memory database and a manual transaction together.
    let mut options = ConnectOptions::new("sqlite::memory:");
    options.max_connections(1);
    let connection = runtime.block_on(Database::connect(options))?;
    runtime.block_on(connection.execute_unprepared(
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, age INTEGER NOT NULL, active BOOLEAN NOT NULL);
         INSERT INTO users VALUES (1, 'Ann', 30, 1), (2, 'Bea', 18, 1), (3, 'Cal', 12, 0);",
    ))?;

    let mut backend = SeaOrmBackend::new(connection)?;
    backend.register::<user::Entity>("users")?;
    // Each console gets its own session, so its transaction is private.
    let session = Arc::new(backend.session());

    let mode = ReadOnlyMode::new(false);
    let allow_broad = Arc::new(AtomicBool::new(false));
    let guarded = console::read_only(session.clone(), &mode);
    let policy = allow_broad.clone();
    let guarded = console::confirm_mutations(guarded, move |_, mutation| {
        policy.load(Ordering::SeqCst) || !console::is_broad_mutation(mutation)
    });

    let mut engine = Engine::new();
    db::register(&mut engine, guarded.clone())?;

    let stdin = io::stdin();
    println!("Database console. Try `@users::all`, `@users where age > 17`, or :help");
    Repl::new(&engine, guarded)
        .read_only(mode)
        .command("allow-broad", "on|off: whole-table writes", {
            let allow_broad = allow_broad.clone();
            move |args| {
                match args {
                    ["on"] => allow_broad.store(true, Ordering::SeqCst),
                    ["off"] => allow_broad.store(false, Ordering::SeqCst),
                    [] => {}
                    _ => return Err("usage: :allow-broad [on|off]".to_owned()),
                }
                let state = if allow_broad.load(Ordering::SeqCst) {
                    "allowed"
                } else {
                    "declined"
                };
                Ok(format!("whole-table writes are {state}"))
            }
        })
        .on_exit(|| session.rollback_if_open())
        .run(stdin.lock(), io::stdout())?;
    Ok(())
}
