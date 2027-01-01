# SeaORM integration

Feature `db-sea-orm` (SeaORM 2.x). Entities are registered directly; key order and field
metadata come from the entity definition.

## 1. Dependencies

```toml
[dependencies]
rhai-db-interop = { version = "0.3", features = ["db-sea-orm", "db-sqlite"] }  # or db-postgres / db-mysql
sea-orm = { version = "2", features = ["runtime-tokio", "with-chrono", "sqlx-sqlite", "macros"] }
tokio = { version = "1", features = ["rt-multi-thread", "macros"] }
```

## 2. Define entities

Use your existing entities. Composite keys are declared with several `primary_key` fields.

```rust,ignore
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
```

## 3. Register models

```rust,ignore
use std::sync::Arc;
use rhai_db_interop::{self as db, sea_orm::SeaOrmBackend, rhai::Engine};

let pool = sea_orm::Database::connect("sqlite::memory:").await?;

let mut backend = SeaOrmBackend::new(pool.clone())?;
backend.register::<users::Entity>("users")?;     // name used in scripts: @users
backend.register::<orders::Entity>("orders")?;

let mut engine = Engine::new();
db::register(&mut engine, Arc::new(backend))?;
```

- The first argument is the script-facing name; duplicates are rejected.
- Entities need at least one key field. The adapter adds no key-count cap, but SeaORM 2.x's
  derived composite-key type supports at most 12 fields.
- Relations for `with` are registered after both entities, using SeaORM's `Related` impls and
  batch loaders:

  ```rust,ignore
  backend.register_has_many::<authors::Entity, posts::Entity>("authors", "posts")?; // @authors::all with posts
  backend.register_has_one::<posts::Entity, authors::Entity>("posts", "author")?;   // @posts[1] with author
  ```

  The relation name must not match a column or another relation of that model.
- Models with unsupported result field types reject inserts before writing.
- Filters and update expressions use `@{field}` for an explicit column and `{{expr}}` for a Rhai
  value when names clash; see [name clashes](syntax-tutorial.md#resolving-name-clashes).
- JSON columns (`ColumnType::Json`/`JsonBinary`) are read and written as JSON text; PostgreSQL needs `jsonb`.
- PostgreSQL-only array columns (`ColumnType::Array(RcOrArc::new(ColumnType::Text))`; bool, integer, float or text elements) map to Rhai arrays. See the [reference](reference.md#3-filter-expressions).
- UUID columns (feature `db-uuid`) are read as lower-case hyphenated strings and written from any string `uuid` accepts. SQLite and MySQL store them as 16 bytes (`BLOB`/`BINARY(16)`).
- Decimal columns (feature `db-decimal` or `db-big-decimal`) are Rhai `Decimal` values; writes also accept integers and floats. `BigDecimal` values that cannot be represented exactly are read errors. SQLite has no exact decimal type: declare the column `REAL`, as it is read as a float.
- Entity fields of type `Decimal` need `db-decimal`; fields of type `BigDecimal` need `db-big-decimal` and are converted to `Decimal` on read. The two features are mutually exclusive.
- **Known limitation:** MySQL's `db-decimal` decoder can round values with excessive fractional precision instead of rejecting them; use `db-big-decimal` to reject unrepresentable values.

Variants: `db::register_with_limit` (row cap), `db::register_read_only`.

## 4. Run scripts

Calls block until a dedicated worker finishes the async query. From async code, evaluate on a
blocking thread and keep the pool's runtime alive:

```rust,ignore
let name: String = tokio::task::spawn_blocking(move || engine.eval("@users[1].name"))
    .await??;
```

Calling directly on a single-threaded runtime that drives the pool can deadlock.

## 5. Sessions and transactions

One session per console; sharing a session shares its transaction.

```rust,ignore
let session = Arc::new(backend.session());
db::register(&mut engine, session.clone())?;
// before an exit that skips Drop:
session.rollback_if_open()?;
```

Dropping the last session handle rolls back an open transaction.

## 6. Guarding writes

```rust,ignore
let guarded = db::guard_mutations(session.clone(), |model, mutation| {
    confirm(model, mutation)   // return Err(..) to deny
});
let names = guarded.model_names()?;   // for completion
db::register(&mut engine, guarded)?;
```

## 7. Time zones

`backend.set_default_timezone(-300)?` (before creating sessions) interprets
offset-free inputs to timezone-aware fields at UTC−05:00. The argument is
minutes east of UTC, from -1439 to 1439; the default is 0. IANA names and DST
are not supported. Timezone-free fields return offset-free strings, preserve
offset-free input, and reject offset-bearing writes.

> [!WARNING]
> Shared PostgreSQL pools can report spurious errors when one backend shuts down while others
> are active (see [`DB-HANDOFF.md`](../DB-HANDOFF.md)).

## Notes

- Date/time rules: [reference](reference.md). Syntax: [tutorial](syntax-tutorial.md).
