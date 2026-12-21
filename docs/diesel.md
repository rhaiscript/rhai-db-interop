# Diesel integration

Feature `db-diesel` (Diesel 2.4, synchronous, over an r2d2 pool). Models are described with a
`DieselTable`; SQL is built with `sea-query` and bound through a custom `QueryFragment`.
No async runtime is needed.

## 1. Dependencies

```toml
[dependencies]
rhai-db-interop = { version = "0.1", features = ["db-diesel", "db-sqlite"] }  # or db-postgres / db-mysql
diesel = { version = "2.4", features = ["r2d2", "sqlite"] }
```

MySQL needs `libmariadb-dev` (or `libmysqlclient-dev`) and `pkg-config`. Use `127.0.0.1`, not
`localhost`, in MySQL URLs.

## 2. Describe tables

Columns are listed in result order; types must match the schema.

```rust,ignore
use rhai_db_interop::diesel::{ColumnType, DieselTable};

let users = DieselTable::new("users")
    .column("id", ColumnType::Integer)
    .column("name", ColumnType::Text)
    .column("age", ColumnType::Integer)
    .column("active", ColumnType::Boolean)
    .column("email", ColumnType::Text).nullable()
    .primary_key(["id"]);
```

| Modifier | Meaning |
|---|---|
| `.nullable()` | column may be `NULL` |
| `.has_default()` | database supplies a default on insert |
| `.generated()` | database generates the value |

Composite keys: `.primary_key(["account", "id"])`. 1–16 key columns required.

## 3. Register

```rust,ignore
use std::sync::Arc;
use diesel::r2d2::{ConnectionManager, Pool};
use diesel::sqlite::SqliteConnection;
use rhai_db_interop::{self as db, diesel::DieselBackend, rhai::Engine};

let pool = Pool::builder()
    .build(ConnectionManager::<SqliteConnection>::new("app.db"))?;

let mut backend = DieselBackend::new(pool.clone())?;  // SQLite, Pg or MySQL r2d2 pool
backend.register("users", users)?;

let mut engine = Engine::new();
db::register(&mut engine, Arc::new(backend))?;
```

Variants: `db::register_with_limit`, `db::register_read_only`.

## 4. Run scripts

```rust,ignore
let n: i64 = engine.eval("@users where active count")?;
```

## 5. Sessions, guards, time zones

Same API as the [SeaORM guide](sea-orm.md#5-sessions-and-transactions): `backend.session()`,
`rollback_if_open()`, `db::guard_mutations(..)`, `set_default_timezone(..)`.

> [!WARNING]
> In-memory SQLite exists per connection: use `max_size(1)` for `:memory:`.

## Notes

- JSON columns (`ColumnType::Json`/`JsonBinary`) are read and written as JSON text; PostgreSQL needs `jsonb`.
- PostgreSQL-only array columns (`ColumnType::Array(RcOrArc::new(ColumnType::Text))`; bool, integer, float or text elements) map to Rhai arrays. See the [reference](reference.md#3-filter-expressions).
- Diesel pools have no explicit close; dropping releases connections.
- The `with` relation clause is not supported; reads using it fail with an explicit error.
- Syntax: [tutorial](syntax-tutorial.md). Semantics: [reference](reference.md).
