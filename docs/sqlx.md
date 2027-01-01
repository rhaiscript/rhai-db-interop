# SQLx integration

Feature `db-sqlx` (SQLx 0.9). SQLx has no entity metadata, so each model is described with a
`SqlxTable`. SQL is built with `sea-query` and bound through SQLx.

## 1. Dependencies

```toml
[dependencies]
rhai-db-interop = { version = "0.3", features = ["db-sqlx", "db-sqlite"] }  # or db-postgres / db-mysql
sqlx = { version = "0.9", features = ["runtime-tokio", "sqlite"] }
tokio = { version = "1", features = ["rt-multi-thread", "macros"] }
```

## 2. Describe tables

Columns are listed in result order. Types must match the database schema; they drive parameter
conversion and range checks. `ColumnType` is `sea_query::ColumnType`, re-exported.

```rust,ignore
use rhai_db_interop::sqlx::{ColumnType, SqlxTable};

let users = SqlxTable::new("users")
    .column("id", ColumnType::Integer)
    .column("name", ColumnType::Text)
    .column("age", ColumnType::Integer)
    .column("active", ColumnType::Boolean)
    .column("email", ColumnType::Text).nullable()
    .primary_key(["id"]);

let orders = SqlxTable::new("orders")
    .column("account", ColumnType::Text)
    .column("id", ColumnType::Integer)
    .column("status", ColumnType::Text)
    .primary_key(["account", "id"]);        // composite key, declared order
```

Modifiers apply to the most recently added column:

| Modifier | Meaning |
|---|---|
| `.nullable()` | column may be `NULL` |
| `.has_default()` | database supplies a default on insert |
| `.generated()` | database generates the value |

A table needs at least one key column, and all key columns must be declared columns. There is no crate-imposed key-count limit.

## 3. Register

```rust,ignore
use std::sync::Arc;
use rhai_db_interop::{self as db, sqlx::SqlxBackend, rhai::Engine};

let pool = sqlx::SqlitePool::connect("sqlite::memory:").await?;

let mut backend = SqlxBackend::new(pool.clone())?;   // SqlitePool, PgPool or MySqlPool
backend.register("users", users)?;
backend.register("orders", orders)?;

let mut engine = Engine::new();
db::register(&mut engine, Arc::new(backend))?;
```

`SqlxBackend::new` accepts anything convertible to `SqlxPool`. Variants:
`db::register_with_limit`, `db::register_read_only`.

## 4. Run scripts

Calls block on a dedicated worker. From async code use `tokio::task::spawn_blocking` and keep
the pool's runtime alive.

```rust,ignore
let n: i64 = tokio::task::spawn_blocking(move || engine.eval("@users where active count"))
    .await??;
```

## 5. Sessions, guards, time zones

Identical to the [SeaORM guide](sea-orm.md#5-sessions-and-transactions): `backend.session()`,
`rollback_if_open()`, `db::guard_mutations(..)`, `set_default_timezone(..)`.
Set a fixed offset before creating sessions with `set_default_timezone(-300)?`
(minutes east of UTC, from -1439 to 1439) for timezone-aware fields. The default
is UTC; IANA zones and DST are not supported. Timezone-free fields return
offset-free strings, preserve offset-free input, and reject offset-bearing writes.

## Notes

- Filters and update expressions use `@{field}` for an explicit column and `{{expr}}` for a Rhai
  value when names clash; see [name clashes](syntax-tutorial.md#resolving-name-clashes).
- JSON columns (`ColumnType::Json`/`JsonBinary`) are read and written as JSON text; PostgreSQL needs `jsonb`.
- PostgreSQL-only array columns (`ColumnType::Array(RcOrArc::new(ColumnType::Text))`; bool, integer, float or text elements) map to Rhai arrays. See the [reference](reference.md#3-filter-expressions).
- UUID columns (feature `db-uuid`) are read as lower-case hyphenated strings and written from any string `uuid` accepts. SQLite and MySQL store them as 16 bytes (`BLOB`/`BINARY(16)`).
- Decimal columns (feature `db-decimal` or `db-big-decimal`) are Rhai `Decimal` values; writes also accept integers and floats. `BigDecimal` values that cannot be represented exactly are read errors. SQLite has no exact decimal type: declare the column `REAL`, as it is read as a float.
- Choose either `db-decimal` for SQLx `rust_decimal` values or `db-big-decimal` for SQLx `BigDecimal` values; the features are mutually exclusive.
- **Known limitation:** MySQL's `db-decimal` decoder can round values with excessive fractional precision instead of rejecting them; use `db-big-decimal` to reject unrepresentable values.
- Inserts use `RETURNING` where supported, so post-insert triggers cannot break the read-back.
- The `with` relation clause is not supported; reads using it fail with an explicit error.
- Syntax: [tutorial](syntax-tutorial.md). Semantics: [reference](reference.md).
