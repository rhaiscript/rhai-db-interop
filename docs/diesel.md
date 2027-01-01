# Diesel integration

Feature `db-diesel` (Diesel 2.4, synchronous, over an r2d2 pool). Models are described with a
`DieselTable`; SQL is built with `sea-query` and bound through a custom `QueryFragment`.
No async runtime is needed.

## 1. Dependencies

```toml
[dependencies]
rhai-db-interop = { version = "0.3", features = ["db-diesel", "db-sqlite"] }  # or db-postgres / db-mysql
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

Composite keys: `.primary_key(["account", "id"])`. At least one key column is required.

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
Set a fixed offset before creating sessions with `set_default_timezone(-300)?`
(minutes east of UTC, from -1439 to 1439) for timezone-aware fields. The default
is UTC; IANA zones and DST are not supported. Timezone-free fields return
offset-free strings, preserve offset-free input, and reject offset-bearing writes.

> [!WARNING]
> In-memory SQLite exists per connection: use `max_size(1)` for `:memory:`.

## Notes

- Filters and update expressions use `@{field}` for an explicit column and `{{expr}}` for a Rhai
  value when names clash; see [name clashes](syntax-tutorial.md#resolving-name-clashes).
- JSON columns (`ColumnType::Json`/`JsonBinary`) are read and written as JSON text; PostgreSQL needs `jsonb`.
- PostgreSQL-only array columns (`ColumnType::Array(RcOrArc::new(ColumnType::Text))`; bool, integer, float or text elements) map to Rhai arrays. See the [reference](reference.md#3-filter-expressions).
- UUID columns (feature `db-uuid`) are read as lower-case hyphenated strings and written from any string `uuid` accepts. SQLite and MySQL store them as 16 bytes (`BLOB`/`BINARY(16)`).
- Decimal columns (feature `db-decimal` or `db-big-decimal`) are Rhai `Decimal` values; writes also accept integers and floats. Values that cannot be represented exactly are read errors on PostgreSQL and MySQL. SQLite has no exact decimal type: declare the column `REAL`, as it is read as a float.
- Choose either `db-decimal` for Diesel `rust_decimal` values or `db-big-decimal` for Diesel `BigDecimal` values; the features are mutually exclusive. `BigDecimal` is converted to Rhai `Decimal` exactly or rejected.
- `db-diesel` enables `rust_decimal`'s Diesel integrations whenever either decimal feature is selected; only the chosen representation is used by this adapter.
- Diesel pools have no explicit close; dropping releases connections.
- The `with` relation clause is not supported; reads using it fail with an explicit error.
- Syntax: [tutorial](syntax-tutorial.md). Semantics: [reference](reference.md).
