# rhai-db-interop

Database query syntax for [Rhai](https://rhai.rs), as a [custom syntax](https://rhai.rs/book/engine/custom-syntax.html) you register on an `Engine`.

Well suited to **admin consoles**: a compact, guarded query DSL for administrators to do ad hoc CRUD operations on databases.

## Example

```js
@users[42].email                                    // keyed lookup
@users where active && age > minimum order -age limit 10
let age = 18;
@users where @{age} > {{age}}                       // field vs Rhai variable
@users[42] do update age += 1                       // atomic update
@users where age < 18 do delete
```

> [!WARNING]
> Experimental: syntax and APIs may change.

## Features

- Supports [SeaORM](docs/sea-orm.md), [Diesel](docs/diesel.md) and [SQLx](docs/sqlx.md) with all their database backends, or implement your own with `Backend`
- Basic CRUD: Lookups, filters, ordering, paging, counts, inserts, updates, deletes
- Parameterised queries - scripts _never_ write raw SQL
- Guard rails: `::all` required for unfiltered writes, row cap, read-only mode, mutation hooks
- Transactions: `@>begin`/`@>commit`/`@>rollback`, `@>transaction { }`
- Introspection: `@users describe`, models/fields listing for completion
- Console helpers, concise `:syntax` help and a ready-made line REPL (`db::console::Repl`, `examples/repl.rs`)

> [!NOTE]
> Reads return whole records as object maps. Pick fields in Rhai instead.
>
> Calculated columns, column aliases, aggregates and joins are not supported (`with` relations: SeaORM only);
> see[what is not supported](docs/syntax-tutorial.md#12-what-is-not-supported).

## Quick start

```toml
# SeaORM with SQLite
rhai-db-interop = { version = "0.3", features = ["db-sea-orm", "db-sqlite"] }
```

```rust,ignore
use std::sync::Arc;
use rhai_db_interop::{self as db, sea_orm::SeaOrmBackend, rhai::Engine};

let mut backend = SeaOrmBackend::new(pool.clone())?;
backend.register::<users::Entity>("users")?;

let mut engine = Engine::new();
db::register(&mut engine, Arc::new(backend))?;
let name: String = engine.eval("@users[42].name")?;
```

## Documentation

| Guide | Content |
|---|---|
| [Syntax tutorial](docs/syntax-tutorial.md) | Step by step, lookup to transactions |
| [SeaORM](docs/sea-orm.md) | Feature `db-sea-orm` |
| [SQLx](docs/sqlx.md) | Feature `db-sqlx` |
| [Diesel](docs/diesel.md) | Feature `db-diesel` |
| [Reference](docs/reference.md) | Semantics, functions, limits, caveats |
| [DB-HANDOFF.md](DB-HANDOFF.md) | Design spec and status |

## Cargo features

| Feature | Provides |
|---|---|
| _(none)_ | Syntax, `Backend` trait, `register*`, `guard_mutations`: implement `Backend` yourself |
| `db-sea-orm` / `db-sqlx` / `db-diesel` | ORM adapters |
| `db-sqlite` / `db-postgres` / `db-mysql` | Drivers (at least one per adapter) |
| `db-uuid` | UUID columns, exchanged with scripts as strings |
| `db-decimal` | Decimal columns using `rust_decimal` in the adapter and Rhai |
| `db-big-decimal` | Decimal columns using `BigDecimal` in the adapter, converted to Rhai's `Decimal` |

`db-decimal` and `db-big-decimal` are mutually exclusive. Both enable Rhai's `decimal` feature.

> [!WARNING]
> Rhai's `no_index`, `no_object`, and `no_custom_syntax` features are incompatible with this crate;
> enabling them causes compilation to fail because the required Rhai APIs are unavailable.

> [!WARNING]
> The backend-neutral crate, Diesel adapter, and a synchronous custom `Backend` do not require
> Rhai's `sync` feature. Enable it if your host or backend needs Rhai values to cross thread
> boundaries. 
>
> The SeaORM and SQLx adapters require it.

> [!NOTE]
> Timezone-free fields use offset-free timestamps and reject offset-bearing writes.
>
> For timezone-aware fields, offset-free inputs default to UTC.
> Call `backend.set_default_timezone` (with the offset in minutes east of UTC)
> before creating sessions.
>
> IANA time zones and DST are not supported.

## Development

Grammar: `src/database.ungram`; regenerate `src/database.generated.rs` with
`rhai-syntax-gen --grammar src/database.ungram --output src/database.generated.rs`.

```sh
cargo test --features db-sea-orm,db-sqlite,db-postgres --test db
cargo test --features db-sqlx,db-sqlite,db-postgres --test db
cargo test --features db-diesel,db-sqlite,db-postgres --test db
```

PostgreSQL/MySQL tests are `#[ignore]`d. Set `RHAI_TEST_POSTGRES_URL` (role must create schemas) or
`RHAI_TEST_MYSQL_URL` (use `127.0.0.1`), then:

```sh
cargo test --features db-sea-orm,db-sqlite,db-postgres --test db postgres_ -- --ignored --skip postgres_shared_pool_concurrency --skip postgres_pool_cross_runtime_control --test-threads=1
```

### Known limitations

- For MySQL add `db-mysql` and filter on `mysql`.
- Diesel needs `libmariadb-dev`.
- MySQL rejects `TimestampWithTimeZone` columns.
- The two skipped tests are explained in `DB-HANDOFF.md`.
