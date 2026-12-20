# rhai-db-interop

## Database syntax (experimental)

The default `db` feature exposes backend-neutral reads and mutations.
An application implements `db::Backend`, registers model metadata and field types locally, and
provides the backend through `db::register` on a Rhai engine. The optional
`db-sea-orm` feature provides a SeaORM 2.x adapter.

```rhai
@users[42].email
@users.alice.email
@orders["acme", 42].status
@users where active && age > minimum
@users where search in name
@users where search !in name
@users where age in [18, 30]
@users where name like "Ann%"
@users where active order -age limit 10
@users where active order age desc, name asc limit 10
@users[42] do update age = age + 1
@users where active do delete
```

`.alice` is a literal string key and requires a single-field key; brackets
accept up to 16 non-null Rhai expressions in declared key order. An explicitly
keyed insert must not also provide a key field in its assignments or patch.
Subsequent property
and index access applies to the returned record. A bare `@users` is not a
valid expression. A keyed lookup returns a map or an error; a filtered read
returns an array of maps. Filtered arrays are limited to 100 records by
default; `db::register_with_limit` configures the
limit. Exceeding it is an error, not a truncated result. Positional reads use
primary-key order by default, and explicit ordering uses keys as tie-breakers.
Each sort field may use `+`/`-` or `asc`/`desc`, but not both; bare fields
sort ascending. Ordering by expressions is not supported.
An operator after an order field can instead be parsed as a Rhai operation on
the query result, so the read may run before that operation succeeds or fails.

The SeaORM adapter uses an application's existing pool and entity types:

```rust,ignore
use std::sync::Arc;
use rhai_db_interop::{db::{self, sea_orm::SeaOrmBackend}, rhai::Engine};

let mut backend = SeaOrmBackend::new(pool.clone())?;
backend.register::<users::Entity>("users")?;
let mut engine = Engine::new();
db::register(&mut engine, Arc::new(backend))?;
```

Each backend uses one pool. Database calls block until a dedicated
worker completes the asynchronous query. When called from async application
code, run the Rhai evaluation on a separate blocking thread (for Tokio, use
`spawn_blocking` and await it) and keep the runtime driving the pool alive.
Calling it directly on a single-threaded runtime that drives the pool can
deadlock. The worker cannot detect every stalled external runtime.
When independent backends share one PostgreSQL pool, shutting down one backend
while others are active has intermittently reported database errors. Testing
has confirmed that an update can commit despite such an error. The same
behavior was reproduced with direct SeaORM calls across short-lived Tokio
runtimes; the responsible component is not yet established.

The SeaORM adapter supports scalar reads, ordering, pagination, counts,
drafts, and insert/update/delete. Inline updates can use field expressions and
compound assignments (`+=`, `-=`, `*=`, `/=`, `%=`); they execute atomically
in the database. For example, `age += 1` is equivalent to `age = age + 1`.
Ordering accepts up to 32 fields and inline insert/update accepts up to 64
assignments. An unfiltered write requires `::all`;
literal `where true` (including `(true)`) is rejected for reads and writes.
A standalone filter name must be a database column, not a Rhai variable or
constant; variables can still supply values in expressions such as
`where age > minimum`. Explicit expressions such as `where cond == true` are
allowed and can match every row. The array cap also applies to explicit limits.
Interactive confirmation and built-in read-only mode are not yet implemented.

An application can wrap a backend with a mutation policy. For example, this
rejects all database syntax writes while permitting reads:

```rust,ignore
let guarded = rhai_db_interop::db::guard_mutations(backend, |_, _| {
    Err("database is read-only".into())
});
rhai_db_interop::db::register(&mut engine, guarded)?;
```

The callback receives the model name and proposed mutation; returning an error
prevents the backend mutation. No callback means writes remain allowed. Script
expressions are evaluated before the callback, and backend-specific validation
may happen afterward. A guard does not prevent other access to the database;
use database permissions for a stronger read-only boundary.

Filters support comparisons, boolean and numeric operators, explicit null
checks, `coalesce`, and string matching. String containment follows
the database's `LIKE` and collation behavior; `%` and `_` in the search value
are literal, not wildcards, including for `starts_with` and `ends_with`.
In contrast, `name like "Ann%"` passes a raw SQL pattern, so `%` and `_`
remain wildcards. These forms currently require a
captured string or `()` as the search value, not another field. Unsupported
field types and functions return errors. Membership in an array uses SQL
`IN`/`NOT IN`, binds up to 500 elements, and rejects `()` elements; an empty
array produces false/true respectively. Date/time conversion, lazy relations,
and transactions are not yet implemented.

SeaORM rejects inserts before writing when a model has unsupported result
fields. Other failures while fetching or converting an inserted record can
still occur after the insert has committed.

Registering DB syntax also registers `like` as an engine-wide custom operator
with the precedence of `in`. It can replace an existing custom operator named
`like`, and reserves that name throughout the engine. No general non-DB
implementation of the operator is installed.

Filters support field and variable names, primitive literals, arithmetic,
comparisons, `&&`, `||`, `??`, and common string and numeric SQL functions.
Zero-argument functions can be written as properties, such as `name.len` or
`age.floor`; functions with arguments use methods, such as
`name.replace("a", "b")`, or function calls such as `lower(name)`.
`substring` uses SQL's one-based indexing. Column-free subexpressions are
evaluated once in Rhai and bound as values, except database-specific date/time
functions. SeaORM lowers `round` (optionally with integer precision), `floor`,
`ceil`/`ceiling`, `abs`, and `sign` to SQL. SQLite's `floor` and `ceil` require
SQLite to be built with `SQLITE_ENABLE_MATH_FUNCTIONS`; otherwise the database
returns an error. Two-argument PostgreSQL `round` casts its value to `numeric`.
PostgreSQL substring indexes are cast to `integer` and out-of-range values
produce a database error.
Rounding, precision limits, and other numeric behavior follow the database;
for example, SQLite treats negative rounding precision as zero.
Arithmetic involving columns uses the database's native numeric,
division-by-zero, and NULL semantics; for example, SQLite returns NULL for
division by zero. A name matching both a field and a Rhai variable is an
error before a query; unsupported expressions are rejected. With a column,
`== ()` means `IS NULL` and `!= ()` means `IS NOT NULL`; variables containing
`()` use ordinary SQL null comparison behavior. Backends must
validate key types and query capabilities before issuing a request.

Date/time expressions are represented for backends that support them, including
`.year`, `.add_months(1)`, `.diff_days(other)`, `.truncate("day")`,
`.format("%Y-%m-%d")`, `date(...)`, `datetime(...)`, `today()`, and `now()`.
Formatting supports `%Y`, `%m`, `%d`, `%H`, `%M`, `%S`, and `%%`; backends
must reject unsupported semantics. Adding or subtracting months or years clamps
an out-of-range day to the end of the resulting month. A backend implementing
date/time parsing must expose a configurable default timezone and reject
ambiguous or nonexistent local times. In comparisons against date/time fields,
the backend converts ISO 8601 string parameters according to the field type.

The syntax grammar and generated registration live in `src/db/database.ungram`
and `src/db/database.generated`. Use the graph-based version of
`rhai-syntax-gen` to regenerate or check the latter with
`rhai-syntax-gen --grammar src/db/database.ungram --output src/db/database.generated`
(add `--check` to verify it without writing).

## Testing

Run `cargo test --features db-sea-orm --test db` for the mock and SQLite
tests. For PostgreSQL, set `RHAI_TEST_POSTGRES_URL` to a dedicated test
database with permission to create schemas, then run:

```text
cargo test --features db-sea-orm --test db postgres_ -- --ignored --skip postgres_shared_pool_concurrency --skip postgres_pool_cross_runtime_control --test-threads=1
```

Each PostgreSQL test creates and removes a unique schema; interrupted tests
may leave schemas behind. The two excluded tests reproduce an unresolved
shared-pool write-outcome risk described in `DB-HANDOFF.md`.

## License

MIT. The original `rhai-console` copyright and license are preserved in
`LICENSE-rhai-console`.
