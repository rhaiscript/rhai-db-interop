# rhai-db-interop

## Database syntax (experimental)

The default `db` feature exposes backend-neutral reads and mutations.
An application implements `Backend`, registers model metadata and field types locally, and
provides the backend through `register` on a Rhai engine. The optional
`db-sea-orm` feature provides a SeaORM 2.x adapter, and `db-sqlx` provides a
SQLx adapter using registered `SqlxTable` definitions. `db-diesel` provides a
synchronous Diesel adapter over an r2d2 pool using `DieselTable` definitions
(it uses `sea-query` internally to build SQL). Enable `db-sqlite`,
`db-postgres` and/or `db-mysql` to select the database drivers (at least one is required
for either adapter).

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
default; `register_with_limit` configures the
limit. Exceeding it is an error, not a truncated result. Positional reads use
primary-key order by default, and explicit ordering uses keys as tie-breakers.
Each sort field may use `+`/`-` or `asc`/`desc`, but not both; bare fields
sort ascending. Ordering by expressions is not supported.
An operator after an order field can instead be parsed as a Rhai operation on
the query result, so the read may run before that operation succeeds or fails.

The SeaORM adapter uses an application's existing pool and entity types:

```rust,ignore
use std::sync::Arc;
use rhai_db_interop::{self as db, sea_orm::SeaOrmBackend, rhai::Engine};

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
Interactive confirmation is not yet implemented.

`@users describe` prints a `Field | Info` table through Rhai's print handler
and returns `()`, without fetching records. It shows only fields exposed by
the backend, their script-facing types, primary-key order, and any known
nullability, defaults, generated values, or insert requirements. SeaORM
uses entity definitions rather than inspecting the live database schema, so
unreported properties and defaults remain unknown.

For host-side completion, `Backend::model_names()` returns visible model names
when the backend supports enumeration; `Backend::model(name)` supplies visible
fields. SeaORM lists registered models without querying the database. Other
backends may return an unsupported-operation error.

SeaORM sessions support `@>begin`, `@>commit`, and `@>rollback` across
evaluations, and `@>transaction { ... }` commits its block on success or
rolls it back on an escaping error. A block returns its value. Nested
transactions and manual closes inside a block are rejected. Standalone
commands autocommit. Create a distinct `Arc::new(backend.session())` for
each console and register that session on its engine; sharing the same session
shares its transaction. Dropping the last session handle rolls back an open
transaction. Hosts that terminate without running destructors must explicitly
call `session.rollback_if_open()?` before exiting; it returns whether a manual
transaction was rolled back. It cannot interrupt a running block transaction.
Keep the pool's runtime alive through cleanup.
Commit failures can have an unknown outcome.

Use `register_read_only(&mut engine, backend)` to reject database mutations
through that registration while permitting reads and drafts.
`register_read_only_with_limit` also accepts an array cap.

An application can wrap a backend with a mutation policy. For example, this
rejects all database syntax writes while permitting reads:

```rust,ignore
let guarded = rhai_db_interop::guard_mutations(backend, |_, _| {
    Err("database is read-only".into())
});
rhai_db_interop::register(&mut engine, guarded)?;
```

The callback receives the model name and proposed mutation; returning an error
prevents the backend mutation. No callback means writes remain allowed. Script
expressions are evaluated before the callback, and backend-specific validation
may happen afterward. A guard does not prevent other access to the database;
use database permissions for a stronger read-only boundary.
An interactive host can use this callback to request confirmation, but must
implement its own prompt and cancellation handling.

For a future console integration, keep a session handle while registering a
guarded clone on the engine. The same guarded backend exposes completion
metadata, and Rhai's print handler receives `describe` output:

```rust,ignore
let session = Arc::new(backend.session());
let guarded = db::guard_mutations(session.clone(), move |model, mutation| {
    host_confirm(model, mutation) // return an error on denial or cancellation
});
let names = guarded.model_names()?;
db::register(&mut engine, guarded)?;
// Run multiple evaluations on engine; before an exit that bypasses Drop:
session.rollback_if_open()?;
```

The host provides `host_confirm`, printing, completion and exit handling.
This crate does not depend on a console, and actual REPL integration has not
been verified.

Filters support comparisons, boolean and numeric operators, explicit null
checks, `coalesce`, and string matching. String containment follows
the database's `LIKE` and collation behavior; `%` and `_` in the search value
are literal, not wildcards, including for `starts_with` and `ends_with`.
In contrast, `name like "Ann%"` passes a raw SQL pattern, so `%` and `_`
remain wildcards. These forms currently require a
captured string or `()` as the search value, not another field. Unsupported
field types and functions return errors. Membership in an array uses SQL
`IN`/`NOT IN`, binds up to 500 elements, and rejects `()` elements; an empty
array produces false/true respectively. SeaORM supports date fields as
`YYYY-MM-DD` strings, including comparisons, inserts, updates and nullable
results. Invalid dates/timestamps are rejected. SeaORM lowers `.year`,
`.month`, `.day`, `.hour`, `.minute`, and `.second` on appropriate date/time
fields for SQLite and PostgreSQL; PostgreSQL execution of these operations
is not yet verified. PostgreSQL offset timestamp parts are extracted in UTC,
independent of the database session timezone. Date fields support `.add_days(n)`, `.sub_days(n)`,
`.add_months(n)`, `.sub_months(n)`, `.add_years(n)` and `.sub_years(n)` with
integer operands; month and year arithmetic clamps at month end.
`date_field.diff_days(other_date)` returns the first date minus the second in
whole calendar days. `diff_months` and `diff_years` return signed whole
calendar units: the earlier date is advanced with month-end clamping, and
incomplete units are discarded. Reversing the arguments reverses the sign.
Timestamps support adding and subtracting years, months,
days, hours, minutes, and seconds; `diff_days`, `diff_hours`, `diff_minutes`,
and `diff_seconds` truncate elapsed units toward zero. Timestamp `diff_months`
and `diff_years` use the same whole-calendar-unit rule, including the UTC time
and fractional seconds. `.truncate(unit)`
accepts `year`, `month`, and `day` for dates, and also `hour`, `minute`,
and `second` for timestamps. Timestamp operations use UTC.
SQLite returns
NULL for dates outside its supported range. Date fields also support
`.format(pattern)`: the supported directives are `%Y`, `%m`, `%d`, and `%%`;
timestamps also support `%H`, `%M`, and `%S` in UTC. Double quotes,
backslashes, control characters, and other directives are rejected.
`date(value)` and `datetime(value)` validate
captured ISO strings. `today()` and `now()` use the database's current UTC
date and timestamp; SQLite's `now()` has millisecond resolution.
Offset-free timestamps are treated as UTC, and explicit
offsets are normalized to UTC. Call
`backend.set_default_timezone("America/New_York")?` before creating sessions
to interpret offset-free timestamps in an IANA timezone; ambiguous or
nonexistent local times are rejected. Explicit offsets take precedence.
`today()` and extracted timestamp parts remain UTC. Other date/time functions
and lazy relations are not yet implemented.
SQLite timestamp predicates compare ISO text and integer Unix seconds as
instants, including fractional seconds, rather than comparing their raw
representations. Stored offset-free timestamps are assumed UTC. SQLite text
must use `YYYY-MM-DD[ T]HH:MM[:SS[.fraction]][Z|+/-HH:MM]` within SQLite's
supported date range; leap seconds and Julian-day values are unsupported.
Input timestamps finer than nanoseconds are rejected if precision would be
lost. The conversion prevents ordinary timestamp indexes from serving these
predicates. Ordering still uses native storage order and requires a consistent,
strictly comparable representation per column. SeaORM's Chrono values have
nanosecond precision when reading records.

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
The common formatting subset is `%Y`, `%m`, `%d`, `%H`, `%M`, `%S`, and `%%`;
backends must reject unsupported semantics. Adding or subtracting months or years clamps
an out-of-range day to the end of the resulting month. A backend implementing
date/time parsing must convert ISO 8601 string parameters according to the
field type. SeaORM defaults offset-free timestamps to UTC or a configured IANA
timezone and rejects ambiguous or nonexistent local times.

The syntax grammar and generated registration live in `src/database.ungram`
and `src/database.generated`. Use the graph-based version of
`rhai-syntax-gen` to regenerate or check the latter with
`rhai-syntax-gen --grammar src/database.ungram --output src/database.generated`
(add `--check` to verify it without writing).

## Testing

Run `cargo test --features db-sea-orm,db-sqlite,db-postgres --test db` for the mock and SQLite
tests. For PostgreSQL, set `RHAI_TEST_POSTGRES_URL` to a dedicated test
database with permission to create schemas, then run:

```text
cargo test --features db-sea-orm,db-sqlite,db-postgres --test db postgres_ -- --ignored --skip postgres_shared_pool_concurrency --skip postgres_pool_cross_runtime_control --test-threads=1
```

Each PostgreSQL test creates and removes a unique schema; interrupted tests
may leave schemas behind. The two excluded tests reproduce an unresolved
shared-pool write-outcome risk described in `DB-HANDOFF.md`.

MySQL tests (`mysql_`, ignored) need `RHAI_TEST_MYSQL_URL` (for example
`mysql://root:ci-only-password@127.0.0.1:3306/rhai_test`; use `127.0.0.1`, as
the Diesel client treats `localhost` as a Unix socket). Diesel's MySQL driver
needs the client library (`libmysqlclient-dev` or `libmariadb-dev`) installed,
and so does any build that enables `db-diesel` with `db-mysql`. MySQL has no
time zone aware timestamp column, so `TimestampWithTimeZone` columns are
rejected there.

## License

MIT. The original `rhai-console` copyright and license are preserved in
`LICENSE-rhai-console`.
