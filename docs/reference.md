# Reference

Detailed rules, limits and caveats. Start with the [syntax tutorial](syntax-tutorial.md); for setup
see [SeaORM](sea-orm.md), [SQLx](sqlx.md) and [Diesel](diesel.md).

The crate itself (no feature flags) provides the backend-neutral syntax. An application implements
`Backend`, registers model metadata and field types, and passes the backend to `register`.

## Contents

1. [Reads](#1-reads)
2. [Writes](#2-writes)
3. [Filter expressions](#3-filter-expressions)
4. [Date and time](#4-date-and-time)
5. [SQLite timestamps](#5-sqlite-timestamps)
6. [Transactions and sessions](#6-transactions-and-sessions)
7. [Runtime and pools](#7-runtime-and-pools)
8. [Guards and read-only mode](#8-guards-and-read-only-mode)
9. [Metadata and completion](#9-metadata-and-completion)
10. [Engine registration](#10-engine-registration)
11. [Grammar](#11-grammar)

## 1. Reads

| Rule | Detail |
|---|---|
| Result shape | Keyed lookup: a map or an error. Filtered read: array of maps. A bare `@users` is invalid |
| Keys | `.alice` is a literal string and needs a single-field key. Brackets accept any number of non-null expressions in declared key order; the count must match the model key. No crate-imposed key-count limit; database limits still apply |
| Row cap | 100 by default (`register_with_limit` changes it). Exceeding it is an error, never a truncation. Applies to explicit `limit` too |
| Default order | Primary-key order. Explicit ordering uses keys as tie-breakers |
| Order fields | No grammar count limit; `+`/`-` or `asc`/`desc` per field, not both; bare fields ascend; no expressions |
| `::all` | Required for unfiltered writes. Literal `where true` (including `(true)`) is rejected for reads and writes |
| Standalone filter names | Must be database columns, not Rhai variables or constants. Variables can still supply values (`where age > minimum`) |
| Explicit tautologies | `where cond == true` is allowed and can match every row |
| `with` (SeaORM only) | `with a, b` (no duplicates, no grammar count limit) follows `order` and precedes `offset`/shape. Allowed on keyed, filtered and `first`/`last`/`limit`/`tail` reads; rejected with `count`/`exists` and writes. Each record gains one key per relation: an array of maps (has-many) or a map/`()` (has-one, belongs-to). More than the row cap of related rows for one parent is an error. Unknown relations error; SQLx and Diesel reject `with` |
| Lazy relations | `@@model where f` / `@@model::all` (+ optional `order`, `offset`) returns an immutable `Relation` with parameter values captured at construction; no query runs. `@(q) [where] [order] [with] [offset] [shape]` extends and runs it: `where` is ANDed with the relation's filter, `order`/`offset` may be set only once in total. Read-only (no write body), keyed lookups unsupported, bound to the registration that built it. Works on all adapters |

An operator following an order field can instead parse as a Rhai operation on the query result, so
the read may run before that operation succeeds or fails.

## 2. Writes

| Rule | Detail |
|---|---|
| Keyed insert | Must not also provide a key field in its assignments or patch |
| Assignments | No grammar count limit for inline insert/update assignments |
| Compound operators | `+= -= *= /= %=` execute atomically in the database |
| Ordering | Not allowed before a write (no `order`, `offset`, `limit`) |
| Unsupported result fields | SeaORM rejects inserts before writing. Other failures while fetching or converting the inserted record can still occur after commit |
| Insert read-back | SQLx and Diesel use `RETURNING` where available; otherwise the row is read back by key |

## 3. Filter expressions

Filters accept field and variable names, primitive literals, arithmetic, comparisons, `&&`, `||`,
`??`, `if` expressions, and the functions in the [tutorial](syntax-tutorial.md#functions).

### Names and values

- A bare name that is both a field and a Rhai variable is an error before the query runs. Use
  `{{expr}}` to evaluate a Rhai block once and bind its value, and `@{field}` to force a model field
  (`where @{age} == {{age}}`). Names in a double block are never resolved as fields.
  `{{...}}` cannot be a standalone filter. `@{field}` outside a database expression errors.
- Double blocks must have adjacent opening and closing braces. If positions are unavailable
  (including with Rhai's `no_position` feature), nested blocks are accepted without that check.
- Explicit field references work in filters and update expressions; ordering and assignment targets
  use bare names, and insert values cannot reference database fields.
- Column-free subexpressions are evaluated once in Rhai and bound as values, except database-specific
  date/time functions.
- With a column, `== ()` means `IS NULL` and `!= ()` means `IS NOT NULL`. Variables holding `()` use
  ordinary SQL null comparison.
- JSON fields (`Json`/`JsonBinary`) are exchanged as JSON text: reads return the document as a
  string, writes accept a string and reject invalid JSON. Use `parse_json` in Rhai. On PostgreSQL
  the column must be `jsonb`.
- Array fields (PostgreSQL only; text, boolean, integer and float elements) read as Rhai arrays
  and are written from Rhai arrays (`()` elements are rejected). Filters support `x in tags`,
  `x !in tags`, `tags.contains(x)` (`x = ANY(tags)`) and `tags.len` (`cardinality(tags)`).
  Declare them as `ColumnType::Array(..)`; SQLite and MySQL reject them.
- Unsupported field types, functions and expressions return errors. Backends validate key types and
  capabilities before issuing a request.

### Conditionals and null folding

- `if`/`else if`/`else` becomes `CASE WHEN`; a missing `else` is `NULL`. Each branch must be a
  single expression. A single block around an `if` has the same behavior; `{{if ...}}` forces
  Rhai evaluation instead.
- Constant conditions are folded: a true arm ends the chain, a false or `()` arm is dropped.
- `??` drops leading `()` operands, stops after the first non-null constant, and collapses to one
  operand when only one remains.

### String matching

| Form | Behaviour |
|---|---|
| `contains`, `starts_with`, `ends_with`, `x in field` | Follow the database's `LIKE` and collation. `%` and `_` in the search value are literal |
| `field like "A%"` | Raw SQL pattern; wildcards keep their meaning |
| `field matches "^a.c$"` | Regular expression, in the database's own syntax (`~` on PostgreSQL, case-sensitive `REGEXP_LIKE` on MySQL; use `(?i)` for case-insensitive). Rejected on SQLite, which has no built-in regex |
| `field ilike "a%"` | Like `like`, but ignores case: `ILIKE` on PostgreSQL, `LOWER(field) LIKE LOWER(pattern)` elsewhere |

Search values must be captured strings or `()`, not other fields.

### Membership

`field in [..]` uses SQL `IN`/`NOT IN`, binds up to 500 elements and rejects `()` elements. An empty
array yields false (`in`) or true (`!in`).

### Numeric behaviour

- With either `db-decimal` or `db-big-decimal` (not both), `Decimal` fields are arithmetic fields and compare against Rhai decimals, integers and floats.
- Arithmetic on columns uses the database's native numeric, division-by-zero and NULL rules (SQLite
  returns NULL for division by zero).
- `round`, `floor`, `ceil`/`ceiling`, `abs`, `sign` lower to SQL. SQLite's `floor`/`ceil` need
  `SQLITE_ENABLE_MATH_FUNCTIONS`, otherwise the database errors.
- Two-argument PostgreSQL `round` casts its value to `numeric`. SQLite treats negative precision as zero.
- `substring` is one-based. PostgreSQL casts its indexes to `integer`; out-of-range values error.

## 4. Date and time

| Rule | Detail |
|---|---|
| Date fields | `YYYY-MM-DD` strings in comparisons, inserts, updates and nullable results |
| Validation | Invalid dates and timestamps are rejected; `date(v)`/`datetime(v)` validate captured ISO strings |
| Timestamp without time zone | Reads return an offset-free ISO timestamp; offset-free writes preserve the clock time. Offset-bearing writes are rejected |
| Timestamp with time zone | Reads represent instants with an offset. Offset-free writes use the configured default offset; explicit offsets take precedence |
| Timestamp comparisons | Offset-free values use the field's semantics. For timezone-free fields, explicit-offset comparison values are converted to UTC before comparison; writes with offsets are rejected |
| Default offset | `backend.set_default_timezone(-300)?` before creating sessions sets the fixed offset for timezone-aware fields in minutes east of UTC (`-300` is UTC−05:00, `330` is UTC+05:30). Values must be between -1439 and 1439; the default is 0. IANA zones and DST are not supported |
| Parts | `.year .month .day`; timestamps also `.hour .minute .second`. PostgreSQL offset timestamp parts are extracted in UTC. PostgreSQL execution is not yet verified |
| Add/subtract | `add_`/`sub_` + `years months days` (timestamps also `hours minutes seconds`), integer operands. Month/year arithmetic clamps at month end |
| Differences | `diff_days` is the first date minus the second in whole calendar days. `diff_months`/`diff_years` are signed whole units: the earlier value is advanced with month-end clamping and incomplete units are discarded; reversing arguments reverses the sign |
| Timestamp differences | `diff_days/hours/minutes/seconds` truncate toward zero; `diff_months/years` follow the whole-unit rule using UTC time and fractional seconds |
| `truncate(unit)` | `year`, `month`, `day`; timestamps also `hour`, `minute`, `second` |
| `format(pattern)` | `%Y %m %d %%`; timestamps also `%H %M %S` (UTC). Double quotes, backslashes, control characters and other directives are rejected |
| `today()`, `now()` | Database's current UTC date/timestamp. SQLite's `now()` has millisecond resolution |
| Not implemented | Other date/time functions |

## 5. SQLite timestamps

- Timestamp predicates compare ISO text and integer Unix seconds using UTC as a reference
  for timezone-free values (including fractional seconds), not raw representations.
- Accepted text: `YYYY-MM-DD[ T]HH:MM[:SS[.fraction]][Z|+/-HH:MM]` within SQLite's date range. Leap
  seconds and Julian-day values are unsupported. Dates outside the range yield NULL.
- Input finer than nanoseconds is rejected if precision would be lost. Chrono values read back have
  nanosecond precision.
- This conversion prevents ordinary timestamp indexes from serving these predicates.
- Ordering uses native storage order and needs a consistent, strictly comparable representation per
  column.

> [!NOTE]
> MySQL has no time-zone-aware timestamp column, so `TimestampWithTimeZone` columns are rejected there.

## 6. Transactions and sessions

| Rule | Detail |
|---|---|
| Commands | `@>begin`, `@>commit`, `@>rollback` span evaluations; `@>transaction { }` commits on success and rolls back on an escaping error, returning the block's value |
| Autocommit | Standalone commands autocommit |
| Nesting | Nested transactions and manual closes inside a block are rejected |
| Sessions | Create a distinct `Arc::new(backend.session())` per console; sharing a session shares its transaction |
| Drop | Dropping the last session handle rolls back an open transaction |
| Hard exit | If destructors won't run, call `session.rollback_if_open()?` (returns whether a manual transaction was rolled back). It cannot interrupt a running block transaction |
| Commit failure | Outcome can be unknown |
| Runtime | Keep the pool's runtime alive through cleanup |

## 7. Runtime and pools

- **Async adapters (SeaORM, SQLx):** each backend uses one pool; calls block until a dedicated worker
  finishes the async query. From async code, run Rhai on a blocking thread (Tokio: `spawn_blocking`)
  and keep the runtime driving the pool alive. Calling directly on a single-threaded runtime that
  drives the pool can deadlock; the worker cannot detect every stalled external runtime.
- **Diesel:** synchronous over r2d2; no runtime needed.

> [!WARNING]
> **Open issue:** when independent backends share one PostgreSQL pool, shutting one down while others
> are active has intermittently reported database errors, and an update can commit despite such an
> error. It was reproduced with direct SeaORM calls across short-lived Tokio runtimes; the cause is
> not established. See `DB-HANDOFF.md`.

## 8. Guards and read-only mode

- `register_read_only(&mut engine, backend)` rejects mutations but allows reads and drafts;
  `register_read_only_with_limit` also sets the cap.
- `guard_mutations(backend, |model, mutation| ...)` wraps a backend. The callback receives the model
  name and proposed mutation; returning an error prevents it. No callback means writes are allowed.
- Script expressions are evaluated before the callback; backend validation may happen afterwards.
- The crate has no built-in confirmation prompt; the host implements it, including cancellation.
  `db::console::confirm_mutations` wraps a backend with a host-supplied decision. See §8a.

> [!CAUTION]
> A guard does not stop other access to the database. Use database permissions for a real boundary.

```rust,ignore
let session = Arc::new(backend.session());
let guarded = db::guard_mutations(session.clone(), move |model, mutation| {
    host_confirm(model, mutation) // Err on denial or cancellation
});
let names = guarded.model_names()?;
db::register(&mut engine, guarded)?;
// before an exit that bypasses Drop:
session.rollback_if_open()?;
```

## 8a. Console helpers and the REPL

`db::console` has no console dependency; a host calls it with the backend registered on its engine.

| Helper | Use |
|---|---|
| `ReadOnlyMode` + `read_only(backend, &mode)` | Runtime-toggled read-only mode (alternative to `register_read_only`) |
| `confirm_mutations(backend, f)`, `describe_mutation`, `is_broad_mutation` | Host-supplied approval before each write; `is_broad_mutation` flags `::all` updates/deletes |
| `complete_models`, `complete_fields` | Completion candidates by prefix |
| `format_result`, `format_records` | Tables for arrays of maps, `Field \| Value` for a map, `NULL` for `()` |
| `Repl` | A line-oriented loop over any `BufRead`/`Write` |

`Repl::new(&engine, backend)` evaluates each line in one persistent scope, so variables and open
transactions survive between lines. A failing line prints `error: ...` and the session continues; a
line ending in `\` continues on the next. Writes print their affected-row count. Commands start
with `:`: `:help`, `:syntax`, `:models [prefix]`, `:fields <model> [prefix]`, `:quit`; `.read_only(mode)` adds
`:readonly [on|off]` and `.command(name, help, handler)` adds your own. `.on_exit(|| session.rollback_if_open())`
runs at `:quit` or end of input and reports `rolled back the open transaction`. Use it because process
exit skips destructors. Line editing, history and key-based completion stay in the host, which can
feed lines from any editor. `examples/repl.rs` is a complete SQLite console:

```sh
cargo run --example repl --features db-sea-orm,db-sqlite
```

## 9. Metadata and completion

- `@users describe` prints a `Field | Info` table through Rhai's print handler and returns `()`
  without fetching rows. It shows only backend-exposed fields, script-facing types, key order, and
  known nullability, defaults, generated values and insert requirements.
- SeaORM reads entity definitions, not the live schema, so unreported properties stay unknown.
- `Backend::model_names()` lists visible models (SeaORM does so without querying); `Backend::model(name)`
  gives visible fields. Other backends may return an unsupported-operation error.

## 10. Engine registration

Registering the syntax also registers `like`, `ilike` and `matches` as engine-wide custom operators with the precedence of
`in`. It can replace an existing custom operator of any of these names and reserves those names for the whole
engine. No general non-DB implementation is installed.

## 11. Grammar

The grammar is `src/database.ungram`; `src/database.generated.rs` is generated from it. Regenerate or
check with the graph-based `rhai-syntax-gen`:

```sh
rhai-syntax-gen --grammar src/database.ungram --output src/database.generated.rs          # write
rhai-syntax-gen --grammar src/database.ungram --output src/database.generated.rs --check  # verify
```
