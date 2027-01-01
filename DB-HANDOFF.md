# Rhai DB interop: master handoff

**Extraction note:** This document originated in `rhai-console` and retains
historical references to its console integration. Database syntax, backends,
tests, and future implementation now belong in `rhai-db-interop`. This crate
registers directly on a Rhai engine and has no `rhai-console` dependency.
Console-specific script tests were converted to engine script tests; actual
console/REPL integration remains unverified. The generator remains in Rhai.
Console integration is optional work in Phase 7, not a Phase 3
completion requirement.
The branch's original console integration and tests are preserved for reference
in `migration/rhai-console-integration.patch`, based on `rhai-console` commit
`3033840` against `041f457`. The patch is not built or required by this crate.

This is the complete project plan and current handoff. Keep the whole plan
up to date as decisions and implementation progress change; do not replace it
with a slice-specific summary. The DSL design and semantics below are the
master specification; implementation proceeds in stages and may be incomplete
without changing that specification. Do not silently drop, weaken, or alter a
planned feature to fit the current implementation, parser, or an adapter.
Report a design conflict and obtain a decision before changing agreed syntax or
semantics. The DB layer stays outside Rhai core.

## Goal

Build a reusable custom-syntax generator in the **Rhai repository**, then use
it to create a standalone ORM/DB interface in **`rhai-db-interop`**.
SeaORM is the first backend; Diesel and SQLx follow together, independently
of each other and SeaORM; REST is a separate slice.

## Decision — multi-column ordering syntax

Ordering supports any number of keys, for example `order name asc, age desc` or
`order +name, -age`. Bare fields sort ascending. For each field, `+`/`-` and
`asc`/`desc` are alternatives and cannot be combined. Duplicate or unknown
fields are rejected before the backend read. Computed sort expressions are not
supported; Rhai may parse an operator after the field as an operation on the
query result, so the read can occur before that operation succeeds or fails.
The old generator expanded per-key choices exponentially; the graph generator
allows the explicit direction syntax.

The Diesel, SQLx, and REST review below is an API-level assessment, not
validation against real adapters or services.

## Implementation strategy

The phases describe the full scope, not a requirement to finish the complete
Phase 2 DSL before starting Phase 3. Implement and validate vertical slices,
while keeping the entire DSL as the design target:

1. Review the shared contract against the complete DSL and representative
   Diesel, SQLx, and REST cases. Establish a backend-neutral direction without
   treating untested adapter capabilities or provisional types as final.
2. Revise the read contract for explicit selections and result shapes needed
   by the first slice: keyed lookups return one map or an error; unshaped
   `where` reads return all matches as an array, subject to a configurable cap
   (default 100) with an error on overflow. Preserve the explicit-literal
   versus variable-null distinction. Keep the design extensible to the other
   planned shapes without pretending those operations are implemented.
3. Define session isolation and async runtime/connection ownership before
   introducing SeaORM execution. Use a synchronous Rhai-facing boundary that
   waits for a dedicated async worker and accepts an application's existing
   SeaORM 2.x pool. The application registers its existing model entities;
   one console uses one pool for now. The typical console is a separate
   executable, not the server. Its pool's runtime must nevertheless remain
   live while the console blocks. Async hosts must run the synchronous console
   on a separate blocking thread, for example with `spawn_blocking(...).await`,
   so the runtime driving the pool remains live. Tokio does not reliably
   distinguish direct async calls from `spawn_blocking` through its public
   runtime handle, so document and test this host responsibility rather than
   promising an automatic safety check. Keep transaction guarantees explicitly
   unimplemented until their own slice.
4. Implement keyed and filtered SeaORM reads with native facilities and a real
   database. Validate standalone and async-hosted operation, including a
   current-thread host, along with key types, collisions, SQL nulls, malformed
   input, backend failures, result shapes, and cap overflow. Unsupported
   expressions and capabilities must fail explicitly.
5. Expand the shared representation, grammar, and SeaORM adapter together for
   ordering, offset, first/last, count, exists/!exists, and
   date/time. Then add writes and safeguards, followed by transactions.
   Relations (`with`) and lazy relations are later advanced work (Phase 6);
   console integration is Phase 7. Validate each capability end to end; a mock
   implementation alone does not complete a feature.
6. Implement Diesel and SQLx independently in their combined slice, then REST
   independently. Test actual backend guarantees and report unsupported
   operations; never silently approximate the master DSL.

Do not implement speculative infrastructure for every later feature before the
first real read works. Conversely, do not freeze the shared contract or call
Phase 2 complete merely because the first slice works. Update this entire
handoff with progress and newly agreed decisions after each slice.

## Current state

- The Rhai syntax generator is complete. Do not silently change intended
  syntax to accommodate a generator limitation; report a design issue if the
  existing APIs cannot support the intended semantics.
- This crate always provides the backend-neutral contract (no `db` feature):
  reads, mutations, and expression translation, tested with a mock backend:
  `src/database.ungram`, `src/database.generated.rs`, `src/registration.rs`,
  `src/expression.rs`, tests under `tests/`, and registration through
  `db::register` on a Rhai engine.
- Features are `db-sea-orm`, `db-sqlx` (adapters), and `db-sqlite`,
  `db-postgres`, `db-mysql` (drivers). An adapter without a driver is a `compile_error!`.
- The backend-neutral crate and Diesel adapter do not enable Rhai's `sync`
  feature, and implementing a synchronous custom `Backend` does not require it.
  Enable it when the host or backend needs Rhai values to cross thread
  boundaries. The SeaORM and SQLx adapters enable it because their async
  workers send Rhai values between threads. Rhai's `no_index`, `no_object`,
  and `no_custom_syntax` features are incompatible because this crate requires
  Rhai's arrays, maps, and custom-syntax APIs.
  Shared SQL translation lives in `src/backends/sql.rs`.
- The `db-sea-orm` feature provides a SeaORM 2.x adapter with an
  application-supplied pool, registered entities, a dedicated worker, typed
  result shapes, and a configurable array cap (default 100). Real SQLite and
  PostgreSQL tests cover core reads and writes. SQLite tests also cover scripts,
  pool shutdown and current-thread async hosting through `spawn_blocking`.
- The shared contract includes `Read::{Key, Filter, Selection, Count}`,
  `Selection{condition, order, offset, limit}`, and
  `Mutation::{Insert, Update, Delete}` with `MutationResult::{Record, Count}`.
  SeaORM executes selection order/offset/limit, count, and the CRUD contract
  natively, with SQLite tests. Writes reject order, offset, and limit.
  `Assignment::value` is now a `Condition`, not a `Dynamic`; custom backend
  implementers must translate symbolic expressions as well as captured values.
  `AssignmentOp::Rem` was added; backends must handle or explicitly reject it.
- The combined `@` grammar (`src/database.ungram`, generated into an
  approximately 93 KB `database.generated.rs`) implements: keyed lookups (`@m[k]`, `@m.name`),
  `where` filters, `::all`, the read shorthand without `::all` when an
  `order`/`offset`/shape clause follows, `order` (unbounded keys), `offset`,
  `first`, `last`, `limit n`, `tail n`, `count`, `exists`, drafts
  (`@m::new`, `@m::new => map`), `do insert`, `do update`, and `do delete`
  (key, filter, and `::all` targets; patch with `=>` or unbounded inline
  assignments). Updates also support `+=`, `-=`, `*=`, `/=`, and `%=`. The
  grammar and model metadata accept unbounded key lists.
  `first`/`last`/`count`/etc. are positional and remain usable as variable or
  field names.
- The adapter supports basic scalar result fields, comparisons, boolean
  and arithmetic operations, array membership, null checks, `coalesce`,
  `if`/`else if`/`else` expressions (lowered to `CASE WHEN`; a missing `else`
  yields NULL),
  string containment, string functions, and raw SQL `like` patterns.
  Inline update RHS expressions are lowered to SQL atomically. Column-free
  subexpressions are evaluated in Rhai; database date/time functions remain
  symbolic. Unsupported result types and functions error explicitly. ISO date
  and timestamp field conversion and date/time part extraction are supported;
  date fields also support adding and subtracting days, months and years, day differences,
  formatting with `%Y`, `%m`, `%d` and `%%`, captured ISO date/time parsing, and
  `today()` and `now()` use the database's current UTC date and timestamp;
  SQLite's `now()` has millisecond resolution.
  Timestamp formatting also supports `%H`, `%M` and `%S` in UTC.
  PostgreSQL extraction from offset timestamps is explicitly UTC rather than
  using the server session timezone; this SQL has not been executed here.
  Timezone-free timestamps read as offset-free strings and preserve offset-free
  writes; offset-bearing writes to them are rejected. Timezone-aware timestamps
  use explicit offsets or a configurable default offset in minutes east of UTC;
  IANA zones and DST are unsupported. `@m describe` prints registered
  metadata without fetching records. SeaORM provides manual and block
  transactions with explicit per-host sessions; console exit integration,
  DB completion/help, and interactive confirmation are optional Phase 7 work
  (`with` and lazy relations are Phase 6). Opt-in read-only
  registration rejects writes through that registration.
  An optional backend wrapper provides a host-supplied mutation policy. Real
  database tests do not establish interactive REPL behavior.
- The shared query representation is provisional until checked against
  representative Diesel, SQLx, and REST implementations. Unshaped filtered
  reads return **all matches as an array** and error on cap overflow.
- The code was extracted from `rhai-console` branch `db-query` at commit
  `3033840`. The lockfile uses Rhai 1.27 and the manifest minimum remains
  1.25. The graph-based syntax generator remains in the Rhai repository;
  do not modify it without coordinating changes. Recheck worktrees and
  applicable instructions before editing.

## Phase 1 — Syntax generator

The generator is complete. It is the `rhai-syntax-gen` binary under Rhai's
`src/bin/`, gated by existing `bin-features`; optional `ungrammar` is enabled
through that bundle, not default engine builds.

- Read a documented subset of ungrammar notation with named captures and Rhai
  markers such as `'$ident$'`, `'$expr$'`, and `'$block$'`.
- Generate custom-syntax registration and named, grouped captures. Keep
  captured expressions and blocks unevaluated for the handwritten handler.
- Reject unsupported or ambiguous grammars with useful diagnostics; do not
  write a second Rhai expression parser.
- Generate deterministic Rust. Consumers check in grammar and generated output;
  CI checks regeneration.
- Test the generator independently. Bounded generated grammar tests can
  supplement handwritten semantic tests.
- Gate generator changes against actual Rhai parsing, including expression
  boundaries and ordinary postfix access.

## Phase 2 — DB grammar and shared callbacks

Write the DB grammar in `rhai-console`, generate its registration, and
implement backend-neutral callbacks. Translate captured expressions and
actions into a small shared query representation; adapters lower it to native
backend operations. This is the full feature scope, delivered incrementally
alongside the adapter slices rather than a prerequisite to the first SeaORM
read.

**Status: incomplete pending cross-backend validation.** Implemented: keyed lookups, `where`, `::all`, the read
shorthand, order/offset/shapes (`first`, `last`, `limit`, `tail`, `count`,
`exists`), drafts, insert/update/delete, arithmetic, array membership, string
functions, column-free subexpression evaluation, and compound updates, with
shared-contract and SeaORM support tested on SQLite and PostgreSQL. SeaORM
lowers mapped numeric functions as well. Representative non-SeaORM adapters
still need validation. MySQL integration and validation are deferred to Phase 6.
Literal `where true` (including `(true)`) is rejected for reads and writes;
a standalone filter name must be a model field, not a Rhai variable or constant.
Variables remain usable in comparisons with fields.
Date/time execution, `@>` transaction commands, and `@m describe`/metadata
belong to Phase 3; `with` relations and lazy composition (`@@`, `@(q)`) are
Phase 6. A passing mock-backend read test is
not evidence that Phase 2 or the SeaORM vertical slice is complete.

The agreed key and command syntax is below. Rhai permits only one parser per
starting keyword, so extend the combined `@` grammar rather than registering
another parser. The updated graph-based generator supports unbounded
repetitions without old exponential path expansion; key lists, sort keys,
relation names and inline assignments are unbounded in both grammar and model
metadata. Adapters add no key-count cap; SeaORM 2.x's derived composite-key
types themselves support at most 12 fields. `@>` is implemented for transactions;
`@@`/`@(q)` are implemented (Phase 6).

The remaining syntax is intended design, **not yet a validated formal
grammar**.

## DSL syntax

### Sources and key lookup

```rhai
@users                         // invalid: use an explicit read
@users[42]                     // one integer-keyed user: map or error
@users.alice                   // literal string key "alice"
@users[key]                    // key is a Rhai expression
@users[42].email               // ordinary field access on returned map
@orders["acme", 42].status    // composite key, then field access
```

- `.name` supplies one literal string key and errors for composite keys.
- Brackets contain one or more key expressions in declared primary-key order,
  shown by `describe`; bare names inside them are Rhai variables. Their count
  must match the model key.
- Partial or mistyped keys are errors, never filters. Subsequent access is
  ordinary Rhai: `@orders.acme[42]` means `(@orders.acme)[42]`, not a
  two-component key.
- Returned records are plain maps. Editing a map does not write to the database.

### Filtering, ordering, relations, and shape

```rhai
@users where age >= min_age && active
@users where name.starts_with("A") || email.contains(search)
@users where search in name
@users where search !in name
@users where age in [18, 30]
@users where active order -name limit 10
@users where active order -name, age offset 20 limit 10
@users where active order name desc, age asc offset 20 limit 10
@users::all order -age limit 42
@users order -age limit 42
@users where active first
@users where active last
@users where active limit 5
@users where active tail 5
@users where active count
@users where active exists
!@users where active exists
```

`with` (relations) is specified in Phase 6 (implemented for SeaORM; verified on
SQLite, PostgreSQL and MySQL, including composite-key relations, in
`tests/relations.rs`. MySQL 8.4 in Docker needs `--mysql-native-password=ON` and
`ALTER USER ... IDENTIFIED WITH mysql_native_password` because sqlx has no RSA).

Clause order is source → restriction → ordering/with → offset → shape →
action. `order` must precede `offset`, `limit`, and shape clauses. `first`,
`last`, `limit n`, and `tail n` all preserve the selected order; limiting is
applied after ordering and offset. Not every combination is valid.

- An unshaped filtered read returns an array of maps.
- `first`/`last` return one map or `()`; `limit n`/`tail n` return arrays.
  `limit n` selects the first `n` records, while `tail n` selects the last
  `n` records and preserves their selected order.
- `count` returns an integer; `exists` returns a boolean. Both are terminal
  reads. Negate with Rhai's `!`: `!@users where active exists`.
- Positional operations use PK order by default; explicit sorts use the PK as
  a tie-breaker.
- `field`, `+field` and `field asc` sort ascending; `-field` and `field desc`
  sort descending. A field cannot combine a sign and an explicit direction.
- `last` and `tail` cannot currently be combined with `offset`; ordered or
  limited writes are rejected.
- Exceeding the configured array cap is an error, never silent truncation.
- Parenthesize a filtered query when accessing its result:
  `(@users where active).len()`.

Bare names in filters and update RHS expressions may name columns or Rhai
variables. If a referenced name matches both, raise a runtime error before the
backend operation. Unrelated colliding locals are harmless; assignment
targets and sort keys are columns.

Translate supported comparisons, boolean operators, membership, null checks,
and whitelisted methods into backend operations. Evaluate column-free
subexpressions as Rhai values and bind them as parameters. Database date/time
functions remain symbolic even when they have no column arguments. Unsupported
expressions fail; never silently filter in memory.

For string containment, `needle in haystack`, `needle !in haystack`, and
`haystack.contains(needle)` use the database's native `LIKE` and collation
behavior, rather than promising Rhai's case-sensitive matching. Search text is
literal: escape `%`, `_`, and the escape character instead of treating them as
wildcards. Rhai parses `in` as a `contains(haystack, needle)` call and `!in`
as its negation. The initial SeaORM adapter supports captured string/null
needles; a field expression used as the needle explicitly errors until supported.

In contrast, `name like "Ann%"` passes a raw SQL `LIKE` pattern: `%` and `_`
retain their native wildcard meaning. Both matching forms use native collation
and SQL null behavior. The SeaORM adapter currently accepts a captured string
or null pattern, not a field expression. `ilike` is the case-insensitive
variant: `ILIKE` on PostgreSQL, `LOWER(x) LIKE LOWER(pattern)` elsewhere. DB
registration installs `like`, `ilike` and `matches` as engine-wide custom
operators at `in` precedence; this reserves the names and may replace existing
custom operators of those names. `matches` is a regex match using the database's
own syntax: `~` on PostgreSQL, `REGEXP_LIKE(.., 'c')` on MySQL, an error on
SQLite (no built-in regex). Tests are in `tests/regex.rs`. No non-DB implementation
is registered.

### Expressions, functions, and date/time

- Use Rhai `internals`; prefer `walk` where practical. Recognize operators
  using `Token` variants rather than matching strings.
- Errors carry script positions. Validation errors point at the offending
  expression (`expression::at`, `validate_field`, `capture_position`). Other
  errors, such as backend errors, get the model's position from `positioned`
  in `src/lib.rs`; existing positions are never overwritten.
- Unsupported expressions and backend capabilities must error explicitly.
  `??` maps to SQL `COALESCE`.
- A shared function mapping represents common string, numeric, and date/time
  functions. Adapters translate calls using native facilities and propagate
  database errors. Prefer zero-argument properties such as `created_at.year`;
  parameterized operations use methods such as `created_at.add_days(7)`.
- DB filters use SQL null behavior, except explicit `== ()` means `IS NULL`
  and `!= ()` means `IS NOT NULL`. A variable containing `()` remains a
  normal comparison.
- Metadata records common field types so adapters can convert ISO 8601 strings
  when comparing with date/time columns. Invalid dates must error.
- The default offset is configured as signed minutes east of UTC (-1439 to
  1439), not an IANA zone, so `chrono-tz` is not a dependency. If none is
  configured, use UTC. It applies to offset-free input for timezone-aware fields.
  Explicit timestamp offsets take precedence. Timezone-free fields preserve
  wall-clock values, return no offset, and reject offset-bearing writes.
- Month/year arithmetic clamps at month end. Formatting uses a documented
  common subset. Native adapters retain any additional precision, nullability,
  and backend-specific metadata they need.

### Update and delete

```rhai
@users[42] do update active = false
@users[42] do update name = "Ann", age = 30
@users[42] do update age += 1
@items[sku] do update stock = stock - qty, reserved = reserved + qty
@users[42] do update => patch
@users where disabled do delete
@users::all do delete
```

- Every mutation uses `do`. Updates accept inline assignments or a patch map.
- Update expressions and compound assignments must be atomic backend
  operations, not client-side read/modify/write. Compound assignments use the
  same database arithmetic and string semantics as their long form.
- Primary keys cannot be updated. Update and delete return affected counts.
- Proposed update count means **matched rows**, including no-ops; verify each
  adapter can honor this contract.
- Unrestricted updates/deletes require the explicit `@users::all` target.
  `::all` takes no `where`; reads may omit `::all` only when an `order`,
  `offset` or shape clause follows (bare `@users` is an error).
- Ordered/limited writes must target exactly the specified slice or fail as
  unsupported.
- A preview does not reserve rows; a later write can match different data.
- Distinguish a patch expression from inline assignments; validate assignment
  targets semantically.

### Draft and insert

```rhai
let draft = @users::new;
let seeded = @users::new => #{ name: "Ann" };
draft.name = "Ann";
let saved = @users do insert => draft;

@users do insert name = "Ann", age = 30
@users[42] do insert name = "Bea"
```

`::new` does not write or run save hooks. Populate known application defaults
only. An absent key permits a backend default; a present `()` means explicit
null. Insert returns the stored map, including generated values. An explicitly
keyed insert must not overwrite an existing row.

### Lazy composition

```rhai
let q = @@users where age >= min_age;
let found = @(q) where active exists;
```

`@@` builds a read-only relation and captures parameter values at construction.
`@(q)` extends and executes it. `@users` always names a registered model, not
a local variable. Reject deferred writes on `@@`.

### Transactions

```rhai
@>transaction {
    @accounts[a] do update balance = balance - amount;
    @accounts[b] do update balance = balance + amount;
}

@>begin;
@users[42] do update active = false;
@users[42].active;
@>rollback;                     // or @>commit
```

- `@>` is reserved for DB commands. Standalone commands autocommit. The block
  pins one connection, commits on success, returns its block value, and rolls
  back on an escaping error.
- Manual transactions belong to a session and use one connection. An open
  transaction rolls back when the session ends.
- Reject unsupported transactions, nesting, and closing a nonexistent manual
  transaction.
- Define error and cleanup behavior carefully; do not imply a transaction
  spans unrelated backends. Inspect `src/repl.rs` and `src/script.rs`: some
  exit paths call `std::process::exit`, so cleanup cannot rely solely on
  destructors.

### Metadata

```rhai
@users describe
```

Print a permission-filtered `Field | Info` table through Rhai's print handler
and return `()`. Include script-facing types, PK order, nullability, and known
insert requirements/defaults. No record fetch is needed. The same registry
supports completion and unknown-column suggestions.

## Backend contract review

The existing contract is a useful starting point for basic reads, but it is
not yet an adequate contract for the complete DSL. The following are review
findings and the design direction for staged implementation, not completed
features or a frozen API:

- A focused API-level compatibility review found that Diesel and SQLx can
  represent the core keyed/filter/selection and mutation operations, but not
  through a single untyped query path. Diesel needs per-model typed dispatch
  from registered field names to expressions; SQLx needs validated identifier
  mappings and backend-specific binding/conversion for captured values.
  Atomic assignments must remain database expressions in either adapter.
  Neither result establishes compile-time or runtime compatibility for an
  adapter that is not implemented here.
- REST is only compatible as a configured, capability-limited adapter, not as
  a general database abstraction. It must map supported operations per model,
  follow server-driven pages far enough to detect array-cap overflow, and
  reject filters, ordering, counts, or writes that cannot preserve the
  requested semantics. A timeout after a write can have an unknown outcome;
  the current result contract has no structured unknown-outcome variant, so
  REST write handling must make that uncertainty explicit and must never
  imply that retrying is safe. For OData, server-driven pages use sequential,
  opaque `@odata.nextLink` continuations; see the [paging contract](https://learn.microsoft.com/en-us/odata/webapi-8/fundamentals/server-driven-paging).
- This review does not complete cross-adapter validation: no Diesel, SQLx, or
  REST adapter exists in this crate. Phase 2 remains incomplete pending
  validation against representative adapters. Phase 3 may proceed
  incrementally, but the shared contract remains provisional for those
  adapters.
- API-level review of representative filtered, ordered, limited reads:
  [Diesel](https://docs.diesel.rs/2.2.x/diesel/query_dsl/trait.QueryDsl.html)
  provides filtering, ordering, limits, and boxed queries, but a future adapter
  still needs a typed per-model mapping from registered names to expressions.
  [SQLx](https://docs.rs/sqlx/latest/sqlx/struct.QueryBuilder.html) can build
  dynamic queries with bound values; identifiers must come from validated
  metadata rather than untrusted SQL fragments. An
  [OData-style REST API](https://learn.microsoft.com/en-us/odata/concepts/queryoptions-overview)
  can represent some filters, multi-key ordering, and limits, but services may
  restrict those operations or return server-driven pages. An adapter must
  preserve null and matching semantics, follow pagination as needed for cap
  overflow detection, and reject capabilities it cannot represent. This is
  an API-level review, not proof of behavior for any actual adapter or service.
- `Read::Key` and `Read::Filter` alone cannot represent ordering, offset,
  limits, first/last, count, exists, includes, or an explicit unrestricted
  selection. `Read::Selection` (condition, order, offset, limit) and
  `Read::Count` now cover ordering, paging, first/last/tail, count and exists
  (implemented). Relations (`with`, Phase 6) remain unrepresented. Key lookups stay
  separate, with stable ordering and array caps enforced.
- `ReadResult` distinguishes keyed records, filtered arrays, and counts; the
  boundary produces optional maps for `first`/`last`, checks backend result
  shapes, and detects array-cap overflow.
- The expression tree represents explicit literal-null handling, membership,
  arithmetic and string functions, and evaluates column-free Rhai subexpressions.
  Add only operations whose semantics are defined, capturing values without
  client-side filtering.
  SeaORM column equality helpers can rewrite a null parameter to `IS NULL`;
  adapters must preserve the distinction between literal `== ()`/`!= ()`
  and a variable containing `()`.
- Consider translating embedded Rhai `if` expressions to SQL `CASE WHEN ...
  THEN ... ELSE ... END`. Verify expression support, compatible branch types,
  SQL null behavior, and backend evaluation semantics before implementing it.
- Rhai 1.19's AST walker does not visit method-call arguments. The minimum is
  now Rhai 1.25 so the translator can use the walker for those arguments.
  Exercise the complete DB test target against the minimum and locked version.
- Draft, insert, update, and delete representations now exist (absent versus
  null values, `Condition` update RHS, atomic `AssignmentOp`s, explicit
  unrestricted-write intent, record/count results) and SeaORM executes them.
  The `Assignment::value` change from `Dynamic` to `Condition` is an API
  change for custom backends. Still open: whether
  matched-row update counts are guaranteed per adapter, capability checks,
  and `+=`/`-=` DSL syntax (the grammar cannot yet express `AssignmentOp`).
- `Model` only exposes names, common types, and ordered key fields. Completion,
  `describe`, relations, default values, nullability, insert requirements, and
  model-specific capabilities need additional metadata. Adapters also need to
  retain native type details independently of the shared metadata.
- A lazy relation needs an immutable selection with parameter values captured
  at construction, not a live AST or scope reference. It must remain read-only,
  retain backend/model identity, and reject incompatible extensions.
- A single shared `Arc<dyn Backend>` has no session or transaction identity.
  Manual and block transactions require session-scoped state, one pinned
  connection, nested/invalid-state checks, and explicit cleanup on all exits.
  `std::process::exit` in the REPL and script runner bypasses destructors.
  Shared backend registration must not accidentally share a manual transaction
  between independent console sessions.
- The backend trait has no structured unsupported-operation or unknown-write-
  outcome contract, capability negotiation, or permission context. The
  optional `guard_mutations` wrapper supplies a host policy for writes. These
  concerns must be explicit, particularly for REST and before any mutation;
  do not model an uncertain write as a safe retry.
- The synchronous API can block on a dedicated async worker, but the worker
  alone does not guarantee safety if a connection, service, or future also
  depends on the caller's blocked runtime thread. Define connection/runtime
  ownership and test a current-thread async host as well as standalone use.
- Keep the SeaORM worker runtime polling while idle. A prototype that blocked
  on a synchronous job receiver between `block_on` calls prevented connection
  cleanup from progressing and hung pool shutdown; test pool closure after
  reads with a timeout.
- SeaORM, Diesel, SQLx, and REST can consume a shared semantic selection and
  commands without depending on one another, but their exact dynamic-query,
  typing, pagination, atomicity, and transaction capabilities have not yet been
  validated against real adapters. REST must reject unrepresentable filters or
  guarantees rather than approximate them. Do not freeze the representation
  until representative cases have been exercised.
- Multi-column ordering accepts `order name, -age` and `order name asc, age desc` (see
  "Decision — multi-column ordering syntax").
- SeaORM 1.x may be needed later as a separately optional adapter. Its pool
  and entity types are incompatible with 2.x, so do not bake SeaORM 2.x types
  into the backend-neutral contract or preclude a separate 1.x integration.
- Name adapter feature flags with the `db-` prefix, starting with
  `db-sea-orm`; the backend-neutral base is always built (no `db` feature).
- The historical console integration proposed `Console::with_db(backend)`
  through a generic engine-configuration hook. Any future integration is
  optional Phase 7 work in the host, not a dependency of this crate.

## Remaining gaps (as of this handoff)

### Safety assessment before production use

The current tests are a baseline, not evidence that the console is safe for
production writes. Opt-in read-only registration and an optional mutation
policy reject writes through that registration, but interactive confirmation
and console exit cleanup are still unimplemented; use isolated test databases until
the write-safety gaps have been addressed and verified. In particular:

- Literal `where true` and standalone variable/constant filters are rejected,
  but this is not a broad-write safeguard. The user explicitly accepts the
  risk of expressions such as `where cond == true`: these are allowed even
  when they match every row. Column predicates such as `where id != ()` on a
  non-null key can also match every row; interactive confirmation remains
  unimplemented.
- The SeaORM insert executes the insert and then fetches and converts the
  stored record. Unsupported model result types are rejected before the
  insert, but if a later step fails, the insert may already be committed
  even though the console reports an error. Trigger-based fault tests confirm
  this on SQLite and PostgreSQL. Define and implement safe outcome handling;
  do not assume every reported write error means nothing changed.
- SQLite returns NULL for division by zero. A column-expression update can
  therefore write NULL to a nullable field rather than fail. Establish the
  desired write policy and test arithmetic, type/range conversion and NULL
  behavior against each supported database.
- SQLite timestamp predicates normalize ISO text and integer Unix seconds to
  comparable instant keys without rounding fractional seconds. Offset-free
  stored values are assumed UTC. This assumes valid ISO text in SQLite's
  supported year range or Unix-second integers; leap seconds and Julian-day
  reals are unsupported. Inputs finer than nanoseconds are rejected when they
  would lose precision. SeaORM record decoding itself has nanosecond precision.
  Normalized predicates cannot use ordinary timestamp indexes; ordering still
  uses raw storage order and requires strictly comparable per-column storage.
  PostgreSQL timestamp behavior and session-timezone effects need validation.
- SQLite and PostgreSQL tests verify unchanged database state for several
  invalid multi-field writes, key conflicts, type/range errors, constraints,
  unknown fields, primary-key changes and malformed filters, including a
  constraint violation partway through a multi-row update. Explicit keyed
  inserts reject duplicate key fields, and null keys are rejected before
  reads or mutations. Extend these checks to remaining failure paths.
- Deferred pool/runtime integration risk: PostgreSQL concurrency testing
  intermittently reports `A Tokio 1.x context was found, but it is being
  shutdown` while separate SeaORM
  backend workers share one pool and some workers finish earlier. One stress
  run reproduced the reported error on its eighth invocation of the ignored
  PostgreSQL contract test. In a subsequent isolated run, 39 updates reported
  success, one reported this error, and the final row reflected all 40 updates.
  An error therefore did not imply that the write was absent. A control test
  reproduced the same error and failed-but-committed updates with direct
  SeaORM calls and no console backend, when the shared pool was used across
  short-lived Tokio runtimes. This establishes that the behavior is not
  specific to console SQL generation; it does not identify which upstream
  component is responsible. This project also creates short-lived worker
  runtimes, so its users can encounter the same behavior. The scenario has
  a separate ignored
  `postgres_shared_pool_concurrency` test and is excluded from CI's gating
  database run. It records errors and fails if the final row includes writes
  that reported failure; errors without a write do not alone fail it. The
  ignored `postgres_pool_cross_runtime_control` test isolates the direct
  SeaORM case. Defer investigation of this interaction, but do not assume
  a reported write failure means the write did not happen.
- Exercise concurrent atomic updates, post-write failures and unknown outcomes,
  constraint failures, and—once implemented—rollback and session cleanup.
  Test PostgreSQL and SQLite engine/script paths; SQLite-only success does not
  establish PostgreSQL write semantics. Actual REPL paths (Phase 7) and MySQL
  (Phase 6) are deferred.

Phase 3 (SeaORM vertical slice) still to do:

1. Date/time: ISO date and timestamp fields support reads, comparisons, writes,
   UTC normalization, year/month/day/hour/minute/second extraction, and
   date-field day/month/year arithmetic and differences, timestamp arithmetic
   and differences through days, formatting, truncation, captured date and
   timestamp parsing, and UTC `today()`/`now()` with SeaORM (SQLite tested;
   PostgreSQL tests added but not run here). Calendar differences count whole
   units from the earlier date with month-end clamping and reverse sign when
   arguments are reversed. SQLite returns NULL for dates outside its supported
   range. Timestamp calendar differences use the same rule with UTC time and
   fractional seconds. Tests cover unsupported date/time operations and
   rejected writes without modifying records. Calendar functions can be
   nested or chained; SQLite timestamp normalization and
   arithmetic use scalar subqueries to avoid multiplying nested SQL expressions.
2. `@users describe` prints visible field types, key order and known metadata.
   SeaORM uses entity definitions, not the live schema, and leaves uncertain
   insert requirements unknown. Hosts can enumerate SeaORM's registered
   models with `Backend::model_names` and retrieve fields with `model`.
   Console completion, help, and formatting are deferred to Phase 7.
3. Backend-neutral `register_read_only`
   and `register_read_only_with_limit` reject writes through that registration;
   `guard_mutations` also supports host-supplied policies. Default registration
   preserves existing write behavior. Interactive confirmation is optional
   host integration in Phase 7.
4. Verify matched-row update counts per adapter. SeaORM tests cover matched
   no-op and unmatched updates on PostgreSQL and SQLite.
5. SeaORM block and session-scoped `@>` transactions are implemented and
   tested on SQLite. PostgreSQL coverage was added but not run here. Hosts
   that exit without destructors must explicitly call
   `session.rollback_if_open()` before terminating; actual console exit-path
   integration belongs to Phase 7.
6. Async-hosted, current-thread and pool-shutdown tests pass in the latest
   SQLite test run; rerun them after further worker or connection changes.
7. Cross-check the contract against representative Diesel, SQLx, and REST
   cases before freezing it.
8. Relations (`with`) and lazy relations are Phase 6 (Advanced features) and
   console integration is Phase 7; neither is a Phase 3 requirement.

Phase 2 progress and remaining checks:

- Arithmetic (`+ - * / %`) and inline update RHS expressions execute in SQL;
  column-free subexpressions are evaluated once in Rhai. Arithmetic follows
  native database semantics, including NULL, integer/float division and
  division by zero (SQLite returns NULL for division by zero). Cross-backend
  differences require validation before the shared contract is frozen.
- Array `in`/`!in` binds up to 500 elements, rejects `()` elements and makes
  empty lists false/true. Literal `== ()` becomes `IS NULL` and `!= ()`
  becomes `IS NOT NULL`, per user decision. Captured unit values remain
  ordinary SQL comparison parameters.
- `starts_with`, `ends_with`, `trim`, substring, replace and concatenation are
  lowered for SeaORM and tested with SQLite and PostgreSQL. PostgreSQL
  substring indexes are cast to `integer`, as required by its `substr`.
- `round`, `floor`, `ceil`/`ceiling`, `abs`, and `sign` lower to native SQL.
  PostgreSQL two-argument `round` casts the value to `numeric` and precision
  to `integer`; PostgreSQL execution is tested. SQLite
  tests cover the functions, including the explicit database error when
  `floor`/`ceil` are unavailable without `SQLITE_ENABLE_MATH_FUNCTIONS`.
  Results and precision limits follow the database; SQLite treats negative
  round precision as zero. Date/time execution remains Phase 3.
- Compound assignments lower through the same SQL expression path as their
  long forms. SQLite and PostgreSQL tests cover all five operators and invalid
  writes. Both databases test concurrent increments from a shared backend and
  direct database clients; a separate PostgreSQL watch-list test covers
  independent workers sharing a pool.
- Mapped date functions and actual Diesel, SQLx and REST support must be
  validated in their corresponding adapter slices.
- A shared SQLite/PostgreSQL contract test exercises key and composite-key
  CRUD, result shapes and caps, expressions, matched-row counts, rejected and
  failed writes, and the databases' different division-by-zero behavior.
  Separate read, write, foreign-key failure, post-insert failure, concurrent
  update and console-script tests check persisted state on both databases.
  A PostgreSQL engine-script test also exercises a failure after a preceding
  autocommitted write. The PostgreSQL tests
  are ignored by default. They require a dedicated
  test database whose role can create schemas. Each run creates and drops its
  own uniquely named schema; an interrupted process may leave that schema
  behind. Supply its connection
  URL through `RHAI_TEST_POSTGRES_URL` without committing credentials, then run:

  ```powershell
  cargo test --features db-sea-orm,db-sqlite,db-postgres --test db postgres_ -- --ignored --skip postgres_shared_pool_concurrency --skip postgres_pool_cross_runtime_control --test-threads=1
  ```

  Representative non-SeaORM adapters remain unverified. The SQLx equivalents
  use `--features db-sqlx,db-sqlite,db-postgres` and the same skips; they
  passed locally against PostgreSQL 16 in a container (87 passed, 2 skipped).

  CI runs the SQLite and PostgreSQL database tests with PostgreSQL 18, excluding
  the separate shared-pool regression and its direct SeaORM control.

The grammar reuses helper rules, including a single operator rule for updates.
The graph generator supports mixed operator choices without enumerating every
complete path.

`@>` commands and `describe` belong to Phase 3 (items 2 and 5 above); `with`
and lazy composition (`@@`, `@(q)`) are Phase 6.

## Phase 3 — SeaORM vertical slice

1. Recheck instructions and worktree state; preserve uncommitted changes.
2. Review the provisional shared representation against the complete DSL and
   representative Diesel, SQLx, and REST cases. Adapters must not depend on
   one another.
3. Revise the read contract and result shapes for keyed and filtered reads,
   including overflow detection for the configured array cap. Outline session
   isolation and runtime/connection ownership without claiming transactions
   are implemented.
4. Register a SeaORM model with ordered keys, field types, and capabilities.
5. Implement keyed lookup and `where` using SeaORM's native facilities.
6. Test against a real database: key boundaries and types, collisions,
   filters, SQL nulls, malformed input, result shapes, cap overflow, and
   backend errors.
7. Preserve the synchronous Rhai-facing API: Rhai blocks until the asynchronous
   operation returns, using a dedicated worker/runtime bridge. Avoid nested
   runtimes and blocking a runtime thread the database needs; test standalone
   and async-hosted use, including a current-thread async host.

Add focused tests throughout, including collisions, key boundaries, atomic
updates, counts, and failure paths. Check representative Diesel, SQLx, and
REST cases before considering the shared interface settled.

### Read features and date/time

- Done: ordering, offset, first/last/limit/tail, count, exists.
- Remaining: none. `!exists` is not a clause; use `!@users where active exists`.
- Date and timestamp fields support ISO string conversion and date/time part
  extraction in SeaORM; date fields support day/month/year arithmetic and
  formatting with `%Y`, `%m`, `%d` and `%%`; timestamps also support `%H`,
  `%M` and `%S` in UTC. `date(value)` and `datetime(value)` validate captured
  ISO strings. Other format directives are unsupported.
  Default timezone is a configurable fixed UTC offset (no IANA names or DST). Timestamp
  arithmetic, whole-unit differences through days, and truncation use UTC.
  Date month/year differences count signed whole units from the earlier date
  using month-end clamping. Timestamp month/year differences also compare UTC
  time and fractional seconds. Tests cover unsupported operations and
  rejection before writes.
- Test invalid ISO values, offsets, DST boundaries, month-end clamping,
  formatting, and unsupported functions against real backends.
- `Backend::model_names` and `model` provide locally registered metadata for
  hosts. Console completion, help, and output formatting are Phase 7.

### Writes and host safeguards

- Done: drafts, inserts, updates, deletes, `::all` guard, and atomic-capable
  contract, tested on SQLite. Omitted draft fields permit backend defaults;
  `()` is explicit null.
- Inserts return stored records; updates and deletes return counts. Returned
  maps do not save themselves.
- Read-only registration is implemented; interactive confirmation is Phase 7.
- Validate complete commands and collisions before mutation. Verify matched-row
  counts per adapter.
- Done: `@users describe` prints visible registered metadata via Rhai's print
  handler without fetching records. Backend-specific details are optional;
  SeaORM reports declared nullability, defaults, and auto-generated keys.

### Transactions

SeaORM supports block and session-scoped `@>` transactions. Standalone commands
autocommit; dropping the last session handle rolls back an open transaction.
Each console must register a distinct `backend.session()`; sharing a session
shares its transaction. A block cannot be closed with manual commands. The
worker runs different sessions concurrently so a session waiting on the pool
cannot prevent another from committing. Commit failure can leave an unknown
outcome. SQLite tests cover cross-evaluation commits, rollback, block errors,
session termination and pool contention; PostgreSQL execution remains to be
verified. Console exit paths belong to Phase 7. Hosts must explicitly roll back
before process exit, which bypasses destructors. `rollback_if_open()` provides
an idempotent host-side manual-transaction cleanup operation; it rejects a
running block transaction.

## Phase 4 — Moved

All console-integration work (formerly this phase) is consolidated in Phase 7.
Phase numbering is retained to keep historical references unambiguous.

## Phase 5 — Diesel, SQLx, and REST

Implement independently feature-gated adapters using the shared syntax and
representation. Implement Diesel and SQLx together; implement REST separately.
Exercise equivalent reads, writes, type conversions, and transaction
guarantees with real databases.

- **Diesel status:** implemented (`db-diesel`, `src/backends/diesel.rs`) over
  application-supplied r2d2 pools (`DieselPool`, SQLite/PostgreSQL/MySQL), with
  `sea-query` as an internal SQL builder (user choice; not exposed). It is
  synchronous (no tokio). SQL is bound through a custom `QueryFragment`
  (`DynQuery`) and rows are decoded with `Row::get_value`. SQLite, PostgreSQL
  and MySQL are supported (MySQL: see Phase 6). Table definition
  and request planning are shared with SQLx in `src/backends/plan.rs`
  (`DieselTable`/`SqlxTable` are the same type). Tests are ported from SQLx
  (`tests/diesel*.rs`): SQLite 66 passed; PostgreSQL tests also passed
  locally against PostgreSQL 16 in a container (87 passed, 2 skipped; the
  fix needed was binding unsigned values on PostgreSQL). r2d2 pools cannot be closed, so no closed-pool test exists;
  an unreachable pool reports "database connection is closed or unavailable".
- **Status:** SQLx is implemented (`db-sqlx`, `src/backends/sqlx.rs`) for SQLite,
  PostgreSQL and MySQL pools. Only REST remains for Phase 5. SQL translation (expressions,
  functions, date/time, value conversion) was moved from `sea_orm.rs` into the
  shared `src/backends/sql.rs` (`sea-query` based, compiled with either adapter), which both
  adapters use. The SQLx worker/session/transaction code is adapted from, not
  shared with, the SeaORM adapter; unify it later if desired. Tables are
  registered with `SqlxTable` (name, `ColumnType`s, flags, key). Inserts use
  `RETURNING` where supported. SQLite tests (ported 1:1 from SeaORM,
  including cross-backend scenarios) pass locally. The SQLx PostgreSQL tests
  (`tests/sqlx_cross.rs`, ignored, need `RHAI_TEST_POSTGRES_URL`) are wired
  into CI and passed locally against PostgreSQL 16 in a container.
- **Diesel:** Use Diesel's native stack; do not require SeaORM or sea-query.
- **SQLx:** Support direct DB access without requiring an ORM. Evaluate SQLx
  `QueryBuilder` versus optional `sea-query` for dynamic SQL generation before
  choosing (chosen: `sea-query` with `sea-query-sqlx`). Handle dialects, registered identifiers, types, and bound
  parameters safely. Do not promise ORM hooks.
- **REST (not started; the only remaining Phase 5 item):** Use configured per-model routes and filter mappings; do not assume
  arbitrary JSON APIs offer database-like queries.

Capabilities are per backend or model. Unsupported operations raise a clear
**unsupported-operation error**, with a complete command checked before a
mutating request.

Do not emulate atomic arithmetic with client-side read/modify/write, silently
truncate paginated results, or claim unsupported transaction guarantees. A
REST timeout after a write may have an **unknown outcome** and must not be
blindly retried.

## Phase 6 — Advanced features (independent)

Independent of Phases 3–5 once the SeaORM slice is stable; adapters that lack
support simply reject the syntax.

### MySQL integration (done)

All three adapters support MySQL (`db-mysql`), verified against MySQL 8.4 in a
container: SQLx, SeaORM and Diesel each pass the 9 `mysql_` tests (shared
contract, transactions, write/read/script state, mutation guard, foreign key
failure, concurrent updates, date/time) plus a check that an unchanged update
still counts as matched (all three clients set `CLIENT_FOUND_ROWS`). CI runs them.
Design notes:
- No `RETURNING`: inserts are read back by key (supplied values or
  `LAST_INSERT_ID`) via `Outcome::InsertedReadback`.
- Integer `/` becomes `DIV`; `ROUND` goes through `DECIMAL` to avoid binary
  double rounding; date/time functions use native `DATE_ADD`, `TIMESTAMPDIFF`,
  `DATE_FORMAT` etc.
- `TimestampWithTimeZone` columns are rejected (no such MySQL type).
- Inline column `REFERENCES` is ignored by MySQL; use table-level `FOREIGN KEY`.
- The post-insert-trigger test is skipped (MySQL triggers cannot update their
  own table). The PostgreSQL shared-pool tests remain unrun on MySQL.

### Relations: the `with` clause

```rhai
@posts where author_id == user_id with comments, tags
```

- `with` replaces the earlier `include` name. It follows `order` and precedes
  `offset`/shape clauses; names are relation names from model metadata.
- SeaORM models already carry relation information (`HasMany`, `HasOne`
  fields, `belongs_to`) and SeaORM has built-in loaders
  (`LoaderTrait::load_many`/`load_one`, `find_with_related`). Register
  relations as model metadata from these and use the native loaders rather
  than hand-built joins.
- Backends without relation support fail the `with` keyword with an explicit
  unsupported-operation error.
- **Status: implemented for SeaORM (SQLite tested); SQLx and Diesel reject it.**
  Decisions: each returned record gains one key per relation (has-many: array
  of maps; has-one/belongs-to: map or `()`); each has-many relation is capped
  at the array limit per parent record with an error on overflow (checked after
  the batch load, so the rows are loaded first); no per-relation `limit`
  syntax; `with` is allowed on keyed reads and `first`/`last`/`limit`/`tail`,
  rejected with `count`/`exists` and writes. Names are unique; the grammar
  imposes no count limit.
- Implementation: `Read::With { read, relations, max_related }` wraps the
  parent read (the parser sets `max_related` to the array limit). SeaORM
  registers relations with `register_has_many::<E, R>(model, name)` and
  `register_has_one::<E, R>(model, name)` (require `E: Related<R>`) and loads
  them with `LoaderTrait::load_many`/`load_one`; names cannot collide with
  columns. Related reads are separate queries, so they are consistent only
  inside a transaction. `src/backends/plan.rs` rejects `With` for SQLx/Diesel.
  Tests: `tests/relations.rs`. Docs updated.

### Lazy relations

Described in "Lazy composition" above (`@@`, `@(q)`). **Implemented** (all adapters):
grammar rules `Lazy` (`@@model (where|::all) order? offset?`) and `Extend`
(`@(q) where? order? with? offset? shape?`). `@@` returns an immutable `Relation` value
(`LazyRelation` in `src/lib.rs`: model, optional captured `Condition`, order, offset, and an
identity of the registering backend `Arc`). `@(q)` reuses `handle_find`, so caps, positional
ordering, shapes and `with` behave exactly as for `@model`. Decisions: a second `where` is ANDed
with the relation's; `order`/`offset` may be set once in total (a repeat is an error); no write
body exists in the grammar, so deferred writes are syntax errors; a relation only runs with the
registration that built it. Tests: `tests/mock.rs` (capture, combination, conflicts, identity)
and `tests/relations.rs` (SQLite). Docs updated. Not yet done: lazy relations are not composable
with other lazy relations (no `@@` from `@(q)`), by design for v1.

## Phase 7 — Console integration (single console phase)

All console-host work lives here; it is optional and independent of Phases 3–6.
The crate stays free of a console dependency.

Integrate with a console host without making this crate depend on it. Add
model/field completion, help, output formatting, interactive confirmation, and
host read-only controls. Script semantics must be consistent between REPL and
embedded use. Test complete lookup, preview, update, insert, and rollback
workflows through scripts **and actual REPL use**; compare ergonomics with
Rails console. Include backend failures, unsupported operations, and explicit
transaction cleanup on exit paths that bypass destructors.

Keep the existing host integration surface usable independently: engine
registration, `model_names`/`model` metadata, Rhai's print handler, mutation
guards and read-only registration, and isolated SeaORM sessions with explicit
`rollback_if_open` cleanup. A SQLite integration test exercises these hooks
together across evaluations, but does not establish actual console behavior.

Host helpers in `db::console` (backend-neutral, no console dependency, tested
with the mock backend only): `ReadOnlyMode` + `read_only` (a runtime-toggled
alternative to static `register_read_only`), `confirm_mutations` with
`describe_mutation`/`is_broad_mutation` (the host supplies the prompt),
`complete_models` (via `model_names`) / `complete_fields`, and
`format_result`/`format_records` (tables; `()` shown as `NULL`), and `Repl`: a
dependency-free, line-oriented loop over any `BufRead`/`Write` (persistent scope,
`:help`/`:syntax`/`:models`/`:fields`/`:readonly`/`:quit` plus host commands, error-and-continue,
`\` continuation, `on_exit` cleanup such as `rollback_if_open`). `examples/repl.rs`
wires it all to a SeaORM SQLite session. Tests drive `Repl` in process (`tests/mock.rs`,
`tests/sea_orm.rs`): lookup, preview, update, insert, rollback, backend failure,
read-only toggle and exit cleanup. Still not done: interactive terminal testing with a
line editor (key-based completion, history), wiring into the `rhai-console` host
(reference patch only), and the Rails-console ergonomics comparison.

## JSON and array fields

- JSON columns are exchanged as text on all adapters and databases: reads return
  the normalized document string, writes accept a string validated with
  `serde_json` and bound as a JSON value (`jsonb` on PostgreSQL).
- PostgreSQL array columns (`ColumnType::Array` of boolean, small/int/big
  integer, float, double or text) map to Rhai arrays on read and write in all
  three adapters. Filters support `x in col` / `col.contains(x)` as
  `x = ANY(col)` and `col.len`/`col.length` as `cardinality(col)`. Other
  dialects reject array fields before any request. No other array operators.
- Tests: `tests/array_json.rs`, `tests/sqlx_array_json.rs`,
  `tests/diesel_array_json.rs` (PostgreSQL and MySQL cases are `#[ignore]`).

## UUID and decimal fields

- Feature `db-uuid`: `ColumnType::Uuid` is a string in Rhai (read: lower-case
  hyphenated; write: parsed by `uuid`). PostgreSQL uses native `uuid`; SQLite and
  MySQL use 16 bytes (as SQLx/SeaORM do), so Diesel binds bytes there.
- Features `db-decimal` / `db-big-decimal` are mutually exclusive and select
  `rust_decimal` / `BigDecimal` respectively for adapter values. Both enable
  `rhai/decimal`; `ColumnType::Decimal` is always Rhai's `Decimal`. Writes accept
  decimals, integers or floats. `BigDecimal` values are converted on read and
  error if not representable exactly. Diesel uses `rust_decimal`'s Diesel
  integration for `db-decimal` and `diesel/numeric` for `db-big-decimal`.
  Due to Cargo feature unification, `db-diesel` enables `rust_decimal`'s Diesel
  integrations for both decimal modes, though only the chosen type is used.
  `Money` columns are unsupported.
- Diesel's native decimal path checks PostgreSQL values against their original
  numeric representation and parses MySQL values exactly, rejecting precision
  loss rather than accepting the upstream `rust_decimal` decoders' rounding.
- SQLite has no decimal type: parameters bind as text (numeric affinity) and
  reads use `f64`, so columns must be declared `REAL` (SeaORM/SQLx reject an
  integer-stored value).
- Tests: `tests/decimal_uuid.rs` was run with each adapter and decimal mode
  against SQLite, PostgreSQL 16 and MySQL 8.4. All passed except SeaORM's
  SQLite `db-big-decimal` case: inserting `0.10` fails during readback because
  SeaORM converts SQLite's `f64` to a `BigDecimal` representing its exact binary
  value, which cannot be represented exactly by Rhai's `Decimal`. SQLite
  floating-point precision must be handled separately from exact PostgreSQL and
  MySQL `BigDecimal` conversion. PostgreSQL/MySQL cases are `#[ignore]`.
- PostgreSQL-specific SeaQuery operators are gated by `db-postgres`; validate
  SQLite-only adapter library builds separately because test dependencies can
  mask missing feature gates through Cargo feature unification.
- Known exactness discrepancy: MySQL's native `rust_decimal` decoders in SQLx
  and SeaORM can round values with excessive fractional precision. This violates
  the intended rejection semantics; `db-big-decimal` rejects such values.
  Resolve the discrepancy rather than treating rounding as agreed behavior.

## Name-clash expressions

Bare names that are both a field and a Rhai variable remain an error, with
suggestions for both explicit forms. Decided with the user (additive):
`@{field}` always denotes a model field and `{{expr}}` evaluates a Rhai block
as a bound value. The latter is not accepted as a standalone filter. A bare
`if` or `{if ...}` retains normal database `CASE` semantics; a double block
forces Rhai evaluation. The opening and closing braces of a double block must
be adjacent when positions are available; with `no_position` or absent
positions, nested block structure is sufficient.

`FieldRef` is part of the existing generated `@` registration, not a separate
custom syntax; `src/expression.rs` recognizes its captured AST and validates
the field. Evaluating it outside a database expression returns an error.
Double blocks are recognized in the unoptimized captured expression tree.
Tests: `explicit_fields_and_values_resolve_collisions`,
`explicit_syntax_reports_errors_and_checks_brace_adjacency`,
`explicit_values_are_captured_once_for_lazy_queries_and_writes` and
`sqlite_explicit_fields_and_values_disambiguate_names`.

The explicit-syntax mock tests also pass with Rhai `no_position`. The SQLite
suites passed for all three adapters. With dedicated PostgreSQL 16 and MySQL
8.4 containers, the non-diagnostic PostgreSQL and MySQL integration tests
passed for all three adapters. The two existing PostgreSQL cross-runtime
diagnostics remained excluded.

## Deferred and open

- Deferred: upsert, bulk insert, savepoints, and named connections.
- Decision: one backend (one adapter, one pool) per engine; models cannot span backends. Enabling more than one of `db-sea-orm`, `db-sqlx`, `db-diesel` is a `compile_error!` (`src/lib.rs`). Test and CI runs must enable one adapter at a time (no `--all-features`).
- Decision: `with` is SeaORM-only. SQLx and Diesel deliberately reject it with an explicit error because they have no relation layer; implementing it would need relation metadata, a registration API and hand-written batched reads. Revisit only if a real SQLx/Diesel user needs relations (likely one neutral helper in `plan.rs`).
- Define exact null, string-comparison, ordering, and type-conversion semantics
  across backends, consistent with the explicit null rules above.
- Verify which backends can provide stored insert results and consistent update
  counts before mutation.
- Formalize the complete grammar only after the remaining parser boundaries
  are validated.

## Generator and validation notes

`src/database.generated.rs` is about 93 KB with the updated generator, which
supports unbounded repetitions, emits smaller source, and reports choice
branches with numeric indices. The DB grammar uses `,+` separated repetitions for
key lists, sort fields, relation names, and inline assignments; model metadata
has no crate-imposed key-count limit. SeaORM 2.x itself limits derived composite
primary-key types to 12 fields. Regenerate after any `.ungram` change.
The `@` handler registration order in
`src/registration.rs` must match the first nineteen grammar rules. The remaining
rules are reusable helpers, whose separate registrations are not installed.
The generator requires every helper to start with a literal and uses a graph
rather than enumerating complete paths.

The separated-repeat and key-cap removal slice passed the backend-neutral and
all three adapter SQLite tests except the pre-existing
`repl_evaluates_lines_in_one_scope_and_handles_commands` help-text assertion
mismatch. SQLx and Diesel tests cover 20-component SQLite keys. Against local
PostgreSQL 18, all 15 Diesel tests passed; SeaORM passed 15 of 17 and SQLx 14
of 15, with failures confined to the previously ignored cross-runtime
shared-pool diagnostics. The SQLite and PostgreSQL UUID/decimal and big-decimal
tests passed for all adapters except the known SeaORM SQLite big-decimal
conversion failure. MySQL was unavailable. Generator `--check` and formatting
checks passed.
Order keys use grammar alternatives for signed identifiers and identifiers
with optional `asc`/`desc`. Rhai may interpret trailing arithmetic as an
operation on the completed query result; alternatives mixing sign tokens with
`$expr$` are ambiguous to the generator. The user chose identifier-only grammar
despite this boundary.
Do not hand-format it: `--check` compares generated text exactly.

The generated parser is publicly exported as `syntax`, compiled from
`src/database.generated.rs` with a `#[path]` module declaration in
`src/lib.rs`. The generator names the combined registration function
`register_symbol_rule`; it was previously named `register__rule`.

The `describe` slice passed 60 SeaORM/SQLite DB tests, 29 backend-neutral DB
tests, four adapter unit tests, strict clippy, formatting and generator
`--check`. Twelve PostgreSQL tests were ignored in this cloud environment;
they were not rerun for this slice.

The transaction slice passed 67 SeaORM/SQLite DB tests, 30 backend-neutral DB
tests, four adapter unit tests, strict clippy, formatting and generator
`--check`. Thirteen PostgreSQL tests, including the new transaction test,
were ignored here. PostgreSQL execution and console process-exit integration
remain unverified.

The date/time, method-chain, explicit-cleanup, and completion-metadata slices
passed 73 SeaORM/SQLite DB tests, 32 backend-neutral DB tests, 14 adapter unit tests,
strict clippy, formatting and generator `--check`. Fourteen PostgreSQL tests
were ignored here; the PostgreSQL calendar-difference tests check SQL
generation only.

The cross-backend change passed 52 library tests and 46 DB tests, including
the PostgreSQL contract against PostgreSQL 18, plus strict clippy and
formatting. The PostgreSQL test found and verifies the substring index cast.

The subsequent safety checks passed 52 library tests and 47 DB tests once,
including PostgreSQL, plus strict clippy and formatting. The same PostgreSQL
test also reproduced the intermittent worker-shutdown failure described above.

The numeric-function change passed 52 library tests, 44 SeaORM/SQLite DB
tests, 23 backend-neutral DB tests, strict clippy and formatting. The SQLite
numeric test also passed with `LIBSQLITE3_FLAGS=SQLITE_ENABLE_MATH_FUNCTIONS`;
the default build verified the missing-function errors instead. PostgreSQL and
MySQL SQL generation was tested, but not execution against those databases.

The Phase 5 (SQLx) work was validated locally at the time (SQLite only; the
commands and counts below are historical and have since grown):

```sh
cargo test --test db                                          # 34 passed
cargo test --features db-sea-orm,db-sqlite,db-postgres --test db  # 75 passed, 14 ignored
cargo test --features db-sqlx,db-sqlite,db-postgres --test db     # 75 passed, 14 ignored
cargo test --features db-sqlx,db-sqlite --test db                 # 66 passed
cargo clippy --features db-sqlx,db-sqlite,db-postgres --tests -- -D warnings
cargo fmt --all -- --check
```

SQLx tests mirror SeaORM's (`tests/sqlx.rs`, `sqlx_cross.rs`, with
SeaORM-shaped shims in `sqlx_compat.rs`/`sqlx_entities.rs`). Intentional
difference: SQLx inserts use `RETURNING`, so a post-insert trigger cannot cause
the "inserted record could not be read" error. PostgreSQL tests are compiled
only (since run against PostgreSQL 16 and MySQL 8.4 containers). Outstanding:
`secret_scanning` and dependency advisory checks for `sqlx`, `sea-query-sqlx`,
`diesel` and `serde_json`, and everything for REST.

The ordering-direction change passed 43 SeaORM/SQLite DB tests, 23
backend-neutral DB tests, targeted clippy, formatting and generator `--check`.

The graph-generator integration passed 41 DB tests with SeaORM/SQLite and 22
backend-neutral DB tests, including maximum grammar bounds, mixed operators,
rejected mutation state, and SQLite CRUD with a five-component key. The
following checks passed:

```powershell
rhai-syntax-gen --grammar src\database.ungram --output src\database.generated.rs --check
cargo test --features db-sea-orm,db-sqlite,db-postgres --test db --locked --offline -j 2
cargo test --test db --locked --offline -j 2
cargo clippy --features db-sea-orm,db-sqlite,db-postgres --test db --locked --offline -j 2 -- -D warnings
cargo fmt --all -- --check
```

```powershell
rhai-syntax-gen --grammar src\database.ungram --output src\database.generated.rs --check
cargo test --tests --locked --offline
cargo test --tests --locked --offline
cargo clippy --tests --locked --offline -- -D warnings
cargo fmt --all -- --check
```

The standalone-filter safety changes passed 40 SeaORM/SQLite DB tests and
targeted clippy:

```powershell
cargo test --features db-sea-orm,db-sqlite,db-postgres --test db --locked --offline -j 2
cargo clippy --features db-sea-orm,db-sqlite,db-postgres --test db --locked --offline -j 2 -- -D warnings
cargo fmt --all
```

The preceding Phase 2 work was validated with the following commands (38
SeaORM/SQLite DB tests passed; the backend-neutral run had 22 tests):

```powershell
cargo test --features db-sea-orm,db-sqlite,db-postgres --test db --locked --offline -j 2
cargo clippy --features db-sea-orm,db-sqlite,db-postgres --test db --locked --offline -j 2 -- -D warnings
cargo test --test db --locked --offline -j 2
cargo fmt --all
rhai-syntax-gen --grammar src\database.ungram --output src\database.generated.rs --check
```

The backend-neutral run preceded the final null-inequality change; the final
SeaORM run included it. An earlier DB test target passed against Rhai 1.25 in
an isolated copy, but the latest changes have not been retested against 1.25.
Likewise, earlier full/default-feature and broader clippy results predate this
slice. SQLite is the only real database tested; other SeaORM drivers and
actual interactive REPL use remain unverified. Historical results do not
replace validation of subsequent changes.

**Layout change:** the former `src/db/` directory was flattened into `src/`;
`db::*` items now live at the crate root (e.g. `rhai_db_interop::register`,
`rhai_db_interop::sqlx`). Tests were flattened too: `tests/main.rs` is the single `db` test target (`autotests = false`), so `--test db` is unchanged.
