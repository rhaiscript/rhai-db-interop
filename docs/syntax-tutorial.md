# Syntax tutorial

Examples assume a registered backend ([SeaORM](sea-orm.md), [SQLx](sqlx.md), [Diesel](diesel.md))
with `users` (`id`, `name`, `age`, `active`, nullable `email`) and `orders` (key: `account`, `id`).

## 1. Overview

Every expression is `@model` followed by one of:

| Form | Meaning |
|---|---|
| `[key]`, `.key` | one record by primary key |
| `where expr`, `::all` | many records |
| `order`, `offset`, `limit`/`first`/`last`/`tail`/`count`/`exists` | shape a read |
| `::new` | in-memory draft |
| `do insert` / `do update` / `do delete` | write |
| `describe` | model metadata |
| `@>begin` … `@>transaction {}` | transactions |

- Records are maps; multi-row reads return arrays of maps.
- A bare `@users` is invalid.

## 2. Lookup

```js
@users[42]            // map; error if missing
@users[42].email      // property access on the result
@users.alice          // string key "alice" (single-field keys only)
@orders["acme", 42]   // composite key, declared order
```

## 3. Select rows

```js
@users::all
@users where active
@users where active && age > 30
```

> [!NOTE]
> Reads are capped at 100 rows by default; exceeding the cap is an error (`register_with_limit` changes it).

## 4. Filters

```js
let minimum = 18;
@users where age > minimum               // variables become bound values
@users where age in [18, 30]             // IN
@users where name like "Ann%"            // SQL pattern
@users where name ilike "ann%"           // SQL pattern, ignoring case
@users where name matches "^A.n$"        // regex (PostgreSQL, MySQL)
@users where search in name              // substring
@users where email == ()                 // IS NULL
@users where (email ?? "-") == "-"      // COALESCE; coalesce(email, "-") also works
@users where lower(name) == "ann"
@users where name.len > 3                // zero-arg functions as properties
@users where (if age >= 18 { "adult" } else { "minor" }) == "adult"   // CASE WHEN
@users[42] do update age = if age > 30 { age - 10 } else { age }
```

- `if` expressions become `CASE WHEN`; `else if` chains add arms.
- A missing `else` yields `NULL`.
- Each branch must be a single expression.
- Constant conditions are folded (`if true { a }` becomes `a`), as are constant `??` operands
  (`() ?? age` becomes `age`).
- Column-free subexpressions (`minimum * 2`) are evaluated once in Rhai and bound as values.

> [!WARNING]
> A bare name that is both a column and a variable is an error. `where true` is rejected; use `::all`.

### Resolving name clashes

Use explicit forms to force one meaning:

```js
let location = "Oslo";
@orders where @{location} == {{location}}   // column compared to the variable
@orders[42] do update location = {{location}}
@orders where @{location} == {{ if location == "" { "unknown" } else { location } }}
```

- `{{expr}}` evaluates a Rhai block once and binds its value; names inside it are never columns.
  It cannot be the entire filter (`where {{condition}}`).
- `@{field}` is always a model column; unknown fields are errors. It works in filters and update
  expressions, but is an error when evaluated outside a database expression.
- A bare `if` or `{if ...}` still translates to SQL `CASE` when it references fields; use
  `{{if ...}}` to force Rhai evaluation.
- Bare names keep working when there is no clash. The two opening braces and the two closing
  braces must each be adjacent; if Rhai positions are unavailable (for example with
  `no_position`), nested blocks are accepted without this adjacency check.

### Functions

Every function can be written as a call (`lower(name)`) or a method (`name.lower()`,
`name.replace("a", "b")`); zero-argument functions can also be properties (`name.lower`, `name.len`).
All forms are equivalent and produce the same SQL.

| Kind | Functions |
|---|---|
| Text | `len`, `upper`, `lower`, `trim`, `concat`, `substring(start[, len])` (1-based), `replace(from, to)`, `+` |
| Matching | `contains`, `starts_with`, `ends_with` (literal; `%` and `_` are not wildcards), `like` (raw SQL pattern), `ilike` (same, ignoring case), `matches` (regex; PostgreSQL and MySQL only) |
| Numeric | `abs`, `sign`, `round([digits])`, `floor`, `ceil`, `+ - * / %` |
| Null | `a ?? b` (or `coalesce(a, b, ...)`), `== ()`, `!= ()` |
| Array fields (PostgreSQL) | `x in tags` / `x !in tags` (or `tags.contains(x)`), `tags.len` |

- Arithmetic, rounding and division by zero follow the database.
- Matching needs a string (or `()`) as the search value, not another column.

### Dates and times

Date columns use `YYYY-MM-DD` strings; timestamps use ISO 8601. Fields without a
timezone return offset-free strings and reject offset-bearing writes. Fields
with a timezone interpret offset-free inputs using the default offset (UTC by default).

```js
@orders where due.year == 2025
@orders where due < today().add_days(7)
@orders where created.diff_days(shipped) > 3
@orders where created.truncate("month") == date("2025-01-01")
@orders where created.format("%Y-%m") == "2025-01"
```

| Operation | Forms |
|---|---|
| Parts | `.year` `.month` `.day` (+ `.hour` `.minute` `.second` for timestamps) |
| Arithmetic | `.add_days(n)`, `.sub_months(n)`, ... for years, months, days (+ hours, minutes, seconds) |
| Difference | `.diff_days(other)`, `.diff_months(other)`, `.diff_years(other)` (+ hours, minutes, seconds) |
| Other | `.truncate(unit)`, `.format(pattern)` (`%Y %m %d %H %M %S %%`) |
| Constructors | `date(str)`, `datetime(str)`, `today()`, `now()` |

- Month and year arithmetic clamps to month end.
- Set a fixed UTC offset for offset-free input to timezone-aware fields with `backend.set_default_timezone(-300)` (minutes east of UTC; no IANA zone or DST).
- See the [reference](reference.md) for details.

## 5. Order, offset, shape

```js
@users where active order -age limit 10
@users where active order age desc, name asc limit 10
@users::all order name offset 20 limit 10
@users where active first                // record or ()
@users where active count                // number
@users where age > 65 exists             // bool
@users::all tail 5
@users order -age limit 3                // ::all optional here
```

- Use `+`/`-` or `asc`/`desc` per field, not both.
- The key breaks ties.

### Relations (`with`) — SeaORM only

```js
@authors::all with posts                 // each author gets a `posts` array
@authors where id > 1 order id with posts first
@posts[10] with author                   // has-one / belongs-to: a map, or () if none
@posts where active order id with author, tags limit 5
```

`with` comes after `order` and before `offset` and the shape. It works with keyed lookups, filtered
reads and `first`/`last`/`limit`/`tail`; it is rejected with `count`/`exists`. Relations are
registered by the host (see the [SeaORM guide](sea-orm.md#3-register-models)). Each has-many
relation may return at most the row cap (default 100) per parent, otherwise the read fails.
SQLx and Diesel reject `with`.

### Lazy relations (`@@`, `@(q)`)

```js
let min = 18;
let adults = @@users where age >= min order name;   // builds a query; nothing runs yet
min = 99;                                           // `adults` already captured 18
let some = @(adults) where active limit 10;         // runs: age >= 18 AND active
@(adults) with posts first                          // extensions: where, order, with, offset, shape
@(adults) count
```

`@@model where ...` (or `@@model::all`, with optional `order` and `offset`) captures its filter and
parameter values and returns an immutable `Relation`. `@(q)` takes more clauses and runs the read
like `@model`. A second `where` is combined with the first by `and`. `order` and `offset` may be
given once in total: an extension that repeats one the relation already set is an error. The row
cap still applies. A relation is read-only, so `@@... do update` and `@(q) do delete` are syntax
errors, and it can only be run with the registration that built it. It works on every adapter
(`with` still needs SeaORM).

## 6. Drafts and inserts

```js
let draft = @users::new;
draft.name = "Ann";
draft.age = 30;
let saved = @users do insert => draft;   // returns the stored record

@users do insert name = "Ann", age = 30
@users[42] do insert name = "Bea"        // explicit key
```

Omitted fields use database defaults.

## 7. Updates

```js
@users[42] do update age = age + 1
@users[42] do update age += 1            // += -= *= /= %=
@users where active do update age += 1
@users[42] do update => #{ name: "Ann B" }
@users::all do update active = true
```

- Updates are atomic in the database.
- Writes take no `order`, `offset` or `limit`.

## 8. Deletes

```js
@users[42] do delete
@users where age < 18 do delete
@users::all do delete
```

## 9. Describe

```js
@users describe
```

Prints fields, types, key order and known nullability/defaults via `print`, and returns `()`.

## 10. Transactions

```js
@>begin
@accounts[1] do update balance -= 100
@accounts[2] do update balance += 100
@>commit                                 // or @>rollback

@>transaction {                          // rolls back on error
    @accounts[1] do update balance -= 100;
    @accounts[2] do update balance += 100;
}
```

- Standalone commands autocommit.
- Use one `backend.session()` per console.

## 11. Safety

- Writes to all rows need `::all`; reads are capped.
- `register_read_only` rejects mutations.
- `guard_mutations(backend, |model, mutation| ...)` vetoes or confirms writes.

> [!CAUTION]
> Guards are not a security boundary. Use database permissions.

## 12. What is not supported

> [!NOTE]
> Reads always return the entire record as a map, so there is no column list. Take what you need
> in Rhai (`@users[42].email`, or `.map(|u| u.name)` on an array result).

| Not supported | Notes |
|---|---|
| Array fields on SQLite and MySQL | PostgreSQL only; other backends have no array type. Store a JSON string instead |
| UUID and decimal fields without `db-uuid` / `db-decimal` (or `db-big-decimal`) | Rejected before any request. With the features they are strings (UUID) and Rhai `Decimal`s |
| Both decimal features at once | Choose one of `db-decimal` or `db-big-decimal` |
| `money` columns | Use a `decimal`/`numeric` column |
| Filtering inside JSON documents | JSON fields are read and written as text; parse in Rhai with `parse_json` |
| Calculated columns, column aliases | Compute in Rhai after the read |
| `GROUP BY`, aggregates (`sum`, `avg`, ...) | Only `count` and `exists` |
| Joins | Not available. `with` relations: SeaORM only, see section 5 |
| `HAVING`, window functions, CTEs (`WITH`) | Not available |
| `DISTINCT`, `UNION`/`INTERSECT`/`EXCEPT` | Dedupe or combine in Rhai. A `distinct field` shape returning an array of values is a possible future addition |
| Subqueries (`IN (SELECT ...)`, scalar subqueries) | Run one read, pass the result as a variable |
| `CASE WHEN` | Supported as `if`/`else` expressions; see section 4 |
| `CAST` | Use `??`, `coalesce`, or convert in Rhai |
| `BETWEEN` | Write `age >= a && age <= b` |
| Ordering by expressions, `NULLS FIRST/LAST` | Order by fields only |
| Explicit fields in `order`, assignment targets or insert values | Use bare field names for order and assignment targets; insert values cannot reference fields |
| `INSERT ... SELECT`, `RETURNING` clauses | Insert returns the stored record |
| Multi-table `UPDATE`/`DELETE` | Single model per statement |
| DDL (`CREATE`, `ALTER`, `DROP`), `TRUNCATE` | Out of scope; use migrations |
| Raw SQL, stored procedures, locking (`FOR UPDATE`) | Not exposed |
| Upsert, bulk insert | Deferred |
| Nested transactions, savepoints | Rejected |
| Named connections | One pool per backend |
| Built-in confirmation prompts | The host implements them via `guard_mutations` |
| Unfiltered writes without `::all`; `where true` | Rejected by design |
| Unlimited result arrays | Capped (default 100) |

> [!NOTE]
> Unsupported field types, functions and backend capabilities return an explicit error.

Next: [reference](reference.md).
