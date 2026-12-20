# AGENTS.md

Database query syntax for [Rhai](https://github.com/rhaiscript/rhai), registered directly on a Rhai engine.

## Read first

- `DB-HANDOFF.md` is the master spec and current handoff. Keep it up to date after each slice. Do not weaken or change agreed syntax or semantics without reporting the conflict and getting a decision.
- `README.md` for usage.

## Related repositories

- Rhai: <https://github.com/rhaiscript/rhai>. The syntax generator `rhai-syntax-gen` (`src/bin/`, feature `bin-features`) lives there. Do not modify it without coordination.
- Rhai book: <https://rhai.rs/book/>
- Rhai custom syntax: <https://rhai.rs/book/engine/custom-syntax.html>
- `migration/rhai-console-integration.patch` is reference only; it is not built.

## Layout

- `src/db/database.ungram` is the grammar; `src/db/database.generated` is generated from it (check in both).
- `src/db/mod.rs`, `src/db/expression.rs`: backend-neutral contract and expression translation.
- `src/db/sea_orm.rs`: SeaORM 2.x adapter (feature `db-sea-orm`).
- `src/db/sqlx.rs`: SQLx adapter (feature `db-sqlx`).
- `src/db/diesel.rs`: Diesel adapter over r2d2 pools (feature `db-diesel`; builds SQL with sea-query and binds it through a custom `QueryFragment`).
- `src/db/plan.rs`: table definitions and request planning shared by the SQLx and Diesel adapters.
- `src/db/sql.rs`: sea-query translation shared by all adapters (compiled with any adapter feature).
- Also run `cargo test --features db-diesel,db-sqlite,db-postgres --test db` for Diesel changes (its PostgreSQL tests have never been run locally).
- Also run `cargo test --features db-sqlx,db-sqlite,db-postgres --test db` for SQLx changes (PostgreSQL tests need `RHAI_TEST_POSTGRES_URL` and `--include-ignored`; the SQLx ones have never been run locally).
- `tests/db/`: mock, SQLite and PostgreSQL tests.

## Commands

```sh
rhai-syntax-gen --grammar src/db/database.ungram --output src/db/database.generated --check
cargo test --features db-sea-orm,db-sqlite,db-postgres --test db --locked
cargo test --test db --locked
cargo clippy --features db-sea-orm,db-sqlite,db-postgres --test db --locked -- -D warnings
cargo fmt --all -- --check
```

PostgreSQL tests are `#[ignore]` and need `RHAI_TEST_POSTGRES_URL` (a dedicated database; the role must be able to create schemas). Run them with:

```sh
cargo test --features db-sea-orm,db-sqlite,db-postgres --test db postgres_ -- --ignored --skip postgres_shared_pool_concurrency --skip postgres_pool_cross_runtime_control --test-threads=1
```

Cloud agents have no PostgreSQL: do not report those tests as passed; leave them to CI.
