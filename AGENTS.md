# AGENTS.md

Database query syntax for [Rhai](https://github.com/rhaiscript/rhai), registered directly on a Rhai engine.

## Read first

- `DB-HANDOFF.md` is the master spec and current handoff. Keep it up to date after each slice. Do not weaken or change agreed syntax or semantics without reporting the conflict and getting a decision.
- `README.md` is the front page; user docs are in `docs/`: `syntax-tutorial.md`, `reference.md` and one integration guide per adapter (`sea-orm.md`, `sqlx.md`, `diesel.md`). Update them with any syntax, API or adapter change (including the "not supported" table in the tutorial).

## Related repositories

- Rhai: <https://github.com/rhaiscript/rhai>. The syntax generator `rhai-syntax-gen` (`src/bin/`, feature `bin-features`) lives there. Do not modify it without coordination.
- Rhai book: <https://rhai.rs/book/>
- Rhai custom syntax: <https://rhai.rs/book/engine/custom-syntax.html>
- `migration/rhai-console-integration.patch` is reference only; it is not built.

## Layout

- `src/database.ungram` is the grammar; `src/database.generated.rs` is generated from it (check in both).
- `src/lib.rs`, `src/expression.rs`: backend-neutral contract and expression translation.
- `src/contract.rs`: backend-neutral public types and the `Backend` contract.
- `src/registration.rs`: custom-syntax registration and Rhai handlers.
- `src/backends/sea_orm.rs`: SeaORM 2.x adapter (feature `db-sea-orm`).
- `src/backends/sqlx.rs`: SQLx adapter (feature `db-sqlx`).
- `src/backends/diesel.rs`: Diesel adapter over r2d2 pools (feature `db-diesel`; builds SQL with sea-query and binds it through a custom `QueryFragment`).
- `src/backends/plan.rs`: table definitions and request planning shared by the SQLx and Diesel adapters.
- `src/backends/sql.rs`: sea-query translation shared by all adapters (compiled with any adapter feature).
- Also run `cargo test --features db-diesel,db-sqlite,db-postgres --test db` for Diesel changes.
- Also run `cargo test --features db-sqlx,db-sqlite,db-postgres --test db` for SQLx changes (PostgreSQL tests need `RHAI_TEST_POSTGRES_URL` and `--include-ignored`).
- `tests/`: single `db` test target (`tests/main.rs`; `autotests = false`): mock, SQLite and PostgreSQL tests.

## Commands

```sh
rhai-syntax-gen --grammar src/database.ungram --output src/database.generated.rs --check
cargo test --features db-sea-orm,db-sqlite,db-postgres --test db --locked
cargo test --test db --locked
cargo clippy --features db-sea-orm,db-sqlite,db-postgres --test db --locked -- -D warnings
cargo fmt --all -- --check
```

PostgreSQL tests are `#[ignore]` and need `RHAI_TEST_POSTGRES_URL` (a dedicated database; the role must be able to create schemas). Run them with:

```sh
cargo test --features db-sea-orm,db-sqlite,db-postgres --test db postgres_ -- --ignored --skip postgres_shared_pool_concurrency --skip postgres_pool_cross_runtime_control --test-threads=1
```

### Test databases

- **Linux:** run PostgreSQL and MySQL in containers (start `dockerd` if `docker info` fails; Docker works in the agent environment). Never skip database tests as "unverifiable" there. For example:

  ```sh
  docker run -d --name rhai-pg -e POSTGRES_USER=rhai_test -e POSTGRES_PASSWORD=ci-only-password -e POSTGRES_DB=rhai_test -p 5432:5432 postgres:16
  export RHAI_TEST_POSTGRES_URL=postgres://rhai_test:ci-only-password@localhost:5432/rhai_test
  ```

  ```sh
  docker run -d --name rhai-mysql -e MYSQL_ROOT_PASSWORD=ci-only-password -e MYSQL_DATABASE=rhai_test -p 3306:3306 mysql:8.4
  export RHAI_TEST_MYSQL_URL=mysql://root:ci-only-password@127.0.0.1:3306/rhai_test
  ```

  Use `127.0.0.1` for MySQL (Diesel treats `localhost` as a socket), add `db-mysql` to the features and filter with `mysql`. Diesel's MySQL feature needs `libmariadb-dev` and `pkg-config` installed. Disk is small: run one database at a time and delete `target/debug/incremental` between runs. Remove the containers when done.
- **Windows:** containers are not available; use the locally installed test databases.

Cloud agents have no PostgreSQL: do not report those tests as passed; leave them to CI.
