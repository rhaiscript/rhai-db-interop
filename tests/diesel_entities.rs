//! SeaORM-shaped entities, snapshots and backend wrapper over Diesel, so the
//! cross-backend scenarios match `cross_backend.rs` line for line.

use rhai_db_interop::diesel::{ColumnType, DieselBackend, DieselTable};
use rhai_db_interop::rhai::EvalAltResult;
use rhai_db_interop::{Backend, FieldInfo, Model, Mutation, MutationResult, Read, ReadResult};

use super::diesel_compat::DatabaseConnection;

pub trait Entity {
    fn table() -> DieselTable;
}

#[derive(Clone, Debug, PartialEq)]
pub struct UserRow {
    pub id: i32,
    pub name: String,
    pub age: i32,
    pub active: bool,
    pub email: Option<String>,
}

pub mod users {
    pub struct Entity;
    pub enum Column {
        Id,
    }

    pub type Model = super::UserRow;

    impl super::Entity for Entity {
        fn table() -> super::DieselTable {
            super::DieselTable::new("users")
                .column("id", super::ColumnType::Integer)
                .column("name", super::ColumnType::Text)
                .column("age", super::ColumnType::Integer)
                .column("active", super::ColumnType::Boolean)
                .column("email", super::ColumnType::Text)
                .nullable()
                .primary_key(["id"])
        }
    }

    impl Entity {
        pub fn find() -> super::Find {
            super::Find
        }

        pub fn find_by_id(id: i32) -> super::FindById {
            super::FindById(id)
        }
    }
}

pub mod numbers {
    pub struct Entity;

    impl super::Entity for Entity {
        fn table() -> super::DieselTable {
            super::DieselTable::new("numbers")
                .column("id", super::ColumnType::Integer)
                .column("amount", super::ColumnType::Double)
                .nullable()
                .primary_key(["id"])
        }
    }
}

pub mod orders {
    pub struct Entity;

    impl super::Entity for Entity {
        fn table() -> super::DieselTable {
            super::DieselTable::new("orders")
                .column("account", super::ColumnType::Text)
                .column("id", super::ColumnType::Integer)
                .column("status", super::ColumnType::Text)
                .primary_key(["account", "id"])
        }
    }
}

pub mod blobs {
    pub struct Entity;

    impl super::Entity for Entity {
        fn table() -> super::DieselTable {
            super::DieselTable::new("blobs")
                .column("id", super::ColumnType::Integer)
                .column("payload", super::ColumnType::Blob)
                .nullable()
                .primary_key(["id"])
        }
    }
}

pub trait QueryOrder {
    fn order_by_asc(self, column: users::Column) -> Self;
}

pub struct Find;

impl QueryOrder for Find {
    fn order_by_asc(self, _column: users::Column) -> Self {
        self
    }
}

impl Find {
    pub async fn all(self, db: &DatabaseConnection) -> Result<Vec<UserRow>, diesel::result::Error> {
        select_users(db, "").await
    }
}

pub struct FindById(i32);

impl FindById {
    pub async fn one(
        self,
        db: &DatabaseConnection,
    ) -> Result<Option<UserRow>, diesel::result::Error> {
        Ok(select_users(db, &format!("WHERE id = {}", self.0))
            .await?
            .pop())
    }
}

async fn select_users(
    db: &DatabaseConnection,
    filter: &str,
) -> Result<Vec<UserRow>, diesel::result::Error> {
    use diesel::sql_types::{BigInt, Bool, Integer, Nullable, Text};
    use diesel::RunQueryDsl;

    #[derive(diesel::QueryableByName)]
    struct SqliteRow {
        #[diesel(sql_type = BigInt)]
        id: i64,
        #[diesel(sql_type = Text)]
        name: String,
        #[diesel(sql_type = BigInt)]
        age: i64,
        #[diesel(sql_type = Bool)]
        active: bool,
        #[diesel(sql_type = Nullable<Text>)]
        email: Option<String>,
    }

    #[cfg(feature = "db-postgres")]
    #[derive(diesel::QueryableByName)]
    struct PgRow {
        #[diesel(sql_type = Integer)]
        id: i32,
        #[diesel(sql_type = Text)]
        name: String,
        #[diesel(sql_type = Integer)]
        age: i32,
        #[diesel(sql_type = Bool)]
        active: bool,
        #[diesel(sql_type = Nullable<Text>)]
        email: Option<String>,
    }

    #[cfg(feature = "db-mysql")]
    #[derive(diesel::QueryableByName)]
    struct MySqlRow {
        #[diesel(sql_type = Integer)]
        id: i32,
        #[diesel(sql_type = Text)]
        name: String,
        #[diesel(sql_type = Integer)]
        age: i32,
        #[diesel(sql_type = Bool)]
        active: bool,
        #[diesel(sql_type = Nullable<Text>)]
        email: Option<String>,
    }

    let sql = format!("SELECT id, name, age, active, email FROM users {filter} ORDER BY id");
    match db {
        DatabaseConnection::Sqlite(pool) => {
            let mut conn = pool.get().unwrap();
            Ok(diesel::sql_query(sql)
                .load::<SqliteRow>(&mut conn)?
                .into_iter()
                .map(|row| UserRow {
                    id: row.id as i32,
                    name: row.name,
                    age: row.age as i32,
                    active: row.active,
                    email: row.email,
                })
                .collect())
        }
        #[cfg(feature = "db-postgres")]
        DatabaseConnection::Postgres(pool) => {
            let mut conn = pool.get().unwrap();
            Ok(diesel::sql_query(sql)
                .load::<PgRow>(&mut conn)?
                .into_iter()
                .map(|row| UserRow {
                    id: row.id,
                    name: row.name,
                    age: row.age,
                    active: row.active,
                    email: row.email,
                })
                .collect())
        }
        #[cfg(feature = "db-mysql")]
        DatabaseConnection::MySql(pool) => {
            let mut conn = pool.get().unwrap();
            Ok(diesel::sql_query(sql)
                .load::<MySqlRow>(&mut conn)?
                .into_iter()
                .map(|row| UserRow {
                    id: row.id,
                    name: row.name,
                    age: row.age,
                    active: row.active,
                    email: row.email,
                })
                .collect())
        }
    }
}

/// Registers entities by type like `SeaOrmBackend`, delegating to `DieselBackend`.
pub struct CompatBackend(DieselBackend);

impl CompatBackend {
    pub fn new(db: DatabaseConnection) -> Result<Self, String> {
        DieselBackend::new(db).map(Self)
    }

    pub fn register<E: Entity>(&mut self, name: &str) -> Result<(), String> {
        self.0.register(name, E::table())
    }

    pub fn session(&self) -> Self {
        Self(self.0.session())
    }
}

impl Backend for CompatBackend {
    fn model_names(&self) -> Result<Vec<String>, Box<EvalAltResult>> {
        self.0.model_names()
    }

    fn model(&self, name: &str) -> Result<Model, Box<EvalAltResult>> {
        self.0.model(name)
    }

    fn describe(&self, name: &str) -> Result<Vec<FieldInfo>, Box<EvalAltResult>> {
        self.0.describe(name)
    }

    fn read(
        &self,
        model: &str,
        read: Read,
        max_rows: usize,
    ) -> Result<ReadResult, Box<EvalAltResult>> {
        self.0.read(model, read, max_rows)
    }

    fn mutate(
        &self,
        model: &str,
        mutation: Mutation,
    ) -> Result<MutationResult, Box<EvalAltResult>> {
        self.0.mutate(model, mutation)
    }

    fn transaction_begin(&self) -> Result<(), Box<EvalAltResult>> {
        self.0.transaction_begin()
    }

    fn transaction_commit(&self) -> Result<(), Box<EvalAltResult>> {
        self.0.transaction_commit()
    }

    fn transaction_rollback(&self) -> Result<(), Box<EvalAltResult>> {
        self.0.transaction_rollback()
    }

    fn transaction_begin_block(&self) -> Result<(), Box<EvalAltResult>> {
        self.0.transaction_begin_block()
    }

    fn transaction_finish_block(&self, commit: bool) -> Result<(), Box<EvalAltResult>> {
        self.0.transaction_finish_block(commit)
    }
}
