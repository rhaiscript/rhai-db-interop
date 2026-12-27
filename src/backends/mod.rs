#[cfg(feature = "db-diesel")]
pub mod diesel;
#[cfg(feature = "db-sea-orm")]
pub mod sea_orm;
#[cfg(feature = "db-sqlx")]
pub mod sqlx;

#[cfg(any(feature = "db-sqlx", feature = "db-diesel"))]
pub(crate) mod plan;
#[cfg(any(feature = "db-sea-orm", feature = "db-sqlx", feature = "db-diesel"))]
#[allow(clippy::too_many_arguments)]
pub(crate) mod sql;
