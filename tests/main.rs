#[cfg(feature = "db-sea-orm")]
mod array_json;
#[cfg(feature = "db-sea-orm")]
mod cross_backend;
#[cfg(all(
    feature = "db-sqlite",
    feature = "db-uuid",
    any(feature = "db-decimal", feature = "db-big-decimal"),
    any(feature = "db-sea-orm", feature = "db-sqlx", feature = "db-diesel")
))]
mod decimal_uuid;
#[cfg(all(feature = "db-diesel", feature = "db-sqlite"))]
mod diesel;
#[cfg(all(feature = "db-diesel", feature = "db-sqlite", feature = "db-postgres"))]
mod diesel_array_json;
#[cfg(all(feature = "db-diesel", feature = "db-sqlite"))]
mod diesel_compat;
#[cfg(all(feature = "db-diesel", feature = "db-sqlite", feature = "db-postgres"))]
mod diesel_cross;
#[cfg(all(feature = "db-diesel", feature = "db-sqlite", feature = "db-postgres"))]
mod diesel_entities;
mod mock;
#[cfg(feature = "db-sea-orm")]
mod regex;
#[cfg(all(feature = "db-sea-orm", feature = "db-sqlite"))]
mod relations;
#[cfg(feature = "db-sea-orm")]
mod sea_orm;
#[cfg(all(feature = "db-sqlx", feature = "db-sqlite"))]
mod sqlx;
#[cfg(all(feature = "db-sqlx", feature = "db-sqlite", feature = "db-postgres"))]
mod sqlx_array_json;
#[cfg(all(feature = "db-sqlx", feature = "db-sqlite"))]
mod sqlx_compat;
#[cfg(all(feature = "db-sqlx", feature = "db-sqlite", feature = "db-postgres"))]
mod sqlx_cross;
#[cfg(all(feature = "db-sqlx", feature = "db-sqlite", feature = "db-postgres"))]
mod sqlx_entities;
