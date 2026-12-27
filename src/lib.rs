//! Backend-neutral database read syntax.
//!
//! Applications register a backend on a Rhai engine with [`register`].
//!
//! The syntax callbacks resolve model metadata and capture Rhai values before
//! calling the backend. Backends validate native key types and capabilities,
//! execute the resulting request, and report unsupported operations as errors.
//! A keyed read returns one map; a filtered read returns an array subject to a
//! configurable limit. Neither kind returns a live, writable database object.

#[cfg(all(feature = "db-decimal", feature = "db-big-decimal"))]
compile_error!("enable only one of `db-decimal` or `db-big-decimal`");

#[cfg(any(
    all(feature = "db-sea-orm", feature = "db-sqlx"),
    all(feature = "db-sea-orm", feature = "db-diesel"),
    all(feature = "db-sqlx", feature = "db-diesel")
))]
compile_error!(
    "enable only one adapter feature: `db-sea-orm`, `db-sqlx` or `db-diesel` (one backend per engine)"
);

pub mod console;
mod contract;
mod expression;
mod registration;

pub mod backends;
#[path = "database.generated.rs"]
#[rustfmt::skip]
pub mod syntax;

#[cfg(feature = "db-diesel")]
pub use backends::diesel;
#[cfg(feature = "db-sea-orm")]
pub use backends::sea_orm;
#[cfg(feature = "db-sqlx")]
pub use backends::sqlx;

pub use contract::*;
pub use registration::{
    register, register_read_only, register_read_only_with_limit, register_with_limit,
    DEFAULT_ARRAY_LIMIT, MAX_MEMBERSHIP_VALUES,
};
pub use rhai;
