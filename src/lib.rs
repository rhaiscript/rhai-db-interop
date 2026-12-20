//! Database query syntax and backend integration for Rhai.

/// Backend-neutral database query syntax.
#[cfg(feature = "db")]
pub mod db;

/// Rhai version used by this crate.
pub use rhai;
