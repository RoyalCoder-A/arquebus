//! # arquebus-postgres
//!
//! `PostgreSQL` storage backend for arquebus. Build a `sqlx::Pool<Postgres>` yourself and wrap it with
//! [`PostgresDb::new`]; pass the result to the broker.
//!
//! ## Dedicated database
//!
//! arquebus requires a **dedicated database**. Its tables use the `arquebus_` prefix, but its embedded
//! migrations are tracked in sqlx's `_sqlx_migrations` table, which must not be shared with another
//! application's migrations.

mod db;
mod rows;
mod uow;

pub use db::PostgresDb;
pub use uow::PostgresUow;

/// The `sqlx` crate this backend is built on, re-exported so callers can build a matching
/// `Pool<Postgres>` without depending on `sqlx` directly.
pub use sqlx;
