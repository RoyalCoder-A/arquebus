//! # arquebus-sqlite
//!
//! `SQLite` storage backend for arquebus. Build a `sqlx::Pool<Sqlite>` yourself and wrap it with
//! [`SqliteDb::new`]; pass the result to the broker.
//!
//! Requires `SQLite` 3.35 or newer. Write transactions are started with `BEGIN IMMEDIATE`.
//!
//! ## Dedicated database
//!
//! arquebus requires a **dedicated database**. Its tables use the `arquebus_` prefix, but its embedded
//! migrations are tracked in sqlx's `_sqlx_migrations` table, which must not be shared with another
//! application's migrations.

mod db;
mod rows;
mod uow;

pub use db::SqliteDb;
pub use uow::SqliteUow;

/// The `sqlx` crate this backend is built on, re-exported so callers can build a matching
/// `Pool<Sqlite>` without depending on `sqlx` directly.
pub use sqlx;
