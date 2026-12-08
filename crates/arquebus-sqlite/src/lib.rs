//! # arquebus-sqlite
//!
//! `SQLite` storage backend for arquebus. Build a `sqlx::Pool<Sqlite>` yourself and wrap it with
//! [`SqliteDb::new`]; pass the result to the broker.
//!
//! Requires `SQLite` 3.35 or newer. Write transactions are started with `BEGIN IMMEDIATE`.
//!
//! ## Configuration
//!
//! Build the pool with WAL journal mode and an explicit `busy_timeout`:
//!
//! ```no_run
//! use std::time::Duration;
//!
//! use arquebus_sqlite::SqliteDb;
//! use arquebus_sqlite::sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions};
//!
//! # async fn build() -> Result<SqliteDb, arquebus_sqlite::sqlx::Error> {
//! let options = SqliteConnectOptions::new()
//!     .filename("arquebus.db")
//!     .create_if_missing(true)
//!     .journal_mode(SqliteJournalMode::Wal)
//!     .busy_timeout(Duration::from_secs(5));
//! let pool = SqlitePoolOptions::new().connect_with(options).await?;
//! let db = SqliteDb::new(pool);
//! # Ok(db)
//! # }
//! ```
//!
//! - **WAL journal mode** keeps the write lock for a shorter time than the default rollback
//!   journal (`DELETE`) and lets readers run alongside the writer. WAL needs a local filesystem,
//!   not a network share, and creates `-wal` and `-shm` files next to the database.
//! - **`busy_timeout`** bounds how long a connection waits for a lock held by someone else: another
//!   process touching the file (a backup, the `sqlite3` CLI), or the rollback of a dropped
//!   transaction that `sqlx` runs when the connection is next used.
//! - **`synchronous`**: `FULL` (sqlx's default) is the safe choice for durability.
//!
//! Each [`SqliteDb`] runs one unit of work at a time, in FIFO order, through an in-process write
//! gate, so the pool's connections never compete for `SQLite`'s write lock among themselves. The
//! gate is shared by clones only: share one `SqliteDb` (clone it) rather than building two over the
//! same file.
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
