//! The `SQLite` backend handle.

use std::sync::Arc;

use arquebus_repo::{Repo, RepoError};
use sqlx::{Pool, Sqlite};
use tokio::sync::Mutex;

use crate::rows::backend;
use crate::uow::SqliteUow;

/// `SQLite` storage backend: a connection pool that opens one transaction per unit of work.
///
/// Every unit of work is a write transaction started with `BEGIN IMMEDIATE`, so `SQLite` could only
/// run one at a time anyway. A `SqliteDb` therefore runs its units of work one at a time, in FIFO
/// order, through an in-process write gate: [`Repo::begin`] waits for the gate before it sends
/// `BEGIN IMMEDIATE`, and the returned [`SqliteUow`] holds it until it is committed, rolled back or
/// dropped. This keeps the pool's own connections from competing for `SQLite`'s write lock through
/// its busy handler.
///
/// Clones share the same gate. Share one `SqliteDb` (clone it) rather than building two over the
/// same database file.
#[derive(Debug, Clone)]
pub struct SqliteDb {
    pool: Pool<Sqlite>,
    gate: Arc<Mutex<()>>,
}

impl SqliteDb {
    /// Wraps an existing pool. arquebus requires a dedicated database.
    ///
    /// See the crate docs for the recommended pool settings (WAL journal mode and a
    /// `busy_timeout`).
    #[must_use]
    pub fn new(pool: Pool<Sqlite>) -> Self {
        Self {
            pool,
            gate: Arc::new(Mutex::new(())),
        }
    }
}

impl Repo for SqliteDb {
    type Uow = SqliteUow;

    async fn begin(&self) -> Result<SqliteUow, RepoError> {
        let gate = Arc::clone(&self.gate).lock_owned().await;
        let tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(backend)?;
        Ok(SqliteUow::new(tx, gate))
    }

    async fn migrate(&self) -> Result<(), RepoError> {
        sqlx::migrate!("./migrations")
            .run(&self.pool)
            .await
            .map_err(backend)
    }
}
