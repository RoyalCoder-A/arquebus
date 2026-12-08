//! The `SQLite` backend handle.

use arquebus_repo::{Repo, RepoError};
use sqlx::{Pool, Sqlite};

use crate::rows::backend;
use crate::uow::SqliteUow;

/// `SQLite` storage backend: a connection pool that opens one transaction per unit of work.
///
/// Write transactions are started with `BEGIN IMMEDIATE` so that concurrent units of work take the
/// write lock up front instead of failing on lock upgrade.
#[derive(Debug, Clone)]
pub struct SqliteDb {
    pool: Pool<Sqlite>,
}

impl SqliteDb {
    /// Wraps an existing pool. arquebus requires a dedicated database.
    #[must_use]
    pub fn new(pool: Pool<Sqlite>) -> Self {
        Self { pool }
    }
}

impl Repo for SqliteDb {
    type Uow = SqliteUow;

    async fn begin(&self) -> Result<SqliteUow, RepoError> {
        let tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(backend)?;
        Ok(SqliteUow::new(tx))
    }

    async fn migrate(&self) -> Result<(), RepoError> {
        sqlx::migrate!("./migrations")
            .run(&self.pool)
            .await
            .map_err(backend)
    }
}
