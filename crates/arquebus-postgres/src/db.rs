//! The `PostgreSQL` [`Repo`] handle.

use arquebus_repo::{Repo, RepoError};
use sqlx::{Pool, Postgres};

use crate::rows::backend;
use crate::uow::PostgresUow;

/// `PostgreSQL` storage backend: a cloneable handle around a connection pool.
///
/// Each unit of work is one `sqlx` transaction started with `BEGIN`. arquebus requires a dedicated
/// database (see the crate docs).
#[derive(Debug, Clone)]
pub struct PostgresDb {
    pool: Pool<Postgres>,
}

impl PostgresDb {
    /// Wraps an existing connection pool.
    #[must_use]
    pub fn new(pool: Pool<Postgres>) -> Self {
        Self { pool }
    }
}

impl Repo for PostgresDb {
    type Uow = PostgresUow;

    async fn begin(&self) -> Result<Self::Uow, RepoError> {
        let tx = self.pool.begin().await.map_err(backend)?;
        Ok(PostgresUow::new(tx))
    }

    async fn migrate(&self) -> Result<(), RepoError> {
        sqlx::migrate!("./migrations")
            .run(&self.pool)
            .await
            .map_err(backend)
    }
}
