//! # arquebus-repo
//!
//! Storage abstraction for arquebus: domain types (`JobRecord`, `JobDefinition`, ...) and the
//! `Repo` / `UnitOfWork` / `JobStore` / `DefinitionStore` traits implemented by the storage backends
//! (`arquebus-sqlite`, `arquebus-postgres`).
//!
//! A unit of work is one database transaction: the broker begins it, runs one service operation's
//! reads and writes through it, then commits or rolls back. This crate does not depend on any database
//! driver.

mod error;
mod model;
mod repo;

pub use error::RepoError;
pub use model::{ClaimedJob, JobDefinition, JobId, JobRecord, JobStatus, Millis, NewJob};
pub use repo::{DefinitionStore, JobStore, LastError, Repo, UnitOfWork};
