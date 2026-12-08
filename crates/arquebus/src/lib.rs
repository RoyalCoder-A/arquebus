//! # arquebus
//!
//! A distributed job manager for Rust, in the spirit of Celery.
//!
//! This crate is the public entry point. It re-exports the arquebus libraries behind Cargo features:
//!
//! | Feature | Default | Module |
//! |---------|---------|--------|
//! | `broker` | yes | [`broker`]: run a broker in your application |
//! | `worker` | yes | [`worker`]: run job handlers that pull work from a broker |
//! | `sqlite` | no | `sqlite`: `SQLite` storage backend |
//! | `postgres` | no | `postgres`: `PostgreSQL` storage backend |
//!
//! The broker module also re-exports the storage traits as `broker::arquebus_repo`.
//!
//! The arquebus protocol is unencrypted and unauthenticated; bind brokers to a trusted network only.
//! Each broker needs a database dedicated to arquebus.
//!
//! This crate is under early development. Its API is not stable yet.

#[cfg(feature = "broker")]
pub use arquebus_broker as broker;
#[cfg(feature = "postgres")]
pub use arquebus_postgres as postgres;
#[cfg(feature = "sqlite")]
pub use arquebus_sqlite as sqlite;
#[cfg(feature = "worker")]
pub use arquebus_worker as worker;
