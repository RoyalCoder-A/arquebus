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
//! | `client` | yes | [`client`]: submit jobs to a broker and wait for their results |
//! | `sqlite` | no | `sqlite`: `SQLite` storage backend |
//! | `postgres` | no | `postgres`: `PostgreSQL` storage backend |
//!
//! The broker module also re-exports the storage traits as `broker::arquebus_repo`.
//!
//! ## Security
//!
//! Authentication is optional and uses one shared secret token. Set the same `AuthToken` on
//! `broker::BrokerConfig::auth_token`, `worker::WorkerConfig::auth_token` and
//! `client::ClientConfig::auth_token`; clients send it in their `Hello` too. `AuthToken` is
//! re-exported as `broker::AuthToken`, `worker::AuthToken` and `client::AuthToken`.
//! Create a fresh random token with `AuthToken::generate()`. A connection with a missing or wrong
//! token is answered with `Unauthorized` and closed. With no token configured (the default), the
//! broker accepts anyone who can reach its port and logs a warning at start-up.
//!
//! The protocol is unencrypted: the token travels in clear over plain TCP, so anyone who can observe
//! the network can capture it. TLS is not provided. Bind brokers to a trusted network only, or
//! tunnel the connection (VPN, SSH, stunnel).
//!
//! Each broker needs a database dedicated to arquebus. `SQLite` users should build their pool with
//! the settings recommended in the `sqlite` module docs (WAL journal mode and a `busy_timeout`).
//!
//! This crate is under early development. Its API is not stable yet.

#[cfg(feature = "broker")]
pub use arquebus_broker as broker;
#[cfg(feature = "client")]
pub use arquebus_client as client;
#[cfg(feature = "postgres")]
pub use arquebus_postgres as postgres;
#[cfg(feature = "sqlite")]
pub use arquebus_sqlite as sqlite;
#[cfg(feature = "worker")]
pub use arquebus_worker as worker;
