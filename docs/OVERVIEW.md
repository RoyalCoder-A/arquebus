# arquebus — Project Overview

- **Last compacted:** 2026-12-08
- **Last compacted feature:** 0000

## What arquebus is

A distributed job manager for Rust, in the spirit of Celery. Published as a public crate under
MIT OR Apache-2.0.

## Architecture

Cargo workspace, one responsibility per crate under `crates/`.

| Crate | Responsibility | State |
|-------|----------------|-------|
| `arquebus` | Public entry point | Empty library crate (doc comment only) |

Shared dependency versions are declared in `[workspace.dependencies]` but not used by any crate yet:
tokio 1.54 (`full`), dotenvy 0.15, clap 4.6 (`derive`, `env`), sqlx 0.9 (`runtime-tokio`,
`tls-rustls-ring-webpki`, `postgres`, `sqlite`, `any`, `macros`, `migrate`).

## Key decisions

- **PostgreSQL and SQLite are both supported and switchable.** How switching works will be defined when
  the storage feature is implemented.
- **Edition 2024, `unsafe` forbidden, strict clippy** via `[workspace.lints]`.
- **Crates are named `arquebus-<role>`**; `arq` was already taken on crates.io.

## Known limits and follow-ups

- No features implemented yet.
- Not yet published to crates.io.

## Feature history

None yet.
