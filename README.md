# arquebus

A distributed job manager for Rust, in the spirit of [Celery](https://docs.celeryq.dev/).

> **Status:** early development. Nothing is stable yet.

## Stack

- [tokio](https://tokio.rs) async runtime
- [sqlx](https://github.com/launchbadge/sqlx), with switchable PostgreSQL and SQLite backends
- [clap](https://docs.rs/clap) for the CLI
- [dotenvy](https://docs.rs/dotenvy) for `.env` configuration

## Layout

This is a Cargo workspace. Each crate under `crates/` owns one responsibility.

| Crate | Purpose |
|-------|---------|
| `arquebus` | Public entry-point crate |

## Development

```bash
cp .env.example .env
cargo build --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all
```

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in the work by you, as defined in the Apache-2.0 license, shall be
dual licensed as above, without any additional terms or conditions.
