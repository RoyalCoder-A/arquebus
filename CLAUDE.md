# arquebus

A distributed job manager for Rust, in the spirit of Celery (with project-specific differences that the
user explains per feature). Published as a public crate under MIT OR Apache-2.0.

## Stack

- Rust edition 2024, Cargo workspace, `crates/*`
- tokio (runtime), sqlx (PostgreSQL **and** SQLite, switchable), clap (CLI), dotenvy (`.env`)
- Shared dependency versions live in `[workspace.dependencies]`; crates use `{ workspace = true }`.
- Shared lints live in `[workspace.lints]`; every crate sets `[lints] workspace = true`.

## Structure

Each crate under `crates/` owns one responsibility. New crates are named `arquebus-<role>`. The
`arquebus` crate is the public entry point.

## Workflow

Every feature or bug fix goes through the `/dev` skill (`.claude/skills/dev/SKILL.md`):

1. **planner** writes a plan to `docs/plans/` and lists open questions and packages to install. The main
   session asks the user all of them before implementing.
2. **implementer** agents carry out the plan's tasks, in parallel within a wave, synced between waves.
3. **verifier** (plan fidelity, no guesses) and **reviewer** (best practices, security) run in parallel.
4. Any finding sends the work back to implementers; repeat 3–4 until both pass.

No unit or integration tests in this workflow. QE handles testing in a separate phase.

## Commands

```bash
cargo check --workspace --all-targets
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all
```

## Rules

- Never add a dependency the user has not approved.
- Never guess behaviour the user has not specified; ask.
- Never commit `.env` or secrets.
