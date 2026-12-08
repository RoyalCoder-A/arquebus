# Shared-secret token authentication (broker, worker, client)

> Status: **revision 3, approved for implementation.** All open questions from revision 1 (Q1–Q15)
> are answered; see "Decisions". Packages `subtle`, `sha2` and `rand` are approved. Revision 3
> replaces `getrandom` (declined) with `rand` for `AuthToken::generate`.

## Goal

The broker can be configured with one shared secret token (an API-key-like string). Every connection
(worker or client) must present that token in its first frame. When auth is enabled:

- A `Hello` with the correct token proceeds exactly as today (`Welcome` / `ClientWelcome`).
- A `Hello` with a missing or wrong token gets `HelloReply::Unauthorized {}` and the connection is
  closed. No session is created, nothing is resumed, no job is submitted or read.
- The token is compared in constant time (SHA-256 + `subtle`) and never appears in logs, `Debug`
  output, or error messages.
- The worker sends its configured token on every connection attempt (including resumes); on
  `Unauthorized` it stops with `WorkerError::Unauthorized` and does not reconnect.
- The client side of the protocol (`Hello { role: Client, .. }`) carries the same token field, so a
  future client crate (or any app speaking the protocol) authenticates the same way.
- `AuthToken::generate()` creates a fresh random token (32 OS-random bytes, lowercase hex, 64 chars).

## Decisions

| # | Question | Decision |
|---|----------|----------|
| D1 | How is the token configured? | Library config fields only: `BrokerConfig::auth_token`, `WorkerConfig::auth_token`. No env helper, no automatic `.env`/env reading, no CLI flag. |
| D2 | One token or several? | One shared token for clients and workers. |
| D3 | Can auth be off? | Yes: `auth_token: None` (the default) disables auth; the broker logs a `warn` at start-up. |
| D4 | Transmission | New optional `token` field at the top level of `Hello` (plain text in the JSON frame). |
| D5 | Protocol version | Stays at 1; the field is additive and optional on the wire. |
| D6 | Comparison | SHA-256 of both tokens, digests compared with `subtle::ConstantTimeEq::ct_eq` (no length leak). |
| D7 | Broker reply on failure | New `HelloReply::Unauthorized {}`, then close. Missing and wrong tokens get the same reply. |
| D8 | Worker on failure | Stops with `WorkerError::Unauthorized`; no reconnect. |
| D9 | Brute-force mitigation | Nothing beyond existing `hello_timeout` and `max_connections`. |
| D10 | Length rules | 16 to 1024 bytes (inclusive), any characters, enforced by `AuthToken::new`. |
| D11 | Where tokens live | Configuration only (process memory). No storage, no migration. |
| D12 | Logging / redaction | Hand-written redacted `Debug`; token never logged; failed auth logged at `warn` with peer address and role kind only. No zeroize. |
| D13 | Encryption | TLS out of scope; docs state the token travels in clear and to use a trusted network or tunnel. |
| D14 | Client library | Protocol field + broker enforcement only; no client crate. |
| D15 | Token generation | **Changed from the revision-1 recommendation:** provide `AuthToken::generate()`. Uses `rand` (`rand::rngs::SysRng`, the OS CSPRNG; `getrandom` as a direct dependency was declined); format is 32 random bytes, lowercase hex (hand-written encoder, no hex crate). |
| D16 | Configured token validation (added after review) | `AuthToken` can be built via serde without the length check. `broker::run` must check that a configured `auth_token` (when `Some`) has a byte length within `AuthToken::MIN_LEN..=AuthToken::MAX_LEN`, and otherwise return `BrokerError::Config` (like the `max_message_size` check), with a message giving lengths only. Tokens presented on the wire stay unvalidated (bounded by frame size); `Deserialize` is unchanged. Document this on `BrokerConfig::auth_token` and in `run`'s `# Errors`. |

## Context

Current state (from `docs/features/0001-broker-worker-repo.md`, confirmed in code):

- **No auth exists.** Docs in four places say the protocol is unauthenticated:
  `crates/arquebus-proto/src/lib.rs:11-14`, `crates/arquebus-broker/src/lib.rs:63-66`,
  `crates/arquebus-worker/src/lib.rs:26-29`, `crates/arquebus/src/lib.rs:16`. The feature doc also
  lists "session ids are guessable and resume is unauthenticated" as a known limit.
- **Handshake.** The first frame is `Hello { protocol: u32, role: Role }`
  (`crates/arquebus-proto/src/message.rs:12-24`), replied to with `HelloReply::{Welcome,
  ClientWelcome, Rejected { reason }}` (`message.rs:79-110`; `HelloReply` and `Role` are
  `#[non_exhaustive]`, `Hello` is a plain struct deriving `Debug, Clone, PartialEq, Serialize,
  Deserialize`).
- **Broker side.** `crates/arquebus-broker/src/conn.rs:98-162` (`handle`) reads `Hello` under
  `hello_timeout`, checks `protocol` (`conn.rs:128-136`, replying via `reject`, `conn.rs:243-249`,
  which logs the reason at `info`), then dispatches to `run_client` / `run_worker`. Configuration is
  `BrokerConfig` (`crates/arquebus-broker/src/config.rs`, derives `Debug, Clone, PartialEq, Eq`,
  has `Default`). Start-up validation lives in `run` (`crates/arquebus-broker/src/broker.rs:55-60`,
  returns `BrokerError::Config`).
- **Worker side.** `WorkerConfig` (`crates/arquebus-worker/src/config.rs`, derives `Debug, Clone,
  PartialEq, Eq`) is copied into `LinkParams` in `crates/arquebus-worker/src/worker.rs:241-251`. The
  link thread builds `Hello` in `Link::connect` (`crates/arquebus-worker/src/link.rs:381-390`) and
  maps `HelloReply::Rejected` to `Stop::Rejected` → `WorkerError::Rejected` (no reconnect,
  `link.rs:240-242`, `link.rs:446`).
- **Client side.** There is **no client crate**. Clients exist only as the protocol role
  `Role::Client` (D14).
- **No CLI or env loading exists.** The broker and worker are libraries configured by structs from the
  embedding app (D1).
- `subtle 2.6.1`, `sha2 0.11.3` and `rand 0.10.4` are already in `Cargo.lock`
  transitively, but none is in `[workspace.dependencies]` or a direct dependency of any crate.
- Workspace lints warn on `unwrap_used`, `expect_used`, `panic`; `generate` must therefore return a
  `Result` rather than panic on an OS randomness failure.

Docs/code mismatch: `docs/OVERVIEW.md` still says no crates are used and no features exist; the
feature doc 0001 is accurate. Not relevant to this work beyond noting it.

## Design

### Crate placement

All changes fit existing crates; no new crate.

- `arquebus-proto` owns the wire type, comparison and generation, because the token is part of `Hello`
  and is shared by broker, worker and the future client. A separate `arquebus-auth` crate would hold
  one small type and add a dependency edge for nothing.
- `arquebus-broker` enforces it; `arquebus-worker` sends it; `arquebus` only updates docs.

### `AuthToken` (new file `crates/arquebus-proto/src/auth.rs`)

```rust
/// A shared secret presented in `Hello`. Debug output is redacted.
#[derive(Clone)]
pub struct AuthToken(Box<str>);

impl AuthToken {
    /// Minimum length in bytes (D10).
    pub const MIN_LEN: usize = 16;
    /// Maximum length in bytes (D10).
    pub const MAX_LEN: usize = 1024;
    /// Validates length (bytes) and returns the token.
    pub fn new(token: impl Into<String>) -> Result<Self, InvalidAuthToken>;
    /// A new random token: 32 bytes from the OS CSPRNG, lowercase hex (64 chars) (D15).
    pub fn generate() -> Result<Self, GenerateAuthTokenError>;
    /// The raw secret, e.g. to print a generated token once or forward it. Named to make leaks
    /// visible in review.
    pub fn expose_secret(&self) -> &str;
    /// Constant-time check of a presented token against this one (D6).
    pub fn verify(&self, presented: &AuthToken) -> bool;
}
```

- `Debug` is implemented by hand and prints `AuthToken(<redacted>)`. No `Display` impl (D12).
- `PartialEq`/`Eq` are implemented by hand via `verify` (needed because `Hello`, `BrokerConfig` and
  `WorkerConfig` derive `PartialEq`/`Eq`).
- `verify` (D6): compute `sha2::Sha256::digest` of both byte strings and compare the two 32-byte
  digests with `subtle::ConstantTimeEq::ct_eq`, converting the `Choice` to `bool` only at the end.
  Hashing first removes the length leak (`subtle`'s slice `ct_eq` short-circuits on differing
  lengths). Implementers must check the `sha2 0.11` digest API with Context7 before writing it.
- `Serialize` writes the raw string. `Deserialize` reads a string **without** length validation
  (an over-long or empty presented token simply fails `verify`; the frame size limit already bounds
  it). Only `AuthToken::new` validates, since that is the configuration path.
- `InvalidAuthToken` is a `thiserror` enum, `#[non_exhaustive]`: `TooShort { len, min }`,
  `TooLong { len, max }`. Messages state lengths only, never content.

#### `AuthToken::generate` (D15)

- `const GENERATED_BYTES: usize = 32;` (256 bits of entropy).
- Source: `rand::rngs::SysRng` (rand 0.10, feature `sys_rng`), a stateless handle to the operating
  system's CSPRNG. It implements `rand::TryRng` and the marker `rand::TryCryptoRng` (verified in the
  rand 0.10.4 / getrandom 0.4.4 sources and rand's SECURITY.md: "`SysRng` is a stateless generator
  ... no possible state to leak and cannot be improperly seeded"). `ThreadRng` / `rand::rng()` are
  **not** used: they need the extra `std_rng`/`thread_rng` features, and `rand::rng()` panics when the
  OS source fails.
- Steps: `use rand::TryRng as _;` then `let mut buf = [0u8; GENERATED_BYTES];
  rand::rngs::SysRng.try_fill_bytes(&mut buf)` — signature `fn try_fill_bytes(&mut self, dst: &mut
  [u8]) -> Result<(), Self::Error>`, with `Self::Error = rand::rngs::SysError` (re-export of
  `getrandom::Error`). On error return `GenerateAuthTokenError`. Implementers confirm the exact paths
  with Context7 (`/rust-random/rand`, version 0.10) before writing the call.
- Because `try_fill_bytes` is **fallible**, `generate()` keeps returning
  `Result<AuthToken, GenerateAuthTokenError>` (the workspace lints forbid `unwrap`/`expect`/`panic`,
  so the error cannot be swallowed).
- Encode with a private hand-written lowercase-hex encoder (no `hex` crate):
  `const HEX: &[u8; 16] = b"0123456789abcdef";` and for each byte push
  `char::from(HEX[usize::from(b >> 4)])` and `char::from(HEX[usize::from(b & 0x0f)])` into a
  `String::with_capacity(2 * GENERATED_BYTES)`. Both indices are provably `< 16`.
- Result: 64 ASCII characters, which satisfies D10 (16–1024 bytes). Construct the token directly
  (`AuthToken(s.into_boxed_str())`); no need to go through `new`.
- The stack buffer is **not** zeroed after encoding (D12: no zeroize).
- `GenerateAuthTokenError`: an opaque `thiserror` struct (one private field,
  no public constructor), message `"failed to read random bytes from the operating system: {0}"`.
  The private field holds the `rand::rngs::SysError` and is used only through `Display`. No `rand` or
  `getrandom` type appears in any public signature, `#[source]`, `From` impl, or accessor, so a future
  `rand` upgrade is not a breaking change.
- Docs on `generate`: the returned token is a secret; persist it in the app's own secret storage and
  configure the same value on broker and workers; `expose_secret()` yields the string.

### Protocol (`crates/arquebus-proto/src/message.rs`)

- `Hello` gains `pub token: Option<AuthToken>` with `#[serde(default, skip_serializing_if =
  "Option::is_none")]` (D4). Wire form: `{"protocol":1,"token":"...","role":{...}}`. The token sits
  at the top level so both roles share it.
- `HelloReply` gains `Unauthorized {}` (D7). Doc comment: sent when the broker requires a token and
  the `Hello` carried none or a wrong one; the connection is then closed. The reply does not
  distinguish missing from wrong.
- `Hello::PROTOCOL_VERSION` stays `1` (D5).
- `lib.rs`: add `mod auth;`, export `AuthToken`, `InvalidAuthToken`, `GenerateAuthTokenError`; rewrite
  the Security section: optional shared-token auth; the token travels **in clear** over plain TCP, so a
  network observer can capture it; bind to trusted networks or tunnel (VPN, SSH, stunnel); TLS is not
  provided (D13).

### Broker

- `BrokerConfig` gains `pub auth_token: Option<AuthToken>`, default `None` (D1, D2, D3).
  Doc: when `Some`, every `Hello` must carry an equal token; when `None`, auth is disabled and any
  token sent is ignored.
- `run` (`broker.rs`): if `auth_token` is `None`, log once at start-up
  `tracing::warn!("authentication is disabled; anyone who can reach the listener can use the broker")`
  (D3). Nothing else to validate (the type is validated on construction).
- `conn.rs::handle`: right after the protocol-version check and before the role `match`: if
  `ctx.config.auth_token` is `Some(expected)` and `hello.token` is `None` or
  `!expected.verify(presented)`, call a new `unauthorized(peer, &mut writer, role_kind, timeout)`
  helper next to `reject` that logs `tracing::warn!(%peer, role = role_kind, "authentication failed;
  closing connection")` with `role_kind` being `"client"` or `"worker"` (D12; no token, no worker
  name), writes `HelloReply::Unauthorized {}` via the existing `write_handshake` bounded by
  `frame_read_timeout`, and returns. For a role the broker does not know (the existing `_` arm),
  `role_kind` is `"unknown"`. This runs before `run_worker`, so an unauthenticated worker never
  reaches `open_session` / `resume_session` and cannot resume or hijack a session. No delay or rate
  limit (D9).
- The `hello` value (which now holds the token) must never be logged with `?hello`. The redacted
  `Debug` is a second line of defence.
- `lib.rs` docs: replace the Security section; add `Unauthorized` to the handshake paragraph;
  re-export `AuthToken`, `InvalidAuthToken`, `GenerateAuthTokenError`.

### Worker

- `WorkerConfig` gains `pub auth_token: Option<AuthToken>`, default `None`. Doc: sent in every `Hello`
  (first connection and every reconnect/resume).
- `LinkParams` and `Link` gain `auth_token: Option<AuthToken>`; `worker.rs` passes `config.auth_token`.
- `Link::connect` sets `token: self.auth_token.clone()` in `Hello`.
- Reply handling: `HelloReply::Unauthorized {}` → new `Stop::Unauthorized` → new
  `WorkerError::Unauthorized` (message: "the broker rejected the worker's authentication token");
  the worker stops without reconnecting (D8). Logged once at `error`, without the token.
- Re-export `AuthToken`, `InvalidAuthToken`, `GenerateAuthTokenError` from `arquebus_worker`.
  `lib.rs` Security section updated.

### Storage / migrations

None (D11). No schema change for Postgres or SQLite.

### Errors summary

| Where | New item |
|-------|----------|
| proto | `InvalidAuthToken { TooShort, TooLong }` from `AuthToken::new` |
| proto | `GenerateAuthTokenError` from `AuthToken::generate` (opaque, wraps `rand::rngs::SysError` privately) |
| proto | `HelloReply::Unauthorized {}` |
| worker | `WorkerError::Unauthorized` |
| broker | none (`BrokerError` unchanged) |

## Packages to install

| Crate | Version | Features | Status | Why |
|-------|---------|----------|--------|-----|
| `subtle` | `2.6` | default | **Approved** | Constant-time equality (`ConstantTimeEq::ct_eq`) of the token digests (D6). Already in `Cargo.lock` at 2.6.1. |
| `sha2` | `0.11` | default | **Approved** | Hash both tokens to 32 bytes before comparing so length does not leak (D6). Already in `Cargo.lock` at 0.11.3. |
| `rand` | `0.10` | `default-features = false`, `features = ["sys_rng"]` | **Approved** | OS CSPRNG bytes for `AuthToken::generate` via `rand::rngs::SysRng` + `TryRng::try_fill_bytes` (D15). `sys_rng` is the only feature `SysRng` needs; the defaults (`std`, `std_rng`, `thread_rng`) would pull in `chacha20` and the thread-local RNG, which are unused. Latest stable is 0.10.4, already in `Cargo.lock`. |

All three go into `[workspace.dependencies]` and are used only by `arquebus-proto`. Hex encoding is
hand-written (no `hex` crate).

## Open questions

None.

## Tasks

### Wave 1

- **T1 — Protocol: `AuthToken`, `generate`, `Hello.token`, `HelloReply::Unauthorized`**
  - Files: `Cargo.toml` (workspace root, `[workspace.dependencies]` only),
    `crates/arquebus-proto/Cargo.toml`, `crates/arquebus-proto/src/auth.rs` (new),
    `crates/arquebus-proto/src/message.rs`, `crates/arquebus-proto/src/lib.rs`.
  - Steps:
    1. Add `subtle = "2.6"`, `sha2 = "0.11"` and
       `rand = { version = "0.10", default-features = false, features = ["sys_rng"] }` to
       `[workspace.dependencies]`, and each as `{ workspace = true }` in `arquebus-proto`.
    2. Write `auth.rs` per Design: `AuthToken` (`Box<str>`), `MIN_LEN`/`MAX_LEN`, `new`, `generate`
       (`rand::rngs::SysRng` + `TryRng::try_fill_bytes`, private hex encoder), `expose_secret`, `verify`, hand-written redacted `Debug`,
       `PartialEq`/`Eq` via `verify`, `Serialize`/`Deserialize` as a plain string (deserialize without
       validation), `InvalidAuthToken`, `GenerateAuthTokenError`. Full doc comments (`missing_docs`).
    3. Add `token: Option<AuthToken>` to `Hello` with `#[serde(default, skip_serializing_if =
       "Option::is_none")]` and docs; add `HelloReply::Unauthorized {}` with docs.
    4. `lib.rs`: `mod auth;`, export the three types; rewrite the Security section.
  - Done when: `cargo check -p arquebus-proto` and `cargo clippy -p arquebus-proto --all-targets --
    -D warnings` pass. (Broker and worker will not compile until wave 2 because `Hello` gained a field;
    that is expected.)

### Wave 2 (after wave 1, parallel)

- **T2 — Broker enforcement** (depends on T1)
  - Files: `crates/arquebus-broker/src/config.rs`, `crates/arquebus-broker/src/conn.rs`,
    `crates/arquebus-broker/src/broker.rs`, `crates/arquebus-broker/src/lib.rs`.
  - Steps:
    1. `config.rs`: add `auth_token: Option<AuthToken>` (default `None`) with docs.
    2. `broker.rs`: start-up `warn!` when `auth_token` is `None`.
    3. `conn.rs`: after the protocol check, verify the token as in Design; add the `unauthorized`
       helper next to `reject`; reply `HelloReply::Unauthorized {}` and return. Never log `hello` or
       the token. Update the module doc if it describes `Hello` handling.
    4. `lib.rs`: re-export the three types; update handshake paragraph and Security section.
  - Done when: `cargo check -p arquebus-broker --all-targets` and clippy with `-D warnings` pass; a
    `Hello` without/with a wrong token is answered `Unauthorized {}` and closed before any session or
    client handling; with `auth_token: None` behaviour is unchanged apart from the start-up warning.

- **T3 — Worker sends the token** (depends on T1)
  - Files: `crates/arquebus-worker/src/config.rs`, `crates/arquebus-worker/src/worker.rs`,
    `crates/arquebus-worker/src/link.rs`, `crates/arquebus-worker/src/error.rs`,
    `crates/arquebus-worker/src/lib.rs`.
  - Steps:
    1. `config.rs`: add `auth_token: Option<AuthToken>` (default `None`) with docs.
    2. `link.rs`: add `auth_token` to `LinkParams` and `Link`; set `token` in `Hello` in `connect`;
       handle `HelloReply::Unauthorized {}` → `Stop::Unauthorized` → `WorkerError::Unauthorized`,
       logged once at `error` without the token.
    3. `worker.rs`: pass `config.auth_token` into `LinkParams`; update `run` docs (errors list).
    4. `error.rs`: add `WorkerError::Unauthorized`.
    5. `lib.rs`: re-export the three types; update Security section.
  - Done when: `cargo check -p arquebus-worker --all-targets` and clippy with `-D warnings` pass; every
    `Hello` the worker sends carries the configured token.

- **T4 — Facade docs**
  - Files: `crates/arquebus/src/lib.rs`.
  - Steps: replace "unencrypted and unauthenticated" with: optional shared-token auth
    (`BrokerConfig::auth_token` / `WorkerConfig::auth_token`, `AuthToken::generate()` to create one),
    token sent in clear, still use a trusted network; TLS not provided.
  - Done when: `cargo check -p arquebus --all-features` passes and the docs match the Decisions.

### Wave 3 (after wave 2)

- **T5 — Workspace gate**
  - Files: none owned (fixes go back to the owning task's files).
  - Steps: run `cargo fmt --all`, `cargo check --workspace --all-targets`,
    `cargo clippy --workspace --all-targets -- -D warnings`, `cargo doc --workspace --no-deps`.
  - Done when: all pass with no warnings.

## Acceptance criteria

1. `arquebus_proto::AuthToken` exists; `AuthToken::new` rejects tokens shorter than 16 or longer than
   1024 bytes with `InvalidAuthToken`, whose messages contain no token content.
2. `AuthToken::generate()` returns `Result<AuthToken, GenerateAuthTokenError>`, fills 32 bytes via
   `rand::rngs::SysRng` (`TryRng::try_fill_bytes`, no `ThreadRng`/`rand::rng()`), and yields 64
   lowercase hex characters encoded by hand (no `hex` crate); no `rand` or `getrandom` type appears in
   any public signature, `From` impl, or `#[source]`.
3. `format!("{:?}", token)` and `format!("{:?}", hello)` never contain the secret; `AuthToken` has no
   `Display` impl.
4. `AuthToken::verify` hashes both tokens with SHA-256 and compares digests with `subtle` `ct_eq`; no
   `==` on raw token strings or bytes anywhere in the workspace.
5. `Hello` has `token: Option<AuthToken>`, omitted from JSON when `None`, accepted when absent;
   `Hello::PROTOCOL_VERSION` is still 1.
6. `HelloReply::Unauthorized {}` exists with doc comments.
7. `BrokerConfig::auth_token` and `WorkerConfig::auth_token` exist, default `None`, documented. No env
   var, `.env` or CLI reading was added.
8. With `auth_token: Some(t)` on the broker: a `Hello` (either role) without a token or with a different
   token gets `Unauthorized {}` and the connection closes; no session is opened or resumed, no client
   request is served; a `warn` log with peer and role kind (and nothing else identifying) is emitted.
   With the correct token, behaviour is identical to today.
9. With `auth_token: None` on the broker: behaviour is identical to today, any presented token is
   ignored, and a start-up `warn` is logged once.
10. The worker includes its configured token in every `Hello` (first connect and reconnect/resume); on
    `Unauthorized` it stops with `WorkerError::Unauthorized` and does not reconnect.
11. No log statement, error message, or `Debug` output in broker or worker contains the token.
12. `AuthToken`, `InvalidAuthToken`, `GenerateAuthTokenError` are re-exported from `arquebus_broker` and
    `arquebus_worker`.
13. Security docs in `arquebus-proto`, `arquebus-broker`, `arquebus-worker`, `arquebus` describe the
    optional token auth and state that the token travels unencrypted and TLS is not provided.
14. Only `subtle 2.6`, `sha2 0.11` and `rand 0.10` (`default-features = false`,
    `features = ["sys_rng"]`) were added, in `[workspace.dependencies]`, used only by `arquebus-proto`;
    `getrandom` is not a direct dependency.
15. `cargo fmt --all --check`, `cargo check --workspace --all-targets`,
    `cargo clippy --workspace --all-targets -- -D warnings` pass.
16. No storage schema or migration changes.

## Out of scope

- TLS / encryption of the connection (D13).
- A client library crate (D14).
- Multiple tokens, rotation lists, per-token roles, token storage or management APIs (D2, D11).
- Rate limiting, delays or bans for failed attempts (D9).
- A broker CLI binary or env/`.env` loading inside the libraries (D1).
- Zeroizing token memory (D12).
- Making session ids unguessable (auth now gates resume, so only authenticated peers can try).
- Tests (QE phase).
