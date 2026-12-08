# 0002 — Shared-secret token authentication

- **Date:** 2026-12-08
- **Plan:** docs/plans/2026-12-08-auth-token.md (decisions D1–D16)
- **Crates:** arquebus-proto, arquebus-broker, arquebus-worker, arquebus (docs only)

## Purpose
Until now anyone who could reach the broker port could submit jobs, read results, act as a worker, or
resume another worker's session. The broker can now require one shared secret token in every
connection's first frame (client or worker). Auth is optional, off by default, and does not encrypt
anything.

## How it works
**`AuthToken`** (`crates/arquebus-proto/src/auth.rs`, new): a `Box<str>` newtype.
- `AuthToken::new(impl Into<String>) -> Result<_, InvalidAuthToken>` checks the length in bytes
  (`MIN_LEN = 16` to `MAX_LEN = 1024`, inclusive). Any characters are allowed.
- `AuthToken::generate() -> Result<_, GenerateAuthTokenError>` reads 32 bytes from
  `rand::rngs::SysRng` (OS CSPRNG, `TryRng::try_fill_bytes`) and hex-encodes them in lowercase with a
  private encoder, giving 64 chars.
- `expose_secret() -> &str` returns the raw string. `verify(&self, &AuthToken) -> bool` hashes both
  tokens with SHA-256 and compares the digests with `subtle::ConstantTimeEq`, so the length does not
  leak through timing.
- `Debug` is written by hand and prints `AuthToken(<redacted>)`. There is no `Display`. `PartialEq`/`Eq`
  call `verify`.
- Serde is `transparent` (a plain string), and `Deserialize` does **not** check the length.
- `InvalidAuthToken { TooShort { len, min }, TooLong { len, max } }` is `#[non_exhaustive]`.
  `GenerateAuthTokenError` is an opaque struct with a private `SysError` field, so no `rand` type
  appears in the public API. Neither error ever contains the token.
- All three types are exported from `arquebus_proto`, `arquebus_broker` and `arquebus_worker`.

**Protocol** (`message.rs`): `Hello` gains `token: Option<AuthToken>` at the top level, used by both
roles. It is left out of the JSON when `None` and accepted when absent. `HelloReply` gains
`Unauthorized {}`, which is the same reply for a missing or a wrong token. `PROTOCOL_VERSION` stays 1.

**Broker:**
- `BrokerConfig::auth_token: Option<AuthToken>` (`config.rs`), default `None`.
- `run` (`broker.rs`), after the `max_message_size` check: if the token is `Some` and its byte length
  is outside `MIN_LEN..=MAX_LEN`, it returns `BrokerError::Config` (the message gives lengths only).
  This covers tokens built through serde. If the token is `None`, `run` logs one `warn` that auth is
  disabled.
- `conn.rs::handle` checks the protocol version first, then the token. On failure the new
  `unauthorized()` helper logs `warn` with only the peer address and the role kind
  (`client`/`worker`/`unknown`), writes `Unauthorized {}` within `frame_read_timeout`, and returns.
  This runs before `run_client`/`run_worker`, so no session is opened or resumed. `Hello` is never
  logged.

**Worker:**
- `WorkerConfig::auth_token: Option<AuthToken>`, default `None`. It is passed through `LinkParams`
  into `Link` (`worker.rs`, `link.rs`).
- A private `Link::hello(resume)` helper builds every worker `Hello` with the token, so first connects
  and reconnects/resumes all carry it.
- `HelloReply::Unauthorized` maps to `Stop::Unauthorized` and then `WorkerError::Unauthorized`. The
  worker logs one `error` and does not reconnect.

**Facade** (`crates/arquebus/src/lib.rs`): only the Security docs changed. They use plain-text paths
(`broker::BrokerConfig::auth_token`, etc.) because the `broker`/`worker` modules are behind features.
The Security docs in proto, broker and worker were also rewritten.

**Dependencies** (proto only, through `[workspace.dependencies]`): `subtle 2.6`, `sha2 0.11`, and
`rand 0.10` with `default-features = false` and `features = ["sys_rng"]`. No storage or migration
changes.

## Key decisions
- One shared token for clients and workers (D2). It is set in library config only, with no env, `.env`
  or CLI reading (D1).
- `None` disables auth and logs a warning (D3). With auth disabled, any token a peer sends is ignored.
- Comparison always hashes first and then compares in constant time (D6). Never use `==` on raw token
  strings.
- Missing and wrong tokens get the same reply (D7). Logs carry the peer and role kind only: no token
  and no worker name (D12).
- The worker treats `Unauthorized` as fatal and does not reconnect (D8).
- Tokens arriving on the wire are not length-checked (the frame size limit bounds them). Only
  `AuthToken::new` and broker start-up (D16) validate length.
- `generate` returns a `Result` rather than panicking (workspace lints), and does not use
  `rand::rng()`/`ThreadRng`.

## Limits and follow-ups
- No TLS: the token travels in clear text over TCP (D13). The docs recommend a trusted network or a
  tunnel.
- No rate limiting or delays on failed attempts beyond `hello_timeout`/`max_connections` (D9).
- No multiple tokens, rotation, per-role tokens or token storage (D2, D11). Token memory is not
  zeroized (D12).
- There is still no client crate. Clients authenticate only by setting `Hello.token` themselves (D14).
- Session ids are still guessable. Auth now gates resume, so only peers holding the token can try one.
