---
type: Task
id: native-hot-paths:ch08:t03
chapter_id: ch08-native-realtime-auth
title: Ingress grant store, handshake checks, private topics
description: Add the ingress GrantStore, the pure handshake checks for authorized upgrades, and the private pub/sub topic namespace to vertebra-http.
status: draft
state: pending
priority: high
verification_strategy: unit
worksheet_format: full
depends_on: ["native-hot-paths:ch08:t02"]
read_set:
  - src/rs/vertebra-core/src/realtime.rs
  - src/rs/vertebra-http/src/ws_mount.rs
  - src/rs/vertebra-http/src/pubsub.rs
  - src/rs/vertebra-http/src/lib.rs
  - src/rs/vertebra-http/Cargo.toml
  - src/rs/vertebra-http/tests/it/pubsub_broker.rs
files:
  - src/rs/vertebra-http/src/realtime.rs
  - src/rs/vertebra-http/src/pubsub.rs
  - src/rs/vertebra-http/src/lib.rs
  - src/rs/vertebra-http/Cargo.toml
tests:
  - src/rs/vertebra-http/src/realtime.rs
  - src/rs/vertebra-http/tests/it/pubsub_broker.rs
estimated_loc: 320
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch08-native-realtime-auth/spec.md
    title: Chapter spec, sections 2.3, 2.4, and 2.8
tags: [realtime, websocket, rust, authorization, pubsub]
---
# Ingress grant store, handshake checks, private topics

## Objective & Scope Boundary

`vertebra-http` gains the pure, synchronous parts of the authorized upgrade so t06 can compose them. [^chapter-spec] Room topics become unreachable from the public pub/sub endpoints at the broker level.

In scope: `realtime.rs` (new) with `GrantStore`, `LocalGrantTable`, `valid_topic`, `origin_allowed`, `parse_offer`, `ticket_digest`; `PRIVATE_TOPIC_PREFIX` and `is_private_topic` in `pubsub.rs`; `pub mod realtime;` in `lib.rs`; `sha2 = { workspace = true }` in `Cargo.toml`. Out of scope: configuration and state (t05), the upgrade handler and the endpoint 404s in `response.rs` (t06).

## Bounded Read Manifest

- `vertebra-core/src/realtime.rs` from t02: `GrantRecord`, `GrantPut`, `SharedGrantTable`.
- `ws_mount.rs`: `validate_origin` and `negotiate_subprotocol`, to see why neither is reused.
- `pubsub.rs`: `publish_internal`, `subscribe_raw`, `subscribe_pattern`, `topic_matches_pattern`.

## Symbol & Signature Contracts

Signatures are in chapter spec sections 2.3 and 2.4. Additional items:

```rust
pub struct LocalGrantTable { /* Mutex<Inner>; Inner { by_digest, by_expiry, max_pending } */ }
impl LocalGrantTable {
    pub fn new(max_pending: u32) -> Self;
    pub fn put(&self, record: GrantRecord, now_ms: u64) -> GrantPut;
    pub fn take(&self, digest: &[u8; 32], now_ms: u64) -> Option<GrantRecord>;
    pub fn len(&self) -> usize;
}
pub const TICKET_PREFIX: &str = "vertebra.ticket.";
pub const TICKET_CHARS: usize = 43;
```

- `LocalGrantTable::put` pops entries from the front of `by_expiry` while their expiry is at or before `now_ms`, then returns `Duplicate` for an existing digest and `Full` at `max_pending`.
- `GrantStore::consume` calls `take`, then compares `mount`, `audience`, `origin`, and `topic` with `==` on bytes. A mismatch returns `None`; the grant stays removed.
- `valid_topic` checks bytes directly: first byte alphanumeric or `_`; remaining bytes alphanumeric or one of `_ . : -`; length 1 to 128. No regex crate.
- `origin_allowed` is a byte-exact `==` scan. An empty list allows nothing.
- `parse_offer` follows section 2.4. Protocol comparison is exact and case-sensitive. A ticket item is never returned as the selected protocol.
- `ticket_digest` is `Sha256::digest(ticket.as_bytes())`.
- Mutex poisoning recovers with `PoisonError::into_inner`, as the rest of the crate does.

`pubsub.rs`:

- `publish_internal` evaluates `is_private_topic(topic)` once. For a private topic it skips the `pattern_channels` loop and the `sse_hub.publish` call. History, the raw channel, the envelope channel, and SHM forwarding are unchanged.
- `subscribe_pattern` is unchanged; private topics simply never reach pattern channels.

## Edge Cases & Error Semantics

| Input | Result |
| --- | --- |
| `Sec-WebSocket-Protocol: vertebra.livestate.v1, vertebra.ticket.<43 chars>` | `(One(ticket), Some("vertebra.livestate.v1"))` |
| Two ticket items | `(Invalid, _)` |
| Ticket of 42 chars, or with `=` | `(Invalid, _)` |
| Only application protocols | `(None, first server-order match)` |
| Header split across two header lines | Parsed as one list |
| Client offers `Vertebra.LiveState.v1` | No protocol selected |
| Origin `https://APP.test` against `https://app.test` | Not allowed |
| Topic `a/b`, empty, 129 bytes, or starting with `.` | Invalid |
| Grant consumed with a different topic | `None`; a second consume with the right topic is also `None` |

## Public-Seam Test Blueprint

In `#[cfg(test)] mod tests` of `realtime.rs`:

- `local_table_is_one_shot_and_expires`
- `local_table_refuses_at_capacity_and_reclaims_expired`
- `consume_spends_grant_on_binding_mismatch`
- `shared_store_consumes_grant_put_by_second_handle` (Unix only; region name with the `test-` prefix)
- `parse_offer_cases` — every row of the table above.
- `topic_and_origin_validation`
- `digest_matches_python` — the SHA-256 of a fixed 43-character ticket equals a hex literal computed with `hashlib.sha256`.

In `tests/it/pubsub_broker.rs`:

- `private_topics_skip_pattern_and_sse_fanout` — a `*` pattern subscriber and an SSE subscriber receive nothing for a private topic, and a `subscribe_raw` subscriber receives the payload.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --lib realtime
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --test it private_topics
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression,gcp --all-targets -- -D warnings
```

## Acceptance Criteria

- Every blueprint test passes and the existing `pubsub_broker` tests pass unchanged.
- `LocalGrantTable::put` at capacity with live entries is O(log n): a timing loop over a 4096-entry full table records under 2 µs per refused put in a release test run (`cargo test --release -p vertebra-http --lib local_table_put_cost -- --ignored --nocapture`), against the 178 µs Python rebuild in the research brief.
- A publish to a private topic performs no `String::from_utf8_lossy` conversion; the blueprint test asserts the SSE hub saw no event.

## Notes & Discoveries

`payload_to_ws_outgoing` and `validate_origin` stay as they are for the public mounts. The authorized mount does not call them.

- Done: `realtime.rs` (`LocalGrantTable`, `GrantStore`, `valid_topic`, `origin_allowed`, `TicketOffer`, `parse_offer`, `ticket_digest`, `TICKET_PREFIX`, `TICKET_CHARS`), `PRIVATE_TOPIC_PREFIX` and `is_private_topic` in `pubsub.rs` with the private-topic skip in `publish_internal`, `pub mod realtime;`, `sha2` in `Cargo.toml`, the seven blueprint unit tests, `local_table_put_cost`, and `private_topics_skip_pattern_and_sse_fanout`.
- Verified: `cargo test -p vertebra-http --lib realtime` passes (7 passed, 1 ignored). `cargo clippy -p vertebra-http --features tls,http3,compression --lib --bins -- -D warnings` is clean. `rustfmt --check` is clean on the three owned source files.
- Not verified: `cargo test -p vertebra-http --test it private_topics` and clippy with `--all-targets`. Both stop at `tests/it/server.rs:713`, where ch09 t02 changed `discovery` to `Vec<DiscoveryDocumentConfig>` and the test still builds a `HashMap`. The new integration test and the unchanged `pubsub_broker` tests have not been compiled or run. Next step: once `tests/it/server.rs` compiles, run the second and third Verification commands.
- The clippy command in Verification fails as written: `vertebra-http` has no `gcp` feature (only `vertebra-py` and `vertebra-db` do). Use `--features tls,http3,compression` with `-p vertebra-http`, or the workspace form from the `Makefile`.
- Measurement: `local_table_put_cost` reports 106 ns per refused put on a full 4096-entry table (release, 200,000 refusals, Apple Silicon under load). The bound is 2,000 ns.
- `LocalGrantTable::put` returns `Full` for a record that fails `validate` or is already expired, matching `SharedGrantTable::put`. `LocalGrantTable::is_empty` exists because clippy requires it next to `len`.
- `parse_offer` returns `Invalid` when any `Sec-WebSocket-Protocol` value is not visible ASCII. The selected protocol borrows from the request headers, and a `protocols` entry that starts with `TICKET_PREFIX` is never selected.

[^chapter-spec]: [Chapter spec](../spec.md), sections 2.3, 2.4, and 2.8.
