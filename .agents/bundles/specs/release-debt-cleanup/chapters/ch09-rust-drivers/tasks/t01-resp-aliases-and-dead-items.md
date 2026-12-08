---
type: Task
id: "ch09-rust-drivers:t01"
chapter_id: ch09-rust-drivers
title: "Delete Valkey aliases and dead vertebra-resp items"
description: "Remove the eight Valkey* type aliases in vertebra-resp, rename their users to the Resp* names, and delete dead pub items in the crate."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on: []
read_set:
  - "src/rs/vertebra-resp/src/error.rs"
  - "src/rs/vertebra-resp/src/client.rs::ValkeyEngine"
  - "src/rs/vertebra-resp/src/config.rs"
  - "src/rs/vertebra-resp/src/transport.rs::RespStream"
  - "src/rs/vertebra-resp/src/pubsub.rs"
  - "src/rs/vertebra-resp/src/cluster.rs::ClusterTopology::from_cluster_slots"
  - "src/rs/vertebra-resp/src/codec.rs::encode_command"
  - "src/rs/vertebra-resp/src/sentinel.rs::parse_switch_master_payload"
  - "src/rs/vertebra-valkey/src/client.rs"
  - "src/rs/vertebra-valkey/src/config.rs"
  - "src/rs/vertebra-valkey/src/pubsub.rs"
files:
  - "src/rs/vertebra-resp/src/error.rs"
  - "src/rs/vertebra-resp/src/client.rs"
  - "src/rs/vertebra-resp/src/config.rs"
  - "src/rs/vertebra-resp/src/transport.rs"
  - "src/rs/vertebra-resp/src/pubsub.rs"
  - "src/rs/vertebra-resp/src/cluster.rs"
  - "src/rs/vertebra-resp/src/codec.rs"
  - "src/rs/vertebra-resp/src/sentinel.rs"
  - "src/rs/vertebra-valkey/src/client.rs"
  - "src/rs/vertebra-valkey/src/config.rs"
  - "src/rs/vertebra-valkey/src/pubsub.rs"
  - "src/rs/vertebra-valkey/tests/valkey_client.rs"
  - "src/rs/vertebra-valkey/tests/valkey_cluster_sentinel.rs"
tests:
  - "src/rs/vertebra-valkey/tests/valkey_client.rs"
  - "src/py/tests/unit/db/test_redis_valkey_resp3.py"
estimated_loc: 180
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: 8a5b88ba
last_verified_commit: 19dc7258
verification_evidence: "cargo fmt/check/clippy/test on resp/redis/valkey"
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Parent cleanup specification and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md
    title: "Scout audit: Rust Driver Crates"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md
    title: "Chapter contracts, keep list, and invariants"
tags:
  - resp
  - valkey
  - dead-code
---

# Delete Valkey aliases and dead vertebra-resp items

## Objective & Scope Boundary

Delete the `Valkey* = Resp*` aliases (scout finding 5) and the eight dead `pub` items in `vertebra-resp` (finding 7) [^scout]. Class `equivalent`: every alias is Rust-internal. Python names are untouched.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-resp/src/error.rs`
- `src/rs/vertebra-resp/src/client.rs::ValkeyEngine`
- `src/rs/vertebra-resp/src/config.rs`
- `src/rs/vertebra-resp/src/transport.rs::RespStream`
- `src/rs/vertebra-resp/src/pubsub.rs`
- `src/rs/vertebra-valkey/src/client.rs`
- `src/rs/vertebra-valkey/src/config.rs`
- `src/rs/vertebra-valkey/src/pubsub.rs`

## Contracts & Edge Cases

- Delete `ValkeyErrorKind`, `ValkeyError` (`error.rs`), `ValkeyEngine` (`client.rs`), `ValkeyTarget`, `ValkeyConfigInner` (`config.rs`), `ValkeyStream` (`transport.rs`), `ValkeyPubSubMessage`, and `ValkeyListenerCore` (`pubsub.rs`).
- Rename every use in `vertebra-valkey/src/**` and `vertebra-valkey/tests/**` to the `Resp*` name.
- Delete these dead items. Each had only its definition as a hit for `git grep -n -w -F <name> -- src tools docs .agents` at plan time, across every `pub` item in `vertebra-resp`, `vertebra-redis`, and `vertebra-valkey`: `RespConnection::read_reply` (`transport.rs`; `read_reply_with_timeout` stays), `ClusterTopology::from_cluster_slots` (`cluster.rs`), `encode_command` (`codec.rs`), `RespConfig::has_unprimed_python_token` (`config.rs`), `RespError::is_cluster_redirect` (`error.rs`), `PendingDeliveryGuard::into_message` (`pubsub.rs`), and `parse_switch_master_payload` (`sentinel.rs`). No dead item in these crates is named in `.agents/bundles/knowledge/**` or `docs/**`.
- Re-run the grep for each item at start; keep any item that gained a caller. Delete nothing beyond this list; a further dead item found during execution goes to `/flow:revise`.
- The Python import alias `PubSubMessage as ValkeyPubSubMessage` in `test_redis_valkey_resp3.py` is a Python name; leave it.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Aliases gone | `git grep -n -w -E 'Valkey(Engine|Error|ErrorKind|Target|ConfigInner|Stream|PubSubMessage|ListenerCore)' -- src/rs` | No hits. |
| Crates compile | `cargo check` on resp, redis, valkey | Exit `0`. |
| Valkey unit tests | `--lib` run | Pass unchanged. |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-resp -p vertebra-redis -p vertebra-valkey --all-targets --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-resp -p vertebra-valkey --lib --quiet
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- No `Valkey*` type alias remains in `vertebra-resp`.
- Each deleted item had one repo-wide hit before deletion.
- No Python-visible name changes.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
