---
type: Task
id: "perf-headroom:ch07:t04"
chapter_id: ch07-bridge-submit-path
title: The small response tier drops its activity bit
description: TieredRingSet stops setting and clearing TIER_BIT_SMALL; medium, large, and xlarge bits, ring layout, and delivery order stay as they are.
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch07:t01"]
read_set:
  - src/rs/vertebra-core/src/transport/ring_pair.rs
  - src/rs/vertebra-core/tests/it/shm.rs
  - src/rs/vertebra-core/benches/shm_transport.rs
  - src/rs/vertebra-http/src/dispatcher/shm_reader.rs
files:
  - src/rs/vertebra-core/src/transport/ring_pair.rs
  - src/rs/vertebra-core/tests/it/shm.rs
tests:
  - src/rs/vertebra-core/tests/it/shm.rs
estimated_loc: 60
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: tiered
    resource: repo:src/rs/vertebra-core/src/transport/ring_pair.rs::TieredRingSet
    title: "Tier marking, clearing, and readers"
  - id: shm-it
    resource: repo:src/rs/vertebra-core/tests/it/shm.rs::tiered_ring_set_default_absorbs_256_burst_active_mask_and_zero_copy_drain
    title: "Active mask integration test"
  - id: shm-reader
    resource: repo:src/rs/vertebra-http/src/dispatcher/shm_reader.rs
    title: "Supervisor response reader"
  - id: shm-bench
    resource: repo:src/rs/vertebra-core/benches/shm_transport.rs
    title: "response_ring Criterion group"
tags: [shared-memory, ring-buffer, worker-bridge]
---

# ch07:t04 — The Small Response Tier Drops Its Activity Bit

## Objective & Scope Boundary

The writer sets `TIER_BIT_SMALL` with a `SeqCst` `fetch_or` when it is clear, and the reader clears it with a `SeqCst` `fetch_and` whenever the small ring drains.[^tiered] Every reader skips the bit test for the small tier, so the bit decides nothing but its own clearing. After this task the small tier carries no bit. Requirement R7.3.

The chapter spec's R7.3 table lists every reader of the mask and the bit. The supervisor reads through `RingPair::drain_frames_with`, whose skip test excludes the small tier.[^shm-reader]

Out of scope: `ShmHeader`, `active_flags` storage, bits 1 to 3, `select_ring_with_bit`, and the `has_non_small_data` fast-path test.

## Bounded Read Manifest

- `ring_pair.rs`: `TIER_BIT_*`, `TieredRingSet::{send_response, send_response_blocking, send_response_bytes, write_stream_frame, send_overflow_response, mark_tier_active, clear_tier_if_empty, active_tier_mask, try_recv_view, drain_frames_with, try_recv_response}`.
- `tests/it/shm.rs`: `tiered_ring_set_default_absorbs_256_burst_active_mask_and_zero_copy_drain`, `tiered_ring_set_drains_non_small_tier_even_when_active_mask_is_cleared`.[^shm-it]

## Contracts & Edge Cases

- `mark_tier_active(bit)` and `clear_tier_if_empty(ring, bit)` return immediately when `bit == TIER_BIT_SMALL`. Both stay `#[inline]`, so constant call sites fold the test away.
- `send_overflow_response` drops its `mark_tier_active(TIER_BIT_SMALL)` and `clear_tier_if_empty(&self.small, TIER_BIT_SMALL)` calls.
- The fast paths of `try_recv_view` and `try_recv_response` drop their small-tier clear calls and the `(mask & TIER_BIT_SMALL) != 0` tests.
- `active_tier_mask` keeps its signature; its doc comment says it reports the medium, large, and xlarge tiers.
- The doc comment on the `TIER_BIT_*` constants says `TIER_BIT_SMALL` is reserved and never set.
- A worker built before this change may still set bit 0. No reader acts on it, and the fast-path test `mask & !TIER_BIT_SMALL` ignores it.

## Test Matrix

| Test | Change |
| --- | --- |
| `tiered_ring_set_default_absorbs_256_burst_active_mask_and_zero_copy_drain` | After 300 small sends, assert `active_tier_mask() == 0` and that `drain_with` still returns all 300 in order. Then send one 6,000-byte response, assert the mask equals `TIER_BIT_MEDIUM`, drain it, and assert `0`. |
| `tiered_ring_set_drains_non_small_tier_even_when_active_mask_is_cleared` | Passes unchanged |
| `stream_frames_preserve_cross_size_order_and_unary_flags` and the rest of `tests/it/shm.rs` and `shm_streaming.rs` | Pass unchanged |
| `vertebra-py` `submit_batch_raw_shm_recovers_from_mid_batch_ring_full` | Passes unchanged |

## Verification

```bash
source .tmp/bench-env.sh
rm -rf /dev/shm/test-* 2>/dev/null || true
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-core --all-targets -- -D warnings)
(cd src/rs && cargo test -p vertebra-core --test it shm -q)
(cd src/rs && cargo test -p vertebra-core --lib -q transport::ring_pair)
```

Benchmark with the chapter's Measurement Procedure (Criterion variant, `S=.tmp/bench/ch07-t04`), five interleaved rounds per side:

```bash
"$S/$side/shm_transport" --bench response_ring --noplot
```

Record the Criterion median point estimate for `send_recv_response/{64,1024,4096}` and `send_drain_frames/{64,1024}`.[^shm-bench] Keep rule: the change stays only if the `send_drain_frames/64` median improves by more than the spread, where spread is the larger of the two sides' maximum minus minimum across the five rounds. Otherwise restore `ring_pair.rs` and `shm.rs` from the parent commit (the new mask assertions hold only for the change), and put the numbers in the body of an empty commit (`git commit --allow-empty`).

Then run the group once against the Criterion baseline ch01 saved as `perf-headroom`, and record the change Criterion reports for each `send_recv_response` case. `send_drain_frames` is newer than that baseline; `--baseline-lenient` skips the comparison for it instead of failing.

```bash
(cd src/rs && cargo bench -p vertebra-core --bench shm_transport -- response_ring --baseline-lenient perf-headroom --noplot)
```

## Acceptance Criteria

- `grep -n "TIER_BIT_SMALL" src/rs/vertebra-core/src/transport/ring_pair.rs` shows only the constant, the early returns, `select_ring_with_bit`, the reader skip tests, the tier arrays, and the fast-path mask test.
- All listed tests pass.
- The commit body holds the interleaved Criterion table, the comparison against `perf-headroom`, and whether the change was kept.

[^tiered]: repo:src/rs/vertebra-core/src/transport/ring_pair.rs::TieredRingSet
[^shm-it]: repo:src/rs/vertebra-core/tests/it/shm.rs::tiered_ring_set_default_absorbs_256_burst_active_mask_and_zero_copy_drain
[^shm-reader]: repo:src/rs/vertebra-http/src/dispatcher/shm_reader.rs — calls `drain_frames_with`
[^shm-bench]: repo:src/rs/vertebra-core/benches/shm_transport.rs — `bench_response_ring`
