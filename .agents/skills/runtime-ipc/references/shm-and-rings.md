# Shared-Memory Rings, Waiters, and Tiered Allocation

## Producer / Consumer Ordering Protocol (`buffer.rs`, `channel/`)

```rust
// Producer publish sequence:
// 1. Write payload bytes into slot data region.
// 2. Write 8-byte SlotHeader { len, flags }.
// 3. Publish SpscRing write_head via SpscRing::publish_cursor (Release + fence(SeqCst) on x86_64, SeqCst store elsewhere; MPMC sequence uses Ordering::Release), then call mark_tier_active (SeqCst) for non-small tiers (including on Err(ChannelError::Sync(_))).
// 4. Check should_notify_and_clear() / waiter counters with Ordering::SeqCst; when positive, increment wait_write (SeqCst) and wake.

// Consumer acquire sequence:
// 1. Load write_head or slot sequence with Ordering::Acquire.
// 2. Validate offset + len <= data_len and slot_len <= payload_capacity() (slot_size - 8).
// 3. Construct slice via unsafe { std::slice::from_raw_parts(...) } with // SAFETY: comment.
// 4. Release slot (SlotView::release) via SpscRing::publish_cursor; when send_waiters (SeqCst) > 0, increment wait_read (SeqCst) and wake.
```

## Cross-Platform Wait Primitives (`platform/{linux,macos,windows}.rs`, `notify.rs`)

- **Linux (`futex`)**:
  - `FUTEX_WAIT` / `FUTEX_WAKE` on `AtomicU32`.
  - Treat `EAGAIN` (value changed before sleep) and `EINTR` (signal interruption) as non-fatal wakeup conditions; re-evaluate the ring predicate in the caller loop.
- **macOS (`__ulock_wait` / `__ulock_wake`)**:
  - `UL_COMPARE_AND_WAIT_SHARED` (`3`) with `ULF_NO_ERRNO` (`0x0100_0000`) returns negative `-errno` directly on failure and `>= 0` (remaining waiters) on success.
  - POSIX shared-memory names passed to `shm_open` on macOS must not exceed `PSHMNAMLEN` (`31` bytes including leading `/`, formatted as `/vtb-{pid:x}-{seq:x}-{attempt:x}`).
- **Windows (`WaitOnAddress` / `WakeByAddressAll`)**:
  - `platform/windows.rs` backs `sync.rs` wait words with `WaitOnAddress`, `WakeByAddressSingle`, and `WakeByAddressAll`; `Notifier` in `notify.rs` uses an inheritable manual-reset Win32 Event (`CreateEventW`).

## Tiered Payload Allocation (`tiered_ring.rs`, `transport/ring_pair.rs`)

- **`TieredRingConfig::default()`**: `small` (`4 KiB x 512`), `medium` (`32 KiB x 128`), `large` (`256 KiB x 32`), `xlarge` (`2 MiB x 8`), plus `TieredRingConfig::compact()` (`8 MiB`) when cgroup memory or `/dev/shm` capacity is constrained.
- **Overflow Spillover**: Requests `> 64 KiB` and responses `> 2 MiB` (up to `MAX_OVERFLOW_RESPONSE_SIZE = 64 MiB`) spill into one-shot named `ShmRegion` overflow regions (`REQUEST_OVERFLOW_MAGIC = "VQOV"`, `RESPONSE_OVERFLOW_MAGIC = "VROV"`).
