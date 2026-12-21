# Memory Ordering and Concurrency Analysis

This guide provides deep technical rules for reviewing atomic orderings, futex synchronization, and memory barriers in `vertebra-core`.

---

## Store-Load Ordering on Futex Wait Words

When synchronizing cross-process rings via Linux `futex` or macOS `__ulock_wait`:

1. **Publish Cursor**:
   - The producer or consumer publishes the updated `SpscRing` cursor through `SpscRing::publish_cursor`: an `Ordering::Release` store followed by `std::sync::atomic::fence(Ordering::SeqCst)` on `x86_64` (avoiding `xchg` on the cursor during bursts), and an `Ordering::SeqCst` store on other architectures.
2. **SeqCst Waiter Load**:
   - The publisher performs a `SeqCst` load of the `send_waiters` or `recv_waiters` counter.
3. **Conditional SeqCst Wait Word Update and Wake**:
   - Only when the waiter count is greater than 0 does the publisher perform a `SeqCst` `fetch_add` on the matching wait word and call `wake_senders` or `wake_receivers` (`sync::wake_one`/`sync::wake_all`, plus `WinNamedEvent::signal` on Windows).
   - Waiters in `park_send` and `park_recv` load the wait word (`SeqCst`), increment the waiter counter (`SeqCst`), and re-check both cursors (`SeqCst`) before parking.

Dropping the `SeqCst` store or fence in favor of bare `Acquire`/`Release` allows store-load reordering where the waiter checks the cursor before entering the futex, while the publisher checks the waiter count before the waiter records its flag, causing missed wakeups and deadlocks.
