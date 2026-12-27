---
type: Task
id: "native-event-loop:ch01:t02"
chapter_id: ch01-prototype-and-decision
title: "Add compiled Rust #[pyclass] proto_loop.rs base class behind proto-loop"
description: "Implement a Linux-only compiled PyO3 #[pyclass] event loop base class in src/rs/vertebra-py/src/proto_loop.rs behind default-off Cargo feature proto-loop forwarded via vertebra-http."
status: stable
worksheet_format: compact
state: planned
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "native-event-loop:ch01:t01"
read_set:
  - "src/rs/vertebra-py/Cargo.toml:1-59"
  - "src/rs/vertebra-http/Cargo.toml:60-85"
  - "src/rs/vertebra-py/src/lib.rs:80-115"
  - "src/rs/vertebra-core/src/bridge/mod.rs::BatchBridge"
  - "src/py/vertebra/server/worker/runner.py:415-515"
files:
  - src/rs/vertebra-py/Cargo.toml
  - src/rs/vertebra-http/Cargo.toml
  - src/rs/vertebra-py/src/lib.rs
  - src/rs/vertebra-py/src/proto_loop.rs
tests:
  - src/rs/vertebra-py/src/proto_loop.rs
estimated_loc: 750
plan_revision: 2
plan_commit: dd06fe1
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: bridge-mod
    resource: repo:src/rs/vertebra-core/src/bridge/mod.rs::BatchBridge
    title: "In-process request bridge owned by core"
tags:
  - runtime
  - rust
  - event-loop
  - prototype
---

# Add compiled Rust #[pyclass] proto_loop.rs base class behind proto-loop

## Objective & Scope Boundary
Skip if `ch01:t01` triggers the `< 15%` early exit.
Implement a Linux-only compiled Rust `#[pyclass(subclass)]` event loop base class (`src/rs/vertebra-py/src/proto_loop.rs`) compiled ONLY when Cargo feature `proto-loop` is enabled (off by default in both `vertebra-py` and `vertebra-http` so release wheels and default `vertebra-server` exclude it).[^bridge-mod]

Why a compiled `#[pyclass]` base class (mirroring `rloop`'s `class RLoop(_rloop.EventLoop, asyncio.AbstractEventLoop)`) instead of Python `SelectorEventLoop` overrides: Python overrides on `call_soon` and `_run_once` add frame and FFI overhead on every callback, biasing against C/Zig `uvloop`/`zuvloop`.

Each wheel's completion queue is private. Establish single ownership of `BatchBridge` wakeups: dispatch the registered `notify_fd` reader callback directly without claiming a second `ConsumerSlotGuard` or mutating `sleeping`. Keep external storage and DB wheel eventfds in the `epoll` poll set and invoke their drainers directly without allocating a Python `Handle`.

**Architectural ceiling**: Keeping `BatchBridge` on `eventfd` without `CompletionRingCapsule` gives the prototype the same boundary as `rloop`. In the CPython 3.12 probe (`.agents/bundles/research/custom_event_loop_20261223.md`), `rloop` trailed `uvloop` by 20% on `storage_head_memory` burst64 (7,485 vs 6,217 ns wall; 7,219 vs 5,925 ns CPU) and gained only 5.4% on sequential wall time (23,349 vs 24,692 ns).

**Size estimate and split points (600 to 900 LOC)**: Before claiming `t02`, split the work into separate reviewable units (or refine into dedicated sub-tasks via `/flow revise` if executing across multiple workers):
1. Core `epoll` loop, wakeup `eventfd`, single-owner `BatchBridge` reader dispatch, and `close()` lifecycle (200 to 250 LOC).
2. `ProtoHandle`, `ProtoTimerHandle`, timer heap, and cancellation lifecycle (150 to 200 LOC).
3. `PyObject_Vectorcall` dispatch and `contextvars.Context` capture/enter/exit (150 to 220 LOC).
4. Rust scheduler unit tests covering ready queue, timer cancel, `EPOLLIN`/`EPOLLOUT`, FD reuse, and `close()` (100 to 230 LOC).

## Bounded Read Manifest
- `src/rs/vertebra-py/Cargo.toml:1-59`: existing features list.
- `src/rs/vertebra-http/Cargo.toml:60-85`: forward `proto-loop = ["_vertebra?/proto-loop"]` so embedded `vertebra-server` builds include it.
- `src/rs/vertebra-py/src/lib.rs:80-115`: conditional opt-in `_proto_loop` submodule registration (never altering default `_vertebra.pyi` surface).
- `src/rs/vertebra-core/src/bridge/mod.rs::BatchBridge` and `src/py/vertebra/server/worker/runner.py:415-515`.

## Contracts & Edge Cases
- Add `proto-loop = []` to `src/rs/vertebra-py/Cargo.toml` and `proto-loop = ["_vertebra?/proto-loop"]` to `src/rs/vertebra-http/Cargo.toml` (never in `default`).
- Implement directly in Rust (`#[pyclass(subclass)]` `ProtoEventLoop` + `ProtoHandle` / `ProtoTimerHandle`):
  - `run_forever`, `run_until_complete`, `stop`, `is_running`, `is_closed`, `close`.
  - `call_soon`, `call_soon_threadsafe`, `call_later`, `call_at`, `_add_callback`, `_add_callback_signalsafe` using `PyObject_Vectorcall` and capturing/entering `contextvars.Context` (`PyContext_CopyCurrent` / `PyContext_Enter` / `PyContext_Exit`).
  - Full `epoll` selector lifecycle: `add_reader`, `remove_reader`, `add_writer`, `remove_writer` (handling both `EPOLLIN` and `EPOLLOUT`, and deregistering cleanly on FD close/reuse).
  - `close()` releases the `epoll` fd, wakeup `eventfd`, and all queued `Py<PyAny>` callback references.
- Reject non-Linux hosts clearly if `proto-loop` is enabled.

## Test Matrix
| Case | Input | Expected |
| --- | --- | --- |
| Default build isolation | Build without `--features proto-loop` | `proto_loop` symbols absent; `make stubtest` passes |
| Rust scheduler tests | Ready queue, timer cancel, `EPOLLIN`/`EPOLLOUT`, FD reuse, `close()` | Passes under `--features proto-loop` |

## Verification
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py --features proto-loop proto_loop`
- `(cd src/rs && cargo check -p vertebra-py && cargo check -p vertebra-http --features proto-loop)`

## Acceptance Criteria
- [ ] Default builds exclude `proto_loop` completely; `vertebra-http` forwards `proto-loop` cleanly.
- [ ] Full selector (`EPOLLIN`/`EPOLLOUT`/remove), callback, timer, `ContextVar`, and `close()` lifecycle work in Rust with single-owner `BatchBridge` reader dispatch.
