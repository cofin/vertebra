---
type: Task
id: "native-event-loop:ch01:t04"
chapter_id: ch01-prototype-and-decision
title: "Add thin Python proto_loop.py cold-path wrapper and unit tests"
description: "Create tools/benchmarks/proto_loop.py subclassing the compiled Rust ProtoEventLoop base class for cold-path protocols and test full selector, EPOLLOUT, ContextVar, and close behavior in test_proto_loop.py."
status: stable
worksheet_format: compact
state: planned
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "native-event-loop:ch01:t02"
read_set:
  - "src/py/vertebra/utils/concurrency/_loops.py:1-180"
  - "src/rs/vertebra-py/src/proto_loop.rs"
files:
  - tools/benchmarks/proto_loop.py
tests:
  - src/py/tests/unit/server/test_proto_loop.py
estimated_loc: 210
plan_revision: 2
plan_commit: dd06fe1
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: concurrency-loops
    resource: repo:src/py/vertebra/utils/concurrency/_loops.py::register_loop_backend
    title: "Pluggable event loop backend registration"
tags:
  - runtime
  - event-loop
  - prototype
---

# Add thin Python proto_loop.py cold-path wrapper and unit tests

## Objective & Scope Boundary
Skip if `ch01:t01` triggers the `< 15%` early exit.
Create thin `tools/benchmarks/proto_loop.py` defining `class ProtoLoop(_proto_loop.ProtoEventLoop, asyncio.AbstractEventLoop)` loaded ONLY via `register_loop_backend` or `VERTEBRA_LOOP=tools.benchmarks.proto_loop:new_event_loop`.[^concurrency-loops]
Keep hot scheduling (`call_soon`, `call_soon_threadsafe`, `call_later`, `call_at`, `run_forever`, `add_reader`/`add_writer`) on the compiled Rust base class; delegate cold-path socket/TLS (`ssl.SSLContext` MemoryBIO), UDS, datagrams, and subprocesses through thin wrappers wired into the single Rust `epoll` selector.
Put tests in `src/py/tests/unit/server/test_proto_loop.py` (skipped cleanly when `proto-loop` is absent).

## Bounded Read Manifest
- `src/py/vertebra/utils/concurrency/_loops.py:1-180`
- `src/rs/vertebra-py/src/proto_loop.rs`

## Contracts & Edge Cases
- Zero Python overrides on `call_soon`, `call_soon_threadsafe`, `call_at`, or `_run_once`: all execute directly in Rust.
- CPython's `_SelectorSocketTransport` calls private `_add_reader`, `_remove_reader`, `_add_writer`, `_remove_writer`, `_check_closed`, and `_sock_*` hooks rather than only public `add_reader` and `add_writer`. Wire all of those hooks on the Rust base class or thin wrapper directly into the single Rust `epoll` selector so there is only ONE `epoll` selector (no split FD ownership).
- Do not modify `LoopBackend.AUTO` discovery order.
- Build both `_vertebra` (`uv run --no-sync maturin develop --uv --features proto-loop`, no `-m`) and `vertebra-server` (`--features proto-loop`, plus `target-ft/release/vertebra-server` for 3.14t/3.15t) before running server benchmarks; rebuild default without `--features proto-loop` before `make stubtest` / `make core-wheel-check`.

## Test Matrix
| Case | Input | Expected |
| --- | --- | --- |
| Callback order & `ContextVar` | `call_soon` chain mutating `ContextVar` | FIFO order and context isolation preserved |
| Timers & cancel | `call_at` + `cancel()` | Cancelled timer does not fire |
| Threadsafe wake & exceptions | `call_soon_threadsafe` + raising callback | Runs promptly; routed to exception handler |
| `EPOLLOUT` & FD reuse | TCP connect + write + close + reopen FD | Write readiness fires; removed FD leaves no stale `epoll` entry |
| `close()` cleanup | Close loop with pending callbacks/FDs | Releases FDs and queued Python refs cleanly |
| Cold path | `run_in_executor`, TLS loopback, subprocess | Completes without deadlocks or errors |

## Verification
- `uv run --no-sync maturin develop --uv --features proto-loop`
- `uv run --no-sync pytest src/py/tests/unit/server/test_proto_loop.py -q --tb=short`
- `(cd src/rs && cargo build --release -p vertebra-http --bin vertebra-server --features proto-loop)`

## Acceptance Criteria
- [ ] All 6 test categories pass under `--features proto-loop` and skip cleanly on default builds.
- [ ] Both `vertebra._vertebra` and `vertebra-server` run the compiled `ProtoEventLoop` when requested via `VERTEBRA_LOOP=tools.benchmarks.proto_loop:new_event_loop`.
