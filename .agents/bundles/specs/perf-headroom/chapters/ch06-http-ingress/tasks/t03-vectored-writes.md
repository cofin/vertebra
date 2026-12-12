---
type: Task
id: "perf-headroom:ch06:t03"
chapter_id: ch06-http-ingress
title: Vectored writes through the idle-timeout wrapper
description: IdleTimeoutStream forwards poll_write_vectored and is_write_vectored and records activity on vectored writes; HTTP/1.1 is pinned to writev(false) if an HTTP/1.1 guard regresses, and the change stays only if a primary id improves and no guard regresses.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: ["perf-headroom:ch06:t02"]
read_set:
  - src/rs/vertebra-http/src/server.rs
  - src/rs/vertebra-http/benches/server_throughput.rs
files:
  - src/rs/vertebra-http/src/server.rs
tests:
  - src/rs/vertebra-http/src/server.rs
estimated_loc: 120
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: idle-stream
    resource: repo:src/rs/vertebra-http/src/server.rs::IdleTimeoutStream
    title: "Connection wrapper"
  - id: serve-plain
    resource: repo:src/rs/vertebra-http/src/server.rs::serve_plain
    title: "Default HTTP/1.1 builder"
  - id: auto-builder
    resource: repo:src/rs/vertebra-http/src/server.rs::configure_auto_builder
    title: "h2c and TLS auto builder"
  - id: benches
    resource: repo:src/rs/vertebra-http/benches/server_throughput.rs
    title: "ingress_bodies and direct_dispatch groups"
tags: [http, http2, io, performance]
---

# ch06:t03 — Vectored Writes Through the Idle-Timeout Wrapper

## Objective & Scope Boundary

Every accepted connection is wrapped in `IdleTimeoutStream`, which hides the socket's vectored write support (R6.1).[^idle-stream]
Forward it, prove small HTTP/1.1 responses do not regress, and pin HTTP/1.1 to one buffer if they do (R6.2).
Wire bytes are identical in every outcome.

## Bounded Read Manifest

- `server.rs` — `IdleTimeoutStream` and its `AsyncRead`/`AsyncWrite` impls; `serve_plain`; `configure_auto_builder`; `serve_tls`; the `tests` module.
- Dependency facts, already verified at the locked versions:
  - `hyper` 1.13.1 `proto/h1/io.rs` `Buffered::new` picks `WriteStrategy::Queue` when `is_write_vectored()` is true, else `Flatten`.
  - `hyper` `server/conn/http1.rs` `Builder::writev(false)` calls `set_write_strategy_flatten`; `pipeline_flush(true)` forces Flatten after it.
  - `hyper-util` 0.1.21 `Http1Builder::writev` forwards to that builder; `TokioIo` and `Rewind` forward both vectored methods.
  - `h2` 0.4.21 `FramedWrite::new` reads `is_write_vectored()` on the IO itself and sets the DATA chain threshold to 256 bytes with vectored IO, 1,024 without; the HTTP/1 `writev` setting never reaches it.
  - `tokio` 1.54.1 `TcpStream`, `DuplexStream`, and `tokio-rustls` 0.26.6 server streams all report `true`. A type that implements only `poll_write`, `poll_flush`, and `poll_shutdown` reports `false`, and its default `poll_write_vectored` writes only the first non-empty buffer.

## Symbol & Signature Contracts

- `impl<S: AsyncWrite + Unpin> AsyncWrite for IdleTimeoutStream<S>` gains:
  - `poll_write_vectored(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bufs: &[io::IoSlice<'_>]) -> Poll<io::Result<usize>>`: forward to `inner`; on `Ready(Ok(n))` with `n > 0` set `activity = true`.
  - `is_write_vectored(&self) -> bool`: return `self.inner.is_write_vectored()`.
- Fallback, applied only by the decision rule: `.writev(false)` on the `http1::Builder` chain in `serve_plain`, and `.writev(false)` on `builder.http1()` in `configure_auto_builder`.[^serve-plain][^auto-builder]

## Edge Cases & Error Semantics

| Case | Behaviour |
| --- | --- |
| Vectored write returns `Ok(0)` | No activity recorded, same as `poll_write` |
| Vectored write returns `Pending` or `Err` | Passed through unchanged |
| Inner stream without vectored support | `is_write_vectored` is `false`; hyper and h2 behave as today |
| TLS HTTP/1.1 | Stays Flatten through `pipeline_flush(true)` in either outcome |
| HTTP/2 over TLS or h2c | Uses vectored writes unless the change is reverted |

## Public-Seam Test Blueprint

Extend the `tests` module in `server.rs`; no new file.

| Test | Assertion |
| --- | --- |
| New `idle_timeout_stream_extends_on_vectored_write_activity` | Under `start_paused`, wrap one end of `tokio::io::duplex(64)` with a 5-second timeout. The only write is `wrapped.write_vectored(&[IoSlice::new(b"po"), IoSlice::new(b"ng")])`, called once through `AsyncWriteExt`; keep the returned `n` and assert `n > 0`. The client reads exactly `n` bytes with `read_exact(&mut buf[..n])` and they equal the first `n` bytes of `b"pong"`. After `advance(6s)`, a read does not time out within one more second, then times out with `ErrorKind::TimedOut`, as in `idle_timeout_stream_extends_on_write_activity`. |
| New `idle_timeout_stream_reports_inner_vectored_support` | A test-only `ScalarWriter` (a `Vec<u8>` sink implementing only `poll_write`, `poll_flush`, `poll_shutdown`) wrapped in `IdleTimeoutStream` reports `false`. A connected loopback `tokio::net::TcpStream` (bind `127.0.0.1:0`, connect, accept) wrapped in `IdleTimeoutStream` reports `true`. |
| `idle_timeout_stream_extends_on_write_activity`, `idle_timeout_stream_extends_on_activity_and_times_out_when_idle`, `idle_timeout_stream_zero_timeout_never_times_out` | Pass unchanged |

- Reading exactly `n` bytes matters: before the forwarding, the default `poll_write_vectored` writes only `b"po"` and returns 2, so a `read_exact` of 4 bytes under `start_paused` would wait forever.
- The vectored write is the test's only write, so the deadline extension can come only from activity recorded on that write; a forwarding `poll_write_vectored` that skips `activity = true` fails it.
- `ScalarWriter` is needed for the `false` case because `DuplexStream` reports `true`.
- The support test runs under `#[tokio::test]` without `start_paused`, because it uses a real socket.

Write both new tests first and run them before the forwarding change: the vectored-activity test passes today through the default `poll_write_vectored`, which calls `poll_write`, and the support test fails on the `TcpStream` assertion.

## Verification

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
(cd src/rs && cargo clippy -q -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings)
(cd src/rs && cargo test -q -p vertebra-http --features tls,http3,compression --lib -- server::tests)
(cd src/rs && cargo test -q -p vertebra-http --features tls,http3,compression --test it -- server tls h2c)
```

Measure inside the same environment with the chapter's interleaved Criterion protocol on `ingress_bodies/` and `direct_dispatch/`, built with `--features tls`.[^benches] Measure end to end with the chapter's bracketed protocol, rebuilding the server binary for each side:

```bash
VERTEBRA_SERVER_BINARY="$SIDE/vertebra-server" TARGETS=vtb-embedded-native \
  SCENARIOS=hello,plaintext,body_1k,body_10k,body_100k make bench-run
```

Ids in the decision rule:

| Role | Ids |
| --- | --- |
| HTTP/1.1 guards | `direct_dispatch/http11_concurrent_1000`; end-to-end `hello`, `plaintext`, and `body_1k` |
| Other guards | `ingress_bodies/h2c_hello`, `ingress_bodies/h2c_body_512`, `ingress_bodies/h2_tls_body_512`, `ingress_bodies/h2_tls_body_10k` |
| Primary | `ingress_bodies/h2c_body_1k`, `ingress_bodies/h2c_body_10k`; without the pin also `ingress_bodies/h1_body_100k` and end-to-end `body_10k` and `body_100k` |

A regression is a median that worsens by more than the spread; an improvement is a median that improves by more than the spread (root Keep rule). Decision rule, in order:

1. If any HTTP/1.1 guard regresses, add both `.writev(false)` calls and measure every id again.
2. Keep the change only if at least one primary id improves and no guard regresses.
3. Otherwise revert the forwarding and any pin, keep the tests, and record the numbers.

## Acceptance Criteria

- Both new tests pass; existing server, TLS, and h2c integration tests pass unchanged.
- The commit body lists before and after medians and spreads for every id in the table, and which outcome of the decision rule applied.

## Notes & Discoveries

- With the pin, `h1_body_100k` keeps today's flattened copy; only HTTP/2 gains.
- t13 describes the outcome in `ingress-and-routing.md`.

[^idle-stream]: repo:src/rs/vertebra-http/src/server.rs::IdleTimeoutStream
[^serve-plain]: repo:src/rs/vertebra-http/src/server.rs::serve_plain
[^auto-builder]: repo:src/rs/vertebra-http/src/server.rs::configure_auto_builder
[^benches]: repo:src/rs/vertebra-http/benches/server_throughput.rs
