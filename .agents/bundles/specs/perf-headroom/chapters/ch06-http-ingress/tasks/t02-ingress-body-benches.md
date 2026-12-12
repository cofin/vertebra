---
type: Task
id: "perf-headroom:ch06:t02"
chapter_id: ch06-http-ingress
title: Criterion socket cases for HTTP/2, TLS HTTP/2, and large bodies
description: Add an ingress_bodies group to server_throughput that serves 100 KiB HTTP/1.1 bodies, h2c prior-knowledge bodies of 2 bytes, 512 bytes, 1 KiB, and 10 KiB, and, with the tls feature, HTTP/2 over TLS bodies of 512 bytes and 10 KiB over real sockets, and record before numbers.
status: stable
state: pending
priority: P1
verification_strategy: characterization
worksheet_format: compact
depends_on: ["perf-headroom:ch06:t01"]
read_set:
  - src/rs/vertebra-http/benches/server_throughput.rs
  - src/rs/vertebra-http/src/server.rs
  - src/rs/vertebra-http/src/config.rs
  - src/rs/vertebra-http/tests/it/tls.rs
  - src/rs/vertebra-http/Cargo.toml
  - tools/benchmarks/targets.py
files:
  - src/rs/vertebra-http/benches/server_throughput.rs
tests:
  - src/rs/vertebra-http/benches/server_throughput.rs
estimated_loc: 240
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: benches
    resource: repo:src/rs/vertebra-http/benches/server_throughput.rs
    title: "direct_dispatch harness to copy"
  - id: serve-plain
    resource: repo:src/rs/vertebra-http/src/server.rs::serve_plain
    title: "Cleartext HTTP/1.1 and h2c connection paths"
  - id: serve-tls
    resource: repo:src/rs/vertebra-http/src/server.rs::serve_tls
    title: "TLS connection path through configure_auto_builder"
  - id: tls-it
    resource: repo:src/rs/vertebra-http/tests/it/tls.rs::generate_self_signed
    title: "Self-signed certificate and trusting reqwest client pattern"
  - id: manifest
    resource: repo:src/rs/vertebra-http/Cargo.toml
    title: "tls feature; rcgen, tempfile, and reqwest dev-dependencies"
  - id: targets
    resource: repo:tools/benchmarks/targets.py
    title: "End-to-end targets; none serves HTTP scenarios over HTTP/2"
tags: [benchmarks, criterion, http2, tls]
---

# ch06:t02 — Criterion Socket Cases for HTTP/2, TLS HTTP/2, and Large Bodies

## Objective & Scope Boundary

Measure the paths R6.1 changes over real sockets (R6.2, R6.9).[^benches]
`make bench-run` cannot measure HTTP/2 bodies: `targets.py` defines no HTTP/2 `vtb` target for HTTP scenarios, so `--protocol http2` selects only gRPC targets.[^targets]
This task changes no production code.

## Bounded Read Manifest

- `benches/server_throughput.rs::bench_direct_dispatch` — runtime, direct dispatcher, warm-up, 32 concurrent workers.
- `server.rs::serve_plain` — `enable_h2c_prior_knowledge` selects the h2c branch; the default config takes the `http1::Builder` branch.[^serve-plain]
- `server.rs::serve_tls` — a `ServerConfig` with `tls: Some(..)` serves TLS through `configure_auto_builder(.., true)`; `TlsAcceptor::from_config` offers ALPN `h2` and `http/1.1`.[^serve-tls]
- `tests/it/tls.rs::generate_self_signed` — `rcgen::generate_simple_self_signed`, PEM written to `tempfile::NamedTempFile`, and a `reqwest` client built with `add_root_certificate`.[^tls-it]
- `Cargo.toml` — `tls` is a crate feature; `rcgen`, `tempfile`, and `reqwest` (with `http2`) are already dev-dependencies, so no manifest change is needed.[^manifest]

## Contracts & Edge Cases

Add `bench_ingress_bodies` and append it to `criterion_group!`. Add one module doc line for `ingress_bodies`.

- Start every server in one runtime with `Dispatcher::new_direct`, as `bench_direct_dispatch` does. One direct worker task serves all of them.
- Routes on every server: `GET /hello`, `/b512`, `/b1k`, `/b10k`, `/b100k`. The worker picks the body by `PendingRequest::path_and_query` and replies with `PendingResponse::unary(200, Bytes::new(), body.clone())`, where `body` is a prebuilt `Bytes` of 2, 512, 1,024, 10,240, or 102,400 bytes.
- Server A: `ServerConfig::default()` with `bind` set (HTTP/1.1 through `http1::Builder`). Client A: `reqwest` with `.http1_only()`.
- Server B: `enable_h2c_prior_knowledge: true`. Client B: `reqwest` with `.http2_prior_knowledge()`.
- Server C, compiled only under `#[cfg(feature = "tls")]`:
  - Call `rustls::crypto::aws_lc_rs::default_provider().install_default()` and ignore the result, as `tests/it/tls.rs` does.
  - `rcgen::generate_simple_self_signed(vec!["localhost".to_string()])`; write `cert.pem()` and `signing_key.serialize_pem()` to two `NamedTempFile`s that stay alive until the group finishes.
  - `ServerConfig { bind, tls: Some(TlsConfig { cert_path, key_path, ..Default::default() }), ..ServerConfig::default() }`.
  - Client C: `reqwest` with `.add_root_certificate(reqwest::Certificate::from_pem(..))`, `.http2_prior_knowledge()`, `.resolve("localhost", addr)`, `.no_proxy()`, `.tcp_nodelay(true)`; URLs use `https://localhost:<port>`.
  - The warm-up asserts `response.version() == reqwest::Version::HTTP_2` once, so the case cannot silently measure HTTP/1.1.
- Each request reads the whole body, so body bytes cross the socket.

| Id | Server | Path | Requests per iteration | Built |
| --- | --- | --- | --- | --- |
| `h1_body_100k` | A | `/b100k` | 200 | always |
| `h2c_hello` | B | `/hello` | 1,000 | always |
| `h2c_body_512` | B | `/b512` | 1,000 | always |
| `h2c_body_1k` | B | `/b1k` | 1,000 | always |
| `h2c_body_10k` | B | `/b10k` | 1,000 | always |
| `h2_tls_body_512` | C | `/b512` | 1,000 | `tls` feature |
| `h2_tls_body_10k` | C | `/b10k` | 1,000 | `tls` feature |

- Set `Throughput::Elements` to the request count, `measurement_time(10s)`, `sample_size(20)`. Use 32 concurrent client tasks per iteration, as `direct_dispatch` does.
- Why these sizes: with vectored IO, `h2` chains DATA payloads of 256 bytes or more as a second buffer instead of 1,024 or more, so 512-byte bodies change from one copied write to a two-buffer `writev`. Over TLS, `tokio-rustls` reports vectored support and `rustls` builds a `Vec<&[u8]>` per multi-buffer write, so the TLS ids show whether that costs more than the copy it removes.
- `direct_dispatch/http11_concurrent_1000` stays the small HTTP/1.1 guard for t03; do not change it.
- `make rs-bench` builds without the `tls` feature, so it runs the five plaintext ids only. The chapter's measurement protocol builds with `--features tls`, so t03 sees all seven.

## Test Matrix

| Check | Expectation |
| --- | --- |
| `cargo test --bench server_throughput` with `tls,http3,compression` | All seven ids run once in Criterion test mode and exit 0 |
| Before numbers | Five runs per id, plus `direct_dispatch/http11_concurrent_1000`, recorded in the commit body |

## Verification

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
(cd src/rs && cargo fmt --all -- --check)
(cd src/rs && cargo clippy -q -p vertebra-http --benches --features tls,http3,compression -- -D warnings)
(cd src/rs && cargo clippy -q -p vertebra-http --benches -- -D warnings)
(cd src/rs && cargo test -q -p vertebra-http --features tls,http3,compression --bench server_throughput)
```

The second Clippy line proves the bench still compiles without `tls`. Then, on a quiet host (ch01 Quiet-Host Rule), inside the same environment:

```bash
(cd src/rs && for r in 1 2 3 4 5; do cargo bench -p vertebra-http --features tls --bench server_throughput -- 'ingress_bodies|direct_dispatch' --noplot; done)
```

## Acceptance Criteria

- `ingress_bodies` has the seven ids above; the two TLS ids exist only with the `tls` feature.
- Before numbers (median and spread of five runs) for all eight ids are in the commit body under `Before:`.

[^benches]: repo:src/rs/vertebra-http/benches/server_throughput.rs
[^serve-plain]: repo:src/rs/vertebra-http/src/server.rs::serve_plain
[^serve-tls]: repo:src/rs/vertebra-http/src/server.rs::serve_tls
[^tls-it]: repo:src/rs/vertebra-http/tests/it/tls.rs::generate_self_signed
[^manifest]: repo:src/rs/vertebra-http/Cargo.toml
[^targets]: repo:tools/benchmarks/targets.py
