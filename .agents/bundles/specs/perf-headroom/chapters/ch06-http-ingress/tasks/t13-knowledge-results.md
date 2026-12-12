---
type: Task
id: "perf-headroom:ch06:t13"
chapter_id: ch06-http-ingress
title: Knowledge chapters describe the ingress changes
description: The HTTP ingress and offload knowledge chapters describe the write strategy, compressor reuse, and every kept ch06 change as the code now is, naming the Criterion ids that measure each, and the benchmark chapter names the new server_throughput groups; no numbers are added.
status: stable
state: pending
priority: P2
verification_strategy: documentation_validation
worksheet_format: compact
depends_on: ["perf-headroom:ch06:t03", "perf-headroom:ch06:t04", "perf-headroom:ch06:t05", "perf-headroom:ch06:t09", "perf-headroom:ch06:t11", "perf-headroom:ch06:t12"]
read_set:
  - .agents/bundles/knowledge/architecture/http/ingress-and-routing.md
  - .agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md
  - .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
  - src/rs/vertebra-http/src/tls.rs
files:
  - .agents/bundles/knowledge/architecture/http/ingress-and-routing.md
  - .agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md
  - .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
tests: []
estimated_loc: 40
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: ingress
    resource: repo:.agents/bundles/knowledge/architecture/http/ingress-and-routing.md
    title: "Accept loop and per-request pipeline"
  - id: offload
    resource: repo:.agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md
    title: "Offload module inventory"
  - id: bench-chapter
    resource: repo:.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
    title: "Criterion benchmark list"
  - id: tls-src
    resource: repo:src/rs/vertebra-http/src/tls.rs::TlsAcceptor
    title: "TLS acceptor installs the aws-lc-rs provider"
tags: [knowledge, http, benchmarks]
---

# ch06:t13 — Knowledge Chapters Describe the Ingress Changes

## Objective & Scope Boundary

Describe the code as it is after t03–t12, in present tense, where readers look for it.
Read each kept or reverted outcome from the ch06 commit bodies (`git log` on the chapter branch). Describe only kept changes as behaviour; a reverted change leaves the existing text as it is.
Knowledge describes the mechanism and names the benchmark ids. It records no medians, spreads, before and after values, or throughput figures (root Measurement rule); those stay in the task commit bodies.

## Bounded Read Manifest

- `ingress-and-routing.md` — the `HTTP/1.1, h2c & TLS` bullet under "Accept Loop & Connection Lifecycle" and step 13 of "Per-Request Pipeline".[^ingress]
- `protocol-and-offload-modules.md` — the `compression.rs` row of the module table.[^offload]
- `benchmarks-and-free-threaded.md` — the `cargo bench` row that lists `vertebra-http` targets.[^bench-chapter] ch01 and ch02 edit this file earlier in the stack; rebase on their text and change only the `vertebra-http` part of that row.
- `tls.rs::TlsAcceptor::from_config` — installs `rustls::crypto::aws_lc_rs::default_provider()`.[^tls-src]

## Contracts & Edge Cases

- `ingress-and-routing.md`:
  - The connection bullet states whether `IdleTimeoutStream` forwards vectored writes and whether HTTP/1.1 runs with `writev(false)`, and what follows for plaintext HTTP/1.1, h2c, TLS HTTP/1.1 (Flatten through `pipeline_flush(true)`), and HTTP/2 over TLS. It names `server_throughput` groups `ingress_bodies` and `direct_dispatch` as the measurement.
  - The same bullet says `rustls` with the `aws-lc-rs` provider, which is what `TlsAcceptor::from_config` installs; the bullet's current "ring provider" wording is wrong.
  - For each kept change among t05–t12, one clause in the matching step or bullet states the mechanism (single-pass proxy header scan, exact-size compact encoding, shared header values, reference-counted log capture, one `Upgrade` lookup, reused reader vectors, one eventfd read on Linux, empty-shard sweep return) and its Criterion group or end-to-end scenario.
  - No new table and no new section.
- `protocol-and-offload-modules.md`: the `compression.rs` row states the per-thread zstd reuse below 128 KiB, gzip deflate reuse, brotli per response, byte-identical output, and the `compression_offload` group. Only the kept helpers are described as reused.
- `benchmarks-and-free-threaded.md`: the `cargo bench` row names the seven new `server_throughput` groups (`compression_offload`, `proxy_headers`, `header_encoding`, `response_build`, `access_log_capture`, `correlation_sweep`, `ingress_bodies`) and says the two TLS ids in `ingress_bodies` need `--features tls`. No other row changes, and the sentence that no throughput figures are recorded outside `tools/benchmarks/results/` stays as it is.
- Leave step 11 (`Router::lookup_method`) for ch09.
- Update each file's `verified` frontmatter with the commit this task edits from.
- No history wording: describe the current code only.

## Test Matrix

| Check | Expectation |
| --- | --- |
| `flow okf validate` | No error or warning names the three files |
| Link targets | Every relative link resolves |
| Numbers | `git diff` on the three files adds no medians, spreads, or requests-per-second values |

## Verification

```bash
flow okf validate
```

## Acceptance Criteria

- The three files describe the code as it is after t03–t12 and name the benchmark ids for each kept change.
- No results table, measurements section, or throughput figure is added.

[^ingress]: repo:.agents/bundles/knowledge/architecture/http/ingress-and-routing.md
[^offload]: repo:.agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md
[^bench-chapter]: repo:.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
[^tls-src]: repo:src/rs/vertebra-http/src/tls.rs::TlsAcceptor
