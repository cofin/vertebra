---
type: Task
id: "ch07:t07"
chapter_id: ch07-redis-valkey-cloud-tls-driver-api
title: "Wire tls_profile into OutboundClient and Python HttpClient (#486)"
description: "Accept tls_profile (compatible or strict) on OutboundClientConfig, PyO3 SyncHttpClient/AsyncHttpClient, and _vertebra.pyi, building rustls ClientConfig via TlsProfile."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch07:t04"
read_set:
  - "src/rs/vertebra-core/Cargo.toml:35-60"
  - "src/rs/vertebra-core/src/outbound/client.rs:96-150"
  - "src/rs/vertebra-core/src/outbound/client.rs:325-380"
  - "src/rs/vertebra-py/src/http_client.rs:113-165"
  - "src/rs/vertebra-py/src/http_client.rs:580-660"
  - "src/py/vertebra/_vertebra.pyi:2625-2750"
files:
  - src/rs/vertebra-core/Cargo.toml
  - src/rs/vertebra-core/src/outbound/client.rs
  - src/rs/vertebra-py/src/http_client.rs
  - src/py/vertebra/_vertebra.pyi
tests:
  - src/rs/vertebra-core/tests/outbound_policy.rs
  - src/py/tests/unit/utils/test_http_client.py
estimated_loc: 160
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 376eb7ec5
sources:
  - id: core-outbound-rs
    resource: repo:src/rs/vertebra-core/src/outbound/client.rs::OutboundClientConfig
    title: "OutboundClientConfig and reqwest client builder"
  - id: core-tls-rs
    resource: repo:src/rs/vertebra-core/src/tls.rs::TlsProfile
    title: "Shared TlsProfile rustls builder"
tags:
  - http-client
  - tls
  - pyo3
completed_at: 2026-12-16T20:11:33Z
blocked_reason: null
---

# Task ch07:t07 — Wire tls_profile into OutboundClient and Python HttpClient (#486)

## Objective & Scope Boundary

Add `tls_profile` (`"compatible"` | `"strict"`) to `OutboundClientConfig`, `SyncHttpClient`, `AsyncHttpClient`, and `src/py/vertebra/_vertebra.pyi`[^core-outbound-rs][^core-tls-rs]. Covers the outbound HTTPS client portion of GitHub issue `#486`.

## Bounded Read Manifest

- `src/rs/vertebra-core/Cargo.toml:35-60` (`[dependencies]` and `outbound-http` / `rustls-provider` features)
- `src/rs/vertebra-core/src/outbound/client.rs:96-150` and `325-380` (`OutboundClientConfig`, `OutboundClient::new`)
- `src/rs/vertebra-py/src/http_client.rs:113-165` and `580-660` (`build_config`, `AsyncHttpClient::new`, `SyncHttpClient::new`)
- `src/py/vertebra/_vertebra.pyi:2625-2750` (`AsyncHttpClient`, `SyncHttpClient`)

## Contracts & Edge Cases

- **Manifest (`src/rs/vertebra-core/Cargo.toml`)**: Add optional `rustls-pemfile = { workspace = true, optional = true }` and `webpki-root-certs = { workspace = true, optional = true }` dependencies, and include `"rustls-provider"`, `"dep:rustls-pemfile"`, and `"dep:webpki-root-certs"` in the `outbound-http` feature list.
- Add `pub tls_profile: TlsProfile` (default `TlsProfile::Compatible`) to `OutboundClientConfig`.
- In `OutboundClient::new`, build a `rustls::ClientConfig` from `config.tls_profile` (with `webpki-root-certs` plus any `config.ca_certificates` PEM blocks parsed via `rustls-pemfile`, respecting `config.http2` ALPN `["h2", "http/1.1"]` vs `["http/1.1"]`) and pass it to `reqwest::Client::builder().tls_backend_preconfigured(rustls_cfg)` when `tls_profile == TlsProfile::Strict` (or whenever custom `ClientConfig` is needed).
- Expose `tls_profile: str = "compatible"` on `AsyncHttpClient` and `SyncHttpClient` (`#[pyo3(signature = (..., tls_profile = "compatible"))]` and getter `.tls_profile -> str`), raising `PyValueError` on invalid values via `TlsProfile::parse`.
- Update `AsyncHttpClient` and `SyncHttpClient` stubs in `src/py/vertebra/_vertebra.pyi`.

## Test Matrix

- Extend `src/rs/vertebra-core/tests/outbound_policy.rs` and `src/py/tests/unit/utils/test_http_client.py` with `@pytest.mark.parametrize`:
  - `tls_profile="strict"` enforces TLS 1.3 (rejecting TLS 1.2-only local test servers) and honors custom `ca_certificates`.
  - Invalid `tls_profile` values raise `ValueError` in both `SyncHttpClient` and `AsyncHttpClient`.

## Verification

```bash
make dev-ext EXT=core && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --test outbound_policy && uv run --no-sync ruff check src/py/vertebra/_vertebra.pyi src/py/tests/unit/utils/test_http_client.py && uv run --no-sync mypy src/py/vertebra/_vertebra.pyi src/py/tests/unit/utils/test_http_client.py && uv run --no-sync pytest src/py/tests/unit/utils/test_http_client.py -q --tb=short
```

## Acceptance Criteria

- Outbound HTTPS client criteria pass with `SyncHttpClient`, `AsyncHttpClient`, and `OutboundClient` enforcing `tls_profile` (`Refs #486`).
