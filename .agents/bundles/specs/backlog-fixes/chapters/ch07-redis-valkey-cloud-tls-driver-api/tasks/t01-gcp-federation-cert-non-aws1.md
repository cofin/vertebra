---
type: Task
id: "ch07:t01"
chapter_id: ch07-redis-valkey-cloud-tls-driver-api
title: "Add Google Cloud federation certificate source and non-aws1 environments (#450)"
description: "Support X.509 certificate credential sources and non-aws1 regionalized AWS environment IDs in Google Cloud Workload Identity Federation parsing and STS token exchange."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-core/src/gcp_auth/source.rs:42-220"
  - "src/rs/vertebra-core/src/gcp_auth/source.rs:500-605"
  - "src/rs/vertebra-core/src/gcp_auth/http.rs:500-630"
  - "src/rs/vertebra-core/src/gcp_auth/http.rs:765-795"
  - "src/rs/vertebra-core/tests/it/gcp_auth.rs:1615-1790"
files:
  - src/rs/vertebra-core/src/gcp_auth/source.rs
  - src/rs/vertebra-core/src/gcp_auth/http.rs
tests:
  - src/rs/vertebra-core/tests/it/gcp_auth.rs
estimated_loc: 180
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 376eb7ec5
sources:
  - id: gcp-source-rs
    resource: repo:src/rs/vertebra-core/src/gcp_auth/source.rs::parse_external_account_json
    title: "GCP external_account WIF parser"
  - id: gcp-http-rs
    resource: repo:src/rs/vertebra-core/src/gcp_auth/http.rs::fetch_external_subject_token
    title: "GCP STS external subject token fetcher"
tags:
  - gcp
  - federation
  - auth
completed_at: 2026-12-16T20:06:19Z
blocked_reason: null
---

# Task ch07:t01 — Add Google Cloud federation certificate source and non-aws1 environments (#450)

## Objective & Scope Boundary

Add X.509 certificate credential source parsing and mTLS STS subject-token exchange, plus support for non-`aws1` AWS federation `environment_id` values in `src/rs/vertebra-core/src/gcp_auth/source.rs`[^gcp-source-rs] and `http.rs`[^gcp-http-rs]. Covers GitHub issue `#450` only.

## Bounded Read Manifest

- `src/rs/vertebra-core/src/gcp_auth/source.rs:42-220` (`source_uses_loopback_endpoint`, `ExternalSubjectTokenSource`, `ExternalAccountCredentialSourceFile`)
- `src/rs/vertebra-core/src/gcp_auth/source.rs:500-605` (`parse_external_account_json`)
- `src/rs/vertebra-core/src/gcp_auth/http.rs:500-630` and `765-795` (`fetch_external_subject_token`, `exchange_external_account_sts`)
- `src/rs/vertebra-core/tests/it/gcp_auth.rs:1615-1790`

## Contracts & Edge Cases

- Extend `ExternalAccountCredentialSourceFile` with `certificate: Option<CertificateSourceFile>` (`certificate_config_location: Option<String>`, `use_default_certificate_config: Option<bool>`, `trust_chain_path: Option<String>`) and `ExternalSubjectTokenSource::Certificate` carrying validated cert/key PEM paths (resolved from standard `certificate_config.json` `cert_configs.workload` fields) and optional trust chain path.
- Enforce HTTPS (or loopback for tests) on `token_url` and fail loud with clear configuration errors on missing/empty cert config path, unreadable PEM, or malformed `certificate_config.json` without falling back to unsigned requests.
- For certificate sources, construct a `reqwest::Client` configured with `Identity::from_pem` (and trust chain leaf/chain encoding as `subject_token` when required by Google Cloud X.509 WIF) and exchange against `token_url`.
- Relax the `environment_id` guard in `parse_external_account_json` from `!env_id.starts_with("aws1")` to accept `aws` version prefixes (`aws1`, `aws2`, etc., matching `^aws[1-9][0-9]*`) while still rejecting non-AWS unknown identifiers.

## Test Matrix

- Extend `src/rs/vertebra-core/tests/it/gcp_auth.rs` with unit/loopback tests covering:
  - Valid `certificate` credential source parsing, mTLS STS exchange against a local TLS-client-cert-verifying server, and trust-chain rejection on malformed PEM/missing file.
  - Non-`aws1` environment IDs (such as `aws2`) completing SigV4 subject-token generation and STS exchange, alongside rejection of invalid `aws0` / `azure1` IDs.

## Verification

```bash
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-core --all-targets -- -D warnings) && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --test it gcp_auth
```

## Acceptance Criteria

- Issue `#450` criteria pass: certificate-sourced external-account credentials and non-`aws1` AWS federation environments exchange tokens against mock STS endpoints with full validation tests.
