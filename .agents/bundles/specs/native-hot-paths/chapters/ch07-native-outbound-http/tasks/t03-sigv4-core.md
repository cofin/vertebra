---
type: Task
id: native-hot-paths:ch07:t03
chapter_id: ch07-native-outbound-http
title: SigV4 header signer in vertebra-core
description: Move AWS SigV4 header signing into vertebra_core::outbound::sigv4 with correct canonical URI and query, sign outbound requests at send time, and keep the storage function as a caller.
status: draft
state: completed
priority: high
verification_strategy: Rust unit tests with AWS reference vectors and the existing SES test
worksheet_format: compact
depends_on: ["native-hot-paths:ch07:t02"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
  - src/rs/vertebra-storage/src/signing.rs
  - src/rs/vertebra-storage/src/lib.rs
  - src/rs/vertebra-core/src/gcp_auth.rs
  - src/rs/vertebra-core/src/util.rs
files:
  - src/rs/vertebra-core/src/outbound/mod.rs
  - src/rs/vertebra-core/src/outbound/sigv4.rs
  - src/rs/vertebra-core/src/outbound/client.rs
  - src/rs/vertebra-storage/Cargo.toml
  - src/rs/vertebra-storage/src/signing.rs
tests:
  - src/rs/vertebra-core/src/outbound/sigv4.rs
  - src/rs/vertebra-storage/src/signing.rs
estimated_loc: 260
plan_revision: 1
plan_commit: null
commit: f77a6fe2
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
    title: Chapter spec sections 1.4, 2.2, 2.10
tags: [rust, sigv4, aws]
---
# t03 — SigV4 header signer in vertebra-core

## Objective & Scope Boundary

`_vertebra` cannot depend on `vertebra-storage`, so the header signer moves to `vertebra_core::outbound::sigv4`. [^chapter-spec] `vertebra-storage` keeps `AwsSigV4HeaderConfig`, `sign_aws_sigv4_headers`, and `_storage.py_sign_aws_sigv4_headers` with unchanged signatures and delegates to the core function. Presigned-URL signing (`S3SignConfig`) stays in storage. This task runs after t02 because both edit `outbound/mod.rs`.

## Bounded Read Manifest

- `signing.rs`: `AwsSigV4HeaderConfig`, `sign_aws_sigv4_headers`, `hmac_sha256`, and `test_sign_aws_sigv4_headers_ses_v2`.
- `gcp_auth.rs`: `build_aws_sigv4_subject_token` and `aws_sigv4_encode_component` for the sorted-query and encoding helpers to reuse.
- `util.rs`: `sha256_hex`.

## Contracts & Edge Cases

- `SigV4Credentials` and `sign_headers` as in chapter spec section 2.2. Returned header names: `authorization`, `content-type`, `host`, `x-amz-date`, `x-amz-content-sha256`, and `x-amz-security-token` when a session token is set.
- Canonical URI: split the URL path on `/`, percent-decode each segment, then RFC 3986 encode it. For every service except `s3`, encode the result a second time. An empty path is `/`.
- Canonical query: decode pairs, RFC 3986 encode names and values, sort by name then value, join with `&`.
- Signed headers are sorted by name. Values are trimmed.
- `Debug` for `SigV4Credentials` prints `access_key_id` and redacts the secret and token.
- `OutboundRequest` gains `pub sigv4: Option<SigV4Credentials>`. `OutboundClient::request` and `open` call `sign_headers` with the current time and the request `content-type` header (default `application/json`) and add the returned headers, replacing same-named ones.
- `vertebra-storage`: enable `vertebra-core` feature `outbound-http`; `sign_aws_sigv4_headers` builds `SigV4Credentials`, calls `sign_headers`, maps `Err(String)` to `StorageError::Signing`, and returns the `HashMap` with the header-name casing it returns today (`Authorization` capitalized).
- Invalid URL or missing host returns `Err`. An out-of-range timestamp returns `Err`.

## Test Matrix

| Test | Case | Expect |
| --- | --- | --- |
| `ses_v2_vector_matches_storage` | Inputs of the existing storage test | Same `Authorization` value as before the move |
| `bedrock_model_id_with_colon` | `https://bedrock-runtime.us-east-1.amazonaws.com/model/anthropic.claude-3-5-sonnet-20240620-v1%3A0/converse-stream`, fixed time and keys | Canonical URI contains `%253A`; signature equals a value computed once with `botocore` and pasted as a constant |
| `inference_profile_arn_is_one_segment` | Model path segment holding an encoded ARN with `%2F` | Segment double-encoded, not split |
| `query_is_sorted_and_encoded` | `?b=2&a=1&a=%20` | `a=%20&a=1&b=2` |
| `session_token_is_signed` | Token set | `x-amz-security-token` in signed headers |
| `s3_path_is_single_encoded` | Service `s3` | No second encoding |
| `debug_redacts_secret` | `format!("{:?}")` | No secret substring |
| `client_signs_at_send` | `OutboundRequest` with `sigv4`, loopback server | Server sees `authorization` starting `AWS4-HMAC-SHA256 Credential=` |
| Existing `test_sign_aws_sigv4_headers_ses_v2` in storage | Unchanged | Passes |

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core --features outbound-http --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --features outbound-http outbound::sigv4
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-storage sigv4
```

## Acceptance Criteria

- The SES signature is byte-identical before and after the move.
- The Bedrock vector matches the `botocore` reference constant.
- `vertebra-storage` holds no second copy of the header-signing algorithm.
- `_storage.pyi` is unchanged.

## Notes & Discoveries

- `sign_headers` returns lowercase names including `host`; `OutboundClient` drops `host` (reqwest sets it from the URL) and replaces same-named headers.
- Reference vectors were computed with botocore 1.x `SigV4Auth` (run through `uvx --with botocore`), not from memory: SES `b942fe70…`, Bedrock colon model id `547e19b3…`, inference-profile ARN `74e134f3…`. The existing storage SES test now also asserts the exact signature.
- `vertebra-storage` enables `vertebra-core/outbound-http` and delegates; `_storage.pyi` unchanged.

[^chapter-spec]: [Chapter spec](../spec.md), sections 1.4, 2.2, and 2.10.
