---
type: Task
id: "ch01-naming-sweep:t03"
chapter_id: ch01-naming-sweep
title: "Drop py_ prefix from 13 _storage functions and rename email _Native* helpers"
description: "Remove the py_ prefix from all 13 signing and chunking functions in vertebra-storage and _storage.pyi, update all Python callers and tests, and rename _NativeResponse and _NativeTransport in Litestar email backend."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: characterization
depends_on:
  - "ch01-naming-sweep:t01"
  - "ch01-naming-sweep:t08"
  - "ch01-naming-sweep:t15"
read_set:
  - "src/rs/vertebra-storage/src/lib.rs:25-45"
  - "src/rs/vertebra-storage/src/lib.rs:1410-1785"
  - "src/rs/vertebra-storage/src/lib.rs:1875-1910"
  - "src/py/vertebra/_storage.pyi:15-45"
  - "src/py/vertebra/_storage.pyi:314-444"
  - "src/py/vertebra/storage/_signing.py:85-160"
  - "src/py/vertebra/storage/_config.py:455-480"
  - "src/py/vertebra/framework/email/ses.py:230-242"
  - "src/py/vertebra/extensions/litestar/email/backend.py:40-120"
  - "src/py/vertebra/extensions/litestar/email/backend.py:300-338"
files:
  - src/rs/vertebra-storage/src/lib.rs
  - src/py/vertebra/_storage.pyi
  - src/py/vertebra/storage/_signing.py
  - src/py/vertebra/storage/_config.py
  - src/py/vertebra/framework/email/ses.py
  - src/py/vertebra/extensions/litestar/email/backend.py
tests:
  - src/py/tests/unit/storage/test_signing.py
  - src/py/tests/unit/framework/test_email_providers.py
estimated_loc: 95
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-storage-lib
    resource: src/rs/vertebra-storage/src/lib.rs
    title: "PyO3 storage extension functions"
  - id: src-storage-pyi
    resource: src/py/vertebra/_storage.pyi
    title: "Storage extension type stub"
  - id: src-email-backend
    resource: src/py/vertebra/extensions/litestar/email/backend.py
    title: "Litestar email HTTP adapter helpers"
tags:
  - naming
  - rust
  - storage
  - pyo3
---

# Task t03 — Drop py_ prefix from 13 _storage functions and rename email _Native* helpers

## Objective & Scope Boundary

Drop the `py_` prefix from all 13 signing and chunking functions exported by `vertebra._storage` [^src-storage-lib] [^src-storage-pyi], update every Python caller and unit test, and rename `_NativeResponse` -> `_HttpClientResponse` and `_NativeTransport` -> `_HttpClientTransport` in `src/py/vertebra/extensions/litestar/email/backend.py` [^src-email-backend].

## Bounded Read Manifest

- `src/rs/vertebra-storage/src/lib.rs:25-45` — `signing` and `oci` imports that collide with unprefixed names.
- `src/rs/vertebra-storage/src/lib.rs:1410-1785` — all 13 `fn py_*` PyO3 function definitions.
- `src/rs/vertebra-storage/src/lib.rs:1875-1910` — `wrap_pyfunction` registrations in `_storage`.
- `src/py/vertebra/_storage.pyi:15-45` and `src/py/vertebra/_storage.pyi:314-444` — `__all__` and function stubs.
- `src/py/vertebra/storage/_signing.py:85-160` — Python signing facade calling `_storage`.
- `src/py/vertebra/storage/_config.py:455-480` — R2 uniform part chunking call site.
- `src/py/vertebra/framework/email/ses.py:230-242` — AWS SigV4 header signing call site.
- `src/py/vertebra/extensions/litestar/email/backend.py:40-120` and `src/py/vertebra/extensions/litestar/email/backend.py:300-338` — `_NativeResponse`, `_NativeTransport`, and SigV4 call site.

## Contracts & Edge Cases

- Rename all 13 `_storage` functions (zero `py_*` aliases):
  - `py_sign_hmac_url` -> `sign_hmac_url`
  - `py_verify_hmac_url` -> `verify_hmac_url`
  - `py_sign_s3_v4_url` -> `sign_s3_v4_url`
  - `py_verify_s3_v4_url` -> `verify_s3_v4_url`
  - `py_sign_gcs_v4_iam_url` -> `sign_gcs_v4_iam_url`
  - `py_sign_gcs_v4_iam_url_async` -> `sign_gcs_v4_iam_url_async`
  - `py_sign_oci_cavage_headers` -> `sign_oci_cavage_headers`
  - `py_sign_azure_sas_url` -> `sign_azure_sas_url`
  - `py_verify_gcs_v4_url` -> `verify_gcs_v4_url`
  - `py_verify_azure_sas_url` -> `verify_azure_sas_url`
  - `py_verify_oci_par_url` -> `verify_oci_par_url`
  - `py_chunk_r2_uniform_parts` -> `chunk_r2_uniform_parts`
  - `py_sign_aws_sigv4_headers` -> `sign_aws_sigv4_headers`
- Shadowing avoidance in `src/rs/vertebra-storage/src/lib.rs`: five inner Rust functions (`sign_gcs_v4_iam_url`, `verify_gcs_v4_url`, `verify_azure_sas_url`, `verify_oci_par_url`, `sign_aws_sigv4_headers`) are currently imported directly from `signing` and `oci`. Remove those five flat imports and invoke them qualified through their module (`signing` or `oci`) inside each PyO3 wrapper body so the PyO3 `fn` names themselves drop `py_` cleanly.
- In `src/py/vertebra/extensions/litestar/email/backend.py`, rename `_NativeResponse` -> `_HttpClientResponse` and `_NativeTransport` -> `_HttpClientTransport` alongside updating `sign_aws_sigv4_headers`. Do not alter the local import alias in `src/py/vertebra/server/_asgi/_runner.py`.
- Keep `_storage.pyi` `__all__` sorted alphabetically.

## Test Matrix

- Rust signing and storage unit tests in `vertebra-storage`.
- `mypy.stubtest vertebra._storage` verifying exact signature parity after `make dev-ext EXT=storage`.
- Python signing and email provider tests in `test_signing.py` and `test_email_providers.py`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-storage -q
make dev-ext EXT=storage
uv run --no-sync python -m mypy.stubtest vertebra._storage
uv run --no-sync pytest src/py/tests/unit/storage/test_signing.py src/py/tests/unit/framework/test_email_providers.py -q --tb=short
```

## Acceptance Criteria

- Zero `py_*` function definitions exist in `src/py/vertebra/_storage.pyi` or `src/rs/vertebra-storage/src/lib.rs`.
- `_NativeResponse` and `_NativeTransport` no longer exist in `src/py/vertebra/extensions/litestar/email/backend.py`.
- All verification commands exit `0`.

[^src-storage-lib]: `src/rs/vertebra-storage/src/lib.rs` — PyO3 storage extension functions.
[^src-storage-pyi]: `src/py/vertebra/_storage.pyi` — Storage extension type stub.
[^src-email-backend]: `src/py/vertebra/extensions/litestar/email/backend.py` — Litestar email HTTP adapter helpers.
