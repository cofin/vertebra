---
type: Task
id: "perf-headroom:ch09:t16"
chapter_id: ch09-rust-removals
title: Remove the unused UUID string wrappers
description: Delete _vertebra.uuid4_str, uuid4_hex, and uuid7_str with their stub entries, then delete vertebra_core::id::uuid4_hex and uuid7_str, which only those wrappers called.
status: stable
state: pending
priority: P3
verification_strategy: static_check
worksheet_format: compact
depends_on: ["perf-headroom:ch09:t15"]
read_set:
  - src/rs/vertebra-py/src/text.rs
  - src/rs/vertebra-core/src/id.rs
  - src/py/vertebra/_vertebra.pyi
files:
  - src/rs/vertebra-py/src/text.rs
  - src/rs/vertebra-core/src/id.rs
  - src/py/vertebra/_vertebra.pyi
tests:
  - src/rs/vertebra-core/src/id.rs
estimated_loc: 60
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: py-text
    resource: repo:src/rs/vertebra-py/src/text.rs
    title: "Text and identifier helpers registered on _vertebra"
  - id: core-id
    resource: repo:src/rs/vertebra-core/src/id.rs
    title: "UUID and NanoID generators"
  - id: py-stub
    resource: repo:src/py/vertebra/_vertebra.pyi
    title: "_vertebra type stub"
tags: [cleanup, pyo3, stubs]
---

# ch09:t16 — Remove the Unused UUID String Wrappers

## Objective & Scope Boundary

`_vertebra.uuid4_str`, `uuid4_hex`, and `uuid7_str` have no Python, tool, or document reference (R9.4).[^py-text][^py-stub] Once they go, `vertebra_core::id::uuid4_hex` and `uuid7_str` have no caller outside their own test, so they go too (R9.3).[^core-id]

`vertebra_core::id::uuid4_str` stays, because `vertebra-bigquery` calls it. `uuid4_u128`, `uuid7_u128`, and `nanoid_generate` stay registered; they are outside this task. This task follows ch09:t15, which also edits `_vertebra.pyi`.

## Bounded Read Manifest

- `text.rs`: the five UUID wrapper functions and `register`.
- `id.rs`: `uuid4_str`, `uuid4_hex`, `uuid7_u128`, `uuid7_str`, `format_uuid_hyphenated`, `format_uuid_hex`, and the two UUID tests.
- `_vertebra.pyi`: `__all__` entries and stubs for `uuid4_str`, `uuid4_hex`, `uuid7_str`.

## Contracts & Edge Cases

Removal search before the edit:

```bash
grep -rnw --exclude-dir=target -e uuid4_str -e uuid4_hex -e uuid7_str -e format_uuid_hex src/rs src/py tools docs .agents/bundles/knowledge .agents/bundles/product
```

Allowed hits: `text.rs` wrappers and registrations, `id.rs` definitions and tests, the stub lines, and `vertebra-bigquery/src/client.rs` using `vertebra_core::id::uuid4_str`. `format_uuid_hyphenated` in `vertebra-postgres/src/codecs/mod.rs` is a different private function. Any other hit, including a quoted name in `src/py`, stops the task.

Edits:

| File | Remove | Keep |
| --- | --- | --- |
| `text.rs` | `uuid4_str`, `uuid4_hex`, `uuid7_str` functions and their three `add_function` lines | `uuid4_u128`, `uuid7_u128`, `nanoid_generate` |
| `id.rs` | `uuid4_hex`, `uuid7_str`, `format_uuid_hex` | `uuid4_u128`, `uuid4_str`, `uuid7_u128`, `format_uuid_hyphenated`, `nanoid` |
| `_vertebra.pyi` | Three `__all__` entries and three stubs | Everything else |

In `id.rs` tests, delete the `uuid4_hex` length assertion and the `uuid7_str` block. Keep the `uuid4_str` checks and the monotonic `uuid7_u128` loop.

## Test Matrix

| Test | Assertion |
| --- | --- |
| `id::tests` UUID v4 test | Version 4, variant `0b10`, 36-character hyphenated string with `4` at index 14. |
| `id::tests::uuid7_is_strictly_monotonic_and_version_7` | 2,000 strictly increasing version-7 values. |

## Verification

```bash
source .tmp/bench-env.sh
(cd src/rs && cargo clippy -q -p vertebra-core -p vertebra-py -p vertebra-bigquery --all-targets -- -D warnings \
  && cargo test -q -p vertebra-core --lib -- id::)
uv run --no-sync maturin develop --uv -r
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
uv run --no-sync ruff check src/py/vertebra/_vertebra.pyi
sha256sum -c .tmp/bench/shared-venv-pth.sha256
```

`vertebra-bigquery` is checked by Clippy only; its `uuid4_str` call is unchanged, so its extension is not rebuilt.

## Acceptance Criteria

- Every Verification command passes.
- The removal search after the edit finds only `uuid4_str` in `id.rs` and `vertebra-bigquery`.

[^py-text]: repo:src/rs/vertebra-py/src/text.rs
[^core-id]: repo:src/rs/vertebra-core/src/id.rs
[^py-stub]: repo:src/py/vertebra/_vertebra.pyi
