---
type: Task
id: "ch01:t23"
chapter_id: ch01-wire-routing-discovery
title: "Hand ASGI apps the request path as sent"
description: "Stop slash-normalizing scope[\"path\"] in AsgiScope so ASGI apps served or mounted by Vertebra keep their own trailing-slash rules, strip the root path by segments from the as-sent path for both path and raw_path, and keep Request.path as the normalized form for native handlers."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch01:t19"
read_set:
  - "src/rs/vertebra-py/src/asgi/scope.rs:363-392"
  - "src/rs/vertebra-py/src/headers.rs::strip_root_path"
  - "src/rs/vertebra-py/src/asgi/scope.rs:895-1000"
  - "src/rs/vertebra-py/src/request.rs:352-362"
  - "src/rs/vertebra-py/src/asgi/batch.rs:285-295"
  - "src/py/tests/unit/server/test_asgi_scope_and_extensions.py:441-500"
files:
  - src/rs/vertebra-py/src/headers.rs
  - src/rs/vertebra-py/src/asgi/scope.rs
tests:
  - src/py/tests/unit/testing/test_client.py
  - src/py/tests/unit/server/test_asgi_scope_and_extensions.py
estimated_loc: 120
plan_revision: 4
plan_commit: ea74084
state_revision: 1
claimed_by: null
claimed_at: null
commit: adc70241
sources:
  - id: asgi-scope
    resource: "repo:src/rs/vertebra-py/src/asgi/scope.rs::AsgiScope"
    title: "Lazy ASGI HTTP scope"
  - id: py-request
    resource: "repo:src/rs/vertebra-py/src/request.rs::Request"
    title: "Native Request with normalized path and raw_path"
tags:
  - asgi
  - path-normalization
  - rust
---

## Objective & Scope Boundary

`AsgiScope` builds `scope["path"]` with `normalize_request_path` at `src/rs/vertebra-py/src/asgi/scope.rs:383`[^asgi-scope]. Every ASGI app receives that scope: the primary app through `src/rs/vertebra-py/src/asgi/batch.rs:291` and mounted apps through `Request.asgi_scope`. An ASGI framework that routes `/items/` (Django, Starlette, FastAPI) then sees `/items`, answers with its own redirect to `/items/`, and receives `/items` again.

Path contract after this task:

- `Request.path` is the normalized path for native handlers, guards, and middleware (`#356`)[^py-request].
- `Request.raw_path` and `scope["raw_path"]` are the bytes as sent.
- `scope["path"]` is the percent-decoded path as sent, with the root path removed. It equals the percent-decoded `scope["raw_path"]`.

Out of scope: Python mount dispatch (`ch01:t24`) and framework extension dispatchers (`ch01:t25`).

## Bounded Read Manifest

Read the ranges in `read_set`: scope keys `5` (`path`) and `6` (`raw_path`), `strip_root_path`, the Rust scope tests, the `Request.path` and `Request.raw_path` getters, and the two Python scope tests.

## Contracts & Edge Cases

1. Replace `strip_root_path` with a segment walk used by both keys: skip as many non-empty `/`-separated segments of the as-sent path as `root_path` has, tolerating repeated slashes, and return the rest starting at its `/`, or `/` when nothing is left. When a skipped segment differs from the matching `root_path` segment, return the path unchanged. An empty `root_path` returns the path unchanged.
2. Key `5` (`path`): apply the segment walk to the as-sent path, then `percent_decode_utf8`. Do not call `normalize_request_path`.
3. Key `6` (`raw_path`): apply the same segment walk and return the bytes.
4. Leave `Request.path`, `Request.raw_path`, and `normalize_request_path_py` unchanged.

Edge cases: `/users//42/` with no root path gives `path == "/users//42/"`; `/tenants//42/` with root `/tenants/42` gives `path == "/"`; `/tenants/42/items/` with root `/tenants/42` gives `path == "/items/"`; `///` gives `path == "///"`.

## Test Matrix

- Rust: rename `asgi_scope_normalizes_path_before_strip_and_keeps_raw_path` to `asgi_scope_path_is_decoded_path_as_sent` and assert the four edge cases plus `path == percent_decode(raw_path)` for each.
- `src/py/tests/unit/server/test_asgi_scope_and_extensions.py`: rename `test_asgi_scope_normalizes_path_and_preserves_raw_path` to `test_asgi_scope_path_is_the_decoded_path_as_sent`; expected `path` values become `/users//42/`, `/users/42`, and `///`; add a column asserting `req.path` stays `/users/42`, `/users/42`, and `/`. `test_asgi_runner_parameterized_mount_concrete_root_path_and_path_params` passes unchanged, and gains a `trailing-slash-kept` case (`/tenants/42/items/` gives `/items/`).

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-py --all-targets -- -D warnings
make dev-ext EXT=core
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
uv run --no-sync pytest src/py/tests/unit/server/test_asgi_scope_and_extensions.py src/py/tests/unit/server/test_websocket_asgi.py src/py/tests/unit/testing/ -q --tb=short
make rs-test
```

## Acceptance Criteria

- `src/rs/vertebra-py/src/asgi/scope.rs` no longer calls `normalize_request_path`.
- `scope["path"]` keeps repeated and trailing slashes as sent, and `Request.path` stays normalized.
- All commands above exit `0`.
