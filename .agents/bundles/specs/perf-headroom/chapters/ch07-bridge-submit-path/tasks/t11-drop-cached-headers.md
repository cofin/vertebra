---
type: Task
id: "perf-headroom:ch07:t11"
chapter_id: ch07-bridge-submit-path
title: Request drops the header cache field
description: Remove the private cached_headers OnceLock from Request and build the Headers view in the getter; request.headers keeps its values and its fresh-object-per-access identity.
status: stable
state: pending
priority: P3
verification_strategy: regression_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch07:t10"]
read_set:
  - src/rs/vertebra-py/src/request.rs
  - src/rs/vertebra-py/src/headers.rs
  - src/py/tests/unit/ffi/test_ffi.py
files:
  - src/rs/vertebra-py/src/request.rs
  - src/py/tests/unit/ffi/test_ffi.py
tests:
  - src/py/tests/unit/ffi/test_ffi.py
estimated_loc: 45
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: request
    resource: repo:src/rs/vertebra-py/src/request.rs::Request
    title: "cached_headers field, get_headers, headers getter"
  - id: headers
    resource: repo:src/rs/vertebra-py/src/headers.rs::Headers
    title: "Headers view and from_snapshot"
  - id: ffi-test
    resource: repo:src/py/tests/unit/ffi/test_ffi.py::test_request_headers_dict_handles_many_headers_and_duplicates
    title: "Existing header value tests"
tags: [cleanup, pyo3, worker-bridge]
---

# ch07:t11 — Request Drops the Header Cache Field

## Objective & Scope Boundary

`Request` holds `cached_headers: OnceLock<Headers>`, a private Rust field. `get_headers` fills it once and returns a clone, and the `headers` getter turns that clone into a new Python object on every access.[^request] Building a `Headers` costs one `Arc` clone, the same as cloning the cached one.[^headers] The field saves nothing and adds a `OnceLock` to every request. Requirement R7.7.

Out of scope: `headers_dict`, `Headers` itself, and the `.pyi` stub, which has no `cached_headers` entry.

## Bounded Read Manifest

- `request.rs`: `struct Request`, `Request::new`, `Request::get_headers`, the `headers` getter.
- `headers.rs`: `Headers::from_snapshot`.
- `test_ffi.py`: `test_request_path_params_round_trip_through_the_slab`, `test_request_headers_dict_handles_many_headers_and_duplicates`.[^ffi-test]

## Contracts & Edge Cases

Removal search, run before editing:

```bash
grep -rn "cached_headers" src tools docs .agents/bundles/knowledge .agents/bundles/product
grep -rn "get_headers" src/rs --include=*.rs
grep -rn "\"cached_headers\"\|'cached_headers'" src/py src/rs tools
```

- The first search may show only `request.rs` and the unrelated test name `test_rsgi_scope_lazy_cached_headers_root_path_and_interning`.
- The second may show only `Request::get_headers`, its call in the `headers` getter, and local variables in `vertebra-storage/tests/it/oci.rs`.
- The third must find nothing.
- Any other hit keeps the symbol; record why in the commit body.

Change:

- Delete the `cached_headers` field and its initializer in `Request::new`.
- The `headers` getter returns `Headers::from_snapshot(Arc::clone(&self.batch), self.index)`.
- Delete `Request::get_headers` when the second search allows it; otherwise it returns the same expression.
- `request.headers is request.headers` stays `False`. A view taken from a request stays valid after the request is gone, because it holds the batch snapshot.

## Test Matrix

New test in `test_ffi.py`, written and passing before the Rust edit:

| Test | Assertion |
| --- | --- |
| `test_request_headers_returns_a_fresh_view_on_each_access` | For `Request.from_parts("GET", "/h", b"", headers=[("Host", "agent.test"), ("X-Trace", "a")])`, `request.headers is not request.headers`, both views have equal `as_dict()`, and `request.headers.get("x-trace") == "a"` |
| Same test, view outlives request | `view = request.headers`, `del request`, `gc.collect()`, then `view.get("host") == "agent.test"` |
| `test_request_path_params_round_trip_through_the_slab`, `test_request_headers_dict_handles_many_headers_and_duplicates` | Pass unchanged |

## Verification

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
rm -rf /dev/shm/test-* 2>/dev/null || true
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-py --all-targets -- -D warnings)
(cd src/rs && cargo test -p vertebra-py --lib -q -- request::)
uv run --no-sync maturin develop --uv -r
sha256sum -c .tmp/bench/shared-venv-pth.sha256
uv run --no-sync ruff check src/py/tests/unit/ffi/test_ffi.py
uv run --no-sync ruff format --check src/py/tests/unit/ffi/test_ffi.py
uv run --no-sync pytest src/py/tests/unit/ffi/test_ffi.py -q --tb=short -k "headers"
```

R7.7 has no size estimate and no keep rule. For reference, record before and after `median_ns` of `"$PYO3_PYTHON" -c "from tools.benchmarks.micro import benchmark_request_headers_materialization as b; print(b(iterations=20000))"` in the commit body, with the before side measured on the extension built before the Rust edit.

## Acceptance Criteria

- `grep -rn "cached_headers" src/rs` finds nothing.
- The new test passed before the Rust edit and passes after it.

[^request]: repo:src/rs/vertebra-py/src/request.rs::Request
[^headers]: repo:src/rs/vertebra-py/src/headers.rs::Headers
[^ffi-test]: repo:src/py/tests/unit/ffi/test_ffi.py::test_request_headers_dict_handles_many_headers_and_duplicates
