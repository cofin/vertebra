---
type: Task
id: "perf-headroom:ch09:t10"
chapter_id: ch09-rust-removals
title: Route tests use resolve_method; remove lookup
description: Port every Router::lookup test call to Router::resolve_method with the same assertions, then delete Router::lookup, Router::lookup_method, and RouterError with its crate-root re-export.
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch09:t09"]
read_set:
  - src/rs/vertebra-http/src/routing.rs
  - src/rs/vertebra-http/src/lib.rs
  - src/rs/vertebra-http/tests/it/router.rs
  - src/rs/vertebra-http/src/dispatcher/tests.rs
  - src/rs/vertebra-http/benches/server_throughput.rs
files:
  - src/rs/vertebra-http/src/routing.rs
  - src/rs/vertebra-http/src/lib.rs
  - src/rs/vertebra-http/tests/it/router.rs
  - src/rs/vertebra-http/src/dispatcher/tests.rs
tests:
  - src/rs/vertebra-http/tests/it/router.rs
  - src/rs/vertebra-http/src/dispatcher/tests.rs
estimated_loc: 140
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: http-routing
    resource: repo:src/rs/vertebra-http/src/routing.rs::Router
    title: "resolve_method, lookup, lookup_method, RouterError"
  - id: http-router-it
    resource: repo:src/rs/vertebra-http/tests/it/router.rs
    title: "Router integration tests"
  - id: http-dispatch-tests
    resource: repo:src/rs/vertebra-http/src/dispatcher/tests.rs
    title: "Mount route registration test"
  - id: http-throughput-bench
    resource: repo:src/rs/vertebra-http/benches/server_throughput.rs
    title: "Router benchmark cases that ch01 points at resolve_method"
tags: [cleanup, http, routing]
---

# ch09:t10 — Route Tests Use resolve_method; Remove lookup

## Objective & Scope Boundary

The server resolves routes with `Router::resolve_method`. `Router::lookup` is a string-method entry point that only tests call, and `Router::lookup_method` has no caller (R9.5).[^http-routing] All three delegate to the private `Router::resolve`, which settles parent routes, trailing-slash folds, and mounts; `lookup` and `lookup_method` only map its `RouteResolution` onto `RouterError`. This task moves the tests to `resolve_method`, then deletes both entry points and `RouterError`, which only they return. `Router::resolve`, `allowed_methods`, and the mount and fold helpers stay.

Precondition: ch01 has replaced the `router` cases in `benches/server_throughput.rs` with `router/resolve_method_static_100_routes` and `router/resolve_method_miss_100_routes`.[^http-throughput-bench] If that file still calls `lookup`, stop and report.

This task runs after ch09:t09, which also edits `dispatcher/tests.rs`. `vertebra_core::router::RouterError` is a different type and stays.

## Bounded Read Manifest

- `routing.rs`: `standard_method_tag`, `RouterError`, `RouteResolution`, `RouteMatch`, `Router::resolve_method`, `Router::lookup_method`, `Router::lookup`, the private `Router::resolve`, and the `tests` module.
- `lib.rs`: `pub use routing::{HandlerId, RouteTable, Router, RouterError};`.
- `tests/it/router.rs`: every `lookup` call, found with `grep -n 'lookup(' src/rs/vertebra-http/tests/it/router.rs`, and the `outcome` helper, which imports `RouterError` and asserts that `lookup` and `resolve_method` agree before `assert_routes` compares the result.[^http-router-it]
- `dispatcher/tests.rs`: `mount_route_registration_includes_options_and_head`.[^http-dispatch-tests]
- `benches/server_throughput.rs`: the `router` group, for the precondition.

## Contracts & Edge Cases

Port rules:

| Today | After |
| --- | --- |
| `router.lookup("GET", path).unwrap()` | `let RouteResolution::Matched(m) = router.resolve_method(&http::Method::GET, path) else { panic!("expected a match for {path}") };` |
| `router.lookup("get", path)` | `router.resolve_method(&http::Method::from_bytes(b"get").unwrap(), path)`; `standard_method_tag` maps lowercase names to the standard tree, so it still matches. |
| `router.lookup("POST", "/hello").is_err()` | `matches!(..., RouteResolution::MethodNotAllowed(_))`. `lookup` returned `MethodNotAllowed` for this input too. |
| `router.lookup("GET", "/world").is_err()` | `matches!(..., RouteResolution::NotFound)`. |
| `router.lookup(method, p).is_ok()` with `method: &&str` | `matches!(router.resolve_method(&http::Method::from_bytes(method.as_bytes()).unwrap(), p), RouteResolution::Matched(_))`. |
| The `outcome` helper's `by_str` match on `RouterError` and its `lookup`/`resolve_method` agreement assertion | `outcome` maps `resolve_method` alone onto `Outcome`; the agreement assertion goes with `lookup`. Every `assert_routes` table keeps its rows. |

Then remove `Router::lookup`, `Router::lookup_method`, `RouterError`, and `RouterError` from the `lib.rs` re-export. `RouterError` derives `thiserror::Error` by path, so `routing.rs` has no `thiserror` import to remove, and the crate keeps the dependency for its other modules.

Removal search, per the chapter spec pattern, for `lookup_method` and `RouterError`, and `grep -rn --exclude-dir=target '\.lookup(' src/rs/vertebra-http` for `lookup`. Before the edit, allowed hits are the definitions, the ported tests, the crate-root re-export, the `vertebra-core` `RouterError` in `vertebra-core/src/router.rs`, and knowledge lines in `server-and-dispatch.md`, `ingress-and-routing.md`, and `batching-dispatch-and-backpressure.md` (rewritten in ch09:t20). `stmt_cache.lookup` in `workers/factory.rs` is a different method. After the edit, only the `vertebra-core` type, `stmt_cache.lookup`, and those knowledge lines remain.

## Test Matrix

| Test | Assertion kept |
| --- | --- |
| `router::test_static_route` | Handler id equals `handler_id("GET", "/hello")`. |
| `router::test_parametric_route` | `params.get("id") == Some("42")`. |
| `router::test_method_not_matched` | `POST /hello` does not match; now asserts `MethodNotAllowed`. |
| `router::test_unknown_path` | `GET /world` does not match; now asserts `NotFound`. |
| `router::test_case_insensitive_method_lookup` | Lowercase `get` resolves to the `GET` handler. |
| `router::test_multi_segment_param` | Both params. |
| `router::test_encoded_params_skip_mount_catch_alls` | All three `encoded_params` assertions; the mount path still encodes no parameters. |
| `router::test_mount_shadows_a_catch_all_at_its_prefix` and `router::test_first_mount_keeps_a_repeated_prefix` | Every handler-id assertion. |
| `router::test_parent_parameter_routes_sit_beside_a_mount` | The parameter and `MethodNotAllowed` assertions. |
| `router::test_trailing_slashes_fold_onto_the_route_without_them` and `router::test_trailing_slash_fold_keeps_mount_precedence` | Every handler-id and parameter assertion on folded paths. |
| Every test that calls `assert_routes` | Every row, through `resolve_method` alone. |
| `dispatcher::tests::mount_route_registration_includes_options_and_head` | Seven methods match both mounts. |
| `routing::tests::resolve_method_distinguishes_miss_and_wrong_method` | Unchanged. |

## Verification

```bash
source .tmp/bench-env.sh
(cd src/rs && cargo clippy -q -p vertebra-http --all-targets --features tls,compression -- -D warnings)
(
  py_home="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
  py_site="$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
  py_lib="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')"
  export PYTHONHOME="$py_home" PYTHONPATH="$PWD/src/py:$py_site" LD_LIBRARY_PATH="$py_lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
  cd src/rs \
    && cargo test -q -p vertebra-http --features tls,compression --test it -- router:: \
    && cargo test -q -p vertebra-http --features tls,compression --lib -- routing:: mount_route_registration \
    && cargo bench -p vertebra-http --bench server_throughput -- --test
)
```

No artifact is rebuilt.

## Acceptance Criteria

- Every Verification command passes, and the bench run prints `Success` for both `router/resolve_method_*` ids.
- `Router` exposes one lookup, `resolve_method`.

[^http-routing]: repo:src/rs/vertebra-http/src/routing.rs::Router
[^http-router-it]: repo:src/rs/vertebra-http/tests/it/router.rs
[^http-dispatch-tests]: repo:src/rs/vertebra-http/src/dispatcher/tests.rs
[^http-throughput-bench]: repo:src/rs/vertebra-http/benches/server_throughput.rs
