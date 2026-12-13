---
type: Task
id: "ch08:t43"
chapter_id: ch08-annotations-docs-verification
title: "Verify #352/#353 test stability and audit remaining OKF sources via make review-check"
description: "Run repeated and parallel (-n auto --dist loadscope) stability checks on #352 and #353 test suites (server mounts, WebSockets, discovery, response content types, and free-threaded paths), fix any flakiness uncovered, and audit/repair all remaining stale sources[].resource, links, and areas.toml shard globs across .agents/bundles/knowledge via make review-check and bb validate --okf --strict."
worksheet_format: full
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch08:t30"
  - "ch08:t33"
  - "ch08:t34"
  - "ch08:t35"
  - "ch08:t36"
  - "ch08:t37"
  - "ch08:t38"
  - "ch08:t39"
  - "ch08:t40"
  - "ch08:t41"
read_set:
  - "src/py/tests/integration/server/test_server_nested_vertebra.py:1-60"
  - "src/py/tests/unit/framework/test_response_content_type.py:1-60"
  - ".agents/skills/review-core/references/areas.toml:54-180"
  - "src/py/tests/unit/tools/test_review_setup.py:655-675"
files:
  - .agents/bundles/knowledge
  - .agents/skills/review-core/references/areas.toml
  - src/rs/vertebra-http/src/response/mod.rs
tests:
  - src/py/tests/integration/db/test_duckdb_native.py
  - src/py/tests/unit/db/adapters/postgres/test_copy.py
  - src/py/tests/integration/server/test_server_nested_vertebra.py
  - src/py/tests/unit/framework/test_response_content_type.py
  - src/py/tests/unit/tools/test_review_setup.py
estimated_loc: 150
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: eb00bd21
sources:
  - id: nested-server-tests
    resource: "repo:src/py/tests/integration/server/test_server_nested_vertebra.py"
    title: "Mounted Vertebra server integration test suite"
  - id: content-type-tests
    resource: "repo:src/py/tests/unit/framework/test_response_content_type.py"
    title: "Response content-type unit test suite"
  - id: review-areas
    resource: "repo:.agents/skills/review-core/references/areas.toml"
    title: "Review capability area ownership and policy manifest"
tags:
  - stability
  - regression
  - okf-docs
  - review-check
---

# ch08:t43 — Verify `#352`/`#353` Test Stability and Audit Remaining OKF `sources` via `make review-check`

## Objective & Scope Boundary

Complete two convergence checks before the final release run:

1. Verify `#352` and `#353` tests pass consistently with zero flakiness across 3 consecutive sequential runs and parallel `pytest -n auto --dist loadscope` execution (matching CI), repairing any timing, socket-cleanup, shared-memory-name, or ordering defect uncovered[^nested-server-tests][^content-type-tests].
2. Run `make review-check` across the entire repository and repair any remaining broken `sources[].resource` URIs, relative links, or orphan source file mappings in `.agents/bundles/knowledge/**` and `.agents/skills/review-core/references/areas.toml` left after `ch05`/`ch06` file deletions and package splits[^review-areas].

## Bounded Read Manifest

- `src/py/tests/integration/server/test_server_nested_vertebra.py:1-60` — integration server fixture setup and mount tests.
- `src/py/tests/unit/framework/test_response_content_type.py:1-60` — response media-type test suite.
- `.agents/skills/review-core/references/areas.toml:54-180` — source-file area ownership globs (`runtime-ipc` `rings` shard `channel.rs` and `http-ingress` `ingress-and-dispatch` shard `assets.rs`, `config.rs`, `response.rs`) and OKF bundle policy.
- `src/py/tests/unit/tools/test_review_setup.py:655-675` — `test_real_repo_review_setup_passes` and `test_real_repo_bundles_and_privacy_pass`.

## Symbol & Signature Contracts

- **`#352` and `#353` Stability Protocol**:
  - Include `test_duckdb_native_arrow_shm_batches_and_bulk_load` (#352) and `test_async_copy_cancelled_aclose_and_unawaited_bad_write_sync_with_client_close` (#353) in every pass.
  - Execute 3 consecutive runs (sequential plus `-n auto --dist loadscope`) of:
    - `src/py/tests/integration/server/`
    - `src/py/tests/unit/server/`
    - `src/py/tests/unit/framework/test_response_content_type.py`
    - `src/py/tests/unit/testing/`
  - If any test flakes or fails intermittently, fix the root cause (replacing sleeps with explicit readiness barriers, ensuring unique SHM/temp names, or fixing teardown ordering) and re-run 3 consecutive clean passes.
- **Repository-Wide OKF & `areas.toml` Audit**:
  - Update `.agents/skills/review-core/references/areas.toml` shard globs for `ch06` Rust monolith splits: `src/rs/vertebra-core/src/channel.rs` -> `src/rs/vertebra-core/src/channel/**` (`runtime-ipc:rings`), and `src/rs/vertebra-http/src/{assets,config,response}.rs` -> `src/rs/vertebra-http/src/{assets,config,response}/**` (`http-ingress:ingress-and-dispatch`), ensuring every newly created package path from `ch05`/`ch06`/`ch07` maps cleanly under an area shard.
  - Repair every remaining moved or deleted `sources[].resource` URI and relative link across the 20 remaining `.agents/bundles/knowledge/**` chapters untouched by `t34`–`t41`, stamping `verified[0].at >= generated.at` on every edited file:
    - `architecture/http/batching-dispatch-and-backpressure.md` (`response.rs`)
    - `architecture/runtime/platform-and-lifecycle.md` (`_responses.py`, `worker.py`, `response.rs`)
    - `architecture/runtime/shm-supervision-and-recovery.md` (`channel.rs`)
    - `architecture/runtime/topologies-and-embedding.md` (`worker.py`, `config.rs`, `transport.rs`)
    - `architecture/worker/asgi-and-wsgi-runners.md` (`_responses.py`, `worker.py`)
    - `decisions/adr-001-dual-topology-embedded-and-shm-runtime.md` (`bridge.rs`, `config.rs`)
    - `domains/agent/a2ui-aistudio-and-gemini-live.md` (`mcp/registry.py`)
    - `domains/agent/mcp-limitations.md` (`mcp/oauth_proxy.py`)
    - `domains/data/broker-and-shm-leases.md` (`broker/lease.rs`)
    - `domains/data/sqlite-limitations.md` (`queues/service.py`)
    - `domains/extensions/alchemy-limitations.md` (`broker/cache.rs`)
    - `domains/framework/subdomains.md` (`security/plugin.py`, `_token_endpoints.py`)
    - `domains/http/server-and-dispatch.md` (`assets.rs`, `config.rs`, `response.rs`)
    - `domains/ipc/transport-and-rings.md` (`bridge.rs`, `broker/lease.rs`, `channel.rs`, `transport.rs`)
    - `domains/server/dispatch-and-runtime-logging-limitations.md` (`_responses.py`, `worker.py`, `config.rs`)
    - `domains/storage/object-storage-limitations.md` (`storage/_store.py`)
    - `domains/telemetry/logging-limitations.md` (`framework/_app.py`)
    - `gotchas/shm-and-cross-platform-ipc.md` (`bridge.rs`, `channel.rs`)
    - `patterns/rust/lock-free-shm-and-sharding.md` (`bridge.rs`, `channel.rs`)
    - `testing/polyglot-test-matrix.md` (`testing/_client.py`, `mcp/registry.py`)
  - Run full repo-wide `make review-check` and full unfiltered `uv run --no-sync pytest src/py/tests/unit/tools/test_review_setup.py -q --tb=short` (including `test_real_repo_review_setup_passes` and `test_real_repo_bundles_and_privacy_pass`).
  - Confirm `bb validate --okf --strict --workspace . --json` reports `"valid": true` with zero `BUNDLE_*` errors and zero `I204` (`lost_trust_concepts`) findings.

## Edge Cases & Error Semantics

- Do not weaken assertions, raise arbitrary timeouts, or mark `#352`/`#353` tests `xfail`/`skip` (`TEST-08`, `TEST-09`).
- Ensure `make review-check` validates both `validate` and `route --base origin/main` with zero errors.

## Public-Seam Test Blueprint

- 3 consecutive runs of server integration + unit + testing + content-type suites under both serial and `-n auto --dist loadscope` execution.
- `test_real_repo_review_setup_passes` and `test_real_repo_bundles_and_privacy_pass` in `src/py/tests/unit/tools/test_review_setup.py`.

## Verification

```bash
for i in 1 2 3; do
  uv run --no-sync pytest -n auto --dist loadscope src/py/tests/integration/server src/py/tests/unit/server src/py/tests/unit/framework/test_response_content_type.py src/py/tests/unit/testing -q --tb=short || exit 1
done
make review-check
uv run --no-sync pytest src/py/tests/unit/tools/test_review_setup.py -q --tb=short
bb validate --okf --strict --workspace . --json
```

## Acceptance Criteria

- [x] `#352` and `#353` target suites pass 3 consecutive parallel (`-n auto --dist loadscope`) runs with zero failures or flakiness.
- [x] `make review-check`, full unfiltered `test_review_setup.py`, and `bb validate --okf --strict --workspace . --json` (zero `I204` `lost_trust_concepts`) pass with zero findings across the entire repository.

## Notes & Discoveries

- Record the exact test counts and any `#352`/`#353` issue-specific test targets confirmed via `gh issue view 352 353` during execution.
