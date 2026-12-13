---
type: Task
id: "ch01:t20"
chapter_id: ch01-wire-routing-discovery
title: "Remove the last references to the deleted Python route matcher from tests and server knowledge"
description: "Drop the vertebra.server._route_matcher import and its five struct rows from test_dispatch_handler_spec.py, and rewrite the mounted-app knowledge chapter and its source entry around the native Router, so the unit suite collects and the review setup validator passes."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: static_validation
depends_on:
  - "ch01:t19"
read_set:
  - "src/py/tests/unit/server/test_dispatch_handler_spec.py:58-87"
  - "src/py/tests/unit/server/test_dispatch_handler_spec.py:958-998"
  - "src/py/vertebra/server/_vertebra_mount.py:42-104"
  - "src/py/vertebra/server/_vertebra_mount.py:188-269"
  - "src/rs/vertebra-py/src/router.rs::PyRouter"
  - "src/rs/vertebra-core/src/router.rs:1046-1122"
  - ".agents/bundles/knowledge/domains/server/mounted-vertebra-apps.md:1-35"
  - ".agents/bundles/knowledge/domains/server/mounted-vertebra-apps.md:55-68"
  - ".agents/bundles/knowledge/domains/server/mounted-vertebra-apps.md:90-96"
files:
  - .agents/bundles/knowledge/domains/server/mounted-vertebra-apps.md
tests:
  - src/py/tests/unit/server/test_dispatch_handler_spec.py
  - src/py/tests/unit/tools/test_review_setup.py
estimated_loc: 45
plan_revision: 4
plan_commit: ea74084
state_revision: 1
claimed_by: null
claimed_at: null
commit: adc70241
sources:
  - id: mount-runner
    resource: "repo:src/py/vertebra/server/_vertebra_mount.py::MountedAppRunner"
    title: "Mounted Vertebra app runner on the native Router"
  - id: py-router
    resource: "repo:src/rs/vertebra-py/src/router.rs::PyRouter"
    title: "PyO3 binding for the native matchit router"
tags:
  - tests
  - knowledge
  - routing
---

## Objective & Scope Boundary

`src/py/vertebra/server/_route_matcher.py` is deleted, and `MountedAppRunner` and the test clients resolve routes through `vertebra._vertebra.Router`[^mount-runner][^py-router]. Two references to the deleted module remain and fail checks:

- `src/py/tests/unit/server/test_dispatch_handler_spec.py:77-83` imports `DiscoveryMatch`, `MethodNotAllowedMatch`, `NotFoundMatch`, `_CatchAllEdge`, and `_RouteEntry` from it, so the module fails collection.
- `.agents/bundles/knowledge/domains/server/mounted-vertebra-apps.md:31` lists `repo:src/py/vertebra/server/_route_matcher.py::RouteMatcher` as a source, so `python -m tools.scripts.review_setup validate` reports an error and `test_real_repo_review_setup_passes` and `test_real_repo_bundles_and_privacy_pass` fail.

Out of scope: the remaining knowledge chapters that describe finished-chapter behavior (`ch08-annotations-docs-verification` curates them) and any production source file.

## Bounded Read Manifest

- `src/py/tests/unit/server/test_dispatch_handler_spec.py:58-87` and `:958-998` — the import block and `test_server_struct_gc_configuration` parameter rows.
- `src/py/vertebra/server/_vertebra_mount.py:42-104` and `:188-269` — `_NativeRouter`, `MountedAppRunner.__init__`, `handle`, `_dispatch_endpoint`.
- `src/rs/vertebra-py/src/router.rs::PyRouter` and `src/rs/vertebra-core/src/router.rs:1046-1122` — `resolve` outcomes and the parent-route, `ANY`, mount order.
- `.agents/bundles/knowledge/domains/server/mounted-vertebra-apps.md` at the listed ranges.

## Contracts & Edge Cases

1. **`src/py/tests/unit/server/test_dispatch_handler_spec.py`**:
   - Delete the `from vertebra.server._route_matcher import (...)` block.
   - In `test_server_struct_gc_configuration`, delete the five rows `route_entry`, `catch_all_edge`, `discovery_match_acyclic`, `method_not_allowed_match_acyclic`, and `not_found_match_acyclic`. Add no replacement rows; the structs are gone.
2. **`.agents/bundles/knowledge/domains/server/mounted-vertebra-apps.md`**, present tense, same heading layout:
   - Frontmatter `description`: replace "the shared RouteMatcher" with "the native `Router`".
   - `sources:` entry `matcher`: set `resource: repo:src/rs/vertebra-py/src/router.rs::PyRouter` and a title naming the PyO3 binding for the native `matchit` router shared by the worker and the test clients. Update the matching `[^matcher]:` line at the end of the file to the same path and wording.
   - Line 59: `MountedAppRunner.handle` strips the prefix (by segment count for a parameterized prefix), resolves the rest with `Router.resolve(method, path)`, and rebuilds the request with `Request.from_parts(..., http_version=request.http_version)`. Keep the sentence about what the rebuilt request keeps.
   - Line 61: replace the segment-trie description with what `Router.resolve` returns: a `RouteMatchResult` whose `kind` is `found`, `method_not_allowed`, or `not_found`, with `handler_id`, `is_mount`, `mount_index`, `matched_prefix_len`, `params`, and `allowed_methods`; exact-method routes beat `ANY`; the router is built once in `MountedAppRunner.__init__` from `app.handler_index` and the child mounts; discovery documents are looked up on the mounted app per request in `_find_discovery_document` for `GET`, `HEAD`, and `OPTIONS`.
   - Line 62: the rule that a route beats a child mount unless it is a catch-all whose fixed part has no more segments than the child's relative prefix lives in `Router::settle` in `src/rs/vertebra-core/src/router.rs`, shared by the ingress, the runner, and the test clients. Remove the mention of `mount_takes_precedence` and `_route_matcher.py`.
   - Line 66: replace "a `RouteMatcher` lookup" with "a native `Router` lookup".
   - Leave every other statement and footnote reference unchanged.

## Test Matrix

- `src/py/tests/unit/server/test_dispatch_handler_spec.py` collects and passes with the five rows removed.
- `src/py/tests/unit/tools/test_review_setup.py::test_real_repo_review_setup_passes` and `::test_real_repo_bundles_and_privacy_pass` pass with no test edit.

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/server/test_dispatch_handler_spec.py
uv run --no-sync ruff format --check src/py/tests/unit/server/test_dispatch_handler_spec.py
uv run --no-sync pytest src/py/tests/unit/server/test_dispatch_handler_spec.py src/py/tests/unit/tools/test_review_setup.py -q --tb=short
uv run --no-sync python -m tools.scripts.review_setup validate
```

## Acceptance Criteria

- No file under `src/py/tests/` or `.agents/bundles/knowledge/domains/server/mounted-vertebra-apps.md` names `_route_matcher` or `RouteMatcher`.
- `python -m tools.scripts.review_setup validate` exits `0`.
- All commands above exit `0`.
