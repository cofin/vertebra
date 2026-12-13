---
type: Task
id: "ch01:t21"
chapter_id: ch01-wire-routing-discovery
title: "Flatten a mounted Vertebra app only when no parent route or sibling mount reaches its prefix"
description: "Make Vertebra.ingress_route_table flatten a mounted Vertebra app into native routes only when its prefix is out of reach of every route, WebSocket route, and sibling mount of the app that mounts it, and serve every other mount through its fallback mount entry, so vertebra-server starts and answers like SyncTestClient when a mount shares a prefix with parent routes."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch01:t19"
read_set:
  - "src/py/vertebra/framework/_app.py:123-208"
  - "src/py/vertebra/framework/_app.py:615-712"
  - "src/py/vertebra/framework/_app.py::mount"
  - "src/rs/vertebra-core/src/router.rs:673-717"
  - "src/rs/vertebra-core/src/router.rs:1046-1122"
  - "src/rs/vertebra-http/src/main.rs:236-280"
  - "src/py/tests/unit/server/test_discovery_documents.py:524-724"
  - "src/py/tests/integration/server/test_server_nested_vertebra.py:412-517"
  - ".agents/bundles/knowledge/domains/server/server-runtime-limitations.md:160-166"
files:
  - src/py/vertebra/framework/_app.py
  - .agents/bundles/knowledge/domains/server/server-runtime-limitations.md
tests:
  - src/py/tests/integration/server/test_server_root_regressions.py
  - src/py/tests/integration/server/test_server_nested_vertebra.py
  - src/py/tests/unit/server/test_discovery_documents.py
estimated_loc: 230
plan_revision: 4
plan_commit: ea74084
state_revision: 1
claimed_by: null
claimed_at: null
commit: 67bd21a8
sources:
  - id: app-ingress-table
    resource: "repo:src/py/vertebra/framework/_app.py::ingress_route_table"
    title: "Flattened ingress route table builder"
  - id: core-router
    resource: "repo:src/rs/vertebra-core/src/router.rs::Router"
    title: "Native matchit router with parent-route and mount resolution"
  - id: server-main
    resource: "repo:src/rs/vertebra-http/src/main.rs"
    title: "vertebra-server route and mount registration"
tags:
  - routing
  - mounts
  - flattened-routes
  - python
---

## Objective & Scope Boundary

`Vertebra.ingress_route_table()` flattens every eagerly mounted `Vertebra` app into the root route list[^app-ingress-table]. `vertebra-server` inserts that list into one `matchit` tree per method, where the native `Router` treats every entry as a parent route and resolves parent routes ahead of mounts[^core-router][^server-main]. Two results follow when a parent route can match a path inside a mount's prefix:

- Startup aborts. A root-mounted child route `/{rest:path}` beside a parent `/{slug}` fails `Router::from_table` with `Conflict { with: "/{slug}" }` (`test_mount_and_parent_routes_share_a_prefix`).
- Precedence changes. A flattened static child route outranks a parent parameter route in `matchit`, and a less specific mount's flattened catch-all takes paths that belong to a more specific sibling mount.

This task flattens a mounted `Vertebra` app only when its prefix is isolated: no HTTP route, WebSocket route, or sibling mount of the app that mounts it can reach the prefix. Every other mount keeps its fallback mount entry: the native `Router` resolves parent routes ahead of the mount per method, and `MountedAppRunner` serves the mounted app.

Out of scope: `src/rs/vertebra-core/src/router.rs`, `src/rs/vertebra-http/src/main.rs`, `src/py/vertebra/server/_dispatch.py::compile_flattened_mount_spec`, and `src/py/vertebra/server/worker.py`, which consume the table unchanged.

## Bounded Read Manifest

- `src/py/vertebra/framework/_app.py:123-208` — `MountAncestor`, `FlattenedMountRoute`, `_normalize_mount_prefix`, `_join_mount_prefix`, `_join_route_path`.
- `src/py/vertebra/framework/_app.py:615-712` — `ingress_route_table`, `_allocate_flat_id`, `_flatten_vertebra`.
- `src/py/vertebra/framework/_app.py::mount` — stores `(norm_prefix, target, protocol)` in `self._mounts`; a root mount stores `""`.
- `src/rs/vertebra-core/src/router.rs:673-717` — `RouteTable.insert_with_id` keeps the first `(method, path)` entry; `insert_mount_prefix_indexed`.
- `src/rs/vertebra-core/src/router.rs:1046-1122` — `resolve_collapsed`, `resolve_folded`, `settle`: parent route first, then the most specific mount.
- `src/rs/vertebra-http/src/main.rs:236-280` — reads `ingress_route_table()` and registers routes and fallback mounts.
- `src/py/tests/unit/server/test_discovery_documents.py:524-724` — existing `ingress_route_table` tests.
- `src/py/tests/integration/server/test_server_nested_vertebra.py:412-517` — `_SHARED_PREFIX_APP_MODULE` and `test_mount_and_parent_routes_share_a_prefix`.

## Contracts & Edge Cases

All new helpers are private `@staticmethod` members of `Vertebra` in `src/py/vertebra/framework/_app.py`. Write zero inline `#` comments.

1. **`Vertebra._path_segments(path: str) -> tuple[str, ...]`**: return the non-empty `/`-separated segments of a route path or mount prefix. `"/"` and `""` return `()`.
2. **`Vertebra._route_reaches_mount(route_path: str, mount_prefix: str) -> bool`**: return `True` when a route template can match the mount prefix or a path below it, or holds a parameter at a position where the prefix also holds one. Walk the mount segments in order with the route segment at the same index:
   - When the route has no segment at that index, return whether an earlier index held a parameter in both the route and the prefix.
   - A route segment `{name:path}` (converter `path`, read with `segment[1:-1].partition(":")[2].strip() == "path"`) returns `True`.
   - A segment is a parameter when it starts with `{`. When both are parameters, record the shared parameter position and continue. When exactly one is a parameter, continue.
   - Two literal segments that differ return `False`.
   - After the last mount segment, return `True`.
3. **`Vertebra._mount_prefixes_overlap(first: str, second: str) -> bool`**: compare the two prefixes segment by segment over the shorter length. Return `False` when two literal segments at one index differ, else `True`. A root prefix `""` overlaps every prefix.
4. **`Vertebra._mount_is_isolated(owner: Vertebra, mount_index: int, prefix: str) -> bool`**: return `False` when any `info.path` in `owner._handler_index.values()` or any `route.path` in `owner._websocket_routes` satisfies `_route_reaches_mount(path, prefix)`, or when any other entry in `owner._mounts` (index differs from `mount_index`, any target type) has a prefix that satisfies `_mount_prefixes_overlap(_normalize_mount_prefix(other_prefix), prefix)`. Otherwise return `True`.
5. **`Vertebra._check_mount_cycles(self, seen: frozenset[int]) -> None`**: walk every `Vertebra` target in `self._mounts` depth first and raise `ValueError("cyclic Vertebra mount detected")` when a target's `id()` is already in `seen | {id(self)}`. `ingress_route_table` calls `self._check_mount_cycles(frozenset())` before building the table, so a cycle raises whether or not its mounts are isolated. Remove the `seen_app_ids` parameter and the cycle check from `_flatten_vertebra`.
6. **`ingress_route_table`**:
   - Root loop: for each `(prefix, target, _protocol)` at `mount_idx`, flatten only when `isinstance(target, Vertebra)` and `Vertebra._mount_is_isolated(self, mount_idx, _normalize_mount_prefix(prefix))`. When `_flatten_vertebra` reports that a fallback is needed, also append `(prefix, mount_idx)`. For every other mount, append `(prefix, mount_idx)` and add no flattened route.
   - Nested loop inside `_flatten_vertebra`: enumerate `child_app._mounts`; recurse only when the nested target is a `Vertebra` and `Vertebra._mount_is_isolated(child_app, nested_idx, norm_nested)`. Every other nested mount sets `needs_fallback = True` and adds no flattened route.
   - Rewrite the docstring: flattening applies to isolated mounts; a mount that a parent route, parent WebSocket route, or sibling mount can reach keeps a fallback mount entry and no flattened routes; the return shape and the `ValueError` cases are unchanged.
7. **Knowledge**: replace the "Flattened mounted `Vertebra` route conflicts" bullet at `.agents/bundles/knowledge/domains/server/server-runtime-limitations.md:164` with the standing limitation: a mounted `Vertebra` app whose prefix a parent route, parent WebSocket route, or sibling mount can reach is served through the mount dispatcher and gets no flattened native routes; a parent catch-all route or a root mount beside parent routes therefore keeps every mount on the dispatcher. Keep the existing footnote references on that bullet.

Edge cases the rule covers:

- Parent `GET /admin` with a mount at `/admin`: reached (equal length), fallback only.
- Parent `GET /{slug}` with a mount at `/admin`: reached, fallback only. With a mount at `/admin/api`: the route is shorter and shares no parameter position, so the mount is flattened.
- Parent `GET /{slug}` with a mount at `/{tenant}/api`: shared parameter position, fallback only.
- Parent `GET /{rest:path}` or `GET /admin/{rest:path}` with a mount at `/admin`: reached, fallback only.
- Root mount `""` beside any parent route: reached, fallback only. Root mount on an app with no routes, WebSocket routes, or other mounts: flattened.
- Sibling mounts `/admin` and `""`: overlap, both fallback only. Sibling mounts `/sub` and `/zip`: no overlap.
- Child `C` flattened at `/api` with a route `/{x}` and a nested `Vertebra` mount at `/v2`: the nested mount is not flattened and `C` keeps its fallback entry.

Only unconstrained prefixes may flatten. Constrained converters need the native mount matcher because route insertion erases the converter. Assert the normalized parent path in the shared-prefix integration test.

Verify that publication updates the ingress for both topologies, including unmounted root paths. A withdrawal visits every mounted prefix. A separate unmounted app never publishes into this server.

## Test Matrix

Add to `src/py/tests/unit/server/test_discovery_documents.py`, using `@pytest.mark.parametrize` with `pytest.param(..., id=...)`:

- `test_ingress_route_table_keeps_reachable_mounts_on_fallback`: cases `parent-exact` (`/admin` vs mount `/admin`), `parent-param` (`/{slug}` vs `/admin`), `parent-catch-all` (`/{rest:path}` vs `/api`), `parent-deeper` (`/admin/{item_id}/edit` vs `/admin`), `root-mount` (`/health` vs `/`), `shared-param-position` (`/{slug}` vs `/{tenant}/api`), and `parent-websocket` (WebSocket route `/admin/ws` vs `/admin`). Each asserts `flattened == {}`, `mounts == [(stored_prefix, 0)]`, and that `routes` holds only the parent's routes.
- `test_ingress_route_table_flattens_isolated_mounts`: cases `shorter-literal-parent` (`/admin` vs mount `/admin/api`), `shorter-param-parent` (`/{slug}` vs `/admin/api`), and `root-mount-without-parent-routes` (no parent routes, mount `/`). Each asserts `mounts == []` and one flattened entry with the joined `full_path`.
- `test_ingress_route_table_keeps_overlapping_sibling_mounts_on_fallback`: mounts `/admin` and `/` on a root without routes give `flattened == {}` and `mounts == [("/admin", 0), ("", 1)]`.
- `test_ingress_route_table_keeps_reachable_nested_mount_on_fallback`: child at `/api` with route `/{x}` and nested child at `/v2` with route `/ping` gives `mounts == [("/api", 0)]`, a flattened `/api/{x}`, and no flattened `/api/v2/ping`.
- Extend `test_ingress_route_table_rejects_cyclic_mounts` with a `cycle-behind-reachable-mount` case: `app_a` has `GET /b`, mounts `app_b` at `/b`, and `app_b` mounts `app_a` at `/a`; `ingress_route_table()` raises `ValueError`.
- The nested, low-ID and fallback tests pass. Parameterized prefixes retain the same converter checks in both dispatch modes.

`src/py/tests/integration/server/test_server_nested_vertebra.py::test_mount_and_parent_routes_share_a_prefix` passes, and `test_nested_vertebra_http[embedded]`, `test_nested_vertebra_http[shm]`, and `test_mount_shadows_parent_catch_all_at_its_prefix` keep passing. Only the Python table changes, so the `vertebra-server` binary needs no rebuild.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/_app.py src/py/tests/unit/server/test_discovery_documents.py
uv run --no-sync ruff format --check src/py/vertebra/framework/_app.py src/py/tests/unit/server/test_discovery_documents.py
uv run --no-sync mypy src/py/vertebra/framework/_app.py
uv run --no-sync pytest src/py/tests/unit/server/test_discovery_documents.py src/py/tests/unit/server/test_dispatch.py src/py/tests/unit/server/test_worker.py src/py/tests/unit/server/test_vertebra_mount.py -q --tb=short
env -u HTTP_PROXY -u HTTPS_PROXY -u http_proxy -u https_proxy NO_PROXY=127.0.0.1,localhost uv run --no-sync pytest src/py/tests/integration/server/test_server_nested_vertebra.py src/py/tests/integration/server/test_server_trailing_slash.py -q --tb=short
```

## Acceptance Criteria

- `ingress_route_table()` returns flattened routes only for mounts that `_mount_is_isolated` accepts, at the root and at every nested level, and returns a fallback mount entry for every other mount.
- A cyclic `Vertebra` mount graph raises `ValueError("cyclic Vertebra mount detected")` whether or not the mounts involved are isolated.
- Every test in `test_server_nested_vertebra.py` and `test_server_trailing_slash.py` passes, including `test_mount_and_parent_routes_share_a_prefix`.
- `server-runtime-limitations.md` states the dispatcher fallback for reachable mounts in present tense.
- All ruff, mypy, and pytest commands above exit `0`.
