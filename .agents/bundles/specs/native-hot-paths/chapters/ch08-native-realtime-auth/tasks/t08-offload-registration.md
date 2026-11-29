---
type: Task
id: native-hot-paths:ch08:t08
chapter_id: ch08-native-realtime-auth
title: Offload plan registration
description: Write realtime_mounts into the offload JSON from the LiveStateTicketMount instances an App mounts.
status: draft
state: completed
priority: high
verification_strategy: unit
worksheet_format: compact
depends_on: ["native-hot-paths:ch08:t07"]
read_set:
  - src/py/vertebra/cli/plugin_registry.py
  - src/py/vertebra/server/_realtime.py
  - src/py/vertebra/framework/realtime_auth.py
  - src/py/tests/unit/framework/test_cross_origin_isolation.py
files:
  - src/py/vertebra/cli/plugin_registry.py
tests:
  - src/py/tests/unit/cli/test_realtime_offload.py
estimated_loc: 90
plan_revision: 1
plan_commit: null
commit: 3dac329b
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch08-native-realtime-auth/spec.md
    title: Chapter spec, sections 2.2 and 2.10
tags: [realtime, cli, configuration, python]
---
# Offload plan registration

## Objective & Scope Boundary

`vtb run` and `vtb dev` hand the ingress one `realtime_mounts` entry per mounted `LiveStateTicketMount`, with no user configuration. [^chapter-spec]

In scope: `cli/plugin_registry.py`. Out of scope: the Rust parser (t05) and the mount method (t07).

## Bounded Read Manifest

- `plugin_registry.py`: the `server_lifespan` body that computes `offload_json`, `_attach_frontend_policy`, `_extract_offload_config_json`.
- `_realtime.py`: `collect_realtime_mounts`.
- `test_cross_origin_isolation.py`: `test_app_lifespan_preserves_existing_offload_settings`, the model for the new test.

## Contracts & Edge Cases

```python
def _attach_realtime_mounts(app: App, raw: str | None) -> str | None: ...
```

- It calls `collect_realtime_mounts(app.mounts)`. With no mount it returns `raw` unchanged, including `None`.
- Otherwise it decodes `raw` with `decode_json` (an empty object when `raw` is `None`), sets `config["realtime_mounts"] = [mount.ingress_config(prefix) for prefix, mount in found]`, and returns `encode_json(config)`.
- A non-object `raw` raises the same `ValueError` message `_attach_frontend_policy` uses.
- The lifespan calls it right after `_attach_frontend_policy`, inside the same `isinstance(resolved_app, App)` branch.
- Two mounts that normalize to the same prefix raise `ValueError` naming the prefix.
- Lazy import-string mounts are skipped by `collect_realtime_mounts`; a `LiveStateTicketMount` must be mounted as an object. The docs task states this.
- JSON goes through `vertebra.utils.serializers`. No inline `#` comments.

## Test Matrix

| Test | Asserts |
| --- | --- |
| `test_lifespan_adds_realtime_mounts` | `VERTEBRA_OFFLOAD_CONFIG` inside the lifespan holds one entry with the prefix, audience, origins, protocols ending in `vertebra.livestate.v1`, `recheck_ms`, `max_pending`, and both credential flags |
| `test_lifespan_preserves_existing_offload_keys` | A pre-set `cors` key and the `cross_origin_isolation` key survive |
| `test_app_without_realtime_mount_leaves_offload_untouched` | Output equals input, byte for byte |
| `test_nested_app_mount_prefix_is_joined` | `/api` + `/live` gives `/api/live` |
| `test_duplicate_prefix_raises` | `ValueError` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/cli/test_realtime_offload.py src/py/tests/unit/framework/test_cross_origin_isolation.py -q
uv run --no-sync ruff check src/py/vertebra/cli/plugin_registry.py
uv run --no-sync mypy src/py/vertebra/cli/plugin_registry.py
```

## Acceptance Criteria

- All five tests pass.
- `test_lifespan_adds_realtime_mounts` asserts the entry's key set equals the nine field names of `RealtimeMountConfig` in chapter spec section 2.2, so the Python writer and the Rust parser cannot drift.
- An app with no realtime mount sees no change in startup output or timing.

## Notes & Discoveries

- Done: `_attach_realtime_mounts` in `cli/plugin_registry.py`, called after `_attach_frontend_policy`. The duplicate check runs on the prefixes `collect_realtime_mounts` returns, before the JSON is decoded.
- Verified: `uv run --no-sync pytest src/py/tests/unit/cli/test_realtime_offload.py src/py/tests/unit/framework/test_cross_origin_isolation.py -q` (16 passed); ruff and mypy clean.

[^chapter-spec]: [Chapter spec](../spec.md), sections 2.2 and 2.10.
