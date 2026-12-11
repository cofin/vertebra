---
type: Task
id: "spa-build-config:ch03:t01"
chapter_id: ch03-worker-entries
title: ManifestEntry.target and AssetManifest.worker_paths
description: Add an optional target field to ManifestEntry and an AssetManifest.worker_paths(prefix) query that returns dedicated worker URL paths for CrossOriginIsolationPolicy.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: []
read_set:
  - .agents/bundles/specs/spa-build-config/spec.md
  - .agents/bundles/specs/spa-build-config/chapters/ch03-worker-entries/spec.md
  - src/py/vertebra/build/_assets.py
  - src/py/vertebra/framework/_config.py
  - src/py/tests/unit/build/test_assets.py
files:
  - src/py/vertebra/build/_assets.py
tests:
  - src/py/tests/unit/build/test_assets.py
estimated_loc: 110
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: c3de1a84464d2c2caf7b29d95ded89bd6b29481c
last_verified_at: "2026-12-11T01:34:11Z"
last_verified_commit: c3de1a84464d2c2caf7b29d95ded89bd6b29481c
verification_evidence: "ruff check/format + mypy + pyright _assets.py clean; pytest test_assets.py 36 passed; vertebra.build._config not loaded by _assets import"
sources:
  - id: manifest-entry
    resource: repo:src/py/vertebra/build/_assets.py::ManifestEntry
    title: "Single manifest.json entry"
  - id: manifest
    resource: repo:src/py/vertebra/build/_assets.py::AssetManifest
    title: "Asset manifest parser"
  - id: isolation-py
    resource: repo:src/py/vertebra/framework/_config.py::CrossOriginIsolationPolicy
    title: "Cross-origin isolation policy value object"
  - id: assets-tests
    resource: repo:src/py/tests/unit/build/test_assets.py::test_static_manifest_exposes_hashed_wasm_and_copies_public_worker
    title: "Existing static manifest test"
tags: [build, manifest, workers, isolation, api]
---

## Objective & Scope Boundary

Add the public `ManifestEntry.target`[^manifest-entry] field and the `AssetManifest.worker_paths`[^manifest] method defined in the root spec section 2.4.
Out of scope: setting `target` during export (t02) and docs (t03).
`t02` can start once this task's type change lands.

## Bounded Read Manifest

- `src/py/vertebra/build/_assets.py`: `ManifestEntry`, `AssetManifest.from_bytes`, `from_dict`, `from_file`, `resolve_entry`.
- `src/py/vertebra/framework/_config.py`: `CrossOriginIsolationPolicy`[^isolation-py] and `_isolation_path` (read only).
- `src/py/tests/unit/build/test_assets.py`[^assets-tests].

## Symbol & Signature Contracts

- `type ManifestTarget = Literal["worker", "service-worker"]` is declared in `_assets.py` and added to its `__all__`.
- `ManifestEntry.target: ManifestTarget | None = None` comes last among the fields. Its docstring is `"""Configured target of a standalone worker or service-worker bundle; ``None`` for browser graph chunks."""`.
- `_assets.py` gains no import of `vertebra.build._config`, so runtime framework modules that import it stay free of build configuration code.
- `AssetManifest.worker_paths(self, prefix: str) -> tuple[str, ...]` uses the Google docstring from the root spec section 2.4.
- Implementation: validate `prefix`, set `base = prefix if prefix.endswith("/") else f"{prefix}/"`, then return the sorted `f"{base}{entry.file}"` values for entries with `target == "worker"`.
- Leave `rename` unchanged, so the field encodes as `target`.

## Edge Cases & Error Semantics

| Input | Result |
| --- | --- |
| `"/lab/"` or `"/lab"` | Same tuple |
| `"/"` | `("/calc.worker-<hash>.js", ...)` |
| `""`, `"lab/"`, `"/lab?x"`, `"/lab#a"`, `"\\lab"` | `ValueError` naming the prefix |
| Manifest without workers, or a decoded Vite manifest | `()` |
| An entry with `target="service-worker"` | Excluded |

## Public-Seam Test Blueprint

Add to `test_assets.py`:

- `test_manifest_entry_target_decodes_and_defaults_to_none`: `AssetManifest.from_bytes` on JSON with `"target": "worker"`, `"target": "service-worker"`, and no `target` key. The fields equal `"worker"`, `"service-worker"`, and `None`.
- `test_asset_manifest_worker_paths_filters_workers_and_normalizes_prefix`: parametrize `prefix` over `"/lab/"` and `"/lab"`. Use a manifest with a browser entry, two workers inserted in reverse order, and one service worker. The result equals the sorted two worker paths. `CrossOriginIsolationPolicy(mode="require-corp", frontend_prefix="/lab", worker_paths=result)` constructs.
- `test_asset_manifest_worker_paths_rejects_invalid_prefix`: parametrize over `""`, `"lab/"`, `"/lab?x"`, `"/lab#a"`, and `"\\lab"`, each raising `pytest.raises(ValueError)`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/build/_assets.py src/py/tests/unit/build/test_assets.py
uv run --no-sync ruff format --check src/py/vertebra/build/_assets.py src/py/tests/unit/build/test_assets.py
uv run --no-sync mypy src/py/vertebra/build/_assets.py
uv run --no-sync pytest src/py/tests/unit/build/test_assets.py src/py/tests/unit/build/test_spa_export.py -q --tb=short
```

## Acceptance Criteria

- The new tests pass, and existing manifest and SPA tests stay green with the extra `target` key in `manifest.json`.
- `vertebra.build.AssetManifest` and `vertebra.build.ManifestEntry` stay importable through the lazy package facade.

## Notes & Discoveries

- `_assets.py` uses postponed annotations. Define `ManifestTarget` at module level above `ManifestEntry` so `msgspec` can resolve it. Add `Literal` to the existing `typing` import.

[^manifest-entry]: repo:src/py/vertebra/build/_assets.py::ManifestEntry
[^manifest]: repo:src/py/vertebra/build/_assets.py::AssetManifest
[^isolation-py]: repo:src/py/vertebra/framework/_config.py::CrossOriginIsolationPolicy
[^assets-tests]: repo:src/py/tests/unit/build/test_assets.py::test_static_manifest_exposes_hashed_wasm_and_copies_public_worker
