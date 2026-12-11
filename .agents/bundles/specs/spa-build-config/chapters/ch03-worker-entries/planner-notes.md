# Planner Notes: ch03-worker-entries

## Files Written

- `chapters/ch03-worker-entries/spec.md`
- `chapters/ch03-worker-entries/tasks/t01-manifest-worker-target.md`
- `chapters/ch03-worker-entries/tasks/t02-worker-url-and-target-tags.md`
- `chapters/ch03-worker-entries/tasks/t03-docs-worker-entries.md`

## Task Summaries

- `spa-build-config:ch03:t01`: Adds `type ManifestTarget = Literal["worker", "service-worker"]`, the public `ManifestEntry.target` field, and `AssetManifest.worker_paths(prefix)` in `_assets.py`, with no import of `vertebra.build._config`, with tests in `test_assets.py`. Full worksheet. About 110 LOC.
- `spa-build-config:ch03:t02`: Sets `target` in `_stage_worker` and `_bundle_service_worker`, and adds `.js`, `.mjs`, and `.jsx` to TypeScript swaps in the browser rewrite plugin. Includes static and Tauri tests. About 160 LOC. Depends on t01.
- `spa-build-config:ch03:t03`: Updates the user guide and changelog, and adds a new `AssetManifest` / `ManifestEntry` row with its source footnote to the bundler knowledge chapter. About 55 LOC. Depends on t01 and t02.

## Root Spec Issues

None. Root section 2.4 defines the signatures, and section 2.9 registers both public additions.

## Open Questions

- Release 0.12.0 already meets every acceptance item in issue 313. Rust also sends COEP to scripts fetched with `Sec-Fetch-Dest: worker`, so hashed workers work under isolation in current browsers without `worker_paths`. Keep `AssetManifest.worker_paths()` as an explicit lookup, or drop t01 and only document the header behavior? Recommended: keep it. It is small and gives a deterministic answer to the issue's isolation pairing request.
- `[[tool.vertebra.entries]].hmr` is parsed and validated but never read. Remove it in a follow-up spec, or wire it to the native dev bundler? This spec leaves it unchanged.
