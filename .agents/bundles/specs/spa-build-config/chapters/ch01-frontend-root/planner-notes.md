# Planner Notes: ch01-frontend-root

## Files Written

- `chapters/ch01-frontend-root/spec.md`
- `chapters/ch01-frontend-root/tasks/t01-bun-module-resolution.md`
- `chapters/ch01-frontend-root/tasks/t02-tauri-public-dir.md`
- `chapters/ch01-frontend-root/tasks/t03-docs-frontend-root.md`

## Task Summaries

- `spa-build-config:ch01:t01`: Adds `_bun_env(frontend_root)` in `spa.py` and passes it to all three Bun subprocesses. A `src/py` plus `src/js` CLI test imports generated and shared project-root modules. About 140 LOC.
- `spa-build-config:ch01:t02`: Adds `TauriConfig.resolve_public_dir` and uses it in `tauri.py` and `doctor.py`. Doctor warns about rejected values instead of scanning them. Rejects directories that contain `frontend_root` or overlap its `src/` or `node_modules/`, and adds a polyglot Tauri export test. About 195 LOC. Depends on t01.
- `spa-build-config:ch01:t03`: Covers the path resolution table, the `NODE_PATH` note, the Tauri rule in both user guides, changelog fixes, and two knowledge chapters. About 70 LOC. Depends on t01 and t02.

## Root Spec Issues

None. Root section 2.2 already lists the Tauri `public_dir` resolution change, and section 2.9 registers it.

## Open Questions

- The issue text claims Bun runs with `cwd=project` and that `vtb js install`, `typecheck`, `test`, and `doctor` ignore `frontend_root`. Release 0.12.0 already fixed those claims. This chapter covers only the verified residual gaps. Should issue 314 close when this chapter lands?
- Changing the Tauri `public_dir` base is a public behavior change. It changes results in three cases. A directory that exists under both bases now resolves to the frontend one. Values with `..` segments or backslashes, such as `"assets/../desktop"`, now raise `ValueError`, even with `frontend_root = "."`. A directory missing under both bases moves from the project path to the frontend path, with no visible effect. Plain project-prefixed values keep working. Approve this, or keep the project-root base and document it (recommended: approve).
