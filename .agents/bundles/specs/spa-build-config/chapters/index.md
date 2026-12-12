# Chapters: SPA Build Configuration Gap Closure

* [ch01 — Frontend Root Resolution](ch01-frontend-root/spec.md) — [planned] Bun resolves packages from `<frontend_root>/node_modules` for every source, and the Tauri `public_dir` resolves frontend-first in exports and `vtb doctor`.
* [ch02 — HTML Shell Templates](ch02-html-shell/spec.md) — [planned] Vite `index.html` files work as `html_template` with no edits, and a Create React App `public/index.html` works once `%PUBLIC_URL%` is replaced and the PWA manifest is renamed. Depends on ch01.
* [ch03 — Worker Entries](ch03-worker-entries/spec.md) — [planned] Worker bundles carry `target` in `manifest.json`, `AssetManifest.worker_paths()` feeds `CrossOriginIsolationPolicy`, and `.js` worker specifiers map to TypeScript sources. Depends on ch02.
