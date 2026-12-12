# Planner Notes: static-files-plugin

## Files Written

- `spec.md`
- `tasks/t01-device-name-parity.md`
- `tasks/t02-fallback-404-and-mime.md`
- `tasks/t03-rust-mime-table.md`
- `tasks/t04-docs-and-knowledge.md`
- `planner-notes.md`

## Task Summaries

- `static-files-plugin:t01` — `is_protected_build_metadata_path` rejects Windows reserved device names, matching Rust; parity rows in `test_assets.py`. The Litestar Vite route guard inherits the rule with no code change.
- `static-files-plugin:t02` — `static.py` raises `NotFoundException` instead of a hard-coded `text/plain` 404 and uses one explicit MIME table. Tests cover Problem Details 404s through `AsyncTestClient`, blocked-versus-unmatched equality, direct sidecar requests, and the extension table.
- `static-files-plugin:t03` — Rust `mime_for_path` covers the same extension table, case-insensitively and without allocation; HTML stays `text/html`. Gate commands use `--features tls,compression` to match `make rs-test`.
- `static-files-plugin:t04` — Usage guide section, a cross-link from the static SPA export guide, the reference paragraph, the changelog line kept identical in `docs/changelog/index.md` and the root `CHANGELOG.md`, and three knowledge chapters, including the root-mount route-shadowing limitation.

## Current Choices

These are the plan's defaults. The user can override any of them at approval.

- **Blocked fallback paths raise `NotFoundException`.** The Python fallback's blocked-path body follows the app's exception policy: the normal 404 body, or Problem Details when configured.
- **Explicit MIME table only.** Python drops the `mimetypes` fallback. Extensions not in the table, such as `.csv` or `.zip`, are `application/octet-stream` in both runtimes.
- **The Rust MIME task stays in this spec.** It fixes production `Content-Type` for `.txt`, `.xml`, `.webmanifest`, and modern image and font formats.
- **`exclude_prefixes` defaults to `()`.** The usage guide documents the issue's list (`/api`, `/ws`, `/_live`, `/mcp`, `/a2a`, `/.well-known`) as the recommended setting.

## Root Spec Issues

None. Single-chapter layout: the Rust static offload already exists, and the only Rust change is a self-contained MIME table edit with its own crate tests.

## Open Questions

1. **Issue status.** Issue #308 is implemented on this branch (0.12.0, unreleased) and the changelog already lists it. This spec closes parity gaps. The user decides whether to close the issue now or when this spec ships.
2. **Unmatched-route 404 under the Rust router (not in scope).** Rust answers unmatched routes with a plain-text 404 before Python runs. Issue acceptance criterion 4 ("404 JSON/Problem Details") holds in test clients but depends on routing configuration in production. A separate routing spec would own that.
