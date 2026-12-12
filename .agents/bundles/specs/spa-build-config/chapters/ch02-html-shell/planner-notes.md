# Planner Notes: ch02-html-shell

## Files Written

- `chapters/ch02-html-shell/spec.md`
- `chapters/ch02-html-shell/tasks/t01-template-compat.md`
- `chapters/ch02-html-shell/tasks/t02-docs-html-shell.md`

## Task Summaries

- `spa-build-config:ch02:t01`: Adds `_head_close_match`, `_strip_entry_scripts`, and `_copy_public(exclude=...)` in `spa.py`, with three static tests and one Tauri parity test. About 230 LOC.
- `spa-build-config:ch02:t02`: Updates the template rules in the user guide, changelog, and the bundler knowledge chapter. About 35 LOC. Depends on t01.

## Root Spec Issues

None. Root section 2.9 registers the template behavior change.

## Open Questions

- Release 0.12.0 already ships `title`, `root_id`, and `html_template`, with SRI injection, HMR, ownership, and precompression. The issue's acceptance list is met except for the Vite and Create React App layouts. Create React App still needs `%PUBLIC_URL%` replaced and `public/manifest.json` renamed. Should issue 312 close when this chapter lands?
- When `html_template` is set, `title` and `root_id` are ignored. Should export log a warning when the template has no element with `id="<root_id>"`? Recommended: no, and keep it documented as a non-goal.
