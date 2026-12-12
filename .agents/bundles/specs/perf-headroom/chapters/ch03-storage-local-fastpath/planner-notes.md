# Planner Notes: ch03-storage-local-fastpath

## Files Written

- `spec.md`
- `tasks/t01-pin-local-key-behaviour.md`
- `tasks/t02-cached-local-root.md`
- `tasks/t03-storage-head-bench.md`
- `tasks/t04-remove-memory-put-registry-branch.md`
- `tasks/t05-local-sync-reads.md`
- `tasks/t06-one-call-put-result.md`
- `tasks/t07-storage-knowledge-rows.md`

## Task Summaries

- t01 — Public-seam tests pinning `..`, absolute keys, escaping and internal symlinks, loops per Python version, a symlinked root, missing parents, and NUL bytes on today's code.
- t02 — Annotation rule on `_store.py`, then a cached `realpath` root shared by `to_async` and `to_sync` derived stores, a per-key `realpath` prefix check, and a 3.12-only `stat` that reproduces the symlink-loop `RuntimeError` for `ELOOP` and Windows `winerror` 1921. Tests cover both directions of a re-pointed root link and both derive directions.
- t03 — Opt-in `--head` storage capture case for the Vertebra drivers, with its before number.
- t04 — Delete the unreachable registry branch in `try_put_memory_sync`, after three searches.
- t05 — `try_get_local_sync`, `try_get_range_local_sync`, and `try_head_local_sync` poll once inside `py.detach` outside a Tokio runtime; `Pending` falls back to `run_sync`.
- t06 — Private native `_put_fields` plus stub entry; `SyncObjectStore.put` with default options uses it.
- t07 — Storage rows in `database-driver-limitations.md`, rebased on ch02:t10's text, and truth bullets in `object-storage-limitations.md`, including the traversal fix.

## Root Spec Issues

- t07 owns both storage rows in `database-driver-limitations.md`, because t02 and t05 both move the `file://` get row; it copies the numbers from the task commit bodies.
- On CPython 3.13 and later, including 3.14t and 3.15t, non-strict `Path.resolve()` returns a looping path without raising; only 3.12 raises `RuntimeError`. The chapter spec records the per-version results.
- Under the keep rule, a reverted ch03:t02 also drops the traversal fix for a re-pointed root link, so that escape stays open. The measured gain is large, so a revert is unlikely.

## Open Questions

- None.
