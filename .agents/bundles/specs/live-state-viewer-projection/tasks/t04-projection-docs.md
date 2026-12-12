---
type: Task
id: "live-state-viewer-projection:t04"
chapter_id: null
title: Update projection usage docs, changelog, and knowledge chapter
description: Correct the default viewer key description, document shared encodings and per-group fail-closed projection errors, and add a whisper projector example.
status: stable
state: pending
priority: P2
verification_strategy: documentation_validation
worksheet_format: compact
depends_on: ["live-state-viewer-projection:t01"]
read_set:
  - docs/usage/queues-and-realtime.md
  - docs/changelog/index.md
  - CHANGELOG.md
  - .agents/bundles/knowledge/domains/framework/live-state.md
  - src/py/vertebra/framework/live.py
  - .agents/bundles/specs/live-state-viewer-projection/spec.md
files:
  - docs/usage/queues-and-realtime.md
  - docs/changelog/index.md
  - CHANGELOG.md
  - .agents/bundles/knowledge/domains/framework/live-state.md
tests: []
estimated_loc: 72
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: realtime-docs
    resource: repo:docs/usage/queues-and-realtime.md
    title: Per-viewer LiveState projection usage section
  - id: root-changelog
    resource: repo:CHANGELOG.md
    title: Hand-maintained repo-root changelog copy
  - id: live-knowledge
    resource: repo:.agents/bundles/knowledge/domains/framework/live-state.md
    title: Live State Synchronization knowledge chapter
  - id: live-room
    resource: repo:src/py/vertebra/framework/live.py::LiveStateRoom
    title: Source of truth for default viewer keys and broadcast semantics
tags: [docs, live-state, projection, okf]
---

# t04 — Update projection usage docs, changelog, and knowledge chapter

## Objective & Scope Boundary

Cover R5 and section 3 of the root `spec.md`. Edit four files in present tense. Public docs must not mention spec ids, task ids, planning terms, or internal tooling.

## Bounded Read Manifest

- `docs/usage/queues-and-realtime.md`: the "Per-viewer LiveState projection" section only[^realtime-docs].
- `docs/changelog/index.md`: the existing `LiveStateRoom takes project_snapshot, project_delta, and viewer_key` bullet.
- `CHANGELOG.md`: the same bullet in the repo-root copy[^root-changelog]. It is maintained by hand and nothing syncs it with `docs/changelog/index.md`.
- `.agents/bundles/knowledge/domains/framework/live-state.md`: the projection truth bullet and the `LiveStateRoom` paragraph in section 2[^live-knowledge].
- `src/py/vertebra/framework/live.py`: `LiveStateRoom.resolve_viewer_key`, `_publish_projected_frames`, and the `broadcast_pending` docstring after t01[^live-room].

## Contracts & Edge Cases

- Usage guide:
  - Replace the default-key sentence. The default key is the subject, or `anonymous` without a principal, prefixed by the escaped tenant when present. It gains a short digest of roles and scopes when either is set, so sessions with different grants never share a group.
  - Add that an unchanged projected frame reuses the canonical encoding.
  - Add that a projector error skips only that viewer group and never sends unprojected data. `broadcast_pending` raises the error after the other groups receive the frame. A client frame only logs another group's error, so the sender's socket stays open.
  - Add a short whisper `project_delta` example that returns the frame for sender and recipient and `None` otherwise. No inline `#` comments in the example.
- Changelog: amend the existing bullet in place so it also covers shared encodings and per-group fail-closed projection errors. Keep the issue link. Add no new bullet.
  - Apply the identical amendment to `CHANGELOG.md`. The bullet must be byte-identical in both files.
- Knowledge chapter: update the truth bullet and the section 2 room paragraph to match. Keep the truth block at 40 lines or fewer. Keep every `sources` id matched by exactly one footnote. Add a `verified` entry only during sync, not here.
- No standalone `---` rules, no history notes, and no `~~` strike-throughs.

## Test Matrix

| Check | Asserts |
| --- | --- |
| `flow okf validate .agents/bundles` | The knowledge chapter stays valid OKF v0.3 |
| `make review-check` | OKF source paths and review manifests stay valid |
| Changelog diff | The `issues/309` bullet is identical in `CHANGELOG.md` and `docs/changelog/index.md` (empty diff) |
| Manual read | Doc claims match `live.py` after t01 |

## Verification

```bash
flow okf validate .agents/bundles
make review-check
bash -c "diff <(grep -F 'issues/309' CHANGELOG.md) <(grep -F 'issues/309' docs/changelog/index.md)"
```

## Acceptance Criteria

- All four files describe the shipped default viewer key, shared encodings, and fail-closed per-group errors in present tense.
- The usage guide contains the whisper example.
- Both validators exit 0 with no findings from these files, and the changelog diff is empty.

[^realtime-docs]: repo:docs/usage/queues-and-realtime.md
[^root-changelog]: repo:CHANGELOG.md
[^live-knowledge]: repo:.agents/bundles/knowledge/domains/framework/live-state.md
[^live-room]: repo:src/py/vertebra/framework/live.py::LiveStateRoom
