---
type: Task
id: "ch03-testing-static-live-wasm:t10"
chapter_id: ch03-testing-static-live-wasm
title: "Update user guides and API reference for testing, LiveState projection, and static or SPA plugins"
description: "Document SyncTestClient and AsyncTestClient mount dispatch and websocket_connect, LiveStateRoom per-viewer projection, and StaticFilesPlugin/SPAPlugin APIs in user docs."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: documentation_validation
depends_on:
  - "ch03-testing-static-live-wasm:t02"
  - "ch03-testing-static-live-wasm:t06"
  - "ch03-testing-static-live-wasm:t08"
read_set:
  - "docs/usage/testing.md:1-150"
  - "docs/usage/testing.md:220-278"
  - "docs/usage/queues-and-realtime.md:236-433"
  - "docs/reference/framework.md:1-94"
  - "src/py/vertebra/framework/static.py:1-120"
  - "src/py/vertebra/testing/__init__.py:1-39"
files:
  - docs/usage/testing.md
  - docs/usage/queues-and-realtime.md
  - docs/reference/framework.md
tests: []
estimated_loc: 140
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-doc-testing
    resource: docs/usage/testing.md
    title: "Testing user guide"
  - id: src-doc-realtime
    resource: docs/usage/queues-and-realtime.md
    title: "Queues and realtime user guide"
  - id: src-doc-framework-ref
    resource: docs/reference/framework.md
    title: "Framework primitives API reference"
tags:
  - docs
  - testing
  - static-files
  - live-state
completed_at: 2026-12-09T22:48:01Z
blocked_reason: null
---

# Task t10 — User Guides & API Reference for Testing, LiveState Projection, and Static/SPA Plugins

## Objective & Scope Boundary

Update user documentation for the new public APIs shipped in `ch03`. Document mounted sub-apps and WebSocket sessions in `docs/usage/testing.md` [^src-doc-testing] and per-viewer `LiveStateRoom` projection in `docs/usage/queues-and-realtime.md` [^src-doc-realtime]. Add API reference entries for `StaticFilesConfig`, `StaticFilesPlugin`, `SPAConfig`, `SPAPlugin`, and `LiveStateRoom` in `docs/reference/framework.md` [^src-doc-framework-ref].

Out of scope for this task: `docs/reference/build-and-wasm.md` and `docs/usage/frontend-and-ssr.md` (reserved for `ch04`), and `docs/usage/framework-features.md` (security section updated in `ch02`).

## Bounded Read Manifest

- `docs/usage/testing.md:1-150` — `SyncTestClient` and `AsyncTestClient` sections.
- `docs/usage/testing.md:220-278` — end of testing guide where mount and WebSocket sections fit.
- `docs/usage/queues-and-realtime.md:236-433` — `LiveState & Pub/Sub Channels` section.
- `docs/reference/framework.md:1-94` — mkdocstrings reference entries for `vertebra.framework`.
- `src/py/vertebra/framework/static.py:1-120` — final class names and docstrings for `StaticFilesConfig`, `StaticFilesPlugin`, `SPAConfig`, and `SPAPlugin`.
- `src/py/vertebra/testing/__init__.py:1-39` — final testing exports (`SyncTestClient`, `AsyncTestClient`, `SyncWebSocketTestSession`, `AsyncWebSocketTestSession`, `WebSocketDenialError`).

## Contracts & Edge Cases

1. **`docs/usage/testing.md`**:
   - Add sections for **Testing Mounted Sub-Applications** (segment-boundary prefixes, lazy string mounts, nested `Vertebra` apps, mount lifespans, cookies) and **Testing WebSocket Endpoints** (`websocket_connect`, `SyncWebSocketTestSession`, `AsyncWebSocketTestSession`, `WebSocketDenialError`, subprotocol negotiation, and close codes `4401`/`4403`/`1013`).
   - Use `SyncTestClient` (final post-`ch01` name) throughout touched examples.
2. **`docs/usage/queues-and-realtime.md`**:
   - Document per-viewer `LiveStateRoom` projection (`project_snapshot`, `project_delta`, `viewer_key`), visibility-group deduplication, delta suppression (`return None`), `LiveStateTicketMount` topic isolation, and channel-aware 2-arg `subscribe(room, viewer_channel)` for ASGI deployments.
   - Note that unprojected rooms keep the single-encode shared-topic path unchanged.
3. **`docs/reference/framework.md`**:
   - Add a `## Static Files & Single-Page Apps` section referencing `vertebra.framework.static.StaticFilesConfig`, `StaticFilesPlugin`, `SPAConfig`, and `SPAPlugin` with a short usage summary (Rust offload, `exclude_prefixes`, `.wasm` MIME, precompression, and `AssetManifest` shells).
   - Add the mkdocstrings entry for `vertebra.framework.live.LiveStateRoom` under `## Live State & Procedures`.
4. **Cold-reader doc standards**:
   - Include zero contributor `make` commands in user docs.
   - Use plain wording, no inline `#` comments in Python snippets, and no broken relative links.

## Test Matrix

1. Verify every mkdocstrings directive for `vertebra.framework` in `docs/reference/framework.md` resolves cleanly during Zensical docs build.
2. Verify `tools.docs.scan_public_docstrings` passes across touched modules and docs build exits `0`.

## Verification

Run documentation checks and build verification:

```bash
uv run --no-sync python -m tools.docs.scan_public_docstrings
make docs
```

## Acceptance Criteria

- [x] `docs/usage/testing.md` documents mounted sub-app dispatch, mount lifespans, and `websocket_connect` with `SyncTestClient` and `AsyncTestClient`.
- [x] `docs/usage/queues-and-realtime.md` documents per-viewer `LiveStateRoom` snapshot and delta projection and visibility groups.
- [x] `docs/reference/framework.md` exposes `StaticFilesConfig`, `StaticFilesPlugin`, `SPAConfig`, `SPAPlugin`, and `LiveStateRoom`.
- [x] `make docs` passes with zero broken links or docstring warnings.

## Notes & Discoveries

- `docs/reference/framework.md`: Rendered `LiveStateRoom`, `StaticFilesConfig`, `StaticFilesPlugin`, `SPAConfig`, and `SPAPlugin` at `heading_level: 4` with `members: false`, `summary: false`, and `show_bases: false` (and aligned existing `heading_level: 4` plugin/config entries with `summary: false` and `show_bases: false`) so `site/reference/framework/index.html` stays under the Zensical artifact verifier's 120,000-byte HTML limit (117,691 bytes) and 14-item secondary TOC limit.
- Upstream lint caveat (outside `t10` owned files): `make lint-py` passed Ruff check and format (1,498 files) cleanly, but Mypy reported 1 pre-existing override signature error in `src/py/tests/unit/framework/test_realtime_auth.py:237` (`handle_client_frame` subclass missing `*, principal=...` / `publish_fn=...` kwargs added to `LiveStateRoom.handle_client_frame`). Left untouched as it is outside `t10` scope.

[^src-doc-testing]: `docs/usage/testing.md` — Testing user guide.
[^src-doc-realtime]: `docs/usage/queues-and-realtime.md` — Queues and realtime user guide.
[^src-doc-framework-ref]: `docs/reference/framework.md` — Framework primitives API reference.
