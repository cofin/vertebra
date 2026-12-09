---
type: Task
id: "ch03-testing-static-live-wasm:t11"
chapter_id: ch03-testing-static-live-wasm
title: "Sync OKF knowledge chapters for testing clients, static and SPA plugins, LiveState projection, and WASM exports timeout"
description: "Update nested OKF knowledge chapters for polyglot-test-matrix, routing-and-app, live-state, and wasm to reflect shipped ch03 contracts and invariants."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: documentation_validation
depends_on:
  - "ch03-testing-static-live-wasm:t02"
  - "ch03-testing-static-live-wasm:t03"
  - "ch03-testing-static-live-wasm:t06"
  - "ch03-testing-static-live-wasm:t08"
  - "ch03-testing-static-live-wasm:t09"
read_set:
  - ".agents/bundles/knowledge/testing/polyglot-test-matrix.md:1-373"
  - ".agents/bundles/knowledge/domains/framework/live-state.md:1-124"
  - ".agents/bundles/knowledge/domains/frontend/wasm.md:1-84"
  - ".agents/bundles/knowledge/domains/framework/routing-and-app.md:1-157"
files:
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - .agents/bundles/knowledge/domains/framework/live-state.md
  - .agents/bundles/knowledge/domains/frontend/wasm.md
  - .agents/bundles/knowledge/domains/framework/routing-and-app.md
tests: []
estimated_loc: 135
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-okf-test-matrix
    resource: .agents/bundles/knowledge/testing/polyglot-test-matrix.md
    title: "OKF Polyglot Test Matrix & Environment Setup chapter"
  - id: src-okf-live
    resource: .agents/bundles/knowledge/domains/framework/live-state.md
    title: "OKF Live State Synchronization chapter"
  - id: src-okf-wasm
    resource: .agents/bundles/knowledge/domains/frontend/wasm.md
    title: "OKF WASM Plugin Host chapter"
  - id: src-okf-routing
    resource: .agents/bundles/knowledge/domains/framework/routing-and-app.md
    title: "OKF Python Framework, Routing & Serialization chapter"
tags:
  - okf
  - knowledge
  - testing
  - live-state
  - wasm
  - static-files
---

# Task t11 — OKF Knowledge Sync for `ch03`

## Objective & Scope Boundary

Update the four nested OKF v0.2 knowledge chapters owned by `ch03` domains so engineering truths stay synchronized with shipped code: `polyglot-test-matrix.md` [^src-okf-test-matrix], `live-state.md` [^src-okf-live], `wasm.md` [^src-okf-wasm], and `routing-and-app.md` [^src-okf-routing].

Out of scope for this task: `.agents/bundles/product/tech-stack.md` and `.agents/bundles/knowledge/workflow.md` (`ch05`), and root/sibling spec files.

## Bounded Read Manifest

- `.agents/bundles/knowledge/testing/polyglot-test-matrix.md:1-373` — truth block, Python unit test layout, and in-process test client coverage.
- `.agents/bundles/knowledge/domains/framework/live-state.md:1-124` — truth block, `LiveStateRoom`, and authenticated room sockets sections.
- `.agents/bundles/knowledge/domains/frontend/wasm.md:1-84` — truth block and `WASMPluginHost` sandbox policy details.
- `.agents/bundles/knowledge/domains/framework/routing-and-app.md:1-157` — truth block, `AppConfig`, `Vertebra.build_offload_plan()`, and built-in framework plugins.

## Contracts & Edge Cases

1. **`.agents/bundles/knowledge/testing/polyglot-test-matrix.md`**:
   - Add `src/py/vertebra/testing/_client.py`, `src/py/vertebra/testing/_mounts.py`, and `src/py/vertebra/testing/_websocket.py` to `sources:` with matching footnotes.
   - Document `SyncTestClient` and `AsyncTestClient` mounted sub-app dispatch (longest segment-boundary prefix matching, nested `Vertebra` and lazy mounts, LIFO lifespans, cookies, middleware parity) and `websocket_connect` (`SyncWebSocketTestSession`, `AsyncWebSocketTestSession`, `WebSocketDenialError`, close codes `4401`/`4403`/`1013`).
2. **`.agents/bundles/knowledge/domains/framework/live-state.md`**:
   - Record optional `project_snapshot`, `project_delta`, and `viewer_key` parameters on `LiveStateRoom`, `BATCH_PATCH` support in `LiveState.apply_delta`, canonical unprojected `_history`, and `threading.Lock` snapshot iteration.
   - Document `#`-delimited private per-viewer topics (`"\x00rt:{prefix}:{channel}#{key}"`), attached `viewer_channel` detach across `LiveStateTicketMount` and `RealtimeConnections`, 2-arg `subscribe(room, viewer_channel)` ASGI subscription, visibility-group revocation in `recheck_socket`, and the unchanged unprojected fast path.
3. **`.agents/bundles/knowledge/domains/frontend/wasm.md`**:
   - Record that `WASMPluginHost` allows positive custom `epoch_timeout_ms` values in `exports_mode=True` while keeping `allow_network`, `allowed_preopen_dirs`, `env_vars`, and `wasmtime` epoch checks fail-closed.
4. **`.agents/bundles/knowledge/domains/framework/routing-and-app.md`**:
   - Add `src/py/vertebra/framework/static.py` to `sources:` with matching footnote.
   - Document `StaticFilesConfig`, `StaticFilesPlugin`, `SPAConfig`, `SPAPlugin`, `AppConfig.static_mounts`, and `Vertebra.build_offload_plan()` static mount emission (`exclude_prefixes`, `precompressed`, `immutable_max_age`, `default_max_age`).
   - Document disk SPA (`html_mode=True`, zero Python routes, unmatched-route fallback) versus dynamic manifest/custom-index SPA (`html_mode=False`, `index_file` Rust exclusion, internal `on_app_ready` `GET`/`HEAD` routes), plus `tauri.conf.json` and `.vertebra/` metadata blocking.
5. **OKF v0.2 hygiene**:
   - Keep `<!-- truth: start --> ... <!-- truth: end -->` blocks under 40 lines.
   - Use zero standalone `---` body rules, valid relative links, matching `sources:` entries and footnotes, and present-tense prose without historical transcripts.

## Test Matrix

1. Verify relative links, YAML frontmatter, truth blocks, and footnote parity pass `make review-check`.
2. Verify `bb design check` passes cleanly on all four updated OKF knowledge files.

## Verification

Run OKF structural and prose checks:

```bash
make review-check
```

## Acceptance Criteria

- [ ] `polyglot-test-matrix.md`, `live-state.md`, `wasm.md`, and `routing-and-app.md` accurately reflect every shipped `ch03` invariant and public API in present tense.
- [ ] Every `sources:` entry matches a footnote and body reference, with zero standalone `---` rules.
- [ ] `make review-check` exits `0`.

[^src-okf-test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — OKF Polyglot Test Matrix & Environment Setup chapter.
[^src-okf-live]: `.agents/bundles/knowledge/domains/framework/live-state.md` — OKF Live State Synchronization chapter.
[^src-okf-wasm]: `.agents/bundles/knowledge/domains/frontend/wasm.md` — OKF WASM Plugin Host chapter.
[^src-okf-routing]: `.agents/bundles/knowledge/domains/framework/routing-and-app.md` — OKF Python Framework, Routing & Serialization chapter.
