---
type: Task
id: native-hot-paths:ch08:t11
chapter_id: ch08-native-realtime-auth
title: Docs and knowledge
description: Make the Vertebra ingress the primary authenticated LiveState example in the user docs and bring the knowledge chapters in line with the shipped behavior.
status: draft
state: completed
priority: medium
verification_strategy: docs
worksheet_format: compact
depends_on: ["native-hot-paths:ch08:t10"]
read_set:
  - docs/usage/queues-and-realtime.md
  - docs/usage/native-webview.md
  - docs/usage/native-webview-identity.md
  - .agents/bundles/knowledge/domains/framework/live-state.md
  - .agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md
  - src/py/tests/unit/docs/test_examples.py
  - src/py/tests/integration/server/test_realtime_ingress.py
files:
  - docs/usage/queues-and-realtime.md
  - docs/usage/native-webview.md
  - docs/usage/native-webview-identity.md
  - .agents/bundles/knowledge/domains/framework/live-state.md
  - .agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md
tests:
  - src/py/tests/unit/docs/test_examples.py
estimated_loc: 160
plan_revision: 1
plan_commit: null
commit: 3dac329b
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch08-native-realtime-auth/spec.md
    title: Chapter spec, section 3
tags: [realtime, docs, knowledge]
---
# Docs and knowledge

## Objective & Scope Boundary

A reader of the realtime guide mounts `LiveStateTicketMount` on a Vertebra `App` and runs it with `vtb run`. [^chapter-spec] The third-party ASGI server becomes a short secondary note.

In scope: the five files listed. Out of scope: `docs/reference/typescript-client.md` (ch11) and API reference pages generated from docstrings.

## Bounded Read Manifest

- `queues-and-realtime.md`: the section "Authenticated LiveState for a native webview" and its code block.
- `native-webview.md` and `native-webview-identity.md`: every sentence that names an ASGI server or links to that section.
- `live-state.md`: "Authenticated room sockets" and the closing paragraph that says the supported ingress is a WebSocket-capable ASGI server.
- `protocol-and-offload-modules.md`: the module table and the offload key list.
- `test_examples.py`: how doc code blocks are collected and run, so the new block passes.
- `test_realtime_ingress.py`: the fixture app, the source for the example.

## Contracts & Edge Cases

`queues-and-realtime.md`:

- The primary code block builds `App()`, constructs `LiveStateTicketMount` without `store=`, creates the room with `publish_fn=live.publish`, mounts with `app.mount("/live", live)`, and names `vtb run` as the way to serve it.
- A short list states what the ingress does and what Python does: Rust checks origin, ticket, and expiry and fans frames out; Python authenticates, resolves the room, rechecks, and handles frames.
- A topology note: `Shm` and single-process `Embedded` are supported; `Embedded` with several worker processes refuses to start with this mount; in `Shm` all sockets of a topic are served by one worker, and the ticket POST may run `resolve_room` on another worker as an authorization check.
- Room identity: a resolver may return a new `LiveStateRoom` on each call; the socket stays open while the channel is unchanged.
- Limits, each stated once: ticket lifetime at most 300 seconds, session blob at most 4,096 bytes, `max_pending` default 4,096.
- A mount must be passed to `app.mount` as an object, not an import string.
- A secondary subsection, "Other ASGI servers", keeps the `store=` and `subscribe=` form in at most one code block.
- The anchor `#authenticated-livestate-for-a-native-webview` stays valid.

`native-webview*.md`: replace wording that requires a WebSocket-capable ASGI server with the Vertebra ingress path; keep links.

`live-state.md`: rewrite "Authenticated room sockets" in present tense for the ingress path (grant store per topology, `REALTIME_HANDLER_ID` operations, channel identity, private topics, close codes) and add the new source files to `sources` with matching footnotes. Update `verified` with the commit of this task. Keep the truth block at or below 40 lines.

`protocol-and-offload-modules.md`: add `vertebra-http/src/realtime.rs`, the `realtime_mounts` offload key, `REALTIME_HANDLER_ID`, and `PUBSUB_STREAM_ID`, each with a source entry and footnote.

Writing rules: direct prose, one idea per sentence, no history notes, no standalone `---` rules in bundle files, no "previously" or "now" framing.

## Test Matrix

| Check | Asserts |
| --- | --- |
| `test_examples.py` | The new doc code block imports and builds without error |
| Link check | `git grep -n "queues-and-realtime.md#authenticated-livestate-for-a-native-webview" docs .agents` targets an existing heading |
| Wording check | `git grep -n -i "WebSocket-capable ASGI" docs .agents/bundles/knowledge` returns only the "Other ASGI servers" subsection |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/docs/test_examples.py -q
git grep -n -i "WebSocket-capable ASGI" docs .agents/bundles/knowledge
git grep -n "authenticated-livestate-for-a-native-webview" docs .agents
```

The full `make docs` build runs at `/flow:finish`.

## Acceptance Criteria

- The primary example in `queues-and-realtime.md` is the app the t10 fixture runs, reduced to its essentials.
- Both knowledge chapters describe current behavior only, with every new source matched by a footnote.
- The verification commands pass.

## Notes & Discoveries

- Done: `queues-and-realtime.md` leads with `App.mount("/live", live)` and `publish_fn=live.publish`, states the Rust/Python split, topology rules, room identity, and limits once, and keeps the third-party server in "Other ASGI servers". `native-webview.md` and `native-webview-identity.md` name no ASGI server and need no change.
- `live-state.md` no longer claims Rust LiveState types (`StateOpcode`, `HybridLogicalClock`, `LwwStateRegister`, `encode_delta`): `vertebra_core::protocol` holds IPC flags only. The wire table covers Python and TypeScript, and "Authenticated room sockets" describes the ingress path with new sources and footnotes.
- `protocol-and-offload-modules.md` gains the `realtime.rs` row with `realtime_mounts`, `REALTIME_HANDLER_ID`, private topics, and `PUBSUB_STREAM_ID`.
- Verified: `pytest src/py/tests/unit/docs/test_examples.py` (20 passed); `git grep -i "WebSocket-capable ASGI"` returns only the "Other ASGI servers" subsection; the anchor link targets the unchanged heading.

[^chapter-spec]: [Chapter spec](../spec.md), section 3.
