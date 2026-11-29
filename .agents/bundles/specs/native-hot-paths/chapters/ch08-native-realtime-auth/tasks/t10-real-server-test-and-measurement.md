---
type: Task
id: native-hot-paths:ch08:t10
chapter_id: ch08-native-realtime-auth
title: Real-server test and fan-out measurement
description: Prove authorized room sockets through a real vertebra-server in the embedded and SHM topologies with a WebSocket client, and record the before and after fan-out cost.
status: draft
state: completed
priority: high
verification_strategy: integration
worksheet_format: compact
depends_on: ["native-hot-paths:ch08:t06", "native-hot-paths:ch08:t08", "native-hot-paths:ch08:t09"]
read_set:
  - src/py/tests/integration/server/conftest.py
  - src/py/tests/integration/server/test_vertebra_server.py
  - src/py/tests/unit/framework/test_realtime_auth.py
  - src/py/vertebra/framework/realtime_auth.py
  - src/ts/vertebra-client/src/websocket.ts
  - src/ts/vertebra-client/src/live/index.ts
  - tools/benchmarks/micro.py
  - pyproject.toml
files:
  - tools/benchmarks/realtime_fanout.py
  - pyproject.toml
  - uv.lock
tests:
  - src/py/tests/integration/server/test_realtime_ingress.py
  - src/ts/vertebra-client/tests/live.test.ts
estimated_loc: 380
plan_revision: 1
plan_commit: null
commit: 3dac329b
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch08-native-realtime-auth/spec.md
    title: Chapter spec, sections 2.4, 2.6, 2.9, and 2.12
tags: [realtime, integration-test, benchmark, websocket]
---
# Real-server test and fan-out measurement

## Objective & Scope Boundary

One test file drives ticket issue, upgrade, frames, fan-out, recheck, and expiry through a running `vertebra-server` in both topologies. [^chapter-spec] One script records the fan-out cost before and after.

In scope: the new integration test, the measurement script, and `websockets` as a declared dev dependency. Out of scope: production code. A failure here is routed back to the owning task through `/flow:revise`, not patched in this task.

## Bounded Read Manifest

- `tests/integration/server/conftest.py`: `live_vertebra_server`, `LiveServerHandle`, `_reserve_ephemeral_port`, `_wait_until_healthy`, and how the fixture writes an app module and builds the command line and environment.
- `test_vertebra_server.py`: `test_vertebra_server_aborts_startup_when_lifespan_fails`, the model for a startup-failure assertion.
- `websocket.ts` and `live/index.ts`: the offered subprotocol order (application protocols first, then `vertebra.ticket.<ticket>`), the ticket POST body `{"topic": ...}`, and the check that the selected protocol is an application protocol.
- `pyproject.toml`: the dev dependency group. `websockets` is already locked as a transitive dependency.

## Contracts & Edge Cases

Test file `src/py/tests/integration/server/test_realtime_ingress.py` defines its own module-scoped fixture, parametrized over `("embedded", 1)` and `("shm", 2)` as topology and worker count. It reuses the conftest helpers by import and leaves the conftest unchanged.

The fixture app module:

- `App()` with `app.mount("/live", live)`, where `live = LiveStateTicketMount(audience="it", origins=WebViewOriginPolicy(dev_origins=("http://localhost:5173",)), authenticate=..., resolve_room=..., recheck_seconds=0.2, allow_insecure_loopback=True)`.
- `authenticate` accepts `Bearer verified` with a 60-second session and `Bearer brief` with a 1.5-second session.
- `resolve_room` returns a process-wide `LiveStateRoom("doc", Document(), publish_fn=live.publish)` for topic `doc`, and `None` once a marker file in the fixture directory exists. A file is used because an HTTP request in SHM mode can land on a worker other than the topic's home worker.
- `POST /bump` sets `room.state.title` to a 5,000-character string and awaits `room.broadcast_pending()`.
- `POST /revoke` creates the marker file.

Client side: `urllib.request` for HTTP, so the test does not depend on the ch07 HTTP client change; `websockets.sync.client.connect` with `subprotocols`, `origin`, and `additional_headers` for sockets. Server bind is `127.0.0.1`.

`tools/benchmarks/realtime_fanout.py`, run as a module, prints one table:

- Before: for subscriber counts 1, 100, and 1,000, the worker time per publication of a 5 KB frame through the ASGI path's `_forward_publications` loop with an in-memory `send`, measured with `time.perf_counter_ns` over 2,000 publications.
- After: the worker time of one `LiveStateTicketMount.publish` call for the same frame against a running embedded server, and the end-to-end delivery rate and median latency for 200 connected `websockets` clients over 1,000 publications.
- Ticket POST round-trip median over 2,000 requests on the embedded server.

Rules: no inline `#` comments in Python; Google-style docstrings; JSON through `vertebra.utils.serializers`.

## Test Matrix

| Test | Topologies | Asserts |
| --- | --- | --- |
| `test_ticket_upgrade_and_sync` | both | POST `/live/ticket` returns a 43-character ticket with `cache-control: no-store`; upgrade answers 101 with `vertebra.livestate.v1`; `SYNC_REQUEST` returns a binary `SYNC_RESPONSE` with the title |
| `test_ticket_is_single_use` | both | Second upgrade with the same ticket fails with HTTP 401 |
| `test_twenty_tickets_redeem_across_workers` | both | 20 sequential mint-and-upgrade rounds all succeed; in SHM this crosses workers |
| `test_wrong_origin_and_wrong_topic_are_rejected` | both | 403 for an unlisted origin; 401 for a ticket minted for another topic |
| `test_client_delta_fans_out_to_second_socket` | both | A sends `FIELD_SET`; A and B each receive the delta once, as binary |
| `test_server_broadcast_of_5kb_frame_reaches_all_sockets` | both | After `POST /bump`, both sockets receive a frame longer than 5,000 bytes; in SHM this exercises t09 |
| `test_recheck_closes_with_1008_after_revocation` | both | After `POST /revoke` the socket closes with code 1008 within two seconds |
| `test_session_expiry_closes_with_1008` | both | A `Bearer brief` socket closes with 1008 within three seconds |
| `test_text_frame_closes_with_1003` | embedded | Close code 1003 |
| `test_public_topic_endpoints_cannot_read_rooms` | embedded | A socket on `/__vertebra/ws/*` receives nothing during `POST /bump` |
| `test_embedded_multi_process_refuses_realtime_mounts` | embedded, 2 workers | The process exits non-zero and stderr names `--topology shm` |

`src/ts/vertebra-client/tests/live.test.ts` gains one case: the ticket transport accepts a server that selects `vertebra.livestate.v1` when the client offered `[vertebra.livestate.v1, vertebra.ticket.<ticket>]`, and rejects a server that echoes the ticket item. If an equivalent case exists, extend it instead of adding one. No TypeScript source changes.

## Verification

```bash
make dev
uv run --no-sync pytest src/py/tests/integration/server/test_realtime_ingress.py -q
cd src/ts/vertebra-client && bun x vitest run tests/live.test.ts
uv run --no-sync ruff check src/py/tests/integration/server/test_realtime_ingress.py tools/benchmarks/realtime_fanout.py
uv run --no-sync python -m tools.benchmarks.realtime_fanout
```

`make dev` builds the debug `vertebra-server` binary the fixture finds through `find_server_binary`. The pytest command finishes in under 60 seconds; the benchmark script is run once for the record and is not part of the chapter check.

## Acceptance Criteria

- All matrix tests pass in both topologies with zero skips.
- `uv lock` shows `websockets` as a direct dev dependency and no other resolution change.
- The table printed by `tools.benchmarks.realtime_fanout` is pasted into this worksheet. The "after" worker time per publication is flat across subscriber counts, and the "before" figure grows with them.
- Any production defect found is filed against its owning task through `/flow:revise ch08-native-realtime-auth`.

## Notes & Discoveries

- Done: `test_realtime_ingress.py` with all eleven matrix tests running in both topologies (21 passed, zero skips, 49 s); `websockets>=15.0` in the `test` group of `pyproject.toml`; `uv.lock` gains the four `websockets` entries under the project's `dev`/`test` requirements and nothing else. The local `uv` (0.10.10) rewrites every marker of a revision-5 lock, so the entries were added by hand; `uv lock --check` fails with that `uv` on the unmodified lock too.
- The `live.test.ts` case is parametrized: a server that selects `vertebra.livestate.v1` opens the transport, and one that selects the ticket item closes it without sending a frame.
- The debug `vertebra-server` in `src/rs/target/debug` links Python 3.13 when built without `PYO3_PYTHON`. The run used a binary built with `PYO3_PYTHON=.venv/bin/python CARGO_TARGET_DIR=src/rs/target/rt-py312` and `VERTEBRA_SERVER_BINARY` pointing at it. `make dev` exports `PYO3_PYTHON` and produces a matching binary.
- Fan-out table from `uv run --no-sync python -m tools.benchmarks.realtime_fanout` with `VERTEBRA_SERVER_BINARY` set to a release `vertebra-server` (`--features python,tls,compression,http3`, linked to the venv Python) and a release `_vertebra`, macOS arm64 M1 Max, CPython 3.12.13, 2026-11-29, load average 2.3 to 3.3, no other work running:

| Measurement | Value |
| --- | --- |
| ASGI worker time per 5 KB publication, 1 subscriber | 291 ns |
| ASGI worker time per 5 KB publication, 100 subscribers | 26,607 ns |
| ASGI worker time per 5 KB publication, 1,000 subscribers | 240,891 ns |
| Ingress worker time per `LiveStateTicketMount.publish` | 2,416 ns |
| Ingress deliveries per second, 200 sockets | 200,008 |
| Ingress median delivery latency, 200 sockets | 508.68 ms |
| Ticket POST median round trip | 0.22 ms |

- The ingress publish cost does not depend on the subscriber count; the ASGI cost grows linearly with it. The median latency measures a burst of 1,000 publications read by 200 sockets in one Python client process, so it is dominated by the client's read queue.

[^chapter-spec]: [Chapter spec](../spec.md), sections 2.4, 2.6, 2.9, and 2.12.
