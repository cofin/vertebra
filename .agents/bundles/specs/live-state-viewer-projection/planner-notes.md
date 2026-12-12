# Planner Notes: live-state-viewer-projection

## Files Written

- `spec.md`
- `tasks/t01-shared-encoding-and-fail-closed.md`
- `tasks/t02-ingress-acceptance-tests.md`
- `tasks/t03-broadcast-micro-benchmarks.md`
- `tasks/t04-projection-docs.md`

## Task Summaries

- t01: `LiveStateRoom` reuses canonical bytes and per-object encodings across visibility groups and the caller reply.
  - A delta projector error skips only the failing group.
  - `broadcast_pending` re-raises the error after the other groups publish.
  - A client frame only logs it.
  - The existing publish-isolation test is rewritten to the per-group contract.
- t02 (after t01): three ingress-seam tests through `RealtimeConnections`.
  - Fog-of-war board redaction and whisper isolation, both including projected `SYNC_REQUEST`.
  - Another group's projector error keeps the caller's socket open.
- t03: `make bench-micro` gains the `live_room_broadcast_unprojected` and `live_room_broadcast_projected` samples, and the expected-keys test is updated.
- t04: The usage guide, the changelog bullet, and the live-state knowledge chapter state the real default viewer key, shared encodings, fail-closed errors, and a whisper example.

## Root Spec Issues

- The issue targets release 0.11.0. The code already ships room-level `project_snapshot`, `project_delta`, `viewer_key`, viewer buckets, mount attach and detach, viewer-channel recheck, and projected `SYNC_REQUEST`, and the changelog already credits issue 309. This spec therefore covers only the remaining gaps (spec section 1.2).
- The usage guide describes the default viewer key as `"{tenant_id}:{subject}"`. The code also escapes the tenant and appends a grant digest. t04 corrects the guide.

## Decisions

- Projector errors (decided at review; the user can override at approval):
  - In a server-side `broadcast_pending`, the room skips the failing group, delivers to the others, and then re-raises the first projector error to the caller.
  - In a client frame, the room applies the caller's frame and serves the caller's group. It logs another group's projector failure with the group key and error, and does not re-raise it, so the client's socket stays open.

## Open Questions

- `LiveStateRoom._history` grows without bound for both projected and unprojected rooms, and `published_frames` copies the whole list. Bounding it would change public behavior, so it is out of scope here. Should this become a follow-up spec, for example with a `history_limit` option?
- Once this spec lands, issue 309 can be closed. The only acceptance criteria still open are the whisper and fog-of-war tests and the zero-overhead evidence, and this spec delivers both.
