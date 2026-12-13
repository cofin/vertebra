---
type: Task
id: "ch08:t39"
chapter_id: ch08-annotations-docs-verification
title: "Curate object storage, distributed queues/email, framework routing, and live-state chapters"
description: "Update object-storage.md, distributed-queues-and-email.md, routing-and-app.md, and live-state.md for cached local storage root, single-runtime ObjectStoreEngine, consolidated _sql_queue.py, unified KV stores, framework/app/ and storage/_store/ package splits, Litestar routing rules, and OKF section 5.3 trust currency."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: documentation_validation
depends_on:
  - "ch08:t26"
read_set:
  - ".agents/bundles/knowledge/domains/storage/object-storage.md:90-198"
  - ".agents/bundles/knowledge/domains/framework/distributed-queues-and-email.md:60-174"
  - ".agents/bundles/knowledge/domains/framework/routing-and-app.md:1-45"
  - ".agents/bundles/knowledge/domains/framework/routing-and-app.md:90-220"
  - ".agents/bundles/knowledge/domains/framework/live-state.md:40-85"
files:
  - .agents/bundles/knowledge/domains/storage/object-storage.md
  - .agents/bundles/knowledge/domains/framework/distributed-queues-and-email.md
  - .agents/bundles/knowledge/domains/framework/routing-and-app.md
  - .agents/bundles/knowledge/domains/framework/live-state.md
tests: []
estimated_loc: 200
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: a053cd41
sources:
  - id: storage-doc
    resource: "repo:.agents/bundles/knowledge/domains/storage/object-storage.md"
    title: "Object storage domain chapter"
  - id: queues-doc
    resource: "repo:.agents/bundles/knowledge/domains/framework/distributed-queues-and-email.md"
    title: "Distributed queues and email domain chapter"
  - id: routing-doc
    resource: "repo:.agents/bundles/knowledge/domains/framework/routing-and-app.md"
    title: "Framework routing and app domain chapter"
  - id: live-state-doc
    resource: "repo:.agents/bundles/knowledge/domains/framework/live-state.md"
    title: "Live state synchronization domain chapter"
tags:
  - okf-docs
  - storage
  - queues
  - framework
---

# ch08:t39 — Curate Object Storage, Distributed Queues/Email, Framework Routing, and Live-State Chapters

## Objective & Scope Boundary

Update `.agents/bundles/knowledge/domains/storage/object-storage.md`, `.agents/bundles/knowledge/domains/framework/distributed-queues-and-email.md`, `.agents/bundles/knowledge/domains/framework/routing-and-app.md`, and `.agents/bundles/knowledge/domains/framework/live-state.md` to reflect `ch01`–`ch06` changes, post-`ch06` package paths (`storage/_store/`, `framework/app/`, `testing/_base.py`), and OKF section 5.3 trust currency[^storage-doc][^queues-doc][^routing-doc][^live-state-doc].

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/storage/object-storage.md:90-198` — local store root resolution, `ObjectStoreEngine`, and `sources:`.
- `.agents/bundles/knowledge/domains/framework/distributed-queues-and-email.md:60-174` — SQL queue stores, KV stores, email receipts, and `sources:`.
- `.agents/bundles/knowledge/domains/framework/routing-and-app.md:1-45` — frontmatter (`generated.at` vs `verified[0].at` causing `I204`) and `sources:`.
- `.agents/bundles/knowledge/domains/framework/routing-and-app.md:90-220` — `Vertebra` app, mounts, discovery, responses, and `sources:`.
- `.agents/bundles/knowledge/domains/framework/live-state.md:40-85` — `sources:` referencing moved `src/py/vertebra/testing/_client.py`.

## Contracts & Edge Cases

- **`object-storage.md`**: Document cached local storage root `realpath` in `_resolve_local`, GIL-released calling-thread local reads, single native `memory://` put, unified single Tokio runtime in `ObjectStoreEngine` (`ch04`), and split `storage/_store/` package paths (`ch06`: `src/py/vertebra/storage/_store/__init__.py`).
- **`distributed-queues-and-email.md`**: Document shared `db/driver/_sql_queue.py` dialect base replacing 6,674 LOC of duplicated SQL queue code, `framework/queues/_shm_ops.py`, unified `AsyncCacheStore` KV seam (`src/py/vertebra/cache/_async.py`, `cache/_backends.py`), trimmed `extensions/litestar/queues/` wrappers, `EmailService.send -> EmailReceipt`, removal of `MemoryQueueBackend.release_identity` (`ch05`), single-pass typed `decode_json` envelopes (`ch02`), and split `queues/service/` paths (`ch06`).
- **`routing-and-app.md`**: Document split `framework/app/` and `vertebra-http/src/assets/` package paths (`ch06`), refresh the deleted `_with_route_content_type` symbol anchor at line 114 (`src-server-handler-spec-content-type`) to target `_attach_route_content_type` in `src/py/vertebra/server/_handler_spec.py` (`ch01:t17`), document Litestar path normalization (`#356`), parameterized mounts (`#349`), flattened mounted routes, removal of `_INSTANCES`/`_BUILDING_MOUNT_TARGET`, MsgPack `type_encoders` (`#350`), media-type 500 errors (`#351`), and `RawJsonResponse`/`RawMsgPackResponse` direct returns (`ch03`). Explicitly clear the `I204` (`lost_trust_concepts`) finding by stamping `verified[0].at >= generated.at`.
- **`live-state.md`**: Update `live-test-client` source resource from deleted `src/py/vertebra/testing/_client.py` to `src/py/vertebra/testing/_base.py` (or `src/py/vertebra/testing/_sync.py`) after `ch06:t11`, and reflect `ch03` `framework/live.py` codec cleanup.
- Update all `sources[].resource` paths and links to live post-`ch06` paths, keep truth blocks `<= 40` lines, and stamp `verified[0].at >= generated.at` across all four files (OKF section 5.3 trust currency).

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| OKF, source URIs & privacy | Targeted `ReviewSetupValidator` (`bundles`, `privacy`) on these 4 files | Exits `0` |

## Verification

```bash
uv run --no-sync python -c 'from pathlib import Path; import sys; from tools.scripts.review_setup.validator import ReviewSetupValidator; targets = set(sys.argv[1:]); issues = [i for i in ReviewSetupValidator(Path.cwd()).validate(frozenset({"bundles", "privacy"})) if i.path in targets]; print("\n".join(i.format() for i in issues)); sys.exit(1 if issues else 0)' .agents/bundles/knowledge/domains/storage/object-storage.md .agents/bundles/knowledge/domains/framework/distributed-queues-and-email.md .agents/bundles/knowledge/domains/framework/routing-and-app.md .agents/bundles/knowledge/domains/framework/live-state.md
```

## Acceptance Criteria

- [x] All four domain chapters accurately document storage (`storage/_store/`), queues/email, framework routing, and live-state changes with live post-`ch06` `sources:`.
- [x] `verified[0].at >= generated.at` holds on all four files (clearing `I204` on `routing-and-app.md`) and targeted `ReviewSetupValidator` (`bundles`, `privacy`) exits `0`.
