---
type: Task
id: "ch08:t37"
chapter_id: ch08-annotations-docs-verification
title: "Curate serialization patterns, mounted apps, server limitations, and hot-path dispatch chapters"
description: "Update serialization-and-utils.md, mounted-vertebra-apps.md, server-runtime-limitations.md, and hot-path-and-async-dispatch.md for msgspec>=0.23.0 unified serializer pool, PyO3 Router replacing _route_matcher.py, _mount_pipeline.py rewritten onto native mount hooks, unified discovery, VRE2 wire updates, and post-ch06 paths."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: documentation_validation
depends_on:
  - "ch08:t26"
read_set:
  - ".agents/bundles/knowledge/patterns/python/serialization-and-utils.md:60-175"
  - ".agents/bundles/knowledge/domains/server/mounted-vertebra-apps.md:1-101"
  - ".agents/bundles/knowledge/domains/server/server-runtime-limitations.md:1-110"
  - ".agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md:40-105"
files:
  - .agents/bundles/knowledge/patterns/python/serialization-and-utils.md
  - .agents/bundles/knowledge/domains/server/mounted-vertebra-apps.md
  - .agents/bundles/knowledge/domains/server/server-runtime-limitations.md
  - .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
tests: []
estimated_loc: 215
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: a053cd41
sources:
  - id: py-serialization
    resource: "repo:.agents/bundles/knowledge/patterns/python/serialization-and-utils.md"
    title: "Python serialization and utility conventions chapter"
  - id: mounted-apps
    resource: "repo:.agents/bundles/knowledge/domains/server/mounted-vertebra-apps.md"
    title: "Mounted Vertebra apps domain chapter"
  - id: server-limits
    resource: "repo:.agents/bundles/knowledge/domains/server/server-runtime-limitations.md"
    title: "Server runtime limitations chapter"
  - id: hot-path-dispatch
    resource: "repo:.agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md"
    title: "Hot-path caching and single-wake async dispatch chapter"
tags:
  - okf-docs
  - serialization
  - mounts
  - server
---

# ch08:t37 — Curate Serialization Patterns, Mounted Apps, Server Limitations, and Hot-Path Dispatch Chapters

## Objective & Scope Boundary

Update `.agents/bundles/knowledge/patterns/python/serialization-and-utils.md`, `.agents/bundles/knowledge/domains/server/mounted-vertebra-apps.md`, `.agents/bundles/knowledge/domains/server/server-runtime-limitations.md`, and `.agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md` to reflect shipped `ch01`, `ch02`, `ch04`, `ch05`, and `ch06` changes, remove deleted `server/_route_matcher.py` references, and document `server/_mount_pipeline.py` as rewritten onto native Rust mount hooks[^py-serialization][^mounted-apps][^server-limits][^hot-path-dispatch].

## Bounded Read Manifest

- `.agents/bundles/knowledge/patterns/python/serialization-and-utils.md:60-175` — serializer pool, codecs, and schema hydration sections.
- `.agents/bundles/knowledge/domains/server/mounted-vertebra-apps.md:1-101` — full chapter referencing `_route_matcher.py`, `_mount_pipeline.py`, and `_INSTANCES`.
- `.agents/bundles/knowledge/domains/server/server-runtime-limitations.md:1-110` — `VRES`/`VRSF` framing and mounted-discovery limitations.
- `.agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md:40-105` — `sources:` and links referencing moved `framework/_app.py`, `server/_responses.py`, and `server/worker.py`.

## Contracts & Edge Cases

- **`serialization-and-utils.md`**: Document `msgspec>=0.23.0` (`#345`), unified thread-local encoder pool keyed by `(enc_hook, decimal_format, uuid_format)`, O(1) writable buffer export probe, zero-copy `Buffer | str` decode, `encode_lines`/`decode_lines`, `to_json_builtins`, `msgspec.Raw`, `TypeForm`, `msgspec.msgpack.Ext`, bounded `TypeCodecRegistry._cache`, and `BaseStruct`/`FrozenBaseStruct` `gc=True` default (`ch02`).
- **`mounted-vertebra-apps.md`**: Remove deleted `server/_route_matcher.py` source and prose; describe `server/_mount_pipeline.py` as retained as a thin orchestrator rewritten onto native Rust mount capture hooks (`WsgiMountCapture`, `RsgiMountProtocol`, `AsgiStreamChannel`) with its pure-Python protocol shims deleted (`ch04:t23`); document PyO3 `Router`, flattened eager mounted routes in ingress `RouteTable`, unified SHA-256 ETag discovery removing `_INSTANCES`/`_BUILDING_MOUNT_TARGET`/`_worker_discovery_paths`, `_asgi/_ws_bridge.py` owner-checked pop and cancellation safety, and post-`ch06` `server/worker/` + `framework/app/` paths.
- **`server-runtime-limitations.md`**: Replace `VRES`/`VRSF` with `VRE2` (removing small-frame flag loss `#359`), update `init_transport(mode)` signature, remove resolved mounted-discovery limitations, and repair moved `sources:` paths (`framework/app/`, `server/worker/`, `transport/mod.rs`).
- **`hot-path-and-async-dispatch.md`**: Repair `sources[].resource` and Markdown links for moved post-`ch06` paths (`framework/_app.py` -> `framework/app/__init__.py`, `server/_responses.py` -> `server/responses/__init__.py`, `server/worker.py` -> `server/worker/__init__.py`), and document `ch04` Python dispatch fast paths (`_RETURN_KIND_CACHE`, `DIContext._create_fast`, `TestResponseSink`, synchronous `AsgiSend`, `AsgiStreamChannel`).
- Keep truth blocks `<= 40` lines, stamp `verified[0]` with `verified[0].at >= generated.at` (OKF section 5.3 trust currency), and verify zero broken `sources:` URIs or relative links.

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| OKF, source URIs & privacy | Targeted `ReviewSetupValidator` (`bundles`, `privacy`) on these 4 files | Exits `0` |

## Verification

```bash
uv run --no-sync python -c 'from pathlib import Path; import sys; from tools.scripts.review_setup.validator import ReviewSetupValidator; targets = set(sys.argv[1:]); issues = [i for i in ReviewSetupValidator(Path.cwd()).validate(frozenset({"bundles", "privacy"})) if i.path in targets]; print("\n".join(i.format() for i in issues)); sys.exit(1 if issues else 0)' .agents/bundles/knowledge/patterns/python/serialization-and-utils.md .agents/bundles/knowledge/domains/server/mounted-vertebra-apps.md .agents/bundles/knowledge/domains/server/server-runtime-limitations.md .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
```

## Acceptance Criteria

- [x] Deleted `server/_route_matcher.py` is removed from `sources:` and prose, and `server/_mount_pipeline.py` is documented accurately as rewritten onto native Rust mount hooks.
- [x] All four chapters match shipped code with `verified[0].at >= generated.at`, and targeted `ReviewSetupValidator` (`bundles`, `privacy`) exits `0`.
