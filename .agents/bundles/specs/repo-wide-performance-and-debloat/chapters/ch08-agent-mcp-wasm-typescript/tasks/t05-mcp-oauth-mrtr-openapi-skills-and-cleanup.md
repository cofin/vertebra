---
type: Task
id: "ch08:t05"
chapter_id: ch08-agent-mcp-wasm-typescript
title: "MCP OAuth proxy, MRTR, OpenAPI, skills, transforms, validator, and cleanup"
description: "Remove O(N) OAuthProxy lock pruning and redundant OS DNS offloads, fix CacheMRTRStore event-loop blocking and MRTRManager grant burning, harden skills/transforms/validator, and replace deepcopy across MCP modules."
status: stable
state: pending
priority: P1
verification_strategy: regression_tdd
worksheet_format: compact
depends_on:
  - "ch01:t08"
read_set:
  - src/py/vertebra/agent/mcp/oauth_proxy/proxy.py
  - src/py/vertebra/agent/mcp/oauth_proxy/models.py
  - src/py/vertebra/agent/mcp/openapi.py
  - src/py/vertebra/agent/mcp/mrtr.py
  - src/py/vertebra/agent/mcp/skills.py
  - src/py/vertebra/agent/mcp/transforms.py
  - src/py/vertebra/agent/mcp/validator.py
  - src/py/vertebra/agent/mcp/events.py
  - src/py/vertebra/agent/mcp/tasks.py
  - src/py/vertebra/agent/mcp/middleware.py
files:
  - src/py/vertebra/agent/mcp/oauth_proxy/proxy.py
  - src/py/vertebra/agent/mcp/oauth_proxy/models.py
  - src/py/vertebra/agent/mcp/oauth_proxy/oidc.py
  - src/py/vertebra/agent/mcp/oauth_proxy/verifiers.py
  - src/py/vertebra/agent/mcp/openapi.py
  - src/py/vertebra/agent/mcp/mrtr.py
  - src/py/vertebra/agent/mcp/skills.py
  - src/py/vertebra/agent/mcp/transforms.py
  - src/py/vertebra/agent/mcp/validator.py
  - src/py/vertebra/agent/mcp/events.py
  - src/py/vertebra/agent/mcp/tasks.py
  - src/py/vertebra/agent/mcp/middleware.py
  - src/py/vertebra/agent/mcp/experimental/files.py
  - src/py/vertebra/agent/mcp/experimental/interceptors.py
  - src/py/vertebra/agent/mcp/experimental/resource_operations.py
  - src/py/vertebra/agent/mcp/experimental/tool_annotations.py
  - src/py/vertebra/agent/mcp/experimental/variants.py
tests:
  - src/py/tests/unit/agent/mcp/test_oauth_proxy.py
  - src/py/tests/unit/agent/mcp/test_composition_and_openapi.py
  - src/py/tests/unit/agent/mcp/test_mrtr.py
  - src/py/tests/unit/agent/mcp/test_skills.py
  - src/py/tests/unit/agent/mcp/test_events.py
  - src/py/tests/unit/agent/mcp/test_tasks.py
  - src/py/tests/unit/agent/mcp/test_middleware.py
  - src/py/tests/unit/agent/mcp/experimental/test_bindings.py
estimated_loc: 520
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T21:00:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch08-spec
    resource: ../spec.md
    title: "Chapter 08 specification"
  - id: mcp-oauth
    resource: repo:src/py/vertebra/agent/mcp/oauth_proxy/proxy.py
    title: "OAuthProxy O(N) lock pruning and token lifecycle"
  - id: mcp-oauth-models
    resource: repo:src/py/vertebra/agent/mcp/oauth_proxy/models.py::_assert_safe_remote_url
    title: "OAuth proxy remote URL DNS validation and requester construction"
  - id: mcp-openapi
    resource: repo:src/py/vertebra/agent/mcp/openapi.py
    title: "OpenAPI tool per-call OS DNS offload"
  - id: mcp-mrtr
    resource: repo:src/py/vertebra/agent/mcp/mrtr.py
    title: "CacheMRTRStore blocking and MRTRManager.aconsume grant burn"
  - id: mcp-skills
    resource: repo:src/py/vertebra/agent/mcp/skills.py
    title: "SkillCatalog 3.14t locks, Skill.build path check, and dot-dirs"
  - id: mcp-transforms
    resource: repo:src/py/vertebra/agent/mcp/transforms.py
    title: "Template regex escaping and tool metadata preservation"
  - id: mcp-validator
    resource: repo:src/py/vertebra/agent/mcp/validator.py
    title: "Non-finite schema bounds validation"
  - id: mcp-events
    resource: repo:src/py/vertebra/agent/mcp/events.py
    title: "MCP events deepcopy elimination"
tags:
  - mcp
  - oauth
  - security
  - performance
  - debloat
---

# ch08:t05: MCP OAuth proxy, MRTR, OpenAPI, skills, transforms, validator, and cleanup

## Objective & Scope Boundary

Implement R8.5 across MCP OAuth proxy, OpenAPI tools, MRTR, skills, transforms, validator, and deepcopy/boilerplate consolidation (completing the `-1,730` to `-2,470` total MCP LOC target alongside `t03`–`t04`)[^ch08-spec]. Depends on `ch01:t08` because both touch `oauth_proxy/proxy.py` and `openapi.py`; explicitly exclude `ch01:t08`'s refresh-token burn-order fix and OpenAPI dot-segment path-traversal fix.

## Bounded Read Manifest

- `src/py/vertebra/agent/mcp/oauth_proxy/proxy.py` — `OAuthProxy._prune_expired` and token store capacity handling[^mcp-oauth].
- `src/py/vertebra/agent/mcp/oauth_proxy/models.py` — `_assert_safe_remote_url`, `_build_requester`, and shared OAuth proxy helpers[^mcp-oauth-models].
- `src/py/vertebra/agent/mcp/openapi.py` — per-call `resolve_os_host_ips` offload[^mcp-openapi].
- `src/py/vertebra/agent/mcp/mrtr.py` — `CacheMRTRStore`, `MRTRManager.aconsume`[^mcp-mrtr].
- `src/py/vertebra/agent/mcp/skills.py`, `transforms.py`, `validator.py` — catalog locking, template regex compilation, numeric bounds[^mcp-skills][^mcp-transforms][^mcp-validator].
- `src/py/vertebra/agent/mcp/{events,tasks,middleware}.py` and `experimental/*.py` — `copy.deepcopy` sites and shared helpers[^mcp-events].

## Contracts & Edge Cases

- **OAuth proxy & OpenAPI hot paths (`oauth_proxy/`, `openapi.py`)**:
  - Replace per-request O(N) `self._prune_expired` scans under `self._lock` in `OAuthProxy` with lazy head eviction on read/insert and full prune only when hitting capacity[^mcp-oauth].
  - Skip redundant `run_sync(resolve_os_host_ips, ...)` in `src/py/vertebra/agent/mcp/oauth_proxy/models.py::_assert_safe_remote_url` (called by `oauth_proxy/proxy.py`) and `openapi.py` when an owned native `AsyncHttpClient(address_policy="public")` handles connect-time DNS validation and no custom `dns_resolver` is configured; retain explicit checks for injected custom clients or custom resolvers[^mcp-oauth-models][^mcp-openapi].
- **MRTR correctness & async safety (`mrtr.py`)**:
  - Offload remote `SyncCacheStore` calls via `anyio.to_thread.run_sync` in `CacheMRTRStore` while keeping in-memory and SHM stores inline[^mcp-mrtr].
  - Validate request digest and `_validate_record_responses()` BEFORE consuming/burning the single-use grant in `MRTRManager.aconsume`; drop `deepcopy(requested)`[^mcp-mrtr].
- **Skills, transforms & validator hardening (`skills.py`, `transforms.py`, `validator.py`)**:
  - Protect `SkillCatalog` registry mutations and reads with a `threading.Lock` on `3.14t`; enforce identical `rel_path` traversal validation in `Skill.build` as `Skill.from_content`; skip dot-directories in `_load_directory`[^mcp-skills].
  - Escape literal template segments with `re.escape` around `{var}` placeholders in `transforms._compile_templates` and preserve `sync_to_thread` and DI metadata on transformed tools[^mcp-transforms].
  - Reject non-finite (`math.isnan`/`math.isinf`) numeric schema bounds (`minimum`, `maximum`, `multipleOf`, exclusive bounds) in `validator._validate_schema_bounds`[^mcp-validator].
- **Deepcopy removal & MCP consolidation**: Replace `copy.deepcopy` across `events.py`, `tasks.py`, `middleware.py`, and `experimental/*.py` with frozen `msgspec.Struct` or shallow JSON-value cloning, and consolidate shared helper boilerplate across `oauth_proxy/` and `experimental/`[^mcp-events].

## Test Matrix

| Case | File | Assertion |
|---|---|---|
| OAuth lazy prune & native DNS bypass | `test_oauth_proxy.py`, `test_composition_and_openapi.py` | High-volume auth codes avoid O(N) prune per call; owned `AsyncHttpClient(address_policy="public")` skips `resolve_os_host_ips` while custom clients keep checking. |
| MRTR remote sync offload & grant preservation | `test_mrtr.py` | Remote `SyncCacheStore` does not block event loop; invalid digest or response leaves grant unburned for valid retry. |
| Skills locking/paths, transforms regex & validator bounds | `test_skills.py`, `test_composition_and_openapi.py` | `Skill.build` rejects `../` paths; `_load_directory` skips `.git`; literal dots/brackets in URI templates match literally; `NaN`/`inf` bounds raise validation errors. |
| Deepcopy elimination & experimental bindings | `test_events.py`, `test_tasks.py`, `test_middleware.py`, `experimental/test_bindings.py` | Payloads remain immutable to caller mutation without `copy.deepcopy` allocations. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/mcp/oauth_proxy src/py/vertebra/agent/mcp/openapi.py src/py/vertebra/agent/mcp/mrtr.py src/py/vertebra/agent/mcp/skills.py src/py/vertebra/agent/mcp/transforms.py src/py/vertebra/agent/mcp/validator.py src/py/vertebra/agent/mcp/events.py src/py/vertebra/agent/mcp/tasks.py src/py/vertebra/agent/mcp/middleware.py src/py/vertebra/agent/mcp/experimental
uv run --no-sync mypy src/py/vertebra/agent/mcp/oauth_proxy src/py/vertebra/agent/mcp/openapi.py src/py/vertebra/agent/mcp/mrtr.py src/py/vertebra/agent/mcp/skills.py src/py/vertebra/agent/mcp/transforms.py src/py/vertebra/agent/mcp/validator.py src/py/vertebra/agent/mcp/events.py src/py/vertebra/agent/mcp/tasks.py src/py/vertebra/agent/mcp/middleware.py src/py/vertebra/agent/mcp/experimental
uv run --no-sync pytest src/py/tests/unit/agent/mcp/test_oauth_proxy.py src/py/tests/unit/agent/mcp/test_composition_and_openapi.py src/py/tests/unit/agent/mcp/test_mrtr.py src/py/tests/unit/agent/mcp/test_skills.py src/py/tests/unit/agent/mcp/test_events.py src/py/tests/unit/agent/mcp/test_tasks.py src/py/tests/unit/agent/mcp/test_middleware.py src/py/tests/unit/agent/mcp/experimental/test_bindings.py -q --tb=short
```

## Acceptance Criteria

- `OAuthProxy` and `openapi.py` skip per-request O(N) scans and redundant OS DNS offloads without weakening SSRF protection.
- `CacheMRTRStore` never blocks the asyncio loop on remote sync stores, and `MRTRManager.aconsume` validates before burning grants.
- `SkillCatalog`, `transforms.py`, and `validator.py` pass all path, regex, metadata, `3.14t`, and non-finite bound tests; combined `t03`–`t05` MCP reduction hits `-1,730` to `-2,470` LOC.

[^ch08-spec]: `../spec.md`
[^mcp-oauth]: `src/py/vertebra/agent/mcp/oauth_proxy/proxy.py`
[^mcp-oauth-models]: `src/py/vertebra/agent/mcp/oauth_proxy/models.py::_assert_safe_remote_url`
[^mcp-openapi]: `src/py/vertebra/agent/mcp/openapi.py`
[^mcp-mrtr]: `src/py/vertebra/agent/mcp/mrtr.py`
[^mcp-skills]: `src/py/vertebra/agent/mcp/skills.py`
[^mcp-transforms]: `src/py/vertebra/agent/mcp/transforms.py`
[^mcp-validator]: `src/py/vertebra/agent/mcp/validator.py`
[^mcp-events]: `src/py/vertebra/agent/mcp/events.py`
