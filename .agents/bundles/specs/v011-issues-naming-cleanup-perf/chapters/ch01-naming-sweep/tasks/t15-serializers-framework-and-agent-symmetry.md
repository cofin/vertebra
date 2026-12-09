---
type: Task
id: "ch01-naming-sweep:t15"
chapter_id: ch01-naming-sweep
title: "Rename serializer codecs and framework/agent Sync/Memory/KV symmetry classes"
description: "Rename ZeroCopyCodecRegistry, TypeAdapterPlan, PasskeyMemoryStore, StoreRateLimiter, agent CacheSessionStore, MCPContinuationStore, SkillSource, _NativeStream, and _PySchemaDigestCache with zero aliases."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: characterization
depends_on:
  - "ch01-naming-sweep:t01"
read_set:
  - "src/py/vertebra/utils/serializers/__init__.py:75-96"
  - "src/py/vertebra/utils/serializers/_zero_copy.py:275-310"
  - "src/py/vertebra/extensions/alchemy/cache.py:12-25"
  - "src/py/vertebra/extensions/alchemy/cache.py:230-245"
  - "src/py/vertebra/extensions/alchemy/cache.py:490-505"
  - "src/py/vertebra/extensions/alchemy/cache.py:618-648"
  - "src/py/vertebra/extensions/sqlspec/_driver/base.py:38-50"
  - "src/py/vertebra/extensions/sqlspec/_driver/base.py:828-840"
  - "src/py/vertebra/framework/auth/__init__.py:1-50"
  - "src/py/vertebra/framework/auth/passkeys.py:165-210"
  - "src/py/vertebra/framework/security/__init__.py:240-265"
  - "src/py/vertebra/framework/security/rate_limit.py:295-330"
  - "src/py/vertebra/agent/__init__.py:135-160"
  - "src/py/vertebra/agent/sessions.py:1-55"
  - "src/py/vertebra/agent/mcp/mrtr.py:375-400"
  - "src/py/vertebra/agent/mcp/skills.py:905-995"
  - "src/py/vertebra/agent/mcp/stdio_bridge.py:165-185"
  - "src/py/vertebra/agent/mcp/stdio_bridge.py:250-275"
  - "src/py/vertebra/agent/core/schema.py:1290-1351"
files:
  - src/py/vertebra/utils/serializers/__init__.py
  - src/py/vertebra/utils/serializers/_zero_copy.py
  - src/py/vertebra/db/_rows.py
  - src/py/vertebra/framework/params/_request.py
  - src/py/vertebra/framework/procedures.py
  - src/py/vertebra/wasm/__init__.py
  - src/py/vertebra/extensions/alchemy/cache.py
  - src/py/vertebra/extensions/sqlspec/_driver/base.py
  - src/py/vertebra/framework/auth/__init__.py
  - src/py/vertebra/framework/auth/passkeys.py
  - src/py/vertebra/framework/security/__init__.py
  - src/py/vertebra/framework/security/rate_limit.py
  - src/py/vertebra/agent/__init__.py
  - src/py/vertebra/agent/sessions.py
  - src/py/vertebra/agent/mcp/__init__.py
  - src/py/vertebra/agent/mcp/mrtr.py
  - src/py/vertebra/agent/mcp/skills.py
  - src/py/vertebra/agent/mcp/stdio_bridge.py
  - src/py/vertebra/agent/core/schema.py
tests:
  - src/py/tests/unit/utils/test_serializers.py
  - src/py/tests/unit/framework/test_passkeys.py
  - src/py/tests/integration/framework/test_passkey_browser.py
  - src/py/tests/unit/framework/security/test_principal.py
  - src/py/tests/unit/framework/security/test_security_platform_runtime.py
  - src/py/tests/unit/agent/test_sessions.py
  - src/py/tests/unit/agent/core/test_schema.py
  - src/py/tests/unit/agent/mcp/test_skills.py
estimated_loc: 120
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-serializers
    resource: src/py/vertebra/utils/serializers/_zero_copy.py
    title: "Type codec registry and codec plan"
  - id: src-passkeys
    resource: src/py/vertebra/framework/auth/passkeys.py
    title: "Passkey memory store"
  - id: src-agent-sessions
    resource: src/py/vertebra/agent/sessions.py
    title: "Agent KV session store"
tags:
  - naming
  - python
  - serializers
  - security
  - agent
---

# Task t15 — Rename serializer codecs and framework/agent Sync/Memory/KV symmetry classes

## Objective & Scope Boundary

Rename serializer codec registry classes [^src-serializers], passkey and rate-limit stores [^src-passkeys], and agent session/MCP/schema classes [^src-agent-sessions] with zero aliases. Atomically update every top-level runtime importer of `ZeroCopyCodecRegistry` (including `alchemy/cache.py` and `sqlspec/_driver/base.py`) so downstream tests stay importable. Leave `ZeroCopyServiceMixin` in `alchemy/cache.py` for `t17`, `_Native*CursorContext` in `sqlspec/_driver/base.py` for `t18`, `TestClient` in `test_security_platform_runtime.py` for `t16`, and upstream `LitestarTestClient`/`StarletteTestClient` in `test_skills.py` untouched.

## Bounded Read Manifest

- `src/py/vertebra/utils/serializers/{__init__,_zero_copy}.py` — `ZeroCopyCodecRegistry`, `TypeAdapterPlan`, lazy export map (`__init__.py:75-96`).
- `src/py/vertebra/db/_rows.py`, `framework/params/_request.py`, `framework/procedures.py`, `wasm/__init__.py`, `extensions/alchemy/cache.py`, and `extensions/sqlspec/_driver/base.py` — all top-level `ZeroCopyCodecRegistry` callers.
- `src/py/vertebra/framework/auth/{__init__,passkeys}.py` — `PasskeyMemoryStore`.
- `src/py/vertebra/framework/security/{__init__,rate_limit}.py` — `StoreRateLimiter` and validation error at `rate_limit.py:315`.
- `src/py/vertebra/agent/{__init__,sessions,mcp/__init__,mcp/mrtr,mcp/skills,mcp/stdio_bridge,core/schema}.py` — `CacheSessionStore`, `MCPContinuationStore`, `SkillSource`, `_NativeStream`, `_PySchemaDigestCache` (`schema.py:1290-1351`).

## Contracts & Edge Cases

- Rename all 9 classes with zero aliases:
  - `ZeroCopyCodecRegistry` -> `TypeCodecRegistry`
  - `TypeAdapterPlan` -> `TypeCodecPlan`
  - `PasskeyMemoryStore` -> `MemoryPasskeyStore`
  - `StoreRateLimiter` -> `KVRateLimitStore` (update error message `"KVRateLimitStore.key_prefix must be non-empty"` at `rate_limit.py:315`)
  - `CacheSessionStore` -> `KVSessionStore` (in `vertebra.agent.sessions` and `vertebra.agent`; note this does not collide with `vertebra.framework.security.sessions.KVSessionStore`)
  - `MCPContinuationStore` -> `SyncMCPContinuationStore` (update error message at `mrtr.py:386`)
  - `SkillSource` -> `SyncSkillSource` (update `cast("SyncSkillSource", src)` and error messages at `skills.py:912,968,983,990`)
  - `_NativeStream` -> `_ResponseByteStream`
  - `_PySchemaDigestCache` -> `_FallbackSchemaDigestCache`
- Atomically update `ZeroCopyCodecRegistry` -> `TypeCodecRegistry` in `src/py/vertebra/extensions/alchemy/cache.py` (lines `16`, `235`, `495`, `621`, `624`, `642`) and `src/py/vertebra/extensions/sqlspec/_driver/base.py` (lines `43`, `832`).
- Keep all `__all__` tuples sorted alphabetically.

## Test Matrix

- Serializer, passkey, security principal/runtime, agent session, schema digest, and MCP skill unit tests.
- Ruff check on all touched serializer, framework, agent, alchemy, and sqlspec modules.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/utils/test_serializers.py src/py/tests/unit/framework/test_passkeys.py src/py/tests/unit/framework/security/test_principal.py src/py/tests/unit/agent/test_sessions.py src/py/tests/unit/agent/core/test_schema.py src/py/tests/unit/agent/mcp/test_skills.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/utils/serializers/ src/py/vertebra/framework/auth/ src/py/vertebra/framework/security/ src/py/vertebra/agent/ src/py/vertebra/extensions/alchemy/cache.py src/py/vertebra/extensions/sqlspec/_driver/base.py
```

## Acceptance Criteria

- Zero occurrences of the 9 legacy names remain in owned files and tests.
- `vertebra.agent.KVSessionStore` and `vertebra.framework.security.KVSessionStore` coexist cleanly in their separate packages.
- All verification commands exit `0`.

## Notes & Discoveries

- Updated `skills.py:912,968` error prefixes from `SkillSource` to `AsyncSkillSource` (both are inside `_is_dynamic_async_source(src)` branches) and `skills.py:990` to `SyncSkillSource` (sync branch).
- `make lint` was not run directly because its `_lint-fix` target mutates undeclared polyglot files while other `ch01-naming-sweep` tasks remain uncommitted; ran read-only `ruff check`, `ruff format --check`, `mypy`, and `pyright` across all 27 owned source and test files instead (all exited `0`).
- `src/py/tests/integration/framework/test_passkey_browser.py` collected cleanly and skipped at runtime because `VERTEBRA_CHROME_FOR_TESTING` is unset in this environment.
- Active docs references in `docs/usage/framework-features.md` and `docs/usage/native-webview-identity.md` remain untouched for `ch01-naming-sweep:t23`.

[^src-serializers]: `src/py/vertebra/utils/serializers/_zero_copy.py` — Type codec registry and codec plan.
[^src-passkeys]: `src/py/vertebra/framework/auth/passkeys.py` — Passkey memory store.
[^src-agent-sessions]: `src/py/vertebra/agent/sessions.py` — Agent KV session store.
