---
type: Task
id: "ch08:t41"
chapter_id: ch08-annotations-docs-verification
title: "Curate worker protocols, MCP/A2A harness, database driver limitations, and plugin limitations chapters"
description: "Update worker-and-protocols.md, mcp-and-a2a-protocol-harness.md, database-driver-limitations.md, and plugin-limitations.md for ch04-ch06 split worker/agent/security packages, native mount hooks, unified SSRF IP guards, and DuckDB statement-reuse benchmark updates."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: documentation_validation
depends_on:
  - "ch08:t26"
read_set:
  - ".agents/bundles/knowledge/domains/server/worker-and-protocols.md:35-140"
  - ".agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md:60-170"
  - ".agents/bundles/knowledge/domains/data/database-driver-limitations.md:60-170"
  - ".agents/bundles/knowledge/domains/framework/plugin-limitations.md:25-85"
files:
  - .agents/bundles/knowledge/domains/server/worker-and-protocols.md
  - .agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md
  - .agents/bundles/knowledge/domains/data/database-driver-limitations.md
  - .agents/bundles/knowledge/domains/framework/plugin-limitations.md
tests: []
estimated_loc: 175
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: a053cd41
sources:
  - id: worker-domain
    resource: "repo:.agents/bundles/knowledge/domains/server/worker-and-protocols.md"
    title: "Python server and worker protocols chapter"
  - id: mcp-domain
    resource: "repo:.agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md"
    title: "Agentic harness, MCP, and A2A domain chapter"
  - id: db-limits
    resource: "repo:.agents/bundles/knowledge/domains/data/database-driver-limitations.md"
    title: "Database driver limitations chapter"
  - id: plugin-limits
    resource: "repo:.agents/bundles/knowledge/domains/framework/plugin-limitations.md"
    title: "Built-in plugin limitations chapter"
tags:
  - okf-docs
  - worker
  - agent
  - database
---

# ch08:t41 — Curate Worker Protocols, MCP/A2A Harness, Database Driver Limitations, and Plugin Limitations Chapters

## Objective & Scope Boundary

Update `.agents/bundles/knowledge/domains/server/worker-and-protocols.md`, `.agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md`, `.agents/bundles/knowledge/domains/data/database-driver-limitations.md`, and `.agents/bundles/knowledge/domains/framework/plugin-limitations.md` to reflect `ch04`, `ch05`, and `ch06` structural splits, deduplication, and DuckDB/SQLite performance outcomes[^worker-domain][^mcp-domain][^db-limits][^plugin-limits].

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/server/worker-and-protocols.md:35-140` — worker package layout, ASGI/RSGI/WSGI runners, and `sources:`.
- `.agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md:60-170` — MCP/A2A module layout, SSRF guards, and `sources:`.
- `.agents/bundles/knowledge/domains/data/database-driver-limitations.md:60-170` — DuckDB comparator notes, queue store sources, and driver caveats.
- `.agents/bundles/knowledge/domains/framework/plugin-limitations.md:25-85` — `sources:` and links referencing moved `security/plugin.py`, `auth/oauth_accounts.py`, and `server/_responses.py`.

## Contracts & Edge Cases

- **`worker-and-protocols.md`**: Update `server/worker.py` -> `server/worker/{__init__,runner,runtime,mounts,lifespan}.py` and `server/_responses.py` -> `server/responses/` (`ch06`), document native `AsgiStreamChannel`/`WsgiMountCapture`/`RsgiMountProtocol` and `TestResponseSink` replacing `dispatch_batch(submit=...)` and pure-Python `_mount_pipeline.py` shims (noting `_mount_pipeline.py` stays on disk as a thin orchestrator on native mount hooks per `ch04:t23`), and update `sources:`.
- **`mcp-and-a2a-protocol-harness.md`**: Document unified `agent/core/_validation.py` SSRF IP guards and `framework/auth/_common.py` (`ch05`), `msgspec.Raw` in `agent/core/jsonrpc.py` + `to_json_builtins` (`ch02`), and split `agent/mcp/{oauth_proxy,client,registry}/` + `agent/a2a/service/` packages (`ch06`).
- **`database-driver-limitations.md`**: Update DuckDB statement-reuse outcome (`Connection::prepare_cached`, removal of `:memory:` `parquet`/`httpfs` autoload, updated comparator allow-list notes from `ch04:t03`) and update queue store `sources:` (`db/driver/_sql_queue.py`) if moved or slimmed in `ch05`.
- **`plugin-limitations.md`**: Repair moved post-`ch06` `sources[].resource` entries and links (`framework/security/plugin.py` -> `framework/security/_plugin/core.py`, `framework/auth/oauth_accounts.py` -> `framework/auth/oauth_accounts/__init__.py`, `server/_responses.py` -> `server/responses/__init__.py`) and verify security/stores/plugin notes remain accurate.
- Keep truth blocks `<= 40` lines, stamp `verified[0].at >= generated.at` (OKF section 5.3 trust currency), and verify zero broken `sources:` or links.

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| OKF, source URIs & privacy | Targeted `ReviewSetupValidator` (`bundles`, `privacy`) on these 4 files | Exits `0` |

## Verification

```bash
uv run --no-sync python -c 'from pathlib import Path; import sys; from tools.scripts.review_setup.validator import ReviewSetupValidator; targets = set(sys.argv[1:]); issues = [i for i in ReviewSetupValidator(Path.cwd()).validate(frozenset({"bundles", "privacy"})) if i.path in targets]; print("\n".join(i.format() for i in issues)); sys.exit(1 if issues else 0)' .agents/bundles/knowledge/domains/server/worker-and-protocols.md .agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md .agents/bundles/knowledge/domains/data/database-driver-limitations.md .agents/bundles/knowledge/domains/framework/plugin-limitations.md
```

## Acceptance Criteria

- [x] All four chapters accurately document post-`ch04`/`ch05`/`ch06` modules, limitations, live `sources[].resource` paths, and `verified[0].at >= generated.at`.
- [x] Targeted `ReviewSetupValidator` (`bundles`, `privacy`) exits `0` with zero errors.
