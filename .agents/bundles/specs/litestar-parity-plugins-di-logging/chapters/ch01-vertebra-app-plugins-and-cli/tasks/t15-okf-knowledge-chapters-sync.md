---
type: Task
id: "ch01-vertebra-app-plugins-and-cli:t15"
chapter_id: ch01-vertebra-app-plugins-and-cli
title: "Sync OKF Knowledge Chapters (cli.md, routing-and-app.md, subdomains.md, live-state.md, codegen-and-inertia.md, ingress-and-routing.md)"
description: "Fix the vertebra.cli_plugins entry-point group drift in cli.md and update all six OKF knowledge chapters referencing App for Vertebra, AppConfig, six plugin protocols, PluginRegistry, built-in plugins, and vtb info/routes/schema."
worksheet_format: compact
status: draft
state: completed
priority: P2
verification_strategy: documentation_validation
depends_on:
  - "ch01-vertebra-app-plugins-and-cli:t05"
  - "ch01-vertebra-app-plugins-and-cli:t06"
  - "ch01-vertebra-app-plugins-and-cli:t07"
  - "ch01-vertebra-app-plugins-and-cli:t08"
  - "ch01-vertebra-app-plugins-and-cli:t09"
  - "ch01-vertebra-app-plugins-and-cli:t10"
  - "ch01-vertebra-app-plugins-and-cli:t14"
read_set:
  - ".agents/bundles/knowledge/domains/framework/cli.md:75-119"
  - ".agents/bundles/knowledge/domains/framework/routing-and-app.md:67-119"
  - ".agents/bundles/knowledge/domains/framework/subdomains.md:100-140"
  - ".agents/bundles/knowledge/domains/framework/live-state.md:60-75"
  - ".agents/bundles/knowledge/architecture/frontend/codegen-and-inertia.md:1-125"
  - ".agents/bundles/knowledge/architecture/http/ingress-and-routing.md:110-125"
files:
  - .agents/bundles/knowledge/domains/framework/cli.md
  - .agents/bundles/knowledge/domains/framework/routing-and-app.md
  - .agents/bundles/knowledge/domains/framework/subdomains.md
  - .agents/bundles/knowledge/domains/framework/live-state.md
  - .agents/bundles/knowledge/architecture/frontend/codegen-and-inertia.md
  - .agents/bundles/knowledge/architecture/http/ingress-and-routing.md
tests: []
estimated_loc: 135
plan_revision: 2
plan_commit: a62dae6
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-11-30T17:02:00Z"
updated_at: "2026-11-30T17:35:00Z"
sources:
  - id: vtb-cli-doc
    resource: .agents/bundles/knowledge/domains/framework/cli.md
    title: "OKF CLI knowledge chapter"
tags:
  - docs
  - okf
  - cli
  - framework
commit: 396c1685
---

# t15: Sync OKF Knowledge Chapters (`cli.md`, `routing-and-app.md`, `subdomains.md`, `live-state.md`, `codegen-and-inertia.md`, `ingress-and-routing.md`)

## Objective & Scope Boundary

Update all six affected OKF knowledge chapters in present tense to reflect Chapter 01's delivered architecture, remove every stray `vertebra.App` / `App` container reference, and fix the `vertebra.cli_plugins` entry-point drift.

Out of scope: user-facing `docs/` and `README.md` (`t16`).

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/framework/cli.md:75-119` (line 81 `vertebra.cli_plugins` drift, command matrix, plugin registry summary)
- `.agents/bundles/knowledge/domains/framework/routing-and-app.md:67-119` (`App` container description, lazy exports)
- `.agents/bundles/knowledge/domains/framework/subdomains.md:100-140` (framework subdomains and first-party plugins)
- `.agents/bundles/knowledge/domains/framework/live-state.md:60-75` (line 68 `Vertebra App`)
- `.agents/bundles/knowledge/architecture/frontend/codegen-and-inertia.md:1-125` (lines 4, 85, 91, 95, 118 `App` / `vertebra.App`)
- `.agents/bundles/knowledge/architecture/http/ingress-and-routing.md:110-125` (line 119 `wrapped in App at /`)

## Contracts & Edge Cases

- `cli.md`:
  - Fix `vertebra.cli_plugins` to `vertebra.cli` in the truth block and body.
  - Add `vtb info`, `vtb routes`, and `vtb schema` (`src/py/vertebra/cli/inspect_cmd.py`) to the command matrix and `sources[]` / footnotes.
  - Document `VertebraGroup.group_class = VertebraGroup`, single-pass entry-point scanning with warning/debug diagnostics, `get_command` app-load error surfacing, and the `Vertebra` container rename.
- `routing-and-app.md`:
  - Replace `App` with `Vertebra` across the truth block and tables.
  - Add `_config.py` (`AppConfig`) and `_plugins.py` (`InitPlugin`, `CLIPlugin`, `ReceiveRoutePlugin`, `SerializationPlugin`, `DIPlugin`, `OpenAPISchemaPlugin`, `PluginRegistry`, `MsgspecDIPlugin`) to `sources[]`, footnotes, and Section 1.
- `subdomains.md`:
  - Document the built-in plugin classes (`MsgspecDIPlugin`, `OpenAPIPlugin`, `AsyncAPIPlugin`, `AutowirePlugin`, `QueuePlugin`, `ChannelsPlugin`, `SecurityPlugin`, `EmailPlugin`, `DatabasePlugin`, plus updated `AgentPlugin`, `CodegenPlugin`, `BrokerPlugin`).
- `live-state.md`: update line 68 `Vertebra App` to `Vertebra`.
- `codegen-and-inertia.md`: update lines 4, 85, 91, 95 (`App.routes`), and 118 (`vertebra.App`) to `Vertebra` / `vertebra.Vertebra`.
- `ingress-and-routing.md`: update line 119 `wrapped in App at /` to `wrapped in Vertebra at /`.
- Maintain OKF v0.2 invariants: bounded truth blocks (`<= 40` lines), zero standalone `---` rules in bodies, valid relative links, matching `sources[]` and `[^id]:` footnotes.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Entry-point group accuracy | Check `cli.md` for `vertebra.cli_plugins` | Zero occurrences; `vertebra.cli` documented |
| Zero stale `App` container refs | `git grep -E 'vertebra\.App|Vertebra.*\`App\`|wrapped in \`App\`' .agents/bundles/knowledge/` | Zero matches |
| OKF bundle & review check | `make review-check` and `bb validate --workspace . --json` | Zero broken links, frontmatter errors, or footnote mismatches |

## Verification

```bash
make review-check
bb validate --workspace . --json
```

## Acceptance Criteria

- All six OKF chapters pass `make review-check` and `bb validate --workspace . --json` with zero errors.
- Zero references to `vertebra.cli_plugins` or the removed `vertebra.App` container remain across `.agents/bundles/knowledge/`.
