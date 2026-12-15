---
type: Concept
title: "Unreviewed Areas and Limitation Tracking"
description: "Inventory of Vertebra subsystems and packages without a dedicated limitation review yet, tracked by GitHub issues #427 through #430."
status: draft
tags:
  - domains
  - limitations
  - coverage
generated:
  by: agent:executor
  at: "2026-12-15T05:08:01Z"
sources:
  - id: domains-index
    resource: "repo:.agents/bundles/knowledge/domains/index.md"
    title: "Domain vocabulary and limitations index"
  - id: areas-manifest
    resource: "repo:.agents/skills/review-core/references/areas.toml"
    title: "Agentic review area and shard path manifest"
  - id: ts-client-pkg
    resource: "repo:src/ts/vertebra-client/package.json"
    title: "TypeScript client SDK package manifest"
  - id: agent-providers
    resource: "repo:src/py/vertebra/agent/providers/__init__.py"
    title: "Agent provider package entrypoint"
  - id: agent-ui
    resource: "repo:src/py/vertebra/agent/ui/__init__.py"
    title: "Agent UI package entrypoint"
  - id: agent-workflow
    resource: "repo:src/py/vertebra/agent/workflow.py"
    title: "Agent workflow runtime module"
  - id: build-codegen
    resource: "repo:src/py/vertebra/build/codegen/__init__.py"
    title: "Codegen package entrypoint"
  - id: ext-grpc
    resource: "repo:src/py/vertebra/extensions/grpc/__init__.py"
    title: "gRPC extension package entrypoint"
  - id: ext-apex
    resource: "repo:src/py/vertebra/extensions/apex/__init__.py"
    title: "Oracle APEX extension package entrypoint"
  - id: ext-broker
    resource: "repo:src/py/vertebra/extensions/broker/__init__.py"
    title: "Broker extension package entrypoint"
---

# Unreviewed Areas and Limitation Tracking

<!-- truth: start -->
- Nine Vertebra areas do not yet have a dedicated limitation review chapter under `.agents/bundles/knowledge/domains/` [^domains-index].
- Every unreviewed area is tracked by GitHub issues `#427` through `#430` until a dedicated limitation review promotes its operational boundaries into a stable domain chapter.
- Coverage maps directly to repository package scopes aligned with [`areas.toml`](../../../skills/review-core/references/areas.toml) [^areas-manifest] across the TypeScript client, Rust driver crates, agent packages, codegen, and runtime extensions.
<!-- truth: end -->

The [Domain Vocabulary Index](index.md)[^domains-index] links completed limitation chapters for reviewed subsystems. The table below records the nine areas whose operational boundaries have not yet been audited, alongside their tracking issues.

## Unreviewed Subsystems

| Area | Scope / Packages | Status | Tracking Issue |
| --- | --- | --- | --- |
| TypeScript client | `src/ts/vertebra-client/` [^ts-client-pkg] | Unreviewed | [#427](https://github.com/cofin/vertebra/issues/427) |
| Rust driver crates | `src/rs/vertebra-{postgres,mysql,mssql,oracle,sqlite,duckdb,bigquery,spanner,databricks,db2,mongodb,sybase,redis,valkey,resp}/` | Unreviewed | [#428](https://github.com/cofin/vertebra/issues/428) |
| Agent provider packages | `src/py/vertebra/agent/providers/` [^agent-providers] | Unreviewed | [#429](https://github.com/cofin/vertebra/issues/429) |
| Agent UI packages | `src/py/vertebra/agent/ui/` [^agent-ui] | Unreviewed | [#429](https://github.com/cofin/vertebra/issues/429) |
| Agent workflow packages | `src/py/vertebra/agent/workflow.py` [^agent-workflow], `src/py/vertebra/agent/workflow_store.py` | Unreviewed | [#429](https://github.com/cofin/vertebra/issues/429) |
| Codegen | `src/py/vertebra/build/codegen/` [^build-codegen] | Unreviewed | [#430](https://github.com/cofin/vertebra/issues/430) |
| gRPC | `src/py/vertebra/extensions/grpc/` [^ext-grpc], `src/rs/vertebra-http/src/grpc.rs` | Unreviewed | [#430](https://github.com/cofin/vertebra/issues/430) |
| APEX | `src/py/vertebra/extensions/apex/` [^ext-apex] | Unreviewed | [#430](https://github.com/cofin/vertebra/issues/430) |
| Broker extension | `src/py/vertebra/extensions/broker/` [^ext-broker] | Unreviewed | [#430](https://github.com/cofin/vertebra/issues/430) |

When an issue closes with an evidence-backed limitation chapter, remove that row from this inventory and add the new chapter link to the matching domain section of [index.md](index.md)[^domains-index].
