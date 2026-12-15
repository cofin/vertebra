---
type: Concept
title: "Unreviewed Areas and Limitation Tracking"
description: "Audit coverage tracker confirming that all nine previously unreviewed Vertebra areas now have dedicated limitation chapters under domains/."
status: stable
tags:
  - domains
  - limitations
  - coverage
generated:
  by: agent:executor
  at: "2026-12-15T15:00:00Z"
sources:
  - id: domains-index
    resource: "repo:.agents/bundles/knowledge/domains/index.md"
    title: "Domain vocabulary and limitations index"
  - id: ts-client-limits
    resource: "repo:.agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md"
    title: "TypeScript client limitations chapter"
  - id: rust-driver-limits
    resource: "repo:.agents/bundles/knowledge/domains/data/rust-driver-crate-limitations.md"
    title: "Rust driver crate limitations chapter"
  - id: agent-provider-limits
    resource: "repo:.agents/bundles/knowledge/domains/agent/providers-ui-and-workflow-limitations.md"
    title: "Agent providers, UI, and workflow limitations chapter"
  - id: ext-codegen-limits
    resource: "repo:.agents/bundles/knowledge/domains/extensions/codegen-grpc-apex-broker-limitations.md"
    title: "Codegen, gRPC, APEX, and broker limitations chapter"
---

# Unreviewed Areas and Limitation Tracking

<!-- truth: start -->
- All nine previously unreviewed Vertebra areas now have dedicated limitation chapters linked from `.agents/bundles/knowledge/domains/index.md` [^domains-index].
- Coverage across TypeScript client (`#427`), Rust database driver crates (`#428`), agent providers/UI/workflows (`#429`), and codegen/gRPC/APEX/broker (`#430`) is recorded in four stable domain chapters [^ts-client-limits] [^rust-driver-limits] [^agent-provider-limits] [^ext-codegen-limits].
<!-- truth: end -->

All nine areas previously queued for limitation audits are now covered by dedicated chapters in the [Domain Vocabulary Index](index.md)[^domains-index]:

| Area | Scope / Packages | Chapter |
| --- | --- | --- |
| TypeScript client | `src/ts/vertebra-client/` | [TypeScript Client SDK Limitations](frontend/typescript-client-limitations.md)[^ts-client-limits] |
| Rust driver crates | `src/rs/vertebra-{postgres,mysql,mssql,oracle,sqlite,duckdb,bigquery,spanner,databricks,db2,mongodb,sybase,redis,valkey,resp}/` | [Rust Database Driver Crate Limitations](data/rust-driver-crate-limitations.md)[^rust-driver-limits] |
| Agent providers, UI, and workflows | `src/py/vertebra/agent/{providers,ui}/`, `workflow.py`, `workflow_store.py` | [Agent Providers, UI, and Workflow Limitations](agent/providers-ui-and-workflow-limitations.md)[^agent-provider-limits] |
| Codegen, gRPC, APEX, and broker | `src/py/vertebra/build/codegen/`, `src/py/vertebra/extensions/{grpc,apex,broker}/` | [Codegen, gRPC, Oracle APEX, and Broker Limitations](extensions/codegen-grpc-apex-broker-limitations.md)[^ext-codegen-limits] |
