---
type: Spec
flow_id: agent-runtime-and-protocols
title: Build Gemini and Vertex AI reference adapter and observability
description: Build Gemini and Vertex AI reference adapter and observability for Vertebra.
status: stable
state: completed
planning_quality: standard
plan_revision: 2
plan_commit: 0442d0ad
planning_status: complete
has_chapters: false
chapter_id: ch02-gemini-and-telemetry
parent_flow: agent-runtime-and-protocols
depends_on_chapters: [ch01-unify-turns]
current_task: null
last_reviewed_commit: fb76b2b6
generated: {by: flow/0.34.1, at: "2026-11-28T20:53:30.535396+00:00"}
sources:
  - id: implementation
    resource: src/py/vertebra/agent/runtime.py
    title: Existing implementation
tags: [agent, workflow, protocols]
---
# Build Gemini and Vertex AI reference adapter and observability

<!-- truth: start -->
Use native asynchronous GenerateContent and stateless Interactions for supported environments. Preserve signed parts, tools and tool results. Accept injected clients, Gemini API keys and explicit Vertex ADC locations. Use gemini-4-hydrogen with low thinking for the fast default and gemini-4-neon with high thinking for the thinking default. Preserve explicit model overrides. Export real normalized usage, request and resolved models, retry, outcome, first chunk and end-to-end time through local and optional OpenTelemetry recorders. Treat unknown usage and cost as unknown.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Use the existing Vertebra agent, workflow and protocol entry points at `627c6942`. [^implementation]

## 2. Requirements, Concrete Contracts & Architecture

Use native asynchronous GenerateContent and stateless Interactions for supported environments. Preserve signed parts, tools and tool results. Accept injected clients, Gemini API keys and explicit Vertex ADC locations. Use gemini-4-hydrogen with low thinking for the fast default and gemini-4-neon with high thinking for the thinking default. Preserve explicit model overrides. Export real normalized usage, request and resolved models, retry, outcome, first chunk and end-to-end time through local and optional OpenTelemetry recorders. Treat unknown usage and cost as unknown.

## 3. Documentation & OKF Knowledge Plan

[3/3 files documented]

Update the agent usage, reference and protocol knowledge documentation as each chapter's published behavior lands.

## 4. Requirement-to-Task Traceability Matrix

- agent-runtime-and-protocols:ch02-gemini-and-telemetry:t01 implements this chapter's runtime contracts and regression tests.

- t02 records provider-aware model attempts and optional OpenTelemetry spans and metrics.

## 5. Implementation Plan

- [x] [fb76b2b6] agent-runtime-and-protocols:ch02-gemini-and-telemetry:t01 — Implement the native Google model adapter (tasks/t01-gemini-and-telemetry.md)
- [x] [fb76b2b6] agent-runtime-and-protocols:ch02-gemini-and-telemetry:t02 — Implement provider-aware GenAI telemetry (tasks/t02-provider-telemetry.md)

### Chapter Recovery Checkpoint

Run the touched public-interface tests and Ruff against changed Python files within 60 seconds. Run official protocol conformance and opt-in live model checks at closeout.

## 6. Current State & Remaining Plan Snapshot

Gemini Developer API and Vertex AI use SDK streaming with Hydrogen and Neon presets and canonical tool replay. Provider usage and OTel export are verified through offline SDK wire fixtures. Live provider quality evaluation requires deployment credentials.

[^implementation]: `src/py/vertebra/agent/runtime.py` — existing implementation.
