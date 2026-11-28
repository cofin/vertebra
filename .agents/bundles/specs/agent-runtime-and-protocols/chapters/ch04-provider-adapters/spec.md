---
type: Spec
flow_id: agent-runtime-and-protocols
title: Add native and compatible model providers
description: Add native and compatible model providers for Vertebra.
status: stable
state: planned
planning_quality: standard
plan_revision: 1
plan_commit: 627c6942
planning_status: complete
has_chapters: false
chapter_id: ch04-provider-adapters
parent_flow: agent-runtime-and-protocols
depends_on_chapters: [ch03-durable-workflows]
current_task: agent-runtime-and-protocols:ch04-provider-adapters:t01
generated: {by: flow/0.34.1, at: "2026-11-28T20:53:30.535396+00:00"}
sources:
  - id: implementation
    resource: src/py/vertebra/agent/runtime.py
    title: Existing implementation
tags: [agent, workflow, protocols]
---
# Add native and compatible model providers

<!-- truth: start -->
Implement OpenAI and Azure Responses, Anthropic Messages, OpenRouter, Ollama, and Bedrock ConverseStream. Share the OpenAI-compatible Chat Completions codec for Groq, DeepSeek, Mistral, xAI and vLLM profiles. Keep provider dependencies optional and verify tool replay, stop reasons, capabilities, accounting and cancellation using real wire fixtures and opt-in live smoke tests.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Use the existing Vertebra agent, workflow and protocol entry points at `627c6942`. [^implementation]

## 2. Requirements, Concrete Contracts & Architecture

Implement OpenAI and Azure Responses, Anthropic Messages, OpenRouter, Ollama, and Bedrock ConverseStream. Share the OpenAI-compatible Chat Completions codec for Groq, DeepSeek, Mistral, xAI and vLLM profiles. Keep provider dependencies optional and verify tool replay, stop reasons, capabilities, accounting and cancellation using real wire fixtures and opt-in live smoke tests.

## 3. Documentation & OKF Knowledge Plan

[0/3 files documented]

Update the agent usage, reference and protocol knowledge documentation as each chapter's published behavior lands.

## 4. Requirement-to-Task Traceability Matrix

- agent-runtime-and-protocols:ch04-provider-adapters:t01 implements this chapter's runtime contracts and regression tests.

## 5. Implementation Plan

- [ ] agent-runtime-and-protocols:ch04-provider-adapters:t01 — Add native and compatible model providers (tasks/t01-provider-adapters.md)

### Chapter Recovery Checkpoint

Run the touched public-interface tests and Ruff against changed Python files within 60 seconds. Run official protocol conformance and opt-in live model checks at closeout.

## 6. Current State & Remaining Plan Snapshot

The implementation and verification checklist tracks the remaining deliverables.

[^implementation]: `src/py/vertebra/agent/runtime.py` — existing implementation.
