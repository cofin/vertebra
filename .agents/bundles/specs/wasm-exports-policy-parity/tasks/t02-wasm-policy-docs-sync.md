---
type: Task
id: wasm-exports-policy-parity:t02
chapter_id: null
title: Sync WASM knowledge chapters, usage guide, and changelog
description: Describe the policy field classification, the exports-mode post-return deadline, and Wasmtime epoch interruption in present tense across five documentation files.
status: stable
state: pending
priority: P2
verification_strategy: documentation_validation
worksheet_format: compact
depends_on: [wasm-exports-policy-parity:t01]
read_set:
  - .agents/bundles/specs/wasm-exports-policy-parity/spec.md
  - src/py/vertebra/wasm/__init__.py
  - .agents/bundles/knowledge/domains/frontend/wasm.md
  - .agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md
  - docs/usage/packaging-and-deployment.md
  - docs/changelog/index.md
  - CHANGELOG.md
files:
  - .agents/bundles/knowledge/domains/frontend/wasm.md
  - .agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md
  - docs/usage/packaging-and-deployment.md
  - docs/changelog/index.md
  - CHANGELOG.md
tests: []
estimated_loc: 35
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: wasm-chapter
    resource: repo:.agents/bundles/knowledge/domains/frontend/wasm.md
    title: WASM Plugin Host and Browser Bridge knowledge chapter
  - id: limits-chapter
    resource: repo:.agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md
    title: Client, bundler, WASM, and packaging limitations chapter
  - id: wasm-policy
    resource: repo:src/py/vertebra/wasm/__init__.py::WASMSandboxPolicy
    title: Sandbox policy docstring written in t01
  - id: root-changelog
    resource: repo:CHANGELOG.md
    title: Hand-maintained root changelog that mirrors docs/changelog/index.md
tags: [wasm, docs, okf]
---

# t02 — WASM Policy Documentation Sync

## Objective & Scope Boundary

Implement the page half of spec R6. Bring five files in line with the behavior and docstrings t01 ships in `WASMSandboxPolicy`[^wasm-policy]. Do not edit Python source or tests.

## Bounded Read Manifest

- Spec sections 2.2, 2.5, 2.8, and 3.
- The `WASMSandboxPolicy`, `_invoke_host_export`, `_EpochTicker`, and `_validate_policy_support` docstrings as t01 leaves them.
- The five files under `files:`.

## Contracts & Edge Cases

- `wasm.md`[^wasm-chapter]: rewrite truth bullet 2 and the "Fail-closed sandbox enforcement" paragraph. Exports mode rejects every widening field and enforces `epoch_timeout_ms` as a post-return deadline. Wasmtime mode enables epoch interruption through the validator's predicate. Add the section 2.2 classification as a compact table. In the `WASMPluginHost` table row, replace "`threading.Timer` epoch deadlines" with the per-module epoch ticker: 10 ms tick, thread exits when the module is idle, and a call never traps before its own budget. Keep the truth block at 40 lines or fewer.
- `client-and-packaging-limitations.md`[^limits-chapter]: next to the `allow_network=True` truth bullet and body entry, add two limitations. First, the exports-mode deadline does not preempt a callable that never returns. Second, `env_vars` fails closed on wasmtime 51 because `WasiConfig` has no `set_env`.
- `docs/usage/packaging-and-deployment.md`: after the "WebAssembly Plugin Sandboxes" example, add at most four sentences. The same policy works with `register_module(module, exports=...)` in tests. The deadline is checked when a Python export returns. Widening fields raise `ImproperConfigurationError`. Public docs must not mention internal planning terms.
- `docs/changelog/index.md`, `0.12.0` section: rewrite the #311 Added bullet to say exports-mode modules accept and enforce any positive `epoch_timeout_ms`. Add a Fixed bullet saying Wasmtime guest modules enforce `epoch_timeout_ms` on wasmtime releases that expose `Config.epoch_interruption` as a write-only setting. The same bullet says concurrent calls on one module each keep their own timeout. Both bullets end with the `([#311](https://github.com/cofin/vertebra/issues/311))` link.
- `CHANGELOG.md`[^root-changelog]: nothing syncs it with `docs/changelog/index.md`; the `Makefile` only prints a reminder. Make the same two edits in its `0.12.0` section, byte-for-byte identical to the `docs/changelog/index.md` bullets.
- Write in present tense, with no standalone `---` rules, no history notes, and no `~~`.

## Test Matrix

| Check | Command | Expectation |
| --- | --- | --- |
| OKF bundle conformance | `flow okf validate .agents/bundles` | No errors from the two edited chapters |
| Changelog copies match | `bash -c "diff <(grep -F 'issues/311' CHANGELOG.md) <(grep -F 'issues/311' docs/changelog/index.md) && test \$(grep -cF 'issues/311' CHANGELOG.md) -eq 2"` | No diff output; exactly two #311 bullets in each file |
| Formatting of the edited pages | `git diff --check -- docs/ .agents/bundles/knowledge/domains/frontend/` | No whitespace errors |

## Verification

```bash
flow okf validate .agents/bundles
git diff --check -- docs/ CHANGELOG.md .agents/bundles/knowledge/domains/frontend/
bash -c "diff <(grep -F 'issues/311' CHANGELOG.md) <(grep -F 'issues/311' docs/changelog/index.md) && test \$(grep -cF 'issues/311' CHANGELOG.md) -eq 2"
```

## Acceptance Criteria

- All five files match the spec section 2.2 classification and the t01 error text.
- Spec section 3 shows `[5/5 files documented]` with every item checked.
- `flow okf validate .agents/bundles` reports no errors from the edited chapters.
- The #311 bullets in `CHANGELOG.md` and `docs/changelog/index.md` are identical.

[^wasm-chapter]: repo:.agents/bundles/knowledge/domains/frontend/wasm.md
[^limits-chapter]: repo:.agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md
[^wasm-policy]: repo:src/py/vertebra/wasm/__init__.py::WASMSandboxPolicy
[^root-changelog]: repo:CHANGELOG.md
