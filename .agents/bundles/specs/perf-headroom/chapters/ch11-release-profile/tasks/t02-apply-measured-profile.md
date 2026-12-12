---
type: Task
id: "perf-headroom:ch11:t02"
chapter_id: ch11-release-profile
title: Apply the measured release profile
description: Read the t01 research note's Decision section and apply exactly one branch; Outcome A sets lto = true and codegen-units = 1 in the workspace release profile and the workflow chapter, Outcome B keeps the thin profile and rewrites review check PERF-09 to match it.
status: stable
state: pending
priority: P3
verification_strategy: static_validation
worksheet_format: compact
depends_on: ["perf-headroom:ch11:t01"]
read_set:
  - .agents/bundles/specs/perf-headroom/research/release-profile-lto.md
  - src/rs/Cargo.toml
  - .agents/bundles/knowledge/workflow.md
  - .agents/skills/review-core/references/checklist.md
  - tools/scripts/review_setup/_catalog_checks.py
files:
  - src/rs/Cargo.toml
  - .agents/bundles/knowledge/workflow.md
  - .agents/skills/review-core/references/checklist.md
tests: []
estimated_loc: 4
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: workspace-cargo
    resource: repo:src/rs/Cargo.toml
    title: "Workspace [profile.release]"
  - id: workflow
    resource: repo:.agents/bundles/knowledge/workflow.md
    title: "Reusable Actions & Profiles bullet"
  - id: checklist
    resource: repo:.agents/skills/review-core/references/checklist.md
    title: "Review check PERF-09"
  - id: checklist-rules
    resource: repo:tools/scripts/review_setup/_catalog_checks.py::check_checklist
    title: "Checklist item syntax enforced by make review-check"
  - id: root-spec
    resource: repo:.agents/bundles/specs/perf-headroom/spec.md
    title: "Requirement R11.2 and the Measurement rule"
tags: [performance, build, release-profile, lto, review]
---

# ch11:t02 — Apply the Measured Release Profile

## Objective & Scope Boundary

Make the release profile, review check PERF-09, and the workflow chapter state the same values, using the outcome t01 recorded (R11.2).[^root-spec]
Read the `Decision` section of `research/release-profile-lto.md`. It names Outcome A or Outcome B; apply that branch below and nothing from the other.
This task never edits the note. No test, lint, or script gains a check of profile values, dependency pins, or configuration.
No rebuild is needed for proof: t01 built and measured both variants with the same keys, the full one through `CARGO_PROFILE_RELEASE_LTO` and `CARGO_PROFILE_RELEASE_CODEGEN_UNITS`.

## Bounded Read Manifest

- `research/release-profile-lto.md` — the Decision, Throughput, and Build cost sections, for the branch and the commit body.
- `src/rs/Cargo.toml` — the `[profile.release]` table.[^workspace-cargo]
- `.agents/bundles/knowledge/workflow.md` — the **Reusable Actions & Profiles** bullet under `## GitHub Actions CI Tiers & Caching`, as ch09 left it.[^workflow]
- `.agents/skills/review-core/references/checklist.md` — the `## PERF:` section and its PERF-09 line.[^checklist]
- `tools/scripts/review_setup/_catalog_checks.py::check_checklist` — an item is one line matching `- **<ID>**: <text> Verify: <text>`.[^checklist-rules]

## Contracts & Edge Cases

### Outcome A: restore full LTO

`[profile.release]` in `src/rs/Cargo.toml` after the edit, in this key order:

```toml
[profile.release]
lto = true
codegen-units = 1
opt-level = 3
panic = "unwind"
```

- Only `lto` and `codegen-units` change. No other profile table changes.
- In `workflow.md`, ch09 (task t14) edits the same bullet first and removes its `[profile.ci]` clause; this task rebases on that text. Change only the release values in the bullet's `[profile.release]` clause, from `` `[profile.release]` (`lto = "thin"`, `codegen-units = 4`) `` to `` `[profile.release]` (`lto = true`, `codegen-units = 1`) ``. The bullet keeps its footnote citations, states values only, and gains no throughput, gain, build time, or memory figure (root Measurement rule). No other line of `workflow.md` changes.
- PERF-09 already requires these values and does not change.

Commit message, with no task or chapter label:

```text
perf(build): restore full link-time optimization for release builds

<best deciding cell: target, scenario, gain, and spread from the note>
<full vs thin release build wall time and peak memory from the note>
```

### Outcome B: keep thin LTO and correct PERF-09

Replace the PERF-09 line with exactly:

```markdown
- **PERF-09**: Release profile (`lto = "thin"`, `codegen-units = 4`, `opt-level = 3`) and PGO tooling are not regressed. Verify: `src/rs/Cargo.toml` matches the release profile values in `.agents/bundles/knowledge/workflow.md`.
```

- The ID, its position after PERF-08, and the single-line `Verify:` form stay, so `make review-check` keeps passing. No other checklist item changes.
- `src/rs/Cargo.toml` and `workflow.md` stay unchanged; the workflow bullet already states the thin values.

After the PERF-09 edit, search for other text that states the old values as the workspace profile:

```bash
grep -rn -E 'lto = true|codegen-units = 1([^0-9]|$)|one codegen unit' .agents docs src tools --include='*.md' --include='*.toml'
```

Allowed hits, which stay unchanged:

| Hit | Why it stays |
| --- | --- |
| `src/py/vertebra/build/packaging/_tauri_launcher/Cargo.toml` | The launcher's own manifest, outside the workspace |
| `.agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md`, Offline Tauri sidecar section | Describes that launcher manifest correctly |
| Files under `.agents/bundles/specs/perf-headroom/` | The plan and its research notes |

Any other hit that describes `src/rs/Cargo.toml` is corrected in this task and added to `files:` before the commit.

Commit message, with no task or chapter label:

```text
docs(review): align PERF-09 with the thin-LTO release profile

<the condition that kept thin LTO, and the best deciding cell's gain and spread from the note>
```

## Test Matrix

No test is added; the root plan forbids tests that assert build-profile settings. The reading check replaces it.

| Location | Outcome A | Outcome B |
| --- | --- | --- |
| `src/rs/Cargo.toml` `[profile.release]` | `lto = true`, `codegen-units = 1` | `lto = "thin"`, `codegen-units = 4`, unchanged |
| PERF-09 | `lto = true`, `codegen-units = 1`, `opt-level = 3`, unchanged | `lto = "thin"`, `codegen-units = 4`, `opt-level = 3` |
| `workflow.md` bullet | `lto = true`, `codegen-units = 1`, no measurement figure | Thin values, unchanged |
| Search above | Not run | Only the allowed hits |

## Verification

From the worktree root:

```bash
source .tmp/bench-env.sh
(cd src/rs && cargo metadata --format-version 1 --no-deps > /dev/null)
grep -n -A4 '^\[profile.release\]' src/rs/Cargo.toml
grep -n 'PERF-09' .agents/skills/review-core/references/checklist.md
grep -n 'profile.release' .agents/bundles/knowledge/workflow.md
make review-check
flow okf validate
```

Read the three `grep` outputs and confirm the applied outcome's column of the Test Matrix.

## Acceptance Criteria

- `cargo metadata`, `make review-check`, and `flow okf validate` exit 0.
- The profile, PERF-09, and the workflow bullet state the values of the outcome the note records.
- Under Outcome A the commit touches only `src/rs/Cargo.toml` and `workflow.md`; under Outcome B it touches only the checklist and any corrected hit added to `files:`. Its body carries the deciding numbers from the note.

[^workspace-cargo]: repo:src/rs/Cargo.toml
[^workflow]: repo:.agents/bundles/knowledge/workflow.md
[^checklist]: repo:.agents/skills/review-core/references/checklist.md
[^checklist-rules]: repo:tools/scripts/review_setup/_catalog_checks.py::check_checklist
[^root-spec]: repo:.agents/bundles/specs/perf-headroom/spec.md
