---
type: Task
id: "t08"
chapter_id: ch01-cli-and-packaging
title: "Regenerate CLI reference and update install docs"
description: "Remove Rich-tag stripping from generate_cli_docs.py, regenerate docs/reference/cli.md, and update README/docs to headline vertebra-server."
status: stable
state: completed
priority: 1
depends_on: ["t07"]
worksheet_format: compact
verification_strategy: regression_tdd
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
commit: 495990ae
claimed_by: null
claimed_at: null
estimated_loc: 150
read_set:
  - "tools/docs/generate_cli_docs.py:290-340"
  - "README.md:1-45"
  - "docs/getting-started/installation.md:1-60"
files:
  - "tools/docs/generate_cli_docs.py"
  - "docs/reference/cli.md"
  - "README.md"
  - "src/rs/vertebra-http/README.md"
  - "docs/index.md"
  - "docs/getting-started/installation.md"
  - "docs/getting-started/configuration.md"
  - "docs/getting-started/cli.md"
  - "docs/usage/testing/fixtures.md"
  - "docs/usage/packaging-and-deployment.md"
  - "docs/usage/typescript-sdk.md"
tests: []
---
# Regenerate CLI reference and update install docs

## Objective & Scope Boundary

Clean `generate_cli_docs.py`, regenerate `docs/reference/cli.md`, and update install docs to make `uv add vertebra-server` the headline web/CLI install.

## Bounded Read Manifest

- `tools/docs/generate_cli_docs.py:290-340`
- `README.md:1-45`
- `docs/getting-started/installation.md:1-60`

## Contracts & Edge Cases

Preserve accurate `vertebra-core` guidance for data-only installs. Do not edit `docs/usage/extensions.md` (owned by `limitations-and-support:ch01`).

## Test Matrix

Verify `gmake docs` builds cleanly with zero CLI doc drift or broken links.

## Verification

```sh
gmake docs
```

## Acceptance Criteria

- [ ] CLI reference and install guides match the new 2-dep `vertebra-server` topology and `gmake docs` exits 0.
