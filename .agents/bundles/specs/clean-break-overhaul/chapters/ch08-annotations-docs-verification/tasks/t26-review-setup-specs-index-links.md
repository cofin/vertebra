---
type: Task
id: "ch08:t26"
chapter_id: ch08-annotations-docs-verification
title: "Add .agents/bundles/specs/index.md link-integrity check to ReviewSetupValidator"
description: "Extract _check_relative_links in tools/scripts/review_setup/validator.py::ReviewSetupValidator._check_bundles to validate relative .md links across .agents/bundles/specs/index.md, specs/*/chapters/index.md, and all bundle index.md files under make review-check, with unit tests in test_review_setup.py."
worksheet_format: full
status: stable
state: in_progress
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "tools/scripts/review_setup/validator.py:104-215"
  - "tools/scripts/review_setup/validator.py:285-306"
  - "tools/scripts/review_setup/markdown.py:55-115"
  - "src/py/tests/unit/tools/test_review_setup.py:393-498"
files:
  - tools/scripts/review_setup/validator.py
tests:
  - src/py/tests/unit/tools/test_review_setup.py
estimated_loc: 85
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch08
claimed_at: 2026-12-13T15:33:56Z
commit: null
sources:
  - id: review-validator
    resource: "repo:tools/scripts/review_setup/validator.py::ReviewSetupValidator"
    title: "OKF v0.3 bundle and review-setup structural validator"
  - id: review-tests
    resource: "repo:src/py/tests/unit/tools/test_review_setup.py"
    title: "Unit tests for ReviewSetupValidator"
  - id: specs-index
    resource: "repo:.agents/bundles/specs/index.md"
    title: "Active specifications index"
tags:
  - review-setup
  - okf-docs
  - validator
  - links
---

# ch08:t26 — Add `.agents/bundles/specs/index.md` Link-Integrity Check to `ReviewSetupValidator`

## Objective & Scope Boundary

Add relative Markdown link-integrity validation for `.agents/bundles/specs/index.md` (plus `specs/*/chapters/index.md` and every other bundle `index.md` file) inside `tools/scripts/review_setup/validator.py::ReviewSetupValidator._check_bundles`, invoked by `make review-check` (`python -m tools.scripts.review_setup validate`)[^review-validator][^specs-index].

Out of scope: modifying `.agents/bundles/specs/index.md` content (handled via `bb spec closeout clean-break-overhaul --apply` after `ch08:t44`) or changing `review_setup` CLI flags.

## Bounded Read Manifest

- `tools/scripts/review_setup/validator.py:104-215` — `_check_bundles` traversal of `bundles_root`, `specs_dir`, `knowledge/`, and `product/`.
- `tools/scripts/review_setup/validator.py:285-306` — existing relative `.md` link check on non-reserved `knowledge/` and `product/` documents.
- `tools/scripts/review_setup/markdown.py:55-115` — `MarkdownDocument.parse` link extraction outside fenced code blocks.
- `src/py/tests/unit/tools/test_review_setup.py:393-498` — existing `bundles` rule unit tests and `build_minimal_review_tree`.

## Symbol & Signature Contracts

### `tools/scripts/review_setup/validator.py`

- Add private helper method on `ReviewSetupValidator`:
  ```python
  def _check_relative_links(self, md_path: Path, doc: MarkdownDocument) -> list[ReviewIssue]:
      """Verify every local relative Markdown link resolves inside the repository root."""
  ```
- `_check_relative_links` behavior:
  - Computes `rel_file = str(md_path.relative_to(self.repo_root))` and `repo_root_resolved = self.repo_root.resolve()`.
  - For each `(target, line_no)` in `doc.links`:
    - `target_clean = target.split("#", 1)[0].strip()`
    - Skip if `not target_clean`, `_URI_SCHEME.match(target_clean)`, or `target_clean.startswith("//")`.
    - If `target_clean.endswith(".md")`:
      - Resolve `resolved = (md_path.parent / target_clean).resolve()`.
      - If not (`resolved.is_relative_to(repo_root_resolved)` and `resolved.exists()`), append `ReviewIssue("bundles", rel_file, line_no, f"relative link '{target}' does not resolve")`.
- In `ReviewSetupValidator._check_bundles`:
  - Invoke `issues.extend(self._check_relative_links(index_file, doc))` for root `.agents/bundles/index.md` when present.
  - Inside `if specs_dir.exists():`:
    - Check `specs_index = specs_dir / "index.md"`: when present, parse `MarkdownDocument.parse(specs_index)` and call `issues.extend(self._check_relative_links(specs_index, specs_index_doc))`.
    - Check every `chapters_index` matching `specs_dir.glob("*/chapters/index.md")` with `self._check_relative_links`.
  - Check `research_index = bundles_root / "research/index.md"` when present with `self._check_relative_links`.
  - Inside `for subdir_name in ("knowledge", "product"):`:
    - For `md_path.name == "index.md"`, parse and call `self._check_relative_links(md_path, doc)` before `continue` (so subdirectory `index.md` files still skip frontmatter/truth/sources checks while having their links verified).
    - Replace the inline link loop at lines 290–302 with `issues.extend(self._check_relative_links(md_path, doc))`.
- Keep zero inline `#` comments (`PY-02`) and full PEP 585/604 type annotations.

## Edge Cases & Error Semantics

- **Missing `.agents/bundles/specs/index.md`**: Must emit zero issues so isolated tests built via `build_minimal_review_tree(tmp_path)` (`test_bundles_allows_completed_nested_chapter_spec_inside_active_flow`) continue passing unchanged.
- **External URLs ending in `.md`**: Targets such as `https://example.com/spec.md` or `//example.com/doc.md` match `_URI_SCHEME` or `//` and are skipped.
- **Fragment anchors**: Links such as `active-flow/spec.md#section-2` strip `#section-2` before filesystem resolution.
- **Path traversal outside repo root**: Links such as `../../../../outside.md` resolve outside `self.repo_root.resolve()` and fail `resolved.is_relative_to(repo_root_resolved)`, emitting `ReviewIssue("bundles", ...)`.
- **Links inside fenced code blocks**: `MarkdownDocument.parse` already ignores fenced code blocks, so example links inside fences never trigger false positives.

## Public-Seam Test Blueprint

Add focused tests in `src/py/tests/unit/tools/test_review_setup.py`[^review-tests]:

1. `test_bundles_catches_broken_specs_index_link`: create `.agents/bundles/specs/index.md` referencing a missing `archived-flow/spec.md` and an existing `active-flow/spec.md` plus `../knowledge/patterns/rust/sample.md` and `https://example.com/external.md`; assert `ReviewSetupValidator(repo).validate(frozenset({"bundles"}))` flags only `archived-flow/spec.md` with rule `"bundles"` and exact line number.
2. `test_bundles_catches_broken_chapters_index_and_escaping_link`: create a broken link inside `.agents/bundles/specs/active-flow/chapters/index.md`, create an existing file outside the repository root via `(tmp_path / "outside.md").write_text("# Outside\n", encoding="utf-8")` (since `build_minimal_review_tree(tmp_path)` builds `repo = tmp_path / "repo"`), and link `[Outside](../../../../outside.md)` from `repo/.agents/bundles/specs/index.md` so `resolved.exists()` is `True` and only `resolved.is_relative_to(repo_root_resolved)` rejects the link; assert both are flagged under `"bundles"`.
3. `test_bundles_passes_clean_specs_index_links`: create valid relative links (`active-flow/spec.md#overview`, `../knowledge/patterns/rust/sample.md`) in `.agents/bundles/specs/index.md`; assert `issues == []`.

## Verification

```bash
uv run --no-sync ruff check tools/scripts/review_setup/validator.py src/py/tests/unit/tools/test_review_setup.py
uv run --no-sync mypy tools/scripts/review_setup/validator.py src/py/tests/unit/tools/test_review_setup.py
uv run --no-sync pyright tools/scripts/review_setup/validator.py
uv run --no-sync pytest src/py/tests/unit/tools/test_review_setup.py -k "not test_real_repo" -q --tb=short
```

## Acceptance Criteria

- [ ] `ReviewSetupValidator._check_bundles` validates relative `.md` links in `.agents/bundles/specs/index.md`, `specs/*/chapters/index.md`, and all bundle `index.md` files via `_check_relative_links`.
- [ ] Broken and repo-escaping links (including links to existing files outside `repo_root`) fail `ReviewSetupValidator(repo).validate(frozenset({"bundles"}))` with exact file path and line number.
- [ ] Isolated `test_review_setup.py` cases (`-k "not test_real_repo"`), `ruff`, `mypy`, and `pyright` exit `0` (repo-wide `make review-check` and `test_real_repo_*` converge in `ch08:t43` after all moved OKF sources and suppressions are repaired).

## Notes & Discoveries

- `tools/scripts/review_setup/` and `test_review_setup.py` already contain zero `from __future__ import annotations` imports, so this task runs cleanly in Step 1 without write conflicts against `ch08:t27`.
