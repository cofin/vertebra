"""Unit tests for review infrastructure setup validator, router, and ledger checker."""

import io
import stat
import tomllib
from pathlib import Path

import msgspec
import pytest
from tools.scripts.review_setup.cli import main
from tools.scripts.review_setup.ledger import LedgerValidator
from tools.scripts.review_setup.manifest import ReviewIssue, ReviewManifest
from tools.scripts.review_setup.markdown import MarkdownDocument
from tools.scripts.review_setup.router import ReviewRouter
from tools.scripts.review_setup.validator import ReviewSetupValidator

pytestmark = pytest.mark.repo_meta


def build_minimal_review_tree(tmp_path: Path) -> Path:
    """Build a minimal valid review infrastructure tree for isolated testing."""
    repo = tmp_path / "repo"
    repo.mkdir()

    areas_toml = (
        "schema_version = 1\n\n"
        "[agents]\n"
        'model = "inherit"\n'
        'common_preload = ["review-core"]\n'
        'valid_tools = ["read_file", "edit_file", "write_file", "code_search", "run_command", "search_web", "moma_search", "skill_search", "send_message", "view_file", "grep_search", "find_by_name", "list_dir"]\n'
        'write_tools = ["edit_file", "write_file"]\n'
        'reviewer_required_tools = ["read_file", "view_file", "grep_search", "find_by_name", "list_dir", "code_search", "run_command", "search_web", "moma_search", "skill_search", "send_message"]\n'
        'specialist_extra_tools = ["edit_file", "write_file"]\n'
        "reviewer_forbidden_commands = ['\\bmake\\s+lint\\b']\n\n"
        "[policy]\n"
        "max_review_skill_lines = 200\n"
        "max_truth_lines = 40\n"
        'okf_reserved = ["index.md", "log.md"]\n'
        'privacy_scan = ["AGENTS.md", ".agents/**/*.md"]\n'
        "forbidden_patterns = ['/(?:home|Users)/[^/\\\\s`]+/']\n"
        'forbidden_terms_env = "VERTEBRA_REVIEW_FORBIDDEN_TERMS"\n'
        'forbidden_terms_file = ".agents/scratch/forbidden-terms.txt"\n'
        'prohibition_line_markers = ["never use", "forbidden"]\n\n'
        "[areas.runtime-ipc]\n"
        'prefix = "RT"\n'
        'title = "Rust runtime and IPC"\n'
        'paths = ["src/rs/**"]\n'
        'knowledge = [".agents/bundles/knowledge/patterns/rust/sample.md"]\n'
        'focused_commands = ["cargo test"]\n'
        "[[areas.runtime-ipc.shards]]\n"
        'name = "rings"\n'
        'paths = ["src/rs/channel.rs"]\n'
    )
    areas_path = repo / ".agents/skills/review-core/references/areas.toml"
    areas_path.parent.mkdir(parents=True, exist_ok=True)
    areas_path.write_text(areas_toml, encoding="utf-8")

    chk_text = (
        "## RT: Rust runtime and IPC\n"
        "- **RT-01**: Safety check. Verify: grep.\n"
        "- **RT-02**: Bounds check. Verify: grep.\n"
    )
    chk_path = repo / ".agents/skills/review-core/references/checklist.md"
    chk_path.write_text(chk_text, encoding="utf-8")

    fp_text = (
        "### FP-RT-01: SeqCst wait\n"
        "- **Applies to**: RT-01\n"
        "- **Scope**: src/rs/channel.rs\n"
        "- **Do not flag**: SeqCst ordering.\n"
        "- **Why**: Primary source at [.agents/bundles/knowledge/patterns/rust/sample.md](../../../bundles/knowledge/patterns/rust/sample.md).\n"
    )
    fp_path = repo / ".agents/skills/review-core/references/false-positive-suppressions.md"
    fp_path.write_text(fp_text, encoding="utf-8")

    core_skill = (
        "---\n"
        "name: review-core\n"
        "description: Core review skill.\n"
        "---\n\n"
        "<!-- truth: start -->\n"
        "- Truth line\n"
        "<!-- truth: end -->\n\n"
        "# Core Skill\n"
    )
    (repo / ".agents/skills/review-core/SKILL.md").write_text(core_skill, encoding="utf-8")

    knowledge_file = repo / ".agents/bundles/knowledge/patterns/rust/sample.md"
    knowledge_file.parent.mkdir(parents=True, exist_ok=True)
    knowledge_file.write_text(
        "---\n"
        "type: Pattern\n"
        "title: Sample Pattern\n"
        "description: Pattern description.\n"
        "status: stable\n"
        "tags: [rust, shm]\n"
        "---\n\n"
        "# Sample Pattern\n",
        encoding="utf-8",
    )

    bundles_index = repo / ".agents/bundles/index.md"
    bundles_index.write_text(
        "---\n"
        'okf_version: "0.3"\n'
        "type: Index\n"
        "title: OKF Root Index\n"
        "description: Root index.\n"
        "---\n\n"
        "# OKF Root Index\n",
        encoding="utf-8",
    )

    skill_text = (
        "---\n"
        "name: review-runtime-ipc\n"
        "description: Review runtime IPC.\n"
        "---\n\n"
        "<!-- truth: start -->\n"
        "- Ordering truth\n"
        "<!-- truth: end -->\n\n"
        "# Runtime and IPC Review\n\n"
        "## Scope\n\n"
        "## Rulebook\n"
        "[Sample](../../bundles/knowledge/patterns/rust/sample.md)\n\n"
        "## Review Process\n\n"
        "## Suppressions Index\n"
        "- FP-RT-01: SeqCst wait\n\n"
        "## Focused Commands\n"
    )
    skill_path = repo / ".agents/skills/review-runtime-ipc/SKILL.md"
    skill_path.parent.mkdir(parents=True, exist_ok=True)
    skill_path.write_text(skill_text, encoding="utf-8")

    tools_yaml = (
        "  - read_file\n"
        "  - view_file\n"
        "  - grep_search\n"
        "  - find_by_name\n"
        "  - list_dir\n"
        "  - code_search\n"
        "  - run_command\n"
        "  - search_web\n"
        "  - moma_search\n"
        "  - skill_search\n"
        "  - send_message\n"
    )

    reviewer_text = (
        "---\n"
        "name: runtime-ipc-reviewer\n"
        "description: Reviews runtime IPC.\n"
        "model: pro\n"
        "mainAgent: false\n"
        "subagent: true\n"
        "commandExecutionPolicy: auto\n"
        "tools:\n"
        f"{tools_yaml}"
        "preloadSkills:\n"
        "  - review-core\n"
        "  - review-runtime-ipc\n"
        "---\n\n"
        "# Reviewer\n\n"
        "## Scope\n\n"
        "## Review Process\n\n"
        "## Allowed Commands\n"
        "cargo test\n\n"
        "## Output\n"
    )
    rev_path = repo / ".agents/agents/runtime-ipc-reviewer.md"
    rev_path.parent.mkdir(parents=True, exist_ok=True)
    rev_path.write_text(reviewer_text, encoding="utf-8")

    specialist_tools = tools_yaml + "  - edit_file\n  - write_file\n"
    specialist_text = (
        "---\n"
        "name: runtime-ipc-specialist\n"
        "description: Implements runtime IPC.\n"
        "model: pro\n"
        "mainAgent: false\n"
        "subagent: true\n"
        "commandExecutionPolicy: auto\n"
        "tools:\n"
        f"{specialist_tools}"
        "preloadSkills:\n"
        "  - review-core\n"
        "  - review-runtime-ipc\n"
        "---\n\n"
        "# Specialist\n\n"
        "## Scope\n\n"
        "## Implementation Process\n\n"
        "## Verification\n\n"
        "## Flow Integration\n"
    )
    spec_path = repo / ".agents/agents/runtime-ipc-specialist.md"
    spec_path.write_text(specialist_text, encoding="utf-8")

    index_text = (
        "# Skills Index\n\n"
        "| Area | Skill | Reviewer | Specialist |\n"
        "| --- | --- | --- | --- |\n"
        "| runtime-ipc | [review-runtime-ipc](review-runtime-ipc/SKILL.md) | [reviewer](../agents/runtime-ipc-reviewer.md) | [specialist](../agents/runtime-ipc-specialist.md) |\n"
    )
    (repo / ".agents/skills/index.md").write_text(index_text, encoding="utf-8")

    gitignore_text = ".agents/*\n!.agents/bundles/**\n!.agents/skills/**\n!.agents/agents/\n!.agents/agents/**\n"
    (repo / ".gitignore").write_text(gitignore_text, encoding="utf-8")

    (repo / "src/rs").mkdir(parents=True, exist_ok=True)
    (repo / "src/rs/channel.rs").write_text("// rust channel\n", encoding="utf-8")

    return repo


def test_manifest_catches_orphan_source_file(tmp_path: Path) -> None:
    """Verify manifest rule catches untracked source files not owned by any area."""
    repo = build_minimal_review_tree(tmp_path)
    orphan = repo / "src/rs/orphan.rs"
    orphan.write_text("// orphan\n", encoding="utf-8")

    areas_toml = (
        "schema_version = 1\n\n"
        "[agents]\n"
        'model = "pro"\n'
        "common_preload = []\n"
        "valid_tools = []\n"
        "write_tools = []\n"
        "reviewer_required_tools = []\n"
        "specialist_extra_tools = []\n"
        "reviewer_forbidden_commands = []\n\n"
        "[policy]\n"
        "max_review_skill_lines = 200\n"
        "max_truth_lines = 40\n\n"
        "[areas.runtime-ipc]\n"
        'prefix = "RT"\n'
        'title = "Rust runtime and IPC"\n'
        'paths = ["src/rs/channel.rs"]\n'
    )
    (repo / ".agents/skills/review-core/references/areas.toml").write_text(areas_toml, encoding="utf-8")

    validator = ReviewSetupValidator(repo)
    issues = validator.validate(frozenset({"manifest"}))
    assert any("not owned by any non-cross-cutting area" in i.message for i in issues)


def test_checklist_catches_duplicate_and_misordered_ids(tmp_path: Path) -> None:
    """Verify checklist rule detects duplicate IDs and misordered sequences."""
    repo = build_minimal_review_tree(tmp_path)
    bad_checklist = (
        "## RT: Rust runtime and IPC\n"
        "- **RT-02**: Bounds check. Verify: grep.\n"
        "- **RT-01**: Safety check. Verify: grep.\n"
    )
    chk_path = repo / ".agents/skills/review-core/references/checklist.md"
    chk_path.write_text(bad_checklist, encoding="utf-8")

    validator = ReviewSetupValidator(repo)
    issues = validator.validate(frozenset({"checklist"}))
    assert any("not strictly increasing" in i.message for i in issues)


def test_suppressions_catches_retired_or_unknown_checklist_id(tmp_path: Path) -> None:
    """Verify suppressions rule catches references to unknown checklist IDs."""
    repo = build_minimal_review_tree(tmp_path)
    bad_fp = (
        "### FP-RT-01: SeqCst wait\n"
        "- **Applies to**: RT-99\n"
        "- **Scope**: src/rs/channel.rs\n"
        "- **Do not flag**: SeqCst ordering.\n"
        "- **Why**: Primary source.\n"
    )
    fp_path = repo / ".agents/skills/review-core/references/false-positive-suppressions.md"
    fp_path.write_text(bad_fp, encoding="utf-8")

    validator = ReviewSetupValidator(repo)
    issues = validator.validate(frozenset({"suppressions"}))
    assert any("references unknown checklist ID 'RT-99'" in i.message for i in issues)


def test_skills_catches_truth_budget_and_missing_fp_index(tmp_path: Path) -> None:
    """Verify skills rule detects excessive truth block lines and missing FP index entries."""
    repo = build_minimal_review_tree(tmp_path)
    long_truth = "\n".join(f"- Truth line {i}" for i in range(50))
    skill_text = (
        "---\n"
        "name: review-runtime-ipc\n"
        "description: Review runtime IPC.\n"
        "---\n\n"
        f"<!-- truth: start -->\n{long_truth}\n<!-- truth: end -->\n\n"
        "# Runtime and IPC Review\n\n"
        "## Scope\n\n"
        "## Rulebook\n\n"
        "## Review Process\n\n"
        "## Suppressions Index\n\n"
        "## Focused Commands\n"
    )
    (repo / ".agents/skills/review-runtime-ipc/SKILL.md").write_text(skill_text, encoding="utf-8")

    validator = ReviewSetupValidator(repo)
    issues = validator.validate(frozenset({"skills"}))
    assert any("truth block line count" in i.message for i in issues)
    assert any("missing from skill Suppressions Index" in i.message for i in issues)


def test_agents_catches_write_tool_on_reviewer_and_forbidden_command(
    tmp_path: Path,
) -> None:
    """Verify agents rule rejects write tools on reviewers and forbidden commands."""
    repo = build_minimal_review_tree(tmp_path)
    tools_with_write = (
        "  - read_file\n"
        "  - view_file\n"
        "  - grep_search\n"
        "  - find_by_name\n"
        "  - list_dir\n"
        "  - code_search\n"
        "  - run_command\n"
        "  - search_web\n"
        "  - moma_search\n"
        "  - skill_search\n"
        "  - send_message\n"
        "  - write_file\n"
    )
    bad_reviewer = (
        "---\n"
        "name: runtime-ipc-reviewer\n"
        "description: Reviews runtime IPC.\n"
        "model: pro\n"
        "mainAgent: false\n"
        "subagent: true\n"
        "commandExecutionPolicy: auto\n"
        "tools:\n"
        f"{tools_with_write}"
        "preloadSkills:\n"
        "  - review-core\n"
        "  - review-runtime-ipc\n"
        "---\n\n"
        "# Reviewer\n\n"
        "## Scope\n\n"
        "## Review Process\n\n"
        "## Allowed Commands\n"
        "make lint\n\n"
        "## Output\n"
    )
    (repo / ".agents/agents/runtime-ipc-reviewer.md").write_text(bad_reviewer, encoding="utf-8")

    validator = ReviewSetupValidator(repo)
    issues = validator.validate(frozenset({"agents"}))
    assert any("reviewer must not declare write tools" in i.message for i in issues)
    assert any("Allowed Commands contains forbidden command pattern" in i.message for i in issues)


@pytest.mark.parametrize(
    "bad_tool",
    ["call_mcp_tool", "list_resources", "read_resource"],
    ids=["call_mcp_tool", "list_resources", "read_resource"],
)
def test_agents_rejects_unregistered_lazy_mcp_tools(tmp_path: Path, bad_tool: str) -> None:
    """Verify agents rule rejects lazy MCP multiplexer tools absent from the subagent tool registry."""
    repo = build_minimal_review_tree(tmp_path)
    rev_path = repo / ".agents/agents/runtime-ipc-reviewer.md"
    rev_text = rev_path.read_text(encoding="utf-8").replace(
        "  - send_message\n",
        f"  - {bad_tool}\n  - send_message\n",
    )
    rev_path.write_text(rev_text, encoding="utf-8")

    validator = ReviewSetupValidator(repo)
    issues = validator.validate(frozenset({"agents"}))
    assert any(f"declared tool '{bad_tool}' is not in valid_tools" in i.message for i in issues)


def test_index_catches_missing_area_row(tmp_path: Path) -> None:
    """Verify skills index rule detects missing area links."""
    repo = build_minimal_review_tree(tmp_path)
    (repo / ".agents/skills/index.md").write_text("# Empty Index\n", encoding="utf-8")

    validator = ReviewSetupValidator(repo)
    issues = validator.validate(frozenset({"index"}))
    assert any("skills index missing entry for area 'runtime-ipc'" in i.message for i in issues)


def test_files_catches_executable_bit_and_symlink(tmp_path: Path) -> None:
    """Verify files rule flags executable bits on review markdown files."""
    repo = build_minimal_review_tree(tmp_path)
    target = repo / ".agents/agents/runtime-ipc-reviewer.md"
    current_mode = target.stat().st_mode
    target.chmod(current_mode | stat.S_IXUSR)

    validator = ReviewSetupValidator(repo)
    issues = validator.validate(frozenset({"files"}))
    assert any("file must not be executable" in i.message for i in issues)


def test_bundles_catches_broken_specs_index_link(tmp_path: Path) -> None:
    """Report a stale specification link at its exact source line."""
    repo = build_minimal_review_tree(tmp_path)
    specs = repo / ".agents/bundles/specs"
    (specs / "active-flow").mkdir(parents=True)
    (specs / "active-flow/spec.md").write_text("# Active\n", encoding="utf-8")
    (specs / "index.md").write_text(
        "# Specs\n"
        "[Active](active-flow/spec.md)\n"
        "[Archived](archived-flow/spec.md)\n"
        "[Knowledge](../knowledge/patterns/rust/sample.md)\n"
        "[External](https://example.com/external.md)\n",
        encoding="utf-8",
    )

    assert ReviewSetupValidator(repo).validate(frozenset({"bundles"})) == [
        ReviewIssue(
            "bundles", ".agents/bundles/specs/index.md", 3, "relative link 'archived-flow/spec.md' does not resolve"
        )
    ]


def test_bundles_catches_broken_chapters_index_and_escaping_link(tmp_path: Path) -> None:
    """Reject missing chapter links and existing targets that escape the repository."""
    repo = build_minimal_review_tree(tmp_path)
    specs = repo / ".agents/bundles/specs"
    chapters = specs / "active-flow/chapters"
    chapters.mkdir(parents=True)
    (tmp_path / "outside.md").write_text("# Outside\n", encoding="utf-8")
    (specs / "index.md").write_text("[Outside](../../../../outside.md)\n", encoding="utf-8")
    (chapters / "index.md").write_text("# Chapters\n[Missing](missing.md#title)\n", encoding="utf-8")

    assert set(ReviewSetupValidator(repo).validate(frozenset({"bundles"}))) == {
        ReviewIssue(
            "bundles", ".agents/bundles/specs/index.md", 1, "relative link '../../../../outside.md' does not resolve"
        ),
        ReviewIssue(
            "bundles",
            ".agents/bundles/specs/active-flow/chapters/index.md",
            2,
            "relative link 'missing.md#title' does not resolve",
        ),
    }


def test_bundles_passes_clean_specs_index_links(tmp_path: Path) -> None:
    """Skip external URLs and fenced examples, and resolve local links without their fragments."""
    repo = build_minimal_review_tree(tmp_path)
    specs = repo / ".agents/bundles/specs"
    (specs / "active-flow").mkdir(parents=True)
    (specs / "active-flow/spec.md").write_text("# Overview\n", encoding="utf-8")
    (specs / "index.md").write_text(
        "[Overview](active-flow/spec.md#overview)\n"
        "[Knowledge](../knowledge/patterns/rust/sample.md)\n"
        "[External](//example.com/doc.md) [URI](custom:other.md)\n"
        "```markdown\n[Example](ignored.md)\n```\n"
        "~~~markdown\n[Example](ignored.md)\n~~~\n",
        encoding="utf-8",
    )

    assert ReviewSetupValidator(repo).validate(frozenset({"bundles"})) == []


@pytest.mark.parametrize("path", ["index.md", "knowledge/patterns/index.md", "product/index.md", "research/index.md"])
def test_bundles_checks_links_in_every_index(tmp_path: Path, path: str) -> None:
    """Every bundle index reports missing local documents once."""
    repo = build_minimal_review_tree(tmp_path)
    index = repo / ".agents/bundles" / path
    index.parent.mkdir(exist_ok=True, parents=True)
    with index.open("a", encoding="utf-8") as stream:
        stream.write("[Missing](missing.md)\n")

    assert ReviewSetupValidator(repo).validate(frozenset({"bundles"})) == [
        ReviewIssue(
            "bundles",
            f".agents/bundles/{path}",
            9 if path == "index.md" else 1,
            "relative link 'missing.md' does not resolve",
        )
    ]


def test_bundles_catches_completed_spec_and_broken_source(tmp_path: Path) -> None:
    """Verify bundles rule catches completed specs resident in specs directory."""
    repo = build_minimal_review_tree(tmp_path)
    spec_dir = repo / ".agents/bundles/specs/completed-flow"
    spec_dir.mkdir(parents=True, exist_ok=True)
    (spec_dir / "spec.md").write_text(
        "---\ntype: Spec\ntitle: Completed Flow\ndescription: Flow done.\nstate: completed\n---\n\n# Completed Flow\n",
        encoding="utf-8",
    )

    validator = ReviewSetupValidator(repo)
    issues = validator.validate(frozenset({"bundles"}))
    assert any("resident spec has 'state: completed'" in i.message for i in issues)


def test_bundles_resolves_okf_v03_source_paths(tmp_path: Path) -> None:
    """Verify bundles rule resolves repo:, bundle-root, and file-relative sources and flags missing ones."""
    repo = build_minimal_review_tree(tmp_path)
    (repo / "src").mkdir(exist_ok=True)
    (repo / "src/module.py").write_text("class Symbol: ...\n", encoding="utf-8")
    chapter = repo / ".agents/bundles/knowledge/patterns/rust/sources.md"
    chapter.write_text(
        "---\n"
        "type: Pattern\n"
        "title: Sources\n"
        "description: Source resolution.\n"
        "status: stable\n"
        "sources:\n"
        "  - {id: repo-file, resource: 'repo:src/module.py::Symbol', title: Repo file}\n"
        "  - {id: repo-lines, resource: 'repo:src/module.py:1-2', title: Repo lines}\n"
        "  - {id: bundle-root, resource: /index.md, title: Bundle root}\n"
        "  - {id: relative, resource: sample.md, title: File relative}\n"
        "  - {id: external, resource: 'https://example.com/spec', title: External}\n"
        "  - {id: missing, resource: 'repo:src/absent.py', title: Missing}\n"
        "  - {id: legacy, resource: src/module.py, title: Repo-root bare path}\n"
        "---\n\n"
        "# Sources\n",
        encoding="utf-8",
    )

    issues = ReviewSetupValidator(repo).validate(frozenset({"bundles"}))
    flagged = sorted(i.message for i in issues if i.path.endswith("sources.md"))

    assert flagged == [
        "source resource 'repo:src/absent.py' does not exist",
        "source resource 'src/module.py' does not exist",
    ]


def test_bundles_allows_completed_nested_chapter_spec_inside_active_flow(tmp_path: Path) -> None:
    """Verify bundles rule permits completed nested chapter specs while parent flow spec remains active."""
    repo = build_minimal_review_tree(tmp_path)
    flow_dir = repo / ".agents/bundles/specs/active-flow"
    chapter_dir = flow_dir / "chapters/ch01-slice"
    chapter_dir.mkdir(parents=True, exist_ok=True)
    (flow_dir / "spec.md").write_text(
        "---\ntype: Spec\ntitle: Active Flow\ndescription: Active parent.\nstate: active\n---\n\n# Active Flow\n",
        encoding="utf-8",
    )
    (chapter_dir / "spec.md").write_text(
        "---\ntype: Spec\nparent_flow: active-flow\nchapter_id: ch01-slice\ntitle: Chapter 1\ndescription: Done chapter.\nstate: completed\n---\n\n# Chapter 1\n",
        encoding="utf-8",
    )

    validator = ReviewSetupValidator(repo)
    issues = validator.validate(frozenset({"bundles"}))
    assert issues == []


@pytest.mark.parametrize(
    ("rel_path", "content", "expected_fragment"),
    [
        (
            ".agents/bundles/knowledge/index.md",
            "---\ntitle: Subdir Index\n---\n\n# Knowledge Index\n",
            "reserved file 'index.md' must not carry YAML frontmatter",
        ),
        (
            ".agents/bundles/log.md",
            "---\ntitle: Log\n---\n\n# Activity Log\n",
            "reserved file 'log.md' must not carry YAML frontmatter",
        ),
        (
            ".agents/bundles/knowledge/patterns/rust/sample.md",
            "---\ntype: Pattern\ntitle: Sample\ndescription: Desc.\nstatus: stable\n---\n\n# Sample\n\n---\n\n## Section\n",
            "standalone '---' horizontal rule is forbidden in bundle markdown body",
        ),
    ],
)
def test_bundles_rejects_reserved_frontmatter_and_body_horizontal_rules(
    tmp_path: Path,
    rel_path: str,
    content: str,
    expected_fragment: str,
) -> None:
    """Verify bundles rule rejects frontmatter on subdirectory indexes/log.md and standalone body --- rules."""
    repo = build_minimal_review_tree(tmp_path)
    target = repo / rel_path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(content, encoding="utf-8")

    validator = ReviewSetupValidator(repo)
    issues = validator.validate(frozenset({"bundles"}))
    assert any(expected_fragment in i.message for i in issues)


def test_markdown_document_ignores_inline_and_fenced_truth_markers(tmp_path: Path) -> None:
    """Verify MarkdownDocument.parse only enters truth blocks on standalone non-fenced markers."""
    md_file = tmp_path / "log.md"
    md_file.write_text(
        "Mentioning `<!-- truth: start -->` inline in prose.\n\n"
        "```markdown\n"
        "<!-- truth: start -->\n"
        "- Inside a code fence\n"
        "<!-- truth: end -->\n"
        "```\n\n"
        "<!-- truth: start -->\n"
        "- Real truth 1\n"
        "- Real truth 2\n"
        "<!-- truth: end -->\n",
        encoding="utf-8",
    )
    doc = MarkdownDocument.parse(md_file)
    assert doc.truth_lines == ["- Real truth 1", "- Real truth 2"]


def test_bundles_catches_truth_budget_exceeded(tmp_path: Path) -> None:
    """Verify bundles rule enforces max_truth_lines on knowledge and product chapters."""
    repo = build_minimal_review_tree(tmp_path)
    long_truth = "\n".join(f"- Truth line {idx}" for idx in range(45))
    chapter = repo / ".agents/bundles/knowledge/patterns/rust/sample.md"
    chapter.write_text(
        "---\n"
        "type: Pattern\n"
        "title: Sample Pattern\n"
        "description: Pattern description.\n"
        "status: stable\n"
        "tags: [rust, shm]\n"
        "---\n\n"
        f"<!-- truth: start -->\n{long_truth}\n<!-- truth: end -->\n",
        encoding="utf-8",
    )
    validator = ReviewSetupValidator(repo)
    issues = validator.validate(frozenset({"bundles"}))
    assert any("truth block line count (45) exceeds max_truth_lines (40)" in i.message for i in issues)


@pytest.mark.parametrize(
    ("rel_path", "frontmatter_body", "expected_fragment"),
    [
        (
            ".agents/bundles/knowledge/patterns/rust/sample.md",
            "type: Pattern\ntitle: Sample\ndescription: Desc.\nstatus: stable\nverified:\n  - by: agent\n    commit: NOT_A_SHA\n",
            "verified.commit 'NOT_A_SHA' must be a 7-40 character lowercase hex commit SHA",
        ),
        (
            ".agents/bundles/knowledge/patterns/rust/sample.md",
            "type: Pattern\ntitle: Sample\ndescription: Desc.\nstatus: stable\nverified:\n- by: agent\n  commit: BAD_UNINDENTED\n",
            "verified.commit 'BAD_UNINDENTED' must be a 7-40 character lowercase hex commit SHA",
        ),
        (
            ".agents/bundles/specs/sample-flow/spec.md",
            "type: Spec\ntitle: Sample\ndescription: Desc.\nstate: planned\nplan_commit: XYZ1234\n",
            "plan_commit 'XYZ1234' must be a 7-40 character lowercase hex commit SHA",
        ),
        (
            ".agents/bundles/specs/sample-flow/tasks/t01-slice.md",
            "type: Task\ntitle: Slice\nstate: pending\nbaseline_commit: 80e1234z\n",
            "baseline_commit '80e1234z' must be a 7-40 character lowercase hex commit SHA",
        ),
    ],
)
def test_bundles_rejects_malformed_commit_shas(
    tmp_path: Path,
    rel_path: str,
    frontmatter_body: str,
    expected_fragment: str,
) -> None:
    """Verify bundles rule rejects non-hex commit SHAs across knowledge and spec frontmatter."""
    repo = build_minimal_review_tree(tmp_path)
    target = repo / rel_path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(f"---\n{frontmatter_body}---\n\n# Doc\n", encoding="utf-8")

    validator = ReviewSetupValidator(repo)
    issues = validator.validate(frozenset({"bundles"}))
    assert any(expected_fragment in i.message for i in issues)


def test_bundles_accepts_squash_merged_hex_commit_shas(tmp_path: Path) -> None:
    """Verify bundles rule accepts valid 7-40 char lowercase hex SHAs regardless of squash-merge ancestry."""
    repo = build_minimal_review_tree(tmp_path)
    chapter = repo / ".agents/bundles/knowledge/patterns/rust/sample.md"
    chapter.write_text(
        "---\n"
        "type: Pattern\n"
        "title: Sample Pattern\n"
        "description: Pattern description.\n"
        "status: stable\n"
        "verified:\n"
        "  - by: agent\n"
        "    commit: d4ffd666\n"
        "  - by: agent\n"
        "    commit: 80ff8a65e43a2bcef9e48a7763e89a7352118232\n"
        "---\n\n"
        "<!-- truth: start -->\n- Valid truth\n<!-- truth: end -->\n",
        encoding="utf-8",
    )

    validator = ReviewSetupValidator(repo)
    issues = validator.validate(frozenset({"bundles"}))
    assert issues == []


def test_privacy_catches_home_path_and_env_term_without_echoing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify privacy rule detects home paths and forbidden terms without leaking the term."""
    repo = build_minimal_review_tree(tmp_path)
    secret_token = "secret_canary_token_xyz"
    monkeypatch.setenv("VERTEBRA_REVIEW_FORBIDDEN_TERMS", secret_token)

    leak_file = repo / ".agents/skills/review-runtime-ipc/SKILL.md"
    content = leak_file.read_text(encoding="utf-8")
    content += f"\nLeaked token: {secret_token}\n"
    leak_file.write_text(content, encoding="utf-8")

    validator = ReviewSetupValidator(repo)
    issues = validator.validate(frozenset({"privacy"}))
    privacy_issues = [i for i in issues if i.rule == "privacy"]
    assert any("private term #1" in i.message for i in privacy_issues)
    for issue in privacy_issues:
        assert secret_token not in issue.message


def test_router_assigns_shards_and_cross_cutting(tmp_path: Path) -> None:
    """Verify router maps changed paths to area shards and includes cross-cutting areas."""
    repo = build_minimal_review_tree(tmp_path)
    manifest = ReviewManifest.from_toml(repo / ".agents/skills/review-core/references/areas.toml")
    router = ReviewRouter(manifest, repo)

    routed = router.route(["src/rs/channel.rs"])
    assert "runtime-ipc:rings" in routed
    assert "src/rs/channel.rs" in routed["runtime-ipc:rings"]


def test_ledger_rejects_unverified_accepted_critical(tmp_path: Path) -> None:
    """Verify ledger validator rejects accepted critical findings without verified confidence."""
    repo = build_minimal_review_tree(tmp_path)
    manifest = ReviewManifest.from_toml(repo / ".agents/skills/review-core/references/areas.toml")
    ledger_path = repo / "test-ledger.md"
    ledger_content = (
        "### RT-01 · critical · src/rs/channel.rs:L1-L1\n"
        "- **Finding**: Critical defect.\n"
        "- **Evidence**: Verified code citation.\n"
        "- **Fix**: Update code.\n"
        "- **Confidence**: likely\n"
        "- **Status**: accepted\n"
    )
    ledger_path.write_text(ledger_content, encoding="utf-8")

    validator = LedgerValidator(repo, manifest)
    issues = validator.validate_file(ledger_path)
    assert any("accepted critical finding requires 'Confidence: verified'" in i.message for i in issues)


def test_real_repo_review_setup_passes() -> None:
    """Verify real repository passes the full default review setup validator suite."""
    repo_root = Path.cwd()
    validator = ReviewSetupValidator(repo_root)
    issues = validator.validate()
    assert issues == []


def test_real_repo_bundles_and_privacy_pass() -> None:
    """Verify real repository bundles and privacy rules pass cleanly."""
    repo_root = Path.cwd()
    validator = ReviewSetupValidator(repo_root)
    issues = validator.validate(frozenset({"bundles", "privacy"}))
    assert issues == []


def test_python_imports_catches_naming_violations(tmp_path: Path) -> None:
    """Verify python_imports rule rejects PY-07 class prefix violations."""
    repo = build_minimal_review_tree(tmp_path)
    pkg_dir = repo / "src/py/vertebra/sample"
    pkg_dir.mkdir(parents=True, exist_ok=True)
    bad_file = pkg_dir / "mod.py"
    bad_file.write_text(
        "class VertebraSampleConfig:\n"
        "    pass\n\n"
        "class PostgresVtbDialect:\n"
        "    pass\n\n"
        "class NativeSampleBroker:\n"
        "    pass\n",
        encoding="utf-8",
    )

    validator = ReviewSetupValidator(repo)
    issues = validator.validate(frozenset({"python_imports"}))
    assert any("VertebraSampleConfig" in i.message for i in issues)
    assert any("PostgresVtbDialect" in i.message for i in issues)
    assert any("NativeSampleBroker" in i.message for i in issues)


@pytest.mark.parametrize(
    ("class_name", "expected_fragment"),
    [
        ("ShmWidget", "Shm*'/'SHM*' prefix"),
        ("SHMQueue", "Shm*'/'SHM*' prefix"),
        ("ZeroCopyThing", "ZeroCopy*' prefix"),
        ("OracleContext_vtb", "*_vtb' suffix"),
        ("AsyncAdapt_vertebra_cursor", "AsyncAdapt_vertebra_*' prefix"),
    ],
)
def test_python_imports_rejects_extended_forbidden_classes(
    tmp_path: Path,
    class_name: str,
    expected_fragment: str,
) -> None:
    """Verify python_imports rejects Shm*, SHM*, ZeroCopy*, *_vtb, and AsyncAdapt_vertebra_* classes."""
    repo = build_minimal_review_tree(tmp_path)
    pkg_dir = repo / "src/py/vertebra/sample"
    pkg_dir.mkdir(parents=True, exist_ok=True)
    (pkg_dir / "mod.py").write_text(f"class {class_name}:\n    pass\n", encoding="utf-8")

    issues = ReviewSetupValidator(repo).validate(frozenset({"python_imports"}))
    assert len(issues) == 1
    assert issues[0].rule == "python_imports"
    assert class_name in issues[0].message
    assert expected_fragment in issues[0].message
    assert "(PY-07)" in issues[0].message


@pytest.mark.parametrize(
    ("stub_source", "expected_name"),
    [
        ("def py_sign_url() -> str: ...\n", "py_sign_url"),
        ("async def py_fetch_blob() -> bytes: ...\n", "py_fetch_blob"),
    ],
)
def test_python_imports_rejects_py_prefixed_stub_functions(
    tmp_path: Path,
    stub_source: str,
    expected_name: str,
) -> None:
    """Verify python_imports rejects top-level py_* sync and async functions in .pyi stubs."""
    repo = build_minimal_review_tree(tmp_path)
    pkg_root = repo / "src/py/vertebra"
    pkg_root.mkdir(parents=True, exist_ok=True)
    (pkg_root / "_sample.pyi").write_text(stub_source, encoding="utf-8")

    issues = ReviewSetupValidator(repo).validate(frozenset({"python_imports"}))
    assert len(issues) == 1
    assert issues[0].rule == "python_imports"
    assert expected_name in issues[0].message
    assert "(PY-07)" in issues[0].message


@pytest.mark.parametrize(
    ("rel_path", "alias_line", "alias_name"),
    [
        ("src/py/vertebra/sample/mod.py", "ShmCache = SharedCache\n", "ShmCache"),
        ("src/py/vertebra/sample/mod.py", "ZeroCopyCodec = TypeCodec\n", "ZeroCopyCodec"),
        ("src/py/vertebra/sample/mod.py", "MSContext_vtb = MSSQLContext\n", "MSContext_vtb"),
        (
            "src/py/vertebra/sample/mod.py",
            "AsyncAdapt_vertebra_conn = SQLAlchemyAsyncConnection\n",
            "AsyncAdapt_vertebra_conn",
        ),
        ("src/py/vertebra/_sample.pyi", "py_sign_url = sign_url\n", "py_sign_url"),
        (
            "src/py/vertebra/sample/mod.py",
            "from vertebra.sample import SharedCache as ShmCache\n",
            "ShmCache",
        ),
        (
            "src/py/vertebra/sample/mod.py",
            'from vertebra.sample import SharedCache as ShmCache\n__all__ = ("ShmCache",)\n',
            "ShmCache",
        ),
        ("src/py/vertebra/sample/mod.py", "type ShmCache = SharedCache\n", "ShmCache"),
        ("src/py/vertebra/sample/mod.py", "ShmCache: TypeAlias = SharedCache\n", "ShmCache"),
        ("src/py/vertebra/sample/mod.py", "ShmCache = mod.SharedCache\n", "ShmCache"),
    ],
    ids=[
        "assign-name-shm",
        "assign-name-zerocopy",
        "assign-name-vtb-suffix",
        "assign-name-asyncadapt",
        "stub-assign-py-prefix",
        "import-from-asname",
        "import-from-asname-exported",
        "pep695-type-alias",
        "annotated-assign-alias",
        "assign-attribute-alias",
    ],
)
def test_python_imports_rejects_extended_forbidden_aliases(
    tmp_path: Path,
    rel_path: str,
    alias_line: str,
    alias_name: str,
) -> None:
    """Verify python_imports rejects top-level compatibility aliases with forbidden names."""
    repo = build_minimal_review_tree(tmp_path)
    target = repo / rel_path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(alias_line, encoding="utf-8")

    issues = ReviewSetupValidator(repo).validate(frozenset({"python_imports"}))
    assert len(issues) == 1
    assert issues[0].rule == "python_imports"
    assert alias_name in issues[0].message
    assert "(PY-07)" in issues[0].message


def test_python_imports_allows_domain_allowlist_and_non_top_level_stub_methods(tmp_path: Path) -> None:
    """Verify SHMAllocationPolicy, ZeroCopySendResponse, private classes, and stub methods pass."""
    repo = build_minimal_review_tree(tmp_path)
    pkg_dir = repo / "src/py/vertebra/sample"
    pkg_dir.mkdir(parents=True, exist_ok=True)
    (pkg_dir / "allowed.py").write_text(
        "from vertebra._vertebra import Response as NativeResponse\n\n"
        '__all__ = ("SHMAllocationPolicy", "ZeroCopySendResponse")\n\n'
        "class SHMAllocationPolicy:\n"
        "    pass\n\n"
        "class ZeroCopySendResponse:\n"
        "    pass\n\n"
        "class _ShmInternalBuffer:\n"
        "    pass\n\n"
        "def py_local_helper() -> str:\n"
        '    return "ok"\n',
        encoding="utf-8",
    )
    (repo / "src/py/vertebra/_sample.pyi").write_text(
        "class StorageClient:\n    def py_internal_method(self) -> None: ...\n\ndef sign_url() -> str: ...\n",
        encoding="utf-8",
    )

    issues = ReviewSetupValidator(repo).validate(frozenset({"python_imports"}))
    assert issues == []


def test_validator_raises_on_broken_areas_toml(tmp_path: Path) -> None:
    """Verify ReviewSetupValidator raises on invalid TOML or manifest schema errors."""
    repo = build_minimal_review_tree(tmp_path)
    areas_path = repo / ".agents/skills/review-core/references/areas.toml"
    areas_path.write_text("schema_version = [broken\n", encoding="utf-8")

    with pytest.raises(tomllib.TOMLDecodeError):
        ReviewSetupValidator(repo)

    areas_path.write_text('schema_version = "not-an-int"\n', encoding="utf-8")
    with pytest.raises(msgspec.ValidationError):
        ReviewSetupValidator(repo)


def test_markdown_document_normalizes_yaml_dates_to_iso_strings(tmp_path: Path) -> None:
    """Verify MarkdownDocument.parse converts unquoted YAML dates and datetimes to ISO strings."""
    md_file = tmp_path / "dates.md"
    md_file.write_text(
        "---\n"
        "title: Dated Doc\n"
        "created: 2026-12-06\n"
        "updated: 2026-12-06T03:45:00Z\n"
        "verified:\n"
        "  - by: agent\n"
        "    at: 2026-12-06\n"
        "---\n\n"
        "# Dated Doc\n",
        encoding="utf-8",
    )
    doc = MarkdownDocument.parse(md_file)
    assert doc.frontmatter["created"] == "2026-12-06"
    assert doc.frontmatter["updated"] == "2026-12-06T03:45:00Z"
    assert doc.frontmatter["verified"] == [{"by": "agent", "at": "2026-12-06"}]


def test_cli_validate_route_and_ledger_subcommands(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Verify argparse CLI subcommands preserve flags, output format, and exit codes."""
    repo = build_minimal_review_tree(tmp_path)

    assert main([]) == 0
    help_out = capsys.readouterr()
    assert "validate" in help_out.out
    assert "route" in help_out.out
    assert "ledger" in help_out.out

    assert main(["validate", "--rules", "bundles,privacy", "--repo-root", str(repo)]) == 0
    assert capsys.readouterr().err == ""

    assert main(["route", "--base", "HEAD"]) == 0
    _ = capsys.readouterr()

    monkeypatch.chdir(repo)
    assert main(["validate", "--rules", "bundles,privacy"]) == 0
    assert capsys.readouterr().err == ""

    monkeypatch.setattr("sys.stdin", io.StringIO("src/rs/channel.rs\n"))
    assert main(["route", "--files"]) == 0
    routed_out = capsys.readouterr().out
    assert routed_out == "[runtime-ipc:rings]\n  src/rs/channel.rs\n"

    assert main(["ledger"]) == 1
    assert "Usage:" in capsys.readouterr().err

    ledger_path = repo / "finding-ledger.md"
    ledger_path.write_text(
        "### RT-01 · minor · src/rs/channel.rs:L1-L1\n"
        "- **Finding**: Minor note.\n"
        "- **Evidence**: Line 1.\n"
        "- **Fix**: Keep clean.\n"
        "- **Confidence**: verified\n"
        "- **Status**: open\n",
        encoding="utf-8",
    )
    assert main(["ledger", str(ledger_path)]) == 0
    assert capsys.readouterr().err == ""
