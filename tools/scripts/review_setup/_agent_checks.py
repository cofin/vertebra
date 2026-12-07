"""Skill, agent definition, index, and filesystem hygiene validation rules."""

import re
from pathlib import Path

from tools.scripts.review_setup._loaders import (
    _load_checklist_ids_and_retired,
    _load_suppression_ids,
)
from tools.scripts.review_setup.manifest import ReviewIssue, ReviewManifest
from tools.scripts.review_setup.markdown import MarkdownDocument

__all__: list[str] = [
    "check_agents",
    "check_files",
    "check_index",
    "check_skills",
]


def check_skills(repo_root: Path, manifest: ReviewManifest | None) -> list[ReviewIssue]:
    """Validate review capability skills, line budgets, and FP parity."""
    issues: list[ReviewIssue] = []
    skills_root = repo_root / ".agents/skills"
    if not skills_root.exists():
        return issues

    if manifest is None:
        return issues

    max_lines = manifest.policy.max_review_skill_lines
    max_truth = manifest.policy.max_truth_lines

    existing_fp_ids = _load_suppression_ids(repo_root)
    active_cids, retired_cids = _load_checklist_ids_and_retired(repo_root)
    all_cids = active_cids | retired_cids

    for area_name, area in manifest.areas.items():
        skill_file = skills_root / f"review-{area_name}" / "SKILL.md"
        rel_file = str(skill_file.relative_to(repo_root))
        doc = _validate_skill_doc(
            issues,
            skill_file,
            rel_file,
            expected_name=f"review-{area_name}",
            missing_message=f"missing skill file for area '{area_name}'",
            max_lines=max_lines,
            max_truth=max_truth,
        )
        if doc is None:
            continue

        skill_fp_indexed: set[str] = set()
        in_suppressions_index = False
        for line_no, line in enumerate(skill_file.read_text(encoding="utf-8").splitlines(), start=1):
            if line.startswith("## Suppressions Index"):
                in_suppressions_index = True
                continue
            if in_suppressions_index and line.startswith("## "):
                in_suppressions_index = False
            if in_suppressions_index:
                m = re.search(r"\b(FP-[A-Z]+-\d{2})\b", line)
                if m:
                    skill_fp_indexed.add(m.group(1))
            for match in re.finditer(r"\b([A-Z]{2,5}-\d{2})\b", line):
                start = match.start()
                if start >= 3 and line[start - 3 : start] == "FP-":
                    continue
                cid = match.group(1)
                if all_cids and cid not in all_cids:
                    issues.append(ReviewIssue("skills", rel_file, line_no, f"unknown checklist ID {cid}"))

        area_fps = {fpid for fpid in existing_fp_ids if fpid.startswith(f"FP-{area.prefix}-")}
        for fp in area_fps - skill_fp_indexed:
            issues.append(
                ReviewIssue("skills", rel_file, 1, f"suppression '{fp}' missing from skill Suppressions Index")
            )
        for fp in skill_fp_indexed - existing_fp_ids:
            issues.append(ReviewIssue("skills", rel_file, 1, f"skill indexes unknown suppression '{fp}'"))

    for child in skills_root.iterdir():
        if not child.is_dir():
            continue
        if child.name.startswith("review-"):
            if child.name != "review-core" and child.name[len("review-") :] not in manifest.areas:
                issues.append(
                    ReviewIssue(
                        "skills",
                        str(child.relative_to(repo_root)),
                        1,
                        f"review skill directory '{child.name}' has no area in areas.toml",
                    )
                )
            continue

        domain_skill_file = child / "SKILL.md"
        _validate_skill_doc(
            issues,
            domain_skill_file,
            str(domain_skill_file.relative_to(repo_root)),
            expected_name=child.name,
            missing_message=f"missing SKILL.md in skill directory '{child.name}'",
            max_lines=max_lines,
            max_truth=max_truth,
        )

    return issues


def _validate_skill_doc(
    issues: list[ReviewIssue],
    skill_file: Path,
    rel_file: str,
    *,
    expected_name: str,
    missing_message: str,
    max_lines: int,
    max_truth: int,
) -> MarkdownDocument | None:
    if not skill_file.exists():
        issues.append(ReviewIssue("skills", rel_file, 1, missing_message))
        return None
    doc = MarkdownDocument.parse(skill_file)
    if doc.frontmatter.get("name") != expected_name:
        issues.append(ReviewIssue("skills", rel_file, 1, f"frontmatter name must be '{expected_name}'"))
    desc = doc.frontmatter.get("description")
    if not desc or not str(desc).strip():
        issues.append(ReviewIssue("skills", rel_file, 1, "frontmatter description must not be empty"))
    if doc.total_lines > max_lines:
        issues.append(
            ReviewIssue(
                "skills",
                rel_file,
                doc.total_lines,
                f"skill line count {doc.total_lines} exceeds budget {max_lines}",
            )
        )
    if not doc.truth_lines or doc.truth_span is None:
        issues.append(ReviewIssue("skills", rel_file, 1, "missing <!-- truth: start --> .. <!-- truth: end --> block"))
    elif len(doc.truth_lines) > max_truth:
        issues.append(
            ReviewIssue(
                "skills",
                rel_file,
                doc.truth_span[0],
                f"truth block line count {len(doc.truth_lines)} exceeds budget {max_truth}",
            )
        )
    for target, line_no in doc.links:
        target_clean = target.split("#")[0]
        if target_clean and not (skill_file.parent / target_clean).resolve().exists():
            issues.append(ReviewIssue("skills", rel_file, line_no, f"relative link '{target}' does not resolve"))
    return doc


def check_agents(repo_root: Path, manifest: ReviewManifest | None) -> list[ReviewIssue]:
    """Validate custom agent definitions, tools, commands, and preloads."""
    issues: list[ReviewIssue] = []
    agents_dir = repo_root / ".agents/agents"
    if not agents_dir.exists():
        return issues

    if manifest is None:
        return issues

    agent_policy = manifest.agents
    valid_tools = set(agent_policy.valid_tools)
    write_tools = set(agent_policy.write_tools)
    req_tools = set(agent_policy.reviewer_required_tools)
    extra_spec = set(agent_policy.specialist_extra_tools)
    forbidden_cmds = [re.compile(pat) for pat in agent_policy.reviewer_forbidden_commands]
    prohibition_markers = manifest.policy.prohibition_line_markers

    expected_files: set[str] = set()
    for area_name in manifest.areas:
        expected_files.add(f"{area_name}-reviewer.md")
        expected_files.add(f"{area_name}-specialist.md")

    actual_files = {f.name for f in agents_dir.iterdir() if f.is_file()}

    for extra in actual_files - expected_files:
        issues.append(
            ReviewIssue(
                "agents",
                f".agents/agents/{extra}",
                1,
                f"unexpected agent file in .agents/agents/: '{extra}'",
            )
        )

    for expected in expected_files:
        fpath = agents_dir / expected
        rel_file = str(fpath.relative_to(repo_root))
        if not fpath.exists():
            issues.append(
                ReviewIssue(
                    "agents",
                    rel_file,
                    1,
                    f"missing required agent definition '{expected}'",
                )
            )
            continue

        doc = MarkdownDocument.parse(fpath)
        stem = fpath.stem
        is_reviewer = stem.endswith("-reviewer")
        area_name = stem.rsplit("-", 1)[0]

        if doc.frontmatter.get("name") != stem:
            issues.append(
                ReviewIssue(
                    "agents",
                    rel_file,
                    1,
                    f"frontmatter name '{doc.frontmatter.get('name')}' must match stem '{stem}'",
                )
            )

        desc = doc.frontmatter.get("description")
        if not desc or not str(desc).strip():
            issues.append(
                ReviewIssue(
                    "agents",
                    rel_file,
                    1,
                    "description must be non-empty",
                )
            )

        if doc.frontmatter.get("model") not in {agent_policy.model, "inherit"}:
            issues.append(
                ReviewIssue(
                    "agents",
                    rel_file,
                    1,
                    f"model must be '{agent_policy.model}' or 'inherit'",
                )
            )

        if doc.frontmatter.get("mainAgent") is not False:
            issues.append(ReviewIssue("agents", rel_file, 1, "mainAgent must be false"))

        if doc.frontmatter.get("subagent") is not True:
            issues.append(ReviewIssue("agents", rel_file, 1, "subagent must be true"))

        if doc.frontmatter.get("commandExecutionPolicy") not in {"auto", "off", "sandbox"}:
            issues.append(
                ReviewIssue(
                    "agents",
                    rel_file,
                    1,
                    "commandExecutionPolicy must be 'auto', 'off', or 'sandbox'",
                )
            )

        raw_tools = doc.frontmatter.get("tools")
        tools_list = list(raw_tools) if isinstance(raw_tools, list) else []
        tools_set = set(tools_list)

        for t in tools_set:
            if t not in valid_tools:
                issues.append(
                    ReviewIssue(
                        "agents",
                        rel_file,
                        1,
                        f"declared tool '{t}' is not in valid_tools",
                    )
                )

        if is_reviewer:
            overlap = tools_set.intersection(write_tools)
            if overlap:
                issues.append(
                    ReviewIssue(
                        "agents",
                        rel_file,
                        1,
                        f"reviewer must not declare write tools: {', '.join(overlap)}",
                    )
                )
            missing_req = req_tools - tools_set
            if missing_req:
                issues.append(
                    ReviewIssue(
                        "agents",
                        rel_file,
                        1,
                        f"reviewer missing required tools: {', '.join(missing_req)}",
                    )
                )
        else:
            missing_spec = (req_tools | extra_spec) - tools_set
            if missing_spec:
                issues.append(
                    ReviewIssue(
                        "agents",
                        rel_file,
                        1,
                        f"specialist missing required tools: {', '.join(missing_spec)}",
                    )
                )

        raw_preloads = doc.frontmatter.get("preloadSkills")
        preloads = list(raw_preloads) if isinstance(raw_preloads, list) else []
        required_preloads = set(agent_policy.common_preload) | {f"review-{area_name}"}
        optional_preloads = {area_name} if (repo_root / f".agents/skills/{area_name}/SKILL.md").exists() else set()
        allowed_preloads = required_preloads | optional_preloads
        preload_set = set(preloads)
        if not required_preloads.issubset(preload_set) or not preload_set.issubset(allowed_preloads):
            issues.append(
                ReviewIssue(
                    "agents",
                    rel_file,
                    1,
                    f"preloadSkills must include {sorted(required_preloads)} (and optionally {sorted(optional_preloads)})",
                )
            )

        for p in preloads:
            skill_path = repo_root / f".agents/skills/{p}/SKILL.md"
            if not skill_path.exists():
                issues.append(
                    ReviewIssue(
                        "agents",
                        rel_file,
                        1,
                        f"preloaded skill '{p}' does not exist on disk",
                    )
                )

        body_headings = {h[1] for h in doc.headings}
        if is_reviewer:
            required_sections = {
                "Scope",
                "Review Process",
                "Allowed Commands",
                "Output",
            }
        else:
            required_sections = {
                "Scope",
                "Implementation Process",
                "Verification",
                "Flow Integration",
            }

        for sec in required_sections:
            if sec not in body_headings:
                issues.append(
                    ReviewIssue(
                        "agents",
                        rel_file,
                        1,
                        f"missing required section '## {sec}'",
                    )
                )

        if is_reviewer:
            in_allowed = False
            in_prohibition = False
            allowed_heading_re = re.compile(r"^#{1,2}\s+Allowed Commands\s*$")
            any_section_re = re.compile(r"^#{1,2}\s+")
            for line_no, line in enumerate(fpath.read_text(encoding="utf-8").splitlines(), start=1):
                if allowed_heading_re.match(line):
                    in_allowed = True
                    in_prohibition = False
                    continue
                if in_allowed and any_section_re.match(line):
                    in_allowed = False
                    in_prohibition = False
                if in_allowed:
                    lower_line = line.lower()
                    if any(marker in lower_line for marker in prohibition_markers):
                        in_prohibition = True
                        continue
                    if not in_prohibition:
                        for forbidden_re in forbidden_cmds:
                            if forbidden_re.search(line):
                                issues.append(
                                    ReviewIssue(
                                        "agents",
                                        rel_file,
                                        line_no,
                                        f"reviewer Allowed Commands contains forbidden command pattern: '{line.strip()}'",
                                    )
                                )

        for target, line_no in doc.links:
            target_clean = target.split("#")[0]
            if target_clean:
                resolved = (fpath.parent / target_clean).resolve()
                if not resolved.exists():
                    issues.append(
                        ReviewIssue(
                            "agents",
                            rel_file,
                            line_no,
                            f"relative link '{target}' does not resolve",
                        )
                    )

    return issues


def check_index(repo_root: Path, manifest: ReviewManifest | None) -> list[ReviewIssue]:
    """Validate .agents/skills/index.md area table rows and links."""
    issues: list[ReviewIssue] = []
    index_path = repo_root / ".agents/skills/index.md"
    rel_path = str(index_path.relative_to(repo_root))

    if not index_path.exists():
        return [ReviewIssue("index", rel_path, 1, "skills index.md does not exist")]

    content = index_path.read_text(encoding="utf-8")
    if manifest is None:
        return issues

    doc = MarkdownDocument.parse(index_path)
    for target, line_no in doc.links:
        target_clean = target.split("#")[0]
        if target_clean:
            resolved = (index_path.parent / target_clean).resolve()
            if not resolved.exists():
                issues.append(
                    ReviewIssue(
                        "index",
                        rel_path,
                        line_no,
                        f"link target does not exist: {target}",
                    )
                )

    for area_name in manifest.areas:
        pattern = re.compile(rf"\breview-{area_name}\b")
        if not pattern.search(content):
            issues.append(
                ReviewIssue(
                    "index",
                    rel_path,
                    1,
                    f"skills index missing entry for area '{area_name}'",
                )
            )

    return issues


def check_files(repo_root: Path) -> list[ReviewIssue]:
    """Validate absence of symlinks, executable bits, and gitignore status."""
    issues: list[ReviewIssue] = []
    agents_dir = repo_root / ".agents/agents"
    skills_dir = repo_root / ".agents/skills"

    for base_dir in (agents_dir, skills_dir):
        if not base_dir.exists():
            continue
        for path in base_dir.rglob("*"):
            rel_path = str(path.relative_to(repo_root))
            if path.is_symlink():
                issues.append(
                    ReviewIssue(
                        "files",
                        rel_path,
                        1,
                        f"symlink forbidden: {rel_path}",
                    )
                )
            elif path.is_file():
                mode = path.stat().st_mode
                if mode & 0o111:
                    issues.append(
                        ReviewIssue(
                            "files",
                            rel_path,
                            1,
                            f"file must not be executable: {rel_path}",
                        )
                    )

    if agents_dir.exists():
        gitignore_path = repo_root / ".gitignore"
        if gitignore_path.exists():
            gi_content = gitignore_path.read_text(encoding="utf-8")
            if "!.agents/agents/" not in gi_content:
                issues.append(
                    ReviewIssue(
                        "files",
                        ".gitignore",
                        1,
                        ".gitignore missing allow-list entry '!.agents/agents/'",
                    )
                )

    return issues
