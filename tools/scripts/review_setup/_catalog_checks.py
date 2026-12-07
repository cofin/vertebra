"""Manifest, checklist, and false-positive suppression validation rules."""

import re
from pathlib import Path

from tools.scripts.review_setup._loaders import (
    _get_tracked_files,
    _load_checklist_ids_and_retired,
    _strip_leading_dot_slash,
)
from tools.scripts.review_setup.manifest import ReviewIssue, ReviewManifest
from tools.scripts.review_setup.router import _matches_any

__all__: list[str] = [
    "check_checklist",
    "check_manifest",
    "check_suppressions",
]


def check_manifest(
    repo_root: Path,
    manifest_path: Path,
    manifest: ReviewManifest | None,
) -> list[ReviewIssue]:
    """Validate areas.toml schema, prefixes, path coverage, and knowledge links."""
    issues: list[ReviewIssue] = []
    rel_path = str(manifest_path.relative_to(repo_root))

    if not manifest_path.exists():
        return [ReviewIssue("manifest", rel_path, 1, "manifest file does not exist")]

    if manifest is None:
        return [ReviewIssue("manifest", rel_path, 1, "failed to parse areas.toml")]

    if manifest.schema_version != 1:
        issues.append(
            ReviewIssue(
                "manifest",
                rel_path,
                1,
                f"schema_version must be 1, found {manifest.schema_version}",
            )
        )

    seen_prefixes: set[str] = set()
    area_slug_re = re.compile(r"^[a-z0-9-]+$")
    prefix_re = re.compile(r"^[A-Z]{2,5}$")

    tracked_files = _get_tracked_files(repo_root)

    for area_name, area in manifest.areas.items():
        if not area_slug_re.match(area_name):
            issues.append(
                ReviewIssue(
                    "manifest",
                    rel_path,
                    1,
                    f"area name '{area_name}' must be a lowercase slug",
                )
            )

        if not prefix_re.match(area.prefix):
            issues.append(
                ReviewIssue(
                    "manifest",
                    rel_path,
                    1,
                    f"prefix '{area.prefix}' for area '{area_name}' must match [A-Z]{{2,5}}",
                )
            )

        if area.prefix in seen_prefixes:
            issues.append(
                ReviewIssue(
                    "manifest",
                    rel_path,
                    1,
                    f"duplicate prefix '{area.prefix}' in area '{area_name}'",
                )
            )
        seen_prefixes.add(area.prefix)

        if not area.cross_cutting:
            area_matches = False
            for p in area.paths:
                if any(_matches_any(tf, [p]) for tf in tracked_files):
                    area_matches = True
                    break
            if not area_matches and tracked_files:
                issues.append(
                    ReviewIssue(
                        "manifest",
                        rel_path,
                        1,
                        f"area '{area_name}' paths match no tracked files",
                    )
                )

        for shard in area.shards:
            shard_matches = False
            for p in shard.paths:
                if any(_matches_any(tf, [p]) for tf in tracked_files):
                    shard_matches = True
                    break
            if not shard_matches and tracked_files:
                issues.append(
                    ReviewIssue(
                        "manifest",
                        rel_path,
                        1,
                        f"shard '{shard.name}' in area '{area_name}' paths match no tracked files",
                    )
                )

        for kp in area.knowledge:
            kp_cleaned = _strip_leading_dot_slash(kp)
            if not (repo_root / kp_cleaned).exists():
                issues.append(
                    ReviewIssue(
                        "manifest",
                        rel_path,
                        1,
                        f"knowledge path '{kp}' for area '{area_name}' does not exist",
                    )
                )

    if tracked_files:
        orphan_source_files: list[str] = []
        non_cross_cutting_areas = [a for a in manifest.areas.values() if not a.cross_cutting]
        for tf in tracked_files:
            if (
                tf.startswith("src/rs/")
                or tf.startswith("src/py/vertebra/")
                or tf.startswith("src/ts/vertebra-client/src/")
            ):
                owned = any(_matches_any(tf, area.paths) for area in non_cross_cutting_areas)
                if not owned:
                    orphan_source_files.append(tf)

        for orphan in orphan_source_files[:10]:
            issues.append(
                ReviewIssue(
                    "manifest",
                    rel_path,
                    1,
                    f"tracked source file '{orphan}' not owned by any non-cross-cutting area",
                )
            )

    return issues


def check_checklist(repo_root: Path, manifest: ReviewManifest | None) -> list[ReviewIssue]:
    """Validate checklist sections, ID uniqueness, ordering, and syntax."""
    issues: list[ReviewIssue] = []
    chk_path = repo_root / ".agents/skills/review-core/references/checklist.md"
    rel_path = str(chk_path.relative_to(repo_root))

    if not chk_path.exists():
        return [ReviewIssue("checklist", rel_path, 1, "checklist file does not exist")]

    content = chk_path.read_text(encoding="utf-8")
    lines = content.splitlines()

    section_re = re.compile(r"^##\s+(?P<prefix>[A-Z]{2,5}):\s+.+$")
    item_re = re.compile(r"^-\s+\*\*(?P<id>(?P<prefix>[A-Z]{2,5})-(?P<num>\d{2}))\*\*:\s+.+Verify:\s+.+$")
    retired_re = re.compile(r"^-\s+~~\*\*(?P<id>(?P<prefix>[A-Z]{2,5})-(?P<num>\d{2}))\*\*~~:\s+retired(?:\s+\(.+\))?$")

    seen_ids: set[str] = set()
    seen_section_prefixes: set[str] = set()
    current_section_prefix: str | None = None
    last_num_in_section: int = 0

    manifest_prefixes = {a.prefix for a in manifest.areas.values()} if manifest else set()

    for line_no, line in enumerate(lines, start=1):
        sec_match = section_re.match(line)
        if sec_match:
            prefix = sec_match.group("prefix")
            current_section_prefix = prefix
            seen_section_prefixes.add(prefix)
            last_num_in_section = 0
            if manifest_prefixes and prefix not in manifest_prefixes:
                issues.append(
                    ReviewIssue(
                        "checklist",
                        rel_path,
                        line_no,
                        f"section prefix '{prefix}' not declared in manifest",
                    )
                )
            continue

        item_match = item_re.match(line) or retired_re.match(line)
        if item_match:
            cid = item_match.group("id")
            prefix = item_match.group("prefix")
            num = int(item_match.group("num"))

            if current_section_prefix is None or prefix != current_section_prefix:
                issues.append(
                    ReviewIssue(
                        "checklist",
                        rel_path,
                        line_no,
                        f"item '{cid}' prefix does not match section '{current_section_prefix}'",
                    )
                )

            if cid in seen_ids:
                issues.append(
                    ReviewIssue(
                        "checklist",
                        rel_path,
                        line_no,
                        f"duplicate checklist ID '{cid}'",
                    )
                )
            seen_ids.add(cid)

            if num <= last_num_in_section:
                issues.append(
                    ReviewIssue(
                        "checklist",
                        rel_path,
                        line_no,
                        f"checklist ID '{cid}' not strictly increasing (was {last_num_in_section})",
                    )
                )
            last_num_in_section = num

    if manifest_prefixes:
        for p in manifest_prefixes:
            if p not in seen_section_prefixes:
                issues.append(
                    ReviewIssue(
                        "checklist",
                        rel_path,
                        1,
                        f"manifest prefix '{p}' has no section in checklist.md",
                    )
                )

    return issues


def check_suppressions(repo_root: Path, manifest: ReviewManifest | None) -> list[ReviewIssue]:
    """Validate false-positive suppression catalog headings, IDs, and links."""
    issues: list[ReviewIssue] = []
    fp_path = repo_root / ".agents/skills/review-core/references/false-positive-suppressions.md"
    rel_path = str(fp_path.relative_to(repo_root))

    if not fp_path.exists():
        return [ReviewIssue("suppressions", rel_path, 1, "suppressions file does not exist")]

    content = fp_path.read_text(encoding="utf-8")
    lines = content.splitlines()

    heading_re = re.compile(r"^###\s+FP-(?P<prefix>[A-Z]{2,5})-(?P<num>\d{2}):\s+.+$")

    manifest_prefixes = {a.prefix for a in manifest.areas.values()} if manifest else set()
    valid_checklist_ids, retired_ids = _load_checklist_ids_and_retired(repo_root)
    tracked_files = _get_tracked_files(repo_root)

    seen_fps: set[str] = set()
    idx = 0
    while idx < len(lines):
        line = lines[idx]
        line_no = idx + 1
        if line.startswith("### "):
            m = heading_re.match(line)
            if not m:
                issues.append(
                    ReviewIssue(
                        "suppressions",
                        rel_path,
                        line_no,
                        f"malformed suppression heading: '{line}'",
                    )
                )
                idx += 1
                continue

            prefix = m.group("prefix")
            num_str = m.group("num")
            fp_id = f"FP-{prefix}-{num_str}"

            if fp_id in seen_fps:
                issues.append(
                    ReviewIssue(
                        "suppressions",
                        rel_path,
                        line_no,
                        f"duplicate suppression ID '{fp_id}'",
                    )
                )
            seen_fps.add(fp_id)

            if manifest_prefixes and prefix not in manifest_prefixes:
                issues.append(
                    ReviewIssue(
                        "suppressions",
                        rel_path,
                        line_no,
                        f"unknown prefix '{prefix}' in suppression ID '{fp_id}'",
                    )
                )

            entry_lines: dict[str, str] = {}
            sub_idx = idx + 1
            while sub_idx < len(lines):
                sub_line = lines[sub_idx].strip()
                if sub_line.startswith("### ") or sub_line.startswith("---"):
                    break
                for tag in ("Applies to", "Scope", "Do not flag", "Why"):
                    marker = f"- **{tag}**:"
                    if sub_line.startswith(marker):
                        entry_lines[tag] = sub_line[len(marker) :].strip()
                sub_idx += 1

            for required_tag in ("Applies to", "Scope", "Do not flag", "Why"):
                if required_tag not in entry_lines:
                    issues.append(
                        ReviewIssue(
                            "suppressions",
                            rel_path,
                            line_no,
                            f"suppression '{fp_id}' missing '{required_tag}' bullet",
                        )
                    )

            applies_to_val = entry_lines.get("Applies to", "")
            if applies_to_val:
                for cid_raw in applies_to_val.split(","):
                    cid = cid_raw.strip()
                    if not cid:
                        continue
                    if valid_checklist_ids and cid not in valid_checklist_ids:
                        issues.append(
                            ReviewIssue(
                                "suppressions",
                                rel_path,
                                line_no,
                                f"suppression '{fp_id}' references unknown checklist ID '{cid}'",
                            )
                        )
                    if cid in retired_ids:
                        issues.append(
                            ReviewIssue(
                                "suppressions",
                                rel_path,
                                line_no,
                                f"suppression '{fp_id}' references retired checklist ID '{cid}'",
                            )
                        )

            scope_val = entry_lines.get("Scope", "")
            if scope_val and tracked_files:
                scopes = [s.strip().strip("`").strip("'") for s in scope_val.split(",") if s.strip()]
                for sc in scopes:
                    if not any(_matches_any(tf, [sc]) for tf in tracked_files):
                        issues.append(
                            ReviewIssue(
                                "suppressions",
                                rel_path,
                                line_no,
                                f"suppression '{fp_id}' Scope '{sc}' matches no tracked files",
                            )
                        )

            why_val = entry_lines.get("Why", "")
            if why_val:
                link_match = re.search(r"\[([^\]]+)\]\(([^)]+)\)", why_val)
                if link_match:
                    target = link_match.group(2).strip()
                    resolved = (fp_path.parent / target).resolve()
                    if not resolved.exists():
                        issues.append(
                            ReviewIssue(
                                "suppressions",
                                rel_path,
                                line_no,
                                f"suppression '{fp_id}' Why link '{target}' does not resolve",
                            )
                        )

        idx += 1

    return issues
