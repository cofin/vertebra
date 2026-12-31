"""Shared filesystem and catalog loaders for review setup validation."""

import re
import subprocess
from pathlib import Path

__all__: list[str] = [
    "_get_tracked_files",
    "_load_checklist_ids_and_retired",
    "_load_suppression_ids",
    "_strip_leading_dot_slash",
]


def _strip_leading_dot_slash(p: str) -> str:
    """Safely strip leading ./ or / without removing leading dot from hidden directory names."""
    if p.startswith("./"):
        return p[2:]
    if p.startswith("/"):
        return p[1:]
    return p


def _load_checklist_ids_and_retired(repo_root: Path) -> tuple[set[str], set[str]]:
    """Load active and retired checklist IDs from checklist.md if present."""
    chk_path = repo_root / ".agents/skills/review-core/references/checklist.md"
    if not chk_path.exists():
        return set(), set()
    active_ids: set[str] = set()
    retired_ids: set[str] = set()
    item_re = re.compile(r"^-\s+\*\*(?P<id>[A-Z]{2,5}-\d{2})\*\*")
    retired_re = re.compile(r"^-\s+~~\*\*(?P<id>[A-Z]{2,5}-\d{2})\*\*")
    for line in chk_path.read_text(encoding="utf-8").splitlines():
        if m_act := item_re.match(line):
            active_ids.add(m_act.group("id"))
        elif m_ret := retired_re.match(line):
            retired_ids.add(m_ret.group("id"))
    return active_ids, retired_ids


def _load_suppression_ids(repo_root: Path) -> set[str]:
    """Load false-positive suppression IDs from false-positive-suppressions.md if present."""
    fp_path = repo_root / ".agents/skills/review-core/references/false-positive-suppressions.md"
    if not fp_path.exists():
        return set()
    fp_re = re.compile(r"^###\s+(?P<id>FP-[A-Z]+-\d{2}):")
    return {m.group("id") for line in fp_path.read_text(encoding="utf-8").splitlines() if (m := fp_re.match(line))}


def _get_tracked_files(repo_root: Path) -> list[str]:
    """Collect tracked source files under repo root."""
    res: subprocess.CompletedProcess[str] | None = None
    try:
        res = subprocess.run(
            ["git", "ls-files"],
            cwd=repo_root,
            capture_output=True,
            text=True,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        res = None
    if res is not None and res.returncode == 0 and res.stdout.strip():
        return [line.strip() for line in res.stdout.splitlines() if line.strip()]

    ignored_parts = {
        "target",
        "node_modules",
        ".venv",
        "__pycache__",
        ".git",
        "build",
        "dist",
    }
    src_files: list[str] = []
    for base in ("crates", "python", "tests", "js", ".agents", "tools", "docs"):
        p = repo_root / base
        if p.exists():
            src_files.extend(
                str(f.relative_to(repo_root))
                for f in p.rglob("*")
                if f.is_file() and not any(part in f.parts for part in ignored_parts)
            )
    return src_files
