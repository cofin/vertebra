"""Identify the checkout used for benchmark reports."""

import subprocess
from pathlib import Path


def get_git_commit(repo_root: Path) -> str:
    """Retrieve the current Git commit hash or fallback string."""
    try:
        res = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=repo_root,
            capture_output=True,
            text=True,
            check=False,
        )
    except OSError:
        return "unknown"
    if res.returncode == 0 and res.stdout.strip():
        return res.stdout.strip()
    return "unknown"
