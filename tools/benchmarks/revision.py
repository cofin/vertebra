"""Identify the checkout used for benchmark reports."""

import subprocess
from pathlib import Path


def get_git_commit(repo_root: Path) -> str:
    """Retrieve the current Git commit hash, appending ``-dirty`` when the tree has changes."""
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
    commit = res.stdout.strip()
    if res.returncode != 0 or not commit:
        return "unknown"
    try:
        status = subprocess.run(
            ["git", "status", "--porcelain"],
            cwd=repo_root,
            capture_output=True,
            text=True,
            check=False,
        )
    except OSError:
        return f"{commit}-dirty"
    if status.returncode != 0 or status.stdout.strip():
        return f"{commit}-dirty"
    return commit
