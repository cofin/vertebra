"""Path router mapping changed files to owning review areas and shards."""

import fnmatch
from collections.abc import Sequence
from pathlib import Path

from tools.scripts.review_setup._loaders import _strip_leading_dot_slash
from tools.scripts.review_setup.manifest import ReviewManifest

__all__: list[str] = [
    "ReviewRouter",
    "_matches_any",
]


def _matches_any(path: str, patterns: Sequence[str]) -> bool:
    """Check if path matches any glob pattern."""
    for pat in patterns:
        cleaned_pat = _strip_leading_dot_slash(pat)
        if fnmatch.fnmatch(path, cleaned_pat):
            return True
        if cleaned_pat.endswith("/**") and (path.startswith(cleaned_pat[:-3] + "/") or path == cleaned_pat[:-3]):
            return True
    return False


class ReviewRouter:
    """Routes changed file paths to corresponding review areas and shards."""

    def __init__(self, manifest: ReviewManifest, repo_root: Path) -> None:
        self._manifest = manifest
        self._repo_root = repo_root

    def route(self, paths: Sequence[str]) -> dict[str, list[str]]:
        """Map paths to area or area:shard keys."""
        routed: dict[str, list[str]] = {}
        any_code_matched = False

        normalized_paths = [_strip_leading_dot_slash(p.strip()) for p in paths if p.strip()]

        for area_name, area in self._manifest.areas.items():
            if area.cross_cutting:
                continue
            matched_area_paths: list[str] = []
            for path in normalized_paths:
                if _matches_any(path, area.paths):
                    matched_area_paths.append(path)
                    any_code_matched = True

            if not matched_area_paths:
                continue

            if not area.shards:
                routed.setdefault(area_name, []).extend(matched_area_paths)
            else:
                assigned_to_shard: set[str] = set()
                for shard in area.shards:
                    shard_key = f"{area_name}:{shard.name}"
                    for path in matched_area_paths:
                        if _matches_any(path, shard.paths):
                            routed.setdefault(shard_key, []).append(path)
                            assigned_to_shard.add(path)
                unsharded = [p for p in matched_area_paths if p not in assigned_to_shard]
                if unsharded:
                    routed.setdefault(area_name, []).extend(unsharded)

        if any_code_matched:
            for area_name, area in self._manifest.areas.items():
                if area.cross_cutting:
                    routed[area_name] = list(normalized_paths)

        return routed
