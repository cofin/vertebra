"""Markdown frontmatter, heading, link, and truth-block parser."""

import datetime
import re
from pathlib import Path

import msgspec
import yaml

__all__: list[str] = [
    "MarkdownDocument",
    "_normalize_yaml_value",
]


class MarkdownDocument(msgspec.Struct, frozen=True, gc=False):
    """Parsed markdown file with frontmatter, headings, links, and truth block."""

    path: Path
    frontmatter: dict[str, object]
    body: str
    truth_lines: list[str]
    truth_span: tuple[int, int] | None
    headings: list[tuple[int, str, int]]
    links: list[tuple[str, int]]
    total_lines: int

    @classmethod
    def parse(cls, path: Path) -> "MarkdownDocument":
        """Parse frontmatter and structural blocks from a markdown document."""
        content = path.read_text(encoding="utf-8")
        lines = content.splitlines()
        total_lines = len(lines)

        frontmatter: dict[str, object] = {}
        body_start_line = 0

        if lines and lines[0].strip() == "---":
            yaml_lines: list[str] = []
            idx = 1
            while idx < len(lines):
                line = lines[idx]
                if line.strip() == "---":
                    body_start_line = idx + 1
                    break
                yaml_lines.append(line)
                idx += 1
            loaded = yaml.safe_load("\n".join(yaml_lines))
            if isinstance(loaded, dict):
                frontmatter = {str(key): _normalize_yaml_value(value) for key, value in loaded.items()}

        body_lines = lines[body_start_line:]
        body = "\n".join(body_lines)

        truth_lines: list[str] = []
        truth_span: tuple[int, int] | None = None
        in_truth = False
        truth_start = 0

        headings: list[tuple[int, str, int]] = []
        links: list[tuple[str, int]] = []
        heading_re = re.compile(r"^(#{1,6})\s+(.+)$")
        link_re = re.compile(r"\[([^\]]+)\]\(([^)]+)\)")

        in_code_fence = False
        fence_char = ""

        for line_idx, line in enumerate(lines, start=1):
            stripped = line.strip()
            if stripped.startswith("```") or stripped.startswith("~~~~"):
                current_fence = stripped[:3]
                if not in_code_fence:
                    in_code_fence = True
                    fence_char = current_fence
                elif current_fence == fence_char:
                    in_code_fence = False
                if in_truth:
                    truth_lines.append(line)
                continue

            if in_code_fence:
                if in_truth:
                    truth_lines.append(line)
                continue

            if stripped == "<!-- truth: start -->":
                in_truth = True
                truth_start = line_idx
                continue
            if stripped == "<!-- truth: end -->":
                in_truth = False
                truth_span = (truth_start, line_idx)
                continue
            if in_truth:
                truth_lines.append(line)

            match = heading_re.match(line)
            if match:
                level = len(match.group(1))
                text = match.group(2).strip()
                headings.append((level, text, line_idx))

            for match in link_re.finditer(line):
                target = match.group(2).strip()
                if not target.startswith(("http://", "https://", "mailto:", "#")):
                    links.append((target, line_idx))

        return cls(
            path=path,
            frontmatter=frontmatter,
            body=body,
            truth_lines=truth_lines,
            truth_span=truth_span,
            headings=headings,
            links=links,
            total_lines=total_lines,
        )


def _normalize_yaml_value(value: object) -> object:
    """Convert YAML date and datetime scalars back to ISO strings recursively."""
    if isinstance(value, datetime.datetime):
        return value.isoformat().replace("+00:00", "Z")
    if isinstance(value, datetime.date):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(key): _normalize_yaml_value(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_normalize_yaml_value(item) for item in value]
    return value
