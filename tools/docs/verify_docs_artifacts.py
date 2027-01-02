"""HTML quality, inventory, TOC budget, anchor integrity, and TypeScript export sync verifier for built Zensical docs."""

import argparse
import re
import sys
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote

from vertebra.utils.serializers import decode_json

__all__ = (
    "BANNED_PHRASES",
    "DocsVerificationError",
    "main",
    "verify_logo_parity",
    "verify_site_artifacts",
    "verify_typescript_exports",
)

BANNED_PHRASES: tuple[str, ...] = (
    "Represent a PEP 604 union type",
    "mypyc segmentation",
    "ABI boundary violations",
    "NameError: name 'tmp_path'",
    "tmp_path /",
    "Made with Zensical",
    "--8<--",
    "--8 < --",
    "litestar-org/vertebra",
    "vertebra-io/vertebra",
    "vertebra.litestar.dev",
)

_EMPTY_ATTRIBUTE_ROW_PATTERN = re.compile(
    r"<td>\s*<code>[^<]+</code>\s*</td>\s*<td>\s*</td>\s*<td>\s*<div class=\"doc-md-description\">\s*</div>\s*</td>",
    re.DOTALL,
)

_REQUIRED_ROOT_FILES: tuple[str, ...] = ("objects.inv", "llms.txt", "llms-full.txt")
_TS_NAMED_EXPORT_BLOCK_PATTERN = re.compile(r"export\s+(?:type\s+)?\{([^}]+)\}", re.DOTALL)
_TS_DIRECT_EXPORT_PATTERN = re.compile(
    r"^\s*export\s+(?:async\s+)?(?:class|function|const|type|interface|enum)\s+([A-Za-z_][A-Za-z0-9_]*)",
    re.MULTILINE,
)
_LOGO_BLOCK_PATTERN = re.compile(
    r"<!--\s*logos:([a-z0-9_-]+)\s*-->(.*?)<!--\s*/logos:\1\s*-->",
    re.DOTALL,
)
_LOGO_IMG_TAG_SRC_PATTERN = re.compile(r'<img\b[^>]*\bsrc="([^"]+)"')
_README_LOGO_URL_PREFIX = "https://cofin.github.io/vertebra/assets/logos/"
_LOGO_GROUP_DOCS: dict[str, Path] = {
    "protocols": Path("docs/usage/server-and-workers.md"),
    "frameworks": Path("docs/usage/server-and-workers.md"),
    "databases": Path("docs/usage/databases.md"),
    "storage": Path("docs/usage/storage.md"),
}


class DocsVerificationError(RuntimeError):
    """Raised when built documentation artifacts violate structural or hygiene gates."""

    def __init__(self, violations: list[str]) -> None:
        self.violations = violations
        super().__init__("\n".join(violations))


def verify_site_artifacts(
    site_dir: Path,
    *,
    max_page_bytes: int = 180_000,
    max_reference_bytes: int = 120_000,
    max_toc_items: int = 14,
    ts_doc_path: Path | None = None,
    package_json_path: Path | None = None,
    index_ts_path: Path | None = None,
) -> list[str]:
    """Verify built Zensical site artifacts and raise DocsVerificationError on violations."""
    violations: list[str] = []

    if not site_dir.is_dir():
        raise DocsVerificationError([f"Missing site directory: {site_dir}"])

    for required_name in _REQUIRED_ROOT_FILES:
        artifact = site_dir / required_name
        if not artifact.is_file() or artifact.stat().st_size == 0:
            violations.append(f"Missing or empty required artifact: {artifact}")

    html_files = sorted(site_dir.rglob("*.html"))
    if not html_files:
        violations.append(f"No built HTML files found under {site_dir}")

    for html_file in html_files:
        rel_posix = html_file.relative_to(site_dir).as_posix()
        if rel_posix.startswith("rustdoc/"):
            continue
        raw_bytes = html_file.read_bytes()
        byte_len = len(raw_bytes)
        text = raw_bytes.decode("utf-8", errors="replace")

        is_api_reference = rel_posix.startswith("reference/") and rel_posix not in {
            "reference/cli/index.html",
            "reference/cli.html",
        }

        if not _is_size_exempt(rel_posix):
            limit = max_reference_bytes if is_api_reference else max_page_bytes
            if byte_len > limit:
                violations.append(f"{rel_posix}: HTML size {byte_len} bytes exceeds limit of {limit} bytes")

        violations.extend(
            f"{rel_posix}: contains banned documentation leak phrase {phrase!r}"
            for phrase in BANNED_PHRASES
            if phrase in text
        )

        if rel_posix.startswith("reference/") and _EMPTY_ATTRIBUTE_ROW_PATTERN.search(text):
            violations.append(f"{rel_posix}: contains Attributes table row with both Type and Description cells empty")

        parser = _PageArtifactParser()
        parser.feed(text)
        parser.close()

        if not _is_toc_exempt(rel_posix) and parser.max_secondary_toc_links > max_toc_items:
            violations.append(
                f"{rel_posix}: secondary 'On this page' TOC has {parser.max_secondary_toc_links} items "
                f"(limit: {max_toc_items})"
            )

        violations.extend(
            f"{rel_posix}: broken same-page anchor href='#{fragment}'"
            for fragment in parser.same_page_fragments
            if fragment not in parser.element_ids and unquote(fragment) not in parser.element_ids
        )

        if rel_posix == "index.html" and "vertebra-hero" in text and "vertebra-brand-text" not in text:
            violations.append(f"{rel_posix}: missing glowing brand text element 'vertebra-brand-text'")

    for brand_file in (site_dir / "assets" / "logo.svg", site_dir / "assets" / "favicon.svg"):
        if brand_file.is_file():
            content = brand_file.read_text(encoding="utf-8", errors="replace")
            if 'x="8" y="8" width="240" height="240"' in content or 'class="badge-bg"' in content:
                violations.append(f"{brand_file.name}: contains outer badge border rectangle")

    default_ts_doc = Path("docs/reference/typescript-client")
    if not default_ts_doc.is_dir():
        default_ts_doc = Path("docs/reference/typescript-client.md")
    resolved_ts_doc = ts_doc_path if ts_doc_path is not None else default_ts_doc
    resolved_pkg_json = package_json_path if package_json_path is not None else Path("js/vertebra-client/package.json")
    resolved_index_ts = index_ts_path if index_ts_path is not None else Path("js/vertebra-client/src/index.ts")
    if resolved_ts_doc.exists() and resolved_pkg_json.is_file() and resolved_index_ts.is_file():
        violations.extend(
            verify_typescript_exports(
                ts_doc_path=resolved_ts_doc,
                package_json_path=resolved_pkg_json,
                index_ts_path=resolved_index_ts,
            )
        )

    readme_path = Path("README.md")
    docs_dir = Path("docs")
    if readme_path.is_file() and (docs_dir / "index.md").is_file():
        violations.extend(verify_logo_parity(readme_path=readme_path, docs_dir=docs_dir, site_dir=site_dir))

    if violations:
        raise DocsVerificationError(violations)
    return violations


def verify_logo_parity(
    *,
    readme_path: Path = Path("README.md"),
    docs_dir: Path = Path("docs"),
    site_dir: Path | None = None,
) -> list[str]:
    """Verify logo asset existence across docs/usage/ and optional parity when landing pages include logo blocks."""
    violations: list[str] = []
    readme_blocks = _extract_logo_blocks(readme_path) if readme_path.is_file() else {}
    docs_index_path = docs_dir / "index.md"
    index_blocks = _extract_logo_blocks(docs_index_path) if docs_index_path.is_file() else {}

    all_usage_logos: list[str] = []
    for group, usage_rel_path in _LOGO_GROUP_DOCS.items():
        usage_path = docs_dir / usage_rel_path.relative_to("docs")
        usage_logos: list[str] = []
        if not usage_path.is_file():
            violations.append(f"{usage_path}: missing usage documentation file for logo group {group!r}")
        else:
            usage_blocks = _extract_logo_blocks(usage_path)
            usage_entries = usage_blocks.get(group)
            if usage_entries is None:
                violations.append(f"{usage_path}: missing <!-- logos:{group} --> block")
            else:
                if not usage_entries:
                    violations.append(f"{usage_path} (logos:{group}): logo block is empty")
                violations.extend(
                    _check_logo_list(usage_path, group, usage_entries, docs_dir=docs_dir, site_dir=site_dir)
                )
                usage_logos = [rel for _, rel in usage_entries if rel]
                all_usage_logos.extend(usage_logos)

        readme_entries = readme_blocks.get(group)
        if readme_entries is not None:
            violations.extend(
                _check_logo_list(
                    readme_path,
                    group,
                    readme_entries,
                    docs_dir=docs_dir,
                    site_dir=site_dir,
                    required_src_prefix=_README_LOGO_URL_PREFIX,
                )
            )
            readme_logos = [rel for _, rel in readme_entries if rel]
            if usage_logos and sorted(readme_logos) != sorted(usage_logos):
                violations.append(
                    f"Logo mismatch for group {group!r} between {readme_path} and {usage_path}: "
                    f"only_in_readme={sorted(set(readme_logos) - set(usage_logos))}, "
                    f"only_in_usage={sorted(set(usage_logos) - set(readme_logos))}"
                )

    index_all_entries = index_blocks.get("all")
    if index_all_entries is not None:
        violations.extend(
            _check_logo_list(docs_index_path, "all", index_all_entries, docs_dir=docs_dir, site_dir=site_dir)
        )
        index_all = [rel for _, rel in index_all_entries if rel]
        if sorted(all_usage_logos) != sorted(index_all):
            violations.append(
                f"Logo mismatch between usage docs and {docs_index_path}: "
                f"only_in_usage={sorted(set(all_usage_logos) - set(index_all))}, "
                f"only_in_index={sorted(set(index_all) - set(all_usage_logos))}"
            )

    return violations


def verify_typescript_exports(
    *,
    ts_doc_path: Path,
    package_json_path: Path,
    index_ts_path: Path,
) -> list[str]:
    """Verify that TypeScript client reference docs document every @vertebra/client subpath and root export."""
    violations: list[str] = []
    if ts_doc_path.is_dir():
        doc_text = "\n".join(p.read_text(encoding="utf-8") for p in sorted(ts_doc_path.glob("*.md")))
    else:
        doc_text = ts_doc_path.read_text(encoding="utf-8")

    pkg_data = decode_json(package_json_path.read_text(encoding="utf-8"))
    pkg_name = str(pkg_data.get("name", "@vertebra/client"))
    exports_map = pkg_data.get("exports", {})
    if isinstance(exports_map, dict):
        for raw_key in sorted(exports_map.keys()):
            subpath = str(raw_key)
            import_spec = pkg_name if subpath == "." else f"{pkg_name}/{subpath.removeprefix('./')}"
            if import_spec not in doc_text:
                violations.append(f"{ts_doc_path}: missing @vertebra/client subpath export {import_spec!r}")

    violations.extend(
        f"{ts_doc_path}: missing @vertebra/client root export symbol {symbol!r}"
        for symbol in _extract_typescript_exports(index_ts_path)
        if symbol not in doc_text
    )

    return violations


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for built documentation verification."""
    parser = argparse.ArgumentParser(description="Verify built Zensical site artifacts.")
    parser.add_argument("--site-dir", type=Path, default=Path("site"), help="Built site directory.")
    parser.add_argument("--max-page-bytes", type=int, default=180_000, help="Max HTML byte budget for guide pages.")
    parser.add_argument(
        "--max-reference-bytes", type=int, default=120_000, help="Max HTML byte budget for API reference pages."
    )
    parser.add_argument(
        "--max-toc-items", type=int, default=14, help="Max links allowed in the secondary On-this-page TOC."
    )
    args = parser.parse_args(argv)

    try:
        verify_site_artifacts(
            site_dir=args.site_dir,
            max_page_bytes=args.max_page_bytes,
            max_reference_bytes=args.max_reference_bytes,
            max_toc_items=args.max_toc_items,
        )
    except DocsVerificationError as exc:
        sys.stderr.write("Documentation artifact verification failed:\n")
        for item in exc.violations:
            sys.stderr.write(f"  - {item}\n")
        return 1

    sys.stdout.write(f"Verified documentation artifacts in {args.site_dir}.\n")
    return 0


def _extract_typescript_exports(index_ts_path: Path) -> list[str]:
    """Extract exported symbol names from js/vertebra-client/src/index.ts and star-reexported siblings."""
    source = index_ts_path.read_text(encoding="utf-8")
    symbols: set[str] = set()

    for block_match in _TS_NAMED_EXPORT_BLOCK_PATTERN.finditer(source):
        for raw_item in block_match.group(1).split(","):
            token = raw_item.strip()
            if not token:
                continue
            if token.startswith("type "):
                token = token.removeprefix("type ").strip()
            if " as " in token:
                token = token.split(" as ", 1)[1].strip()
            if token:
                symbols.add(token)

    for direct_match in _TS_DIRECT_EXPORT_PATTERN.finditer(source):
        symbols.add(direct_match.group(1))

    for star_match in re.finditer(r'export\s+\*\s+from\s+"([^"]+)"', source):
        rel_target = star_match.group(1)
        candidate = (index_ts_path.parent / f"{rel_target}.ts").resolve()
        if candidate.is_file():
            for direct_match in _TS_DIRECT_EXPORT_PATTERN.finditer(candidate.read_text(encoding="utf-8")):
                symbols.add(direct_match.group(1))

    return sorted(symbols)


def _extract_logo_blocks(source_path: Path) -> dict[str, list[tuple[str, str]]]:
    """Extract raw img src values and normalized relative logo paths keyed by <!-- logos:<group> --> name."""
    text = source_path.read_text(encoding="utf-8")
    blocks: dict[str, list[tuple[str, str]]] = {}
    for match in _LOGO_BLOCK_PATTERN.finditer(text):
        group = match.group(1)
        entries: list[tuple[str, str]] = []
        for img_match in _LOGO_IMG_TAG_SRC_PATTERN.finditer(match.group(2)):
            raw_src = img_match.group(1)
            rel_logo = raw_src.split("assets/logos/", 1)[1] if "assets/logos/" in raw_src else ""
            entries.append((raw_src, rel_logo))
        blocks[group] = entries
    return blocks


def _check_logo_list(
    source_path: Path,
    group: str,
    logos: list[tuple[str, str]],
    *,
    docs_dir: Path,
    site_dir: Path | None,
    required_src_prefix: str | None = None,
) -> list[str]:
    """Check logo URL prefixes, duplicates, and on-disk asset existence for one <!-- logos:* --> block."""
    violations: list[str] = []
    seen: set[str] = set()
    for raw_src, rel_logo in logos:
        if required_src_prefix is not None and not raw_src.startswith(required_src_prefix):
            violations.append(
                f"{source_path} (logos:{group}): logo src {raw_src!r} must start with {required_src_prefix!r}"
            )
        if not rel_logo:
            violations.append(f"{source_path} (logos:{group}): logo src {raw_src!r} does not reference assets/logos/")
            continue
        if rel_logo in seen:
            violations.append(f"{source_path} (logos:{group}): duplicate logo asset {rel_logo!r}")
        seen.add(rel_logo)
        disk_asset = docs_dir / "assets" / "logos" / rel_logo
        if not disk_asset.is_file():
            violations.append(f"{source_path} (logos:{group}): missing logo asset {disk_asset}")
        if site_dir is not None:
            built_asset = site_dir / "assets" / "logos" / rel_logo
            if not built_asset.is_file():
                violations.append(f"{source_path} (logos:{group}): missing built logo asset {built_asset}")
    return violations


def _is_size_exempt(rel_posix: str) -> bool:
    """Return whether rel_posix is exempt from standard HTML byte budgets."""
    return rel_posix in {"changelog.html", "404.html"} or rel_posix.startswith(("changelog/", "rustdoc/"))


def _is_toc_exempt(rel_posix: str) -> bool:
    """Return whether rel_posix is exempt from the secondary TOC item cap."""
    return rel_posix == "changelog.html" or rel_posix.startswith(("changelog/", "rustdoc/"))


class _PageArtifactParser(HTMLParser):
    """Single-pass HTML parser extracting element IDs, #fragment links, and secondary TOC counts."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.element_ids: set[str] = set()
        self.same_page_fragments: list[str] = []
        self._secondary_nav_stack: list[bool] = []
        self._current_secondary_links: int = 0
        self._secondary_toc_counts: list[int] = []

    @property
    def max_secondary_toc_links(self) -> int:
        """Return the link count of the largest secondary On-this-page TOC in the page."""
        return max(self._secondary_toc_counts, default=0)

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attr_map = dict(attrs)
        raw_id = attr_map.get("id")
        if raw_id:
            self.element_ids.add(raw_id)

        if tag == "a":
            raw_name = attr_map.get("name")
            if raw_name:
                self.element_ids.add(raw_name)

        if tag == "nav":
            classes = set((attr_map.get("class") or "").split())
            in_secondary = any(self._secondary_nav_stack)
            if "md-nav--secondary" in classes and not in_secondary:
                self._current_secondary_links = 0
                self._secondary_nav_stack.append(True)
            else:
                self._secondary_nav_stack.append(in_secondary)

        if tag == "a":
            href = attr_map.get("href") or ""
            if href.startswith("#") and len(href) > 1:
                fragment = href[1:]
                if fragment != "__top":
                    self.same_page_fragments.append(fragment)
                if any(self._secondary_nav_stack):
                    self._current_secondary_links += 1

    def handle_endtag(self, tag: str) -> None:
        if tag == "nav" and self._secondary_nav_stack:
            was_secondary = self._secondary_nav_stack.pop()
            if was_secondary and not any(self._secondary_nav_stack):
                self._secondary_toc_counts.append(self._current_secondary_links)
                self._current_secondary_links = 0


if __name__ == "__main__":
    raise SystemExit(main())
