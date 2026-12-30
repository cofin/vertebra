"""Full-suite structural validator for review capability setup and rules."""

import ast
import os
import re
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING

from tools.scripts.review_setup._agent_checks import (
    check_agents,
    check_files,
    check_index,
    check_skills,
)
from tools.scripts.review_setup._catalog_checks import (
    check_checklist,
    check_manifest,
    check_suppressions,
)
from tools.scripts.review_setup._loaders import _strip_leading_dot_slash
from tools.scripts.review_setup.manifest import (
    ReviewIssue,
    ReviewManifest,
    ValidationPolicy,
)
from tools.scripts.review_setup.markdown import MarkdownDocument

if TYPE_CHECKING:
    from collections.abc import Callable

_URI_SCHEME = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]*:")
_REPO_LINE_SUFFIX = re.compile(r":\d+(?:-\d+)?$")

__all__: list[str] = [
    "ReviewSetupValidator",
]


class ReviewSetupValidator:
    """Full-suite structural validator for review capability setup and rules."""

    DEFAULT_RULES: frozenset[str] = frozenset(
        {
            "manifest",
            "checklist",
            "suppressions",
            "skills",
            "agents",
            "index",
            "files",
            "bundles",
            "privacy",
            "python_imports",
        }
    )

    def __init__(self, repo_root: Path) -> None:
        self.repo_root = repo_root
        self._manifest_path = repo_root / ".agents/skills/review-core/references/areas.toml"
        self._manifest: ReviewManifest | None = (
            ReviewManifest.from_toml(self._manifest_path) if self._manifest_path.exists() else None
        )

    def validate(self, rules: frozenset[str] | None = None) -> list[ReviewIssue]:
        """Execute selected validator rules and collect issues."""
        active_rules = rules if rules is not None else self.DEFAULT_RULES
        rule_checks: dict[str, Callable[[], list[ReviewIssue]]] = {
            "manifest": partial(check_manifest, self.repo_root, self._manifest_path, self._manifest),
            "checklist": partial(check_checklist, self.repo_root, self._manifest),
            "suppressions": partial(check_suppressions, self.repo_root, self._manifest),
            "skills": partial(check_skills, self.repo_root, self._manifest),
            "agents": partial(check_agents, self.repo_root, self._manifest),
            "index": partial(check_index, self.repo_root, self._manifest),
            "files": partial(check_files, self.repo_root),
            "bundles": self._check_bundles,
            "privacy": self._check_privacy,
            "python_imports": self._check_python_imports,
        }
        issues: list[ReviewIssue] = []
        for rule_name, check in rule_checks.items():
            if rule_name in active_rules:
                issues.extend(check())
        return issues

    @staticmethod
    def _validate_commit_sha(
        raw_sha: object,
        rel_file: str,
        field_name: str,
    ) -> ReviewIssue | None:
        """Validate that a frontmatter commit SHA is a 7-40 character lowercase hex string."""
        if raw_sha is None:
            return None
        sha = str(raw_sha).strip()
        if not sha or sha.lower() in {"null", "~"}:
            return None
        if not re.fullmatch(r"[0-9a-f]{7,40}", sha):
            return ReviewIssue(
                "bundles",
                rel_file,
                1,
                f"{field_name} '{sha}' must be a 7-40 character lowercase hex commit SHA",
            )
        return None

    def _check_relative_links(self, md_path: Path, doc: MarkdownDocument) -> list[ReviewIssue]:
        """Verify every local relative Markdown link resolves inside the repository root."""
        issues: list[ReviewIssue] = []
        rel_file = str(md_path.relative_to(self.repo_root))
        repo_root = self.repo_root.resolve()
        for target, line_no in doc.links:
            path = target.partition("#")[0].strip()
            if not path.endswith(".md") or _URI_SCHEME.match(path) or path.startswith("//"):
                continue
            resolved = (md_path.parent / path).resolve()
            if not resolved.is_relative_to(repo_root) or not resolved.exists():
                issues.append(ReviewIssue("bundles", rel_file, line_no, f"relative link '{target}' does not resolve"))
        return issues

    def _check_bundles(self) -> list[ReviewIssue]:
        """Validate OKF v0.3 frontmatter, truth budgets, commit SHAs, and absence of completed top-level specs."""
        issues: list[ReviewIssue] = []
        bundles_root = self.repo_root / ".agents/bundles"
        if not bundles_root.exists():
            return issues

        policy = self._manifest.policy if self._manifest else ValidationPolicy()
        max_truth = policy.max_truth_lines
        reserved_names = set(policy.okf_reserved) if policy.okf_reserved else {"index.md", "log.md"}

        index_file = bundles_root / "index.md"
        for bundle_md in sorted(bundles_root.rglob("*.md")):
            rel_bundle_md = str(bundle_md.relative_to(self.repo_root))
            if bundle_md.name == "index.md":
                doc = MarkdownDocument.parse(bundle_md)
                issues.extend(self._check_relative_links(bundle_md, doc))
                if bundle_md == index_file and doc.frontmatter.get("okf_version") != "0.3":
                    issues.append(
                        ReviewIssue("bundles", rel_bundle_md, 1, "bundles root index.md missing 'okf_version: \"0.3\"'")
                    )
            raw_lines = bundle_md.read_text(encoding="utf-8").splitlines()
            has_frontmatter = bool(raw_lines and raw_lines[0].strip() == "---")
            if bundle_md != index_file and bundle_md.name in reserved_names and has_frontmatter:
                issues.append(
                    ReviewIssue(
                        "bundles",
                        rel_bundle_md,
                        1,
                        f"reserved file '{bundle_md.name}' must not carry YAML frontmatter",
                    )
                )
            body_start_idx = 0
            if has_frontmatter:
                for line_idx in range(1, len(raw_lines)):
                    if raw_lines[line_idx].strip() == "---":
                        body_start_idx = line_idx + 1
                        break
            in_fence = False
            fence_marker = ""
            for offset, line in enumerate(raw_lines[body_start_idx:], start=body_start_idx + 1):
                stripped = line.strip()
                if stripped.startswith(("```", "~~~")):
                    marker = stripped[:3]
                    if not in_fence:
                        in_fence = True
                        fence_marker = marker
                    elif marker == fence_marker:
                        in_fence = False
                    continue
                if not in_fence and stripped == "---":
                    issues.append(
                        ReviewIssue(
                            "bundles",
                            rel_bundle_md,
                            offset,
                            "standalone '---' horizontal rule is forbidden in bundle markdown body",
                        )
                    )

        specs_dir = bundles_root / "specs"
        if specs_dir.exists():
            for md_file in sorted(specs_dir.rglob("*.md")):
                if md_file.name in reserved_names:
                    continue
                rel_spec = str(md_file.relative_to(self.repo_root))
                doc = MarkdownDocument.parse(md_file)
                if md_file.name == "spec.md" and md_file.parent.parent == specs_dir:
                    state_val = doc.frontmatter.get("state") or doc.frontmatter.get("status")
                    if state_val == "completed":
                        issues.append(
                            ReviewIssue(
                                "bundles",
                                rel_spec,
                                1,
                                "resident spec has 'state: completed' (specs must be archived on completion)",
                            )
                        )
                for commit_key in ("plan_commit", "baseline_commit", "last_verified_commit"):
                    if commit_key in doc.frontmatter:
                        sha_issue = self._validate_commit_sha(
                            doc.frontmatter.get(commit_key),
                            rel_spec,
                            commit_key,
                        )
                        if sha_issue is not None:
                            issues.append(sha_issue)

        tag_slug_re = re.compile(r"^[a-z0-9-]+$")

        for subdir_name in ("knowledge", "product"):
            target_dir = bundles_root / subdir_name
            if not target_dir.exists():
                continue
            for md_path in sorted(target_dir.rglob("*.md")):
                if md_path.name in reserved_names:
                    continue
                rel_file = str(md_path.relative_to(self.repo_root))
                doc = MarkdownDocument.parse(md_path)

                if len(doc.truth_lines) > max_truth:
                    truth_line_no = doc.truth_span[0] if doc.truth_span else 1
                    issues.append(
                        ReviewIssue(
                            "bundles",
                            rel_file,
                            truth_line_no,
                            f"truth block line count ({len(doc.truth_lines)}) exceeds max_truth_lines ({max_truth})",
                        )
                    )

                doc_type = doc.frontmatter.get("type")
                if not doc_type or not str(doc_type).strip():
                    issues.append(ReviewIssue("bundles", rel_file, 1, "missing frontmatter 'type'"))

                title = doc.frontmatter.get("title")
                if not title or not str(title).strip():
                    issues.append(ReviewIssue("bundles", rel_file, 1, "missing frontmatter 'title'"))

                desc = doc.frontmatter.get("description")
                if not desc or not str(desc).strip():
                    issues.append(ReviewIssue("bundles", rel_file, 1, "missing frontmatter 'description'"))

                status = doc.frontmatter.get("status")
                if status not in ("draft", "stable", "deprecated"):
                    issues.append(
                        ReviewIssue(
                            "bundles",
                            rel_file,
                            1,
                            f"invalid status '{status}', must be draft, stable, or deprecated",
                        )
                    )

                tags = doc.frontmatter.get("tags")
                if isinstance(tags, list):
                    issues.extend(
                        ReviewIssue(
                            "bundles",
                            rel_file,
                            1,
                            f"tag '{tag}' must be a lowercase slug",
                        )
                        for tag in tags
                        if not tag_slug_re.match(str(tag))
                    )

                verified = doc.frontmatter.get("verified")
                if isinstance(verified, list):
                    for ver_entry in verified:
                        if isinstance(ver_entry, dict) and "commit" in ver_entry:
                            sha_issue = self._validate_commit_sha(
                                ver_entry.get("commit"),
                                rel_file,
                                "verified.commit",
                            )
                            if sha_issue is not None:
                                issues.append(sha_issue)

                sources = doc.frontmatter.get("sources")
                if isinstance(sources, list):
                    for src_entry in sources:
                        res_val: str | None = None
                        if isinstance(src_entry, dict):
                            raw_res = src_entry.get("resource")
                            if isinstance(raw_res, str):
                                res_val = raw_res
                        elif isinstance(src_entry, str) and src_entry.startswith("resource:"):
                            res_val = src_entry.split(":", 1)[1].strip()
                        if res_val:
                            resolved_source = self._resolve_source_path(bundles_root, md_path, res_val)
                            if resolved_source is not None and not resolved_source.exists():
                                issues.append(
                                    ReviewIssue(
                                        "bundles",
                                        rel_file,
                                        1,
                                        f"source resource '{res_val}' does not exist",
                                    )
                                )

                issues.extend(self._check_relative_links(md_path, doc))

        return issues

    def _check_privacy(self) -> list[ReviewIssue]:
        """Scan documentation and skills for forbidden patterns and confidential terms."""
        issues: list[ReviewIssue] = []
        manifest = self._manifest
        policy = manifest.policy if manifest else ValidationPolicy()

        patterns: list[tuple[re.Pattern[str], str]] = [(re.compile(p), p) for p in policy.forbidden_patterns]
        prohibition_markers = policy.prohibition_line_markers

        private_terms: list[str] = []
        env_val = os.environ.get(policy.forbidden_terms_env, "")
        if env_val:
            private_terms.extend(t.strip() for t in env_val.split(",") if t.strip())

        terms_file = self.repo_root / policy.forbidden_terms_file
        if terms_file.exists():
            for line in terms_file.read_text(encoding="utf-8").splitlines():
                t = line.strip()
                if t and not t.startswith("#"):
                    private_terms.append(t)

        term_regexes: list[tuple[int, re.Pattern[str]]] = []
        for idx, term in enumerate(private_terms, start=1):
            esc = re.escape(term)
            term_regexes.append((idx, re.compile(rf"\b{esc}\b", re.IGNORECASE)))

        scan_files: set[Path] = set()
        globs = policy.privacy_scan or [
            "AGENTS.md",
            ".agents/skills/**/*.md",
            ".agents/agents/*.md",
            ".agents/bundles/**/*.md",
            "docs/**/*.md",
        ]

        for g in globs:
            cleaned = _strip_leading_dot_slash(g)
            if "**" in cleaned:
                prefix, suffix = cleaned.split("**", 1)
                base = self.repo_root / prefix.rstrip("/")
                pat = suffix.lstrip("/") or "*"
                if base.exists():
                    scan_files.update(base.rglob(pat))
            elif "*" in cleaned:
                scan_files.update(self.repo_root.glob(cleaned))
            else:
                p = self.repo_root / cleaned
                if p.exists():
                    scan_files.add(p)

        for fpath in scan_files:
            if not fpath.is_file():
                continue
            rel_file = str(fpath.relative_to(self.repo_root))
            content = fpath.read_text(encoding="utf-8", errors="replace")
            for line_no, line in enumerate(content.splitlines(), start=1):
                lower = line.lower()
                has_prohibition = any(m in lower for m in prohibition_markers)

                if not has_prohibition:
                    for regex, pat_str in patterns:
                        if regex.search(line):
                            issues.append(
                                ReviewIssue(
                                    "privacy",
                                    rel_file,
                                    line_no,
                                    f"line matches forbidden pattern: {pat_str}",
                                )
                            )

                for term_idx, term_re in term_regexes:
                    if term_re.search(line):
                        issues.append(
                            ReviewIssue(
                                "privacy",
                                rel_file,
                                line_no,
                                f"private term #{term_idx}",
                            )
                        )

        return issues

    def _resolve_source_path(self, bundles_root: Path, md_path: Path, resource: str) -> Path | None:
        """Resolve an OKF v0.3 ``sources[].resource`` to a local file.

        ``repo:<path>[::Symbol | :start[-end]]`` resolves from the repository root, a leading ``/``
        from the bundle root, and a bare path from the containing file's directory.

        Args:
            bundles_root: The OKF bundle root directory.
            md_path: The concept file that declares the source.
            resource: The raw ``resource`` value.

        Returns:
            The local path to check, or ``None`` for external URIs that have no local file.
        """
        if resource.startswith("repo:"):
            target = resource.removeprefix("repo:").split("#", 1)[0].split("::", 1)[0]
            target = _REPO_LINE_SUFFIX.sub("", target).strip().lstrip("/")
            return self.repo_root / target
        if _URI_SCHEME.match(resource) or resource.startswith("//"):
            return None
        target = resource.split("#", 1)[0].split("::", 1)[0].strip()
        if target.startswith("/"):
            return bundles_root / target.lstrip("/")
        return md_path.parent / target

    @staticmethod
    def _extract_module_exports(tree: ast.Module) -> set[str] | None:
        """Return static string names declared in ``__all__``, or ``None`` if absent or dynamic."""
        exports: set[str] | None = None
        for stmt in tree.body:
            if (
                isinstance(stmt, ast.Assign)
                and len(stmt.targets) == 1
                and isinstance(stmt.targets[0], ast.Name)
                and stmt.targets[0].id == "__all__"
            ):
                value_node: ast.expr | None = stmt.value
            elif isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name) and stmt.target.id == "__all__":
                value_node = stmt.value
            elif isinstance(stmt, ast.AugAssign) and isinstance(stmt.target, ast.Name) and stmt.target.id == "__all__":
                if exports is None or not isinstance(stmt.value, (ast.Tuple, ast.List, ast.Set)):
                    return None
                if not all(isinstance(elt, ast.Constant) and isinstance(elt.value, str) for elt in stmt.value.elts):
                    return None
                exports.update(
                    elt.value for elt in stmt.value.elts if isinstance(elt, ast.Constant) and isinstance(elt.value, str)
                )
                continue
            else:
                continue
            if value_node is None or not isinstance(value_node, (ast.Tuple, ast.List, ast.Set)):
                return None
            if not all(isinstance(elt, ast.Constant) and isinstance(elt.value, str) for elt in value_node.elts):
                return None
            exports = {
                elt.value for elt in value_node.elts if isinstance(elt, ast.Constant) and isinstance(elt.value, str)
            }
        return exports

    def _check_python_imports(self) -> list[ReviewIssue]:
        """Validate PY-07 domain naming rules and storage-plane native awaitable rules.

        Enforces clean domain naming across ``src/py/vertebra`` Python modules and
        extension stubs: rejects forbidden class prefixes/suffixes (``Vertebra*``,
        ``*Vtb*``, ``Native*``, public ``Shm*``/``SHM*``, ``ZeroCopy*``, ``*_vtb``,
        and ``AsyncAdapt_vertebra_*``), top-level ``py_*`` functions in ``.pyi``
        stubs, and top-level compatibility aliases matching forbidden names.
        Explicitly allowlists ``SHMAllocationPolicy`` (OS ``/dev/shm`` and
        ``memfd_create`` policy in ``vertebra.server.platform``) and
        ``ZeroCopySendResponse`` (ASGI 3.0 ``http.response.zerocopysend`` wire
        extension in ``vertebra.server.protocols.asgi._wire``).
        """
        issues: list[ReviewIssue] = []
        pkg_root = self.repo_root / "src/py/vertebra"
        if not pkg_root.exists():
            return issues

        allowed_vertebra_classes = {
            "Vertebra",
            "VertebraAppConfig",
            "VertebraConfig",
            "VertebraEnv",
            "VertebraError",
            "VertebraExtensionGroup",
            "VertebraGroup",
            "VertebraPlugin",
        }
        allowed_shm_classes = {"SHMAllocationPolicy"}
        allowed_zero_copy_classes = {"ZeroCopySendResponse"}
        storage_extension_files = {
            "src/py/vertebra/extensions/alchemy/storage.py",
            "src/py/vertebra/extensions/sqlspec/storage.py",
            "src/py/vertebra/extensions/django/storage.py",
            "src/py/vertebra/extensions/litestar/store.py",
        }

        py_files = sorted(list(pkg_root.rglob("*.py")) + list(pkg_root.rglob("*.pyi")))
        allowed_cross_dir_modules = frozenset({"_sync", "_async", "_common", "_typing"})
        known_modules = self._collect_known_modules(py_files, pkg_root.parent)

        for py_file in py_files:
            rel_file = py_file.relative_to(self.repo_root).as_posix()
            try:
                source = py_file.read_text(encoding="utf-8")
                tree = ast.parse(source, filename=rel_file)
            except SyntaxError:
                continue

            is_stub = py_file.suffix == ".pyi"
            in_storage_async_plane = (
                rel_file.startswith("src/py/vertebra/storage/") or rel_file in storage_extension_files
            )
            exported_names = self._extract_module_exports(tree)
            rel_mod = py_file.relative_to(pkg_root.parent).with_suffix("")
            rel_mod_parts = list(rel_mod.parts)
            is_package_init = bool(rel_mod_parts and rel_mod_parts[-1] == "__init__")
            current_module = ".".join(rel_mod_parts[:-1] if is_package_init else rel_mod_parts)
            current_dir_pkg = current_module if is_package_init else current_module.rsplit(".", 1)[0]
            current_scope = self._top_package_scope(current_module)

            if exported_names is not None:
                issues.extend(
                    ReviewIssue(
                        "python_imports",
                        rel_file,
                        1,
                        f"__all__ must not export single-underscore symbol '{exported}'",
                    )
                    for exported in sorted(exported_names)
                    if self._is_single_underscore(exported)
                )

            def _is_forbidden_alias(name: str, *, stub_file: bool = is_stub) -> bool:
                return (
                    (name.startswith("Vertebra") and name not in allowed_vertebra_classes)
                    or name.startswith(("Native", "AsyncAdapt_vertebra_"))
                    or "Vtb" in name
                    or name.endswith("_vtb")
                    or (name.startswith(("Shm", "SHM")) and name not in allowed_shm_classes)
                    or (name.startswith("ZeroCopy") and name not in allowed_zero_copy_classes)
                    or (stub_file and name.startswith("py_"))
                )

            for stmt in tree.body:
                if (
                    isinstance(stmt, ast.Assign)
                    and len(stmt.targets) == 1
                    and isinstance(stmt.targets[0], ast.Name)
                    and isinstance(stmt.value, (ast.Name, ast.Attribute))
                ):
                    alias_name = stmt.targets[0].id
                    if _is_forbidden_alias(alias_name):
                        issues.append(
                            ReviewIssue(
                                "python_imports",
                                rel_file,
                                stmt.lineno,
                                f"top-level alias '{alias_name} = {ast.unparse(stmt.value)}' violates domain naming rules (PY-07)",
                            )
                        )
                elif isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name) and stmt.value is not None:
                    alias_name = stmt.target.id
                    if _is_forbidden_alias(alias_name):
                        issues.append(
                            ReviewIssue(
                                "python_imports",
                                rel_file,
                                stmt.lineno,
                                f"top-level annotated alias '{alias_name}: {ast.unparse(stmt.annotation)} = {ast.unparse(stmt.value)}' violates domain naming rules (PY-07)",
                            )
                        )
                elif isinstance(stmt, ast.TypeAlias):
                    alias_name = stmt.name.id
                    if _is_forbidden_alias(alias_name):
                        issues.append(
                            ReviewIssue(
                                "python_imports",
                                rel_file,
                                stmt.lineno,
                                f"top-level type alias 'type {alias_name} = {ast.unparse(stmt.value)}' violates domain naming rules (PY-07)",
                            )
                        )
                elif isinstance(stmt, ast.ImportFrom):
                    issues.extend(
                        ReviewIssue(
                            "python_imports",
                            rel_file,
                            stmt.lineno,
                            f"import alias '{alias.name} as {alias.asname}' violates domain naming rules (PY-07)",
                        )
                        for alias in stmt.names
                        if alias.asname is not None
                        and (exported_names is None or alias.asname in exported_names)
                        and _is_forbidden_alias(alias.asname)
                    )
                elif (
                    is_stub
                    and isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef))
                    and stmt.name.startswith("py_")
                ):
                    issues.append(
                        ReviewIssue(
                            "python_imports",
                            rel_file,
                            stmt.lineno,
                            f"stub function '{stmt.name}' uses forbidden 'py_*' prefix; expose a clean domain name (PY-07)",
                        )
                    )

            for node in ast.walk(tree):
                if isinstance(node, ast.ClassDef):
                    cls_name = node.name
                    if cls_name.startswith("Vertebra") and cls_name not in allowed_vertebra_classes:
                        issues.append(
                            ReviewIssue(
                                "python_imports",
                                rel_file,
                                node.lineno,
                                f"class '{cls_name}' uses forbidden 'Vertebra*' prefix; use a clean domain name (PY-07)",
                            )
                        )
                    elif "Vtb" in cls_name:
                        issues.append(
                            ReviewIssue(
                                "python_imports",
                                rel_file,
                                node.lineno,
                                f"class '{cls_name}' uses forbidden '*Vtb*' token; use a clean domain name (PY-07)",
                            )
                        )
                    elif cls_name.startswith("Native"):
                        issues.append(
                            ReviewIssue(
                                "python_imports",
                                rel_file,
                                node.lineno,
                                f"class '{cls_name}' uses forbidden 'Native*' implementation prefix; use a clean domain name (PY-07)",
                            )
                        )
                    elif (
                        not cls_name.startswith("_")
                        and cls_name.startswith(("Shm", "SHM"))
                        and cls_name not in allowed_shm_classes
                    ):
                        issues.append(
                            ReviewIssue(
                                "python_imports",
                                rel_file,
                                node.lineno,
                                f"class '{cls_name}' uses forbidden 'Shm*'/'SHM*' prefix; use a clean domain name (PY-07)",
                            )
                        )
                    elif cls_name.startswith("ZeroCopy") and cls_name not in allowed_zero_copy_classes:
                        issues.append(
                            ReviewIssue(
                                "python_imports",
                                rel_file,
                                node.lineno,
                                f"class '{cls_name}' uses forbidden 'ZeroCopy*' prefix; use a clean domain name (PY-07)",
                            )
                        )
                    elif cls_name.endswith("_vtb"):
                        issues.append(
                            ReviewIssue(
                                "python_imports",
                                rel_file,
                                node.lineno,
                                f"class '{cls_name}' uses forbidden '*_vtb' suffix; use a clean domain name (PY-07)",
                            )
                        )
                    elif cls_name.startswith("AsyncAdapt_vertebra_"):
                        issues.append(
                            ReviewIssue(
                                "python_imports",
                                rel_file,
                                node.lineno,
                                f"class '{cls_name}' uses forbidden 'AsyncAdapt_vertebra_*' prefix; use a clean domain name (PY-07)",
                            )
                        )
                elif isinstance(node, ast.Assert) and not is_stub:
                    issues.append(
                        ReviewIssue(
                            "python_imports",
                            rel_file,
                            node.lineno,
                            "production module must not use 'assert'; raise an explicit exception instead",
                        )
                    )
                elif isinstance(node, ast.Import):
                    for alias in node.names:
                        if alias.name == "vertebra" or alias.name.startswith("vertebra."):
                            self._check_module_visibility(
                                target_mod=alias.name,
                                current_module=current_module,
                                current_dir_pkg=current_dir_pkg,
                                current_scope=current_scope,
                                rel_file=rel_file,
                                lineno=node.lineno,
                                allowed_cross_dir_modules=allowed_cross_dir_modules,
                                issues=issues,
                            )
                            self._check_import_alias(
                                imported_name=alias.name.rsplit(".", 1)[-1],
                                asname=alias.asname,
                                rel_file=rel_file,
                                lineno=node.lineno,
                                issues=issues,
                            )
                elif isinstance(node, ast.ImportFrom):
                    self._check_import_from_node(
                        node=node,
                        current_module=current_module,
                        current_dir_pkg=current_dir_pkg,
                        current_scope=current_scope,
                        rel_file=rel_file,
                        allowed_cross_dir_modules=allowed_cross_dir_modules,
                        known_modules=known_modules,
                        issues=issues,
                    )
                elif in_storage_async_plane and (
                    (isinstance(node, ast.Attribute) and node.attr == "to_thread")
                    or (isinstance(node, ast.Name) and node.id == "to_thread")
                ):
                    issues.append(
                        ReviewIssue(
                            "python_imports",
                            rel_file,
                            node.lineno,
                            "storage and framework storage adapters must use native Rust Tokio awaitables instead of to_thread (PYO3-01)",
                        )
                    )

        return issues

    @staticmethod
    def _is_single_underscore(name: str) -> bool:
        """Return True when name starts with a single leading underscore."""
        return name.startswith("_") and not (name.startswith("__") and name.endswith("__"))

    @staticmethod
    def _top_package_scope(module_name: str) -> str:
        """Return the top-level package or extension scope for a module name."""
        parts = module_name.split(".")
        if len(parts) >= 3 and parts[1] == "extensions":
            return ".".join(parts[:3])
        if len(parts) >= 2:
            return ".".join(parts[:2])
        return module_name

    @staticmethod
    def _collect_known_modules(py_files: list[Path], src_root: Path) -> set[str]:
        """Build the set of dotted module names present under the package root."""
        known_modules: set[str] = set()
        for candidate in py_files:
            rel_candidate = candidate.relative_to(src_root).with_suffix("")
            mod_parts = list(rel_candidate.parts)
            if mod_parts and mod_parts[-1] == "__init__":
                mod_parts = mod_parts[:-1]
            if mod_parts:
                known_modules.add(".".join(mod_parts))
        return known_modules

    @staticmethod
    def _resolve_import_from(node: ast.ImportFrom, current_dir_pkg: str) -> str | None:
        """Resolve an absolute or relative ``ImportFrom`` statement to a dotted module."""
        if node.level == 0:
            return node.module
        parts = current_dir_pkg.split(".")
        up = node.level - 1
        if up > len(parts):
            return None
        base_parts = parts[: len(parts) - up]
        if node.module:
            base_parts.append(node.module)
        return ".".join(base_parts) if base_parts else None

    @classmethod
    def _check_module_visibility(
        cls,
        *,
        target_mod: str,
        current_module: str,
        current_dir_pkg: str,
        current_scope: str,
        rel_file: str,
        lineno: int,
        allowed_cross_dir_modules: frozenset[str],
        issues: list[ReviewIssue],
    ) -> None:
        """Validate underscore-module visibility for a resolved ``vertebra`` module path."""
        if target_mod == "vertebra._typing" or target_mod.startswith("vertebra._typing."):
            if current_module != "vertebra.typing":
                issues.append(
                    ReviewIssue(
                        "python_imports",
                        rel_file,
                        lineno,
                        "import from 'vertebra.typing' instead of 'vertebra._typing'",
                    )
                )
            return
        segments = target_mod.split(".")
        for idx, seg in enumerate(segments):
            if not cls._is_single_underscore(seg) or seg in {"_vertebra", "_native"}:
                continue
            parent_pkg = ".".join(segments[:idx])
            sub_pkg = ".".join(segments[: idx + 1])
            if current_dir_pkg == sub_pkg or current_dir_pkg.startswith(f"{sub_pkg}."):
                continue
            if seg in allowed_cross_dir_modules:
                if cls._top_package_scope(target_mod) != current_scope:
                    issues.append(
                        ReviewIssue(
                            "python_imports",
                            rel_file,
                            lineno,
                            f"cross-package import of private module '{target_mod}' is forbidden",
                        )
                    )
                    return
                continue
            if current_dir_pkg != parent_pkg:
                issues.append(
                    ReviewIssue(
                        "python_imports",
                        rel_file,
                        lineno,
                        f"cross-directory import of underscore module '{target_mod}' is forbidden",
                    )
                )
                return

    @classmethod
    def _check_import_alias(
        cls,
        *,
        imported_name: str,
        asname: str | None,
        rel_file: str,
        lineno: int,
        issues: list[ReviewIssue],
    ) -> None:
        """Reject forbidden native-marker aliases and plain-to-underscore renames."""
        if asname is None:
            return
        if asname.startswith(("_Rust", "_Native")):
            issues.append(
                ReviewIssue(
                    "python_imports",
                    rel_file,
                    lineno,
                    f"import alias '{imported_name} as {asname}' uses forbidden prefix",
                )
            )
        elif not imported_name.startswith("_") and cls._is_single_underscore(asname):
            issues.append(
                ReviewIssue(
                    "python_imports",
                    rel_file,
                    lineno,
                    f"import alias '{imported_name} as {asname}' must not rename a plain symbol to an underscore name",
                )
            )

    @classmethod
    def _check_import_from_node(
        cls,
        *,
        node: ast.ImportFrom,
        current_module: str,
        current_dir_pkg: str,
        current_scope: str,
        rel_file: str,
        allowed_cross_dir_modules: frozenset[str],
        known_modules: set[str],
        issues: list[ReviewIssue],
    ) -> None:
        """Validate module visibility, aliases, and imported symbols for ``ImportFrom``."""
        target_mod = cls._resolve_import_from(node, current_dir_pkg)
        if not target_mod or not (target_mod == "vertebra" or target_mod.startswith("vertebra.")):
            return
        cls._check_module_visibility(
            target_mod=target_mod,
            current_module=current_module,
            current_dir_pkg=current_dir_pkg,
            current_scope=current_scope,
            rel_file=rel_file,
            lineno=node.lineno,
            allowed_cross_dir_modules=allowed_cross_dir_modules,
            issues=issues,
        )
        for alias in node.names:
            if alias.name == "*":
                continue
            cls._check_import_alias(
                imported_name=alias.name,
                asname=alias.asname,
                rel_file=rel_file,
                lineno=node.lineno,
                issues=issues,
            )
            candidate_mod = f"{target_mod}.{alias.name}"
            if candidate_mod in known_modules or candidate_mod == "vertebra._typing":
                cls._check_module_visibility(
                    target_mod=candidate_mod,
                    current_module=current_module,
                    current_dir_pkg=current_dir_pkg,
                    current_scope=current_scope,
                    rel_file=rel_file,
                    lineno=node.lineno,
                    allowed_cross_dir_modules=allowed_cross_dir_modules,
                    issues=issues,
                )
            elif cls._is_single_underscore(alias.name) and alias.name not in {"_vertebra", "_native"}:
                issues.append(
                    ReviewIssue(
                        "python_imports",
                        rel_file,
                        node.lineno,
                        f"cross-module import of underscore symbol '{candidate_mod}' is forbidden",
                    )
                )
