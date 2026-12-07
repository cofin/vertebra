"""Markdown review finding ledger schema and validator."""

import re
from pathlib import Path

import msgspec

from tools.scripts.review_setup._loaders import (
    _load_checklist_ids_and_retired,
    _load_suppression_ids,
)
from tools.scripts.review_setup.manifest import ReviewIssue, ReviewManifest

__all__: list[str] = [
    "LedgerFinding",
    "LedgerValidator",
]


class LedgerFinding(msgspec.Struct, frozen=True, gc=False):
    """Parsed finding from a markdown review ledger."""

    checklist_id: str
    severity: str
    path: str
    line_start: int | None
    line_end: int | None
    finding: str
    evidence: str
    fix: str
    confidence: str
    status: str
    line: int


class LedgerValidator:
    """Validates structural correctness of findings in review ledgers."""

    def __init__(self, repo_root: Path, manifest: ReviewManifest | None = None) -> None:
        self._repo_root = repo_root
        self._manifest = manifest

    def validate_file(self, ledger_path: Path) -> list[ReviewIssue]:
        """Validate a finding ledger file against the grammar specification."""
        issues: list[ReviewIssue] = []
        if not ledger_path.exists():
            return [ReviewIssue("ledger", str(ledger_path), 1, "ledger file does not exist")]

        content = ledger_path.read_text(encoding="utf-8")
        lines = content.splitlines()

        heading_re = re.compile(
            r"^###\s+(?P<id>[A-Z]+-\d{2}|[A-Z]+-NEW)\s+·\s+(?P<sev>critical|important|minor)\s+·\s+(?P<path>[^:\s]+)(?::L(?P<start>\d+)(?:-L(?P<end>\d+))?)?$"
        )

        known_checklist_ids = self._load_checklist_ids()
        known_fps = self._load_fp_ids()

        idx = 0
        while idx < len(lines):
            line = lines[idx]
            line_no = idx + 1
            if line.startswith("### "):
                match = heading_re.match(line)
                if not match:
                    issues.append(
                        ReviewIssue(
                            "ledger",
                            str(ledger_path.relative_to(self._repo_root)),
                            line_no,
                            f"malformed finding heading: '{line}'",
                        )
                    )
                    idx += 1
                    continue

                cid = match.group("id")
                sev = match.group("sev")
                target_path = match.group("path")
                start_str = match.group("start")
                end_str = match.group("end")

                prefix = cid.split("-")[0]
                if cid.endswith("-NEW"):
                    if self._manifest and prefix not in {a.prefix for a in self._manifest.areas.values()}:
                        issues.append(
                            ReviewIssue(
                                "ledger",
                                str(ledger_path.relative_to(self._repo_root)),
                                line_no,
                                f"unknown prefix in new checklist id: {cid}",
                            )
                        )
                elif known_checklist_ids and cid not in known_checklist_ids:
                    issues.append(
                        ReviewIssue(
                            "ledger",
                            str(ledger_path.relative_to(self._repo_root)),
                            line_no,
                            f"unknown checklist id: {cid}",
                        )
                    )

                full_target = self._repo_root / target_path
                if not full_target.exists():
                    issues.append(
                        ReviewIssue(
                            "ledger",
                            str(ledger_path.relative_to(self._repo_root)),
                            line_no,
                            f"target path does not exist: {target_path}",
                        )
                    )
                elif start_str is not None:
                    target_lines = len(full_target.read_text(encoding="utf-8").splitlines())
                    start_val = int(start_str)
                    if start_val < 1 or start_val > max(1, target_lines):
                        issues.append(
                            ReviewIssue(
                                "ledger",
                                str(ledger_path.relative_to(self._repo_root)),
                                line_no,
                                f"line start {start_val} out of bounds for {target_path} ({target_lines} lines)",
                            )
                        )
                    if end_str is not None:
                        end_val = int(end_str)
                        if end_val < start_val or end_val > max(1, target_lines):
                            issues.append(
                                ReviewIssue(
                                    "ledger",
                                    str(ledger_path.relative_to(self._repo_root)),
                                    line_no,
                                    f"line end {end_val} invalid for {target_path} ({target_lines} lines)",
                                )
                            )

                bullet_fields: dict[str, str] = {}
                sub_idx = idx + 1
                while sub_idx < len(lines):
                    sub_line = lines[sub_idx].strip()
                    if sub_line.startswith("### ") or sub_line.startswith("## "):
                        break
                    for field_name in ("Finding", "Evidence", "Fix", "Confidence", "Status"):
                        marker = f"- **{field_name}**:"
                        if sub_line.startswith(marker):
                            val = sub_line[len(marker) :].strip()
                            bullet_fields[field_name] = val
                    sub_idx += 1

                for required_field in ("Finding", "Evidence", "Fix", "Confidence", "Status"):
                    if required_field not in bullet_fields:
                        issues.append(
                            ReviewIssue(
                                "ledger",
                                str(ledger_path.relative_to(self._repo_root)),
                                line_no,
                                f"finding missing required field: {required_field}",
                            )
                        )

                conf = bullet_fields.get("Confidence", "")
                if conf and conf not in ("verified", "likely"):
                    issues.append(
                        ReviewIssue(
                            "ledger",
                            str(ledger_path.relative_to(self._repo_root)),
                            line_no,
                            f"invalid confidence '{conf}', must be 'verified' or 'likely'",
                        )
                    )

                stat = bullet_fields.get("Status", "")
                if stat:
                    valid_status = False
                    if stat in ("open", "accepted") or stat.startswith(("duplicate:", "wontfix:", "fixed:")):
                        valid_status = True
                    elif stat.startswith("fp:"):
                        fp_val = stat[3:].strip()
                        valid_status = True
                        if known_fps and fp_val not in known_fps:
                            issues.append(
                                ReviewIssue(
                                    "ledger",
                                    str(ledger_path.relative_to(self._repo_root)),
                                    line_no,
                                    f"unknown false-positive suppression id: {fp_val}",
                                )
                            )
                    if not valid_status:
                        issues.append(
                            ReviewIssue(
                                "ledger",
                                str(ledger_path.relative_to(self._repo_root)),
                                line_no,
                                f"invalid status '{stat}'",
                            )
                        )

                if stat == "accepted" and sev in ("critical", "important") and conf != "verified":
                    issues.append(
                        ReviewIssue(
                            "ledger",
                            str(ledger_path.relative_to(self._repo_root)),
                            line_no,
                            f"accepted {sev} finding requires 'Confidence: verified'",
                        )
                    )

            idx += 1

        return issues

    def _load_checklist_ids(self) -> set[str]:
        """Collect existing checklist IDs from checklist.md if present."""
        active, retired = _load_checklist_ids_and_retired(self._repo_root)
        return active | retired

    def _load_fp_ids(self) -> set[str]:
        """Collect existing suppression IDs from false-positive-suppressions.md."""
        return _load_suppression_ids(self._repo_root)
