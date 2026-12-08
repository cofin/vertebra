"""Manifest-driven structural validator, router, and finding ledger checker.

This package provides validation of review capability skills, paired subagents,
shared checklists, false-positive catalogs, OKF knowledge bundles, privacy
hygiene, and finding ledgers according to vertebra review infrastructure specs.
"""

from tools.scripts.review_setup.cli import main
from tools.scripts.review_setup.ledger import LedgerFinding, LedgerValidator
from tools.scripts.review_setup.manifest import (
    AgentPolicy,
    AreaShard,
    AreaSpec,
    ReviewIssue,
    ReviewManifest,
    ValidationPolicy,
)
from tools.scripts.review_setup.markdown import MarkdownDocument
from tools.scripts.review_setup.router import ReviewRouter
from tools.scripts.review_setup.validator import ReviewSetupValidator

__all__: list[str] = [
    "AgentPolicy",
    "AreaShard",
    "AreaSpec",
    "LedgerFinding",
    "LedgerValidator",
    "MarkdownDocument",
    "ReviewIssue",
    "ReviewManifest",
    "ReviewRouter",
    "ReviewSetupValidator",
    "ValidationPolicy",
    "main",
]
