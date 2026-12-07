"""Manifest data structures and validation issue model for review setup."""

import tomllib
from pathlib import Path

import msgspec

__all__: list[str] = [
    "AgentPolicy",
    "AreaShard",
    "AreaSpec",
    "ReviewIssue",
    "ReviewManifest",
    "ValidationPolicy",
]


class ReviewIssue(msgspec.Struct, frozen=True, gc=False):
    """Represents a validation failure or structural issue."""

    rule: str
    path: str
    line: int
    message: str

    def format(self) -> str:
        """Format the issue as a standardized error line."""
        return f"ERROR [{self.rule}] {self.path}:{self.line}: {self.message}"


class AreaShard(msgspec.Struct, frozen=True, gc=False):
    """Specification for a partitioned review shard within an area."""

    name: str
    paths: list[str] = []


class AreaSpec(msgspec.Struct, frozen=True, gc=False):
    """Domain area specification from areas.toml."""

    prefix: str
    paths: list[str] = []
    title: str = ""
    knowledge: list[str] = []
    focused_commands: list[str] = []
    shards: list[AreaShard] = []
    cross_cutting: bool = False


class AgentPolicy(msgspec.Struct, frozen=True, gc=False):
    """Tooling and model policies for paired reviewer/specialist agents."""

    model: str = "pro"
    common_preload: list[str] = []
    valid_tools: list[str] = []
    write_tools: list[str] = []
    reviewer_required_tools: list[str] = []
    specialist_extra_tools: list[str] = []
    reviewer_forbidden_commands: list[str] = []


class ValidationPolicy(msgspec.Struct, frozen=True, gc=False):
    """Budgets and privacy scanning policies."""

    max_review_skill_lines: int = 200
    max_truth_lines: int = 40
    okf_reserved: list[str] = []
    privacy_scan: list[str] = []
    forbidden_patterns: list[str] = []
    forbidden_terms_env: str = "VERTEBRA_REVIEW_FORBIDDEN_TERMS"
    forbidden_terms_file: str = ".agents/scratch/forbidden-terms.txt"
    prohibition_line_markers: list[str] = []


class ReviewManifest(msgspec.Struct, frozen=True, gc=False):
    """Parsed manifest model representing areas.toml."""

    schema_version: int
    agents: AgentPolicy
    policy: ValidationPolicy
    areas: dict[str, AreaSpec]

    @classmethod
    def from_toml(cls, path: Path) -> "ReviewManifest":
        """Load and deserialize a review manifest from a TOML file."""
        with path.open("rb") as f:
            raw = tomllib.load(f)
        return msgspec.convert(raw, cls)
