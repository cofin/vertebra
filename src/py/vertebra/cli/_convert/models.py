"""Conversion reports, import metadata and source coordinates."""

import ast
from typing import Final, Literal

import msgspec

__all__ = (
    "DEFAULT_EXCLUDED_DIRS",
    "ConversionDiagnostic",
    "ConversionMode",
    "ConversionReport",
    "DiagnosticSeverity",
    "FileConversionResult",
    "_CustomClassInfo",
    "_DTOClassInfo",
    "_DTOConfigSpec",
    "_DiagSpec",
    "_ImportBinding",
    "_ImportRule",
    "_ModelClassInfo",
    "_ModelFieldInfo",
    "_SourceIndex",
    "_TextEdit",
)


type DiagnosticSeverity = Literal["info", "warning", "unconvertible"]
type ConversionMode = Literal["dry-run", "in-place", "output"]

DEFAULT_EXCLUDED_DIRS: Final[frozenset[str]] = frozenset(
    {
        ".git",
        ".mypy_cache",
        ".ruff_cache",
        ".venv",
        "__pycache__",
        "build",
        "dist",
        "node_modules",
        "venv",
    }
)


class ConversionDiagnostic(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Actionable diagnostic emitted while converting a Litestar source file."""

    path: str
    """Source file path associated with the diagnostic."""
    line: int
    """One-based source line number where the diagnostic was detected."""
    column: int
    """Zero-based column offset where the diagnostic was detected."""
    code: str
    """Stable diagnostic identifier such as ``VTB101``, ``VTB203``, or ``VTB301``."""
    severity: DiagnosticSeverity
    """Severity level (``info``, ``warning``, or ``unconvertible``)."""
    message: str
    """Human-readable explanation of the behavioral difference or unsupported construct."""
    suggestion: str | None = None
    """Optional concrete migration action recommended to resolve the diagnostic."""


class FileConversionResult(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Per-file outcome returned by the Litestar-to-Vertebra AST codemod engine."""

    path: str
    """Original source file path."""
    output_path: str | None = None
    """Destination path written when running in ``in-place`` or ``output`` mode."""
    changed: bool = False
    """Whether the converted source differs from the original source."""
    written: bool = False
    """Whether converted output was written to disk."""
    transforms_applied: int = 0
    """Number of source-preserving edits applied to this file."""
    diff: str = ""
    """Unified diff between original and converted source when requested."""
    diagnostics: tuple[ConversionDiagnostic, ...] = ()
    """Deterministically ordered diagnostics emitted for this file."""


class ConversionReport(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Aggregate report produced across one file or a directory tree."""

    target: str
    """Target file or directory path passed to ``convert_path``."""
    mode: ConversionMode
    """Execution mode used (``dry-run``, ``in-place``, or ``output``)."""
    files_scanned: int = 0
    """Total number of Python source files inspected."""
    files_changed: int = 0
    """Number of files whose transformed source differed from input."""
    files_written: int = 0
    """Number of files written to disk."""
    transforms_applied: int = 0
    """Total number of edits applied across all scanned files."""
    info_count: int = 0
    """Total number of ``info`` diagnostics across all scanned files."""
    warning_count: int = 0
    """Total number of ``warning`` diagnostics across all scanned files."""
    unconvertible_count: int = 0
    """Total number of ``unconvertible`` diagnostics across all scanned files."""
    files: tuple[FileConversionResult, ...] = ()
    """Per-file conversion results in deterministic path order."""


class _TextEdit(msgspec.Struct, frozen=True, gc=False):
    """Replacement span indexed by character offsets in the original source."""

    start: int
    """Inclusive start character offset in the original source string."""
    end: int
    """Exclusive end character offset in the original source string."""
    replacement: str
    """Replacement text spliced into ``source[start:end]``."""


class _ImportRule(msgspec.Struct, frozen=True, gc=False):
    """Target Vertebra module and optional renamed symbol for a Litestar import."""

    module: str
    """Destination Vertebra module path."""
    target_name: str | None = None
    """Replacement symbol name, or ``None`` when the symbol name is preserved."""


class _DiagSpec(msgspec.Struct, frozen=True, gc=False):
    """Static diagnostic specification for an import, keyword argument, or construct."""

    code: str
    """Stable diagnostic identifier."""
    severity: DiagnosticSeverity
    """Severity level."""
    message: str
    """Diagnostic explanation."""
    suggestion: str | None = None
    """Optional remediation suggestion."""


class _ImportBinding(msgspec.Struct, frozen=True, gc=False):
    """Tracked local name imported from a Litestar or ecosystem module."""

    local_name: str
    """Local identifier bound in the module namespace."""
    source_module: str
    """Original module path from the import statement."""
    original_name: str
    """Imported attribute name before any ``as`` alias."""
    aliased: bool
    """Whether an explicit ``as`` alias was used."""
    target_module: str | None = None
    """Mapped Vertebra module, or ``None`` when not rewritten."""
    target_name: str | None = None
    """Mapped Vertebra symbol name when renamed."""


class _DTOConfigSpec(msgspec.Struct, frozen=True, gc=False):
    """Statically extracted ``DTOConfig`` options for a ``MsgspecDTO`` or ``DataclassDTO`` subclass."""

    exclude: tuple[str, ...] = ()
    """Field names excluded by the DTO."""
    include: tuple[str, ...] = ()
    """Explicitly included field names when non-empty."""
    rename_fields: tuple[tuple[str, str], ...] = ()
    """Python-to-wire field rename pairs."""
    rename_strategy: str | None = None
    """Optional rename strategy such as ``'camel'`` or ``'pascal'``."""
    partial: bool = False
    """Whether fields become optional with ``None`` defaults."""
    forbid_unknown_fields: bool = False
    """Whether unknown input keys are rejected."""
    dynamic: bool = False
    """Whether ``DTOConfig`` contained non-literal expressions."""


class _ModelFieldInfo(msgspec.Struct, frozen=True, gc=False):
    """Annotated field metadata extracted from a model class definition."""

    name: str
    """Python attribute name."""
    annotation: str
    """Source annotation text."""
    default: str | None = None
    """Optional default expression text."""
    is_dataclass_field_call: bool = False
    """Whether the default is a ``dataclasses.field(...)`` call."""
    is_msgspec_field_call: bool = False
    """Whether the default is a ``msgspec.field(...)`` call."""
    mark: str | None = None
    """Optional Litestar DTO mark (``'read-only'``, ``'write-only'``, ``'private'``)."""


class _ModelClassInfo(msgspec.Struct, frozen=True, gc=False):
    """Class fields discovered on a local model definition."""

    name: str
    """Class identifier."""
    fields: tuple[_ModelFieldInfo, ...] = ()
    """Ordered annotated fields."""


class _DTOClassInfo(msgspec.Struct, frozen=True):
    """Metadata for a ``MsgspecDTO`` or ``DataclassDTO`` subclass."""

    name: str
    """DTO class name."""
    base_kind: str
    """Original DTO base class (``'MsgspecDTO'`` or ``'DataclassDTO'``)."""
    model_name: str | None
    """Wrapped model class name when subscripted."""
    config: _DTOConfigSpec
    """Extracted ``DTOConfig`` settings."""
    node: ast.ClassDef
    """Class definition AST node."""
    config_stmt: ast.stmt | None = None
    """Optional ``config = DTOConfig(...)`` statement inside the class body."""


class _CustomClassInfo(msgspec.Struct, frozen=True):
    """Metadata for a local ``Request`` or ``Response`` subclass."""

    name: str
    """Subclass identifier."""
    kind: str
    """Either ``'request'`` or ``'response'``."""
    node: ast.ClassDef
    """Class definition AST node."""
    base_node: ast.expr
    """Base class expression referencing ``Request`` or ``Response``."""
    has_complex_overrides: bool = False
    """Whether the subclass overrides methods needing manual review."""


class _SourceIndex:
    """UTF-8 byte-column to Python character-offset mapper for a source string."""

    __slots__ = ("_line_bytes", "_line_starts", "_lines", "_source")

    def __init__(self, source: str) -> None:
        self._source = source
        self._lines = source.splitlines(keepends=True)
        self._line_bytes = [line.encode("utf-8") for line in self._lines]
        starts: list[int] = []
        cursor = 0
        for line in self._lines:
            starts.append(cursor)
            cursor += len(line)
        self._line_starts = starts

    @property
    def source(self) -> str:
        """Return the original source string."""
        return self._source

    def offset(self, lineno: int, col_offset: int) -> int:
        """Convert a 1-based line number and UTF-8 byte column offset to a character index."""
        if not self._lines:
            return 0
        line_idx = lineno - 1
        if line_idx >= len(self._lines):
            return len(self._source)
        prefix = self._line_bytes[line_idx][:col_offset].decode("utf-8")
        return self._line_starts[line_idx] + len(prefix)

    def span(self, node: ast.AST) -> tuple[int, int]:
        """Return the ``(start, end)`` character offsets for an AST node with location metadata."""
        lineno = getattr(node, "lineno", None)
        col_offset = getattr(node, "col_offset", None)
        end_lineno = getattr(node, "end_lineno", None)
        end_col_offset = getattr(node, "end_col_offset", None)
        if lineno is None or col_offset is None or end_lineno is None or end_col_offset is None:
            msg = f"AST node {type(node).__name__} lacks source span metadata"
            raise ValueError(msg)
        return self.offset(lineno, col_offset), self.offset(end_lineno, end_col_offset)

    def slice_node(self, node: ast.AST) -> str:
        """Return the exact original source slice covered by ``node``."""
        start, end = self.span(node)
        return self._source[start:end]

    def line_indent(self, lineno: int) -> str:
        """Return the leading horizontal whitespace on the given 1-based line."""
        if not self._lines or lineno < 1 or lineno > len(self._lines):
            return ""
        line = self._lines[lineno - 1]
        stripped = line.lstrip(" \t")
        return line[: len(line) - len(stripped)]

    def line_end_offset(self, lineno: int) -> int:
        """Return the character offset immediately after line ``lineno`` (including its newline)."""
        if not self._lines:
            return 0
        line_idx = min(max(lineno - 1, 0), len(self._lines) - 1)
        return self._line_starts[line_idx] + len(self._lines[line_idx])
