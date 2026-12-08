"""Shared DB-API cursor wrappers and named-parameter binding helpers for Django database backends."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, Self

__all__ = (
    "_FormatCursorWrapper",
    "_NamedFormatCursorWrapper",
    "bind_named_args",
)


def bind_named_args(args: Any, count: int, prefix: str) -> Any:
    """Convert positional sequence arguments into ``{<prefix>0: ..., <prefix>1: ...}`` bindings."""
    if args is None:
        return ()
    if isinstance(args, Mapping) or count == 0:
        return args
    if isinstance(args, Sequence) and not isinstance(args, (str, bytes, bytearray)):
        return {f"{prefix}{i}": val for i, val in enumerate(args)}
    return args


class _FormatCursorWrapper:
    """Base cursor wrapper delegating DBAPI protocol methods to an underlying cursor."""

    def __init__(self, cursor: Any) -> None:
        """Initialize cursor wrapper with underlying DBAPI cursor."""
        self.cursor = cursor

    def __getattr__(self, name: str) -> Any:
        """Delegate attribute lookup to underlying cursor."""
        return getattr(self.cursor, name)

    def __iter__(self) -> Any:
        """Iterate over result rows."""
        return iter(self.cursor)

    def __enter__(self) -> Self:
        """Enter cursor context."""
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Exit cursor context and close cursor."""
        self.cursor.close()


class _NamedFormatCursorWrapper(_FormatCursorWrapper):
    """Base cursor wrapper translating ``%s`` placeholders to indexed named parameter bindings."""

    _param_prefix: str

    def execute(self, query: str, args: Any = None) -> Any:
        """Execute query with translated named placeholders."""
        if args is None:
            return self.cursor.execute(query)
        translated, count = self._translate_sql(query)
        return self.cursor.execute(translated, bind_named_args(args, count, self._param_prefix))

    def executemany(self, query: str, args: Any) -> Any:
        """Execute multiple parameter sets with translated named placeholders."""
        translated, count = self._translate_sql(query)
        bound = [bind_named_args(row, count, self._param_prefix) for row in args] if count > 0 else args
        return self.cursor.executemany(translated, bound)

    def _translate_sql(self, query: str) -> tuple[str, int]:
        raise NotImplementedError
