"""Shared DB-API cursor wrappers and named-parameter binding helpers for Django database backends."""

import functools
from collections.abc import Mapping, Sequence
from typing import Any, ClassVar, Self

__all__ = (
    "_FormatCursorWrapper",
    "_NamedFormatCursorWrapper",
    "_QmarkFormatCursorWrapper",
    "bind_named_args",
)


def bind_named_args(args: Any, count: int, prefix: str, *, start: int = 0) -> Any:
    """Convert positional sequence arguments into ``{<prefix><start>: ..., ...}`` bindings."""
    if args is None:
        return ()
    if isinstance(args, Mapping) or count == 0:
        return args
    if isinstance(args, Sequence) and not isinstance(args, (str, bytes, bytearray)):
        keys = _named_param_keys(prefix, len(args), start)
        return dict(zip(keys, args, strict=True))
    return args


class _FormatCursorWrapper:
    """Base cursor wrapper delegating DBAPI protocol methods to an underlying cursor."""

    __slots__ = ("cursor",)

    cursor: Any

    def __init__(self, cursor: Any) -> None:
        """Initialize cursor wrapper with underlying DBAPI cursor."""
        self.cursor = cursor

    def fetchone(self) -> Any:
        """Fetch the next row of a query result set."""
        return self.cursor.fetchone()

    def fetchmany(self, size: int | None = None) -> Any:
        """Fetch the next set of rows of a query result."""
        return self.cursor.fetchmany() if size is None else self.cursor.fetchmany(size)

    def fetchall(self) -> Any:
        """Fetch all remaining rows of a query result."""
        return self.cursor.fetchall()

    def close(self) -> Any:
        """Close the underlying cursor."""
        return self.cursor.close()

    def nextset(self) -> Any:
        """Skip to the next available result set on the underlying cursor."""
        return self.cursor.nextset()

    def setinputsizes(self, *args: Any, **kwargs: Any) -> Any:
        """Predefine memory areas for query parameters on the underlying cursor."""
        return self.cursor.setinputsizes(*args, **kwargs)

    def setoutputsize(self, *args: Any, **kwargs: Any) -> Any:
        """Set a column buffer size for fetches of large columns on the underlying cursor."""
        return self.cursor.setoutputsize(*args, **kwargs)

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


class _QmarkFormatCursorWrapper(_FormatCursorWrapper):
    """Base cursor wrapper translating Django ``%s`` placeholders to ``?`` placeholders."""

    __slots__ = ()

    _pass_empty_args: ClassVar[bool] = False

    def execute(self, query: str, args: Any = None) -> Any:
        """Execute query with translated ``?`` placeholders when parameters are supplied."""
        if args is None:
            return self.cursor.execute(query, ()) if self._pass_empty_args else self.cursor.execute(query)
        return self.cursor.execute(self._translate_sql(query), args)

    def executemany(self, query: str, args: Any) -> Any:
        """Execute multiple parameter sets with translated ``?`` placeholders."""
        return self.cursor.executemany(self._translate_sql(query), args)

    def _translate_sql(self, query: str) -> str:
        """Translate ``%s`` placeholders to backend ``?`` parameters."""
        raise NotImplementedError


class _NamedFormatCursorWrapper(_FormatCursorWrapper):
    """Base cursor wrapper translating ``%s`` placeholders to indexed named parameter bindings."""

    __slots__ = ()

    _param_prefix: ClassVar[str]
    _param_start: ClassVar[int] = 0

    def execute(self, query: str, args: Any = None) -> Any:
        """Execute query with translated named placeholders."""
        if args is None:
            return self.cursor.execute(query)
        translated, count = self._translate_sql(query)
        return self.cursor.execute(
            translated, bind_named_args(args, count, self._param_prefix, start=self._param_start)
        )

    def executemany(self, query: str, args: Any) -> Any:
        """Execute multiple parameter sets with translated named placeholders."""
        translated, count = self._translate_sql(query)
        if count > 0:
            keys = _named_param_keys(self._param_prefix, count, self._param_start)
            bound = [
                dict(zip(keys, row, strict=True))
                if type(row) in (tuple, list) and len(row) == count
                else bind_named_args(row, count, self._param_prefix, start=self._param_start)
                for row in args
            ]
        else:
            bound = args
        return self.cursor.executemany(translated, bound)

    def _translate_sql(self, query: str) -> tuple[str, int]:
        """Translate ``%s`` placeholders to backend named parameters and return placeholder count."""
        raise NotImplementedError


@functools.lru_cache(maxsize=256)
def _named_param_keys(prefix: str, length: int, start: int = 0) -> tuple[str, ...]:
    """Return cached ``("<prefix><start>", ...)`` parameter name tuples."""
    return tuple(f"{prefix}{i}" for i in range(start, start + length))
