"""SQLite ADK session, event, memory (FTS5), and artifact metadata stores."""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Literal, NotRequired

from sqlspec.config import ADKConfig

from vertebra.extensions.sqlspec.adapters.sqlite.adk.artifact import (
    SQLiteAsyncADKArtifactStore,
    SQLiteSyncADKArtifactStore,
)
from vertebra.extensions.sqlspec.adapters.sqlite.adk.memory import (
    SQLiteAsyncADKMemoryStore,
    SQLiteSyncADKMemoryStore,
)
from vertebra.extensions.sqlspec.adapters.sqlite.adk.session import (
    SQLiteAsyncADKStore,
    SQLiteSyncADKStore,
)
from vertebra.extensions.sqlspec.adapters.sqlite.core import JULIAN_EPOCH, SECONDS_PER_DAY
from vertebra.utils.module_loader import ensure_module

if not TYPE_CHECKING:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "JULIAN_EPOCH",
    "SECONDS_PER_DAY",
    "SQLiteADKConfig",
    "SQLiteAsyncADKArtifactStore",
    "SQLiteAsyncADKMemoryStore",
    "SQLiteAsyncADKStore",
    "SQLiteSyncADKArtifactStore",
    "SQLiteSyncADKMemoryStore",
    "SQLiteSyncADKStore",
)


class SQLiteADKConfig(ADKConfig, total=False):
    """SQLite-specific ADK configuration adding PRAGMA, retention, and FTS5 tuning fields."""

    pragma_overrides: NotRequired[Mapping[str, str | int | bool]]
    """Additional validated SQLite PRAGMA overrides applied after defaults."""

    fts_tokenize: NotRequired[str]
    """Optional FTS5 tokenizer specification used when ``memory_use_fts`` is enabled."""

    fts_detail: NotRequired[Literal["full", "column", "none"]]
    """Optional FTS5 indexing detail level (``'full'``, ``'column'``, or ``'none'``)."""

    memory_retention_days: NotRequired[int]
    """Optional retention window in days for ADK memory entries."""

    use_fts: NotRequired[bool]
    """Optional FTS5 enablement flag aliased to ``memory_use_fts``."""
