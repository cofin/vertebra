"""DuckDB ADK session, event, memory (`fts` + `list_cosine_similarity`), and artifact stores."""

from __future__ import annotations

from typing import TYPE_CHECKING, NotRequired, TypedDict

from sqlspec.config import ADKConfig

from vertebra.extensions.sqlspec.adapters.duckdb.adk.artifact import (
    DuckDBAsyncADKArtifactStore,
    DuckDBSyncADKArtifactStore,
)
from vertebra.extensions.sqlspec.adapters.duckdb.adk.memory import (
    DuckDBAsyncADKMemoryStore,
    DuckDBSyncADKMemoryStore,
)
from vertebra.extensions.sqlspec.adapters.duckdb.adk.memory import (
    _row_to_memory as _row_to_memory,
)
from vertebra.extensions.sqlspec.adapters.duckdb.adk.session import (
    DuckDBAsyncADKStore,
    DuckDBSyncADKStore,
)
from vertebra.utils.module_loader import ensure_module

if not TYPE_CHECKING:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "DuckDBADKConfig",
    "DuckDBADKFTSOptions",
    "DuckDBAsyncADKArtifactStore",
    "DuckDBAsyncADKMemoryStore",
    "DuckDBAsyncADKStore",
    "DuckDBSyncADKArtifactStore",
    "DuckDBSyncADKMemoryStore",
    "DuckDBSyncADKStore",
)


class DuckDBADKFTSOptions(TypedDict):
    """DuckDB FTS ``PRAGMA create_fts_index`` options for ADK memory search."""

    stemmer: NotRequired[str]
    """Stemmer name. Defaults to ``"porter"``."""

    stopwords: NotRequired[str]
    """Stopword table or language name. Defaults to ``"english"``."""

    ignore: NotRequired[str]
    """Regular expression ignored by DuckDB tokenization."""

    strip_accents: NotRequired[bool | int]
    """Whether DuckDB strips accents during tokenization. Defaults to ``1``."""

    lower: NotRequired[bool | int]
    """Whether DuckDB lowercases text during tokenization. Defaults to ``1``."""

    overwrite: NotRequired[bool | int]
    """Whether initial FTS index creation overwrites an existing index. Defaults to ``0``."""


class DuckDBADKConfig(ADKConfig, total=False):
    """DuckDB-specific ADK extension configuration keys under ``extension_config['adk']``."""

    enable_event_generated_columns: NotRequired[bool]
    """Create DuckDB virtual generated columns for common ADK event JSON paths."""

    enable_event_generated_column_indexes: NotRequired[bool]
    """Index generated event projection columns when generated columns are enabled."""

    memory_fts_options: NotRequired[DuckDBADKFTSOptions]
    """DuckDB FTS ``PRAGMA create_fts_index`` options for ADK memory search."""

    fts_options: NotRequired[DuckDBADKFTSOptions]
    """Alias for ``memory_fts_options`` for DuckDB FTS tokenization options."""

    use_fts: NotRequired[bool]
    """Alias for ``memory_use_fts`` enabling DuckDB FTS BM25 memory search."""

    enable_vector: NotRequired[bool]
    """Enable DuckDB ``list_cosine_similarity`` vector search over ``FLOAT[]`` embeddings."""

    vector_dimensions: NotRequired[int]
    """Configured embedding vector dimensionality for DuckDB ADK memory."""

    memory_retention_days: NotRequired[int]
    """Optional retention window in days for ADK memory entries."""
