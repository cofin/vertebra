"""Shared Google Cloud BigQuery and Spanner row hydration, embedding, and tool helpers."""

from __future__ import annotations

import asyncio
import re
from collections.abc import Mapping, Sequence
from typing import Any, Final, Protocol

from vertebra._vertebra import hydrate_rows_vectorcall
from vertebra.db.driver import AsyncDatabaseDriver, DataError
from vertebra.typing import ToolPolicyError
from vertebra.utils.schema import can_vectorcall_hydrate_schema, to_schema
from vertebra.utils.serializers import decode_json

__all__ = (
    "MUTATING_VERBS",
    "VERTEX_TASK_TYPES",
    "ArrowArrayCapsuleProxy",
    "ArrowStreamCapsuleProxy",
    "extract_vector",
    "hydrate_query_rows",
    "leading_verb",
    "select_rows",
)

MUTATING_VERBS: Final[frozenset[str]] = frozenset(
    {
        "INSERT",
        "UPDATE",
        "DELETE",
        "MERGE",
        "CREATE",
        "ALTER",
        "DROP",
        "TRUNCATE",
        "EXECUTE",
        "CALL",
        "GRANT",
        "REVOKE",
        "EXPORT",
        "LOAD",
    }
)

VERTEX_TASK_TYPES: Final[dict[str, str]] = {
    "query": "RETRIEVAL_QUERY",
    "search_query": "RETRIEVAL_QUERY",
    "retrieval_query": "RETRIEVAL_QUERY",
    "document": "RETRIEVAL_DOCUMENT",
    "search_document": "RETRIEVAL_DOCUMENT",
    "retrieval_document": "RETRIEVAL_DOCUMENT",
    "qa": "QUESTION_ANSWERING",
    "question_answering": "QUESTION_ANSWERING",
    "fact": "FACT_VERIFICATION",
    "fact_verification": "FACT_VERIFICATION",
    "classification": "CLASSIFICATION",
    "clustering": "CLUSTERING",
    "semantic_similarity": "SEMANTIC_SIMILARITY",
    "code_retrieval": "CODE_RETRIEVAL_QUERY",
}


def hydrate_query_rows(
    columns: Sequence[str],
    rows: Sequence[Sequence[Any]],
    *,
    schema_type: type[Any] | None = None,
    normalize_nested: bool = True,
) -> list[Any]:
    """Hydrate query rows into dictionaries or `schema_type` instances via C-API vectorcall or `to_schema`."""
    if not rows:
        return []
    col_tuple = tuple(columns)
    if schema_type is None or schema_type is dict:
        return [dict(zip(col_tuple, row, strict=False)) for row in rows]
    if can_vectorcall_hydrate_schema(schema_type):
        return hydrate_rows_vectorcall(schema_type, list(rows), col_tuple)
    dicts = [dict(zip(col_tuple, row, strict=False)) for row in rows]
    return list(to_schema(dicts, schema_type=schema_type, normalize_nested=normalize_nested))


async def select_rows(
    driver: AsyncDatabaseDriver[Any] | _SyncSelectPort,
    sql: str,
    params: Mapping[str, Any] | Sequence[Any] | None = None,
) -> list[dict[str, Any]]:
    """Execute a SQL select query against a sync or async driver."""
    if isinstance(driver, AsyncDatabaseDriver):
        return list(await driver.select(sql, params))
    return list(await asyncio.to_thread(driver.select, sql, params))


def extract_vector(row: Any, dimensions: int, *, engine: str) -> list[float]:
    """Decode a vector cell and reject missing or malformed values.

    Args:
        row: Raw query row mapping or sequence containing the vector payload.
        dimensions: Expected embedding vector length.
        engine: Display engine name included in the `DataError` message.

    Raises:
        DataError: When the row does not contain a valid numeric vector of length `dimensions`.
    """
    candidate: Any = None
    if isinstance(row, Mapping):
        for key in ("embedding", "ml_generate_embedding_result", "values"):
            if key in row:
                candidate = row[key]
                break
    elif isinstance(row, (tuple, list)) and row:
        candidate = row[0]
    try:
        if isinstance(candidate, Mapping):
            candidate = candidate.get("values")
        if isinstance(candidate, str):
            candidate = decode_json(candidate)
    except (TypeError, ValueError) as exc:
        raise DataError(f"{engine} embedding row has no valid vector") from exc
    if not isinstance(candidate, (list, tuple)) or len(candidate) != dimensions:
        raise DataError(f"{engine} embedding row has no valid vector")
    result: list[float] = []
    for value in candidate:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise DataError(f"{engine} embedding row has no valid vector")
        result.append(float(value))
    return result


def leading_verb(sql: str) -> str:
    """Return the uppercased leading SQL verb while rejecting multi-statement SQL.

    Raises:
        ToolPolicyError: When `sql` contains more than one statement separated by `;`.
    """
    body = sql.rstrip().rstrip(";").rstrip()
    if ";" in body:
        raise ToolPolicyError(
            "Multi-statement SQL is not allowed; submit one statement per call and pass values "
            "containing ';' as query parameters"
        )
    cleaned = _LEADING_COMMENT_RE.sub("", body).lstrip(" (;\t\r\n")
    return cleaned.split(None, 1)[0].rstrip(";(,").upper() if cleaned else ""


class ArrowStreamCapsuleProxy:
    """Thin adapter exposing a raw `arrow_array_stream` `PyCapsule` via `__arrow_c_stream__`."""

    __slots__ = ("_capsule",)

    def __init__(self, capsule: Any) -> None:
        self._capsule = capsule

    def __arrow_c_stream__(self, requested_schema: Any = None) -> Any:
        return self._capsule


class ArrowArrayCapsuleProxy:
    """Thin adapter exposing a raw `(arrow_schema, arrow_array)` capsule pair via `__arrow_c_array__`."""

    __slots__ = ("_capsules",)

    def __init__(self, capsules: tuple[Any, Any]) -> None:
        self._capsules = capsules

    def __arrow_c_array__(self, requested_schema: Any = None) -> tuple[Any, Any]:
        return self._capsules


class _SyncSelectPort(Protocol):
    """Structural synchronous SQL selection port accepted by `select_rows`."""

    def select(self, sql: str, parameters: Any = None, /) -> Sequence[Any]:
        """Execute `sql` and return row records."""
        ...


_LEADING_COMMENT_RE: Final[re.Pattern[str]] = re.compile(
    r"^\s*(?:--[^\n]*(?:\n|$)\s*|#[^\n]*(?:\n|$)\s*|/\*.*?\*/\s*)+",
    re.DOTALL,
)
