"""Shared non-I/O base class for synchronous and asynchronous Databricks SQL drivers."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, ClassVar

from vertebra.db.adapters.databricks.config import DATABRICKS_DIALECT_TAG, DatabricksConfig
from vertebra.db.adapters.databricks.core import DatabricksCore
from vertebra.db.driver._common import CommonDriverMixin

if TYPE_CHECKING:
    from vertebra.db.driver._common import DriverBroker

__all__ = ("_DatabricksDriverBase",)


class _DatabricksDriverBase(CommonDriverMixin[DatabricksConfig]):
    """Shared dialect metadata, parameter encoding, and column description helpers for Databricks drivers."""

    __slots__ = ()

    dialect: ClassVar[str] = "databricks"
    dialect_tag: ClassVar[int] = DATABRICKS_DIALECT_TAG

    def __init__(
        self,
        config: DatabricksConfig,
        *,
        broker: DriverBroker | None = None,
    ) -> None:
        """Initialize shared Databricks driver state without performing network I/O."""
        super().__init__(config, broker=broker)

    def _lease_timeout_ms(self) -> int:
        """Return the broker lease wait timeout in milliseconds, defaulting to 30 seconds when unset."""
        timeout_s = self.config.acquire_timeout
        if timeout_s is None:
            return 30_000
        return int(float(timeout_s) * 1000)

    @staticmethod
    def _encode_parameters(
        parameters: str | Sequence[Any] | Mapping[str, Any] | None,
    ) -> str | None:
        """Encode positional, named, or pre-serialized parameters into Databricks JSON."""
        return DatabricksCore.encode_parameters_json(parameters)

    def _encode_for_cursor(
        self,
        sql: str,
        parameters: Any,
    ) -> tuple[str, str | None]:
        """Encode SQL and bound parameters for the native Databricks cursor callback."""
        return sql, DatabricksCore.encode_parameters_json(parameters)

    @staticmethod
    def _build_column_descriptions(
        result: Mapping[str, Any],
    ) -> tuple[tuple[str, str | None, None, None, None, None, bool | None], ...]:
        """Build PEP 249 7-tuple column descriptions from a native Databricks query result payload."""
        schema = result.get("schema")
        if schema:
            descriptions: list[tuple[str, str | None, None, None, None, None, bool | None]] = []
            for col in schema:
                if isinstance(col, Mapping):
                    name = str(col.get("name", ""))
                    raw_type = col.get("type_name")
                    type_name = str(raw_type) if raw_type is not None else None
                    raw_nullable = col.get("nullable")
                    nullable = bool(raw_nullable) if raw_nullable is not None else None
                    descriptions.append((name, type_name, None, None, None, None, nullable))
                else:
                    descriptions.append((str(col), None, None, None, None, None, None))
            return tuple(descriptions)
        columns = result.get("columns")
        if not columns:
            return ()
        return tuple((str(name), None, None, None, None, None, None) for name in columns)

    @classmethod
    def _extract_rows_and_columns(
        cls,
        result: Mapping[str, Any],
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Extract tuple rows and ordered column names from a native Databricks query result."""
        descriptions = cls._build_column_descriptions(result)
        column_names = tuple(desc[0] for desc in descriptions)
        raw_rows = result.get("rows")
        if not raw_rows:
            return [], column_names
        return [tuple(row) for row in raw_rows], column_names
