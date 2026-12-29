"""Native Vertebra Django database backends and Arrow QuerySet primitives."""

import logging
from collections.abc import Iterable
from typing import TYPE_CHECKING, Any, cast

from vertebra.extensions.django.db.backends import BackendPoolerConfig, DatabaseWrapperMixin
from vertebra.extensions.django.orm import _struct_fields, models_to_structs, rows_to_structs
from vertebra.utils.module_loader import import_optional

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

__all__ = (
    "ArrowManager",
    "ArrowModel",
    "ArrowQuerySet",
    "ArrowQuerySetMixin",
    "BackendPoolerConfig",
    "DatabaseWrapperMixin",
)

_logger = logging.getLogger(__name__)


class ArrowQuerySetMixin:
    """Mixin adding ``to_arrow()``, ``to_polars()``, ``to_schema()``, and ``from_arrow()`` to Django QuerySets."""

    def to_arrow(self, *, fields: "Sequence[str] | None" = None) -> Any:
        """Execute this QuerySet and return a ``pyarrow.Table`` via native Arrow path when available."""
        pa = import_optional("pyarrow")
        if pa is None:
            msg = "pyarrow is required for QuerySet.to_arrow()"
            raise RuntimeError(msg)
        native_table = self._try_native_select_to_arrow(fields=fields)
        if native_table is not None:
            return native_table
        values_list_fn = getattr(self, "values_list", None)
        if callable(values_list_fn) and fields:
            raw_rows = list(cast("Iterable[tuple[Any, ...]]", values_list_fn(*fields)))
            if not raw_rows:
                return pa.Table.from_pydict({col: pa.array([]) for col in fields})
            return pa.Table.from_pydict({col: [row[idx] for row in raw_rows] for idx, col in enumerate(fields)})
        cols, records = self._extract_records(fields=fields)
        if not records:
            arrays = {col: pa.array([]) for col in cols}
            return pa.Table.from_pydict(arrays)
        return pa.Table.from_pydict({col: [rec.get(col) for rec in records] for col in cols})

    def to_polars(self, *, fields: "Sequence[str] | None" = None) -> Any:
        """Execute this QuerySet and return a ``polars.DataFrame`` via Arrow zero-copy handoff."""
        pl = import_optional("polars")
        arrow_table = self.to_arrow(fields=fields)
        if pl is not None:
            return pl.from_arrow(arrow_table)
        return arrow_table

    def to_schema[T](self, schema_type: type[T], *, fields: "Sequence[str] | None" = None) -> list[T]:
        """Project QuerySet rows directly into ``schema_type`` bypassing Django Model instantiation."""
        target_fields = tuple(fields) if fields is not None else _struct_fields(schema_type)
        values_list_fn = getattr(self, "values_list", None)
        if callable(values_list_fn) and target_fields:
            raw_rows = list(cast("Iterable[Any]", values_list_fn(*target_fields)))
            return rows_to_structs(raw_rows, schema_type, columns=target_fields)
        cols, records = self._extract_records(fields=target_fields or None)
        if records:
            return rows_to_structs(records, schema_type, columns=target_fields or cols)
        if isinstance(self, Iterable):
            return models_to_structs(self, schema_type, fields=target_fields or None)
        return []

    def from_arrow(self, arrow_table: Any, *, batch_size: int | None = None) -> list[Any]:
        """Bulk-insert rows from a ``pyarrow.Table`` or ``RecordBatch`` into this QuerySet's model."""
        rows: list[dict[str, Any]]
        if hasattr(arrow_table, "to_pylist"):
            rows = list(arrow_table.to_pylist())
        elif isinstance(arrow_table, list):
            rows = [dict(r) for r in arrow_table]
        else:
            rows = []

        model_cls = getattr(self, "model", None)
        if model_cls is not None and callable(model_cls):
            instances = [model_cls(**r) for r in rows]
            bulk_create_fn = getattr(self, "bulk_create", None)
            if callable(bulk_create_fn):
                return list(cast("Iterable[Any]", bulk_create_fn(instances, batch_size=batch_size)))
            return instances
        records_attr = getattr(self, "_records", None)
        if isinstance(records_attr, list):
            records_attr.extend(rows)
        return rows

    def _extract_records(self, fields: "Sequence[str] | None" = None) -> tuple[list[str], list[dict[str, Any]]]:
        """Extract column names and row dictionaries from this QuerySet."""
        values_fn = getattr(self, "values", None)
        if callable(values_fn):
            rows_iter = cast("Iterable[Mapping[str, Any]]", values_fn(*fields) if fields else values_fn())
            records = [dict(r) for r in rows_iter]
            if records:
                cols = list(fields) if fields else list(records[0].keys())
                return cols, records
            return list(fields or ()), []
        items = list(self) if isinstance(self, Iterable) else getattr(self, "_records", [])
        records = []
        for item in items:
            if isinstance(item, dict):
                records.append(dict(item))
            elif hasattr(item, "__dict__"):
                records.append({k: v for k, v in item.__dict__.items() if not k.startswith("_")})
        cols = list(fields) if fields else (list(records[0].keys()) if records else [])
        return cols, records

    def _try_native_select_to_arrow(self, fields: "Sequence[str] | None" = None) -> Any | None:
        """Route compiled Django QuerySet SQL directly to connection ``select_to_arrow()`` when supported."""
        target: Any = self
        if fields:
            values_fn = getattr(self, "values", None)
            if callable(values_fn):
                projected = values_fn(*fields)
                if getattr(projected, "query", None) is not None:
                    target = projected
        query = getattr(target, "query", None)
        if query is None:
            return None
        db_alias = getattr(target, "db", None) or getattr(target, "_db", None) or "default"
        django_db = import_optional("django.db")
        connections = getattr(django_db, "connections", None) if django_db is not None else None
        if connections is None:
            return None
        try:
            conn = connections[db_alias]
        except Exception:
            _logger.debug("Django database connection %r unavailable for Arrow fast path", db_alias, exc_info=True)
            return None
        select_to_arrow = getattr(conn, "select_to_arrow", None)
        if not callable(select_to_arrow):
            return None
        sql_with_params: Any = getattr(query, "sql_with_params", None)
        if callable(sql_with_params):
            compiled_pair: Any = sql_with_params()
            sql, params = compiled_pair
            return select_to_arrow(sql, params)
        get_compiler: Any = getattr(query, "get_compiler", None)
        if callable(get_compiler):
            compiler: Any = get_compiler(using=db_alias)
            sql, params = compiler.as_sql()
            return select_to_arrow(sql, params)
        return None


class ArrowQuerySet(ArrowQuerySetMixin):
    """Django-compatible ``QuerySet`` with native Arrow, Polars, and ``msgspec.Struct`` projection."""

    def __init__(self, model: Any = None, query: Any = None, using: str | None = None, hints: Any = None) -> None:
        self.model = model
        self.query = query
        self._db = using
        self._hints = hints
        self._records: list[dict[str, Any]] = []

    @classmethod
    def from_records(cls, records: Iterable[dict[str, Any]], *, model: Any = None) -> "ArrowQuerySet":
        """Construct an in-memory ``ArrowQuerySet`` seeded with ``records``."""
        qs = cls(model=model)
        qs._records = [dict(r) for r in records]
        return qs

    def values(self, *fields: str) -> list[dict[str, Any]]:
        """Return projected dictionaries for ``fields``."""
        records = getattr(self, "_records", [])
        if not fields:
            return [dict(r) for r in records]
        return [{k: r.get(k) for k in fields} for r in records]

    def values_list(self, *fields: str, flat: bool = False) -> list[Any]:
        """Return projected tuples (or scalar values when ``flat=True``) for ``fields``."""
        records = getattr(self, "_records", [])
        if flat and len(fields) == 1:
            key = fields[0]
            return [r.get(key) for r in records]
        return [tuple(r.get(k) for k in fields) for r in records]


class ArrowManager:
    """Django ``Manager`` returning ``ArrowQuerySet`` instances and exposing Arrow/Struct methods."""

    def __init__(
        self,
        records: "Iterable[dict[str, Any]] | None" = None,
        *,
        model: Any = None,
    ) -> None:
        self.model = model
        self._db: str | None = None
        self._records: list[dict[str, Any]] = [dict(r) for r in (records or ())]

    def contribute_to_class(self, model: type[Any], name: str) -> None:
        """Attach an independent cloned manager to a Django ``Model`` class."""
        clone = type(self)(self._records, model=model)
        clone._db = self._db
        setattr(model, name, clone)

    def get_queryset(self) -> ArrowQuerySet:
        """Return an ``ArrowQuerySet`` for the managed model."""
        if self._db is not None:
            return ArrowQuerySet(self.model, using=self._db)
        return ArrowQuerySet.from_records(self._records, model=self.model)

    def to_arrow(self, *, fields: "Sequence[str] | None" = None) -> Any:
        """Project all managed records into a ``pyarrow.Table``."""
        return self.get_queryset().to_arrow(fields=fields)

    def to_polars(self, *, fields: "Sequence[str] | None" = None) -> Any:
        """Project all managed records into a ``polars.DataFrame``."""
        return self.get_queryset().to_polars(fields=fields)

    def to_schema[T](self, schema_type: type[T], *, fields: "Sequence[str] | None" = None) -> list[T]:
        """Project all managed records directly into ``list[schema_type]``."""
        return self.get_queryset().to_schema(schema_type, fields=fields)

    def from_arrow(self, arrow_table: Any, *, batch_size: int | None = None) -> list[Any]:
        """Bulk-load an Arrow table into the managed model and update internal records."""
        loaded = self.get_queryset().from_arrow(arrow_table, batch_size=batch_size)
        if hasattr(arrow_table, "to_pylist"):
            self._records.extend(arrow_table.to_pylist())
        elif isinstance(arrow_table, list):
            self._records.extend(dict(r) for r in arrow_table)
        return loaded


class ArrowModel:
    """Mixin/base class pre-configured with a per-subclass ``objects = ArrowManager()``."""

    objects = ArrowManager()

    def __init_subclass__(cls, **kwargs: Any) -> None:
        """Assign each subclass an independent ``ArrowManager`` and ``_records`` list."""
        super().__init_subclass__(**kwargs)
        if "objects" not in cls.__dict__:
            cls.objects = ArrowManager(model=cls)

    class Meta:
        """Abstract Django model options."""

        abstract = True
