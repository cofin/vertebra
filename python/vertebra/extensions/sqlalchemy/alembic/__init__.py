"""Alembic DefaultImpl subclasses, Vector/StructuredJSON autogenerate hooks, and view/index DDL operations."""

from vertebra.extensions.sqlalchemy.alembic.hooks import (
    compare_column_types,
    compare_table_options,
    register_alembic_hooks,
    render_item,
)
from vertebra.extensions.sqlalchemy.alembic.impl import (
    BigQueryAlembicImpl,
    DatabricksAlembicImpl,
    DB2AlembicImpl,
    DuckDBAlembicImpl,
    SpangresAlembicImpl,
    SpannerAlembicImpl,
    SybaseAlembicImpl,
)
from vertebra.extensions.sqlalchemy.alembic.ops import (
    CreateVectorIndexOp,
    CreateViewOp,
    DropVectorIndexOp,
    DropViewOp,
)

__all__ = (
    "BigQueryAlembicImpl",
    "CreateVectorIndexOp",
    "CreateViewOp",
    "DB2AlembicImpl",
    "DatabricksAlembicImpl",
    "DropVectorIndexOp",
    "DropViewOp",
    "DuckDBAlembicImpl",
    "SpangresAlembicImpl",
    "SpannerAlembicImpl",
    "SybaseAlembicImpl",
    "compare_column_types",
    "compare_table_options",
    "register_alembic_hooks",
    "render_item",
)
