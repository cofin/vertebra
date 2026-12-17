"""Unit tests for lazy public exports of vertebra.extensions.sqlalchemy."""

import pytest

import vertebra.extensions.sqlalchemy as sa_ext
import vertebra.extensions.sqlalchemy.alembic as sa_alembic

_ALEMBIC_IMPL_NAMES: tuple[str, ...] = (
    "BigQueryAlembicImpl",
    "DB2AlembicImpl",
    "DatabricksAlembicImpl",
    "DuckDBAlembicImpl",
    "SpangresAlembicImpl",
    "SpannerAlembicImpl",
    "SybaseAlembicImpl",
)


@pytest.mark.parametrize("symbol_name", _ALEMBIC_IMPL_NAMES)
def test_sqlalchemy_exports_all_custom_alembic_impls(symbol_name: str) -> None:
    """Verify every custom Alembic DefaultImpl is lazily exported from vertebra.extensions.sqlalchemy."""
    assert symbol_name in sa_ext.__all__
    exported = getattr(sa_ext, symbol_name)
    canonical = getattr(sa_alembic, symbol_name)
    assert exported is canonical


def test_sqlalchemy_all_exports_resolve() -> None:
    """Verify every symbol listed in vertebra.extensions.sqlalchemy.__all__ resolves cleanly."""
    for symbol_name in sa_ext.__all__:
        assert getattr(sa_ext, symbol_name) is not None
