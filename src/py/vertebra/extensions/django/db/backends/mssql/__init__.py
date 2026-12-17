"""Django SQL Server (MSSQL) database backend over Vertebra native TDS 7.4 driver."""

from vertebra.extensions.django.db.backends.mssql.base import DatabaseWrapper

__all__ = ("DatabaseWrapper",)
