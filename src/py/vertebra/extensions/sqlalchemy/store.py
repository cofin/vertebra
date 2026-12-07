"""Standalone SQLAlchemy Core key-value store supporting sync and async engines and sessionmakers."""

from __future__ import annotations

import sys
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal, Self

import anyio

from vertebra.utils.module_loader import ensure_module, import_optional
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from sqlalchemy import MetaData, Table

__all__ = ("SQLAlchemyStore",)

type _TargetKind = Literal["async_engine", "async_sessionmaker", "sync_engine", "sync_sessionmaker"]


class SQLAlchemyStore:
    """Standalone SQLAlchemy Core key-value store with Alembic metadata integration and dialect upserts."""

    __slots__ = (
        "_auto_create",
        "_dialect_name",
        "_ensure_lock",
        "_kind",
        "_metadata",
        "_sa",
        "_sa_exc",
        "_schema",
        "_table",
        "_table_ensured",
        "_table_name",
        "_target",
    )

    def __init__(
        self,
        engine_or_sessionmaker: Any,
        *,
        table_name: str = "vertebra_kv_store",
        schema: str | None = None,
        metadata: Any = None,
        create_table_if_not_exists: bool = False,
    ) -> None:
        """Initialize a SQLAlchemy Core key-value store from an engine or sessionmaker."""
        sa = ensure_module("sqlalchemy", package="sqlalchemy", install_package="sqlalchemy")
        sa_exc = ensure_module("sqlalchemy.exc", package="sqlalchemy", install_package="sqlalchemy")
        _register_with_litestar()

        resolved_schema, resolved_table = _parse_table_and_schema(table_name, schema)
        kind, dialect_name = _inspect_target(engine_or_sessionmaker)

        resolved_metadata: MetaData = sa.MetaData() if metadata is None else metadata
        table_key = f"{resolved_schema}.{resolved_table}" if resolved_schema else resolved_table
        existing = resolved_metadata.tables.get(table_key)
        if existing is not None:
            table = existing
        else:
            table = sa.Table(
                resolved_table,
                resolved_metadata,
                sa.Column("key", sa.String(255), primary_key=True),
                sa.Column("value", sa.LargeBinary, nullable=False),
                sa.Column("expires_at", sa.DateTime(timezone=True), nullable=True, index=True),
                schema=resolved_schema,
            )

        self._sa = sa
        self._sa_exc = sa_exc
        self._target = engine_or_sessionmaker
        self._kind: _TargetKind = kind
        self._dialect_name: str | None = dialect_name
        self._table_name = resolved_table
        self._schema = resolved_schema
        self._metadata: MetaData = resolved_metadata
        self._table: Table = table
        self._auto_create = create_table_if_not_exists
        self._table_ensured = False
        self._ensure_lock: anyio.Lock | None = None

    @property
    def table(self) -> Table:
        """SQLAlchemy Core ``Table`` object representing this key-value store."""
        return self._table

    @property
    def metadata(self) -> MetaData:
        """SQLAlchemy ``MetaData`` owning ``table`` for Alembic ``target_metadata`` integration."""
        return self._metadata

    @property
    def table_name(self) -> str:
        """Validated unqualified table name."""
        return self._table_name

    @property
    def schema(self) -> str | None:
        """Optional SQL schema containing the store table."""
        return self._schema

    @property
    def dialect_name(self) -> str | None:
        """Detected SQLAlchemy dialect name, or None until resolved from an unbound sessionmaker."""
        return self._dialect_name

    async def __aenter__(self) -> Self:
        """Enter the async context manager and return the store instance."""
        return self

    async def __aexit__(
        self,
        exc_type: object,
        exc_val: object,
        exc_tb: object,
    ) -> None:
        """Exit the async context manager and invoke ``aclose()``."""
        _ = (exc_type, exc_val, exc_tb)
        await self.aclose()

    async def create_table(self) -> None:
        """Create the store table and expiration index if they do not already exist."""
        if self._kind == "async_engine":
            async with self._target.begin() as conn:
                await conn.run_sync(self._create_table_on_conn)
        elif self._kind == "async_sessionmaker":
            async with self._target() as session, session.begin():
                conn = await session.connection()
                await conn.run_sync(self._create_table_on_conn)
        elif self._kind == "sync_engine":
            await anyio.to_thread.run_sync(self._create_table_sync_engine)
        else:
            await anyio.to_thread.run_sync(self._create_table_sync_session)
        self._table_ensured = True

    async def drop_table(self) -> None:
        """Drop the store table and its expiration index if they exist."""
        if self._kind == "async_engine":
            async with self._target.begin() as conn:
                await conn.run_sync(self._drop_table_on_conn)
        elif self._kind == "async_sessionmaker":
            async with self._target() as session, session.begin():
                conn = await session.connection()
                await conn.run_sync(self._drop_table_on_conn)
        elif self._kind == "sync_engine":
            await anyio.to_thread.run_sync(self._drop_table_sync_engine)
        else:
            await anyio.to_thread.run_sync(self._drop_table_sync_session)
        self._table_ensured = False

    async def get(self, key: str, renew_for: int | timedelta | None = None) -> bytes | None:
        """Retrieve value bytes for an unexpired key, optionally extending its expiration timestamp."""
        await self._ensure_table()
        if self._kind == "async_engine":
            if renew_for is not None:
                async with self._target.begin() as conn:
                    return await self._get_async_exec(conn, key, renew_for, conn.dialect.name)
            async with self._target.connect() as conn:
                return await self._get_async_exec(conn, key, None, conn.dialect.name)
        if self._kind == "async_sessionmaker":
            async with self._target() as session, session.begin():
                dialect = self._dialect_name or (await session.connection()).dialect.name
                return await self._get_async_exec(session, key, renew_for, dialect)
        return await anyio.to_thread.run_sync(self._get_sync, key, renew_for)

    async def set(self, key: str, value: str | bytes, expires_in: int | timedelta | None = None) -> None:
        """Insert or update a key-value entry with optional TTL expiration."""
        await self._ensure_table()
        payload = _value_to_bytes(value)
        expires_at = _calculate_expires_at(expires_in)
        if self._kind == "async_engine":
            async with self._target.begin() as conn:
                await self._upsert_async(conn, key, payload, expires_at, conn.dialect.name)
            return
        if self._kind == "async_sessionmaker":
            async with self._target() as session, session.begin():
                dialect = self._dialect_name or (await session.connection()).dialect.name
                await self._upsert_async(session, key, payload, expires_at, dialect)
            return
        await anyio.to_thread.run_sync(self._set_sync, key, payload, expires_at)

    async def delete(self, key: str) -> None:
        """Delete the entry associated with ``key`` if present."""
        await self._ensure_table()
        stmt = self._sa.delete(self._table).where(self._table.c.key == key)
        if self._kind == "async_engine":
            async with self._target.begin() as conn:
                await conn.execute(stmt)
            return
        if self._kind == "async_sessionmaker":
            async with self._target() as session, session.begin():
                await session.execute(stmt)
            return
        await anyio.to_thread.run_sync(self._exec_write_sync, stmt)

    async def delete_all(self) -> None:
        """Delete every entry stored in this table."""
        await self._ensure_table()
        stmt = self._sa.delete(self._table)
        if self._kind == "async_engine":
            async with self._target.begin() as conn:
                await conn.execute(stmt)
            return
        if self._kind == "async_sessionmaker":
            async with self._target() as session, session.begin():
                await session.execute(stmt)
            return
        await anyio.to_thread.run_sync(self._exec_write_sync, stmt)

    async def exists(self, key: str) -> bool:
        """Return True when ``key`` exists and has not expired."""
        await self._ensure_table()
        if self._kind == "async_engine":
            async with self._target.connect() as conn:
                return await self._exists_async(conn, key, conn.dialect.name)
        if self._kind == "async_sessionmaker":
            async with self._target() as session:
                dialect = self._dialect_name or (await session.connection()).dialect.name
                return await self._exists_async(session, key, dialect)
        return await anyio.to_thread.run_sync(self._exists_sync, key)

    async def expires_in(self, key: str) -> int | None:
        """Return remaining lifetime in whole seconds (>= 0), or None when absent, expired, or permanent."""
        await self._ensure_table()
        if self._kind == "async_engine":
            async with self._target.connect() as conn:
                return await self._expires_in_async(conn, key, conn.dialect.name)
        if self._kind == "async_sessionmaker":
            async with self._target() as session:
                dialect = self._dialect_name or (await session.connection()).dialect.name
                return await self._expires_in_async(session, key, dialect)
        return await anyio.to_thread.run_sync(self._expires_in_sync, key)

    async def delete_expired(self) -> int:
        """Delete all expired rows and return the number of rows removed."""
        await self._ensure_table()
        now = datetime.now(UTC)
        if self._kind == "async_engine":
            async with self._target.begin() as conn:
                stmt = self._delete_expired_stmt(now, conn.dialect.name)
                result = await conn.execute(stmt)
                return _normalize_rowcount(result.rowcount)
        if self._kind == "async_sessionmaker":
            async with self._target() as session, session.begin():
                dialect = self._dialect_name or (await session.connection()).dialect.name
                stmt = self._delete_expired_stmt(now, dialect)
                result = await session.execute(stmt)
                return _normalize_rowcount(result.rowcount)
        return await anyio.to_thread.run_sync(self._delete_expired_sync, now)

    async def aclose(self) -> None:
        """No-op close hook because the caller owns the underlying engine or sessionmaker lifecycle."""

    async def close(self) -> None:
        """Alias for ``aclose()``."""
        await self.aclose()

    async def _ensure_table(self) -> None:
        if not self._auto_create or self._table_ensured:
            return
        if self._ensure_lock is None:
            self._ensure_lock = anyio.Lock()
        async with self._ensure_lock:
            if not self._table_ensured:
                await self.create_table()

    def _create_table_on_conn(self, sync_conn: Any) -> None:
        self._metadata.create_all(sync_conn, tables=[self._table], checkfirst=True)

    def _drop_table_on_conn(self, sync_conn: Any) -> None:
        self._metadata.drop_all(sync_conn, tables=[self._table], checkfirst=True)

    def _create_table_sync_engine(self) -> None:
        with self._target.begin() as conn:
            self._create_table_on_conn(conn)

    def _create_table_sync_session(self) -> None:
        with self._target() as session, session.begin():
            self._create_table_on_conn(session.connection())

    def _drop_table_sync_engine(self) -> None:
        with self._target.begin() as conn:
            self._drop_table_on_conn(conn)

    def _drop_table_sync_session(self) -> None:
        with self._target() as session, session.begin():
            self._drop_table_on_conn(session.connection())

    def _live_filter(self, now_bound: datetime) -> Any:
        return self._sa.or_(self._table.c.expires_at.is_(None), self._table.c.expires_at > now_bound)

    def _delete_expired_stmt(self, now: datetime, dialect: str) -> Any:
        now_bound = _bind_timestamp(now, dialect)
        return self._sa.delete(self._table).where(
            self._table.c.expires_at.is_not(None),
            self._table.c.expires_at <= now_bound,
        )

    def _build_upsert_stmt(
        self,
        key: str,
        payload: bytes,
        expires_at: datetime | None,
        dialect: str,
    ) -> Any | None:
        bound_exp = _bind_timestamp(expires_at, dialect) if expires_at is not None else None
        normalized = dialect.lower()
        if normalized in {"postgresql", "postgres", "spangres"}:
            pg_mod = ensure_module("sqlalchemy.dialects.postgresql", package="sqlalchemy", install_package="sqlalchemy")
            stmt = pg_mod.insert(self._table).values(key=key, value=payload, expires_at=bound_exp)
            return stmt.on_conflict_do_update(
                index_elements=[self._table.c.key],
                set_={"value": stmt.excluded.value, "expires_at": stmt.excluded.expires_at},
            )
        if normalized == "sqlite":
            sqlite_mod = ensure_module("sqlalchemy.dialects.sqlite", package="sqlalchemy", install_package="sqlalchemy")
            stmt = sqlite_mod.insert(self._table).values(key=key, value=payload, expires_at=bound_exp)
            return stmt.on_conflict_do_update(
                index_elements=[self._table.c.key],
                set_={"value": stmt.excluded.value, "expires_at": stmt.excluded.expires_at},
            )
        if normalized in {"mysql", "mariadb"}:
            mysql_mod = ensure_module("sqlalchemy.dialects.mysql", package="sqlalchemy", install_package="sqlalchemy")
            stmt = mysql_mod.insert(self._table).values(key=key, value=payload, expires_at=bound_exp)
            return stmt.on_duplicate_key_update(
                value=stmt.inserted.value,
                expires_at=stmt.inserted.expires_at,
            )
        return None

    async def _upsert_async(
        self,
        executor: Any,
        key: str,
        payload: bytes,
        expires_at: datetime | None,
        dialect: str,
    ) -> None:
        upsert_stmt = self._build_upsert_stmt(key, payload, expires_at, dialect)
        if upsert_stmt is not None:
            await executor.execute(upsert_stmt)
            return
        bound_exp = _bind_timestamp(expires_at, dialect) if expires_at is not None else None
        upd = self._sa.update(self._table).where(self._table.c.key == key).values(value=payload, expires_at=bound_exp)
        res = await executor.execute(upd)
        if _normalize_rowcount(res.rowcount) > 0:
            return
        ins = self._sa.insert(self._table).values(key=key, value=payload, expires_at=bound_exp)
        try:
            await executor.execute(ins)
        except self._sa_exc.IntegrityError:
            await executor.execute(upd)

    def _upsert_sync(
        self,
        executor: Any,
        key: str,
        payload: bytes,
        expires_at: datetime | None,
        dialect: str,
    ) -> None:
        upsert_stmt = self._build_upsert_stmt(key, payload, expires_at, dialect)
        if upsert_stmt is not None:
            executor.execute(upsert_stmt)
            return
        bound_exp = _bind_timestamp(expires_at, dialect) if expires_at is not None else None
        upd = self._sa.update(self._table).where(self._table.c.key == key).values(value=payload, expires_at=bound_exp)
        res = executor.execute(upd)
        if _normalize_rowcount(res.rowcount) > 0:
            return
        ins = self._sa.insert(self._table).values(key=key, value=payload, expires_at=bound_exp)
        try:
            executor.execute(ins)
        except self._sa_exc.IntegrityError:
            executor.execute(upd)

    async def _get_async_exec(
        self,
        executor: Any,
        key: str,
        renew_for: int | timedelta | None,
        dialect: str,
    ) -> bytes | None:
        now = datetime.now(UTC)
        now_bound = _bind_timestamp(now, dialect)
        stmt = self._sa.select(self._table.c.value, self._table.c.expires_at).where(
            self._table.c.key == key,
            self._live_filter(now_bound),
        )
        row = (await executor.execute(stmt)).first()
        if row is None:
            return None
        expires_dt = _ensure_utc(row[1])
        if expires_dt is not None and expires_dt <= now:
            return None
        if renew_for is not None:
            new_exp = _calculate_expires_at(renew_for, now)
            bound_new_exp = _bind_timestamp(new_exp, dialect) if new_exp is not None else None
            upd = (
                self._sa.update(self._table)
                .where(self._table.c.key == key, self._live_filter(now_bound))
                .values(expires_at=bound_new_exp)
            )
            await executor.execute(upd)
        return _coerce_bytes(row[0])

    def _get_sync_exec(
        self,
        executor: Any,
        key: str,
        renew_for: int | timedelta | None,
        dialect: str,
    ) -> bytes | None:
        now = datetime.now(UTC)
        now_bound = _bind_timestamp(now, dialect)
        stmt = self._sa.select(self._table.c.value, self._table.c.expires_at).where(
            self._table.c.key == key,
            self._live_filter(now_bound),
        )
        row = executor.execute(stmt).first()
        if row is None:
            return None
        expires_dt = _ensure_utc(row[1])
        if expires_dt is not None and expires_dt <= now:
            return None
        if renew_for is not None:
            new_exp = _calculate_expires_at(renew_for, now)
            bound_new_exp = _bind_timestamp(new_exp, dialect) if new_exp is not None else None
            upd = (
                self._sa.update(self._table)
                .where(self._table.c.key == key, self._live_filter(now_bound))
                .values(expires_at=bound_new_exp)
            )
            executor.execute(upd)
        return _coerce_bytes(row[0])

    async def _exists_async(self, executor: Any, key: str, dialect: str) -> bool:
        now = datetime.now(UTC)
        now_bound = _bind_timestamp(now, dialect)
        stmt = self._sa.select(self._table.c.expires_at).where(
            self._table.c.key == key,
            self._live_filter(now_bound),
        )
        row = (await executor.execute(stmt)).first()
        if row is None:
            return False
        expires_dt = _ensure_utc(row[0])
        return expires_dt is None or expires_dt > now

    async def _expires_in_async(self, executor: Any, key: str, dialect: str) -> int | None:
        now = datetime.now(UTC)
        now_bound = _bind_timestamp(now, dialect)
        stmt = self._sa.select(self._table.c.expires_at).where(
            self._table.c.key == key,
            self._live_filter(now_bound),
        )
        row = (await executor.execute(stmt)).first()
        if row is None:
            return None
        expires_dt = _ensure_utc(row[0])
        if expires_dt is None:
            return None
        remaining = (expires_dt - datetime.now(UTC)).total_seconds()
        if remaining <= 0:
            return None
        return int(remaining)

    def _get_sync(self, key: str, renew_for: int | timedelta | None) -> bytes | None:
        if self._kind == "sync_engine":
            if renew_for is not None:
                with self._target.begin() as conn:
                    return self._get_sync_exec(conn, key, renew_for, conn.dialect.name)
            with self._target.connect() as conn:
                return self._get_sync_exec(conn, key, None, conn.dialect.name)
        with self._target() as session, session.begin():
            dialect = self._dialect_name or session.connection().dialect.name
            return self._get_sync_exec(session, key, renew_for, dialect)

    def _set_sync(self, key: str, payload: bytes, expires_at: datetime | None) -> None:
        if self._kind == "sync_engine":
            with self._target.begin() as conn:
                self._upsert_sync(conn, key, payload, expires_at, conn.dialect.name)
            return
        with self._target() as session, session.begin():
            dialect = self._dialect_name or session.connection().dialect.name
            self._upsert_sync(session, key, payload, expires_at, dialect)

    def _exec_write_sync(self, stmt: Any) -> None:
        if self._kind == "sync_engine":
            with self._target.begin() as conn:
                conn.execute(stmt)
            return
        with self._target() as session, session.begin():
            session.execute(stmt)

    def _exists_sync(self, key: str) -> bool:
        now = datetime.now(UTC)
        if self._kind == "sync_engine":
            with self._target.connect() as conn:
                now_bound = _bind_timestamp(now, conn.dialect.name)
                stmt = self._sa.select(self._table.c.expires_at).where(
                    self._table.c.key == key,
                    self._live_filter(now_bound),
                )
                row = conn.execute(stmt).first()
        else:
            with self._target() as session:
                dialect = self._dialect_name or session.connection().dialect.name
                now_bound = _bind_timestamp(now, dialect)
                stmt = self._sa.select(self._table.c.expires_at).where(
                    self._table.c.key == key,
                    self._live_filter(now_bound),
                )
                row = session.execute(stmt).first()
        if row is None:
            return False
        expires_dt = _ensure_utc(row[0])
        return expires_dt is None or expires_dt > now

    def _expires_in_sync(self, key: str) -> int | None:
        now = datetime.now(UTC)
        if self._kind == "sync_engine":
            with self._target.connect() as conn:
                now_bound = _bind_timestamp(now, conn.dialect.name)
                stmt = self._sa.select(self._table.c.expires_at).where(
                    self._table.c.key == key,
                    self._live_filter(now_bound),
                )
                row = conn.execute(stmt).first()
        else:
            with self._target() as session:
                dialect = self._dialect_name or session.connection().dialect.name
                now_bound = _bind_timestamp(now, dialect)
                stmt = self._sa.select(self._table.c.expires_at).where(
                    self._table.c.key == key,
                    self._live_filter(now_bound),
                )
                row = session.execute(stmt).first()
        if row is None:
            return None
        expires_dt = _ensure_utc(row[0])
        if expires_dt is None:
            return None
        remaining = (expires_dt - datetime.now(UTC)).total_seconds()
        if remaining <= 0:
            return None
        return int(remaining)

    def _delete_expired_sync(self, now: datetime) -> int:
        if self._kind == "sync_engine":
            with self._target.begin() as conn:
                stmt = self._delete_expired_stmt(now, conn.dialect.name)
                result = conn.execute(stmt)
                return _normalize_rowcount(result.rowcount)
        with self._target() as session, session.begin():
            dialect = self._dialect_name or session.connection().dialect.name
            stmt = self._delete_expired_stmt(now, dialect)
            result = session.execute(stmt)
            return _normalize_rowcount(result.rowcount)


_LITESTAR_REGISTERED = False


def _parse_table_and_schema(table_name: str, schema: str | None) -> tuple[str | None, str]:
    """Validate table and schema identifiers, splitting dot-qualified names when schema is omitted."""
    if schema is not None:
        validated_schema = validate_identifier(schema, "schema", allow_dots=False, allow_hyphens=False)
        validated_table = validate_identifier(table_name, "table_name", allow_dots=False, allow_hyphens=False)
        return validated_schema, validated_table
    if "." in table_name:
        validated = validate_identifier(table_name, "table_name", allow_dots=True, allow_hyphens=False)
        parts = validated.split(".")
        if len(parts) != 2:
            msg = f"table_name must be 'table' or 'schema.table', got {table_name!r}"
            raise ValueError(msg)
        return parts[0], parts[1]
    return None, validate_identifier(table_name, "table_name", allow_dots=False, allow_hyphens=False)


def _inspect_target(target: Any) -> tuple[_TargetKind, str | None]:
    """Classify an engine or sessionmaker target and extract its dialect name when bound."""
    sa_engine = ensure_module("sqlalchemy.engine", package="sqlalchemy", install_package="sqlalchemy")
    sa_orm = ensure_module("sqlalchemy.orm", package="sqlalchemy", install_package="sqlalchemy")
    sa_asyncio = import_optional("sqlalchemy.ext.asyncio")

    if sa_asyncio is not None:
        if isinstance(target, sa_asyncio.AsyncEngine):
            return "async_engine", str(target.dialect.name)
        if isinstance(target, sa_asyncio.async_sessionmaker):
            bind = target.kw.get("bind")
            dialect = getattr(getattr(bind, "dialect", None), "name", None)
            return "async_sessionmaker", str(dialect) if dialect is not None else None

    if isinstance(target, sa_engine.Engine):
        return "sync_engine", str(target.dialect.name)
    if isinstance(target, sa_orm.sessionmaker):
        bind = target.kw.get("bind")
        dialect = getattr(getattr(bind, "dialect", None), "name", None)
        return "sync_sessionmaker", str(dialect) if dialect is not None else None

    msg = (
        "engine_or_sessionmaker must be a SQLAlchemy Engine, AsyncEngine, "
        f"sessionmaker, or async_sessionmaker, got {type(target).__name__}"
    )
    raise TypeError(msg)


def _calculate_expires_at(
    expires_in: int | timedelta | None,
    now: datetime | None = None,
) -> datetime | None:
    """Compute a UTC expiration timestamp from a duration, returning an expired timestamp for non-positive values."""
    if expires_in is None:
        return None
    base = datetime.now(UTC) if now is None else now
    seconds = expires_in.total_seconds() if isinstance(expires_in, timedelta) else float(expires_in)
    if seconds <= 0:
        return base - timedelta(seconds=1)
    return base + timedelta(seconds=seconds)


def _bind_timestamp(value: datetime, dialect: str) -> datetime:
    """Convert a UTC timestamp into the dialect's expected naive or aware representation."""
    utc_dt = value.astimezone(UTC) if value.tzinfo is not None else value.replace(tzinfo=UTC)
    if dialect.lower() in {"mysql", "mariadb"}:
        return utc_dt.replace(tzinfo=None)
    return utc_dt


def _ensure_utc(value: Any) -> datetime | None:
    """Normalize a database datetime value to timezone-aware UTC."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    text = str(value).strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = f"{text[:-1]}+00:00"
    parsed = datetime.fromisoformat(text)
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def _value_to_bytes(value: str | bytes) -> bytes:
    """Encode string or bytes-like input values to UTF-8 ``bytes``."""
    if isinstance(value, str):
        return value.encode("utf-8")
    return bytes(value)


def _coerce_bytes(value: Any) -> bytes:
    """Coerce a database binary value to ``bytes``."""
    if value is None:
        return b""
    if isinstance(value, bytes):
        return value
    if isinstance(value, (bytearray, memoryview)):
        return bytes(value)
    if isinstance(value, str):
        return value.encode("utf-8")
    return bytes(value)


def _normalize_rowcount(rowcount: Any) -> int:
    """Convert a SQLAlchemy cursor rowcount to a non-negative integer."""
    if rowcount is None or rowcount < 0:
        return 0
    return int(rowcount)


def _register_with_litestar() -> None:
    """Register ``SQLAlchemyStore`` with ``litestar.stores.base.Store`` only when Litestar is already loaded."""
    global _LITESTAR_REGISTERED
    if _LITESTAR_REGISTERED or "litestar" not in sys.modules:
        return
    base_mod = import_optional("litestar.stores.base")
    if base_mod is not None:
        register_fn = getattr(base_mod.Store, "register", None)
        if callable(register_fn):
            register_fn(SQLAlchemyStore)
            _LITESTAR_REGISTERED = True


_register_with_litestar()
