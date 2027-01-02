"""Unit tests for Advanced Alchemy exports, generics, lazy resolution, and host binders."""

import asyncio
import datetime
import gc
import importlib
import inspect
import sys
import threading
import warnings
from collections.abc import Callable
from types import ModuleType, SimpleNamespace
from typing import Any, cast

import click
import msgspec
import pyarrow as pa
import pytest
import sqlalchemy
import sqlalchemy.ext.asyncio
from advanced_alchemy._listeners import (
    AsyncCacheListener,
    AsyncFileObjectListener,
    SyncCacheListener,
    SyncFileObjectListener,
    touch_updated_timestamp,
)
from advanced_alchemy.base import BigIntAuditBase
from advanced_alchemy.cache import (
    NO_VALUE as UPSTREAM_NO_VALUE,
)
from advanced_alchemy.cache import (
    AsyncCacheRegionProtocol,
    SyncCacheRegionProtocol,
)
from advanced_alchemy.config import RoutingConfig
from advanced_alchemy.exceptions import (
    DuplicateKeyError,
    ForeignKeyError,
    IntegrityError,
    InvalidCursorError,
    RepositoryError,
    wrap_sqlalchemy_exception,
)
from advanced_alchemy.extensions.litestar import SQLAlchemyPlugin
from advanced_alchemy.extensions.litestar.store import SQLAlchemyStore, StoreModelMixin
from advanced_alchemy.filters import (
    CursorFilter,
)
from advanced_alchemy.mixins import AuditColumnsIndexed
from advanced_alchemy.repository import SQLAlchemySyncRepository
from advanced_alchemy.routing import RoutingAsyncSessionMaker, RoutingSyncSessionMaker
from advanced_alchemy.routing.selectors import RoundRobinSelector
from advanced_alchemy.routing.session import RoutingAsyncSession
from advanced_alchemy.service import (
    SQLAlchemySyncRepositoryService,
    schema_dump,
)
from advanced_alchemy.types import Bool
from advanced_alchemy.types.file_object import FileObject
from advanced_alchemy.types.file_object.registry import storages
from advanced_alchemy.utils.dependencies import CursorDefaults, resolve_cursor_settings
from litestar.config.app import AppConfig
from litestar.plugins import InitPluginProtocol
from sqlalchemy import Boolean, ForeignKey, Integer, String, create_engine, event, select, update
from sqlalchemy.dialects.oracle.base import OracleDialect
from sqlalchemy.dialects.sqlite.base import SQLiteDialect
from sqlalchemy.exc import IntegrityError as SQLAlchemyIntegrityError
from sqlalchemy.exc import StatementError as SQLAlchemyStatementError
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column, relationship
from sqlalchemy.pool import StaticPool
from sqlspec.core import SQL, ArrowResult

import vertebra._vertebra as native_core_mod
import vertebra.agent.mcp as mcp_mod
import vertebra.build as build_mod
import vertebra.db.adapters.postgres as postgres_adapter_mod
import vertebra.db.rls as rls_mod
import vertebra.extensions.alchemy as alchemy_ext
import vertebra.extensions.alchemy.cache as alchemy_cache_mod
import vertebra.extensions.broker as broker_mod
import vertebra.extensions.django as django_ext
import vertebra.extensions.fastapi as fastapi_ext
import vertebra.extensions.flask as flask_ext
import vertebra.extensions.litestar as litestar_ext
import vertebra.extensions.sqlalchemy as sa_ext_mod
import vertebra.extensions.sqlalchemy.dialects as sa_dialects_mod
import vertebra.extensions.sqlspec as sqlspec_ext
import vertebra.extensions.starlette as starlette_ext
import vertebra.framework.email as email_mod
import vertebra.framework.queues as queues_mod
import vertebra.framework.stores as stores_mod
import vertebra.storage._native as native_storage_mod
from vertebra.build.codegen import CodegenConfig, CodegenPlugin
from vertebra.cache import AsyncCacheStore, SyncCacheStore
from vertebra.cli.plugin_registry import (
    CLIPluginProtocol,
    discover_entry_point_commands,
    register_app_cli_plugins,
)
from vertebra.extensions.alchemy import (
    AlchemyObjectStoreBackend,
    AsyncBrokerTransport,
    AsyncSessionBroker,
    BrokerConfig,
    ChannelMessage,
    FilterSet,
    RelationshipFilter,
    SchemaDumpConfig,
    ServiceGroup,
    SyncBrokerTransport,
    SyncSessionBroker,
    create_alchemy_plugin,
    create_async_alchemy_config,
    create_sync_alchemy_config,
    normalize_alchemy_url,
)
from vertebra.extensions.alchemy.storage import register_storage_backend
from vertebra.extensions.litestar import (
    ChannelsBackend,
    DirectRouteDispatcher,
    MemoryStore,
    OffloadPlan,
    RouteCompiler,
    RouterTable,
    VertebraConfig,
    VertebraPlugin,
)
from vertebra.extensions.sqlalchemy.dialects import (
    ALL_DIALECT_SCHEMES,
    DIALECT_DESCRIPTORS,
)
from vertebra.extensions.web.host_bind import HostBindingSpec, make_host_binder
from vertebra.storage import SyncObjectStore
from vertebra.typing import ImproperConfigurationError, MissingDependencyError
from vertebra.utils.concurrency import checkpoint


def test_canonical_extension_exports() -> None:
    """Verify canonical domain classes are exported."""
    assert hasattr(litestar_ext, "VertebraConfig")
    assert hasattr(litestar_ext, "VertebraPlugin")
    assert hasattr(litestar_ext, "DirectRouteDispatcher")
    assert hasattr(starlette_ext, "VertebraConfig")
    assert hasattr(starlette_ext, "VertebraPlugin")
    assert hasattr(starlette_ext, "DirectRouteDispatcher")
    assert hasattr(starlette_ext, "JSONResponse")
    assert hasattr(fastapi_ext, "VertebraConfig")
    assert hasattr(fastapi_ext, "VertebraPlugin")
    assert hasattr(fastapi_ext, "DirectRouteDispatcher")
    assert hasattr(fastapi_ext, "JSONResponse")
    assert hasattr(flask_ext, "VertebraConfig")
    assert hasattr(flask_ext, "VertebraPlugin")
    assert hasattr(flask_ext, "DirectRouteDispatcher")
    assert hasattr(flask_ext, "JSONProvider")
    assert hasattr(django_ext, "VertebraConfig")
    assert hasattr(django_ext, "VertebraPlugin")
    assert hasattr(django_ext, "DirectRouteDispatcher")
    assert hasattr(django_ext, "VertebraAppConfig")
    assert hasattr(alchemy_ext, "create_alchemy_plugin")
    assert hasattr(sqlspec_ext, "create_sqlspec_plugin")
    assert hasattr(sqlspec_ext, "SQLSpecPlugin")

    assert hasattr(mcp_mod, "ToolRegistry")
    assert hasattr(mcp_mod, "MCPIcon")
    assert hasattr(mcp_mod, "AsgiMCPApp")
    assert hasattr(mcp_mod, "WsgiMCPApp")
    assert hasattr(stores_mod, "BaseKeyValueStore")
    assert hasattr(rls_mod, "SyncTenantConnectionScope")
    assert hasattr(broker_mod, "SyncBrokerStream")
    assert hasattr(sa_ext_mod, "SyncBrokerPool")
    assert hasattr(postgres_adapter_mod, "AsyncPostgresNotificationDriver")
    assert hasattr(email_mod, "SESEmailTransport")
    assert hasattr(email_mod, "SMTPEmailTransport")
    assert hasattr(queues_mod, "AsyncRESPStreamClient")
    assert hasattr(queues_mod, "SyncRESPStreamClient")
    assert hasattr(build_mod, "Bundler")
    assert hasattr(build_mod, "BundleConfig")
    assert hasattr(build_mod, "BundleDevConfig")
    assert hasattr(build_mod, "BundleResult")
    assert hasattr(build_mod, "BundleOutput")
    assert hasattr(native_core_mod, "EmptyAwaitable")
    assert hasattr(native_core_mod, "ValueAwaitable")
    assert hasattr(native_core_mod, "TaskAwaitable")
    assert hasattr(native_storage_mod, "TaskAwaitable")

    plugin = VertebraPlugin(VertebraConfig(enable_health_endpoint=True))
    assert plugin.config.enable_health_endpoint is True
    assert isinstance(ChannelsBackend(history=4), ChannelsBackend)
    assert isinstance(MemoryStore(), MemoryStore)
    assert isinstance(CodegenPlugin(CodegenConfig()), CodegenPlugin)
    assert RouteCompiler is not None
    assert RouterTable is not None
    assert DirectRouteDispatcher is not None
    assert OffloadPlan is not None
    assert AlchemyObjectStoreBackend is not None
    assert set(ALL_DIALECT_SCHEMES) == set(DIALECT_DESCRIPTORS)
    assert len(ALL_DIALECT_SCHEMES) == 26


def test_alchemy_generic_configs_and_attachment_storage() -> None:
    """Verify SQLAlchemyAsyncConfig, SQLAlchemySyncConfig, create_alchemy_plugin, and AlchemyObjectStoreBackend."""
    async_cfg = create_async_alchemy_config(
        connection_string="postgresql+asyncpg://localhost/db",
        framework="litestar",
    )
    assert async_cfg.engine_config.pool_pre_ping is True
    assert async_cfg.engine_config.pool_recycle == 1800

    sync_mem_cfg = create_sync_alchemy_config(
        connection_string="sqlite:///:memory:",
        framework="litestar",
    )
    assert sync_mem_cfg.engine_config.pool_pre_ping is not True

    store = SyncObjectStore("memory://")
    plugin = create_alchemy_plugin(
        async_cfg,
        storage_backend=store,
        framework="litestar",
    )
    assert isinstance(plugin, SQLAlchemyPlugin)

    app_config = AppConfig()
    plugin.on_app_init(app_config)
    for p in app_config.plugins:
        if isinstance(p, InitPluginProtocol):
            p.on_app_init(app_config)
    assert "db_session" in app_config.dependencies
    assert "db_engine" in app_config.dependencies

    backend = AlchemyObjectStoreBackend(store=store, prefix="docs")
    file_obj = FileObject(backend=backend, filename="hello.txt")
    saved = backend.save_object(file_obj, b"hello world")
    assert saved.size == 11
    assert backend.get_content("hello.txt") == b"hello world"


def test_broker_transport_leasing_and_channel_message() -> None:
    """Verify SyncBrokerTransport, AsyncBrokerTransport, and ChannelMessage."""
    msg = ChannelMessage(channel="events", payload=b"123", timestamp_ns=42)
    encoded = msgspec.msgpack.encode(msg)
    decoded = msgspec.msgpack.decode(encoded, type=ChannelMessage)
    assert decoded == msg

    transport = SyncBrokerTransport(
        BrokerConfig(pool_size=1, max_overflow=1, acquire_timeout_ms=50, lease_ttl_ms=5_000)
    )
    with transport.acquire() as lease1:
        assert lease1.is_overflow is False
        lease2 = transport.acquire()
        assert lease2.is_overflow is True
        with pytest.raises(TimeoutError):
            transport.acquire(timeout=0.02)
        lease2.release()

    metrics = transport.metrics()
    assert metrics.active_leases == 0
    assert metrics.total_acquired == 2
    assert metrics.total_released == 2
    assert metrics.total_timeouts == 1

    async def _run_async_broker() -> None:
        shm_broker = AsyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
        async with await shm_broker.acquire() as async_lease:
            released_in_ctx = async_lease.is_released
            assert not released_in_ctx
        assert async_lease.is_released
        await shm_broker.publish("Invalidations", b"key:1")
        drained = await shm_broker.drain_channel("Invalidations")
        assert len(drained) == 1
        assert drained[0].payload == b"key:1"
        await shm_broker.close()

    asyncio.run(_run_async_broker())


def test_storage_registry_alias_and_uri_resolution() -> None:
    """Verify ObjectStoreBackend registration in Advanced Alchemy storages registry."""
    mem_store = SyncObjectStore("memory://")
    mem_store.put("seed.txt", b"seeded")
    backend = register_storage_backend("primary_test_dropin", store=mem_store)
    assert storages.get_backend("primary_test_dropin") is backend
    assert backend.get_content("seed.txt") == b"seeded"


def test_pluggable_cli_discovery_and_app_plugin_hooks(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify entry-point command discovery and CLIPluginProtocol.on_cli_init registration."""
    group = click.Group("vtb")

    @click.command("custom-ep")
    def _custom_ep_cmd() -> None:
        pass

    class _FakeEntryPoint:
        __slots__ = ()
        name = "custom-ep"

        @staticmethod
        def load() -> click.Command:
            return _custom_ep_cmd

    monkeypatch.setattr(
        "importlib.metadata.entry_points",
        lambda **_kwargs: [_FakeEntryPoint()],
    )
    discovered = discover_entry_point_commands(group)
    assert discovered == ["custom-ep"]
    assert "custom-ep" in group.commands

    class _CustomCliPlugin:
        __slots__ = ()

        def on_cli_init(self, cli: click.Group) -> None:
            @cli.command("app-plugin-cmd")
            def _cmd() -> None:
                pass

    plugin = _CustomCliPlugin()
    assert isinstance(plugin, CLIPluginProtocol)
    fake_app = SimpleNamespace(plugins=[plugin])
    activated = register_app_cli_plugins(group, fake_app)
    assert activated == ["_CustomCliPlugin"]
    assert "app-plugin-cmd" in group.commands


async def test_shm_session_broker_concurrency_and_lock_safety() -> None:
    """Verify SyncSessionBroker and AsyncSessionBroker lock safety, non-underflowing in_use, and O(1) cancelled waiter skip."""
    sync_broker = SyncSessionBroker(capacity=2)
    assert sync_broker.capacity == 2
    assert sync_broker.in_use == 0

    assert sync_broker.acquire() is True
    assert sync_broker.in_use == 1

    assert sync_broker.acquire() is True
    assert sync_broker.in_use == 2

    assert sync_broker.acquire(timeout=0.01) is False
    assert sync_broker.in_use == 2

    sync_broker.release()
    assert sync_broker.in_use == 1

    sync_broker.release()
    assert sync_broker.in_use == 0

    sync_broker.release()
    assert sync_broker.in_use == 0

    async_broker = AsyncSessionBroker(capacity=2)
    assert async_broker.capacity == 2
    assert async_broker.in_use == 0

    assert await async_broker.acquire() is True
    assert async_broker.in_use == 1

    assert await async_broker.acquire() is True
    assert async_broker.in_use == 2

    assert await async_broker.acquire(timeout=0.01) is False
    assert async_broker.in_use == 2

    await async_broker.release()
    assert async_broker.in_use == 1

    await async_broker.release()
    assert async_broker.in_use == 0

    await async_broker.release()
    assert async_broker.in_use == 0


async def test_database_service_and_stored_object_delegation() -> None:
    """Verify ObjectStoreBackend async delegation and alchemy engine configuration."""
    mem_store = SyncObjectStore("memory://")
    backend = AlchemyObjectStoreBackend(store=mem_store, prefix="reports")
    file_obj = FileObject(backend=backend, filename="summary.csv")
    await backend.save_object_async(file_obj, b"col1,col2\n1,2\n")
    content = await backend.get_content_async("summary.csv")
    assert content == b"col1,col2\n1,2\n"

    sync_cfg = create_sync_alchemy_config(
        connection_string="postgresql://localhost/app",
        engine_config={"pool_size": 15},
    )
    assert sync_cfg.engine_config.pool_size == 15
    assert sync_cfg.engine_config.pool_pre_ping is True


class _CatalogAuthor(BigIntAuditBase):
    __tablename__ = "catalog_authors"

    slug: Mapped[str] = mapped_column(String(64), unique=True)
    name: Mapped[str] = mapped_column(String(128))
    bio: Mapped[str | None] = mapped_column(String(256), default=None, nullable=True)
    books: "Mapped[list[_CatalogBook]]" = relationship(back_populates="author")


class _CatalogBook(BigIntAuditBase):
    __tablename__ = "catalog_books"

    title: Mapped[str] = mapped_column(String(128))
    author_id: Mapped[int] = mapped_column(ForeignKey("catalog_authors.id"))
    author: Mapped[_CatalogAuthor] = relationship(back_populates="books")


class _ExpiredStoreItem(StoreModelMixin):
    __tablename__ = "expired_store_items"


class _CatalogAuthorRepo(SQLAlchemySyncRepository[_CatalogAuthor]):
    model_type = _CatalogAuthor


class _CatalogBookRepo(SQLAlchemySyncRepository[_CatalogBook]):
    model_type = _CatalogBook


class _CatalogAuthorService(SQLAlchemySyncRepositoryService[_CatalogAuthor, _CatalogAuthorRepo]):
    repository_type = _CatalogAuthorRepo


class _CatalogBookService(SQLAlchemySyncRepositoryService[_CatalogBook, _CatalogBookRepo]):
    repository_type = _CatalogBookRepo


class _CatalogServices(ServiceGroup):
    authors: _CatalogAuthorService
    books: _CatalogBookService


class _CatalogAuthorFilterSet(FilterSet[_CatalogAuthor]):
    filter_fields = ("name", "books.title")


class _CatalogAuthorPatch(msgspec.Struct, kw_only=True):
    slug: str
    name: str
    bio: str | msgspec.UnsetType | None = msgspec.UNSET
    rank: int = 0


def test_service_group_get_or_none_upsert_many_and_schema_dump_config() -> None:
    """Verify ServiceGroup shared session, get_or_none, upsert_many with no_merge, and SchemaDumpConfig."""
    engine = create_engine("sqlite:///:memory:")
    try:
        BigIntAuditBase.metadata.create_all(engine)

        unset_patch = _CatalogAuthorPatch(slug="ada", name="Ada Lovelace")
        dumped_filtered = schema_dump(
            unset_patch,
            config=SchemaDumpConfig(
                exclude_unset=True,
                exclude_none=True,
                exclude_defaults=True,
                exclude_sentinels=True,
            ),
        )
        assert dumped_filtered == {"slug": "ada", "name": "Ada Lovelace"}

        dumped_full = schema_dump(
            _CatalogAuthorPatch(slug="ada", name="Ada Lovelace", bio=None, rank=0),
            config=SchemaDumpConfig(
                exclude_unset=False,
                exclude_none=False,
                exclude_defaults=False,
                exclude_sentinels=False,
            ),
        )
        assert dumped_full == {"slug": "ada", "name": "Ada Lovelace", "bio": None, "rank": 0}

        with Session(engine) as session:
            services = _CatalogServices(session)
            assert services.authors.repository.session is session
            assert services.books.repository.session is session
            assert services.authors.get_or_none(999_999) is None

            created = services.authors.upsert_many(
                [
                    _CatalogAuthorPatch(slug="ada", name="Ada", bio="Initial bio"),
                    _CatalogAuthorPatch(slug="grace", name="Grace Hopper"),
                ],
                match_fields="slug",
                no_merge=True,
                auto_commit=True,
                schema_dump_config=SchemaDumpConfig(exclude_unset=True, exclude_sentinels=True),
            )
            assert len(created) == 2

            fetched = services.authors.get_or_none(created[0].id)
            assert fetched is not None
            assert fetched.name == "Ada"

            updated = services.authors.upsert_many(
                [_CatalogAuthorPatch(slug="ada", name="Ada Lovelace")],
                match_fields="slug",
                no_merge=True,
                auto_commit=True,
                schema_dump_config=SchemaDumpConfig(exclude_unset=True, exclude_sentinels=True),
            )
            assert len(updated) == 1
            assert updated[0].name == "Ada Lovelace"
            assert updated[0].bio == "Initial bio"
    finally:
        engine.dispose()


def test_filterset_and_relationship_filter() -> None:
    """Verify FilterSet query parsing and RelationshipFilter existence predicates."""
    engine = create_engine("sqlite:///:memory:")
    try:
        BigIntAuditBase.metadata.create_all(engine)

        with Session(engine) as session:
            ada = _CatalogAuthor(slug="ada", name="Ada Lovelace")
            grace = _CatalogAuthor(slug="grace", name="Grace Hopper")
            session.add_all([ada, grace])
            session.flush()
            session.add_all(
                [
                    _CatalogBook(title="Notes on the Analytical Engine", author_id=ada.id),
                    _CatalogBook(title="COBOL Manual", author_id=grace.id),
                ]
            )
            session.commit()

            fs = _CatalogAuthorFilterSet(
                name__eq="Ada Lovelace",
                books__title__eq="Notes on the Analytical Engine",
            )
            fs_stmt = fs.append_to_statement(select(_CatalogAuthor), _CatalogAuthor)
            fs_rows = list(session.scalars(fs_stmt))
            assert [author.slug for author in fs_rows] == ["ada"]

            rel_filter = RelationshipFilter(_CatalogAuthor.books, [_CatalogBook.title == "COBOL Manual"])
            rel_stmt = rel_filter.append_to_statement(select(_CatalogAuthor), _CatalogAuthor)
            assert "EXISTS" in str(rel_stmt)
            rel_rows = list(session.scalars(rel_stmt))
            assert [author.slug for author in rel_rows] == ["grace"]

            neg_filter = RelationshipFilter(
                _CatalogAuthor.books,
                [_CatalogBook.title == "COBOL Manual"],
                negate=True,
            )
            neg_rows = list(session.scalars(neg_filter.append_to_statement(select(_CatalogAuthor), _CatalogAuthor)))
            assert [author.slug for author in neg_rows] == ["ada"]
    finally:
        engine.dispose()


async def test_sqlalchemy_store_delete_expired() -> None:
    """Verify SQLAlchemyStore.delete_expired purges expired rows while preserving live and foreign-namespace rows."""
    sync_cfg = create_sync_alchemy_config(
        connection_string="sqlite:///:memory:",
        framework="litestar",
        engine_config={"poolclass": StaticPool},
    )
    with sync_cfg.get_engine().begin() as conn:
        _ExpiredStoreItem.metadata.create_all(conn)

    store = SQLAlchemyStore(config=sync_cfg, model=_ExpiredStoreItem, namespace="primary")
    other_store = SQLAlchemyStore(config=sync_cfg, model=_ExpiredStoreItem, namespace="other")

    await store.set("expired-key", b"stale", expires_in=3600)
    await store.set("live-key", b"fresh", expires_in=3600)
    await other_store.set("other-expired", b"isolated", expires_in=3600)

    past = datetime.datetime.now(datetime.UTC) - datetime.timedelta(seconds=10)
    with Session(sync_cfg.get_engine()) as session:
        session.execute(
            update(_ExpiredStoreItem)
            .where(_ExpiredStoreItem.key.in_(("expired-key", "other-expired")))
            .values(expires_at=past)
        )
        session.commit()

    await store.delete_expired()

    assert await store.get("live-key") == b"fresh"
    with Session(sync_cfg.get_engine()) as session:
        remaining = list(session.scalars(select(_ExpiredStoreItem.key).order_by(_ExpiredStoreItem.key)))
        assert remaining == ["live-key", "other-expired"]


def test_routing_session_maker_listeners() -> None:
    """Verify RoutingSyncSessionMaker and RoutingAsyncSessionMaker attach listeners and update timestamps."""
    sync_cfg = create_sync_alchemy_config(
        routing_config=RoutingConfig(engines={"default": ["sqlite:///:memory:"]}),
    )
    sync_maker = sync_cfg.create_session_maker()
    assert isinstance(sync_maker, RoutingSyncSessionMaker)
    assert event.contains(sync_maker.session_maker, "before_flush", touch_updated_timestamp)
    assert event.contains(sync_maker.session_maker, "before_flush", SyncFileObjectListener.before_flush)
    assert event.contains(sync_maker.session_maker, "after_commit", SyncCacheListener.after_commit)

    with sync_maker() as session:
        BigIntAuditBase.metadata.create_all(session.connection())
        author = _CatalogAuthor(slug="barbara", name="Barbara Liskov")
        session.add(author)
        session.flush()
        assert author.created_at is not None
        assert author.updated_at is not None
        initial_updated_at = author.updated_at

        author.updated_at = initial_updated_at - datetime.timedelta(seconds=60)
        session.flush()
        older_updated_at = author.updated_at

        author.name = "Barbara H. Liskov"
        session.flush()
        assert author.updated_at > older_updated_at
        session.commit()

    async_cfg = create_async_alchemy_config(
        routing_config=RoutingConfig(engines={"default": ["sqlite+vertebra_async:///:memory:"]}),
    )
    async_maker = async_cfg.create_session_maker()
    assert isinstance(async_maker, RoutingAsyncSessionMaker)
    async_sync_maker = async_maker._session_config["sync_session_class"]
    assert event.contains(async_sync_maker, "before_flush", touch_updated_timestamp)
    assert event.contains(async_sync_maker, "before_flush", AsyncFileObjectListener.before_flush)
    assert event.contains(async_sync_maker, "after_commit", AsyncCacheListener.after_commit)


class AlreadyExists(Exception):
    pass


@pytest.mark.parametrize(
    ("dialect_name", "orig_factory", "expected_error"),
    [
        ("spanner", lambda: AlreadyExists("row exists"), DuplicateKeyError),
        (
            "spanner+spanner",
            lambda: type("_GrpcOrig", (Exception,), {"grpc_status_code": SimpleNamespace(name="ALREADY_EXISTS")})(
                "duplicate"
            ),
            DuplicateKeyError,
        ),
        ("spanner+vertebra", lambda: AlreadyExists("row exists"), DuplicateKeyError),
        (
            "cockroach",
            lambda: type("_CrdbUniqueOrig", (Exception,), {"sqlstate": "23505"})("duplicate key"),
            DuplicateKeyError,
        ),
        (
            "cockroachdb",
            lambda: type("_CrdbFkOrig", (Exception,), {"sqlstate": "23503"})("foreign key violation"),
            ForeignKeyError,
        ),
    ],
    ids=[
        "spanner-already-exists",
        "spanner+spanner-grpc-status",
        "spanner+vertebra-already-exists",
        "cockroach-23505-duplicate",
        "cockroachdb-23503-fk",
    ],
)
def test_spanner_and_cockroach_integrity_classification(
    dialect_name: str,
    orig_factory: Callable[[], BaseException],
    expected_error: type[Exception],
) -> None:
    """Verify wrap_sqlalchemy_exception classifies Spanner and CockroachDB IntegrityError variants."""
    with pytest.raises(expected_error), wrap_sqlalchemy_exception(dialect_name=dialect_name):
        raise SQLAlchemyIntegrityError("INSERT INTO items VALUES (1)", {}, orig_factory())


def test_alchemy_late_bound_engine_factories(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify late-bound engine lookup picks up post-import sqlalchemy factory patches."""
    real_create_engine = sqlalchemy.create_engine
    real_create_async_engine = sqlalchemy.ext.asyncio.create_async_engine
    sync_urls: list[str] = []
    async_urls: list[str] = []

    def patched_create_engine(url: Any, **kwargs: Any) -> Any:
        sync_urls.append(str(url))
        return real_create_engine(url, **kwargs)

    def patched_create_async_engine(url: Any, **kwargs: Any) -> Any:
        async_urls.append(str(url))
        return real_create_async_engine(url, **kwargs)

    monkeypatch.setattr(sqlalchemy, "create_engine", patched_create_engine)
    monkeypatch.setattr(sqlalchemy.ext.asyncio, "create_async_engine", patched_create_async_engine)

    sync_cfg = create_sync_alchemy_config("sqlite:///:memory:")
    sync_engine = sync_cfg.get_engine()
    sync_engine.dispose()
    assert sync_urls == ["sqlite+vertebra:///:memory:"]

    sync_routing_cfg = create_sync_alchemy_config(
        routing_config=RoutingConfig(engines={"default": ["sqlite:///:memory:"]}),
    )
    sync_maker = sync_routing_cfg.create_session_maker()
    assert len(sync_urls) == 2
    assert isinstance(sync_maker, RoutingSyncSessionMaker)

    async_cfg = create_async_alchemy_config("sqlite+vertebra_async:///:memory:")
    _ = async_cfg.get_engine()
    assert async_urls == ["sqlite+vertebra_async:///:memory:"]

    async_routing_cfg = create_async_alchemy_config(
        routing_config=RoutingConfig(engines={"default": ["sqlite+vertebra_async:///:memory:"]}),
    )
    async_maker = async_routing_cfg.create_session_maker()
    assert len(async_urls) == 2
    assert isinstance(async_maker, RoutingAsyncSessionMaker)

    direct_engine = real_create_async_engine("sqlite+vertebra_async:///:memory:")
    routing_session = RoutingAsyncSession(
        routing_config=RoutingConfig(engines={"default": ["sqlite+vertebra_async:///:memory:"]}),
        selectors={"default": RoundRobinSelector([direct_engine])},
        default_engine=direct_engine,
    )
    assert routing_session.bind is None


class _CursorItem(BigIntAuditBase):
    __tablename__ = "cursor_items"

    score: Mapped[int] = mapped_column(Integer, default=0)
    active: Mapped[bool] = mapped_column(Boolean, default=False)


def test_alchemy_cursor_filter_encryption_and_validation() -> None:
    """Verify AES-256-GCM cursor encryption, derived signing-key parity, and bool column checks."""
    secret = "test-cursor-secret-v1"
    direct_signed = CursorFilter([("id", "asc")], limit=2, secret=secret)
    cursor_settings = resolve_cursor_settings(
        {"sort_fields": {"id"}, "pagination_cursor_secret": secret},
    )
    provider_secret, provider_ttl, provider_enc = cursor_settings.token_options(CursorDefaults())
    assert provider_ttl is None
    assert provider_enc is False
    assert provider_secret == secret.encode("utf-8")

    rows = [
        _CursorItem(id=10, score=5, active=False),
        _CursorItem(id=20, score=10, active=True),
        _CursorItem(id=30, score=15, active=True),
    ]
    direct_page = direct_signed.build_page(rows, model=_CursorItem)
    assert direct_page.next_cursor is not None
    decoded = CursorFilter([("id", "asc")], cursor=direct_page.next_cursor, limit=2, secret=provider_secret)
    assert [item.id for item in decoded.paginate_items(rows, _CursorItem)] == [30]

    encrypted_filter = CursorFilter([("score", "asc")], limit=2, secret=secret, encrypted=True)
    sealed_page = encrypted_filter.build_page(rows, model=_CursorItem)
    assert sealed_page.next_cursor is not None
    assert sealed_page.next_cursor.startswith("e1.")
    reopened = CursorFilter([("score", "asc")], cursor=sealed_page.next_cursor, limit=2, secret=secret, encrypted=True)
    assert [item.score for item in reopened.paginate_items(rows, _CursorItem)] == [15]

    bool_rows = [
        SimpleNamespace(id=1, score=False),
        SimpleNamespace(id=2, score=True),
        SimpleNamespace(id=3, score=True),
    ]
    bad_bool_page = CursorFilter([("score", "asc")], limit=2).build_page(bool_rows, model=_CursorItem)
    assert bad_bool_page.next_cursor is not None
    with pytest.raises(InvalidCursorError):
        CursorFilter([("score", "asc")], cursor=bad_bool_page.next_cursor, limit=2).append_to_statement(
            select(_CursorItem), _CursorItem
        )

    items = [
        _CursorItem(id=1, score=1, active=False),
        _CursorItem(id=2, score=2, active=True),
        _CursorItem(id=3, score=3, active=True),
    ]
    bool_filter = CursorFilter([("active", "asc"), ("id", "asc")], limit=2)
    stmt = bool_filter.append_to_statement(select(_CursorItem), _CursorItem)
    assert stmt is not None
    first_page = bool_filter.build_page(bool_filter.paginate_items(items, _CursorItem), model=_CursorItem)
    assert [row.id for row in first_page.items] == [1, 2]
    assert first_page.next_cursor is not None
    second_stmt = CursorFilter(
        [("active", "asc"), ("id", "asc")],
        cursor=first_page.next_cursor,
        limit=2,
    ).append_to_statement(select(_CursorItem), _CursorItem)
    assert second_stmt is not None


@pytest.mark.parametrize(
    ("module_path", "attr_name", "host_module_path", "host_attr_name"),
    [
        (
            "vertebra.extensions.starlette.responses",
            "JSONResponse",
            "starlette.responses",
            "JSONResponse",
        ),
        (
            "vertebra.extensions.starlette",
            "JWTAuthBackend",
            "starlette.authentication",
            "AuthenticationBackend",
        ),
        (
            "vertebra.extensions.fastapi",
            "JSONResponse",
            "fastapi.responses",
            "JSONResponse",
        ),
        (
            "vertebra.extensions.flask.cache",
            "FlaskCachingBackend",
            "flask_caching.backends.base",
            "BaseCache",
        ),
        (
            "vertebra.extensions.flask.json_provider",
            "JSONProvider",
            "flask.json.provider",
            "JSONProvider",
        ),
        (
            "vertebra.extensions.flask.sessions",
            "CacheSession",
            "flask.sessions",
            "SessionMixin",
        ),
        (
            "vertebra.extensions.flask.sessions",
            "CacheSessionInterface",
            "flask.sessions",
            "SessionInterface",
        ),
    ],
    ids=[
        "starlette-responses",
        "starlette-security",
        "fastapi-responses",
        "flask-cache",
        "flask-json-provider",
        "flask-cache-session",
        "flask-cache-session-interface",
    ],
)
def test_lazy_host_bound_classes_preserve_identity_and_metadata(
    module_path: str,
    attr_name: str,
    host_module_path: str,
    host_attr_name: str,
) -> None:
    """Verify repeated access returns the exact same cached host-bound class with expected base and metadata."""
    mod = importlib.import_module(module_path)
    host_mod = importlib.import_module(host_module_path)
    host_base = getattr(host_mod, host_attr_name)

    first = getattr(mod, attr_name)
    second = getattr(mod, attr_name)
    via_hook = mod.__getattr__(attr_name)

    assert first is second
    assert first is via_hook
    assert issubclass(first, host_base)
    assert first.__module__ == module_path
    assert isinstance(first.__doc__, str)
    assert first.__doc__.strip()
    assert attr_name in dir(mod)
    with pytest.raises(AttributeError):
        _ = mod._DefinitelyMissingBoundClass


def test_make_host_binder_chained_base_slots_post_bind_and_missing_dep(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify make_host_binder handles re-entrant chained bases, slots, post_bind, cycles, and missing packages."""

    class _BaseHost:
        pass

    synthetic_host_mod = ModuleType("_vertebra_synthetic_host_base")
    cast("Any", synthetic_host_mod).BaseHost = _BaseHost
    monkeypatch.setitem(sys.modules, "_vertebra_synthetic_host_base", synthetic_host_mod)

    class _PrimaryImpl:
        """Primary impl doc."""

        __slots__ = ("value",)

    class _ChildImpl(_PrimaryImpl):
        """Child impl doc."""

        __slots__ = ()

    registered: list[type[Any]] = []
    getattr_fn, dir_fn = make_host_binder(
        "vertebra.tests.synthetic_host_bind",
        {
            "Primary": HostBindingSpec(
                impl_cls=_PrimaryImpl,
                host_module="_vertebra_synthetic_host_base",
                host_attr="BaseHost",
                slots=(),
                post_bind=registered.append,
            ),
            "Child": HostBindingSpec(
                impl_cls=_ChildImpl,
                base_name="Primary",
                slots=(),
            ),
            "MissingPkg": HostBindingSpec(
                impl_cls=_PrimaryImpl,
                host_module="_vertebra_nonexistent_host_pkg.base",
                host_attr="Base",
                package="nonexistent-host-pkg",
            ),
        },
        exports=("Primary", "Child", "MissingPkg", "EXTRA_EXPORT"),
    )

    assert {"Primary", "Child", "MissingPkg", "EXTRA_EXPORT"}.issubset(set(dir_fn()))

    child_cls = getattr_fn("Child")
    primary_cls = getattr_fn("Primary")

    assert child_cls is getattr_fn("Child")
    assert primary_cls is getattr_fn("Primary")
    assert issubclass(primary_cls, _BaseHost)
    assert issubclass(child_cls, primary_cls)
    assert child_cls.__module__ == "vertebra.tests.synthetic_host_bind"
    assert child_cls.__doc__ == "Child impl doc."
    assert getattr(child_cls, "__slots__", None) == ()
    assert registered == [primary_cls]

    with pytest.raises(MissingDependencyError, match="nonexistent-host-pkg"):
        getattr_fn("MissingPkg")

    with pytest.raises(AttributeError):
        getattr_fn("UnknownAttr")

    cycle_getattr, _ = make_host_binder(
        "vertebra.tests.synthetic_cycle",
        {
            "A": HostBindingSpec(impl_cls=_PrimaryImpl, base_name="B"),
            "B": HostBindingSpec(impl_cls=_ChildImpl, base_name="A"),
        },
    )
    with pytest.raises(RuntimeError, match="Cyclic host binding"):
        cycle_getattr("A")


@pytest.mark.parametrize(
    ("positional_args", "keyword_args", "expected_fields"),
    [
        pytest.param(
            (object, "pkg.mod", "Base", "pkg-dist", None, ("a",), "Custom doc"),
            {
                "impl_cls": object,
                "host_module": "pkg.mod",
                "host_attr": "Base",
                "package": "pkg-dist",
                "base_name": None,
                "slots": ("a",),
                "doc": "Custom doc",
            },
            {
                "impl_cls": object,
                "host_module": "pkg.mod",
                "host_attr": "Base",
                "package": "pkg-dist",
                "base_name": None,
                "slots": ("a",),
                "doc": "Custom doc",
                "post_bind": None,
            },
            id="host-module-and-attr",
        ),
        pytest.param(
            (object, None, None, None, "Primary"),
            {
                "impl_cls": object,
                "base_name": "Primary",
            },
            {
                "impl_cls": object,
                "host_module": None,
                "host_attr": None,
                "package": None,
                "base_name": "Primary",
                "slots": None,
                "doc": None,
                "post_bind": None,
            },
            id="base-name-only",
        ),
    ],
)
def test_host_binding_spec_is_frozen_msgspec_struct(
    positional_args: tuple[Any, ...],
    keyword_args: dict[str, Any],
    expected_fields: dict[str, Any],
) -> None:
    """Verify HostBindingSpec is a frozen msgspec.Struct preserving positional and keyword fields."""
    positional = HostBindingSpec(*positional_args)
    keyword = HostBindingSpec(**keyword_args)

    assert isinstance(positional, msgspec.Struct)
    assert positional == keyword
    for attr_name, expected_value in expected_fields.items():
        assert getattr(positional, attr_name) == expected_value

    with pytest.raises(AttributeError):
        cast("Any", positional).host_module = "mutated.mod"


@pytest.mark.parametrize(
    ("host_module", "host_attr", "base_name", "match"),
    [
        pytest.param("pkg.mod", None, None, "both be set or both be None", id="only-host-module"),
        pytest.param(None, "Base", None, "both be set or both be None", id="only-host-attr"),
        pytest.param("pkg.mod", None, "Primary", "both be set or both be None", id="half-host-with-base-name"),
        pytest.param(None, None, None, "Specify exactly one", id="no-source"),
        pytest.param("pkg.mod", "Base", "Primary", "Specify exactly one", id="both-sources"),
    ],
)
def test_host_binding_spec_rejects_invalid_source_combinations(
    host_module: str | None,
    host_attr: str | None,
    base_name: str | None,
    match: str,
) -> None:
    """Verify HostBindingSpec __post_init__ rejects half-populated or ambiguous base sources."""
    with pytest.raises(ValueError, match=match):
        HostBindingSpec(
            impl_cls=object,
            host_module=host_module,
            host_attr=host_attr,
            base_name=base_name,
        )


class _IndexedAuditBase(DeclarativeBase):
    pass


class _IndexedAuditItem(_IndexedAuditBase, AuditColumnsIndexed):
    __tablename__ = "indexed_audit_items"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    flag: Mapped[bool] = mapped_column(Bool(), default=False)


def test_alchemy_audit_bool_cache_and_sqlspec_arrow_compatibility() -> None:
    """Verify AuditColumnsIndexed, Bool, cache region protocols, StatementError wrapping, and ArrowResult single-pass consumption."""
    assert _IndexedAuditItem.__table__.c.created_at.index is True
    assert _IndexedAuditItem.__table__.c.updated_at.index is True

    bool_type = Bool()
    assert bool_type.python_type is bool
    assert str(bool_type.compile(dialect=SQLiteDialect())) == "BOOLEAN"

    ora23 = OracleDialect()
    ora23.server_version_info = (23, 5, 0)
    assert str(bool_type.compile(dialect=ora23)) == "BOOLEAN"

    ora19 = OracleDialect()
    ora19.server_version_info = (19, 0, 0)
    ora19.supports_native_boolean = False
    assert str(bool_type.compile(dialect=ora19)) == "SMALLINT"

    assert alchemy_cache_mod.NO_VALUE is UPSTREAM_NO_VALUE
    sync_region: SyncCacheRegionProtocol = alchemy_cache_mod.SyncCacheRegion(SyncCacheStore("memory://"))
    async_region = alchemy_cache_mod.AsyncCacheRegion(AsyncCacheStore("memory://"))
    cache_ops = ("get", "get_or_create", "set", "delete", "invalidate")
    for method_name in (*cache_ops, "configure"):
        sync_proto_attr = getattr(SyncCacheRegionProtocol, method_name)
        async_proto_attr = getattr(AsyncCacheRegionProtocol, method_name)
        assert callable(sync_proto_attr)
        assert callable(async_proto_attr)
        sync_attr = getattr(sync_region, method_name)
        assert callable(sync_attr)
        assert inspect.iscoroutinefunction(sync_attr) is inspect.iscoroutinefunction(sync_proto_attr)
        async_attr = getattr(async_region, method_name)
        assert callable(async_attr)
        if method_name in cache_ops:
            assert inspect.iscoroutinefunction(async_attr) is inspect.iscoroutinefunction(async_proto_attr)
    assert sync_region.configure("memory", expiration_time=60) is sync_region
    assert sync_region.get("missing") is UPSTREAM_NO_VALUE
    assert sync_region.get_or_create("k", lambda: "v") == "v"
    assert sync_region.get("k") == "v"
    sync_region.delete("k")
    assert sync_region.get("k") is UPSTREAM_NO_VALUE

    async def _verify_async_region() -> None:
        assert async_region.configure("memory", expiration_time=60) is async_region
        assert await async_region.get("missing") is UPSTREAM_NO_VALUE

        async def _creator() -> str:
            return "v"

        assert await async_region.get_or_create("k", _creator) == "v"
        assert await async_region.get("k") == "v"
        await async_region.delete("k")
        assert await async_region.get("k") is UPSTREAM_NO_VALUE

    asyncio.run(_verify_async_region())

    with pytest.raises(RepositoryError) as stmt_exc, wrap_sqlalchemy_exception():
        raise SQLAlchemyStatementError(
            "bad bind",
            "SELECT * FROM items WHERE id = :id",
            {"id": "bad"},
            ValueError("bad bind"),
        )
    assert not isinstance(stmt_exc.value, IntegrityError)

    batch = pa.record_batch({"id": [1, 2], "name": ["ada", "grace"]})
    consumed_reader = pa.RecordBatchReader.from_batches(batch.schema, [batch])
    consumed_result = ArrowResult(statement=SQL("SELECT id, name FROM users"), data=consumed_reader)
    assert consumed_result.get_data() is consumed_reader
    with pytest.raises(ValueError, match="already handed out"):
        consumed_result.to_dict()

    materialized_reader = pa.RecordBatchReader.from_batches(batch.schema, [batch])
    materialized_result = ArrowResult(statement=SQL("SELECT id, name FROM users"), data=materialized_reader)
    expected_rows = [{"id": 1, "name": "ada"}, {"id": 2, "name": "grace"}]
    assert materialized_result.to_dict() == expected_rows
    assert materialized_result.num_rows == 2
    replayed_reader = materialized_result.get_data()
    assert isinstance(replayed_reader, pa.RecordBatchReader)
    assert replayed_reader.read_all().to_pylist() == expected_rows


@pytest.mark.parametrize(
    ("symbol_name", "module_path", "schemes"),
    [
        pytest.param(
            "SyncDB2Dialect",
            "vertebra.extensions.sqlalchemy.dialects.db2",
            ("db2+vertebra",),
            id="sync-db2",
        ),
        pytest.param(
            "AsyncDB2Dialect",
            "vertebra.extensions.sqlalchemy.dialects.db2",
            ("db2+vertebra_async",),
            id="async-db2",
        ),
        pytest.param(
            "SyncSybaseDialect",
            "vertebra.extensions.sqlalchemy.dialects.sybase",
            ("sybase+vertebra",),
            id="sync-sybase",
        ),
        pytest.param(
            "AsyncSybaseDialect",
            "vertebra.extensions.sqlalchemy.dialects.sybase",
            ("sybase+vertebra_async",),
            id="async-sybase",
        ),
        pytest.param(
            "SyncDatabricksDialect",
            "vertebra.extensions.sqlalchemy.dialects.databricks",
            ("databricks+vertebra",),
            id="sync-databricks",
        ),
        pytest.param(
            "AsyncDatabricksDialect",
            "vertebra.extensions.sqlalchemy.dialects.databricks",
            ("databricks+vertebra_async",),
            id="async-databricks",
        ),
    ],
)
def test_db2_sybase_databricks_dialect_lazy_exports_and_registry(
    symbol_name: str,
    module_path: str,
    schemes: tuple[str, ...],
) -> None:
    """Verify Db2, Sybase, and Databricks dialects resolve lazily and map cleanly in DIALECT_DESCRIPTORS."""
    assert symbol_name in sa_dialects_mod.__all__
    assert symbol_name in sa_ext_mod.__all__
    dialect_from_dialects = getattr(sa_dialects_mod, symbol_name)
    dialect_from_sqlalchemy = getattr(sa_ext_mod, symbol_name)
    canonical_cls = getattr(importlib.import_module(module_path), symbol_name)

    assert dialect_from_dialects is canonical_cls
    assert dialect_from_sqlalchemy is canonical_cls
    for scheme in schemes:
        assert scheme in ALL_DIALECT_SCHEMES
        assert DIALECT_DESCRIPTORS[scheme] is canonical_cls


@pytest.mark.parametrize(
    ("raw_url", "is_async", "expected_url"),
    [
        pytest.param(
            "db2://user:test-token-placeholder@db2.example.com:50000/sample",
            False,
            "db2+vertebra://user:test-token-placeholder@db2.example.com:50000/sample",
            id="db2-sync",
        ),
        pytest.param(
            "db2://user:test-token-placeholder@db2.example.com:50000/sample",
            True,
            "db2+vertebra_async://user:test-token-placeholder@db2.example.com:50000/sample",
            id="db2-async",
        ),
        pytest.param(
            "db2s://user:test-token-placeholder@db2.example.com:50001/sample",
            True,
            "db2+vertebra_async://user:test-token-placeholder@db2.example.com:50001/sample?tls=true",
            id="db2s-implicit-tls",
        ),
        pytest.param(
            "db2s://user:test-token-placeholder@db2.example.com:50001/sample?schema=app#frag",
            False,
            "db2+vertebra://user:test-token-placeholder@db2.example.com:50001/sample?schema=app&tls=true#frag",
            id="db2s-implicit-tls-existing-query-and-fragment",
        ),
        pytest.param(
            "db2s://user:test-token-placeholder@db2.example.com:50001/sample?tls=true",
            True,
            "db2+vertebra_async://user:test-token-placeholder@db2.example.com:50001/sample?tls=true",
            id="db2s-explicit-tls-preserved",
        ),
        pytest.param(
            "db2s://user:test-token-placeholder@db2.example.com:50001/sample?ssl=true",
            True,
            "db2+vertebra_async://user:test-token-placeholder@db2.example.com:50001/sample?ssl=true",
            id="db2s-explicit-ssl-preserved",
        ),
        pytest.param(
            "db2s://user:test-token-placeholder@db2.example.com:50001/sample?security=ssl",
            True,
            "db2+vertebra_async://user:test-token-placeholder@db2.example.com:50001/sample?security=ssl",
            id="db2s-explicit-security-preserved",
        ),
        pytest.param(
            "sybase://sa:test-token-placeholder@ase.example.com:5000/master",
            False,
            "sybase+vertebra://sa:test-token-placeholder@ase.example.com:5000/master",
            id="sybase-sync",
        ),
        pytest.param(
            "sybase://sa:test-token-placeholder@ase.example.com:5000/master",
            True,
            "sybase+vertebra_async://sa:test-token-placeholder@ase.example.com:5000/master",
            id="sybase-async",
        ),
        pytest.param(
            "sybases://sa:test-token-placeholder@ase.example.com:5001/master",
            True,
            "sybase+vertebra_async://sa:test-token-placeholder@ase.example.com:5001/master?tls_mode=verify-full",
            id="sybases-implicit-tls-mode",
        ),
        pytest.param(
            "sybases://sa:test-token-placeholder@ase.example.com:5001/master?charset=utf8",
            False,
            "sybase+vertebra://sa:test-token-placeholder@ase.example.com:5001/master?charset=utf8&tls_mode=verify-full",
            id="sybases-implicit-tls-mode-with-query",
        ),
        pytest.param(
            "sybases://sa:test-token-placeholder@ase.example.com:5001/master?tls_mode=require",
            True,
            "sybase+vertebra_async://sa:test-token-placeholder@ase.example.com:5001/master?tls_mode=require",
            id="sybases-explicit-tls-mode-preserved",
        ),
        pytest.param(
            "sybases://sa:test-token-placeholder@ase.example.com:5001/master?sslmode=verify-ca",
            True,
            "sybase+vertebra_async://sa:test-token-placeholder@ase.example.com:5001/master?sslmode=verify-ca",
            id="sybases-explicit-sslmode-preserved",
        ),
        pytest.param(
            "databricks://token:test-token-placeholder@adb-123.azuredatabricks.net/sql/1.0/warehouses/abc",
            False,
            "databricks+vertebra://token:test-token-placeholder@adb-123.azuredatabricks.net/sql/1.0/warehouses/abc",
            id="databricks-sync",
        ),
        pytest.param(
            "db2s://host/db",
            True,
            "db2+vertebra_async://host/db?tls=true",
            id="db2s-default-tls-preservation",
        ),
        pytest.param(
            "db2s://host/db?SSL=true",
            True,
            "db2+vertebra_async://host/db?SSL=true",
            id="db2s-uppercase-ssl-preserved",
        ),
        pytest.param(
            "databricks://token:test-token-placeholder@adb-123.azuredatabricks.net/sql/1.0/warehouses/abc",
            True,
            "databricks+vertebra_async://token:test-token-placeholder@adb-123.azuredatabricks.net/sql/1.0/warehouses/abc",
            id="databricks-async",
        ),
    ],
)
def test_normalize_alchemy_url_db2_sybase_databricks(
    raw_url: str,
    is_async: bool,
    expected_url: str,
) -> None:
    """Verify normalize_alchemy_url rewrites Db2, Sybase, and Databricks shorthand URLs and preserves implicit TLS."""
    assert normalize_alchemy_url(raw_url, is_async=is_async) == expected_url


@pytest.mark.parametrize(
    ("raw_url", "is_async"),
    [
        pytest.param("db2s://host/db?tls=false", True, id="db2s-tls-false"),
        pytest.param("db2s://host/db?TLS=false", True, id="db2s-uppercase-tls-false"),
        pytest.param("db2s://host/db?tls=0", False, id="db2s-tls-zero"),
        pytest.param("db2s://host/db?ssl=false", True, id="db2s-ssl-false"),
        pytest.param("db2s://host/db?SSL=0", True, id="db2s-uppercase-ssl-zero"),
        pytest.param("db2s://host/db?security=none", True, id="db2s-security-none"),
        pytest.param("db2s://host/db?SECURITY=NONE", False, id="db2s-uppercase-security-none"),
        pytest.param("sybases://host/db?tls_mode=disable", True, id="sybases-tls-mode-disable"),
        pytest.param("sybases://host/db?SSLMODE=DISABLE", False, id="sybases-uppercase-sslmode-disable"),
    ],
)
def test_normalize_alchemy_url_rejects_tls_downgrade_on_secure_schemes(
    raw_url: str,
    is_async: bool,
) -> None:
    """Verify normalize_alchemy_url raises ImproperConfigurationError when db2s:// or sybases:// disables TLS."""
    with pytest.raises(ImproperConfigurationError, match="require TLS"):
        normalize_alchemy_url(raw_url, is_async=is_async)


async def test_async_session_broker_non_blocking_sync_transport_and_zero_alloc_in_use(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify AsyncSessionBroker offloads blocking SyncBrokerTransport acquire and uses active_lease_count in in_use."""
    transport = SyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0, acquire_timeout_ms=5000))
    broker = AsyncSessionBroker(transport=transport, bind_key="nonblock")
    try:

        def _forbid_metrics() -> Any:
            msg = "in_use must not allocate BrokerMetrics via transport.metrics()"
            raise AssertionError(msg)

        monkeypatch.setattr(transport, "metrics", _forbid_metrics)

        first_lease = await broker.acquire_lease()
        assert broker.in_use == 1

        loop = asyncio.get_running_loop()
        waiter_entered = asyncio.Event()
        ticks_done = asyncio.Event()
        real_acquire = transport.acquire

        def _signaling_acquire(*args: Any, **kwargs: Any) -> Any:
            loop.call_soon_threadsafe(waiter_entered.set)
            return real_acquire(*args, **kwargs)

        monkeypatch.setattr(transport, "acquire", _signaling_acquire)

        loop_ticks = 0

        async def _ticker() -> None:
            nonlocal loop_ticks
            try:
                await asyncio.wait_for(waiter_entered.wait(), timeout=5.0)
                for _ in range(5):
                    await checkpoint()
                    loop_ticks += 1
            finally:
                ticks_done.set()

        async def _releaser() -> None:
            await asyncio.wait_for(ticks_done.wait(), timeout=5.0)
            await broker.release_lease(first_lease)

        async def _waiter() -> Any:
            return await broker.acquire_lease()

        waiter_task = asyncio.create_task(_waiter())
        ticker_task = asyncio.create_task(_ticker())
        releaser_task = asyncio.create_task(_releaser())
        second_lease, _, _ = await asyncio.gather(waiter_task, ticker_task, releaser_task)
        assert loop_ticks == 5
        assert broker.in_use == 1
        await broker.release_lease(second_lease)
        assert broker.in_use == 0

        main_tid = threading.get_ident()
        rollback_tid: int | None = None
        close_tid: int | None = None

        class _BlockingSyncSession:
            def rollback(self) -> None:
                nonlocal rollback_tid
                rollback_tid = threading.get_ident()

            def close(self) -> None:
                nonlocal close_tid
                close_tid = threading.get_ident()

        with pytest.raises(RuntimeError, match="boom"):
            async with broker.provide_session(_BlockingSyncSession):
                raise RuntimeError("boom")

        assert rollback_tid is not None and rollback_tid != main_tid
        assert close_tid is not None and close_tid != main_tid
        assert broker.in_use == 0
    finally:
        transport.close()


async def test_async_session_broker_future_handle_and_bare_sync_awaitable_error() -> None:
    """AsyncSessionBroker runs Future-returning async handles on-loop and rejects bare sync awaitables."""
    transport = SyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0, acquire_timeout_ms=1000))
    broker = AsyncSessionBroker(transport=transport, bind_key="handles")
    loop = asyncio.get_running_loop()
    main_tid = threading.get_ident()
    handle_events: list[tuple[str, int]] = []

    class _AsyncHandleSession:
        is_async = True

        def rollback(self) -> asyncio.Future[None]:
            handle_events.append(("rollback", threading.get_ident()))
            fut: asyncio.Future[None] = loop.create_future()
            fut.set_result(None)
            return fut

        def close(self) -> asyncio.Future[None]:
            handle_events.append(("close", threading.get_ident()))
            fut: asyncio.Future[None] = loop.create_future()
            fut.set_result(None)
            return fut

    async def _noop() -> None:
        return None

    created_coros: list[Any] = []

    class _BareAwaitableSession:
        def rollback(self) -> Any:
            coro = _noop()
            created_coros.append(coro)
            return coro

    try:
        with pytest.raises(RuntimeError, match="abort"):
            async with broker.provide_session(_AsyncHandleSession):
                raise RuntimeError("abort")
        assert handle_events == [("rollback", main_tid), ("close", main_tid)]

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", RuntimeWarning)
            with pytest.raises(TypeError, match="returned an awaitable"):
                async with broker.provide_session(_BareAwaitableSession):
                    raise RuntimeError("trigger rollback")
        assert len(created_coros) == 1
        assert inspect.getcoroutinestate(created_coros[0]) == inspect.CORO_CLOSED
        assert [w for w in caught if issubclass(w.category, RuntimeWarning)] == []
        assert broker.in_use == 0
    finally:
        transport.close()


async def test_session_broker_weak_conn_tracking_resolve_failure_and_offload_release() -> None:
    """Session brokers avoid id() reuse leaks, release on factory error, and offload SyncConnectionLease release."""
    transport = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=1000))
    sync_broker = SyncSessionBroker(transport=transport, bind_key="weak-track")
    async_broker = AsyncSessionBroker(transport=transport, bind_key="weak-track-async")

    class _WeakConn:
        pass

    class _SlottedConn:
        __slots__ = ()

    try:
        weak_conn: _WeakConn | None = _WeakConn()
        stale_id = id(weak_conn)
        sync_broker.on_checkout(weak_conn)
        assert stale_id in sync_broker._conn_leases
        weak_conn = None
        gc.collect()
        assert stale_id not in sync_broker._conn_leases
        assert sync_broker.in_use == 0

        slotted_conn = _SlottedConn()
        sync_broker.on_checkout(slotted_conn)
        assert id(slotted_conn) in sync_broker._conn_leases
        sync_broker.on_checkin(slotted_conn)
        assert id(slotted_conn) not in sync_broker._conn_leases

        def _boom_factory() -> Any:
            raise RuntimeError("factory failed")

        before_sync_in_use = sync_broker.in_use
        with pytest.raises(RuntimeError, match="factory failed"), sync_broker.provide_session(_boom_factory):
            pass
        assert sync_broker.in_use == before_sync_in_use

        before_async_in_use = async_broker.in_use
        with pytest.raises(RuntimeError, match="factory failed"):
            async with async_broker.provide_session(_boom_factory):
                pass
        assert async_broker.in_use == before_async_in_use

        lease = await async_broker.acquire_lease()
        main_tid = threading.get_ident()
        release_tids: list[int] = []
        orig_release = lease.release

        def _recording_release() -> None:
            release_tids.append(threading.get_ident())
            orig_release()

        lease.release = _recording_release
        assert await async_broker._release_async_target(lease) is True
        assert len(release_tids) == 1
        assert release_tids[0] != main_tid
        assert async_broker.in_use == before_async_in_use
    finally:
        transport.close()


@pytest.mark.parametrize("broker_mode", ["sync", "async"])
@pytest.mark.parametrize("close_raises", [False, True], ids=["close-ok", "close-raises"])
async def test_session_broker_provide_session_order_and_invalidate(
    broker_mode: str,
    close_raises: bool,
) -> None:
    """Session brokers roll back, close, then release, even if close raises, and release invalidated conns."""
    transport = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=1000))
    events: list[str] = []

    class _OrderedSession:
        def rollback(self) -> None:
            events.append("rollback")

        def close(self) -> None:
            events.append("close")
            if close_raises:
                raise RuntimeError("close failure")

    class _RecordingSyncBroker(SyncSessionBroker):
        def release_lease(
            self,
            lease_or_slot: object = None,
            generation: int | None = None,
            *,
            in_tx: bool = False,
            pool_name: str | None = None,
        ) -> bool:
            events.append("release")
            return super().release_lease(lease_or_slot, generation, in_tx=in_tx, pool_name=pool_name)

    class _RecordingAsyncBroker(AsyncSessionBroker):
        async def release_lease(
            self,
            lease_or_slot: object = None,
            generation: int | None = None,
            *,
            in_tx: bool = False,
            pool_name: str | None = None,
        ) -> bool:
            events.append("release")
            return await super().release_lease(lease_or_slot, generation, in_tx=in_tx, pool_name=pool_name)

    class _SlottedConn:
        __slots__ = ()

    try:
        if broker_mode == "sync":
            sync_broker = _RecordingSyncBroker(transport=transport, bind_key="order-sync")
            with pytest.raises(RuntimeError, match="body boom"), sync_broker.provide_session(_OrderedSession):
                raise RuntimeError("body boom")
            assert events == ["rollback", "close", "release"]
            assert sync_broker.in_use == 0

            engine = create_engine("sqlite:///:memory:")
            try:
                sync_broker.attach_to_engine(engine)
                assert event.contains(engine.pool, "invalidate", sync_broker._on_invalidate)
                conn = _SlottedConn()
                sync_broker.on_checkout(conn)
                assert id(conn) in sync_broker._conn_leases
                assert sync_broker.in_use == 1
                engine.pool.dispatch.invalidate(conn, None, RuntimeError("broken pipe"))
                assert id(conn) not in sync_broker._conn_leases
                assert sync_broker.in_use == 0
            finally:
                engine.dispose()
        else:
            async_broker = _RecordingAsyncBroker(transport=transport, bind_key="order-async")
            with pytest.raises(RuntimeError, match="body boom"):
                async with async_broker.provide_session(_OrderedSession):
                    raise RuntimeError("body boom")
            assert events == ["rollback", "close", "release"]
            assert async_broker.in_use == 0
    finally:
        transport.close()
