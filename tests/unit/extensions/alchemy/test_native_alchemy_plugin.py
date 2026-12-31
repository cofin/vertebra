"""End-to-end unit tests for native AlchemyPlugin, providers, RFC 9457 errors, OpenAPI, and vtb db CLI."""

import asyncio
import sys
import types
from collections.abc import Sequence
from pathlib import Path
from typing import Annotated, Any, cast

import msgspec
import pytest
from advanced_alchemy.config import EngineConfig, RoutingConfig, SQLAlchemyAsyncConfig, SQLAlchemySyncConfig
from advanced_alchemy.exceptions import (
    DuplicateKeyError,
    ForeignKeyError,
    IntegrityError,
    InvalidCursorError,
    MultipleResultsFoundError,
    NotFoundError,
    RepositoryError,
)
from advanced_alchemy.filters import CursorFilter, FilterSet, FilterTypes
from advanced_alchemy.repository import SQLAlchemyAsyncRepository, SQLAlchemySyncRepository
from advanced_alchemy.service import (
    CursorPagination,
    OffsetPagination,
    ServiceGroup,
    SQLAlchemyAsyncQueryService,
    SQLAlchemyAsyncRepositoryReadService,
    SQLAlchemyAsyncRepositoryService,
    SQLAlchemySyncQueryService,
    SQLAlchemySyncRepositoryService,
)
from advanced_alchemy.types.file_object import FileObject, storages
from click.testing import CliRunner
from sqlalchemy import ForeignKey, Integer, String, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column
from sqlalchemy.pool import StaticPool

import vertebra.extensions.alchemy as alchemy_pkg
from vertebra._vertebra import Response
from vertebra.cli import cli as root_cli
from vertebra.cli.alchemy import db_group
from vertebra.cli.plugin_registry import VertebraExtensionGroup
from vertebra.di import Dependency, DIContext, NamedDependency, TypeDependency
from vertebra.extensions.alchemy import (
    AlchemyConfig,
    AlchemyPlugin,
    AsyncAlchemyConfig,
    DependencyDefaults,
    FilterConfig,
    SchemaServiceMixin,
    SyncAlchemyConfig,
    create_async_alchemy_config,
    create_filter_dependencies,
    create_service_dependencies,
    create_service_provider,
    create_sync_alchemy_config,
    normalize_alchemy_url,
)
from vertebra.framework.app import Vertebra
from vertebra.framework.openapi import OpenAPIConfig, OpenAPISpecBuilder
from vertebra.framework.plugins import CLIPluginProtocol, InitPluginProtocol, OpenAPISchemaPlugin
from vertebra.framework.problem_details import PROBLEM_DETAILS_MEDIA_TYPE
from vertebra.testing import AsyncTestClient, SyncTestClient
from vertebra.typing import ImproperConfigurationError


class _NativeBase(DeclarativeBase):
    pass


class _Author(_NativeBase):
    __tablename__ = "native_authors"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(120), unique=True)
    country: Mapped[str] = mapped_column(String(64), default="US")


class _Book(_NativeBase):
    __tablename__ = "native_books"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    title: Mapped[str] = mapped_column(String(160))
    author_id: Mapped[int] = mapped_column(ForeignKey("native_authors.id"))


class _AuthorDTO(msgspec.Struct, frozen=True, gc=False):
    id: int
    name: str
    country: str


class _CreateAuthorPayload(msgspec.Struct, frozen=True, gc=False):
    name: str
    country: str = "US"


class _AuthorAsyncRepository(SQLAlchemyAsyncRepository[_Author]):
    model_type = _Author


class _AuthorSyncRepository(SQLAlchemySyncRepository[_Author]):
    model_type = _Author


class _BookAsyncRepository(SQLAlchemyAsyncRepository[_Book]):
    model_type = _Book


class _AuthorAsyncService(
    SchemaServiceMixin,
    SQLAlchemyAsyncRepositoryService[_Author, _AuthorAsyncRepository],
):
    repository_type = _AuthorAsyncRepository


class _AuthorReadService(SQLAlchemyAsyncRepositoryReadService[_Author, _AuthorAsyncRepository]):
    repository_type = _AuthorAsyncRepository


class _AuthorSyncService(
    SchemaServiceMixin,
    SQLAlchemySyncRepositoryService[_Author, _AuthorSyncRepository],
):
    repository_type = _AuthorSyncRepository


class _BookAsyncService(SQLAlchemyAsyncRepositoryService[_Book, _BookAsyncRepository]):
    repository_type = _BookAsyncRepository


class _AsyncQuerySvc(SQLAlchemyAsyncQueryService):
    pass


class _SyncQuerySvc(SQLAlchemySyncQueryService):
    pass


class _LibraryGroup(ServiceGroup):
    authors: _AuthorAsyncService
    books: _BookAsyncService


class _AuthorFilterSet(FilterSet[_Author]):
    model_type = _Author
    filter_fields = {"name": {"eq", "contains"}, "country": {"eq"}}
    pagination_type = "limit_offset"
    pagination_size = 10


def _make_async_sqlite_config(
    *,
    commit_mode: Any = "autocommit",
    extra_commit_statuses: set[int] | None = None,
    extra_rollback_statuses: set[int] | None = None,
    foreign_key_error_status_code: int = 409,
    set_default_exception_handler: bool = True,
    pagination_cursor_secret: str | None = "unit-test-cursor-secret",
    storage_backend: Any = None,
    storage_key: str = "default",
) -> AsyncAlchemyConfig:
    return AsyncAlchemyConfig(
        connection_string="sqlite:///:memory:",
        metadata=_NativeBase.metadata,
        create_all=True,
        engine_config=EngineConfig(poolclass=StaticPool, connect_args={"share_pool": False}),
        commit_mode=commit_mode,
        extra_commit_statuses=extra_commit_statuses or set(),
        extra_rollback_statuses=extra_rollback_statuses or set(),
        foreign_key_error_status_code=foreign_key_error_status_code,
        set_default_exception_handler=set_default_exception_handler,
        pagination_cursor_secret=pagination_cursor_secret,
        storage_backend=storage_backend,
        storage_key=storage_key,
    )


def _make_sync_sqlite_config(
    *,
    commit_mode: Any = "autocommit",
    extra_commit_statuses: set[int] | None = None,
    extra_rollback_statuses: set[int] | None = None,
) -> SyncAlchemyConfig:
    return SyncAlchemyConfig(
        connection_string="sqlite:///:memory:",
        metadata=_NativeBase.metadata,
        create_all=True,
        engine_config=EngineConfig(poolclass=StaticPool, connect_args={"share_pool": False}),
        commit_mode=commit_mode,
        extra_commit_statuses=extra_commit_statuses or set(),
        extra_rollback_statuses=extra_rollback_statuses or set(),
    )


def test_alchemy_config_url_normalization_routing_and_broker_guard() -> None:
    """Verify shorthand URL normalization, RoutingConfig normalization, and multi-URL broker guard."""
    async_cfg = AsyncAlchemyConfig(connection_string="sqlite:///:memory:")
    assert async_cfg.connection_string == "sqlite+vertebra_async:///:memory:"

    sync_cfg = SyncAlchemyConfig(connection_string="sqlite:///:memory:")
    assert sync_cfg.connection_string == "sqlite+vertebra:///:memory:"
    assert normalize_alchemy_url("sqlite+vertebra:///:memory:", is_async=False) == "sqlite+vertebra:///:memory:"
    assert (
        normalize_alchemy_url("sqlite+vertebra_async:///:memory:", is_async=True) == "sqlite+vertebra_async:///:memory:"
    )

    already_normalized_routing = RoutingConfig(engines={"default": ["sqlite+vertebra:///:memory:"]})
    routed_unchanged = SyncAlchemyConfig(routing_config=already_normalized_routing)
    assert routed_unchanged.routing_config is already_normalized_routing

    routing = RoutingConfig(
        engines={
            "default": ["postgresql://primary/app"],
            "read": ["postgresql://replica-1/app", "postgresql://replica-2/app"],
        }
    )
    routed_async = AsyncAlchemyConfig(routing_config=routing)
    assert routed_async.routing_config is not None
    assert routed_async.routing_config.engines["default"] == ["postgresql+vertebra_async://primary/app"]
    assert routed_async.routing_config.engines["read"] == [
        "postgresql+vertebra_async://replica-1/app",
        "postgresql+vertebra_async://replica-2/app",
    ]
    assert routing.engines["default"] == ["postgresql://primary/app"]

    broker_sentinel: Any = object()
    with pytest.raises(ImproperConfigurationError, match="multi-URL routing_config"):
        SyncAlchemyConfig(routing_config=routing, broker=broker_sentinel)
    with pytest.raises(ImproperConfigurationError, match="multi-URL routing_config"):
        create_sync_alchemy_config(routing_config=routing, broker=broker_sentinel, framework="vertebra")

    with pytest.raises(ImproperConfigurationError, match="overlap"):
        AsyncAlchemyConfig(
            connection_string="sqlite:///:memory:",
            extra_commit_statuses={201, 400},
            extra_rollback_statuses={400},
        )
    with pytest.raises(ImproperConfigurationError, match="foreign_key_error_status_code"):
        AsyncAlchemyConfig(connection_string="sqlite:///:memory:", foreign_key_error_status_code=200)


def test_plugin_protocols_multi_config_validation_and_base_adaptation() -> None:
    """Verify AlchemyPlugin satisfies all three protocols, validates uniqueness, and adapts base configs."""
    base_async = SQLAlchemyAsyncConfig(connection_string="sqlite+vertebra_async:///:memory:")
    plugin = AlchemyPlugin(config=base_async)
    assert isinstance(plugin, InitPluginProtocol)
    assert isinstance(plugin, CLIPluginProtocol)
    assert isinstance(plugin, OpenAPISchemaPlugin)
    assert len(plugin.config) == 1
    assert isinstance(plugin.config[0], AsyncAlchemyConfig)

    base_sync = SQLAlchemySyncConfig(connection_string="sqlite+vertebra:///:memory:")
    sync_plugin = AlchemyPlugin(config=base_sync)
    assert isinstance(sync_plugin.config[0], SyncAlchemyConfig)

    with pytest.raises(
        ImproperConfigurationError,
        match="Expected AsyncAlchemyConfig, SyncAlchemyConfig, SQLAlchemyAsyncConfig, or SQLAlchemySyncConfig",
    ):
        AlchemyPlugin(config=cast("Any", object()))

    with pytest.raises(ImproperConfigurationError, match="session_dependency_key"):
        AlchemyPlugin(
            config=[
                AsyncAlchemyConfig(connection_string="sqlite:///:memory:", bind_key="a", engine_dependency_key="eng_a"),
                AsyncAlchemyConfig(connection_string="sqlite:///:memory:", bind_key="b", engine_dependency_key="eng_b"),
            ]
        )

    with pytest.raises(ImproperConfigurationError, match="engine_dependency_key"):
        AlchemyPlugin(
            config=[
                AsyncAlchemyConfig(
                    connection_string="sqlite:///:memory:", bind_key="a", session_dependency_key="sess_a"
                ),
                AsyncAlchemyConfig(
                    connection_string="sqlite:///:memory:", bind_key="b", session_dependency_key="sess_b"
                ),
            ]
        )

    with pytest.raises(ImproperConfigurationError, match="bind_key"):
        AlchemyPlugin(
            config=[
                AsyncAlchemyConfig(
                    connection_string="sqlite:///:memory:",
                    session_dependency_key="sess_a",
                    engine_dependency_key="eng_a",
                ),
                AsyncAlchemyConfig(
                    connection_string="sqlite:///:memory:",
                    session_dependency_key="sess_b",
                    engine_dependency_key="eng_b",
                ),
            ]
        )


async def test_async_plugin_crud_autocommit_rollback_and_dual_di() -> None:
    """Verify AsyncTestClient CRUD, 2xx commit, 4xx/5xx/exception rollback, dual DI keys, and storage shutdown."""
    storage_key = "native_alchemy_test_store"
    cfg = _make_async_sqlite_config(storage_backend="memory://", storage_key=storage_key)
    plugin = AlchemyPlugin(config=cfg)

    app = Vertebra(
        plugins=[plugin],
        type_encoders={FileObject: lambda fo: {"custom": fo.filename}},
    )

    assert app.state["alchemy_plugin"] is plugin
    assert app.type_encoders[FileObject](FileObject(backend=storage_key, filename="a.txt")) == {"custom": "a.txt"}

    @app.get("/check-di")
    async def check_di(
        named_session: Annotated[AsyncSession, Dependency(key="db_session")],
        typed_session: TypeDependency[AsyncSession],
        named_engine: Annotated[AsyncEngine, Dependency(key="db_engine")],
        typed_engine: TypeDependency[AsyncEngine],
    ) -> dict[str, bool]:
        return {
            "same_session": named_session is typed_session,
            "same_engine": named_engine is typed_engine,
        }

    @app.post(
        "/authors",
        status_code=201,
        dependencies=create_service_dependencies(_AuthorAsyncService, key="authors_service"),
    )
    async def create_author(
        payload: _CreateAuthorPayload,
        authors_service: NamedDependency[_AuthorAsyncService],
    ) -> _AuthorDTO:
        created = await authors_service.create({"name": payload.name, "country": payload.country}, auto_commit=False)
        return authors_service.to_schema(created, schema_type=_AuthorDTO)

    @app.post(
        "/authors-fail-status",
        dependencies=create_service_dependencies(_AuthorAsyncService, key="authors_service"),
    )
    async def create_author_and_return_400(
        payload: _CreateAuthorPayload,
        authors_service: NamedDependency[_AuthorAsyncService],
    ) -> Response:
        await authors_service.create({"name": payload.name, "country": payload.country}, auto_commit=False)
        return Response(status=400, body=b'{"error":"bad"}', headers=[("content-type", "application/json")])

    @app.post(
        "/authors-fail-exc",
        dependencies=create_service_dependencies(_AuthorAsyncService, key="authors_service"),
    )
    async def create_author_and_raise(
        payload: _CreateAuthorPayload,
        authors_service: NamedDependency[_AuthorAsyncService],
    ) -> _AuthorDTO:
        await authors_service.create({"name": payload.name, "country": payload.country}, auto_commit=False)
        raise NotFoundError("rolled back on exception")

    @app.get(
        "/authors",
        dependencies=create_service_dependencies(
            _AuthorAsyncService,
            key="authors_service",
            filters={
                "pagination_type": "limit_offset",
                "pagination_size": 10,
                "search": "name",
                "search_ignore_case": True,
                "sort_fields": {"name", "id"},
                "sort_field": "id",
                "sort_order": "asc",
                "filter_fields": {"country": {"eq"}},
            },
        ),
    )
    async def list_authors(
        authors_service: NamedDependency[_AuthorAsyncService],
        filters: NamedDependency[list[FilterTypes]],
    ) -> OffsetPagination[_AuthorDTO]:
        results, total = await authors_service.get_many_and_count(*filters)
        return authors_service.to_schema(results, total=total, filters=filters, schema_type=_AuthorDTO)

    async with AsyncTestClient(app, raise_server_exceptions=False) as client:
        assert app.state[cfg.engine_app_state_key] is cfg.get_engine()
        assert app.state[cfg.session_maker_app_state_key] is cfg.create_session_maker()
        assert storages.get_backend(storage_key) is not None

        di_resp = await client.get("/check-di")
        assert di_resp.status_code == 200
        assert di_resp.json() == {"same_session": True, "same_engine": True}

        r1 = await client.post("/authors", json={"name": "Ada Lovelace", "country": "UK"})
        assert r1.status_code == 201
        assert r1.json()["name"] == "Ada Lovelace"

        r2 = await client.post("/authors", json={"name": "Grace Hopper", "country": "US"})
        assert r2.status_code == 201

        r_bad = await client.post("/authors-fail-status", json={"name": "Rolled Back 400", "country": "US"})
        assert r_bad.status_code == 400

        r_exc = await client.post("/authors-fail-exc", json={"name": "Rolled Back Exc", "country": "US"})
        assert r_exc.status_code == 404
        assert PROBLEM_DETAILS_MEDIA_TYPE in r_exc.headers.get("content-type", "")

        listed = await client.get("/authors?countryEq=UK")
        assert listed.status_code == 200
        payload = listed.json()
        assert payload["total"] == 1
        assert [item["name"] for item in payload["items"]] == ["Ada Lovelace"]

        listed_all = await client.get("/authors")
        assert listed_all.status_code == 200
        assert listed_all.json()["total"] == 2
        assert not app._before_send
        assert not app._after_exception

    assert cfg.engine_app_state_key not in app.state
    assert cfg.session_maker_app_state_key not in app.state


def test_sync_plugin_crud_commit_and_rollback_with_test_client() -> None:
    """Verify SyncTestClient sync CRUD with SyncAlchemyConfig autocommit on 2xx and rollback on 4xx."""
    cfg = _make_sync_sqlite_config()
    plugin = AlchemyPlugin(config=cfg)
    app = Vertebra(plugins=[plugin])

    @app.post(
        "/sync-authors",
        status_code=201,
        dependencies=create_service_dependencies(_AuthorSyncService, key="authors_service"),
    )
    def create_sync_author(
        payload: _CreateAuthorPayload,
        authors_service: NamedDependency[_AuthorSyncService],
    ) -> _AuthorDTO:
        created = authors_service.create({"name": payload.name, "country": payload.country}, auto_commit=False)
        return authors_service.to_schema(created, schema_type=_AuthorDTO)

    @app.post(
        "/sync-authors-422",
        dependencies=create_service_dependencies(_AuthorSyncService, key="authors_service"),
    )
    def reject_sync_author(
        payload: _CreateAuthorPayload,
        authors_service: NamedDependency[_AuthorSyncService],
    ) -> Response:
        authors_service.create({"name": payload.name, "country": payload.country}, auto_commit=False)
        return Response(status=422, body=b"{}", headers=[("content-type", "application/json")])

    @app.get(
        "/sync-authors",
        dependencies=create_service_dependencies(_AuthorSyncService, key="authors_service"),
    )
    def list_sync_authors(
        authors_service: NamedDependency[_AuthorSyncService],
    ) -> list[_AuthorDTO]:
        rows = authors_service.get_many()
        return [authors_service.to_schema(row, schema_type=_AuthorDTO) for row in rows]

    with SyncTestClient(app, raise_server_exceptions=False) as client:
        ok = client.post("/sync-authors", json={"name": "Alan Turing", "country": "UK"})
        assert ok.status_code == 201
        rejected = client.post("/sync-authors-422", json={"name": "Ghost Author", "country": "US"})
        assert rejected.status_code == 422

        listed = client.get("/sync-authors")
        assert listed.status_code == 200
        assert [row["name"] for row in listed.json()] == ["Alan Turing"]
        assert not app._before_send
        assert not app._after_exception


async def test_non_http_dicontext_session_lifecycle() -> None:
    """Verify non-HTTP DIContext('request') commits on clean exit, rolls back on error, and closes cleanly."""
    cfg = _make_async_sqlite_config()
    plugin = AlchemyPlugin(config=cfg)
    app = Vertebra(plugins=[plugin])
    await app.startup()
    try:
        async with DIContext(
            app.dependency_registry,
            "request",
            parent=app.dependency_context,
            allow_lazy_seeds=True,
        ) as req_ctx:
            session = await req_ctx.solve("db_session")
            session.add(_Author(name="Task Committed", country="US"))

        with pytest.raises(RuntimeError, match="task boom"):
            async with DIContext(
                app.dependency_registry,
                "request",
                parent=app.dependency_context,
                allow_lazy_seeds=True,
            ) as req_ctx:
                session = await req_ctx.solve("db_session")
                session.add(_Author(name="Task Rolled Back", country="US"))
                raise RuntimeError("task boom")

        async with DIContext(
            app.dependency_registry,
            "request",
            parent=app.dependency_context,
            allow_lazy_seeds=True,
        ) as req_ctx:
            session = await req_ctx.solve("db_session")
            names = list((await session.scalars(select(_Author.name))).all())
            assert names == ["Task Committed"]
        assert not app._before_send
        assert not app._after_exception
    finally:
        await app.shutdown()


async def test_rfc9457_repository_error_mapping_and_debug_sanitization() -> None:
    """Verify RFC 9457 status codes (404, 400, 409, configurable FK 422, 500 sanitized/debug)."""
    cfg_prod = _make_async_sqlite_config(foreign_key_error_status_code=422)
    app_prod = Vertebra(plugins=[AlchemyPlugin(config=cfg_prod)], debug=False)

    @app_prod.get("/err/not-found")
    async def err_not_found() -> dict[str, str]:
        raise NotFoundError("Author 99 not found")

    @app_prod.get("/err/cursor")
    async def err_cursor() -> dict[str, str]:
        raise InvalidCursorError("Expired cursor token")

    @app_prod.get("/err/dup")
    async def err_dup() -> dict[str, str]:
        raise DuplicateKeyError("Duplicate author name")

    @app_prod.get("/err/fk")
    async def err_fk() -> dict[str, str]:
        raise ForeignKeyError("Referenced author does not exist")

    @app_prod.get("/err/integrity")
    async def err_integrity() -> dict[str, str]:
        raise IntegrityError("Check constraint violated")

    @app_prod.get("/err/multiple")
    async def err_multiple() -> dict[str, str]:
        raise MultipleResultsFoundError("Sensitive SQL leak: SELECT * FROM secrets")

    @app_prod.get("/err/base")
    async def err_base() -> dict[str, str]:
        raise RepositoryError("Sensitive DB host 10.0.0.9 failed")

    async with AsyncTestClient(app_prod, raise_server_exceptions=False) as client:
        expected = [
            ("/err/not-found", 404, "Author 99 not found"),
            ("/err/cursor", 400, "Expired cursor token"),
            ("/err/dup", 409, "Resource already exists"),
            ("/err/fk", 422, "Referenced resource constraint failed"),
            ("/err/integrity", 409, "Integrity constraint failed"),
            ("/err/multiple", 500, "Internal Server Error"),
            ("/err/base", 500, "Internal Server Error"),
        ]
        for path, status, expected_detail in expected:
            resp = await client.get(path)
            assert resp.status_code == status
            assert PROBLEM_DETAILS_MEDIA_TYPE in resp.headers.get("content-type", "")
            body = resp.json()
            assert body["status"] == status
            assert body["detail"] == expected_detail
            assert body["type"] == "about:blank"

    cfg_debug = _make_async_sqlite_config(foreign_key_error_status_code=422)
    app_debug = Vertebra(plugins=[AlchemyPlugin(config=cfg_debug)], debug=True)

    @app_debug.get("/err/dup")
    async def err_dup_debug() -> dict[str, str]:
        raise DuplicateKeyError("Duplicate author name (UNIQUE constraint failed: native_authors.name)")

    @app_debug.get("/err/fk")
    async def err_fk_debug() -> dict[str, str]:
        raise ForeignKeyError("Referenced author does not exist (FOREIGN KEY constraint failed)")

    @app_debug.get("/err/integrity")
    async def err_integrity_debug() -> dict[str, str]:
        raise IntegrityError("Check constraint violated (CHECK constraint failed)")

    @app_debug.get("/err/multiple")
    async def err_multiple_debug() -> dict[str, str]:
        raise MultipleResultsFoundError("Sensitive SQL leak: SELECT * FROM secrets")

    @app_debug.get("/err/base")
    async def err_base_debug() -> dict[str, str]:
        raise RepositoryError("Detailed debug repository failure")

    async with AsyncTestClient(app_debug, raise_server_exceptions=False) as client:
        debug_expected = [
            ("/err/dup", 409, "Duplicate author name (UNIQUE constraint failed: native_authors.name)"),
            ("/err/fk", 422, "Referenced author does not exist (FOREIGN KEY constraint failed)"),
            ("/err/integrity", 409, "Check constraint violated (CHECK constraint failed)"),
            ("/err/multiple", 500, "Sensitive SQL leak: SELECT * FROM secrets"),
            ("/err/base", 500, "Detailed debug repository failure"),
        ]
        for path, status, expected_detail in debug_expected:
            resp = await client.get(path)
            assert resp.status_code == status
            assert PROBLEM_DETAILS_MEDIA_TYPE in resp.headers.get("content-type", "")
            assert resp.json()["detail"] == expected_detail


async def test_service_providers_filterset_service_group_and_validation() -> None:
    """Verify FilterSet, ServiceGroup scoped filters, ReadService, QueryService, and option rejections."""
    with pytest.raises(ImproperConfigurationError, match="ServiceGroup"):
        create_service_provider(_LibraryGroup, statement=select(_Author))
    with pytest.raises(ImproperConfigurationError, match="query services"):
        create_service_provider(_AsyncQuerySvc, statement=select(_Author))
    with pytest.raises(ImproperConfigurationError, match="query services"):
        create_service_provider(_SyncQuerySvc, uniquify=True)

    assert create_service_provider(_AuthorReadService).key is _AuthorReadService
    assert create_service_provider(_AsyncQuerySvc).key is _AsyncQuerySvc
    assert create_service_provider(_SyncQuerySvc).key is _SyncQuerySvc

    cfg = _make_async_sqlite_config()
    app = Vertebra(plugins=[AlchemyPlugin(config=cfg)])

    @app.get(
        "/filterset-authors",
        dependencies=create_service_dependencies(
            _AuthorAsyncService,
            key="authors_service",
            filters=_AuthorFilterSet,
        ),
    )
    async def list_via_filterset(
        authors_service: NamedDependency[_AuthorAsyncService],
        filters: NamedDependency[list[FilterSet[Any]]],
    ) -> OffsetPagination[_AuthorDTO]:
        rows, total = await authors_service.get_many_and_count(*filters)
        return authors_service.to_schema(rows, total=total, filters=filters, schema_type=_AuthorDTO)

    @app.get(
        "/library",
        dependencies=create_service_dependencies(
            _LibraryGroup,
            key="library",
            config=cfg,
            filters={
                "authors": {"pagination_type": "limit_offset", "pagination_size": 5},
                "books": {"pagination_type": "limit_offset", "pagination_size": 5},
            },
        ),
    )
    async def list_library(
        library: NamedDependency[_LibraryGroup],
        authors_filters: NamedDependency[list[FilterTypes]],
        books_filters: NamedDependency[list[FilterTypes]],
    ) -> dict[str, int]:
        authors, authors_total = await library.authors.get_many_and_count(*authors_filters)
        books, books_total = await library.books.get_many_and_count(*books_filters)
        return {
            "authors": len(authors),
            "authors_total": authors_total,
            "books": len(books),
            "books_total": books_total,
        }

    async with AsyncTestClient(app, raise_server_exceptions=False) as client:
        async with cfg.get_session() as session:
            author = _Author(name="Margaret Hamilton", country="US")
            session.add(author)
            await session.flush()
            session.add(_Book(title="Apollo Guidance", author_id=author.id))
            await session.commit()

        fs_resp = await client.get("/filterset-authors?name_contains=Hamilton")
        assert fs_resp.status_code == 200
        fs_body = fs_resp.json()
        assert fs_body["total"] == 1
        assert fs_body["items"][0]["name"] == "Margaret Hamilton"

        lib_resp = await client.get("/library")
        assert lib_resp.status_code == 200
        assert lib_resp.json() == {"authors": 1, "authors_total": 1, "books": 1, "books_total": 1}


async def test_openapi_emits_filter_params_pagination_refs_and_file_object() -> None:
    """Verify OpenAPISpecBuilder emits filter query params, Offset/CursorPagination refs, and FileObject schema."""
    cfg = _make_async_sqlite_config(pagination_cursor_secret="openapi-cursor-secret")
    plugin = AlchemyPlugin(config=cfg)
    app = Vertebra(
        plugins=[plugin],
        openapi_config=OpenAPIConfig(title="Alchemy Native API"),
    )

    @app.get(
        "/offset-authors",
        dependencies=create_service_dependencies(
            _AuthorAsyncService,
            key="authors_service",
            filters={
                "pagination_type": "limit_offset",
                "pagination_size": 25,
                "pagination_max_size": 100,
                "search": "name",
                "sort_fields": {"name", "id"},
            },
        ),
    )
    async def offset_authors(
        authors_service: NamedDependency[_AuthorAsyncService],
        filters: NamedDependency[list[FilterTypes]],
    ) -> OffsetPagination[_AuthorDTO]:
        rows, total = await authors_service.get_many_and_count(*filters)
        return authors_service.to_schema(rows, total=total, filters=filters, schema_type=_AuthorDTO)

    @app.get(
        "/cursor-authors",
        dependencies=create_service_dependencies(
            _AuthorAsyncService,
            key="authors_service",
            filters={
                "pagination_type": "cursor",
                "pagination_size": 10,
                "sort_fields": {"id", "name"},
                "sort_field": "id",
            },
        ),
    )
    async def cursor_authors(
        authors_service: NamedDependency[_AuthorAsyncService],
        filters: NamedDependency[list[FilterTypes]],
    ) -> CursorPagination[_AuthorDTO]:
        rows = await authors_service.get_many(*filters)
        return authors_service.to_schema(rows, filters=filters, schema_type=_AuthorDTO, pagination_type="cursor")

    @app.get("/attachment")
    async def get_attachment() -> FileObject:
        return FileObject(backend="default", filename="report.pdf")

    spec = OpenAPISpecBuilder.from_app(app).build()
    components = spec["components"]["schemas"]

    offset_op = spec["paths"]["/offset-authors"]["get"]
    offset_param_names = {p["name"] for p in offset_op["parameters"]}
    assert {"currentPage", "pageSize", "searchString", "orderBy", "sortOrder"} <= offset_param_names
    offset_resp_schema = offset_op["responses"]["200"]["content"]["application/json"]["schema"]
    assert offset_resp_schema["$ref"].startswith("#/components/schemas/OffsetPagination")
    offset_schema_key = offset_resp_schema["$ref"].rsplit("/", 1)[-1]
    assert offset_schema_key in components
    assert "_AuthorDTO" in components

    cursor_op = spec["paths"]["/cursor-authors"]["get"]
    cursor_param_names = {p["name"] for p in cursor_op["parameters"]}
    assert {"cursor", "pageSize", "orderBy", "sortOrder"} <= cursor_param_names
    cursor_resp_schema = cursor_op["responses"]["200"]["content"]["application/json"]["schema"]
    assert cursor_resp_schema["$ref"].startswith("#/components/schemas/CursorPagination")
    cursor_schema_key = cursor_resp_schema["$ref"].rsplit("/", 1)[-1]
    assert cursor_schema_key in components

    attachment_op = spec["paths"]["/attachment"]["get"]
    attachment_schema = attachment_op["responses"]["200"]["content"]["application/json"]["schema"]
    assert attachment_schema == {"$ref": "#/components/schemas/FileObject"}
    assert "FileObject" in components
    assert plugin.supports_type(FileObject) is True
    assert plugin.to_schema(FileObject)["type"] == "object"

    async with AsyncTestClient(app, raise_server_exceptions=False) as client:
        async with cfg.get_session() as session:
            session.add_all(
                [
                    _Author(name="Author A", country="US"),
                    _Author(name="Author B", country="UK"),
                    _Author(name="Author C", country="DE"),
                ]
            )
            await session.commit()

        page1 = await client.get("/cursor-authors?pageSize=2&orderBy=id")
        assert page1.status_code == 200
        body1 = page1.json()
        assert len(body1["items"]) == 2
        assert body1["has_next"] is True
        assert body1["next_cursor"] is not None

        page2 = await client.get(f"/cursor-authors?pageSize=2&orderBy=id&cursor={body1['next_cursor']}")
        assert page2.status_code == 200
        body2 = page2.json()
        assert len(body2["items"]) == 1
        assert body2["has_next"] is False

        bad_cursor = await client.get("/cursor-authors?pageSize=2&orderBy=id&cursor=not-a-valid-cursor")
        assert bad_cursor.status_code == 400
        assert PROBLEM_DETAILS_MEDIA_TYPE in bad_cursor.headers.get("content-type", "")


def test_vtb_db_cli_group_all_19_commands_and_show_config(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify vtb db mounts all 19 Advanced Alchemy commands, show-config, and shell --help."""
    assert len(db_group.commands) == 19
    assert "shell" in db_group.commands
    assert "show-config" in db_group.commands

    cfg = AsyncAlchemyConfig(connection_string="sqlite:///:memory:", bind_key="primary")
    app = Vertebra(plugins=[AlchemyPlugin(config=cfg)])
    mod_name = "_test_vtb_db_cli_app_mod"
    fake_mod = types.ModuleType(mod_name)
    cast("Any", fake_mod).app = app
    cast("Any", fake_mod).db_cfg = cfg
    monkeypatch.setitem(sys.modules, mod_name, fake_mod)

    runner = CliRunner()
    assert isinstance(root_cli, VertebraExtensionGroup)
    help_res = runner.invoke(root_cli, ["--app", f"{mod_name}:app", "db", "--help"])
    assert help_res.exit_code == 0, help_res.output
    for expected_cmd in ("upgrade", "downgrade", "make-migrations", "show-config", "shell"):
        assert expected_cmd in help_res.output

    show_res = runner.invoke(root_cli, ["--app", f"{mod_name}:app", "db", "show-config"])
    assert show_res.exit_code == 0, show_res.output
    assert "primary" in show_res.output

    shell_help = runner.invoke(root_cli, ["--app", f"{mod_name}:app", "db", "shell", "--help"])
    assert shell_help.exit_code == 0, shell_help.output
    assert "--plain" in shell_help.output

    standalone_res = runner.invoke(db_group, ["show-config", "--config", f"{mod_name}:db_cfg"])
    assert standalone_res.exit_code == 0, standalone_res.output
    assert "primary" in standalone_res.output


def test_plugin_factory_vertebra_host_env_pyproject_and_zero_copy_cursor_pagination(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify framework='vertebra', zero-arg env/pyproject config loading, lazy exports, and cursor zero-copy."""
    async_cfg = create_async_alchemy_config("sqlite:///:memory:", framework="vertebra")
    sync_cfg = create_sync_alchemy_config("sqlite:///:memory:", framework="vertebra")
    assert isinstance(async_cfg, AsyncAlchemyConfig)
    assert isinstance(sync_cfg, SyncAlchemyConfig)
    assert async_cfg.connection_string == "sqlite+vertebra_async:///:memory:"
    assert sync_cfg.connection_string == "sqlite+vertebra:///:memory:"

    monkeypatch.setenv("ADVANCED_ALCHEMY_CONNECTION_STRING", "sqlite:///:memory:")
    env_async = create_async_alchemy_config(framework="vertebra")
    env_sync = create_sync_alchemy_config(framework="vertebra")
    assert isinstance(env_async, AsyncAlchemyConfig)
    assert isinstance(env_sync, SyncAlchemyConfig)
    assert env_async.connection_string == "sqlite+vertebra_async:///:memory:"
    assert env_sync.connection_string == "sqlite+vertebra:///:memory:"

    monkeypatch.delenv("ADVANCED_ALCHEMY_CONNECTION_STRING", raising=False)
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text(
        '[tool.advanced-alchemy]\nconnection_string = "sqlite:///:memory:"\n',
        encoding="utf-8",
    )
    monkeypatch.chdir(tmp_path)
    toml_async = create_async_alchemy_config(framework="vertebra")
    assert isinstance(toml_async, AsyncAlchemyConfig)
    assert toml_async.connection_string == "sqlite+vertebra_async:///:memory:"

    rows = [
        _Author(id=1, name="Ada", country="UK"),
        _Author(id=2, name="Grace", country="US"),
        _Author(id=3, name="Alan", country="UK"),
    ]
    sync_engine = sync_cfg.get_engine()
    try:
        with Session(sync_engine) as sess:
            svc = _AuthorSyncService(session=sess)
            cursor_filter = CursorFilter([("id", "asc")], limit=2)
            cursor_page = svc.to_schema(
                rows,
                filters=[cursor_filter],
                schema_type=_AuthorDTO,
                pagination_type="cursor",
            )
            assert isinstance(cursor_page, CursorPagination)
            assert cursor_page.has_next is True
            assert cursor_page.next_cursor is not None
            assert list(cursor_page.items) == [
                _AuthorDTO(id=1, name="Ada", country="UK"),
                _AuthorDTO(id=2, name="Grace", country="US"),
            ]

            raw_page = CursorPagination(
                items=rows[:2],
                limit=2,
                next_cursor="tok",
                previous_cursor=None,
                has_next=True,
                has_previous=False,
            )
            projected_page = svc.to_schema(raw_page, schema_type=_AuthorDTO)
            assert isinstance(projected_page, CursorPagination)
            assert projected_page.next_cursor == "tok"
            assert list(projected_page.items) == [
                _AuthorDTO(id=1, name="Ada", country="UK"),
                _AuthorDTO(id=2, name="Grace", country="US"),
            ]
    finally:
        sync_engine.dispose()

    assert alchemy_pkg.AlchemyPlugin is AlchemyPlugin
    assert alchemy_pkg.AsyncAlchemyConfig is AsyncAlchemyConfig
    assert alchemy_pkg.SyncAlchemyConfig is SyncAlchemyConfig
    assert alchemy_pkg.AlchemyConfig is AlchemyConfig
    assert alchemy_pkg.DependencyDefaults is DependencyDefaults
    assert alchemy_pkg.FilterConfig is FilterConfig
    assert alchemy_pkg.OffsetPagination is OffsetPagination
    assert alchemy_pkg.CursorPagination is CursorPagination
    assert alchemy_pkg.create_filter_dependencies is create_filter_dependencies
    assert isinstance(create_filter_dependencies({"pagination_type": "limit_offset"}), dict)
    seq_check: Sequence[AlchemyConfig] = (async_cfg, sync_cfg)
    assert len(seq_check) == 2


async def test_commit_modes_direct_submit_user_exc_handler_and_filter_variants() -> None:
    """Verify commit_mode overrides, direct-submit session finalization, user exception precedence, and extra filters."""
    cfg = _make_async_sqlite_config(
        commit_mode="autocommit_include_redirect",
        extra_commit_statuses={418},
        extra_rollback_statuses={202},
    )
    plugin = AlchemyPlugin(config=cfg)

    def custom_repo_handler(request: Any, exc: RepositoryError) -> Response:
        req_id = request.request_id if request is not None else 0
        return Response(status=410, body=f"custom:{exc.detail}".encode(), request_id=req_id)

    app = Vertebra(
        plugins=[plugin],
        exception_handlers={RepositoryError: custom_repo_handler},
    )
    assert not app._before_send
    assert not app._after_exception

    @app.post(
        "/redirect-create",
        dependencies=create_service_dependencies(_AuthorAsyncService, key="authors_service"),
    )
    async def redirect_create(
        payload: _CreateAuthorPayload,
        authors_service: NamedDependency[_AuthorAsyncService],
    ) -> Response:
        await authors_service.create({"name": payload.name, "country": payload.country}, auto_commit=False)
        return Response(status=303, body=b"", headers=[("location", "/authors")])

    @app.post(
        "/rollback-202",
        dependencies=create_service_dependencies(_AuthorAsyncService, key="authors_service"),
    )
    async def rollback_202(
        payload: _CreateAuthorPayload,
        authors_service: NamedDependency[_AuthorAsyncService],
    ) -> Response:
        await authors_service.create({"name": payload.name, "country": payload.country}, auto_commit=False)
        return Response(status=202, body=b"{}")

    @app.post(
        "/direct-submit",
        dependencies=create_service_dependencies(_AuthorAsyncService, key="authors_service"),
    )
    async def direct_submit_create(
        payload: _CreateAuthorPayload,
        authors_service: NamedDependency[_AuthorAsyncService],
    ) -> tuple[int, dict[str, str], bytes]:
        await authors_service.create({"name": payload.name, "country": payload.country}, auto_commit=False)
        return (201, {"content-type": "text/plain"}, b"created")

    @app.get("/custom-exc")
    async def custom_exc_route() -> dict[str, str]:
        raise NotFoundError("override-me")

    async with AsyncTestClient(app, raise_server_exceptions=False) as client:
        r_redir = await client.post("/redirect-create", json={"name": "Redirect Author", "country": "US"})
        assert r_redir.status_code == 303

        r_202 = await client.post("/rollback-202", json={"name": "Rolled Back 202", "country": "US"})
        assert r_202.status_code == 202

        r_direct = await client.post("/direct-submit", json={"name": "Direct Author", "country": "UK"})
        assert r_direct.status_code == 201

        r_custom = await client.get("/custom-exc")
        assert r_custom.status_code == 410
        assert r_custom.content == b"custom:override-me"

        async with cfg.get_session() as session:
            names = sorted((await session.scalars(select(_Author.name))).all())
            assert names == ["Direct Author", "Redirect Author"]
        assert not app._before_send

    rich_filters = create_filter_dependencies(
        {
            "id_filter": int,
            "created_at": True,
            "updated_at": True,
            "in_fields": ["country"],
            "not_in_fields": ["name"],
            "boolean_fields": ["active"],
            "choice_fields": [("country", ("US", "UK"))],
            "alias_generator": "snake_case",
        },
        DependencyDefaults(prefix="catalog"),
    )
    assert "catalog_filters" in rich_filters
    assert "catalog_id_filter" in rich_filters
    assert "catalog_country_in_filter" in rich_filters
    assert "catalog_name_not_in_filter" in rich_filters
    assert "catalog_active_boolean_filter" in rich_filters
    assert "catalog_country_choices_filter" in rich_filters


async def test_alchemy_route_scoped_teardown_cancelled_and_cached_session_maker() -> None:
    """Verify ADR-011 route_requires_session_teardown, di_context teardown on 2xx/5xx/CancelledError, and cached sessionmaker."""
    async_cfg = _make_async_sqlite_config(commit_mode="autocommit")
    sync_cfg = _make_sync_sqlite_config(commit_mode="autocommit")
    async_plugin = AlchemyPlugin(config=async_cfg)
    app = Vertebra(plugins=[async_plugin])

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.post("/authors", status_code=201)
    async def create_author(
        payload: _CreateAuthorPayload,
        db_session: NamedDependency[AsyncSession],
    ) -> dict[str, str]:
        db_session.add(_Author(name=payload.name, country=payload.country))
        return {"name": payload.name}

    @app.post("/authors-500")
    async def create_author_500(
        payload: _CreateAuthorPayload,
        db_session: NamedDependency[AsyncSession],
    ) -> Response:
        db_session.add(_Author(name=payload.name, country=payload.country))
        return Response(status=500, body=b"{}")

    assert not app._before_send
    assert not app._after_exception
    assert not async_plugin.route_requires_session_teardown(app.dependency_registry, ())
    assert async_plugin.route_requires_session_teardown(app.dependency_registry, ("db_session",))
    assert async_plugin.route_requires_session_teardown(app.dependency_registry, (AsyncSession,))
    assert async_plugin.route_requires_session_teardown(app.dependency_registry, (), has_di_context=True)

    maker_calls = 0
    orig_create_maker = async_cfg.create_session_maker

    def _counted_create_maker() -> Any:
        nonlocal maker_calls
        maker_calls += 1
        return orig_create_maker()

    cast("Any", async_cfg).create_session_maker = _counted_create_maker

    async with AsyncTestClient(app, raise_server_exceptions=False) as client:
        assert (await client.get("/health")).status_code == 200
        assert (await client.post("/authors", json={"name": "First", "country": "US"})).status_code == 201
        assert (await client.post("/authors", json={"name": "Second", "country": "US"})).status_code == 201
        assert (await client.post("/authors-500", json={"name": "Failed500", "country": "US"})).status_code == 500
        assert maker_calls == 1

        with pytest.raises(asyncio.CancelledError):
            async with DIContext(
                app.dependency_registry,
                "request",
                parent=app.dependency_context,
                allow_lazy_seeds=True,
            ) as req_ctx:
                session = await req_ctx.solve("db_session")
                close_calls = 0
                orig_close = session.close

                async def _counted_close() -> None:
                    nonlocal close_calls
                    close_calls += 1
                    await orig_close()

                session.close = _counted_close
                session.add(_Author(name="Cancelled Async", country="US"))
                await session.flush()
                raise asyncio.CancelledError

        assert close_calls == 1

        async with async_cfg.get_session() as verify_async:
            names = sorted((await verify_async.scalars(select(_Author.name))).all())
            assert names == ["First", "Second"]

    sync_plugin = AlchemyPlugin(config=sync_cfg)
    sync_app = Vertebra(plugins=[sync_plugin])
    await sync_app.startup()
    try:
        assert not sync_app._before_send
        assert sync_plugin.route_requires_session_teardown(sync_app.dependency_registry, (Session,))
        with (
            pytest.raises(asyncio.CancelledError),
            DIContext(
                sync_app.dependency_registry,
                "request",
                parent=sync_app.dependency_context,
                allow_lazy_seeds=True,
            ) as sync_ctx,
        ):
            sync_session = sync_ctx.solve_sync("db_session")
            sync_close_calls = 0
            orig_sync_close = sync_session.close

            def _counted_sync_close() -> None:
                nonlocal sync_close_calls
                sync_close_calls += 1
                orig_sync_close()

            sync_session.close = _counted_sync_close
            sync_session.add(_Author(name="Cancelled Sync", country="US"))
            sync_session.flush()
            raise asyncio.CancelledError

        assert sync_close_calls == 1
        with sync_cfg.get_session() as verify_sync:
            assert list(verify_sync.scalars(select(_Author.name)).all()) == []
    finally:
        await sync_app.shutdown()
