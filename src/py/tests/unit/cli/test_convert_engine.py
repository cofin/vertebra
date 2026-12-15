"""Unit tests for the Litestar-to-Vertebra source-span-preserving AST codemod engine."""

import ast
from pathlib import Path
from typing import cast

import msgspec
import pytest

from vertebra.cli._convert import (
    DEFAULT_EXCLUDED_DIRS,
    ConversionDiagnostic,
    ConversionMode,
    ConversionReport,
    FileConversionResult,
    convert_path,
    convert_source,
)


def test_report_models_are_frozen_and_msgspec_serializable() -> None:
    """Report structs serialize cleanly via msgspec and enforce immutability."""
    diag = ConversionDiagnostic(
        path="app.py",
        line=10,
        column=4,
        code="VTB101",
        severity="info",
        message="Post default status code differs.",
        suggestion="Pass status_code=201.",
    )
    file_res = FileConversionResult(
        path="app.py",
        output_path="out/app.py",
        changed=True,
        written=True,
        transforms_applied=3,
        diff="--- a/app.py\n+++ b/app.py\n",
        diagnostics=(diag,),
    )
    report = ConversionReport(
        target="app.py",
        mode="output",
        files_scanned=1,
        files_changed=1,
        files_written=1,
        transforms_applied=3,
        info_count=1,
        warning_count=0,
        unconvertible_count=0,
        files=(file_res,),
    )

    encoded = msgspec.json.encode(report)
    decoded = msgspec.json.decode(encoded, type=ConversionReport)
    assert decoded == report

    field_name = "code"
    with pytest.raises(AttributeError):
        setattr(diag, field_name, "VTB999")


def test_core_imports_split_request_response_and_rename_litestar() -> None:
    """Core Litestar imports split Request/Response to vertebra._vertebra and rename Litestar to Vertebra."""
    source = (
        "from litestar import Controller, Litestar, Request, Response, Router, State, delete, get, head, options, patch, post, put, route\n"
        "\n"
        "\n"
        "def build_app() -> Litestar:\n"
        "    app: Litestar = Litestar(route_handlers=[])\n"
        "    return app\n"
    )
    converted, result = convert_source(source, path="app.py")

    assert result.changed is True
    assert result.transforms_applied > 0
    assert (
        "from vertebra import Controller, Router, State, Vertebra, delete, get, head, options, patch, post, put, route"
        in converted
    )
    assert "from vertebra._vertebra import Request, Response" in converted
    assert "def build_app() -> Vertebra:" in converted
    assert "app: Vertebra = Vertebra(route_handlers=[])" in converted
    ast.parse(converted)


def test_aliased_litestar_import_preserves_local_alias() -> None:
    """Explicit ``as`` aliases rewrite the imported symbol without clobbering local alias usages."""
    source = "from litestar import Litestar as App\n\ndef create() -> App:\n    return App(lifespan=[])\n"
    converted, result = convert_source(source, path="alias.py")

    assert result.changed is True
    assert "from vertebra import Vertebra as App" in converted
    assert "def create() -> App:" in converted
    assert "return App(lifespan=[])" in converted
    assert any(d.code == "VTB203" and d.severity == "warning" for d in result.diagnostics)
    ast.parse(converted)


def test_indented_type_checking_split_import_preserves_indentation() -> None:
    """Indented multi-target imports inside TYPE_CHECKING preserve indentation across all emitted lines."""
    source = (
        "from typing import TYPE_CHECKING\n"
        "\n"
        "if TYPE_CHECKING:\n"
        "    from litestar import Litestar, Request, Response\n"
        "\n"
        "def helper(app: 'Litestar', req: 'Request') -> 'Response':\n"
        "    raise NotImplementedError\n"
    )
    converted, result = convert_source(source, path="typed.py")

    assert result.changed is True
    assert (
        "if TYPE_CHECKING:\n    from vertebra import Vertebra\n    from vertebra._vertebra import Request, Response\n"
    ) in converted
    assert "app: 'Vertebra'" in converted
    ast.parse(converted)


def test_provide_rewrites_and_never_emits_lowercase_provide() -> None:
    """Provide calls map to Provider with explicit scope and never emit stale lowercase provide()."""
    source = (
        "from litestar import Litestar\n"
        "from litestar.di import Provide\n"
        "\n"
        "def get_db() -> str:\n"
        "    return 'db'\n"
        "\n"
        "DYNAMIC_CACHE = True\n"
        "\n"
        "app = Litestar(\n"
        "    dependencies={\n"
        "        'a': Provide(get_db),\n"
        "        'b': Provide(get_db, use_cache=True),\n"
        "        'c': Provide(get_db, use_cache=False),\n"
        "        'd': Provide(get_db, use_cache=False, sync_to_thread=True),\n"
        "        'e': Provide(dependency=get_db, sync_to_thread=False),\n"
        "        'f': Provide(get_db, use_cache=DYNAMIC_CACHE),\n"
        "    }\n"
        ")\n"
    )
    converted, result = convert_source(source, path="di.py")

    assert result.changed is True
    assert "from vertebra import Provider" in converted
    assert "'a': Provider(get_db, scope=\"handler\")" in converted
    assert "'b': Provider(get_db, scope=\"request\")" in converted
    assert "'c': Provider(get_db, scope=\"handler\")" in converted
    assert "'d': Provider(get_db, scope=\"handler\", sync_to_thread=True)" in converted
    assert "'e': Provider(get_db, scope=\"handler\", sync_to_thread=False)" in converted
    assert "'f': Provider(get_db, use_cache=DYNAMIC_CACHE)" in converted
    assert "provide(" not in converted

    warnings = [d for d in result.diagnostics if d.code == "VTB201"]
    assert len(warnings) == 1
    assert warnings[0].severity == "warning"
    ast.parse(converted)


def test_provide_aliased_import_rewrite() -> None:
    """Aliased Provide imports keep their local alias while adding scope."""
    source = (
        "from litestar.di import Provide as P\n"
        "\n"
        "def dep() -> int:\n"
        "    return 1\n"
        "\n"
        "provider = P(dep, use_cache=False)\n"
    )
    converted, result = convert_source(source, path="di_alias.py")

    assert result.changed is True
    assert "from vertebra import Provider as P" in converted
    assert 'provider = P(dep, scope="handler")' in converted
    ast.parse(converted)


def test_parameter_rewrites_import_only_emitted_descriptors() -> None:
    """Parameter calls rewrite to typed descriptors and import only emitted classes."""
    source = (
        "from typing import Annotated\n"
        "from litestar import get\n"
        "from litestar.params import Body, Dependency, Parameter\n"
        "\n"
        "@get('/search')\n"
        "async def search(\n"
        "    q: Annotated[str, Parameter(query='q', min_length=2)],\n"
        "    token: Annotated[str, Parameter(header='x-token')],\n"
        "    sid: Annotated[str | None, Parameter(cookie='sid', default=None)] = None,\n"
        ") -> dict[str, str | None]:\n"
        "    return {'q': q, 'token': token, 'sid': sid}\n"
    )
    converted, result = convert_source(source, path="params.py")

    assert result.changed is True
    assert "from vertebra import Body, CookieParameter, Dependency, HeaderParameter, QueryParameter" in converted
    assert "PathParameter" not in converted
    assert "QueryParameter('q', min_length=2)" in converted
    assert "HeaderParameter('x-token')" in converted
    assert "CookieParameter('sid', default=None)" in converted
    ast.parse(converted)


def test_bare_parameter_emits_warning_and_keeps_import() -> None:
    """Bare Parameter() without a location keyword emits VTB202 warning without breaking imports."""
    source = (
        "from typing import Annotated\n"
        "from litestar import get\n"
        "from litestar.params import Parameter\n"
        "\n"
        "@get('/items')\n"
        "async def items(\n"
        "    page: Annotated[int, Parameter(query='page', ge=1)] = 1,\n"
        "    limit: Annotated[int, Parameter(default=20, le=100)] = 20,\n"
        ") -> dict[str, int]:\n"
        "    return {'page': page, 'limit': limit}\n"
    )
    converted, result = convert_source(source, path="bare_param.py")

    assert "from vertebra import QueryParameter" in converted
    assert "from litestar.params import Parameter" in converted
    assert "QueryParameter('page', ge=1)" in converted
    assert "Parameter(default=20, le=100)" in converted
    vtb202 = [d for d in result.diagnostics if d.code == "VTB202"]
    assert len(vtb202) == 1
    assert vtb202[0].severity == "warning"
    ast.parse(converted)


def test_body_data_parameter_rewritten_only_for_unmarked_payloads() -> None:
    """data parameters on @post/@put/@patch wrap non-excluded annotations in RequestBody and add import."""
    source = (
        "from typing import Annotated\n"
        "from litestar import Request, State, get, patch, post, put\n"
        "from litestar.params import Body, Dependency\n"
        "\n"
        "class UserPayload:\n"
        "    pass\n"
        "\n"
        "@post('/users', status_code=201)\n"
        "async def create_user(data: UserPayload) -> UserPayload:\n"
        "    return data\n"
        "\n"
        "@put('/users/{uid:int}')\n"
        "async def replace_user(data: 'UserPayload') -> UserPayload:\n"
        "    return data\n"
        "\n"
        "@patch('/users/{uid:int}')\n"
        "async def update_user(data: UserPayload | None = None) -> UserPayload | None:\n"
        "    return data\n"
        "\n"
        "@post('/already-body', status_code=201)\n"
        "async def explicit_body(data: Annotated[UserPayload, Body()]) -> UserPayload:\n"
        "    return data\n"
        "\n"
        "@post('/default-body', status_code=201)\n"
        "async def default_body(data: UserPayload = Body()) -> UserPayload:\n"
        "    return data\n"
        "\n"
        "@post('/dep-body', status_code=201)\n"
        "async def dep_data(data: Annotated[UserPayload, Dependency()]) -> UserPayload:\n"
        "    return data\n"
        "\n"
        "@post('/req-state', status_code=201)\n"
        "async def req_data(data: Request) -> None:\n"
        "    return None\n"
        "\n"
        "@post('/state-data', status_code=201)\n"
        "async def state_data(data: State) -> None:\n"
        "    return None\n"
        "\n"
        "@get('/get-data')\n"
        "async def get_data(data: UserPayload) -> UserPayload:\n"
        "    return data\n"
    )
    converted, result = convert_source(source, path="bodies.py")

    assert result.changed is True
    assert "RequestBody" in converted.splitlines()[1]
    assert "async def create_user(data: RequestBody[UserPayload]) -> UserPayload:" in converted
    assert "async def replace_user(data: 'RequestBody[UserPayload]') -> UserPayload:" in converted
    assert "async def update_user(data: RequestBody[UserPayload | None] = None)" in converted
    assert "async def explicit_body(data: Annotated[UserPayload, Body()])" in converted
    assert "async def default_body(data: UserPayload = Body())" in converted
    assert "async def dep_data(data: Annotated[UserPayload, Dependency()])" in converted
    assert "async def req_data(data: Request)" in converted
    assert "async def state_data(data: State)" in converted
    assert "async def get_data(data: UserPayload)" in converted
    ast.parse(converted)


def test_exceptions_configs_stores_testing_channels_alchemy_and_ecosystem_rewrites() -> None:
    """All mapped Litestar submodules, Advanced Alchemy plugins, and ecosystem packages rewrite accurately."""
    source = (
        "from litestar.exceptions import (\n"
        "    ClientException,\n"
        "    HTTPException,\n"
        "    ImproperlyConfiguredException,\n"
        "    InternalServerException,\n"
        "    MethodNotAllowedException,\n"
        "    NotAuthorizedException,\n"
        "    NotFoundException,\n"
        "    PermissionDeniedException,\n"
        "    ServerException,\n"
        "    ServiceUnavailableException,\n"
        "    TooManyRequestsException,\n"
        "    ValidationException,\n"
        ")\n"
        "from litestar.config.cors import CORSConfig\n"
        "from litestar.config.compression import CompressionConfig\n"
        "from litestar.config.allowed_hosts import AllowedHostsConfig\n"
        "from litestar.middleware.session.server_side import ServerSideSessionConfig\n"
        "from litestar.plugins.problem_details import ProblemDetailsConfig, ProblemDetailsException, ProblemDetailsPlugin\n"
        "from litestar.openapi.config import OpenAPIConfig\n"
        "from litestar.logging import LoggingConfig\n"
        "from litestar.middleware.logging import LoggingMiddlewareConfig\n"
        "from litestar.stores.memory import MemoryStore\n"
        "from litestar.stores.redis import RedisStore\n"
        "from litestar.testing import AsyncTestClient, TestClient, create_async_test_client, create_test_client\n"
        "from litestar.channels import ChannelsPlugin\n"
        "from litestar.channels.backends.memory import MemoryChannelsBackend\n"
        "from litestar.channels.backends.redis import RedisChannelsBackend\n"
        "from advanced_alchemy.extensions.litestar import SQLAlchemyAsyncConfig, SQLAlchemyInitPlugin, SQLAlchemyPlugin\n"
        "from litestar_security import SecurityPlugin\n"
        "from litestar_queues import QueuePlugin\n"
        "from litestar_email import EmailPlugin\n"
        "from litestar_htmx import HTMXPlugin\n"
        "from litestar_vite import VitePlugin\n"
        "from litestar_vite.inertia import InertiaConfig\n"
        "from litestar_autowire import AutowirePlugin\n"
        "from litestar_mcp import LitestarMCP\n"
        "\n"
        "def setup() -> None:\n"
        "    mw = LoggingMiddlewareConfig()\n"
        "    plugin = SQLAlchemyPlugin(config=SQLAlchemyAsyncConfig())\n"
        "    init_plugin = SQLAlchemyInitPlugin(config=SQLAlchemyAsyncConfig())\n"
        "    client = TestClient(app=None)\n"
        "    try:\n"
        "        raise ImproperlyConfiguredException('bad')\n"
        "    except ImproperlyConfiguredException:\n"
        "        pass\n"
    )
    converted, result = convert_source(source, path="ecosystem.py")

    assert result.changed is True
    assert "from vertebra.typing import ImproperConfigurationError" in converted
    assert "HTTPException" in converted
    assert "TooManyRequestsException" in converted
    assert "from vertebra import CORSConfig" in converted
    assert "from vertebra import CompressionConfig" in converted
    assert "from vertebra import AllowedHostsConfig" in converted
    assert "from vertebra import ServerSideSessionConfig" in converted
    assert "from vertebra import ProblemDetailsConfig, ProblemDetailsException, ProblemDetailsPlugin" in converted
    assert "from vertebra.framework.openapi import OpenAPIConfig" in converted
    assert "from vertebra.telemetry.logger import LoggingConfig" in converted
    assert "from vertebra import RequestLoggingConfig" in converted
    assert "from vertebra.framework.stores import MemoryStore" in converted
    assert "from vertebra.framework.stores import RedisStore" in converted
    assert (
        "from vertebra.testing import AsyncTestClient, SyncTestClient, create_async_test_client, create_test_client"
        in converted
    )
    assert "from vertebra.framework.realtime.channels import ChannelsPlugin" in converted
    assert "from litestar.channels.backends.memory import MemoryChannelsBackend" in converted
    assert "from litestar.channels.backends.redis import RedisChannelsBackend" in converted
    assert "from vertebra.extensions.alchemy import AlchemyPlugin" in converted
    assert "from advanced_alchemy.extensions.litestar import SQLAlchemyAsyncConfig" in converted
    assert "from vertebra.framework.security import SecurityPlugin" in converted
    assert "from vertebra.framework.queues import QueuePlugin" in converted
    assert "from vertebra.framework.email import EmailPlugin" in converted
    assert "from vertebra.framework.frontend.htmx import HTMXPlugin" in converted
    assert "from vertebra.framework.frontend.vite import VitePlugin" in converted
    assert "from vertebra.framework.frontend.inertia import InertiaConfig" in converted
    assert "from vertebra.framework.autowire import AutowirePlugin" in converted
    assert "from vertebra.agent.mcp import LitestarMCP" in converted

    assert "mw = RequestLoggingConfig()" in converted
    assert "plugin = AlchemyPlugin(config=SQLAlchemyAsyncConfig())" in converted
    assert "init_plugin = AlchemyPlugin(config=SQLAlchemyAsyncConfig())" in converted
    assert "client = SyncTestClient(app=None)" in converted
    assert "raise ImproperConfigurationError('bad')" in converted
    assert "except ImproperConfigurationError:" in converted

    assert any(d.code == "VTB103" and d.severity == "info" for d in result.diagnostics)
    channel_warnings = [d for d in result.diagnostics if d.code == "VTB211"]
    assert len(channel_warnings) == 2
    assert all(d.severity == "warning" for d in channel_warnings)
    ast.parse(converted)


def test_unconvertible_constructs_are_flagged_and_never_dropped() -> None:
    """All unconvertible Litestar imports and kwargs emit unconvertible diagnostics without dropping code."""
    source = (
        "from litestar import Controller, Litestar, websocket\n"
        "from litestar.dto import DataclassDTO\n"
        "from litestar.template.config import TemplateConfig\n"
        "from litestar.middleware.base import AbstractMiddleware, DefineMiddleware\n"
        "from litestar.handlers.websocket_handlers import WebsocketListener\n"
        "from litestar.security.jwt import JWTAuth, OAuth2PasswordBearerAuth\n"
        "from litestar.datastructures import UploadFile\n"
        "from litestar.background_tasks import BackgroundTask, BackgroundTasks\n"
        "\n"
        "class UserController(Controller):\n"
        "    path = '/users'\n"
        "    dto = DataclassDTO\n"
        "    return_dto = DataclassDTO\n"
        "    request_class = object\n"
        "    response_class = object\n"
        "\n"
        "app = Litestar(\n"
        "    route_handlers=[UserController],\n"
        "    dto=DataclassDTO,\n"
        "    return_dto=DataclassDTO,\n"
        "    template_config=TemplateConfig,\n"
        "    response_cache_config=object(),\n"
        "    request_class=object,\n"
        "    response_class=object,\n"
        ")\n"
    )
    converted, result = convert_source(source, path="unconvertible.py")

    assert "from vertebra import Controller, Vertebra" in converted
    assert "from litestar import websocket" in converted
    assert "from litestar.dto import DataclassDTO" in converted
    assert "from litestar.template.config import TemplateConfig" in converted
    assert "from litestar.middleware.base import AbstractMiddleware, DefineMiddleware" in converted
    assert "from litestar.handlers.websocket_handlers import WebsocketListener" in converted
    assert "from litestar.security.jwt import JWTAuth, OAuth2PasswordBearerAuth" in converted
    assert "from litestar.datastructures import UploadFile" in converted
    assert "from litestar.background_tasks import BackgroundTask, BackgroundTasks" in converted

    unconvertible_codes = {d.code for d in result.diagnostics if d.severity == "unconvertible"}
    assert unconvertible_codes == {
        "VTB301",
        "VTB302",
        "VTB303",
        "VTB304",
        "VTB305",
        "VTB306",
        "VTB307",
        "VTB308",
        "VTB309",
    }
    ast.parse(converted)


def test_warning_and_info_diagnostics_cover_hooks_state_reserved_params_and_status_codes() -> None:
    """All behavioral warnings and info diagnostics fire accurately without false positives."""
    source = (
        "from litestar import Litestar, State, delete, get, post\n"
        "from litestar.status_codes import HTTP_200_OK\n"
        "from litestar.response import File, Redirect, Response, Stream, Template\n"
        "from litestar.static_files import create_static_files_router\n"
        "\n"
        "@post('/items')\n"
        "async def create_item(state: State, request, headers, query, cookies, body) -> dict[str, object]:\n"
        "    db = state.db\n"
        "    ok = state.get('ok')\n"
        "    return {'db': db, 'ok': ok, 'status': HTTP_200_OK}\n"
        "\n"
        "@post('/explicit', status_code=201)\n"
        "async def create_explicit(state: State) -> object:\n"
        "    return state.get('x')\n"
        "\n"
        "@delete('/items/{item_id:int}')\n"
        "async def remove_item(state) -> None:\n"
        "    return None\n"
        "\n"
        "@delete('/items-explicit/{item_id:int}', status_code=204)\n"
        "async def remove_explicit() -> None:\n"
        "    return None\n"
        "\n"
        "@get('/ok')\n"
        "async def ok_handler(state: State) -> list[str]:\n"
        "    return list(state.keys())\n"
        "\n"
        "app = Litestar(\n"
        "    route_handlers=[create_item, create_explicit, remove_item, remove_explicit, ok_handler],\n"
        "    lifespan=[],\n"
        "    static_files_config=[],\n"
        "    logging_config=None,\n"
        "    before_request=None,\n"
        "    after_request=None,\n"
        "    after_response=None,\n"
        ")\n"
    )
    converted, result = convert_source(source, path="warnings.py")

    assert "from vertebra._vertebra import Response" in converted
    assert "from litestar.response import File, Redirect, Stream, Template" in converted

    by_code: dict[str, list[ConversionDiagnostic]] = {}
    for diag in result.diagnostics:
        by_code.setdefault(diag.code, []).append(diag)

    assert len(by_code["VTB101"]) == 1
    assert by_code["VTB101"][0].severity == "info"
    assert len(by_code["VTB102"]) == 1
    assert by_code["VTB102"][0].severity == "info"
    assert len(by_code["VTB203"]) == 1
    assert len(by_code["VTB204"]) == 2
    assert len(by_code["VTB205"]) == 1
    assert len(by_code["VTB206"]) == 3
    assert len(by_code["VTB207"]) == 1
    assert "state.db" in by_code["VTB207"][0].message
    assert len(by_code["VTB208"]) == 6
    assert len(by_code["VTB209"]) == 1
    assert len(by_code["VTB210"]) == 4
    ast.parse(converted)


def test_request_body_import_survives_rewriting_first_statement() -> None:
    """A new import and a replacement can both start at character zero."""
    source = (
        "from litestar.response import Response\n"
        "import litestar as ls\n"
        "@ls.post('/items')\n"
        "def create(data: int) -> Response: ...\n"
    )
    converted, result = convert_source(source, path="create.py")
    assert converted.startswith("from vertebra import RequestBody\nfrom vertebra._vertebra import Response\n")
    assert "def create(data: RequestBody[int]) -> Response:" in converted
    assert result.transforms_applied == 3
    ast.parse(converted)


def test_source_preservation_comments_quotes_blank_lines_and_utf8_multibyte() -> None:
    """Untouched comments, blank lines, quotes, and same-line multibyte UTF-8 offsets remain exact."""
    source = (
        "# Top header comment with café 🚀 日本語\n"
        "from litestar import Litestar, get, post\n"
        "from litestar.di import Provide\n"
        "from litestar.params import Parameter\n"
        "\n"
        "\n"
        "# Keep single quotes and trailing comments untouched\n"
        "LABEL = 'héllo 🚀 日本語'; app = Litestar(dependencies={'db': Provide(lambda: '日本語', use_cache=True)})\n"
        "\n"
        "@post('/utf8')\n"
        "async def greet(prefix: str = Parameter(query='🚀_prefix'), data: dict[str, str] = ...) -> str:\n"
        "    note = 'café'  # inline comment preserved\n"
        "    return f'{prefix}-{note}-{data}'\n"
    )
    converted, result = convert_source(source, path="utf8.py", include_diff=True)

    assert result.changed is True
    assert "# Top header comment with café 🚀 日本語\n" in converted
    assert "# Keep single quotes and trailing comments untouched\n" in converted
    assert "note = 'café'  # inline comment preserved\n" in converted
    assert (
        "LABEL = 'héllo 🚀 日本語'; app = Vertebra(dependencies={'db': Provider(lambda: '日本語', scope=\"request\")})\n"
        in converted
    )
    assert "QueryParameter('🚀_prefix')" in converted
    assert "data: RequestBody[dict[str, str]] = ..." in converted
    assert "--- a/utf8.py" in result.diff
    assert "+++ b/utf8.py" in result.diff
    ast.parse(converted)


def test_conversion_is_idempotent() -> None:
    """Running convert_source a second time on converted output produces zero changes."""
    source = (
        "from litestar import Litestar, Request, Response, State, delete, get, post\n"
        "from litestar.di import Provide\n"
        "from litestar.params import Parameter\n"
        "from litestar.exceptions import HTTPException, ImproperlyConfiguredException\n"
        "from litestar.middleware.logging import LoggingMiddlewareConfig\n"
        "from advanced_alchemy.extensions.litestar import SQLAlchemyAsyncConfig, SQLAlchemyPlugin\n"
        "from litestar_mcp import LitestarMCP\n"
        "\n"
        "def get_db() -> str:\n"
        "    return 'ok'\n"
        "\n"
        "@post('/users', status_code=201)\n"
        "async def create_user(data: dict[str, str], q: str = Parameter(query='q')) -> dict[str, str]:\n"
        "    return data\n"
        "\n"
        "app = Litestar(\n"
        "    route_handlers=[create_user],\n"
        "    dependencies={'db': Provide(get_db, use_cache=False)},\n"
        "    plugins=[SQLAlchemyPlugin(config=SQLAlchemyAsyncConfig()), LitestarMCP()],\n"
        "    middleware=[LoggingMiddlewareConfig()],\n"
        ")\n"
    )
    first_out, first_res = convert_source(source, path="idempotent.py")
    assert first_res.changed is True
    assert first_res.transforms_applied > 0

    second_out, second_res = convert_source(first_out, path="idempotent.py")
    assert second_out == first_out
    assert second_res.changed is False
    assert second_res.transforms_applied == 0
    assert second_res.diff == ""


def test_relative_litestar_import_and_unrelated_file_are_untouched() -> None:
    """Relative imports and non-Litestar files remain completely unchanged."""
    source = "from .litestar import Litestar\n\ndef build() -> object:\n    return Litestar()\n"
    converted, result = convert_source(source, path="rel.py")
    assert converted == source
    assert result.changed is False
    assert result.transforms_applied == 0
    assert result.diagnostics == ()


def test_syntax_error_in_single_file_records_vtb000_cleanly(tmp_path: Path) -> None:
    """Single-file conversion with invalid Python syntax records VTB000 without raising."""
    broken = tmp_path / "broken.py"
    broken.write_text("from litestar import Litestar\ndef broken(:\n", encoding="utf-8")

    converted, file_res = convert_source(broken.read_text(encoding="utf-8"), path=str(broken))
    assert converted == broken.read_text(encoding="utf-8")
    assert file_res.changed is False
    assert len(file_res.diagnostics) == 1
    assert file_res.diagnostics[0].code == "VTB000"
    assert file_res.diagnostics[0].severity == "unconvertible"

    report = convert_path(broken, mode="dry-run")
    assert report.files_scanned == 1
    assert report.files_changed == 0
    assert report.files_written == 0
    assert report.unconvertible_count == 1
    assert report.files[0].diagnostics[0].code == "VTB000"


def test_convert_path_dry_run_in_place_and_output_modes_with_excludes(tmp_path: Path) -> None:
    """Directory scans support dry-run, in-place, output, default dir skips, excludes, and SyntaxError resilience."""
    src_dir = tmp_path / "project"
    src_dir.mkdir()
    app_file = src_dir / "app.py"
    helper_file = src_dir / "helper.py"
    broken_file = src_dir / "broken.py"
    ignored_gen = src_dir / "migrations" / "0001_init.py"
    ignored_gen.parent.mkdir()

    app_original = "from litestar import Litestar\napp = Litestar()\n"
    helper_original = "VALUE = 42\n"
    broken_original = "def oops(:\n"

    app_file.write_text(app_original, encoding="utf-8")
    helper_file.write_text(helper_original, encoding="utf-8")
    broken_file.write_text(broken_original, encoding="utf-8")
    ignored_gen.write_text("from litestar import Litestar\n", encoding="utf-8")

    for skipped_dir in DEFAULT_EXCLUDED_DIRS:
        skipped = src_dir / skipped_dir
        skipped.mkdir(exist_ok=True)
        (skipped / "skip_me.py").write_text("from litestar import Litestar\n", encoding="utf-8")

    dry_report = convert_path(src_dir, mode="dry-run", include_diff=True, exclude=("migrations/*",))
    assert dry_report.mode == "dry-run"
    assert dry_report.files_scanned == 3
    assert dry_report.files_changed == 1
    assert dry_report.files_written == 0
    assert dry_report.unconvertible_count == 1
    assert [Path(f.path).name for f in dry_report.files] == ["app.py", "broken.py", "helper.py"]
    assert app_file.read_text(encoding="utf-8") == app_original
    assert "--- a/" in dry_report.files[0].diff

    out_dir = tmp_path / "converted_out"
    out_report = convert_path(src_dir, mode="output", output_dir=out_dir, exclude=("migrations/*",))
    assert out_report.files_scanned == 3
    assert out_report.files_changed == 1
    assert out_report.files_written == 3
    assert app_file.read_text(encoding="utf-8") == app_original
    assert (out_dir / "app.py").read_text(encoding="utf-8") == "from vertebra import Vertebra\napp = Vertebra()\n"
    assert (out_dir / "helper.py").read_text(encoding="utf-8") == helper_original
    assert (out_dir / "broken.py").read_text(encoding="utf-8") == broken_original
    assert not (out_dir / "migrations").exists()

    in_place_report = convert_path(src_dir, mode="in-place", exclude=("migrations/*",))
    assert in_place_report.files_scanned == 3
    assert in_place_report.files_changed == 1
    assert in_place_report.files_written == 1
    assert app_file.read_text(encoding="utf-8") == "from vertebra import Vertebra\napp = Vertebra()\n"
    assert helper_file.read_text(encoding="utf-8") == helper_original
    assert broken_file.read_text(encoding="utf-8") == broken_original


def test_convert_path_validates_arguments(tmp_path: Path) -> None:
    """convert_path raises explicit errors for missing targets, invalid modes, or missing output_dir."""
    missing = tmp_path / "does_not_exist.py"
    with pytest.raises(FileNotFoundError):
        convert_path(missing)

    sample = tmp_path / "sample.py"
    sample.write_text("x = 1\n", encoding="utf-8")

    with pytest.raises(ValueError, match="output_dir is required"):
        convert_path(sample, mode="output")

    with pytest.raises(ValueError, match="Unsupported conversion mode"):
        convert_path(sample, mode=cast("ConversionMode", "invalid"))


def test_request_body_merges_into_existing_vertebra_import_and_inserts_when_absent() -> None:
    """RequestBody merges into an existing vertebra import or inserts cleanly after __future__ imports."""
    merged_src = (
        "from vertebra import Vertebra\n"
        "from litestar import post\n"
        "\n"
        "@post('/a', status_code=201)\n"
        "async def create(data: dict[str, str]) -> dict[str, str]:\n"
        "    return data\n"
    )
    merged_out, merged_res = convert_source(merged_src, path="merged.py")
    assert merged_res.changed is True
    assert "from vertebra import RequestBody, post" in merged_out
    assert merged_out.count("RequestBody") == 2
    ast.parse(merged_out)

    inserted_src = (
        '"""Module docstring."""\n'
        "from __future__ import generator_stop\n"
        "import litestar\n"
        "\n"
        "@litestar.post('/b', status_code=201)\n"
        "async def create(data: dict[str, str]) -> dict[str, str]:\n"
        "    return data\n"
    )
    inserted_out, inserted_res = convert_source(inserted_src, path="inserted.py")
    assert inserted_res.changed is True
    assert (
        '"""Module docstring."""\nfrom __future__ import generator_stop\nfrom vertebra import RequestBody\n'
        in inserted_out
    )
    assert "data: RequestBody[dict[str, str]]" in inserted_out
    ast.parse(inserted_out)


def test_state_shadowing_and_plain_import_diagnostics() -> None:
    """Shadowed inner state params avoid false positives while plain unconvertible imports emit diagnostics."""
    source = (
        "import litestar.dto\n"
        "import litestar.status_codes\n"
        "from litestar import State, get\n"
        "\n"
        "@get('/shadow')\n"
        "async def outer(state: State) -> object:\n"
        "    def inner(state: object) -> object:\n"
        "        return getattr(state, 'custom', None)\n"
        "    return inner(state.get('k'))\n"
    )
    converted, result = convert_source(source, path="shadow.py")

    assert "from vertebra import State, get" in converted
    codes = {d.code for d in result.diagnostics}
    assert "VTB301" in codes
    assert "VTB209" in codes
    assert "VTB207" not in codes
    ast.parse(converted)


def test_long_import_wraps_multiline_and_path_parameter_rewrite() -> None:
    """Imports exceeding 120 characters wrap cleanly and PathParameter rewrites work."""
    source = (
        "from litestar.exceptions import (\n"
        "    ClientException,\n"
        "    HTTPException,\n"
        "    InternalServerException,\n"
        "    MethodNotAllowedException,\n"
        "    NotAuthorizedException,\n"
        "    NotFoundException,\n"
        "    PermissionDeniedException,\n"
        "    ServerException,\n"
        "    ServiceUnavailableException,\n"
        "    TooManyRequestsException,\n"
        "    ValidationException,\n"
        ")\n"
        "from litestar.params import Parameter\n"
        "\n"
        "p = Parameter(path='item_id', ge=1)\n"
    )
    converted, result = convert_source(source, path="wrap.py")

    assert result.changed is True
    assert "from vertebra import (\n" in converted
    assert "from vertebra import PathParameter" in converted
    assert "p = PathParameter('item_id', ge=1)" in converted
    ast.parse(converted)


@pytest.mark.parametrize(
    ("source", "expected_import", "expected_usage"),
    [
        (
            "from litestar.testing import TestClient\n\ndef run(app: object) -> object:\n    return TestClient(app)\n",
            "from vertebra.testing import SyncTestClient",
            "return SyncTestClient(app)",
        ),
        (
            "from litestar.testing.client import TestClient\n\ndef make(app: object) -> 'TestClient':\n    return TestClient(app)\n",
            "from vertebra.testing import SyncTestClient",
            "def make(app: object) -> 'SyncTestClient':\n    return SyncTestClient(app)",
        ),
        (
            "from litestar.testing import TestClient as TC\n\nclient = TC(app=None)\n",
            "from vertebra.testing import SyncTestClient as TC",
            "client = TC(app=None)",
        ),
    ],
)
def test_convert_litestar_testing_test_client_rewrites_to_sync_test_client(
    source: str,
    expected_import: str,
    expected_usage: str,
) -> None:
    """Verify ``litestar.testing.TestClient`` imports and references rewrite to ``SyncTestClient``."""
    converted, result = convert_source(source, path="test_app.py")

    assert result.changed is True
    assert expected_import in converted
    assert expected_usage in converted
    ast.parse(converted)
