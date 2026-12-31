"""Unit tests for the Litestar-to-Vertebra source-span-preserving AST codemod engine."""

import ast
from pathlib import Path
from typing import Any, cast

import click
import msgspec
import pytest
from click.testing import CliRunner

from vertebra.cli import cli
from vertebra.cli._convert import (
    DEFAULT_EXCLUDED_DIRS,
    ConversionDiagnostic,
    ConversionMode,
    ConversionReport,
    FileConversionResult,
    convert_path,
    convert_source,
)
from vertebra.cli.convert import convert
from vertebra.testing import SyncTestClient
from vertebra.utils.serializers import decode_json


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
    assert "from vertebra import Body, Dependency" in converted
    assert "from vertebra.framework.params import CookieParameter, HeaderParameter, QueryParameter" in converted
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

    assert "from vertebra.framework.params import QueryParameter" in converted
    assert "from litestar.params import Parameter" in converted
    assert "QueryParameter('page', ge=1)" in converted
    assert "Parameter(default=20, le=100)" in converted
    vtb202 = [d for d in result.diagnostics if d.code == "VTB202"]
    assert len(vtb202) == 1
    assert vtb202[0].severity == "warning"
    ast.parse(converted)


def test_body_data_parameter_rewritten_only_for_unmarked_payloads() -> None:
    """Data parameters on @post/@put/@patch wrap non-excluded annotations in RequestBody and add import."""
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
    assert "from vertebra.framework.params import RequestBody" in converted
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
    assert "from vertebra import HTTPException, NotFoundException, ValidationException" in converted
    assert "from vertebra.framework.exceptions import (" in converted
    assert "from vertebra.typing import ImproperConfigurationError" in converted
    assert "HTTPException" in converted
    assert "TooManyRequestsException" in converted
    assert "from vertebra.framework.middleware import CORSConfig" in converted
    assert "from vertebra.framework.middleware import CompressionConfig" in converted
    assert "from vertebra.framework.middleware import AllowedHostsConfig" in converted
    assert "from vertebra.framework.sessions import ServerSideSessionConfig" in converted
    assert (
        "from vertebra.framework.problem_details import ProblemDetailsConfig, ProblemDetailsException, ProblemDetailsPlugin"
        in converted
    )
    assert "from vertebra.framework.openapi import OpenAPIConfig" in converted
    assert "from vertebra.telemetry.logger import LoggingConfig" in converted
    assert "from vertebra.telemetry.logger import RequestLoggingConfig" in converted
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
    """All remaining unconvertible Litestar imports emit unconvertible diagnostics without dropping code."""
    source = (
        "from litestar import Controller, Litestar, websocket\n"
        "from litestar.middleware.base import AbstractMiddleware, DefineMiddleware\n"
        "from litestar.handlers.websocket_handlers import WebsocketListener\n"
        "from litestar.security.jwt import JWTAuth, OAuth2PasswordBearerAuth\n"
        "from litestar.datastructures import UploadFile\n"
        "from litestar.background_tasks import BackgroundTask, BackgroundTasks\n"
        "\n"
        "class UserController(Controller):\n"
        "    path = '/users'\n"
        "\n"
        "app = Litestar(\n"
        "    route_handlers=[UserController],\n"
        ")\n"
    )
    converted, result = convert_source(source, path="unconvertible.py")

    assert "from vertebra import Controller, Vertebra" in converted
    assert "from litestar import websocket" in converted
    assert "from litestar.middleware.base import AbstractMiddleware, DefineMiddleware" in converted
    assert "from litestar.handlers.websocket_handlers import WebsocketListener" in converted
    assert "from litestar.security.jwt import JWTAuth, OAuth2PasswordBearerAuth" in converted
    assert "from litestar.datastructures import UploadFile" in converted
    assert "from litestar.background_tasks import BackgroundTask, BackgroundTasks" in converted

    unconvertible_codes = {d.code for d in result.diagnostics if d.severity == "unconvertible"}
    assert unconvertible_codes == {
        "VTB305",
        "VTB306",
        "VTB307",
        "VTB308",
        "VTB309",
    }
    ast.parse(converted)


def test_warning_and_info_diagnostics_cover_state_reserved_params_and_status_codes() -> None:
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
    assert "from litestar.response import File, Redirect, Stream" in converted
    assert "before_request" not in converted
    assert "after_request" not in converted
    assert "after_response" not in converted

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
    assert "VTB206" not in by_code
    assert len(by_code["VTB207"]) == 1
    assert "state.db" in by_code["VTB207"][0].message
    assert len(by_code["VTB208"]) == 6
    assert len(by_code["VTB209"]) == 1
    assert len(by_code["VTB210"]) == 3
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
    assert converted.startswith(
        "from vertebra.framework.params import RequestBody\nfrom vertebra._vertebra import Response\n"
    )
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
    """RequestBody merges into an existing params import or inserts cleanly after __future__ imports."""
    merged_src = (
        "from vertebra.framework.params import FromQuery\n"
        "from litestar import post\n"
        "\n"
        "@post('/a', status_code=201)\n"
        "async def create(data: dict[str, str]) -> dict[str, str]:\n"
        "    return data\n"
    )
    merged_out, merged_res = convert_source(merged_src, path="merged.py")
    assert merged_res.changed is True
    assert "from vertebra.framework.params import FromQuery, RequestBody" in merged_out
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
        '"""Module docstring."""\nfrom __future__ import generator_stop\nfrom vertebra.framework.params import RequestBody\n'
        in inserted_out
    )
    assert "data: RequestBody[dict[str, str]]" in inserted_out
    ast.parse(inserted_out)


def test_state_shadowing_and_plain_import_diagnostics() -> None:
    """Shadowed inner state params avoid false positives while plain unconvertible imports emit diagnostics."""
    source = (
        "import litestar.security.jwt\n"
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
    assert "VTB307" in codes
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
    assert "from vertebra import HTTPException, NotFoundException, ValidationException" in converted
    assert "from vertebra.framework.exceptions import (\n" in converted
    assert "from vertebra.framework.params import PathParameter" in converted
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


@pytest.mark.parametrize(
    ("source", "expected_imports", "expected_call"),
    [
        (
            (
                "from litestar import Litestar, get\n"
                "from litestar.config.response_cache import ResponseCacheConfig\n\n"
                "@get('/items', cache=True)\n"
                "async def items() -> dict[str, int]:\n"
                "    return {'count': 1}\n\n"
                "app = Litestar(\n"
                "    route_handlers=[items],\n"
                "    response_cache_config=ResponseCacheConfig(default_expiration=120, store='edge'),\n"
                ")\n"
            ),
            (
                "from vertebra import Vertebra, get",
                "from vertebra.framework.routing.response_cache import ResponseCacheConfig",
            ),
            "response_cache_config=ResponseCacheConfig(default_expiration=120, store='edge')",
        ),
        (
            (
                "from litestar import Litestar, ResponseCacheConfig\n"
                "from litestar.config.response_cache import default_cache_key_builder\n\n"
                "app = Litestar(\n"
                "    response_cache_config=ResponseCacheConfig(90, default_cache_key_builder, 'custom_cache'),\n"
                ")\n"
            ),
            (
                "from vertebra import Vertebra",
                "from vertebra.framework.routing.response_cache import ResponseCacheConfig",
                "from vertebra.framework.routing.response_cache import default_cache_key_builder",
            ),
            "ResponseCacheConfig(default_expiration=90, key_builder=default_cache_key_builder, store='custom_cache')",
        ),
    ],
)
def test_response_cache_config_converts_without_warnings_or_errors(
    source: str,
    expected_imports: tuple[str, ...],
    expected_call: str,
) -> None:
    """ResponseCacheConfig imports, positional args, and app wiring convert with zero diagnostics."""
    converted, result = convert_source(source, path="cache_cfg.py")

    assert result.changed is True
    assert "VTB303" not in {d.code for d in result.diagnostics}
    assert result.diagnostics == ()
    for expected_import in expected_imports:
        assert expected_import in converted
    assert expected_call in converted
    ast.parse(converted)


def test_response_cache_config_converted_app_runs_with_sync_test_client() -> None:
    """Converted app with response_cache_config runs on Vertebra and caches GET responses."""
    source = (
        "from litestar import Litestar, get\n"
        "from litestar.config.response_cache import ResponseCacheConfig\n\n"
        "calls = 0\n\n"
        "@get('/counter', cache=True)\n"
        "async def counter() -> dict[str, int]:\n"
        "    global calls\n"
        "    calls += 1\n"
        "    return {'calls': calls}\n\n"
        "app = Litestar(\n"
        "    route_handlers=[counter],\n"
        "    response_cache_config=ResponseCacheConfig(default_expiration=60, store='app_cache'),\n"
        ")\n"
    )
    converted, result = convert_source(source, path="run_cache.py")
    assert result.diagnostics == ()

    namespace: dict[str, Any] = {}
    exec(compile(converted, "run_cache.py", "exec"), namespace)
    with SyncTestClient(namespace["app"]) as client:
        first = client.get("/counter")
        second = client.get("/counter")
    assert first.status_code == 200
    assert second.status_code == 200
    assert first.json() == {"calls": 1}
    assert second.json() == {"calls": 1}


@pytest.mark.parametrize(
    ("layer_snippet", "expected_fragment"),
    [
        (
            "app = Litestar(route_handlers=[ping], before_request=before_fn, after_request=after_fn)\n",
            "middleware=[_vtb_hooks_middleware(before_request=before_fn, after_request=after_fn)]",
        ),
        (
            (
                "router = Router(path='/api', route_handlers=[ping], middleware=[existing_mw], before_request=before_fn)\n"
                "app = Litestar(route_handlers=[router])\n"
            ),
            "middleware=[existing_mw, _vtb_hooks_middleware(before_request=before_fn)]",
        ),
        (
            (
                "class PingController(Controller):\n"
                "    path = '/ctrl'\n"
                "    before_request = before_fn\n"
                "    after_request = after_fn\n"
                "    @get('/ping')\n"
                "    def show(self) -> dict[str, str]:\n"
                "        return {'ok': 'yes'}\n"
                "app = Litestar(route_handlers=[PingController])\n"
            ),
            "middleware = [_vtb_hooks_middleware(before_request=before_fn, after_request=after_fn)]",
        ),
        (
            (
                "@get('/direct', before_request=before_fn, after_request=after_fn)\n"
                "async def direct() -> dict[str, str]:\n"
                "    return {'ok': 'yes'}\n"
                "app = Litestar(route_handlers=[direct])\n"
            ),
            "middleware=[_vtb_hooks_middleware(before_request=before_fn, after_request=after_fn)]",
        ),
    ],
)
def test_request_lifecycle_hooks_translate_across_all_layers(
    layer_snippet: str,
    expected_fragment: str,
) -> None:
    """before_request and after_request hooks convert across app, router, controller, and route layers."""
    source = (
        "from litestar import Controller, Litestar, Router, get\n\n"
        "def existing_mw(req, nxt):\n"
        "    return nxt(req)\n\n"
        "def before_fn(req):\n"
        "    return None\n\n"
        "def after_fn(resp):\n"
        "    return resp\n\n"
        "@get('/ping')\n"
        "async def ping() -> dict[str, str]:\n"
        "    return {'pong': 'ok'}\n\n"
        f"{layer_snippet}"
    )
    converted, result = convert_source(source, path="hooks.py")

    assert result.changed is True
    assert expected_fragment in converted
    assert "Litestar(" not in converted
    assert all(d.code != "VTB206" for d in result.diagnostics)
    assert all(d.severity == "info" for d in result.diagnostics)
    ast.parse(converted)


def test_request_lifecycle_hooks_converted_app_runs_sync_and_async_hooks() -> None:
    """Converted sync and async before_request, after_request, and after_response hooks run via SyncTestClient."""
    source = (
        "from litestar import Litestar, Request, Response, get\n\n"
        "events: list[str] = []\n\n"
        "def check_gate(request: Request):\n"
        "    if request.headers.get('x-deny') == '1':\n"
        "        return {'denied': True}\n"
        "    return None\n\n"
        "async def tag_response(response: Response) -> Response:\n"
        "    response.set_header('x-after-request', 'applied')\n"
        "    return response\n\n"
        "async def record_after(request: Request) -> None:\n"
        "    events.append(request.path)\n\n"
        "@get('/items')\n"
        "async def list_items() -> dict[str, bool]:\n"
        "    return {'ok': True}\n\n"
        "app = Litestar(\n"
        "    route_handlers=[list_items],\n"
        "    before_request=check_gate,\n"
        "    after_request=tag_response,\n"
        "    after_response=record_after,\n"
        ")\n"
    )
    converted, result = convert_source(source, path="run_hooks.py")
    assert [d.code for d in result.diagnostics] == ["VTB104"]
    assert result.diagnostics[0].severity == "info"

    namespace: dict[str, Any] = {}
    exec(compile(converted, "run_hooks.py", "exec"), namespace)
    with SyncTestClient(namespace["app"]) as client:
        ok_resp = client.get("/items")
        denied_resp = client.get("/items", headers={"x-deny": "1"})

    assert ok_resp.status_code == 200
    assert ok_resp.json() == {"ok": True}
    assert ok_resp.headers["x-after-request"] == "applied"
    assert denied_resp.status_code == 200
    assert denied_resp.json() == {"denied": True}
    assert denied_resp.headers["x-after-request"] == "applied"
    assert namespace["events"] == ["/items", "/items"]


@pytest.mark.parametrize(
    ("dto_import", "dto_base", "config_expr", "expected_snippets"),
    [
        (
            "from litestar.dto import DTOConfig, MsgspecDTO",
            "MsgspecDTO[User]",
            "DTOConfig(exclude={'password'})",
            ("class UserDTO(msgspec.Struct):", "id: int", "name: str"),
        ),
        (
            "from litestar.dto import DTOConfig, DataclassDTO",
            "DataclassDTO[User]",
            "DTOConfig(include={'id', 'name'}, rename_fields={'name': 'full_name'})",
            ("class UserDTO(msgspec.Struct):", "id: int", "name: str = msgspec.field(name='full_name')"),
        ),
        (
            "from litestar.dto import DTOConfig, MsgspecDTO",
            "MsgspecDTO[User]",
            "DTOConfig(rename_strategy='camel', partial=True, forbid_unknown_fields=True)",
            ("class UserDTO(msgspec.Struct, rename='camel', forbid_unknown_fields=True):", "id: int | None = None"),
        ),
    ],
)
def test_dto_subclasses_convert_to_msgspec_structs(
    dto_import: str,
    dto_base: str,
    config_expr: str,
    expected_snippets: tuple[str, ...],
) -> None:
    """MsgspecDTO and DataclassDTO subclasses convert into projected msgspec.Struct classes."""
    source = (
        "import msgspec\n"
        "from litestar import Litestar, get\n"
        f"{dto_import}\n\n"
        "class User(msgspec.Struct):\n"
        "    id: int\n"
        "    name: str\n"
        "    password: str\n\n"
        f"class UserDTO({dto_base}):\n"
        f"    config = {config_expr}\n\n"
        "@get('/users', return_dto=UserDTO)\n"
        "async def get_user() -> User:\n"
        "    return User(id=1, name='Alice', password='secret')\n\n"
        "app = Litestar(route_handlers=[get_user])\n"
    )
    converted, result = convert_source(source, path="dtos.py")

    assert result.diagnostics == ()
    assert "litestar.dto" not in converted
    assert "return_dto=" not in converted
    for snippet in expected_snippets:
        assert snippet in converted
    ast.parse(converted)


def test_dto_create_read_and_dto_data_run_end_to_end_with_sync_test_client() -> None:
    """Converted DTO create/read structs and DTOData parameters execute accurately on Vertebra."""
    source = (
        "from dataclasses import dataclass\n"
        "from litestar import Litestar, get, post\n"
        "from litestar.dto import DTOConfig, DTOData, DataclassDTO, MsgspecDTO\n\n"
        "@dataclass\n"
        "class User:\n"
        "    id: int\n"
        "    name: str\n"
        "    password: str\n\n"
        "class UserCreateDTO(DataclassDTO[User]):\n"
        "    config = DTOConfig(exclude={'id'})\n\n"
        "class UserReadDTO(DataclassDTO[User]):\n"
        "    config = DTOConfig(exclude={'password'}, rename_fields={'name': 'full_name'})\n\n"
        "@post('/users', dto=UserCreateDTO, return_dto=UserReadDTO, status_code=201)\n"
        "async def create_user(data: DTOData[User]) -> User:\n"
        "    return data.create_instance(id=42)\n\n"
        "@get('/users', return_dto=UserReadDTO)\n"
        "async def list_users() -> list[User]:\n"
        "    return [User(id=1, name='Bob', password='hidden')]\n\n"
        "app = Litestar(route_handlers=[create_user, list_users])\n"
    )
    converted, result = convert_source(source, path="run_dto.py")
    assert result.diagnostics == ()
    assert "RequestBody[UserCreateDTO]" in converted

    namespace: dict[str, Any] = {}
    exec(compile(converted, "run_dto.py", "exec"), namespace)
    with SyncTestClient(namespace["app"]) as client:
        created = client.post("/users", json={"name": "Alice", "password": "secret"})
        listed = client.get("/users")

    assert created.status_code == 201
    assert created.json() == {"id": 42, "full_name": "Alice"}
    assert listed.status_code == 200
    assert listed.json() == [{"id": 1, "full_name": "Bob"}]


def test_abstract_dto_subclass_emits_narrow_warning() -> None:
    """Custom AbstractDTO subclass emits a narrow VTB301 warning instead of unconvertible."""
    source = (
        "from typing import Any\n"
        "from litestar import Litestar, post\n"
        "from litestar.dto import AbstractDTO\n\n"
        "class CustomDTO(AbstractDTO[Any]):\n"
        "    def decode_builtins(self, value: Any) -> Any:\n"
        "        return value\n\n"
        "@post('/custom', dto=CustomDTO, status_code=201)\n"
        "async def handle(data: dict[str, Any]) -> dict[str, Any]:\n"
        "    return data\n\n"
        "app = Litestar(route_handlers=[handle])\n"
    )
    converted, result = convert_source(source, path="abstract_dto.py")

    assert not any(d.severity == "unconvertible" for d in result.diagnostics)
    vtb301 = [d for d in result.diagnostics if d.code == "VTB301"]
    assert len(vtb301) >= 1
    assert all(d.severity == "warning" for d in vtb301)
    assert "dto=" not in converted
    ast.parse(converted)


def test_custom_request_and_response_classes_convert_and_run_via_sync_test_client() -> None:
    """Custom Request and Response subclasses rewrite to composition wrappers, DI providers, and middleware."""
    source = (
        "from typing import Any\n"
        "import msgspec\n"
        "from litestar import Litestar, Request, Response, get\n\n"
        "class TenantRequest(Request):\n"
        "    @property\n"
        "    def tenant_id(self) -> str:\n"
        "        return self.headers.get('x-tenant', 'public')\n\n"
        "class ApiResponse(Response):\n"
        "    media_type = 'application/vnd.api+json'\n"
        "    headers = {'x-api': 'v2'}\n\n"
        "    def render(self, content: Any) -> bytes:\n"
        "        return msgspec.json.encode({'data': content})\n\n"
        "@get('/wrapped')\n"
        "async def wrapped(request: TenantRequest) -> dict[str, str]:\n"
        "    return {'tenant': request.tenant_id}\n\n"
        "@get('/direct')\n"
        "async def direct() -> ApiResponse:\n"
        "    return ApiResponse({'status': 'ok'}, status_code=201)\n\n"
        "app = Litestar(\n"
        "    route_handlers=[wrapped, direct],\n"
        "    request_class=TenantRequest,\n"
        "    response_class=ApiResponse,\n"
        ")\n"
    )
    converted, result = convert_source(source, path="custom_rr.py")

    assert result.diagnostics == ()
    assert "request_class=" not in converted
    assert "response_class=" not in converted
    assert "from vertebra.di import TypeDependency" in converted
    assert "from vertebra.framework.middleware import NextHandler" in converted
    assert "TypeDependency[TenantRequest]" in converted
    assert "_provide_TenantRequest" in converted
    assert 'Provider(_provide_TenantRequest, scope="request", sync_to_thread=False)' in converted
    assert "_vtb_response_class_middleware(ApiResponse)" in converted
    ast.parse(converted)

    namespace: dict[str, Any] = {}
    exec(compile(converted, "custom_rr.py", "exec"), namespace)
    with SyncTestClient(namespace["app"]) as client:
        r_wrapped = client.get("/wrapped", headers={"x-tenant": "acme"})
        r_direct = client.get("/direct")

    assert r_wrapped.status_code == 200
    assert r_wrapped.headers["content-type"] == "application/vnd.api+json"
    assert r_wrapped.headers["x-api"] == "v2"
    assert r_wrapped.json() == {"data": {"tenant": "acme"}}

    assert r_direct.status_code == 201
    assert r_direct.headers["content-type"] == "application/vnd.api+json"
    assert r_direct.headers["x-api"] == "v2"
    assert r_direct.json() == {"data": {"status": "ok"}}


def test_template_config_and_template_response_convert_and_render_html(tmp_path: Path) -> None:
    """TemplateConfig with JinjaTemplateEngine and Template responses render real Jinja2 HTML on Vertebra."""
    tpl_file = tmp_path / "hello.html"
    tpl_file.write_text("<h1>Hello {{ name }}</h1>", encoding="utf-8")

    source = (
        "from pathlib import Path\n"
        "from litestar import Litestar, get\n"
        "from litestar.contrib.jinja import JinjaTemplateEngine\n"
        "from litestar.response import Template\n"
        "from litestar.template.config import TemplateConfig\n\n"
        "@get('/hello/{name:str}')\n"
        "async def greet(name: str) -> Template:\n"
        "    return Template(template_name='hello.html', context={'name': name})\n\n"
        "@get('/inline')\n"
        "async def inline_page() -> Template:\n"
        "    return Template(template_str='<p>{{ msg }}</p>', context={'msg': 'hi'})\n\n"
        "app = Litestar(\n"
        "    route_handlers=[greet, inline_page],\n"
        "    template_config=TemplateConfig(\n"
        f"        directory=Path({str(tmp_path)!r}),\n"
        "        engine=JinjaTemplateEngine,\n"
        "    ),\n"
        ")\n"
    )
    converted, result = convert_source(source, path="templates.py")

    assert result.diagnostics == ()
    assert "from jinja2 import Environment, FileSystemLoader" in converted
    assert "template_config=" not in converted
    assert "litestar" not in converted
    assert "async def greet(name: str) -> Response:" in converted
    ast.parse(converted)

    namespace: dict[str, Any] = {}
    exec(compile(converted, "templates.py", "exec"), namespace)
    with SyncTestClient(namespace["app"]) as client:
        r_file = client.get("/hello/Vertebra")
        r_inline = client.get("/inline")

    assert r_file.status_code == 200
    assert "text/html" in r_file.headers["content-type"]
    assert r_file.text == "<h1>Hello Vertebra</h1>"

    assert r_inline.status_code == 200
    assert "text/html" in r_inline.headers["content-type"]
    assert r_inline.text == "<p>hi</p>"


@pytest.mark.parametrize(
    ("engine_import", "engine_name"),
    [
        ("from litestar.contrib.mako import MakoTemplateEngine", "MakoTemplateEngine"),
        ("from litestar.contrib.minijinja import MiniJinjaTemplateEngine", "MiniJinjaTemplateEngine"),
    ],
)
def test_non_jinja_template_engines_emit_narrow_warning(engine_import: str, engine_name: str) -> None:
    """Mako and MiniJinja template engines emit narrow VTB302 warnings instead of unconvertible."""
    source = (
        "from litestar import Litestar\n"
        f"{engine_import}\n"
        "from litestar.template.config import TemplateConfig\n\n"
        f"app = Litestar(template_config=TemplateConfig(directory='templates', engine={engine_name}))\n"
    )
    converted, result = convert_source(source, path="other_tpl.py")

    assert not any(d.severity == "unconvertible" for d in result.diagnostics)
    vtb302 = [d for d in result.diagnostics if d.code == "VTB302"]
    assert len(vtb302) >= 1
    assert all(d.severity == "warning" for d in vtb302)
    assert "template_config=" not in converted
    ast.parse(converted)


def test_new_constructs_conversion_is_idempotent() -> None:
    """Re-running convert_source on converted output using all new constructs yields zero changes."""
    source = (
        "import msgspec\n"
        "from litestar import Litestar, Request, Response, get, post\n"
        "from litestar.config.response_cache import ResponseCacheConfig\n"
        "from litestar.contrib.jinja import JinjaTemplateEngine\n"
        "from litestar.dto import DTOConfig, MsgspecDTO\n"
        "from litestar.response import Template\n"
        "from litestar.template.config import TemplateConfig\n\n"
        "class Item(msgspec.Struct):\n"
        "    id: int\n"
        "    secret: str\n\n"
        "class ItemReadDTO(MsgspecDTO[Item]):\n"
        "    config = DTOConfig(exclude={'secret'})\n\n"
        "class AppRequest(Request):\n"
        "    @property\n"
        "    def trace(self) -> str:\n"
        "        return self.headers.get('x-trace', '')\n\n"
        "class AppResponse(Response):\n"
        "    media_type = 'application/json'\n\n"
        "def before_hook(req: Request) -> None:\n"
        "    return None\n\n"
        "@get('/item', return_dto=ItemReadDTO, cache=True)\n"
        "async def get_item(request: AppRequest) -> Item:\n"
        "    return Item(id=1, secret='s')\n\n"
        "@get('/page')\n"
        "async def page() -> Template:\n"
        "    return Template(template_str='<p>ok</p>')\n\n"
        "app = Litestar(\n"
        "    route_handlers=[get_item, page],\n"
        "    response_cache_config=ResponseCacheConfig(default_expiration=30),\n"
        "    before_request=before_hook,\n"
        "    request_class=AppRequest,\n"
        "    response_class=AppResponse,\n"
        "    template_config=TemplateConfig(directory='templates', engine=JinjaTemplateEngine),\n"
        ")\n"
    )
    first_out, first_res = convert_source(source, path="all_new.py")
    assert first_res.changed is True
    assert first_res.diagnostics == ()

    second_out, second_res = convert_source(first_out, path="all_new.py")
    assert second_out == first_out
    assert second_res.changed is False
    assert second_res.transforms_applied == 0
    assert second_res.diff == ""


@pytest.mark.parametrize(
    ("source", "expected_imports"),
    [
        (
            "from litestar.di import NamedDependency, Provider, TypeDependency, provide\n",
            (
                "from vertebra import NamedDependency, Provider, provide",
                "from vertebra.di import TypeDependency",
            ),
        ),
        (
            "from litestar.params import FromPath, FromQuery, RequestBody\n",
            (
                "from vertebra import FromPath, FromQuery",
                "from vertebra.framework.params import RequestBody",
            ),
        ),
        (
            "from litestar.params import NamedDependency, TypeDependency\n",
            (
                "from vertebra import NamedDependency",
                "from vertebra.di import TypeDependency",
            ),
        ),
        (
            "from litestar import FromPath, FromQuery, NamedDependency, Provider, RequestBody, TypeDependency, provide\n",
            (
                "from vertebra import FromPath, FromQuery, NamedDependency, Provider, provide",
                "from vertebra.di import TypeDependency",
                "from vertebra.framework.params import RequestBody",
            ),
        ),
    ],
)
def test_litestar3_di_and_param_symbols_convert_without_warnings(
    source: str,
    expected_imports: tuple[str, ...],
) -> None:
    """Litestar 3.0 DI and param symbols map cleanly to canonical Vertebra modules with zero warnings and idempotency."""
    handler_src = f"{source}\nclass Item:\n    pass\n\ndef make_dep() -> str:\n    return 'ok'\n"
    converted, result = convert_source(handler_src, path="litestar3.py")

    assert result.changed is True
    assert result.diagnostics == ()
    for expected_import in expected_imports:
        assert expected_import in converted
    ast.parse(converted)

    second_out, second_res = convert_source(converted, path="litestar3.py")
    assert second_out == converted
    assert second_res.changed is False
    assert second_res.transforms_applied == 0


def test_litestar3_request_body_and_markers_are_not_double_wrapped() -> None:
    """Handlers annotated with Litestar 3.0 ``RequestBody`` or markers are not re-wrapped."""
    source = (
        "from litestar import post\n"
        "from litestar.di import NamedDependency, TypeDependency\n"
        "from litestar.params import FromPath, FromQuery, RequestBody\n\n"
        "class Payload:\n"
        "    pass\n\n"
        "@post('/items/{item_id:int}', status_code=201)\n"
        "async def create(\n"
        "    item_id: FromPath[int],\n"
        "    tag: FromQuery[str],\n"
        "    data: RequestBody[Payload],\n"
        "    svc: TypeDependency[Payload],\n"
        "    named: NamedDependency[Payload],\n"
        ") -> Payload:\n"
        "    return data\n"
    )
    converted, result = convert_source(source, path="litestar3_handler.py")

    assert result.changed is True
    assert result.diagnostics == ()
    assert "data: RequestBody[Payload]" in converted
    assert "RequestBody[RequestBody[" not in converted
    ast.parse(converted)


_CONVERTIBLE_CLI_APP = (
    "from litestar import Litestar, get\n\n"
    '@get("/health")\n'
    "async def health() -> dict[str, str]:\n"
    '    return {"status": "ok"}\n\n'
    "app = Litestar(route_handlers=[health])\n"
)

_UNCONVERTIBLE_CLI_APP = (
    "from litestar import Litestar, get, websocket\n\n"
    '@websocket("/ws")\n'
    "async def ws_handler(socket: object) -> None:\n"
    "    return None\n\n"
    '@get("/health")\n'
    "async def health() -> dict[str, str]:\n"
    '    return {"status": "ok"}\n\n'
    "app = Litestar(route_handlers=[health])\n"
)


def test_convert_is_direct_command_wired_into_root_cli(runner: CliRunner) -> None:
    """Verify ``vtb convert`` is a direct ``click.Command`` with ``--from`` wired into root CLI."""
    assert isinstance(convert, click.Command)
    assert not isinstance(convert, click.Group)

    root_help = runner.invoke(cli, ["--help"])
    assert root_help.exit_code == 0, root_help.output
    assert "convert" in root_help.output

    conv_help = runner.invoke(cli, ["convert", "--help"])
    assert conv_help.exit_code == 0, conv_help.output
    assert "--from" in conv_help.output


@pytest.mark.parametrize(
    "flag",
    ["--from", "--dry-run", "--in-place", "--output", "--diff", "--json", "--exclude", "--strict"],
)
def test_convert_help_lists_expected_options(runner: CliRunner, flag: str) -> None:
    """Verify ``vtb convert --help`` lists all conversion options."""
    conv_help = runner.invoke(cli, ["convert", "--help"])
    assert conv_help.exit_code == 0, conv_help.output
    assert flag in conv_help.output


@pytest.mark.parametrize(
    "extra_args",
    [[], ["--from", "litestar"]],
    ids=["default_source", "explicit_from_litestar"],
)
def test_convert_default_dry_run_and_diff(runner: CliRunner, tmp_path: Path, extra_args: list[str]) -> None:
    """Verify default mode is dry-run, accepts ``--from litestar``, and emits unified diff with --diff."""
    app_file = tmp_path / "app.py"
    app_file.write_text(_CONVERTIBLE_CLI_APP, encoding="utf-8")

    result = runner.invoke(cli, ["convert", *extra_args, "--diff", str(app_file)])
    assert result.exit_code == 0, result.output
    assert "--- " in result.output
    assert "+++ " in result.output
    assert "from vertebra import" in result.output or "Vertebra(" in result.output
    assert app_file.read_text(encoding="utf-8") == _CONVERTIBLE_CLI_APP


def test_convert_rejects_unsupported_from_framework(runner: CliRunner, tmp_path: Path) -> None:
    """Verify ``vtb convert --from`` rejects unsupported framework names."""
    app_file = tmp_path / "app.py"
    app_file.write_text(_CONVERTIBLE_CLI_APP, encoding="utf-8")

    res = runner.invoke(cli, ["convert", "--from", "flask", str(app_file)])
    assert res.exit_code != 0


@pytest.mark.parametrize(
    "mode_flags",
    [
        ["--dry-run", "--in-place"],
        ["--dry-run", "--output"],
        ["--in-place", "--output"],
    ],
    ids=["dry_run_and_in_place", "dry_run_and_output", "in_place_and_output"],
)
def test_convert_rejects_mutually_exclusive_mode_flags(
    runner: CliRunner,
    tmp_path: Path,
    mode_flags: list[str],
) -> None:
    """Verify combining --dry-run, --in-place, or --output exits with user error code 1."""
    app_file = tmp_path / "app.py"
    app_file.write_text(_CONVERTIBLE_CLI_APP, encoding="utf-8")
    args = [*mode_flags, str(tmp_path / "out")] if "--output" in mode_flags else mode_flags

    res = runner.invoke(cli, ["convert", *args, str(app_file)])
    assert res.exit_code == 1, res.output


def test_convert_in_place_and_output_modes(runner: CliRunner, tmp_path: Path) -> None:
    """Verify --output writes converted copies separately and --in-place rewrites files."""
    src_dir = tmp_path / "src"
    src_dir.mkdir()
    app_file = src_dir / "app.py"
    skip_file = src_dir / "ignored.py"
    app_file.write_text(_CONVERTIBLE_CLI_APP, encoding="utf-8")
    skip_file.write_text(_CONVERTIBLE_CLI_APP, encoding="utf-8")

    out_dir = tmp_path / "out"
    res_out = runner.invoke(
        cli,
        ["convert", "--output", str(out_dir), "--exclude", "ignored.py", "--json", str(src_dir)],
    )
    assert res_out.exit_code == 0, res_out.output
    payload = decode_json(res_out.output.encode("utf-8"))
    assert payload["mode"] == "output"
    assert payload["files_scanned"] == 1
    assert payload["files_written"] == 1
    assert (out_dir / "app.py").is_file()
    assert not (out_dir / "ignored.py").exists()
    assert "Vertebra" in (out_dir / "app.py").read_text(encoding="utf-8")
    assert app_file.read_text(encoding="utf-8") == _CONVERTIBLE_CLI_APP

    res_inplace = runner.invoke(cli, ["convert", "-i", str(app_file)])
    assert res_inplace.exit_code == 0, res_inplace.output
    assert "Vertebra" in app_file.read_text(encoding="utf-8")


def test_convert_strict_exits_nonzero_on_unconvertible(runner: CliRunner, tmp_path: Path) -> None:
    """Verify --strict exits 1 when unconvertible diagnostics exist and 0 when clean."""
    bad_file = tmp_path / "bad.py"
    bad_file.write_text(_UNCONVERTIBLE_CLI_APP, encoding="utf-8")

    res_bad = runner.invoke(cli, ["convert", "--strict", "--json", str(bad_file)])
    assert res_bad.exit_code == 1
    report = decode_json(res_bad.output.encode("utf-8"))
    assert report["unconvertible_count"] > 0

    good_file = tmp_path / "good.py"
    good_file.write_text(_CONVERTIBLE_CLI_APP, encoding="utf-8")
    res_good = runner.invoke(cli, ["convert", "--strict", str(good_file)])
    assert res_good.exit_code == 0, res_good.output
