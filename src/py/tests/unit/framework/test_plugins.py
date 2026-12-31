"""Unit tests for core plugin protocols, PluginRegistry, MsgspecDIPlugin, and AppConfig."""

import gc
import inspect
import sys
import threading
import uuid
import weakref
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Annotated, Any, cast

import msgspec
import pytest

from vertebra._vertebra import Request
from vertebra.agent.core.identity import IapIdentitySource
from vertebra.di import Provider
from vertebra.framework import Vertebra
from vertebra.framework.autowire import AutowireConfig, AutowireLoader, AutowirePlugin
from vertebra.framework.config import (
    AppConfig,
    CrossOriginIsolationPolicy,
    _isolation_path,
    _path_in_scope,
)
from vertebra.framework.frontend.inertia import (
    AsyncInertiaMiddleware,
    InertiaConfig,
    InertiaPlugin,
    InertiaResponse,
    SyncInertiaMiddleware,
    inertia,
)
from vertebra.framework.frontend.ssr import AsyncSSRClient, SSRConfig, SSRPlugin, SSRResult, SyncSSRClient
from vertebra.framework.plugins import (
    CLIPlugin,
    CLIPluginProtocol,
    ConfigurablePlugin,
    DIPlugin,
    FieldDefinition,
    InitPlugin,
    InitPluginProtocol,
    MsgspecDIPlugin,
    OpenAPISchemaPlugin,
    PluginConfig,
    PluginRegistry,
    ReceiveRoutePlugin,
    RouteLabels,
    SerializationPlugin,
    TypePlugin,
)
from vertebra.framework.queues import QueueConfig, QueuePlugin, QueueService
from vertebra.framework.routing.response_cache import ResponseCacheConfig
from vertebra.framework.routing.websocket import WebSocket
from vertebra.framework.security import (
    CsrfConfig,
    IapConfig,
    JWKSConfig,
    JWKSVerifier,
    SecurityConfig,
    SecurityPlugin,
    public,
)
from vertebra.framework.security.headers import ContentSecurityPolicy, SecurityHeadersConfig
from vertebra.framework.sessions import ServerSideSessionConfig, SessionPlugin
from vertebra.framework.stores import MemoryStore
from vertebra.server.offload import JwksOffloadSpec, StaticMountOffloadSpec
from vertebra.testing import SyncTestClient
from vertebra.typing import Empty, ImproperConfigurationError


class BaseCustomPlugin(InitPlugin):
    """Base custom init plugin used to verify inheritance lookup."""


class SubCustomPlugin(BaseCustomPlugin):
    """Subclass init plugin mutating AppConfig."""

    def on_app_init(self, app_config: AppConfig) -> AppConfig:
        app_config.tags.append("sub-custom")
        return app_config


class MultiProtocolPlugin(InitPlugin, CLIPlugin):
    """Plugin implementing InitPlugin, CLIPlugin, and ReceiveRoutePlugin."""

    def __init__(self) -> None:
        self.received_routes: list[Any] = []

    def receive_route(self, route: Any) -> None:
        self.received_routes.append(route)


class DuckInitPlugin:
    """Duck-typed init plugin without inheriting from InitPlugin."""

    def on_app_init(self, app_config: AppConfig) -> AppConfig:
        return app_config


class DuckCLIPlugin:
    """Duck-typed CLI plugin without inheriting from CLIPlugin."""

    def on_cli_init(self, cli: Any) -> None:
        _ = cli


class DuckReceiveRoutePlugin:
    """Duck-typed route observer plugin."""

    def receive_route(self, route: Any) -> None:
        _ = route


class DuckSerializationPlugin:
    """Duck-typed serialization plugin."""

    def supports_type(self, field_definition: Any) -> bool:
        return field_definition is int

    def create_dto_for_type(self, field_definition: Any) -> Any:
        return field_definition


class DuckDIPlugin:
    """Duck-typed DI plugin."""

    def has_typed_init(self, type_: Any) -> bool:
        return isinstance(type_, type)

    def get_typed_init(self, type_: Any) -> tuple[inspect.Signature, dict[str, Any]]:
        return inspect.signature(type_), {}


class DuckOpenAPIPlugin:
    """Duck-typed OpenAPI schema plugin."""

    def is_plugin_supported_field(self, field_definition: Any) -> bool:
        return field_definition is str

    def to_openapi_schema(self, field_definition: Any, schema_creator: Any = None) -> dict[str, Any]:
        _ = (field_definition, schema_creator)
        return {"type": "string"}


class PlainObject:
    """Object implementing none of the plugin protocols."""


class ChildPayload(msgspec.Struct):
    """Nested struct for OpenAPI schema tests."""

    child_id: int


class SamplePayload(msgspec.Struct):
    """Positional struct covering required, default, default_factory, unset, and nested fields."""

    required_id: int
    label: Annotated[str, "label-meta"] = "default-label"
    tags: list[str] = msgspec.field(default_factory=list)
    optional_flag: bool | msgspec.UnsetType = msgspec.UNSET
    child: ChildPayload | None = None


class KwOnlyPayload(msgspec.Struct, kw_only=True):
    """Keyword-only struct covering required, default, and default_factory fields."""

    token: str
    limit: int = 10
    items: list[int] = msgspec.field(default_factory=list)


class MixedBasePayload(msgspec.Struct):
    """Base struct with a positional field."""

    base_id: int


class MixedKwOnlyPayload(MixedBasePayload, kw_only=True):
    """Subclass adding keyword-only fields on top of positional base fields."""

    extra: str
    tags: list[str] = msgspec.field(default_factory=list)


class NonStructClass:
    """Plain Python class that is not a msgspec.Struct."""

    def __init__(self, value: int) -> None:
        self.value = value


ALL_PROTOCOLS: tuple[type[Any], ...] = (
    InitPluginProtocol,
    CLIPluginProtocol,
    ReceiveRoutePlugin,
    SerializationPlugin,
    DIPlugin,
    OpenAPISchemaPlugin,
)


@pytest.mark.parametrize(
    ("instance", "expected_protocols"),
    [
        (InitPlugin(), {InitPluginProtocol}),
        (DuckInitPlugin(), {InitPluginProtocol}),
        (CLIPlugin(), {CLIPluginProtocol}),
        (DuckCLIPlugin(), {CLIPluginProtocol}),
        (DuckReceiveRoutePlugin(), {ReceiveRoutePlugin}),
        (DuckSerializationPlugin(), {SerializationPlugin}),
        (DuckDIPlugin(), {DIPlugin}),
        (DuckOpenAPIPlugin(), {OpenAPISchemaPlugin}),
        (MultiProtocolPlugin(), {InitPluginProtocol, CLIPluginProtocol, ReceiveRoutePlugin}),
        (MsgspecDIPlugin(), {DIPlugin, OpenAPISchemaPlugin, SerializationPlugin}),
        (PlainObject(), set()),
    ],
)
def test_plugin_protocol_runtime_checks(instance: Any, expected_protocols: set[type[Any]]) -> None:
    """Each plugin protocol matches both subclasses and duck-typed implementations."""
    matched = {protocol for protocol in ALL_PROTOCOLS if isinstance(instance, protocol)}
    assert matched == expected_protocols


def test_base_plugin_default_hooks_are_safe_noops() -> None:
    """InitPlugin and CLIPlugin base implementations execute without side effects."""
    config = AppConfig()
    init_plugin = InitPlugin()
    assert init_plugin.on_app_init(config) is config

    cli_plugin = CLIPlugin()
    cli_plugin.on_cli_init(cast("Any", object()))
    entered = False
    with cli_plugin.server_lifespan(object()):
        entered = True
    assert entered is True


def test_plugin_registry_multi_protocol_bucketing_and_deduplication() -> None:
    """Multi-protocol plugins appear in every matching bucket and duplicates are deduplicated."""
    multi = MultiProtocolPlugin()
    msgspec_plugin = MsgspecDIPlugin()
    registry = PluginRegistry([multi, multi, msgspec_plugin, multi])

    assert len(registry) == 2
    assert bool(registry) is True
    assert registry.plugins == (multi, msgspec_plugin)
    assert registry[0] is multi
    assert registry[1] is msgspec_plugin
    assert list(registry) == [multi, msgspec_plugin]

    assert registry.init == (multi,)
    assert registry.cli == (multi,)
    assert registry.receive_route == (multi,)
    assert registry.di == (msgspec_plugin,)
    assert registry.openapi == (msgspec_plugin,)
    assert registry.serialization == (msgspec_plugin,)


def test_plugin_registry_preserves_distinct_instances_of_same_class() -> None:
    """Distinct instances of the same plugin class are retained in order."""
    first = DuckInitPlugin()
    second = DuckInitPlugin()
    registry = PluginRegistry([first, second])

    assert len(registry) == 2
    assert registry.plugins == (first, second)


def test_plugin_registry_empty_behavior() -> None:
    """Empty PluginRegistry reports falsy, zero length, and empty tuple buckets."""
    registry = PluginRegistry()

    assert len(registry) == 0
    assert bool(registry) is False
    assert registry.plugins == ()
    assert registry.init == ()
    assert registry.cli == ()
    assert registry.receive_route == ()
    assert registry.serialization == ()
    assert registry.di == ()
    assert registry.openapi == ()


@pytest.mark.parametrize(
    "lookup_key",
    [
        SubCustomPlugin,
        BaseCustomPlugin,
        InitPlugin,
        "SubCustomPlugin",
        f"{SubCustomPlugin.__module__}.{SubCustomPlugin.__qualname__}",
    ],
)
def test_plugin_registry_get_and_contains_by_type_and_name(lookup_key: type[Any] | str) -> None:
    """PluginRegistry.get and __contains__ resolve exact class, base class, short name, and qualname."""
    plugin = SubCustomPlugin()
    registry = PluginRegistry([plugin])

    assert lookup_key in registry
    assert plugin in registry
    assert registry.get(lookup_key) is plugin


def test_plugin_registry_get_prefers_exact_class_over_subclass() -> None:
    """Exact class match takes priority when both a subclass and base class are registered."""
    sub = SubCustomPlugin()
    base = BaseCustomPlugin()
    registry = PluginRegistry([sub, base])

    assert registry.get(BaseCustomPlugin) is base
    assert registry.get(SubCustomPlugin) is sub


@pytest.mark.parametrize(
    "missing_key",
    [
        PlainObject,
        "MissingPlugin",
        "nonexistent.module.MissingPlugin",
    ],
)
def test_plugin_registry_get_missing_raises_key_error(missing_key: type[Any] | str) -> None:
    """Missing lookups raise KeyError with a descriptive message."""
    registry = PluginRegistry([SubCustomPlugin()])

    assert missing_key not in registry
    with pytest.raises(KeyError, match="not registered"):
        registry.get(missing_key)


@pytest.mark.parametrize(
    ("annotation", "expected_annotation", "expected_origin", "expected_args", "expected_metadata"),
    [
        (SamplePayload, SamplePayload, None, (), ()),
        (list[int], list[int], list, (int,), ()),
        (
            Annotated[SamplePayload, "meta-1", "meta-2"],
            SamplePayload,
            None,
            (),
            ("meta-1", "meta-2"),
        ),
        (
            Annotated[dict[str, int], "mapping-meta"],
            dict[str, int],
            dict,
            (str, int),
            ("mapping-meta",),
        ),
    ],
)
def test_field_definition_from_annotation(
    annotation: Any,
    expected_annotation: Any,
    expected_origin: Any,
    expected_args: tuple[Any, ...],
    expected_metadata: tuple[Any, ...],
) -> None:
    """FieldDefinition.from_annotation unwraps Annotated metadata and extracts origin/args."""
    field_def = FieldDefinition.from_annotation(annotation, name="payload", default="fallback")

    assert field_def.annotation == expected_annotation
    assert field_def.origin == expected_origin
    assert field_def.args == expected_args
    assert field_def.metadata == expected_metadata
    assert field_def.name == "payload"
    assert field_def.default == "fallback"


@pytest.mark.parametrize(
    ("candidate", "expected"),
    [
        (SamplePayload, True),
        (KwOnlyPayload, True),
        (MixedKwOnlyPayload, True),
        (msgspec.Struct, False),
        (NonStructClass, False),
        (int, False),
        (SamplePayload(required_id=1), False),
        ("not-a-type", False),
        (123, False),
        (None, False),
    ],
)
def test_msgspec_di_plugin_has_typed_init(candidate: Any, expected: bool) -> None:
    """MsgspecDIPlugin.has_typed_init returns True only for concrete msgspec.Struct subclasses."""
    plugin = MsgspecDIPlugin()
    assert plugin.has_typed_init(candidate) is expected


def test_msgspec_di_plugin_get_typed_init_positional_and_defaults() -> None:
    """MsgspecDIPlugin.get_typed_init builds accurate Signature and type hints for struct fields."""
    plugin = MsgspecDIPlugin()
    signature, type_hints = plugin.get_typed_init(SamplePayload)

    assert list(signature.parameters) == ["required_id", "label", "tags", "optional_flag", "child"]
    assert type_hints["required_id"] is int
    assert type_hints["label"] == Annotated[str, "label-meta"]
    assert type_hints["tags"] == list[str]
    assert type_hints["child"] == ChildPayload | None

    required_param = signature.parameters["required_id"]
    assert required_param.kind is inspect.Parameter.POSITIONAL_OR_KEYWORD
    assert required_param.default is inspect.Parameter.empty

    label_param = signature.parameters["label"]
    assert label_param.default == "default-label"

    tags_param = signature.parameters["tags"]
    assert tags_param.default is not inspect.Parameter.empty
    assert tags_param.default is Empty

    unset_param = signature.parameters["optional_flag"]
    assert unset_param.default is msgspec.UNSET

    child_param = signature.parameters["child"]
    assert child_param.default is None


def test_msgspec_di_plugin_get_typed_init_kw_only_and_mixed() -> None:
    """MsgspecDIPlugin.get_typed_init marks kw_only=True struct fields as KEYWORD_ONLY."""
    plugin = MsgspecDIPlugin()

    kw_sig, kw_hints = plugin.get_typed_init(KwOnlyPayload)
    assert list(kw_sig.parameters) == ["token", "limit", "items"]
    for param in kw_sig.parameters.values():
        assert param.kind is inspect.Parameter.KEYWORD_ONLY
    assert kw_sig.parameters["token"].default is inspect.Parameter.empty
    assert kw_sig.parameters["limit"].default == 10
    assert kw_sig.parameters["items"].default is Empty
    assert kw_hints == {"token": str, "limit": int, "items": list[int]}

    mixed_sig, _ = plugin.get_typed_init(MixedKwOnlyPayload)
    assert mixed_sig.parameters["base_id"].kind is inspect.Parameter.POSITIONAL_OR_KEYWORD
    assert mixed_sig.parameters["extra"].kind is inspect.Parameter.KEYWORD_ONLY
    assert mixed_sig.parameters["tags"].kind is inspect.Parameter.KEYWORD_ONLY
    assert mixed_sig.parameters["tags"].default is Empty


@pytest.mark.parametrize(
    "invalid_target",
    [
        NonStructClass,
        msgspec.Struct,
        int,
        "string-value",
        None,
        SamplePayload(required_id=1),
    ],
)
def test_msgspec_di_plugin_rejects_non_structs(invalid_target: Any) -> None:
    """MsgspecDIPlugin raises TypeError for non-struct targets across DI, OpenAPI, and DTO seams."""
    plugin = MsgspecDIPlugin()

    assert plugin.is_plugin_supported_field(invalid_target) is False
    assert plugin.supports_type(invalid_target) is False

    with pytest.raises(TypeError, match="msgspec.Struct"):
        plugin.get_typed_init(invalid_target)
    with pytest.raises(TypeError, match="msgspec.Struct"):
        plugin.to_openapi_schema(invalid_target)
    with pytest.raises(TypeError, match="msgspec.Struct"):
        plugin.create_dto_for_type(invalid_target)


@pytest.mark.parametrize(
    "field_input",
    [
        SamplePayload,
        FieldDefinition.from_annotation(SamplePayload),
        FieldDefinition.from_annotation(Annotated[SamplePayload, "body"]),
        Annotated[SamplePayload, "body"],
    ],
)
def test_msgspec_di_plugin_openapi_and_serialization_seams(field_input: Any) -> None:
    """MsgspecDIPlugin supports raw types and FieldDefinition for OpenAPI and DTO resolution."""
    plugin = MsgspecDIPlugin()

    assert plugin.is_plugin_supported_field(field_input) is True
    assert plugin.supports_type(field_input) is True
    assert plugin.create_dto_for_type(field_input) is SamplePayload

    schema = plugin.to_openapi_schema(field_input)
    assert schema["type"] == "object"
    assert schema["title"] == "SamplePayload"
    assert "required_id" in schema["properties"]
    assert "required_id" in schema["required"]
    assert "ChildPayload" in schema["$defs"]

    openapi_schema = plugin.to_openapi_schema(field_input, schema_creator=object())
    assert openapi_schema["type"] == "object"
    assert "$defs" not in openapi_schema


def test_app_config_mutable_defaults_are_isolated_between_instances() -> None:
    """Separate AppConfig instances do not share mutable collection defaults."""
    first = AppConfig()
    second = AppConfig()

    assert first.dependency_scopes == ("app", "request", "handler")
    assert first.debug is False
    assert first.cross_origin_isolation == "off"
    assert first.openapi_config is None

    first.route_handlers.append("route-a")
    first.dependencies["db"] = "session-a"
    first.guards.append(lambda: True)
    first.exception_handlers[ValueError] = lambda exc: exc
    first.after_exception.append(lambda exc: None)
    first.before_send.append(lambda msg: msg)
    first.on_startup.append(lambda: None)
    first.on_shutdown.append(lambda: None)
    first.plugins.append(MsgspecDIPlugin())
    first.state["token"] = "test-token-placeholder"
    first.stores["cache"] = {}
    first.type_encoders[int] = str
    first.tags.append("v1")
    first.on_app_init.append(lambda cfg: cfg)
    first.discovery_documents.append({"name": "doc"})
    first.on_app_ready.append(lambda app: None)

    assert second.route_handlers == []
    assert second.dependencies == {}
    assert second.guards == []
    assert second.exception_handlers == {}
    assert second.after_exception == []
    assert second.before_send == []
    assert second.on_startup == []
    assert second.on_shutdown == []
    assert second.plugins == []
    assert second.state == {}
    assert second.stores == {}
    assert second.type_encoders == {}
    assert second.tags == []
    assert second.on_app_init == []
    assert second.discovery_documents == []
    assert second.on_app_ready == []


def test_cross_origin_isolation_policy_normalizes_valid_paths() -> None:
    """CrossOriginIsolationPolicy normalizes canonical paths and scope helpers."""
    policy = CrossOriginIsolationPolicy(
        mode="credentialless",
        frontend_prefix="/app/",
        worker_paths=("/app/workers/db.js/",),
        shared_asset_prefixes=("/app/shared/",),
    )

    assert policy.mode == "credentialless"
    assert policy.frontend_prefix == "/app"
    assert policy.worker_paths == ("/app/workers/db.js",)
    assert policy.shared_asset_prefixes == ("/app/shared",)
    assert _isolation_path("/static/") == "/static"
    assert _isolation_path("/") == "/"
    assert _path_in_scope("/app/assets", "/app") is True
    assert _path_in_scope("/other", "/app") is False


@pytest.mark.parametrize(
    "kwargs",
    [
        {"mode": "invalid"},
        {"frontend_prefix": "relative/path"},
        {"frontend_prefix": "/app//sub"},
        {"frontend_prefix": "/app/../secret"},
        {"frontend_prefix": "/app", "shared_asset_prefixes": ("/app",)},
        {"frontend_prefix": "/app", "shared_asset_prefixes": ("/other",)},
        {"frontend_prefix": "/app", "worker_paths": ("/",)},
        {"frontend_prefix": "/app", "worker_paths": ("/outside/w.js",)},
        {
            "frontend_prefix": "/app",
            "shared_asset_prefixes": ("/app/shared",),
            "worker_paths": ("/app/shared/w.js",),
        },
    ],
)
def test_cross_origin_isolation_policy_rejects_invalid_configs(kwargs: dict[str, Any]) -> None:
    """CrossOriginIsolationPolicy enforces mode, path syntax, and scope containment."""
    with pytest.raises(ValueError):
        CrossOriginIsolationPolicy(**kwargs)


class _StubPluginSSRClient:
    """Minimal sync SSR client recording rendered page objects."""

    def __init__(self, label: str) -> None:
        self.label = label
        self.pages: list[dict[str, Any]] = []

    def render(self, page: dict[str, Any]) -> SSRResult:
        self.pages.append(page)
        return SSRResult(
            head=[f"<title>{self.label}</title>"],
            body=f'<div id="app">{self.label}</div>',
        )

    def invalidate(self, paths: list[str] | None = None) -> None:
        _ = paths

    def stop(self) -> None:
        return None


class _OwnedAsyncCloseSSRClient:
    """Stub owned SSR client exposing an async aclose hook."""

    def __init__(self) -> None:
        self.close_calls = 0

    async def render(self, page: dict[str, Any]) -> SSRResult:
        _ = page
        return SSRResult(head=[], body='<div id="app">owned-async</div>')

    async def aclose(self) -> None:
        self.close_calls += 1

    def stop(self) -> None:
        self.close_calls += 1


class _OwnedSyncCloseSSRClient:
    """Stub owned SSR client exposing a synchronous stop hook."""

    def __init__(self) -> None:
        self.close_calls = 0

    async def render(self, page: dict[str, Any]) -> SSRResult:
        _ = page
        return SSRResult(head=[], body='<div id="app">owned-sync</div>')

    def stop(self) -> None:
        self.close_calls += 1


@pytest.mark.parametrize(
    ("first_has_ssr", "first_has_csp"),
    [
        (True, True),
        (False, False),
        (True, False),
        (False, True),
    ],
)
def test_inertia_plugin_isolates_per_app_ssr_and_csp_state(
    first_has_ssr: bool,
    first_has_csp: bool,
) -> None:
    """Sharing one InertiaPlugin across two apps isolates SSR clients and CSP nonce management per app."""
    plugin = InertiaPlugin(InertiaConfig(version="v2", ssr=SSRConfig()))
    first_ssr = _StubPluginSSRClient("first-ssr")
    second_ssr = _StubPluginSSRClient("second-ssr")

    def _build_plugins(*, use_ssr: bool, ssr_client: _StubPluginSSRClient, use_csp: bool) -> list[Any]:
        items: list[Any] = [plugin]
        if use_ssr:
            items.append(SSRPlugin(client=cast("SyncSSRClient", ssr_client), async_mode=False))
        if use_csp:
            items.append(
                SecurityPlugin(
                    SecurityConfig(
                        require_default=False,
                        headers=SecurityHeadersConfig(
                            csp=ContentSecurityPolicy(
                                directives={"script-src": ("'self'",)},
                                nonce_directives=("script-src",),
                            )
                        ),
                    )
                )
            )
        return items

    first_app = Vertebra(plugins=_build_plugins(use_ssr=first_has_ssr, ssr_client=first_ssr, use_csp=first_has_csp))
    second_app = Vertebra(
        plugins=_build_plugins(use_ssr=not first_has_ssr, ssr_client=second_ssr, use_csp=not first_has_csp)
    )

    @first_app.get("/home", auth=public())
    def first_home() -> InertiaResponse:
        return inertia("Pages/First", {"slot": 1})

    @second_app.get("/home", auth=public())
    def second_home() -> InertiaResponse:
        return inertia("Pages/Second", {"slot": 2})

    assert first_app.state["inertia_middleware"] is plugin.async_middleware
    assert first_app.state["sync_inertia_middleware"] is plugin.sync_middleware
    assert second_app.state["inertia_middleware"] is not plugin.async_middleware
    assert second_app.state["sync_inertia_middleware"] is not plugin.sync_middleware
    assert first_app.dependency_context is not None
    assert second_app.dependency_context is not None
    assert first_app.dependency_context.solve_sync(AsyncInertiaMiddleware) is plugin.async_middleware
    assert second_app.dependency_context.solve_sync(AsyncInertiaMiddleware) is second_app.state["inertia_middleware"]
    assert first_app.dependency_context.solve_sync(SyncInertiaMiddleware) is plugin.sync_middleware
    assert (
        second_app.dependency_context.solve_sync(SyncInertiaMiddleware) is second_app.state["sync_inertia_middleware"]
    )

    headers = {"x-csp-nonce": "untrusted-header-nonce"}
    with SyncTestClient(first_app) as first_client, SyncTestClient(second_app) as second_client:
        first_html = first_client.get("/home", headers=headers).text
        second_html = second_client.get("/home", headers=headers).text

    assert ("first-ssr" in first_html) is first_has_ssr
    assert ("second-ssr" in first_html) is False
    assert ("second-ssr" in second_html) is (not first_has_ssr)
    assert ("first-ssr" in second_html) is False
    assert ("untrusted-header-nonce" in first_html) is (not first_has_csp)
    assert ("untrusted-header-nonce" in second_html) is first_has_csp


@pytest.mark.parametrize("close_kind", ["aclose", "stop"])
async def test_inertia_plugin_refcounts_owned_ssr_client_shutdown(
    close_kind: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Owned InertiaPlugin SSR clients stay open until the final attached application shuts down."""
    owned_client: _OwnedAsyncCloseSSRClient | _OwnedSyncCloseSSRClient = (
        _OwnedAsyncCloseSSRClient() if close_kind == "aclose" else _OwnedSyncCloseSSRClient()
    )
    monkeypatch.setattr(AsyncSSRClient, "from_config", lambda _cfg: cast("AsyncSSRClient", owned_client))

    plugin = InertiaPlugin(InertiaConfig(version="v2", ssr=SSRConfig(entry="ssr.js")))
    first_app = Vertebra(plugins=[plugin])
    second_app = Vertebra(plugins=[plugin])

    await first_app.shutdown()
    await first_app.shutdown()
    assert owned_client.close_calls == 0

    await second_app.shutdown()
    assert owned_client.close_calls == 1


@pytest.mark.parametrize("prebound_service", [False, True], ids=["plugin-owned-service", "caller-bound-service"])
def test_queue_plugin_fails_fast_on_second_app_and_allows_same_app_reinit(prebound_service: bool) -> None:
    """QueuePlugin rejects a second AppConfig in on_app_init without mutating state and stays idempotent on one app."""
    if prebound_service:
        owner = Vertebra()
        service = QueueService(config=QueueConfig(backend_url="memory://"))
        service.bind_di(owner.dependency_registry, owner.dependency_context)
        plugin = QueuePlugin(queue_service=service, auto_register_tasks=False)
    else:
        plugin = QueuePlugin(QueueConfig(backend_url="memory://"), auto_register_tasks=False)

    first_app = Vertebra(plugins=[plugin])
    second_cfg = AppConfig()
    with pytest.raises(ImproperConfigurationError, match="one plugin per application"):
        plugin.on_app_init(second_cfg)
    assert second_cfg.state == {}
    assert second_cfg.dependencies == {}
    assert second_cfg.on_startup == []
    assert second_cfg.on_shutdown == []

    with pytest.raises(ImproperConfigurationError, match="one plugin per application"):
        Vertebra(plugins=[plugin])
    assert first_app.state["queue_plugin"] is plugin

    single_plugin = QueuePlugin(QueueConfig(backend_url="memory://"), auto_register_tasks=False)
    same_cfg = AppConfig()
    assert single_plugin.on_app_init(same_cfg) is same_cfg
    hook_counts = (len(same_cfg.on_app_ready), len(same_cfg.on_startup), len(same_cfg.on_shutdown))
    assert single_plugin.on_app_init(same_cfg) is same_cfg
    assert (len(same_cfg.on_app_ready), len(same_cfg.on_startup), len(same_cfg.on_shutdown)) == hook_counts


async def test_security_plugin_refcounts_owned_jwks_and_iap_shutdown(monkeypatch: pytest.MonkeyPatch) -> None:
    """Owned JWKSVerifier and IapIdentitySource instances close only after the last attached app shuts down."""
    closed_jwks: list[JWKSVerifier] = []
    closed_iap: list[IapIdentitySource] = []

    async def record_jwks_aclose(verifier: JWKSVerifier) -> None:
        closed_jwks.append(verifier)

    def record_iap_close(source: IapIdentitySource) -> None:
        closed_iap.append(source)

    monkeypatch.setattr(JWKSVerifier, "aclose", record_jwks_aclose)
    monkeypatch.setattr(IapIdentitySource, "close", record_iap_close)

    plugin = SecurityPlugin(
        SecurityConfig(iap=IapConfig(audience="/projects/12345/global/backendServices/67890")),
        jwks=JWKSConfig(jwks_url="https://idp.example.test/.well-known/jwks.json"),
    )
    first_app = Vertebra(plugins=[plugin])
    second_app = Vertebra(plugins=[plugin])

    await first_app.shutdown()
    await first_app.shutdown()
    assert closed_jwks == []
    assert closed_iap == []

    await second_app.shutdown()
    assert closed_jwks == [cast("JWKSVerifier", plugin.jwks_verifier)]
    assert closed_iap == list(plugin.iap_sources)


def test_security_plugin_isolates_per_app_session_cookies() -> None:
    """A shared SecurityPlugin isolates resolved session cookie names and CSRF binding per app."""
    csrf_cfg = CsrfConfig(
        secret="csrf-isolation-test-secret-32-bytes",
        secure=False,
        allow_insecure=True,
        bind_session=True,
    )
    plugin = SecurityPlugin(SecurityConfig(csrf=csrf_cfg, require_default=False))

    app1 = Vertebra(
        plugins=[plugin],
        state={
            "session_config": ServerSideSessionConfig(
                secret="app1-session-test-secret-32-bytes!",
                store=MemoryStore(),
                cookie_name="app1_sid",
            )
        },
    )
    app2 = Vertebra(
        plugins=[plugin],
        state={
            "session_config": ServerSideSessionConfig(
                secret="app2-session-test-secret-32-bytes!",
                store=MemoryStore(),
                cookie_name="app2_sid",
            )
        },
    )
    app3 = Vertebra(plugins=[plugin])
    app4 = Vertebra(
        plugins=[
            SessionPlugin(
                ServerSideSessionConfig(
                    secret="app4-session-test-secret-32-bytes!",
                    store=MemoryStore(),
                    cookie_name="app4_sid",
                    secure=False,
                )
            ),
            plugin,
        ]
    )

    for app in (app1, app2, app3):

        @app.post("/submit", opt={"csrf_required": True})
        def submit() -> dict[str, str]:
            return {"status": "ok"}

    @app4.post("/login", auth=public())
    def login(request: Request) -> dict[str, str]:
        session = request.state["session"]
        session["user"] = "alice"
        session.rotate_id()
        return {"user": "alice"}

    @app4.get("/csrf", auth=public(issue_csrf_cookie=True))
    def issue_csrf() -> dict[str, bool]:
        return {"ok": True}

    @app4.post("/submit", opt={"csrf_required": True})
    def submit_app4() -> dict[str, str]:
        return {"status": "ok"}

    assert plugin.csrf_middleware is not None
    token_alpha = plugin.csrf_middleware.generate_token(binding="sid-alpha")
    token_beta = plugin.csrf_middleware.generate_token(binding="sid-beta")

    with (
        SyncTestClient(app1) as client1,
        SyncTestClient(app2) as client2,
        SyncTestClient(app3) as client3,
        SyncTestClient(app4) as client4,
    ):
        ok_app1 = client1.post(
            "/submit",
            headers={csrf_cfg.header_name: token_alpha},
            cookies={csrf_cfg.cookie_name: token_alpha, "app1_sid": "sid-alpha"},
        )
        wrong_cookie_app1 = client1.post(
            "/submit",
            headers={csrf_cfg.header_name: token_alpha},
            cookies={csrf_cfg.cookie_name: token_alpha, "app2_sid": "sid-alpha"},
        )
        ok_app2 = client2.post(
            "/submit",
            headers={csrf_cfg.header_name: token_beta},
            cookies={csrf_cfg.cookie_name: token_beta, "app2_sid": "sid-beta"},
        )
        wrong_cookie_app2 = client2.post(
            "/submit",
            headers={csrf_cfg.header_name: token_beta},
            cookies={csrf_cfg.cookie_name: token_beta, "app1_sid": "sid-beta"},
        )
        rejected_app3 = client3.post(
            "/submit",
            headers={csrf_cfg.header_name: token_alpha},
            cookies={csrf_cfg.cookie_name: token_alpha, "app1_sid": "sid-alpha"},
        )
        assert client4.post("/login").status_code == 200
        assert client4.get("/csrf").status_code == 200
        token_app4 = client4.cookies[csrf_cfg.cookie_name]
        ok_app4 = client4.post("/submit", headers={csrf_cfg.header_name: token_app4})

    assert ok_app1.status_code == 200
    assert wrong_cookie_app1.status_code == 403
    assert ok_app2.status_code == 200
    assert wrong_cookie_app2.status_code == 403
    assert rejected_app3.status_code == 403
    assert ok_app4.status_code == 200
    assert "app1_sid" in plugin._security_cookie_names(app1)
    assert "app2_sid" not in plugin._security_cookie_names(app1)
    assert "app2_sid" in plugin._security_cookie_names(app2)
    assert "app1_sid" not in plugin._security_cookie_names(app2)
    assert "app1_sid" not in plugin._security_cookie_names(app3)
    assert "app2_sid" not in plugin._security_cookie_names(app3)
    assert "app4_sid" in plugin._security_cookie_names(app4)


def test_register_plugin_receive_route_collects_routes_from_mounted_base_vertebra_app() -> None:
    """A Vertebra subclass registering ReceiveRoutePlugin receives routes from a mounted base Vertebra sub-app."""

    class _SubclassVertebra(Vertebra):
        pass

    class _RecordingReceivePlugin(ReceiveRoutePlugin):
        def __init__(self) -> None:
            self.paths: list[str] = []

        def receive_route(self, route: Any) -> None:
            self.paths.append(route.path)

    sub = Vertebra()

    @sub.get("/sub-http")
    def sub_http() -> dict[str, bool]:
        return {"ok": True}

    @sub.websocket("/sub-ws")
    async def sub_ws(websocket: WebSocket) -> None:
        del websocket

    parent = _SubclassVertebra()

    @parent.get("/root-http")
    def root_http() -> dict[str, bool]:
        return {"ok": True}

    parent.mount("/sub", sub)
    recorder = _RecordingReceivePlugin()
    parent.register(recorder)

    assert recorder.paths == ["/root-http", "/sub-http", "/sub-ws"]


async def test_autowire_plugin_discovers_controllers_and_services(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify AutowirePlugin scans domain packages, mounts controllers, and registers snake_case services."""
    pkg_name = f"aw_domain_{uuid.uuid4().hex[:8]}"
    pkg_dir = tmp_path / pkg_name
    pkg_dir.mkdir()
    (pkg_dir / "__init__.py").write_text("", encoding="utf-8")
    (pkg_dir / "items.py").write_text(
        "from vertebra.framework.routing.router import Controller, get\n\nclass SampleService:\n    def label(self) -> str:\n        return 'sample-ok'\n\nclass SampleController(Controller):\n    path = '/sample'\n\n    @get('/items')\n    def list_items(self) -> list[str]:\n        return ['a', 'b']"
        "\n",
        encoding="utf-8",
    )

    monkeypatch.syspath_prepend(str(tmp_path))
    try:
        plugin = AutowirePlugin(AutowireConfig(domain_packages=(pkg_name,)))
        app = Vertebra(plugins=[plugin])

        assert plugin in app.plugins.init
        assert app.plugins.get(AutowirePlugin) is plugin
        assert app.state["autowire_loader"] is plugin.loader
        assert isinstance(app.state["autowire_loader"], AutowireLoader)
        assert "/sample/items" in [route.path for route in app.routes]
        assert len(plugin.loader.services) == 1
        sample_service_cls = plugin.loader.services[0]
        assert sample_service_cls in app.dependencies
        assert app.dependencies[sample_service_cls].scope == "app"
        assert app.dependency_context is not None

        resolved_service = await app.dependency_context.solve(sample_service_cls)
        assert resolved_service.label() == "sample-ok"

        custom_sentinel = object()
        preserved_app = Vertebra(
            dependencies={sample_service_cls: Provider.value(custom_sentinel, key=sample_service_cls, scope="app")},
            plugins=[AutowirePlugin(AutowireConfig(domain_packages=(pkg_name,)))],
        )
        assert preserved_app.dependency_context is not None
        assert await preserved_app.dependency_context.solve(sample_service_cls) is custom_sentinel
    finally:
        for mod_name in [name for name in sys.modules if name == pkg_name or name.startswith(f"{pkg_name}.")]:
            sys.modules.pop(mod_name, None)


@pytest.mark.parametrize("state_key", ["autowire_loader", "custom_loader"])
def test_autowire_plugin_empty_domain_packages(state_key: str) -> None:
    """Verify AutowirePlugin with empty domain_packages initializes cleanly with zero discoveries."""
    plugin = AutowirePlugin(AutowireConfig(domain_packages=()), state_key=state_key)
    app = Vertebra(plugins=[plugin])

    assert plugin.config.domain_packages == ()
    assert plugin.loader.controllers == ()
    assert plugin.loader.services == ()
    assert app.state[state_key] is plugin.loader
    assert plugin in app.plugins.init
    assert app.plugins.get(AutowirePlugin) is plugin


def test_route_labels_thread_safe_concurrent_bind_and_label_for() -> None:
    """RouteLabels handles concurrent bind and label_for calls safely across threads."""
    labels = RouteLabels()
    apps = [Vertebra() for _ in range(4)]
    for idx, app in enumerate(apps):

        @app.get(f"/svc-{idx}/items")
        def _handler() -> dict[str, bool]:
            return {"ok": True}

    handler_ids = [next(iter(app.handler_index.keys())) for app in apps]
    requests = [
        Request.from_parts("GET", f"/svc-{idx}/items", b"", handler_id=hid) for idx, hid in enumerate(handler_ids)
    ]
    unindexed_req = Request.from_parts("GET", "/unknown", b"", handler_id=999_999)
    barrier = threading.Barrier(8)

    def _binder(app_idx: int) -> None:
        barrier.wait(timeout=5.0)
        for _ in range(50):
            labels.bind(apps[app_idx])

    def _reader() -> None:
        barrier.wait(timeout=5.0)
        for _ in range(200):
            for idx, req in enumerate(requests):
                resolved = labels.label_for(req)
                assert resolved is None or resolved == f"GET /svc-{idx}/items"
            assert labels.label_for(unindexed_req) is None

    with ThreadPoolExecutor(max_workers=8) as pool:
        futs = [pool.submit(_binder, idx) for idx in range(4)] + [pool.submit(_reader) for _ in range(4)]
        for fut in futs:
            fut.result(timeout=10.0)

    for idx, req in enumerate(requests):
        assert labels.label_for(req) == f"GET /svc-{idx}/items"
    assert labels.label_for(unindexed_req) is None


class _CustomValue:
    """Custom non-msgspec-native type for TypePlugin tests."""

    def __init__(self, raw: str) -> None:
        self.raw = raw


class _SubCustomValue(_CustomValue):
    """Subclass of _CustomValue for inheritance checks."""


class _SamplePluginConfig(PluginConfig):
    """Minimal PluginConfig subclass for ConfigurablePlugin tests."""

    plugin_class = cast("type[ConfigurablePlugin[Any]]", None)


class _CustomTypePlugin(TypePlugin[_SamplePluginConfig]):
    """Concrete TypePlugin supporting _CustomValue."""

    supported_type = _CustomValue


_SamplePluginConfig.plugin_class = _CustomTypePlugin


def test_plugin_config_merge_returns_self_and_configurable_plugin_is_generic() -> None:
    """PluginConfig.merge returns self and ConfigurablePlugin supports generic indexing."""
    cfg = _SamplePluginConfig()
    outer = _SamplePluginConfig()
    assert cfg.merge(outer) is cfg
    assert cfg.plugin_class is _CustomTypePlugin
    assert isinstance(_CustomTypePlugin(), ConfigurablePlugin)


@pytest.mark.parametrize(
    ("supported", "candidate", "expected"),
    [
        (_CustomValue, _CustomValue, True),
        (_CustomValue, _SubCustomValue, True),
        (_CustomValue, int, False),
        (_CustomValue, "not-a-type", False),
        (list[int], int, False),
        ((_CustomValue, str), _SubCustomValue, True),
    ],
)
def test_type_plugin_is_supported_type(supported: Any, candidate: Any, expected: bool) -> None:
    """TypePlugin.is_supported_type checks subclass matching safely for non-type inputs."""

    class _DynamicTypePlugin(TypePlugin[None]):
        supported_type = supported

    assert _DynamicTypePlugin().is_supported_type(candidate) is expected


def test_type_plugin_default_codec_methods_raise_not_implemented() -> None:
    """TypePlugin.decode and TypePlugin.encode raise NotImplementedError by default."""
    plugin = _CustomTypePlugin()
    with pytest.raises(NotImplementedError):
        plugin.decode(_CustomValue, "x", None)
    with pytest.raises(NotImplementedError):
        plugin.encode(_CustomValue("x"), None)


@pytest.mark.parametrize("bad_type", [int, str, list[int]])
def test_type_plugin_on_app_init_validates_custom_type(bad_type: Any) -> None:
    """TypePlugin.on_app_init accepts custom types and rejects msgspec-native types."""
    config = AppConfig()
    custom_plugin = _CustomTypePlugin()
    assert custom_plugin.on_app_init(config) is config
    assert custom_plugin in PluginRegistry([custom_plugin]).init

    class _BadTypePlugin(TypePlugin[None]):
        supported_type = bad_type

    with pytest.raises(ImproperConfigurationError, match="msgspec decodes and encodes without it"):
        _BadTypePlugin().on_app_init(config)


def test_security_cookies_weakref_and_register_plugin_preserves_app_config_fields() -> None:
    """SecurityPlugin releases cookie cache entries with apps and register_plugin forwards offload/cache configs."""
    plugin = SecurityPlugin(SecurityConfig(session_cookie="sid_weak"))
    assert isinstance(plugin._security_cookies_by_app, weakref.WeakKeyDictionary)
    ephemeral_app = Vertebra(plugins=[plugin])
    plugin._resolve_session_cookie_on_ready(ephemeral_app)
    assert ephemeral_app in plugin._security_cookies_by_app
    del ephemeral_app
    gc.collect()
    assert len(plugin._security_cookies_by_app) == 0

    jwks = JwksOffloadSpec(static_jwks_json='{"keys":[]}', issuers=("https://issuer.example",))
    cache_cfg = ResponseCacheConfig(store="rcache")
    static_mount = StaticMountOffloadSpec(
        path_prefix="/assets",
        directories=("/tmp",),
        html_mode=False,
        send_as_attachment=False,
        headers={},
    )
    app = Vertebra(jwks_config=jwks, response_cache_config=cache_cfg, static_mounts=(static_mount,))
    seen: list[tuple[Any, Any, tuple[Any, ...]]] = []

    class _InspectorPlugin(InitPlugin):
        def on_app_init(self, app_config: AppConfig) -> AppConfig:
            seen.append((app_config.jwks_config, app_config.response_cache_config, tuple(app_config.static_mounts)))
            return app_config

    app.register(_InspectorPlugin())
    assert seen == [(jwks, cache_cfg, (static_mount,))]
    assert app.jwks_config == jwks
    assert app.response_cache_config == cache_cfg
    assert app.static_mounts == (static_mount,)
