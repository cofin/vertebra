"""Unit tests for core plugin protocols, PluginRegistry, MsgspecDIPlugin, and AppConfig."""

from __future__ import annotations

import inspect
import subprocess
import sys
from typing import Annotated, Any, cast

import msgspec
import pytest

from vertebra.framework._config import (
    AppConfig,
    CrossOriginIsolationPolicy,
    _isolation_path,
    _path_in_scope,
)
from vertebra.framework._plugins import (
    CLIPlugin,
    CLIPluginProtocol,
    DIPlugin,
    FieldDefinition,
    InitPlugin,
    InitPluginProtocol,
    MsgspecDIPlugin,
    OpenAPISchemaPlugin,
    PluginRegistry,
    ReceiveRoutePlugin,
    SerializationPlugin,
)
from vertebra.typing import Empty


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


def test_importing_plugins_module_does_not_import_click() -> None:
    """Importing vertebra.framework._plugins avoids loading Click at runtime."""
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys, vertebra.framework._plugins; assert 'click' not in sys.modules",
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr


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
