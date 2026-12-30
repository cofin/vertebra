"""Vertebra MCP and A2A integration for litestar-mcp."""

import hashlib
import re
from threading import Lock
from typing import TYPE_CHECKING, Any, Literal, cast

from vertebra.typing import MissingDependencyError
from vertebra.utils import module_loader as _module_loader
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Sequence

    import msgspec
    from a2a.server.agent_execution import AgentExecutor
    from a2a.server.request_handlers import RequestHandler
    from a2a.types import AgentCard
    from litestar import Request
    from litestar.connection import ASGIConnection
    from litestar.response import Response
    from litestar.stores.base import Store
    from litestar_mcp import LitestarMCP, MCPConfig, MCPTaskConfig, Skill, SkillFile
    from litestar_mcp.a2a.config import A2AConfig
    from litestar_mcp.a2a.plugin import LitestarA2A
    from litestar_mcp.mcp.skills import SkillCatalog
    from litestar_mcp.mcp.tasks import MCPTaskExecutor

__all__ = (
    "JSONRPCFrameClassifier",
    "LitestarA2AMount",
    "ObjectStoreSkillSource",
    "WellKnownAgentCardOffload",
    "create_mcp_plugin",
    "create_shm_mcp_task_config",
)


class JSONRPCFrameClassifier:
    """Classifies incoming JSON-RPC frames with the Rust runtime, reading only the envelope fields."""

    __slots__ = ()

    def __init__(self) -> None:
        """Initialize the JSON-RPC frame classifier."""
        ensure_module("litestar_mcp", package="litestar-mcp")

    @staticmethod
    def classify(payload: bytes) -> tuple[int, str | None, str | None]:
        """Classify payload into (frame_kind, method, id).

        ``method`` is ``None`` when the frame has no ``method`` or its value is not a
        string, so the caller can answer Invalid Request with the frame's id.

        Raises:
            ValueError: If the payload is not a JSON object or array, is invalid JSON,
                repeats an envelope key, or carries an id that is not a string, number, or null.
        """
        native_mod = _module_loader.ensure_module("vertebra._vertebra")
        return cast("tuple[int, str | None, str | None]", native_mod.classify_jsonrpc_frame(payload))

    @staticmethod
    def is_call(payload: bytes) -> bool:
        """Return True if the JSON-RPC payload is a request call with an id."""
        frame_kind, _, msg_id = JSONRPCFrameClassifier.classify(payload)
        return frame_kind == 1 and msg_id is not None

    @staticmethod
    def is_notification(payload: bytes) -> bool:
        """Return True if the JSON-RPC payload is a notification without an id."""
        frame_kind, _, msg_id = JSONRPCFrameClassifier.classify(payload)
        return frame_kind == 0 or msg_id is None

    @staticmethod
    def is_batch(payload: bytes) -> bool:
        """Return True if the JSON-RPC payload is a batch array rejected in MCP 2026-07-28."""
        return payload.lstrip().startswith(b"[")


class ObjectStoreSkillSource:
    """Serve indexed skill versions with bounded, digest-verified object reads."""

    __slots__ = (
        "_catalogs",
        "_integrity_error",
        "_lock",
        "_max_bytes_per_skill",
        "_max_files_per_skill",
        "_prefix",
        "_skills",
        "_skills_by_name",
        "_store",
    )

    def __init__(
        self,
        store: Any,
        *,
        prefix: str = "skills",
        max_files_per_skill: int = 512,
        max_bytes_per_skill: int = 16_777_216,
    ) -> None:
        """Initialize an index over the configured object storage key prefix."""
        module = ensure_module("litestar_mcp", package="litestar-mcp")
        self._integrity_error = module.SkillIntegrityError
        self._store = store
        self._prefix = prefix.strip("/")
        self._max_files_per_skill = max(1, max_files_per_skill)
        self._max_bytes_per_skill = max(1, max_bytes_per_skill)
        self._lock = Lock()
        self._skills: tuple[Skill, ...] = ()
        self._skills_by_name: dict[str, Skill] = {}
        self._catalogs: list[SkillCatalog] = []

    @property
    def prefix(self) -> str:
        """Configured object storage key prefix."""
        return self._prefix

    @property
    def skills(self) -> "tuple[Skill, ...]":
        """Current immutable catalog snapshot in name order."""
        with self._lock:
            return self._skills

    def bind_catalog(self, catalog: "SkillCatalog") -> None:
        """Publish change notifications through a catalog owning this source."""
        with self._lock:
            if catalog not in self._catalogs:
                self._catalogs.append(catalog)

    def register_skill(self, skill: "Skill") -> None:
        """Register a validated manifest and replace the current snapshot atomically."""
        self._validate_manifest(skill)
        with self._lock:
            self._skills_by_name[skill.name] = skill
            self._refresh_snapshot()

    async def update_skill(self, skill: "Skill") -> None:
        """Register an updated manifest and notify subscribed catalog readers."""
        self.register_skill(skill)
        await self._notify_catalogs()

    async def remove_skill(self, name: str) -> bool:
        """Remove the indexed skill and notify catalog readers if it existed."""
        with self._lock:
            if self._skills_by_name.pop(name, None) is None:
                return False
            self._refresh_snapshot()
        await self._notify_catalogs()
        return True

    async def list_skills(self, request: "Request[Any, Any, Any]", /) -> "Sequence[Skill]":
        """Return the current skill snapshot."""
        _ = request
        return self.skills

    async def get_skill(self, request: "Request[Any, Any, Any]", name: str, /) -> "Skill | None":
        """Return the current skill matching the indexed name."""
        _ = request
        with self._lock:
            return self._skills_by_name.get(name)

    async def read_file(self, request: "Request[Any, Any, Any]", skill: "Skill", file: "SkillFile", /) -> bytes:
        """Read only the selected manifest entry and verify its byte length and digest."""
        _ = request
        self._validate_manifest(skill)
        if file not in skill.files:
            raise LookupError(f"Skill file is absent from its manifest: {file.uri}")
        path = file.uri.removeprefix("skill://")
        key = f"{self._prefix}/{path}" if self._prefix else path
        head = getattr(self._store, "head", None)
        get_range = getattr(self._store, "get_range", None)
        if callable(head) and callable(get_range):
            metadata = await self._read(head, key)
            if metadata is None:
                raise LookupError(f"Skill file not found in storage: {key}")
            if metadata.size != file.size:
                raise self._integrity_error(f"Skill file size mismatch for {file.uri}")
            raw = await self._read(get_range, key, 0, file.size) if file.size else b""
        else:
            get = getattr(self._store, "get", None)
            raw = await self._read(get, key) if callable(get) else None
        if raw is None:
            raise LookupError(f"Skill file not found in storage: {key}")
        if len(raw) != file.size:
            raise self._integrity_error(f"Skill file size mismatch for {file.uri}")
        data = bytes(raw)
        if f"sha256:{hashlib.sha256(data).hexdigest()}" != file.digest:
            raise self._integrity_error(f"Skill file digest mismatch for {file.uri}")
        return data

    async def _notify_catalogs(self) -> None:
        with self._lock:
            catalogs = tuple(self._catalogs)
        for catalog in catalogs:
            await catalog.notify_list_changed()

    def _validate_manifest(self, skill: "Skill") -> None:
        if len(skill.files) > self._max_files_per_skill:
            raise self._integrity_error(f"Skill {skill.name} exceeds its file count limit")
        if sum(file.size for file in skill.files) > self._max_bytes_per_skill:
            raise self._integrity_error(f"Skill {skill.name} exceeds its aggregate byte limit")

    def _refresh_snapshot(self) -> None:
        self._skills = tuple(self._skills_by_name[name] for name in sorted(self._skills_by_name))

    @staticmethod
    async def _read(get: "Callable[..., Any]", *args: Any) -> Any:
        inspect_mod = _module_loader.ensure_module("inspect")
        if inspect_mod.iscoroutinefunction(get):
            return await get(*args)
        conc_mod = _module_loader.ensure_module("vertebra.utils.concurrency")
        value = await conc_mod.run_sync(get, *args)
        return await value if inspect_mod.isawaitable(value) else value


def create_shm_mcp_task_config(
    store: "Store | None" = None,
    *,
    default_ttl_ms: int = 300_000,
    max_ttl_ms: int = 3_600_000,
    poll_interval_ms: int = 1_000,
    executor: 'MCPTaskExecutor | Literal["in_process"] | bool | None' = None,
) -> "MCPTaskConfig":
    """Create an MCPTaskConfig backed by Vertebra ResponseCacheStore."""
    litestar_mcp_mod = ensure_module("litestar_mcp", package="litestar-mcp")
    store_mod = _module_loader.ensure_module("vertebra.extensions.litestar.store")
    resolved_store = store if store is not None else store_mod.ResponseCacheStore()
    return cast(
        "MCPTaskConfig",
        litestar_mcp_mod.MCPTaskConfig(
            store=resolved_store,
            default_ttl_ms=default_ttl_ms,
            max_ttl_ms=max_ttl_ms,
            poll_interval_ms=poll_interval_ms,
            executor=executor,
        ),
    )


def create_mcp_plugin(
    config: "MCPConfig | None" = None,
    *,
    name: str = "Vertebra MCP API",
    enable_tasks: bool = True,
    task_executor: 'MCPTaskExecutor | Literal["in_process"] | bool | None' = None,
    registry: Any | None = None,
    expose_well_known: bool = True,
    well_known_path: str = "/.well-known/mcp.json",
    **kwargs: Any,
) -> "LitestarMCP":
    """Create an upstream LitestarMCP plugin with optional Vertebra task and discovery support.

    The registry argument is retained for callers of the prior factory signature.
    The published catalog follows the upstream MCP plugin's route registration.
    """
    del registry
    module = ensure_module("litestar_mcp", package="litestar-mcp")
    supported = getattr(module, "SUPPORTED_PROTOCOL_VERSIONS", ())
    ver_fn = globals().get("version") or globals()["__getattr__"]("version")
    installed = re.match(r"(\d+)\.(\d+)\.(\d+)(?:[.+]|$)", ver_fn("litestar-mcp"))
    if (
        installed is None
        or tuple(map(int, installed.groups())) < (0, 22, 0)
        or not {
            "2026-07-28",
            "2025-11-25",
        }.issubset(supported)
    ):
        raise MissingDependencyError("litestar-mcp", install_package="litestar-mcp>=0.22.0")
    if config is not None and task_executor is not None:
        msg = "Cannot pass both config and task_executor to create_mcp_plugin"
        raise ValueError(msg)
    resolved = (
        config
        if config is not None
        else module.MCPConfig(
            name=name,
            tasks=create_shm_mcp_task_config(executor=task_executor) if enable_tasks else False,
            **kwargs,
        )
    )
    plugin = cast("LitestarMCP", module.LitestarMCP(resolved))
    bind_skill_sources(plugin)
    if expose_well_known:
        plugin.register_dynamic_handler(mcp_descriptor_handler(plugin, well_known_path))
    return plugin


def normalized_path(path: str) -> str:
    """Normalize the leading and trailing slashes used by Litestar route ownership."""
    return "/" + path.strip("/")


def _join_route_path(prefix: str, path: str) -> str:
    base = "" if prefix in {"", "/"} else "/" + prefix.strip("/")
    leaf = "" if path in {"", "/"} else "/" + path.strip("/")
    return base + leaf or "/"


def _controller_accepts_owner(controller_cls: type[Any]) -> bool:
    inspect_mod = _module_loader.ensure_module("inspect")
    try:
        params = inspect_mod.signature(controller_cls.__init__).parameters
    except (TypeError, ValueError):
        return False
    return "owner" in params


def _collect_route_paths(handlers: "Iterable[Any]", *, litestar: Any, prefix: str = "") -> set[str]:
    paths: set[str] = set()
    for handler in handlers:
        if isinstance(handler, litestar.Router):
            router_routes = getattr(handler, "routes", None)
            if router_routes is not None:
                paths.update(_join_route_path(prefix, route.path) for route in router_routes)
            else:
                next_prefix = _join_route_path(prefix, getattr(handler, "path", "/") or "/")
                paths.update(
                    _collect_route_paths(
                        getattr(handler, "route_handlers", ()) or (), litestar=litestar, prefix=next_prefix
                    )
                )
        elif isinstance(handler, type) and issubclass(handler, litestar.Controller):
            if _controller_accepts_owner(handler):
                owner = litestar.Router(path="/", route_handlers=[])
                controller = handler(owner=owner)
            else:
                controller = handler()
            as_router = getattr(controller, "as_router", None)
            if callable(as_router):
                paths.update(_collect_route_paths((as_router(),), litestar=litestar, prefix=prefix))
            else:
                next_prefix = _join_route_path(prefix, getattr(controller, "path", "/") or "/")
                paths.update(
                    _collect_route_paths(
                        getattr(controller, "route_handlers", ()) or (),
                        litestar=litestar,
                        prefix=next_prefix,
                    )
                )
        else:
            paths.update(_join_route_path(prefix, path) for path in getattr(handler, "paths", ()) or ())
    return paths


def route_paths(handlers: "Iterable[Any]") -> set[str]:
    """Resolve effective paths using Litestar's router without changing original ownership."""
    litestar = ensure_module("litestar", package="litestar")
    return _collect_route_paths(handlers, litestar=litestar)


def configure_app_mcp(app_config: Any, config: "MCPConfig") -> "LitestarMCP":
    """Resolve one upstream MCP owner before either plugin installs its routes."""
    module = ensure_module("litestar_mcp", package="litestar-mcp")
    endpoint = normalized_path(config.base_path)
    plugins = app_config.plugins
    existing = [plugin for plugin in plugins if isinstance(plugin, module.LitestarMCP)]
    if existing:
        if len(existing) != 1 or existing[0].config != config:
            raise ValueError("A Litestar app supports one configured upstream MCP plugin")
        plugin = cast("LitestarMCP", existing[0])
        bind_skill_sources(plugin)
        discovery_path = "/.well-known/mcp.json"
        if discovery_path not in route_paths(app_config.route_handlers) | route_paths(plugin._dynamic_handlers):
            app_config.route_handlers.append(mcp_descriptor_handler(plugin, discovery_path))
    else:
        occupied = route_paths(app_config.route_handlers)
        if endpoint in occupied:
            raise ValueError(f"LitestarMCP route conflicts with an existing Litestar route at {endpoint}")
        plugin = create_mcp_plugin(config, expose_well_known="/.well-known/mcp.json" not in occupied)
        plugins.append(plugin)
    app_config.state["litestar_mcp_plugin"] = plugin
    return plugin


def bind_skill_sources(plugin: "LitestarMCP") -> None:
    """Connect storage-backed skill updates to the effective upstream catalog."""
    catalog = plugin.skill_catalog
    if catalog is not None:
        for source in catalog.sources:
            if isinstance(source, ObjectStoreSkillSource):
                source.bind_catalog(catalog)


def mcp_descriptor_handler(plugin: "LitestarMCP", path: str) -> Any:
    """Create a descriptor honoring the actual endpoint's filters and request context."""
    litestar = ensure_module("litestar", package="litestar")
    service = ensure_module("litestar_mcp.mcp.service", package="litestar-mcp")
    models_mod = _module_loader.ensure_module("vertebra.agent.mcp.models")
    routes_mod = _module_loader.ensure_module("vertebra.agent.mcp.routes")
    config = plugin.config
    opt = dict(config.route_opt or {})
    if config.auth is not None:
        opt["auth"] = config.auth
    elif not config.guards and "auth" not in opt:
        opt.setdefault("exclude_from_auth", True)

    async def descriptor(request: "Request[Any, Any, Any]") -> dict[str, Any]:
        upstream = service.MCPHandlerService(
            config=config,
            discovered_tools=plugin.discovered_tools,
            discovered_resources=plugin.discovered_resources,
            discovered_prompts=plugin.discovered_prompts,
            app_ref=request.app,
            registry=plugin.registry,
            skill_catalog=plugin.skill_catalog,
        )
        tools = upstream.build_tool_entries(include_app_only=not config.filter_app_only_tools)
        skills: list[str] = []
        if plugin.skill_catalog is not None:
            context = service.MCPRequestContext(client_id="discovery", owner_id=None, request=request)
            params: dict[str, Any] = {}
            while True:
                page = await upstream.skills_list(params, context)
                skills.extend(entry["frontmatter"]["name"] for entry in page["skills"])
                cursor = page.get("nextCursor")
                if cursor is None:
                    break
                params["cursor"] = cursor
        openapi = request.app.openapi_config
        return cast(
            "dict[str, Any]",
            routes_mod.build_well_known_mcp_document(
                models_mod.MCPConfig(
                    server_name=config.name or (openapi.title if openapi is not None else "Litestar MCP Server"),
                    server_version=openapi.version if openapi is not None else "1.0.0",
                    path=normalized_path(config.base_path),
                    well_known_path=path,
                ),
                tool_names=(entry["name"] for entry in tools),
                skill_names=skills,
            ),
        )

    return litestar.get(
        path,
        include_in_schema=False,
        guards=config.guards,
        opt=opt,
        signature_namespace={"Request": litestar.Request},
    )(descriptor)


if TYPE_CHECKING:

    class LitestarA2AMount(msgspec.Struct, frozen=True, kw_only=True):
        """Configure an upstream A2A mount using its protoc-generated AgentCard."""

        agent_card: AgentCard
        request_handler: RequestHandler | AgentExecutor
        config: A2AConfig | None = None

        def build_plugin(self) -> LitestarA2A: ...

    class WellKnownAgentCardOffload(msgspec.Struct, frozen=True, gc=False, kw_only=True):
        """Offload specification and pre-serialized bytes for /.well-known/agent-card.json."""

        path: str = "/.well-known/agent-card.json"
        body_bytes: bytes
        etag: str
        max_age: int = 300

        @classmethod
        def from_card(
            cls,
            card: Any,
            *,
            path: str = "/.well-known/agent-card.json",
            max_age: int = 300,
        ) -> "WellKnownAgentCardOffload": ...

        @classmethod
        def from_mcp_config(
            cls,
            config: Any,
            registry: Any = None,
            *,
            tool_names: Iterable[str] | None = None,
            skill_names: Iterable[str] | None = None,
            path: str = "/.well-known/mcp.json",
            max_age: int = 300,
        ) -> "WellKnownAgentCardOffload": ...

        def matches_if_none_match(self, connection: ASGIConnection[Any, Any, Any, Any]) -> bool: ...

        def create_response(self, connection: ASGIConnection[Any, Any, Any, Any]) -> Response[bytes]: ...

else:
    _CLASS_LOCK = Lock()

    def _get_litestar_a2a_mount_cls() -> type[Any]:
        cached = globals().get("LitestarA2AMount")
        if isinstance(cached, type):
            return cached
        with _CLASS_LOCK:
            cached = globals().get("LitestarA2AMount")
            if isinstance(cached, type):
                return cached
            msgspec_mod = _module_loader.ensure_module("msgspec")

            class LitestarA2AMount(msgspec_mod.Struct, frozen=True, kw_only=True):
                """Configure an upstream A2A mount using its protoc-generated AgentCard."""

                agent_card: "AgentCard"
                request_handler: "RequestHandler | AgentExecutor"
                config: "A2AConfig | None" = None

                def build_plugin(self) -> "LitestarA2A":
                    """Use Litestar's native SSE transport with the application's SDK handler."""
                    ensure_module("litestar_mcp", package="litestar-mcp")
                    module = ensure_module(
                        "litestar_mcp.a2a.plugin",
                        package="a2a-sdk",
                        install_package="a2a-sdk[signing]>=1.4.1",
                    )
                    return cast("LitestarA2A", module.LitestarA2A(self.agent_card, self.request_handler, self.config))

            LitestarA2AMount.__module__ = __name__
            LitestarA2AMount.__qualname__ = "LitestarA2AMount"
            globals()["LitestarA2AMount"] = LitestarA2AMount
            return LitestarA2AMount

    def _get_well_known_agent_card_offload_cls() -> type[Any]:
        cached = globals().get("WellKnownAgentCardOffload")
        if isinstance(cached, type):
            return cached
        with _CLASS_LOCK:
            cached = globals().get("WellKnownAgentCardOffload")
            if isinstance(cached, type):
                return cached
            msgspec_mod = _module_loader.ensure_module("msgspec")

            class WellKnownAgentCardOffload(msgspec_mod.Struct, frozen=True, gc=False, kw_only=True):
                """Offload specification and pre-serialized bytes for /.well-known/agent-card.json."""

                path: str = "/.well-known/agent-card.json"
                body_bytes: bytes
                etag: str
                max_age: int = 300

                @classmethod
                def from_card(
                    cls,
                    card: Any,
                    *,
                    path: str = "/.well-known/agent-card.json",
                    max_age: int = 300,
                ) -> Any:
                    """Construct an offload descriptor from an AgentCard object or dictionary."""
                    ensure_module("litestar_mcp", package="litestar-mcp")
                    if hasattr(card, "model_dump_json"):
                        raw_json = card.model_dump_json()
                        payload = raw_json.encode("utf-8") if isinstance(raw_json, str) else bytes(raw_json)
                    elif isinstance(card, (bytes, bytearray)):
                        payload = bytes(card)
                    elif isinstance(card, str):
                        payload = card.encode("utf-8")
                    else:
                        serializers = _module_loader.ensure_module("vertebra.utils.serializers")
                        payload = serializers.encode_json_bytes(
                            card if isinstance(card, dict) else getattr(card, "__dict__", {})
                        )

                    digest = hashlib.sha256(payload).hexdigest()
                    etag = f'"{digest}"'
                    return cls(path=path, body_bytes=payload, etag=etag, max_age=max_age)

                @classmethod
                def from_mcp_config(
                    cls,
                    config: Any,
                    registry: Any = None,
                    *,
                    tool_names: "Iterable[str] | None" = None,
                    skill_names: "Iterable[str] | None" = None,
                    path: str = "/.well-known/mcp.json",
                    max_age: int = 300,
                ) -> Any:
                    """Construct an offload descriptor for canonical `/.well-known/mcp.json` discovery."""
                    ensure_module("litestar_mcp", package="litestar-mcp")
                    routes_mod = _module_loader.ensure_module("vertebra.agent.mcp.routes")
                    payload = routes_mod.render_well_known_mcp_json(
                        config, registry, tool_names=tool_names, skill_names=skill_names
                    )
                    digest = hashlib.sha256(payload).hexdigest()
                    etag = f'"{digest}"'
                    return cls(path=path, body_bytes=payload, etag=etag, max_age=max_age)

                def matches_if_none_match(self, connection: "ASGIConnection[Any, Any, Any, Any]") -> bool:
                    """Return True if the incoming request If-None-Match header matches this card's ETag."""
                    header_val = connection.headers.get("if-none-match")
                    if not header_val:
                        return False
                    return header_val.strip() in {self.etag, f"W/{self.etag}", "*"}

                def create_response(self, connection: "ASGIConnection[Any, Any, Any, Any]") -> "Response[bytes]":
                    """Create an HTTP 200 or 304 response with ETag and Cache-Control headers."""
                    ensure_module("litestar_mcp", package="litestar-mcp")
                    response_mod = ensure_module("litestar.response", package="litestar")
                    response_cls = response_mod.Response

                    headers = {
                        "etag": self.etag,
                        "cache-control": f"public, max-age={self.max_age}",
                    }
                    if self.matches_if_none_match(connection):
                        return cast("Response[bytes]", response_cls(b"", status_code=304, headers=headers))
                    return cast(
                        "Response[bytes]",
                        response_cls(
                            self.body_bytes,
                            status_code=200,
                            media_type="application/json",
                            headers=headers,
                        ),
                    )

            WellKnownAgentCardOffload.__module__ = __name__
            WellKnownAgentCardOffload.__qualname__ = "WellKnownAgentCardOffload"
            globals()["WellKnownAgentCardOffload"] = WellKnownAgentCardOffload
            return WellKnownAgentCardOffload

    def __getattr__(name: str) -> Any:
        """Lazily construct ``msgspec.Struct`` descriptors and ``importlib.metadata.version`` on first access."""
        if name == "LitestarA2AMount":
            return _get_litestar_a2a_mount_cls()
        if name == "WellKnownAgentCardOffload":
            return _get_well_known_agent_card_offload_cls()
        if name == "version":
            metadata_mod = _module_loader.ensure_module("importlib.metadata")
            ver_fn = metadata_mod.version
            globals()["version"] = ver_fn
            return ver_fn
        msg = f"module {__name__!r} has no attribute {name!r}"
        raise AttributeError(msg)


def __dir__() -> list[str]:
    """Include lazy exports in module directory listings."""
    return sorted(set(globals()) | set(__all__))
