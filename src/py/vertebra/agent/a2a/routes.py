"""Native Agent Card discovery, JSON-RPC, and HTTP+JSON bindings for A2A 1.0."""

import contextlib
import hashlib
import logging
import re
import threading
from collections import OrderedDict
from collections.abc import (
    AsyncGenerator,
    AsyncIterator,
    Awaitable,
    Callable,
    Coroutine,
    KeysView,
    Mapping,
)
from functools import cache
from types import ModuleType
from typing import TYPE_CHECKING, Any, Literal, NamedTuple, cast
from urllib.parse import parse_qs, unquote

import msgspec

from vertebra._vertebra import Request
from vertebra.agent.a2a import models, wire
from vertebra.agent.a2a.models import AgentCard
from vertebra.agent.a2a.service import HUB_WIRE, A2AService, HubWireRequest
from vertebra.agent.core.awaitables import aclose_quietly
from vertebra.agent.core.context import (
    AgentContext,
    CallerIdentity,
    LoweredHeaders,
    current_agent_context,
    enter_request_task,
)
from vertebra.agent.core.identity import IdentityRequest, resolve_caller_identity
from vertebra.agent.core.jsonrpc import JSONRPCException
from vertebra.agent.core.sse import SseFrame
from vertebra.framework.routing.router import Route
from vertebra.server.discovery import DiscoveryDocument
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from a2a.types import a2a_pb2 as pb
    from a2a.utils.errors import A2AError
    from google.protobuf.message import Message as ProtobufMessage
    from starlette.datastructures import QueryParams

    from vertebra._vertebra import TopicSubscription
    from vertebra.agent.a2a._v03_compat import V03CompatDispatcher
    from vertebra.agent.a2a.config import A2AConfig
    from vertebra.agent.a2a.sdk import A2ABindingsConfig, A2ACall, A2AEventStream, A2ARequestHandler
    from vertebra.agent.core.identity import IdentitySource
    from vertebra.agent.core.sse_hub import StreamBody
    from vertebra.agent.mcp.registry import ToolRegistry
    from vertebra.framework import Vertebra

__all__ = ("A2AHttpHandler",)

HttpResponse = tuple[int, dict[str, str], "bytes | StreamBody"]


class A2AHttpHandler:
    """Streamable HTTP route handler coordinating validation, caching, and dispatch for A2A 1.0."""

    def __init__(
        self,
        service: A2AService,
        *,
        registry: "ToolRegistry | None" = None,
        bindings: "A2ABindingsConfig | None" = None,
    ) -> None:
        self.service = service
        self.config: A2AConfig = service.config
        self.registry = registry if registry is not None else service.tool_registry
        self.bindings = bindings
        self.request_handler: A2ARequestHandler | None = None
        self._http_sdk: _HttpSdk | None = None
        self._v03_compat: V03CompatDispatcher | None = None
        self._rpc_path = self._route_path(self.config.path)
        self._card_path = self._route_path(self.config.agent_card_path)
        self._tenant_header: str | None = (
            self.config.tenant_header.lower() if self.config.tenant_header is not None else None
        )
        self._v03_path = (
            self._rpc_path
            if bindings is None
            else (self._route_path(bindings.v03_path) if bindings.v03_path is not None else None)
        )
        self._rest_prefix = (
            None
            if not self.config.enable_rest or bindings is None or bindings.http_json_path is None
            else (self._route_path(bindings.http_json_path).rstrip("/"))
        )
        self._rest_lead = self._rest_prefix + "/" if self._rest_prefix is not None else None
        self._card_lock = threading.Lock()
        self._card_memo: OrderedDict[tuple[str, int], _CardEntry] = OrderedDict()
        self._card_generation = 0
        registries = {id(source): source for source in (self.registry, service.tool_registry) if source is not None}
        for source in registries.values():
            source.add_listener(self._refresh_card)
        v03_card = self.config.agent_card
        if (
            bindings is None
            and v03_card is not None
            and (self.config.card_secret or v03_card.signatures)
            and not (self.config.base_url or "").strip()
            and not v03_card.has_explicit_interfaces()
        ):
            raise ValueError("A2A card signing requires a configured public base URL or absolute interfaces")
        if bindings is not None:
            if bindings.card_signer is not None and not (self.config.base_url or "").strip():
                raise ValueError("A2A card signing requires a configured public base URL")
            self._http_sdk = self._load_http_sdk()
            self.request_handler = self._http_sdk.adapter.A2ARequestHandler(
                service, bindings, resolve_interfaces=self._interfaces
            )
            self._v03_compat = self._http_sdk.v03_compat.V03CompatDispatcher(self.request_handler)

    def mount(self, app: "Vertebra", *, identity_source: "IdentitySource | None" = None) -> None:
        """Register native discovery, JSON-RPC, HTTP+JSON, explicit 0.3, and ingress gRPC routes."""
        self.service.mark_native_mount()
        if self.request_handler is not None:
            self.service.set_wire_encoder("1.0", self._stream_payload)

        bindings = self.bindings
        inline_allowed = (
            bindings is not None and bindings.authorize_tenant is None and not self.service.task_store.blocking_io
        )
        fixed_origin = bool((self.config.base_url or "").strip())

        async def resolve(
            request: Request, headers: dict[str, str], path: str, discovery: bool, rest: _RestRoute | None
        ) -> AgentContext | None:
            """Enter a request task when needed and return the caller context for one native request."""
            current = AgentContext.current()
            inline = discovery or (
                rest is not None
                and rest[3] == "1.0"
                and inline_allowed
                and _OPERATIONS[rest[0]].inline
                and (current is not None or identity_source is None)
            )
            if not inline:
                await enter_request_task()
            scope: Mapping[str, Any] | None = None
            if not discovery and current is None:
                scope = cast("Mapping[str, Any]", request.asgi_scope())
            if (
                not fixed_origin
                and "x-forwarded-proto" not in headers
                and (
                    discovery
                    or scope is not None
                    or path == self._rpc_path
                    or (rest is not None and rest[0] == "GetExtendedAgentCard")
                )
            ):
                if scope is None:
                    scope = cast("Mapping[str, Any]", request.asgi_scope())
                if scope.get("scheme") == "https":
                    headers["x-forwarded-proto"] = "https"
            if discovery or current is not None:
                return current
            assert scope is not None
            return await self.request_context(scope, headers, identity_source)

        def _extract_headers(request: Request) -> dict[str, str]:
            headers = request.headers_dict()
            get_all = getattr(request.headers, "get_all", None)
            if callable(get_all):
                versions: Any = get_all("a2a-version")
                if versions and len(versions) > 1:
                    lowered = LoweredHeaders(headers)
                    existing = headers.duplicates if isinstance(headers, LoweredHeaders) else frozenset()
                    lowered.duplicates = existing | {"a2a-version"}
                    lowered["a2a-version"] = ", ".join(str(v) for v in versions)
                    headers = lowered
                for ext_name in ("a2a-extensions", "x-a2a-extensions"):
                    values: Any = get_all(ext_name)
                    if values and len(values) > 1:
                        headers[ext_name] = ", ".join(str(v) for v in values)
            return headers

        async def endpoint(request: Request) -> HttpResponse:
            method = request.method
            raw_path, _, raw_query = request.path.partition("?")
            path = self._route_path(raw_path)
            rest = self._resolve_rest(method, path)
            discovery = method == "OPTIONS" or (method == "GET" and path == self._card_path)
            headers = _extract_headers(request)
            context = await resolve(request, headers, path, discovery, rest)
            response = self._route(
                method, path, headers, request.body or b"", context, request.query or raw_query, rest
            )
            return response if isinstance(response, tuple) else await response

        inline_rest = _INLINE_REST if inline_allowed else frozenset()
        handle_rest = self._handle_rest
        handle_v03_rest = self._handle_v03_rest

        def rest_endpoint(
            resolve_rest: Callable[[Mapping[str, str]], _RestRoute | None],
        ) -> Callable[..., Awaitable[HttpResponse]]:
            async def operation(request: Request) -> HttpResponse:
                rest = resolve_rest(request.path_params)
                if rest is None:
                    return _NOT_FOUND
                headers = _extract_headers(request)
                name, fields, tenant, _version = rest
                context = current_agent_context() if name in inline_rest else None
                if context is None:
                    context = await resolve(request, headers, request.path, False, rest)
                return await handle_rest(
                    name, headers, request.body or b"", request.query or "", fields, tenant, context
                )

            return operation

        def v03_rest_endpoint(
            resolve_v03: Callable[[Mapping[str, str]], _RestRoute | None],
        ) -> Callable[..., Awaitable[HttpResponse]]:
            async def operation(request: Request) -> HttpResponse:
                rest = resolve_v03(request.path_params)
                if rest is None:
                    return _NOT_FOUND
                headers = _extract_headers(request)
                name, fields, _tenant, _version = rest
                context = await resolve(request, headers, request.path, False, rest)
                return await handle_v03_rest(name, headers, request.body or b"", request.query or "", fields, context)

            return operation

        rest_templates = frozenset(
            (method, self._rest_prefix + tenant + path)
            for method, path in _REST_MOUNTS
            for tenant in ("", "/{tenant}")
            if self._rest_prefix is not None and self.request_handler is not None
        )
        v03_rest_templates = frozenset(
            (method, self._rest_prefix + path)
            for method, path in _REST_V03_MOUNTS
            if self._rest_prefix is not None and self.request_handler is not None
        )
        card_opt = dict(self.config.agent_card_route_opt)
        for method, path in self.route_bindings():
            if (method, path) in v03_rest_templates:
                app.route(path, http_method=method)(v03_rest_endpoint(self._rest_v03_resolver(method, path)))
            elif (method, path) in rest_templates:
                app.route(path, http_method=method)(rest_endpoint(self._rest_resolver(method, path)))
            elif path == self._card_path and card_opt:
                app.add_route(Route(method=method, path=path, handler=endpoint, opt=dict(card_opt)))
            else:
                app.route(path, http_method=method)(endpoint)
        if self.request_handler is not None and self._rpc_path != "/":
            for method in ("POST", "OPTIONS"):
                app.add_route(
                    Route(
                        method=method,
                        path=self._rpc_path + "/",
                        handler=endpoint,
                        preserve_trailing_slash=True,
                        opt={"exclude_from_schema": True},
                    )
                )
        if (document := self.discovery_document()) is not None:
            app.publish_discovery_document(document)
        if bindings is not None and bindings.grpc_ingress and self.request_handler is not None:
            grpc_routes = ensure_module(
                "vertebra.agent.a2a.grpc_routes", package="a2a-sdk", install_package="a2a-sdk[signing]>=1.4.1"
            )
            grpc_routes.mount_a2a_grpc(
                app, self.request_handler, identity_source=identity_source, require_auth=bindings.grpc_require_auth
            )

    def route_bindings(self) -> tuple[tuple[str, str], ...]:
        """Return the configured route methods and paths for an HTTP framework mount."""
        mounts = {("GET", self._card_path)}
        if self.request_handler is not None:
            mounts.add(("POST", self._rpc_path))
        if self._v03_path is not None:
            mounts.add(("POST", self._v03_path))
        if self._rest_prefix is not None:
            for method, path in _REST_MOUNTS:
                mounts.add((method, self._rest_prefix + path))
                mounts.add((method, self._rest_prefix + "/{tenant}" + path))
            for method, path in _REST_V03_MOUNTS:
                mounts.add((method, self._rest_prefix + path))
        mounts.update(("OPTIONS", path) for _, path in tuple(mounts))
        return tuple(sorted(mounts))

    async def request_context(
        self,
        scope: Mapping[str, Any],
        headers: Mapping[str, str],
        identity_source: "IdentitySource | None" = None,
    ) -> AgentContext:
        """Resolve trusted connection identity with the same policy on every HTTP mount."""
        if (current := AgentContext.current()) is not None:
            return current
        client = scope.get("client")
        peer = client[0] if client else None
        raw_path = _scope_raw_path(scope)
        resolved_source = None
        if identity_source is not None:
            resolved_source = ResolvedIdentitySource(
                await resolve_caller_identity(identity_source, headers, peer, raw_path=raw_path)
            )
        return AgentContext.from_headers(
            headers,
            peer=peer,
            raw_path=raw_path,
            identity_source=resolved_source,
            user=scope.get("user"),
            auth=scope.get("auth"),
        )

    def discovery_document(self) -> DiscoveryDocument | None:
        """Return the agent card as a discovery document when its origin is fixed.

        The origin is fixed when a public base URL is configured, or when a v0.3-only card
        declares absolute interfaces. Cards whose URLs follow request headers return `None`.
        """
        if self.request_handler is not None:
            fixed = self.config.base_url is not None
        else:
            card = self.config.agent_card
            fixed = card is not None and (self.config.base_url is not None or card.has_explicit_interfaces())
        if not fixed or (entry := self._card_entry({})) is None:
            return None
        return DiscoveryDocument(
            path=self._card_path,
            body=entry.body,
            etag=entry.etag,
            headers=(
                ("Cache-Control", "public, max-age=300"),
                ("Vary", _CARD_VARY),
                *_VERSION_HEADER.items(),
            ),
        )

    async def handle_request(
        self,
        method: str,
        path: str,
        headers: Mapping[str, str],
        body: bytes,
        context: AgentContext | None = None,
        *,
        query: str = "",
    ) -> HttpResponse:
        """Process native discovery, JSON-RPC, and HTTP+JSON requests with headers in any case."""
        raw_path, separator, raw_query = path.partition("?")
        path = self._route_path(raw_path)
        response = self._route(
            method,
            path,
            self._lowercase_keys(headers),
            body,
            context,
            query or (raw_query if separator else ""),
            self._resolve_rest(method, path),
        )
        return response if isinstance(response, tuple) else await response

    async def dispatch(
        self,
        method: str,
        path: str,
        lower_headers: Mapping[str, str],
        body: bytes,
        context: AgentContext | None = None,
        *,
        query: str = "",
    ) -> HttpResponse:
        """Process native discovery, JSON-RPC, and HTTP+JSON requests.

        Header keys must already be lowercase; `handle_request` lowercases them for other callers.
        """
        raw_path, separator, raw_query = path.partition("?")
        path = self._route_path(raw_path)
        if separator and not query:
            query = raw_query
        response = self._route(method, path, lower_headers, body, context, query, self._resolve_rest(method, path))
        return response if isinstance(response, tuple) else await response

    @property
    def _sdk(self) -> "_HttpSdk":
        assert self._http_sdk is not None
        return self._http_sdk

    def _interfaces(self, headers: Mapping[str, str]) -> tuple["pb.AgentInterface", ...]:
        proto = self._sdk.proto
        origin = AgentCard._resolve_origin(base_url=self.config.base_url, headers=headers)
        interfaces = [
            proto.AgentInterface(url=origin + self._rpc_path, protocol_binding="JSONRPC", protocol_version="1.0")
        ]
        if self._rest_prefix is not None:
            interfaces.append(
                proto.AgentInterface(
                    url=origin + self._rest_prefix, protocol_binding="HTTP+JSON", protocol_version="1.0"
                )
            )
        bindings = self.bindings
        if bindings is not None and (bindings.grpc_target is not None or bindings.grpc_ingress):
            target = bindings.grpc_target if bindings.grpc_target is not None else origin.partition("://")[2]
            interfaces.append(proto.AgentInterface(url=target, protocol_binding="GRPC", protocol_version="1.0"))
        interfaces.append(
            proto.AgentInterface(url=origin + self._rpc_path, protocol_binding="JSONRPC", protocol_version="0.3.0")
        )
        if self._rest_prefix is not None:
            interfaces.append(
                proto.AgentInterface(
                    url=origin + self._rest_prefix, protocol_binding="HTTP+JSON", protocol_version="0.3.0"
                )
            )
        return tuple(interfaces)

    def _refresh_card(self) -> None:
        """Drop memoized cards after the tool registry changes."""
        with self._card_lock:
            self._card_generation += 1
            self._card_memo.clear()

    def _card_entry(self, headers: Mapping[str, str]) -> "_CardEntry | None":
        """Return the memoized public card for the request origin, building it on a miss."""
        key = (AgentCard._resolve_origin(base_url=self.config.base_url, headers=headers), self._card_generation)
        memo = self._card_memo
        with self._card_lock:
            entry = memo.get(key)
            if entry is not None:
                memo.move_to_end(key)
                return entry
        body = self._card_bytes(headers)
        if body is None:
            return None
        entry = _CardEntry(body, self._card_etag(body))
        with self._card_lock:
            if key[1] == self._card_generation:
                memo[key] = entry
                if len(memo) > _CARD_MEMO_SIZE:
                    memo.popitem(last=False)
        return entry

    def _card_bytes(self, headers: Mapping[str, str]) -> bytes | None:
        if self.request_handler is not None:
            card = self.request_handler.card(headers)
            return (
                encode_json_bytes(self._card_document(card, self._sdk.responses.agent_card_to_dict))
                if card is not None
                else None
            )
        v03_card = self.service.resolve_agent_card(headers=headers, registry=self.registry)
        return v03_card.to_json_bytes() if v03_card is not None else None

    def _resolve_v03_rest(self, method: str, segments: list[str]) -> "_RestRoute | None":
        """Resolve a ``/v1/...`` path strictly against A2A 0.3 REST routes."""
        count = len(segments)
        if count == 1:
            name = _REST_V03_SINGLE.get((method, segments[0]))
            return (name, {}, "", "0.3") if name is not None else None
        if count < 2 or segments[0] != "tasks":
            return None
        task_segment = segments[1]
        if count == 2:
            task_id, colon, verb = task_segment.partition(":")
            name = _REST_V03_TASK.get((method, verb))
            if name is None or not task_id or (colon and not verb) or ":" in verb:
                return None
            return name, {"id": self._unquoted(task_id)}, "", "0.3"
        if count > 4 or segments[2] != "pushNotificationConfigs" or not task_segment or ":" in task_segment:
            return None
        name = _REST_V03_CONFIGS.get((method, count))
        if name is None:
            return None
        if count == 3:
            return name, {"id": self._unquoted(task_segment)}, "", "0.3"
        config_id = segments[3]
        if not config_id:
            return None
        return name, {"id": self._unquoted(task_segment), "push_id": self._unquoted(config_id)}, "", "0.3"

    def _resolve_rest(self, method: str, path: str) -> "_RestRoute | None":
        """Return the HTTP+JSON operation name, path fields, tenant, and protocol version."""
        lead = self._rest_lead
        if lead is None or not path.startswith(lead):
            return None
        segments = path[len(lead) :].split("/")
        if segments[0] == "v1":
            return self._resolve_v03_rest(method, segments[1:])
        tenant = ""
        head = segments[0]
        if head not in _REST_ROOTS:
            if not head or len(segments) == 1:
                return None
            tenant = self._unquoted(head)
            del segments[0]
            head = segments[0]
        count = len(segments)
        if count == 1:
            name = _REST_SINGLE.get((method, head))
            return (name, {}, tenant, "1.0") if name is not None else None
        if head != "tasks":
            return None
        task_segment = segments[1]
        if count == 2:
            task_id, colon, verb = task_segment.partition(":")
            name = _REST_TASK.get((method, verb))
            if name is None or not task_id or (colon and not verb) or ":" in verb:
                return None
            return name, {"id": self._unquoted(task_id)}, tenant, "1.0"
        if count > 4 or segments[2] != "pushNotificationConfigs" or not task_segment or ":" in task_segment:
            return None
        name = _REST_CONFIGS.get((method, count))
        if name is None:
            return None
        if count == 3:
            return name, {"taskId": self._unquoted(task_segment)}, tenant, "1.0"
        config_id = segments[3]
        if not config_id:
            return None
        return name, {"taskId": self._unquoted(task_segment), "id": self._unquoted(config_id)}, tenant, "1.0"

    def _rest_v03_resolver(self, method: str, template: str) -> Callable[[Mapping[str, str]], "_RestRoute | None"]:
        """Return a resolver reading A2A 0.3 ``/v1/...`` path parameters from router matches."""
        assert self._rest_lead is not None
        segments = template[len(self._rest_lead) :].split("/")[1:]
        count = len(segments)
        if count == 1:
            fixed: _RestRoute = (_REST_V03_SINGLE[(method, segments[0])], {}, "", "0.3")
            return lambda _params: fixed
        if count == 2:
            verbs = {
                (":" + verb if verb else ""): name
                for (verb_method, verb), name in _REST_V03_TASK.items()
                if verb_method == method
            }

            def task(params: Mapping[str, str]) -> _RestRoute | None:
                segment = params.get("task_segment", "")
                task_id = segment.partition(":")[0]
                name = verbs.get(segment[len(task_id) :])
                if name is None or not task_id:
                    return None
                return name, {"id": self._unquoted(task_id)}, "", "0.3"

            return task
        name = _REST_V03_CONFIGS[(method, count)]

        def configs(params: Mapping[str, str]) -> _RestRoute | None:
            task_id = params.get("task_id", "")
            if not task_id or ":" in task_id:
                return None
            if count == 3:
                return name, {"id": self._unquoted(task_id)}, "", "0.3"
            config_id = params.get("config_id")
            if not config_id:
                return None
            return name, {"id": self._unquoted(task_id), "push_id": self._unquoted(config_id)}, "", "0.3"

        return configs

    def _rest_resolver(self, method: str, template: str) -> Callable[[Mapping[str, str]], "_RestRoute | None"]:
        """Return a resolver that reads one HTTP+JSON route's fields from router-matched path parameters.

        The ingress router has matched the template and captured each `{name}` segment as it appears
        in the request path, so the resolver only splits the task verb and unquotes the values. A
        request without the template's parameters resolves to `None`.
        """
        assert self._rest_lead is not None
        segments = template[len(self._rest_lead) :].split("/")
        has_tenant = segments[0] == "{tenant}"
        tenant_key = "tenant" if has_tenant else ""
        count = len(segments) - 1 if has_tenant else len(segments)

        if count == 1:
            name = _REST_SINGLE[(method, segments[-1])]
            if not has_tenant:
                fixed: _RestRoute = (name, {}, "", "1.0")
                return lambda _params: fixed

            def single(params: Mapping[str, str]) -> _RestRoute | None:
                tenant = params.get("tenant")
                if not tenant or tenant == "v1":
                    return None
                return name, {}, unquote(tenant) if "%" in tenant else tenant, "1.0"

            return single
        if count == 2:
            verbs = {
                (":" + verb if verb else ""): name
                for (verb_method, verb), name in _REST_TASK.items()
                if verb_method == method
            }

            def task(params: Mapping[str, str]) -> _RestRoute | None:
                segment = params.get("task_segment", "")
                task_id = segment.partition(":")[0]
                name = verbs.get(segment[len(task_id) :])
                if name is None or not task_id:
                    return None
                tenant = params.get(tenant_key, "")
                if has_tenant and (not tenant or tenant == "v1"):
                    return None
                return (
                    name,
                    {"id": unquote(task_id) if "%" in task_id else task_id},
                    unquote(tenant) if "%" in tenant else tenant,
                    "1.0",
                )

            return task
        name = _REST_CONFIGS[(method, count)]

        def configs(params: Mapping[str, str]) -> _RestRoute | None:
            task_id = params.get("task_id", "")
            if not task_id or ":" in task_id:
                return None
            raw_tenant = params.get(tenant_key, "")
            if has_tenant and (not raw_tenant or raw_tenant == "v1"):
                return None
            tenant = self._unquoted(raw_tenant)
            if count == 3:
                return name, {"taskId": self._unquoted(task_id)}, tenant, "1.0"
            config_id = params.get("config_id")
            if not config_id:
                return None
            return name, {"taskId": self._unquoted(task_id), "id": self._unquoted(config_id)}, tenant, "1.0"

        return configs

    def _route(
        self,
        method: str,
        path: str,
        lower: Mapping[str, str],
        body: bytes,
        context: AgentContext | None,
        query: str,
        rest: "_RestRoute | None",
    ) -> HttpResponse | Coroutine[Any, Any, HttpResponse]:
        """Answer discovery inline, or return the coroutine of the binding that serves the request."""
        if method == "OPTIONS":
            origin = lower.get("origin")
            if self.request_handler is not None and origin:
                expected = AgentCard._resolve_origin(base_url=self.config.base_url, headers=lower)
                if origin != expected:
                    return 403, {"Vary": "Origin"}, b""
            return (
                204,
                {
                    "Access-Control-Allow-Origin": origin or "*",
                    "Access-Control-Allow-Methods": "GET, POST, DELETE, OPTIONS",
                    "Access-Control-Allow-Headers": (
                        "Content-Type, A2A-Version, A2A-Extensions, X-A2A-Extensions, "
                        "If-None-Match, Authorization, Last-Event-ID"
                    ),
                    "Access-Control-Expose-Headers": "A2A-Version, A2A-Extensions, X-A2A-Extensions, ETag",
                    "Vary": "Origin",
                },
                b"",
            )
        if method == "GET" and (
            path == self._card_path or (self.request_handler is None and path == "/.well-known/agent-card.json")
        ):
            entry = self._card_entry(lower)
            if entry is None:
                return 404, {"Content-Type": "text/plain"}, b"AgentCard not configured"
            metadata = {
                "ETag": entry.etag,
                "Cache-Control": "public, max-age=300",
                "Vary": _CARD_VARY,
                **_VERSION_HEADER,
            }
            if self._match_etag(lower.get("if-none-match"), entry.etag):
                return 304, metadata, b""
            return 200, {"Content-Type": "application/json", **metadata}, entry.body
        if self.request_handler is None:
            if method == "POST" and path == self._v03_path:
                return self._handle_v03(lower, body, context)
            return _NOT_FOUND
        if method == "POST" and path == self._v03_path and self._v03_path != self._rpc_path:
            return self._handle_v03_compat_rpc(lower, body, context)
        if method == "POST" and path == self._rpc_path:
            return self._handle_rpc(lower, body, context)
        if rest is not None:
            name, fields, tenant, version = rest
            if version == "0.3":
                return self._handle_v03_rest(name, lower, body, query, fields, context)
            return self._handle_rest(name, lower, body, query, fields, tenant, context)
        return _NOT_FOUND

    async def _handle_v03(
        self,
        lower_headers: Mapping[str, str],
        body: bytes,
        context: AgentContext | None,
    ) -> HttpResponse:
        try:
            parsed = decode_json(body)
        except msgspec.DecodeError:
            resp_bytes = await self.service.handle_payload(body, context)
            return 200, {"Content-Type": "application/json", **_V03_VERSION_HEADER}, resp_bytes

        method = parsed.get("method") if isinstance(parsed, dict) else None
        if method in _V03_STREAM_METHODS:
            raw_params = parsed.get("params")
            if not raw_params or isinstance(raw_params, dict):
                params: dict[str, Any] = raw_params or {}
                if method == "message/stream" and self.service.hub_broker is not None:
                    with contextlib.suppress(JSONRPCException):
                        hub_body = await self.service.stream_message_hub(params, context)
                        return 200, dict(_V03_SSE_HEADERS), hub_body
                if method == "message/stream":

                    async def _stream_message_bytes() -> AsyncGenerator[bytes]:
                        async for frame in self.service.stream_message(params, context):
                            yield frame.encode()

                    return 200, dict(_V03_SSE_HEADERS), _stream_message_bytes()
                if "lastEventId" not in params and "last-event-id" in lower_headers:
                    params = {**params, "lastEventId": lower_headers["last-event-id"]}

                async def _stream_resubscribe_bytes() -> AsyncGenerator[bytes]:
                    async for frame in self.service.stream_resubscribe(params, context):
                        yield frame.encode()

                return 200, dict(_V03_SSE_HEADERS), _stream_resubscribe_bytes()

        resp_bytes = await self.service.handle_decoded(parsed, context)
        return 200, {"Content-Type": "application/json", **_V03_VERSION_HEADER}, resp_bytes

    def _header_tenant(self, headers: Mapping[str, str]) -> str:
        if self._tenant_header is None:
            return ""
        return headers.get(self._tenant_header, "").strip()

    @staticmethod
    def _requested_extensions(headers: Mapping[str, str]) -> frozenset[str]:
        uris: set[str] = set()
        for header_name in ("a2a-extensions", "x-a2a-extensions"):
            raw = headers.get(header_name, "")
            if raw:
                uris.update(value.strip() for value in raw.split(",") if value.strip())
        return frozenset(uris)

    def _extension_response_headers(self, requested: frozenset[str]) -> dict[str, str]:
        if self.request_handler is None or not requested:
            return {}
        activated = self.request_handler.activated_extensions(requested)
        if not activated:
            return {}
        value = ", ".join(activated)
        return {"A2A-Extensions": value, "X-A2A-Extensions": value}

    def _call(
        self,
        headers: Mapping[str, str],
        context: AgentContext | None,
        transport: str,
        tenant: str = "",
        requested_extensions: frozenset[str] | None = None,
    ) -> "A2ACall":
        requested = self._requested_extensions(headers) if requested_extensions is None else requested_extensions
        call: A2ACall = self._sdk.adapter.A2ACall(
            headers=headers,
            transport=transport,
            context=context or AgentContext.current(),
            tenant=tenant,
            requested_extensions=requested,
        )
        return call

    def _normalize_params(self, operation: "_Operation", request: "ProtobufMessage") -> Any:
        """Convert a protobuf request into the operation's params struct after the SDK's required-field check."""
        sdk = self._sdk
        sdk.proto_utils.validate_proto_required_fields(request)
        try:
            return msgspec.convert(sdk.json.MessageToDict(request), operation.params)
        except (msgspec.ValidationError, wire.WireShapeError):
            raise sdk.errors.InvalidParamsError("Invalid A2A request fields") from None

    def _decode_params(self, operation: "_Operation", raw: bytes | msgspec.Raw | Mapping[str, Any]) -> Any:
        """Return the operation's params struct, through protobuf when the input is not canonical ProtoJSON."""
        if isinstance(raw, msgspec.Raw):
            raw = bytes(raw)
        try:
            params = (
                msgspec.convert(raw, operation.params)
                if isinstance(raw, Mapping)
                else decode_json(raw, type=operation.params)
            )
            return self._canonical_timestamp(params)
        except (msgspec.ValidationError, wire.WireShapeError):
            pass
        obj = raw if isinstance(raw, Mapping) else decode_json(raw)
        if not isinstance(obj, dict):
            raise self._sdk.errors.InvalidParamsError
        sdk = self._sdk
        request = sdk.json.ParseDict(obj, getattr(sdk.proto, operation.request_type)(), ignore_unknown_fields=True)
        return self._normalize_params(operation, request)

    def _rest_params(
        self, operation: "_Operation", headers: Mapping[str, str], body: bytes, query: str, fields: Mapping[str, str]
    ) -> Any:
        sdk = self._sdk
        errors = sdk.errors
        obj: Any = {}
        if body:
            if self._content_type(headers) not in {"", "application/a2a+json", "application/json"}:
                raise errors.ContentTypeNotSupportedError("HTTP+JSON requires an A2A JSON request")
            obj = decode_json(body)
            if not isinstance(obj, dict):
                raise errors.InvalidParamsError
        values = dict(obj)
        for field, value in fields.items():
            existing = values.get(field)
            if existing and existing != value:
                raise errors.InvalidParamsError("Conflicting parameter selectors")
            values[field] = value
        single = self._parse_query(query) if query else {}
        if single is not None:
            try:
                params = msgspec.convert({**single, **values}, operation.params, strict=not single)
                return self._canonical_timestamp(params)
            except (msgspec.ValidationError, wire.WireShapeError):
                pass
        request = getattr(sdk.proto, operation.request_type)()
        if query:
            sdk.proto_utils.parse_params(cast("QueryParams", _QueryParameters(query)), request)
        if obj:
            sdk.json.ParseDict(obj, request, ignore_unknown_fields=True)
        for field, value in fields.items():
            descriptor = request.DESCRIPTOR.fields_by_camelcase_name[field]
            existing = getattr(request, descriptor.name)
            if existing and existing != value:
                raise errors.InvalidParamsError("Conflicting parameter selectors")
            setattr(request, descriptor.name, value)
        return self._normalize_params(operation, request)

    def _invoke(self, name: str, params: Any, call: "A2ACall") -> Awaitable[Any]:
        """Start one model operation of `A2ARequestHandler` with decoded params; the caller awaits it."""
        handler = self.request_handler
        assert handler is not None
        match name:
            case "SendMessage" | "SendStreamingMessage":
                message = wire.message_from_wire(params.message)
                options = wire.send_options_from_wire(params)
                if name == "SendMessage":
                    return handler.send(call, message, options, field_tenant=params.tenant)
                return handler.open_send_stream(call, message, options, field_tenant=params.tenant)
            case "GetTask":
                return handler.task(call, params.id, history_length=params.history_length, field_tenant=params.tenant)
            case "ListTasks":
                return handler.tasks(
                    call,
                    context_id=params.context_id or None,
                    status=wire.state_from_wire(params.status),
                    page_size=params.page_size if params.page_size is not None else 50,
                    page_token=params.page_token or None,
                    history_length=params.history_length,
                    include_artifacts=params.include_artifacts,
                    status_timestamp_after=params.status_timestamp_after,
                    field_tenant=params.tenant,
                )
            case "CancelTask":
                return handler.cancel(call, params.id, field_tenant=params.tenant)
            case "SubscribeToTask":
                return handler.open_task_stream(call, params.id, field_tenant=params.tenant)
            case "CreateTaskPushNotificationConfig":
                return handler.create_push_config(
                    call,
                    params.task_id,
                    wire.push_config_from_wire(params),
                    config_id=params.id or None,
                    field_tenant=params.tenant,
                )
            case "GetTaskPushNotificationConfig":
                return handler.push_config(call, params.task_id, params.id, field_tenant=params.tenant)
            case "ListTaskPushNotificationConfigs":
                return handler.push_configs(
                    call,
                    params.task_id,
                    page_size=params.page_size or 50,
                    page_token=params.page_token or None,
                    field_tenant=params.tenant,
                )
            case "DeleteTaskPushNotificationConfig":
                return handler.delete_push_config(call, params.task_id, params.id, field_tenant=params.tenant)
            case _:
                return handler.extended_card(call, field_tenant=params.tenant)

    def _encode_result(self, name: str, result: Any, tenant: str) -> bytes:
        """Encode an operation result as ProtoJSON, through protobuf when a value is outside the direct form."""
        if name == "DeleteTaskPushNotificationConfig":
            return b"{}"
        if name == "GetExtendedAgentCard":
            return encode_json_bytes(self._card_document(result, self._sdk.responses.agent_card_to_dict))
        try:
            match name:
                case "SendMessage":
                    response: Any = (
                        wire.SendMessageResponseJson(message=wire.message_to_wire(result))
                        if isinstance(result, models.Message)
                        else wire.SendMessageResponseJson(task=wire.task_to_wire(result))
                    )
                case "GetTask" | "CancelTask":
                    response = wire.task_to_wire(result)
                case "ListTasks":
                    response = wire.task_page_to_wire(result)
                case "ListTaskPushNotificationConfigs":
                    response = wire.push_page_to_wire(result, tenant)
                case _:
                    response = wire.push_config_to_wire(result, tenant)
            return encode_json_bytes(response)
        except wire.WireShapeError:
            return encode_json_bytes(self._sdk.json.MessageToDict(self._protobuf_result(name, result, tenant)))

    def _protobuf_result(self, name: str, result: Any, tenant: str) -> "ProtobufMessage":
        adapter = self._sdk.adapter
        proto = self._sdk.proto
        match name:
            case "SendMessage":
                if isinstance(result, models.Message):
                    return cast("ProtobufMessage", proto.SendMessageResponse(message=adapter.message_to_wire(result)))
                return cast("ProtobufMessage", proto.SendMessageResponse(task=adapter.event_to_wire(result)))
            case "GetTask" | "CancelTask":
                return cast("ProtobufMessage", adapter.event_to_wire(result))
            case "ListTasks":
                return cast(
                    "ProtobufMessage",
                    proto.ListTasksResponse(
                        tasks=[adapter.event_to_wire(task) for task in result.tasks],
                        page_size=result.page_size,
                        next_page_token=result.next_page_token or "",
                        total_size=result.total_size,
                    ),
                )
            case "ListTaskPushNotificationConfigs":
                return cast(
                    "ProtobufMessage",
                    proto.ListTaskPushNotificationConfigsResponse(
                        configs=[adapter.push_to_wire(config, tenant) for config in result.configs],
                        next_page_token=result.next_page_token or "",
                    ),
                )
            case _:
                return cast("ProtobufMessage", adapter.push_to_wire(result, tenant))

    def _stream_payload(self, event: "models.Message | models.A2ATaskEvent") -> bytes:
        try:
            return wire.encode_stream_event(event)
        except wire.WireShapeError:
            sdk = self._sdk
            return encode_json_bytes(
                sdk.json.MessageToDict(sdk.proto_utils.to_stream_response(sdk.adapter.event_or_message_to_wire(event)))
            )

    async def _respond(
        self,
        name: str,
        params: Any,
        call: "A2ACall",
        headers: dict[str, str],
        request_id: str | int | None = None,
        *,
        rpc: bool = False,
        extra_headers: Mapping[str, str] | None = None,
    ) -> HttpResponse:
        """Run the operation once and encode its result or its primed event stream."""
        sdk = self._sdk
        errors = sdk.errors
        tenant = call.tenant or getattr(params, "tenant", "")
        wire_request = (
            HubWireRequest("1.0") if name in _HUB_STREAM_OPERATIONS and self.service.hub_broker is not None else None
        )
        token = HUB_WIRE.set(wire_request) if wire_request is not None else None
        try:
            result = await self._invoke(name, params, call)
        except BaseException:
            if wire_request is not None and wire_request.stream_id is not None:
                self.service.close_wire_stream(wire_request.stream_id)
            raise
        finally:
            if token is not None:
                HUB_WIRE.reset(token)
        if not _OPERATIONS[name].stream:
            payload = self._encode_result(name, result, tenant)
            return 200, headers, self._rpc_result(request_id, payload) if rpc else payload
        stream = cast("A2AEventStream", result)

        def encode(event: "models.Message | models.A2ATaskEvent") -> bytes:
            payload = self._stream_payload(event)
            return self._event_frame(self._rpc_result(request_id, payload) if rpc else payload)

        sse_headers = {**_SSE_HEADERS, **extra_headers} if extra_headers else dict(_SSE_HEADERS)
        if wire_request is not None and wire_request.stream_id is not None:
            try:
                hub_body = await self._hub_stream(name, stream, wire_request, request_id, rpc=rpc)
            except BaseException:
                self.service.close_wire_stream(wire_request.stream_id)
                raise
            if hub_body is not None:
                return 200, sse_headers, hub_body

        try:
            first = encode(await anext(stream))
        except StopAsyncIteration:
            await stream.aclose()
            raise errors.InvalidAgentResponseError("A2A stream returned no events") from None
        except BaseException:
            await stream.aclose()
            raise

        def error_frame(error: Exception) -> bytes:
            if isinstance(error, errors.A2AError):
                safe = error
            else:
                _logger.error("A2A stream failed", exc_info=error)
                safe = errors.InternalError()
            payload = (
                sdk.responses.build_error_response(request_id, safe)
                if rpc
                else sdk.rest_errors.build_rest_error_payload(safe)
            )
            return self._event_frame(encode_json_bytes(payload), "message" if rpc else "error")

        return 200, sse_headers, _PrimedStream(stream, first, encode, error_frame)

    async def _hub_stream(
        self,
        name: str,
        stream: "A2AEventStream",
        wire_request: HubWireRequest,
        request_id: str | int | None,
        *,
        rpc: bool,
    ) -> "TopicSubscription | None":
        """Hand a v1.0 task stream to the ingress hub, or return ``None`` to keep the Python stream.

        The typed stream's first event is the task snapshot and becomes the prelude.
        A direct message reply or a task that already ended keeps the Python stream.
        """
        stream_id = wire_request.stream_id
        assert stream_id is not None
        first = stream.first_event
        if not isinstance(first, models.Task) or first.status.state in models.TERMINAL_A2A_STATES:
            self.service.close_wire_stream(stream_id)
            return None
        await stream.aclose()
        payload = self._stream_payload(first)
        envelope = (b'{"jsonrpc":"2.0","id":%b,"result":' % encode_json_bytes(request_id), b"}") if rpc else None
        return cast(
            "TopicSubscription",
            self.service.attach_wire_stream(
                stream_id,
                wire_request.owner_id,
                prelude=(SseFrame(data=self._rpc_result(request_id, payload) if rpc else payload),),
                resume_seq=1 if name == "SendStreamingMessage" else 0,
                envelope=envelope,
                end_on_pause=name == "SendStreamingMessage",
            ),
        )

    def _rpc_request(self, headers: Mapping[str, str], body: bytes) -> tuple[str | int | None, bool, str, Any]:
        """Return the request id, notification flag, method, and raw params of a JSON-RPC body.

        Raises:
            A2AError: The JSON-RPC error a malformed request maps to.
        """
        errors = self._sdk.errors
        try:
            envelope = decode_json(body, type=wire.RpcEnvelope)
        except msgspec.DecodeError:
            try:
                obj = decode_json(body)
            except msgspec.DecodeError:
                raise errors.JSONParseError from None
            if not isinstance(obj, dict) or obj.get("jsonrpc") != "2.0" or not isinstance(obj.get("method"), str):
                raise errors.InvalidRequestError from None
            identifier = obj.get("id")
            if identifier is not None and (isinstance(identifier, bool) or not isinstance(identifier, (str, int))):
                raise errors.InvalidRequestError from None
            return identifier, "id" not in obj, obj["method"], obj.get("params", {})
        identifier = envelope.id
        if identifier is msgspec.UNSET:
            return None, True, envelope.method, envelope.params
        return identifier, False, envelope.method, envelope.params

    def _assert_v03_version_header(self, headers: Mapping[str, str]) -> None:
        errors = self._sdk.errors
        if isinstance(headers, LoweredHeaders) and "a2a-version" in headers.duplicates:
            snippet = headers.get("a2a-version", "")[:_MAX_REFLECTED_VERSION_LENGTH]
            raise errors.VersionNotSupportedError(
                f"Unsupported or duplicate A2A-Version header ({snippet!r}); this interface supports A2A version 0.3"
            )
        matching = [value for key, value in headers.items() if key.lower() == "a2a-version"]
        if len(matching) > 1:
            snippet = str(matching[0])[:_MAX_REFLECTED_VERSION_LENGTH]
            raise errors.VersionNotSupportedError(
                f"Unsupported or duplicate A2A-Version header ({snippet!r}); this interface supports A2A version 0.3"
            )
        raw = matching[0] if matching else ""
        if not raw.strip():
            return
        tokens = [part.strip() for part in raw.split(",")]
        if not tokens or any(not token or _V03_VERSION.fullmatch(token) is None for token in tokens):
            bad = next((token for token in tokens if not token or _V03_VERSION.fullmatch(token) is None), raw)
            snippet = bad[:_MAX_REFLECTED_VERSION_LENGTH]
            raise errors.VersionNotSupportedError(
                f"Unsupported A2A version {snippet!r}; this interface supports A2A version 0.3"
            )

    def _negotiate_rpc_dialect(self, headers: Mapping[str, str], name: str) -> Literal["1.0", "0.3"]:
        errors = self._sdk.errors
        if isinstance(headers, LoweredHeaders) and "a2a-version" in headers.duplicates:
            snippet = headers.get("a2a-version", "")[:_MAX_REFLECTED_VERSION_LENGTH]
            raise errors.VersionNotSupportedError(
                f"Unsupported or duplicate A2A-Version header ({snippet!r}); supported A2A versions are 1.0 and 0.3"
            )
        matching = [value for key, value in headers.items() if key.lower() == "a2a-version"]
        if len(matching) > 1:
            snippet = str(matching[0])[:_MAX_REFLECTED_VERSION_LENGTH]
            raise errors.VersionNotSupportedError(
                f"Unsupported or duplicate A2A-Version header ({snippet!r}); supported A2A versions are 1.0 and 0.3"
            )
        raw = matching[0] if matching else ""
        if not raw.strip():
            if name in self._sdk.v03_compat.V03_RPC_METHODS:
                return "0.3"
            if name in _OPERATIONS:
                raise errors.VersionNotSupportedError(
                    "Unsupported A2A version '0.3'; this interface supports A2A version 1.0"
                )
            return "0.3"
        tokens = [part.strip() for part in raw.split(",")]
        if tokens and all(token and _V10_VERSION.fullmatch(token) is not None for token in tokens):
            return "1.0"
        if tokens and all(token and _V03_VERSION.fullmatch(token) is not None for token in tokens):
            return "0.3"
        bad = next(
            (
                token
                for token in tokens
                if not token or (_V10_VERSION.fullmatch(token) is None and _V03_VERSION.fullmatch(token) is None)
            ),
            raw,
        )
        snippet = bad[:_MAX_REFLECTED_VERSION_LENGTH]
        raise errors.VersionNotSupportedError(
            f"Unsupported A2A version {snippet!r}; supported A2A versions are 1.0 and 0.3"
        )

    def _assert_rpc_content_type(self, headers: Mapping[str, str]) -> None:
        if self._content_type(headers) not in {"", "application/json"}:
            raise self._sdk.errors.ContentTypeNotSupportedError("JSON-RPC requires application/json")

    def _decode_rpc_object(self, body: bytes) -> dict[str, Any]:
        raw_body = decode_json(body)
        if not isinstance(raw_body, dict):
            raise self._sdk.errors.InvalidRequestError
        return raw_body

    def _decode_v10_rpc_operation(self, name: str, raw_params: Any) -> Any:
        operation = _OPERATIONS.get(name)
        if operation is None:
            raise self._sdk.errors.MethodNotFoundError
        if not isinstance(raw_params, (dict, msgspec.Raw)):
            raise self._sdk.errors.InvalidParamsError
        return self._decode_params(operation, raw_params)

    async def _handle_v03_compat_rpc(
        self,
        headers: Mapping[str, str],
        body: bytes,
        context: AgentContext | None,
    ) -> HttpResponse:
        assert self._v03_compat is not None
        sdk = self._sdk
        errors = sdk.errors
        request_id: str | int | None = None
        notification = False
        requested = self._requested_extensions(headers)
        ext_headers = self._extension_response_headers(requested)
        version_headers = {**_V03_VERSION_HEADER, **ext_headers}
        response_headers = {"Content-Type": "application/json", **version_headers}
        try:
            request_id, notification, name, _raw_params = self._rpc_request(headers, body)
            self._assert_rpc_content_type(headers)
            self._assert_v03_version_header(headers)
            raw_body = self._decode_rpc_object(body)
            return await self._v03_compat.handle_rpc(
                request_id,
                notification,
                name,
                raw_body,
                headers,
                context,
                self._header_tenant(headers),
                requested,
                ext_headers,
            )
        except (msgspec.DecodeError, sdk.json.ParseError):
            error: A2AError = errors.InvalidParamsError("Invalid A2A request fields")
        except errors.A2AError as exc:
            error = exc
        except Exception:
            _logger.exception("A2A 0.3 JSON-RPC dispatch failed")
            error = errors.InternalError()
        if notification:
            return 204, version_headers, b""
        if isinstance(error, errors.JSONParseError):
            return 200, response_headers, _RPC_PARSE_ERROR
        return 200, response_headers, encode_json_bytes(sdk.responses.build_error_response(request_id, error))

    async def _handle_v03_rest(
        self,
        name: str,
        headers: Mapping[str, str],
        body: bytes,
        query: str,
        fields: Mapping[str, str],
        context: AgentContext | None,
    ) -> HttpResponse:
        assert self._v03_compat is not None
        requested = self._requested_extensions(headers)
        ext_headers = self._extension_response_headers(requested)
        try:
            self._assert_v03_version_header(headers)
        except self._sdk.errors.A2AError as exc:
            payload = self._sdk.rest_errors.build_rest_error_payload(exc)
            response_headers = {"Content-Type": "application/json", **_V03_VERSION_HEADER, **ext_headers}
            return cast("int", payload["error"]["code"]), response_headers, encode_json_bytes(payload)
        query_params = (
            {key: values[-1] for key, values in parse_qs(query, keep_blank_values=True).items()} if query else {}
        )
        return await self._v03_compat.handle_rest(
            name,
            headers,
            body,
            fields,
            query_params,
            context,
            self._header_tenant(headers),
            requested,
            ext_headers,
        )

    async def _handle_rpc(
        self,
        headers: Mapping[str, str],
        body: bytes,
        context: AgentContext | None,
    ) -> HttpResponse:
        sdk = self._sdk
        errors = sdk.errors
        request_id: str | int | None = None
        notification = False
        requested = self._requested_extensions(headers)
        ext_headers = self._extension_response_headers(requested)
        version_headers = {**_VERSION_HEADER, **ext_headers}
        response_headers = {"Content-Type": "application/json", **version_headers}
        try:
            request_id, notification, name, raw_params = self._rpc_request(headers, body)
            self._assert_rpc_content_type(headers)
            dialect = self._negotiate_rpc_dialect(headers, name)
            if dialect == "0.3":
                assert self._v03_compat is not None
                raw_body = self._decode_rpc_object(body)
                return await self._v03_compat.handle_rpc(
                    request_id,
                    notification,
                    name,
                    raw_body,
                    headers,
                    context,
                    self._header_tenant(headers),
                    requested,
                    ext_headers,
                )
            params = self._decode_v10_rpc_operation(name, raw_params)
            fallback_tenant = "" if params.tenant else self._header_tenant(headers)
            call = self._call(headers, context, "JSONRPC", fallback_tenant, requested)
            response = await self._respond(
                name, params, call, response_headers, request_id, rpc=True, extra_headers=ext_headers
            )
        except (msgspec.DecodeError, sdk.json.ParseError):
            error: A2AError = errors.InvalidParamsError("Invalid A2A request fields")
        except errors.A2AError as exc:
            error = exc
        except Exception:
            _logger.exception("A2A JSON-RPC dispatch failed")
            error = errors.InternalError()
        else:
            if not notification:
                return response
            await aclose_quietly(response[2])
            return 204, version_headers, b""
        if notification:
            return 204, version_headers, b""
        if isinstance(error, errors.JSONParseError):
            return 200, response_headers, _RPC_PARSE_ERROR
        return 200, response_headers, encode_json_bytes(sdk.responses.build_error_response(request_id, error))

    async def _handle_rest(
        self,
        name: str,
        headers: Mapping[str, str],
        body: bytes,
        query: str,
        fields: Mapping[str, str],
        tenant: str,
        context: AgentContext | None,
    ) -> HttpResponse:
        sdk = self._sdk
        errors = sdk.errors
        requested = self._requested_extensions(headers)
        ext_headers = self._extension_response_headers(requested)
        response_headers = {"Content-Type": "application/a2a+json", **_VERSION_HEADER, **ext_headers}
        try:
            params = self._rest_params(_OPERATIONS[name], headers, body, query, fields)
            effective_tenant = tenant or ("" if params.tenant else self._header_tenant(headers))
            call = self._call(headers, context, "HTTP+JSON", effective_tenant, requested)
            return await self._respond(name, params, call, response_headers, extra_headers=ext_headers)
        except (msgspec.DecodeError, sdk.json.ParseError):
            error: A2AError = errors.InvalidParamsError("Invalid A2A request fields")
        except errors.A2AError as exc:
            error = exc
        except Exception:
            _logger.exception("A2A HTTP+JSON dispatch failed")
            error = errors.InternalError()
        payload = sdk.rest_errors.build_rest_error_payload(error)
        return cast("int", payload["error"]["code"]), response_headers, encode_json_bytes(payload)

    @staticmethod
    @cache
    def _load_http_sdk() -> "_HttpSdk":
        """Resolve the optional SDK once for official HTTP bindings."""
        return _HttpSdk(
            adapter=ensure_module(
                "vertebra.agent.a2a.sdk", package="a2a-sdk", install_package="a2a-sdk[signing]>=1.4.1"
            ),
            v03_compat=ensure_module(
                "vertebra.agent.a2a._v03_compat", package="a2a-sdk", install_package="a2a-sdk[signing]>=1.4.1"
            ),
            context=ensure_module("a2a.server.context", package="a2a-sdk", install_package="a2a-sdk[signing]>=1.4.1"),
            proto=ensure_module("a2a.types.a2a_pb2", package="a2a-sdk", install_package="a2a-sdk[signing]>=1.4.1"),
            errors=ensure_module("a2a.utils.errors", package="a2a-sdk", install_package="a2a-sdk[signing]>=1.4.1"),
            responses=ensure_module(
                "a2a.server.request_handlers.response_helpers",
                package="a2a-sdk",
                install_package="a2a-sdk[signing]>=1.4.1",
            ),
            rest_errors=ensure_module(
                "a2a.utils.error_handlers", package="a2a-sdk", install_package="a2a-sdk[signing]>=1.4.1"
            ),
            proto_utils=ensure_module(
                "a2a.utils.proto_utils", package="a2a-sdk", install_package="a2a-sdk[signing]>=1.4.1"
            ),
            json=ensure_module(
                "google.protobuf.json_format", package="a2a-sdk", install_package="a2a-sdk[signing]>=1.4.1"
            ),
        )

    @staticmethod
    def _canonical_timestamp(params: Any) -> Any:
        """Return ListTasks params with the status timestamp in protobuf form.

        Raises:
            WireShapeError: If the timestamp is outside the direct form.
        """
        if isinstance(params, wire.ListTasksParams) and params.status_timestamp_after is not None:
            return msgspec.structs.replace(
                params, status_timestamp_after=wire.wire_timestamp(params.status_timestamp_after)
            )
        return params

    @staticmethod
    def _route_path(path: str) -> str:
        return "/" + path.strip("/")

    @staticmethod
    def _lowercase_keys(headers: Mapping[str, str]) -> Mapping[str, str]:
        """Return headers with lowercase keys, reusing a mapping whose keys already are."""
        for key in headers:
            if not key.islower():
                return LoweredHeaders.from_pairs(headers.items())
        return headers

    @staticmethod
    def _unquoted(value: str) -> str:
        return unquote(value) if "%" in value else value

    @staticmethod
    def _content_type(headers: Mapping[str, str]) -> str:
        return headers.get("content-type", "").partition(";")[0].strip().lower()

    @staticmethod
    def _event_frame(payload: bytes, event: str = "message") -> bytes:
        return SseFrame(data=payload, event=event).encode()

    @staticmethod
    def _rpc_result(request_id: str | int | None, payload: bytes) -> bytes:
        return b'{"jsonrpc":"2.0","id":%b,"result":%b}' % (encode_json_bytes(request_id), payload)

    @staticmethod
    def _parse_query(query: str) -> dict[str, str] | None:
        """Return single-valued query parameters, or None when a key repeats."""
        values = parse_qs(query, keep_blank_values=True)
        if any(len(items) != 1 for items in values.values()):
            return None
        return {key: items[0] for key, items in values.items()}

    @staticmethod
    def _card_etag(card_bytes: bytes) -> str:
        return '"' + hashlib.sha256(card_bytes).hexdigest()[:16] + '"'

    @staticmethod
    def _card_document(
        card: "pb.AgentCard", agent_card_to_dict: Callable[["pb.AgentCard"], dict[str, Any]]
    ) -> dict[str, Any]:
        payload = agent_card_to_dict(card)
        for key in ("name", "description", "version"):
            payload.setdefault(key, getattr(card, key))
        for key in ("supportedInterfaces", "defaultInputModes", "defaultOutputModes", "skills"):
            payload.setdefault(key, [])
        for skill in payload["skills"]:
            skill.setdefault("description", "")
            skill.setdefault("tags", [])
        payload.setdefault("capabilities", {})
        return payload

    @staticmethod
    def _match_etag(if_none_match: str | None, current_etag: str) -> bool:
        """Compare an `If-None-Match` header with an ETag using weak comparison."""
        if not if_none_match:
            return False
        normalized_current = current_etag.strip('"')
        for raw_token in if_none_match.split(","):
            token = raw_token.strip()
            if token == "*":
                return True
            if token.removeprefix("W/").removeprefix("w/").strip('"') == normalized_current:
                return True
        return False


def _scope_raw_path(scope: Any) -> str | None:
    """Extract a non-empty wire path from an ASGI/native scope, falling back to ``path``."""
    has_get = hasattr(scope, "get")
    decoded = AgentContext._decode_raw_path(scope.get("raw_path") if has_get else None)
    if decoded:
        return decoded
    path = scope.get("path") if has_get else scope["path"]
    return path if isinstance(path, str) and path else None


class ResolvedIdentitySource:
    """IdentitySource wrapper returning a caller identity already resolved for one HTTP request."""

    def __init__(self, source: CallerIdentity | None) -> None:
        self._identity = source

    def resolve(self, request: IdentityRequest) -> CallerIdentity | None:
        """Return the pre-resolved caller identity."""
        return self._identity


_logger = logging.getLogger(__name__)
_VERSION_HEADER = {"A2A-Version": "1.0"}
_V03_VERSION_HEADER = {"A2A-Version": "0.3"}
_V10_VERSION = re.compile(r"1\.0(?:\.[0-9]+)?")
_V03_VERSION = re.compile(r"0\.3(?:\.[0-9]+)?")
_MAX_REFLECTED_VERSION_LENGTH = 64
_CARD_VARY = "Host, X-Forwarded-Host, X-Forwarded-Proto, Forwarded"
_SSE_HEADERS = {"Content-Type": "text/event-stream", "Cache-Control": "no-cache", **_VERSION_HEADER}
_NOT_FOUND = (404, {"Content-Type": "text/plain"}, b"Not Found")
_RPC_PARSE_ERROR = b'{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"Invalid JSON payload"}}'
_CARD_MEMO_SIZE = 64

type _RestRoute = tuple[str, dict[str, str], str, Literal["1.0", "0.3"]]


class _Operation(NamedTuple):
    handler: str
    request_type: str
    params: type[Any]
    stream: bool = False
    inline: bool = False


class _HttpSdk(NamedTuple):
    adapter: ModuleType
    v03_compat: ModuleType
    context: ModuleType
    proto: ModuleType
    errors: ModuleType
    responses: ModuleType
    rest_errors: ModuleType
    proto_utils: ModuleType
    json: ModuleType


class _CardEntry(msgspec.Struct, frozen=True, gc=False):
    """Encoded public agent card and its ETag for one origin."""

    body: bytes
    etag: str


class _QueryParameters:
    def __init__(self, query: str) -> None:
        self._values = parse_qs(query, keep_blank_values=True)

    def keys(self) -> KeysView[str]:
        return self._values.keys()

    def getlist(self, key: str) -> list[str]:
        return self._values[key]


class _PrimedStream(AsyncIterator[bytes]):
    """Own the event stream even if native ingress disconnects before reading the first frame."""

    def __init__(
        self,
        source: "A2AEventStream",
        first: bytes,
        encode: Callable[["models.Message | models.A2ATaskEvent"], bytes],
        encode_error: Callable[[Exception], bytes],
    ) -> None:
        self._source = source
        self._first: bytes | None = first
        self._encode = encode
        self._encode_error = encode_error
        self._closed = False

    async def __anext__(self) -> bytes:
        if self._closed:
            raise StopAsyncIteration
        if self._first is not None:
            first, self._first = self._first, None
            return first
        try:
            return self._encode(await anext(self._source))
        except StopAsyncIteration:
            await self.aclose()
            raise
        except Exception as exc:
            _logger.debug("A2A stream source raised exception", exc_info=True)
            await self.aclose()
            return self._encode_error(exc)

    async def aclose(self) -> None:
        """Release the subscription independently of how far the stream progressed."""
        if not self._closed:
            self._closed = True
            await self._source.aclose()


_OPERATIONS = {
    "SendMessage": _Operation("on_message_send", "SendMessageRequest", wire.SendMessageParams),
    "SendStreamingMessage": _Operation(
        "on_message_send_stream", "SendMessageRequest", wire.SendMessageParams, stream=True
    ),
    "GetTask": _Operation("on_get_task", "GetTaskRequest", wire.GetTaskParams, inline=True),
    "ListTasks": _Operation("on_list_tasks", "ListTasksRequest", wire.ListTasksParams, inline=True),
    "CancelTask": _Operation("on_cancel_task", "CancelTaskRequest", wire.CancelTaskParams),
    "SubscribeToTask": _Operation(
        "on_subscribe_to_task", "SubscribeToTaskRequest", wire.SubscribeToTaskParams, stream=True
    ),
    "CreateTaskPushNotificationConfig": _Operation(
        "on_create_task_push_notification_config", "TaskPushNotificationConfig", wire.PushConfigJson
    ),
    "GetTaskPushNotificationConfig": _Operation(
        "on_get_task_push_notification_config",
        "GetTaskPushNotificationConfigRequest",
        wire.PushConfigSelector,
        inline=True,
    ),
    "ListTaskPushNotificationConfigs": _Operation(
        "on_list_task_push_notification_configs",
        "ListTaskPushNotificationConfigsRequest",
        wire.ListPushConfigsParams,
        inline=True,
    ),
    "DeleteTaskPushNotificationConfig": _Operation(
        "on_delete_task_push_notification_config",
        "DeleteTaskPushNotificationConfigRequest",
        wire.PushConfigSelector,
        inline=True,
    ),
    "GetExtendedAgentCard": _Operation(
        "on_get_extended_agent_card", "GetExtendedAgentCardRequest", wire.ExtendedCardParams, inline=True
    ),
}
_REST_ROOTS = frozenset(("message:send", "message:stream", "tasks", "extendedAgentCard"))
_REST_SINGLE = {
    ("POST", "message:send"): "SendMessage",
    ("POST", "message:stream"): "SendStreamingMessage",
    ("GET", "tasks"): "ListTasks",
    ("GET", "extendedAgentCard"): "GetExtendedAgentCard",
}
_REST_TASK = {
    ("GET", ""): "GetTask",
    ("POST", "cancel"): "CancelTask",
    ("GET", "subscribe"): "SubscribeToTask",
    ("POST", "subscribe"): "SubscribeToTask",
}
_REST_CONFIGS = {
    ("POST", 3): "CreateTaskPushNotificationConfig",
    ("GET", 3): "ListTaskPushNotificationConfigs",
    ("GET", 4): "GetTaskPushNotificationConfig",
    ("DELETE", 4): "DeleteTaskPushNotificationConfig",
}
_INLINE_REST = frozenset(name for name, operation in _OPERATIONS.items() if operation.inline) - {"GetExtendedAgentCard"}
"""HTTP+JSON reads served without a request task or scope lookup when a caller context is bound."""
_V03_STREAM_METHODS = frozenset(("message/stream", "tasks/resubscribe"))
_HUB_STREAM_OPERATIONS = frozenset({"SendStreamingMessage", "SubscribeToTask"})
_V03_SSE_HEADERS = {
    "Content-Type": "text/event-stream",
    "Cache-Control": "no-cache",
    "Connection": "keep-alive",
    **_V03_VERSION_HEADER,
}
_REST_V03_SINGLE = {
    ("POST", "message:send"): "SendMessage",
    ("POST", "message:stream"): "SendStreamingMessage",
    ("GET", "card"): "GetExtendedAgentCard",
}
_REST_V03_TASK = {
    ("GET", ""): "GetTask",
    ("POST", "cancel"): "CancelTask",
    ("GET", "subscribe"): "SubscribeToTask",
    ("POST", "subscribe"): "SubscribeToTask",
}
_REST_V03_CONFIGS = {
    ("POST", 3): "CreateTaskPushNotificationConfig",
    ("GET", 3): "ListTaskPushNotificationConfigs",
    ("GET", 4): "GetTaskPushNotificationConfig",
    ("DELETE", 4): "DeleteTaskPushNotificationConfig",
}
_REST_V03_MOUNTS = (
    ("POST", "/v1/message:send"),
    ("POST", "/v1/message:stream"),
    ("GET", "/v1/tasks/{task_segment}"),
    ("POST", "/v1/tasks/{task_segment}"),
    ("POST", "/v1/tasks/{task_id}/pushNotificationConfigs"),
    ("GET", "/v1/tasks/{task_id}/pushNotificationConfigs"),
    ("GET", "/v1/tasks/{task_id}/pushNotificationConfigs/{config_id}"),
    ("DELETE", "/v1/tasks/{task_id}/pushNotificationConfigs/{config_id}"),
    ("GET", "/v1/card"),
)
_REST_MOUNTS = (
    ("POST", "/message:send"),
    ("POST", "/message:stream"),
    ("GET", "/tasks"),
    ("GET", "/tasks/{task_segment}"),
    ("POST", "/tasks/{task_segment}"),
    ("POST", "/tasks/{task_id}/pushNotificationConfigs"),
    ("GET", "/tasks/{task_id}/pushNotificationConfigs"),
    ("GET", "/tasks/{task_id}/pushNotificationConfigs/{config_id}"),
    ("DELETE", "/tasks/{task_id}/pushNotificationConfigs/{config_id}"),
    ("GET", "/extendedAgentCard"),
)
