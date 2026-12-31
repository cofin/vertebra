"""ORDS REST catalog and Oracle 26ai JSON Relational Duality View OpenAPI/MCP generator."""

import copy
import re
import threading
import urllib.parse
from collections.abc import Callable
from typing import Any, Protocol

import msgspec

from vertebra.agent.a2a.models import AgentSkill
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool
from vertebra.agent.mcp.models import ResourceEntry
from vertebra.telemetry.genai import inject_w3c_trace_context
from vertebra.utils.http_client import AsyncHttpClient, AsyncHttpRequester
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = (
    "ApexOpenAPIGenerator",
    "DualityViewMCPHandler",
    "DualityViewSpec",
    "ORDSEndpointSpec",
    "ORDSMCPSynthesizer",
    "ORDSTransportProtocol",
)

_MAX_REF_DEPTH = 32
_BRACE_SEGMENT_RE = re.compile(r"^\{([^{}/]+)\}$")
_COLON_SEGMENT_RE = re.compile(r"^:([^/{}:]+)$")
_READ_ONLY_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})
_BODY_METHODS = frozenset({"POST", "PUT", "PATCH"})
_HTTP_OPERATION_KEYS = frozenset({"get", "put", "post", "delete", "options", "head", "patch", "trace"})


def _encode_path_segment(value: Any, *, name: str) -> str:
    if value is None or isinstance(value, bool):
        raise ValueError(f"ORDS path parameter {name!r} must be a non-empty value")
    raw = str(value)
    if not raw or raw in (".", ".."):
        raise ValueError(f"Invalid ORDS path segment for {name!r}")
    return urllib.parse.quote(raw, safe="", encoding="utf-8")


def _extract_path_param_names(uri_template: str) -> tuple[str, ...]:
    names: list[str] = []
    for segment in uri_template.split("/"):
        match = _BRACE_SEGMENT_RE.match(segment) or _COLON_SEGMENT_RE.match(segment)
        if match is not None:
            names.append(match.group(1))
    return tuple(names)


def _render_ords_path(uri_template: str, kwargs: dict[str, Any]) -> tuple[str, set[str]]:
    used: set[str] = set()
    rendered: list[str] = []
    for segment in uri_template.split("/"):
        match = _BRACE_SEGMENT_RE.match(segment) or _COLON_SEGMENT_RE.match(segment)
        if match is not None:
            param_name = match.group(1)
            if param_name not in kwargs:
                raise ValueError(f"Missing required ORDS path parameter: {param_name!r}")
            rendered.append(_encode_path_segment(kwargs[param_name], name=param_name))
            used.add(param_name)
        else:
            rendered.append(segment)
    return "/".join(rendered), used


def _resolve_json_pointer(doc: dict[str, Any], ref: str) -> Any:
    if not ref.startswith("#"):
        raise ValueError(f"External $ref is not supported: {ref!r}")
    if ref == "#":
        raise ValueError(f"Cyclic root $ref is not supported: {ref!r}")
    if not ref.startswith("#/"):
        raise ValueError(f"Invalid local JSON Pointer $ref: {ref!r}")
    current: Any = doc
    for raw_token in ref[2:].split("/"):
        token = raw_token.replace("~1", "/").replace("~0", "~")
        if isinstance(current, dict):
            if token not in current:
                raise ValueError(f"Unresolvable $ref target: {ref!r}")
            current = current[token]
        elif isinstance(current, list):
            if not token.isdigit():
                raise ValueError(f"Invalid list index in $ref: {ref!r}")
            idx = int(token)
            if idx < 0 or idx >= len(current):
                raise ValueError(f"Out-of-range list index in $ref: {ref!r}")
            current = current[idx]
        else:
            raise ValueError(f"Unresolvable $ref target: {ref!r}")
    return current


def _validate_and_deref(
    node: dict[str, Any],
    doc: dict[str, Any],
    seen: frozenset[str] | set[str],
    depth: int,
) -> tuple[str, Any]:
    ref = node["$ref"]
    if not isinstance(ref, str):
        raise ValueError(f"$ref must be a string, got {type(ref).__name__}")
    if ref in seen:
        raise ValueError(f"Cyclic $ref detected: {ref!r}")
    if depth >= _MAX_REF_DEPTH:
        raise ValueError(f"$ref nesting depth exceeds {_MAX_REF_DEPTH}: {ref!r}")
    return ref, _resolve_json_pointer(doc, ref)


def _merge_all_of(
    outer: dict[str, Any],
    doc: dict[str, Any],
    *,
    seen: frozenset[str],
    depth: int,
) -> dict[str, Any]:
    raw_branches = outer["allOf"]
    if not isinstance(raw_branches, list) or not raw_branches:
        raise ValueError("allOf must be a non-empty list of schemas")

    merged_props: dict[str, Any] = {}
    merged_required: dict[str, None] = {}
    result = {
        k: _resolve_node(v, doc, seen=seen, depth=depth)
        for k, v in outer.items()
        if k not in ("allOf", "properties", "required")
    }
    if "type" in result and result["type"] != "object":
        raise ValueError(f"allOf object merge incompatible with type {result['type']!r}")

    def _merge_schema_dict(schema_dict: dict[str, Any]) -> None:
        branch_type = schema_dict.get("type")
        if branch_type is not None and branch_type != "object":
            raise ValueError(f"allOf branch has incompatible type {branch_type!r}")
        if (branch_props := schema_dict.get("properties")) is not None:
            if not isinstance(branch_props, dict):
                raise ValueError("Schema properties must be an object")
            for prop_name, prop_schema in branch_props.items():
                if prop_name in merged_props and merged_props[prop_name] != prop_schema:
                    raise ValueError(f"Incompatible duplicate property {prop_name!r} in allOf")
                merged_props[prop_name] = prop_schema
        if (branch_req := schema_dict.get("required")) is not None:
            if not isinstance(branch_req, list):
                raise ValueError("Schema required must be a list")
            for req_name in branch_req:
                if not isinstance(req_name, str):
                    raise ValueError("Schema required entries must be strings")
                merged_required[req_name] = None
        for extra_k, extra_v in schema_dict.items():
            if extra_k in ("type", "properties", "required"):
                continue
            if extra_k in result and result[extra_k] != extra_v:
                raise ValueError(f"Incompatible duplicate schema key {extra_k!r} in allOf")
            result.setdefault(extra_k, extra_v)

    for raw_branch in raw_branches:
        resolved_branch = _resolve_node(raw_branch, doc, seen=seen, depth=depth)
        if not isinstance(resolved_branch, dict):
            raise ValueError("allOf entries must resolve to schema objects")
        _merge_schema_dict(resolved_branch)

    if "properties" in outer or "required" in outer:
        overlay: dict[str, Any] = {
            k: _resolve_node(outer[k], doc, seen=seen, depth=depth) for k in ("properties", "required") if k in outer
        }
        _merge_schema_dict(overlay)

    result["type"] = "object"
    result["properties"] = merged_props
    if merged_required:
        result["required"] = list(merged_required)
    return result


def _resolve_node(
    node: Any,
    doc: dict[str, Any],
    *,
    seen: frozenset[str] = frozenset(),
    depth: int = 0,
) -> Any:
    if isinstance(node, list):
        return [_resolve_node(item, doc, seen=seen, depth=depth) for item in node]
    if not isinstance(node, dict):
        return node
    if "$ref" in node:
        ref, target = _validate_and_deref(node, doc, seen, depth)
        resolved_target = _resolve_node(target, doc, seen=seen | {ref}, depth=depth + 1)
        if len(node) == 1:
            return resolved_target
        if not isinstance(resolved_target, dict):
            raise ValueError(f"$ref {ref!r} with sibling keywords must resolve to an object")
        merged = dict(resolved_target)
        for key, val in node.items():
            if key != "$ref":
                merged[key] = _resolve_node(val, doc, seen=seen, depth=depth)
        return _merge_all_of(merged, doc, seen=seen, depth=depth) if "allOf" in merged else merged
    if "allOf" in node:
        return _merge_all_of(node, doc, seen=seen, depth=depth)
    return {key: _resolve_node(val, doc, seen=seen, depth=depth) for key, val in node.items()}


def _resolve_top_level_ref(node: Any, doc: dict[str, Any]) -> Any:
    current = node
    seen: set[str] = set()
    depth = 0
    while isinstance(current, dict) and "$ref" in current:
        ref, target = _validate_and_deref(current, doc, seen, depth)
        seen.add(ref)
        depth += 1
        if len(current) == 1:
            current = target
            continue
        if not isinstance(target, dict):
            raise ValueError(f"$ref {ref!r} with sibling keywords must resolve to an object")
        current = {**target, **{key: val for key, val in current.items() if key != "$ref"}}
    return current


class ORDSTransportProtocol(Protocol):
    """Protocol for sending HTTP requests to an Oracle REST Data Services (ORDS) endpoint."""

    async def send_request(
        self, method: str, url: str, headers: dict[str, str], body: bytes | None = None
    ) -> tuple[int, dict[str, str], bytes]:
        """Dispatch HTTP request and return (status_code, headers, body_bytes)."""
        ...


class ORDSEndpointSpec(msgspec.Struct, frozen=True, kw_only=True):
    """Metadata for an Oracle REST Data Services (ORDS) endpoint."""

    module_name: str
    uri_template: str
    method: str
    operation_id: str
    description: str = ""
    parameters: dict[str, Any] = msgspec.field(default_factory=dict)
    input_schema: dict[str, Any] = msgspec.field(default_factory=dict)
    query_params: tuple[str, ...] = ()


class DualityViewSpec(msgspec.Struct, frozen=True, kw_only=True):
    """Metadata for an Oracle 26ai JSON Relational Duality View."""

    view_name: str
    root_table: str
    etag_checked: bool = True
    json_schema: dict[str, Any] = msgspec.field(default_factory=dict)


class _DefaultAsyncHttpORDSTransport:
    """Default ORDS HTTP transport backed by ``AsyncHttpRequester``."""

    __slots__ = ("_client", "_client_lock", "_closed", "_owns_client", "_timeout_s")

    def __init__(self, client: AsyncHttpRequester | None = None, *, timeout_s: float = 30.0) -> None:
        self._client: AsyncHttpRequester | None = client
        self._client_lock = threading.Lock()
        self._owns_client = client is None
        self._closed = False
        self._timeout_s = timeout_s

    async def send_request(
        self, method: str, url: str, headers: dict[str, str], body: bytes | None = None
    ) -> tuple[int, dict[str, str], bytes]:
        """Dispatch an ORDS HTTP request via ``AsyncHttpRequester``."""
        if self._closed:
            raise RuntimeError("ORDS HTTP transport is closed")
        client = self._client
        if client is None:
            with self._client_lock:
                if self._closed:
                    raise RuntimeError("ORDS HTTP transport is closed")
                client = self._client
                if client is None:
                    client = AsyncHttpClient(follow_redirects=False)
                    self._client = client
        resp = await client.request(method, url, headers=headers, body=body, timeout_s=self._timeout_s)
        return (int(resp.status), dict(resp.headers), bytes(resp.content))

    def close(self) -> None:
        """Close the internally created ``AsyncHttpClient`` if owned."""
        with self._client_lock:
            if not self._owns_client or self._closed:
                return
            self._closed = True
            client = self._client
        if client is not None:
            close_fn = getattr(client, "close", None)
            if callable(close_fn) and not getattr(client, "closed", False):
                close_fn()


def _resolve_transport(
    transport: ORDSTransportProtocol | None,
    http_client: AsyncHttpRequester | None,
) -> tuple[ORDSTransportProtocol, _DefaultAsyncHttpORDSTransport | None]:
    if transport is not None:
        return transport, None
    created = _DefaultAsyncHttpORDSTransport(client=http_client)
    return created, created


class DualityViewMCPHandler:
    """Handles CRUD operations over Oracle 26ai JSON Relational Duality Views with ETag checks."""

    __slots__ = ("_owned_transport", "base_url", "spec", "transport")

    def __init__(
        self,
        base_url: str,
        spec: DualityViewSpec,
        transport: ORDSTransportProtocol | None = None,
        *,
        http_client: AsyncHttpRequester | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.spec = spec
        self.transport, self._owned_transport = _resolve_transport(transport, http_client)

    async def aclose(self) -> None:
        """Close any internally owned HTTP client."""
        if self._owned_transport is not None:
            self._owned_transport.close()

    async def get_document(self, id: str | int, context: Any = None) -> dict[str, Any]:
        """Fetch a duality view document by its root key."""
        return await self._request_document("GET", id, {"Accept": "application/json"}, context=context)

    async def put_document(
        self, id: str | int, document: dict[str, Any], etag: str | None = None, context: Any = None
    ) -> dict[str, Any]:
        """Update a duality view document with optimistic concurrency ETag enforcement."""
        headers: dict[str, str] = {"Content-Type": "application/json"}
        if self.spec.etag_checked:
            if not isinstance(etag, str) or not etag.strip() or etag.strip() == "*":
                raise ValueError(f"Nonblank non-wildcard ETag is required for duality view {self.spec.view_name!r}")
            headers["If-Match"] = etag.strip()
        return await self._request_document("PUT", id, headers, body=encode_json_bytes(document), context=context)

    async def _request_document(
        self, method: str, id: str | int, headers: dict[str, str], *, body: bytes | None = None, context: Any = None
    ) -> dict[str, Any]:
        encoded_view = _encode_path_segment(self.spec.view_name, name="view_name")
        encoded_id = _encode_path_segment(id, name="id")
        if context is not None and getattr(context, "trace_context", None) is not None:
            inject_w3c_trace_context(context.trace_context, headers=headers)
        url = f"{self.base_url}/duality/{encoded_view}/{encoded_id}"
        status, _, resp_body = await self.transport.send_request(method, url, headers, body=body)
        if not 200 <= status < 300:
            raise RuntimeError(f"ORDS Duality View {method} returned HTTP {status}")
        if not resp_body:
            return {}
        res = decode_json(resp_body)
        return dict(res) if isinstance(res, dict) else {"data": res}


class ORDSMCPSynthesizer:
    """Synthesizes executable Tool and ResourceEntry objects from ORDS and Duality View specs."""

    __slots__ = ("_owned_transport", "generator", "transport")

    def __init__(
        self,
        generator: "ApexOpenAPIGenerator",
        transport: ORDSTransportProtocol | None = None,
        *,
        http_client: AsyncHttpRequester | None = None,
    ) -> None:
        self.generator = generator
        self.transport, self._owned_transport = _resolve_transport(transport, http_client)

    async def aclose(self) -> None:
        """Close any internally owned HTTP client."""
        if self._owned_transport is not None:
            self._owned_transport.close()

    def build_tools(self) -> list[Tool]:
        """Construct executable Tool instances for all registered endpoints and duality views."""
        base_url = self.generator.base_ords_url
        tools: list[Tool] = []
        for ep in self.generator.endpoints:
            ep_method = ep.method.upper()
            declared = set(_extract_path_param_names(ep.uri_template)) | set(ep.query_params)
            if isinstance(raw_props := ep.input_schema.get("properties"), dict):
                declared.update(raw_props.keys())
            tools.append(
                Tool(
                    name=ep.operation_id,
                    description=ep.description or f"{ep_method} {ep.uri_template}",
                    fn=self._make_endpoint_fn(base_url, ep, ep_method, frozenset(declared), frozenset(ep.query_params)),
                    input_schema=ep.input_schema or ep.parameters or {"type": "object", "properties": {}},
                    requires_confirmation=ep_method not in _READ_ONLY_METHODS,
                )
            )
        for dv in self.generator.duality_views:
            handler = DualityViewMCPHandler(base_url, dv, transport=self.transport)
            tools.append(
                Tool(
                    name=f"duality_{dv.view_name.lower()}",
                    description=(
                        f"Oracle 26ai JSON Relational Duality View {dv.view_name} "
                        f"over {dv.root_table} (ETag optimistic concurrency: {dv.etag_checked})"
                    ),
                    fn=self._make_duality_fn(handler),
                    input_schema=copy.deepcopy(dv.json_schema) if dv.json_schema else self._default_duality_schema(),
                    requires_confirmation=True,
                )
            )
        return tools

    def build_resources(self) -> list[ResourceEntry]:
        """Construct ResourceEntry descriptors for all registered duality views."""
        resources: list[ResourceEntry] = []
        for dv in self.generator.duality_views:
            payload = encode_json_bytes(
                {
                    "viewName": dv.view_name,
                    "rootTable": dv.root_table,
                    "etagChecked": dv.etag_checked,
                    "schema": dv.json_schema,
                }
            ).decode("utf-8")

            async def _dv_reader(_text: str = payload) -> str:
                return _text

            resources.append(
                ResourceEntry(
                    uri=f"ords://duality/{dv.view_name.lower()}",
                    name=dv.view_name,
                    description=f"Oracle 26ai Duality View {dv.view_name} over {dv.root_table}",
                    mimeType="application/json",
                    reader=_dv_reader,
                )
            )
        return resources

    def _make_endpoint_fn(
        self,
        base_url: str,
        endpoint: ORDSEndpointSpec,
        method: str,
        declared_names: frozenset[str],
        declared_query_params: frozenset[str],
    ) -> Callable[..., Any]:
        async def _endpoint_fn(*, _vertebra_context: AgentContext | None = None, **kwargs: Any) -> Any:
            resolved_context: Any = _vertebra_context
            if resolved_context is None and "context" in kwargs:
                candidate = kwargs["context"]
                if isinstance(candidate, AgentContext) or (
                    "context" not in declared_names and hasattr(candidate, "trace_context")
                ):
                    resolved_context = kwargs.pop("context")

            rendered_path, used_path = _render_ords_path(endpoint.uri_template, kwargs)
            query_params: dict[str, Any] = {}
            body_data: dict[str, Any] = {}
            for k, v in kwargs.items():
                if k in used_path:
                    continue
                if k in declared_query_params or method not in _BODY_METHODS:
                    query_params[k] = v
                else:
                    body_data[k] = v

            url = f"{base_url}{rendered_path}"
            if query_params:
                url = f"{url}?{urllib.parse.urlencode(query_params, doseq=True)}"
            headers: dict[str, str] = {"Content-Type": "application/json", "Accept": "application/json"}
            if resolved_context is not None and getattr(resolved_context, "trace_context", None) is not None:
                inject_w3c_trace_context(resolved_context.trace_context, headers=headers)
            body_bytes = encode_json_bytes(body_data) if method in _BODY_METHODS else None
            status, _, resp_body = await self.transport.send_request(method, url, headers, body=body_bytes)
            if not 200 <= status < 300:
                raise RuntimeError(f"ORDS request {method} returned HTTP {status}")
            return decode_json(resp_body) if resp_body else {}

        return _endpoint_fn

    @staticmethod
    def _make_duality_fn(handler: DualityViewMCPHandler) -> Callable[..., Any]:
        async def _dv_fn(
            id: str | int | None = None,
            document: dict[str, Any] | None = None,
            etag: str | None = None,
            *,
            context: AgentContext | None = None,
            **_kwargs: Any,
        ) -> Any:
            if document is not None:
                if id is None:
                    raise ValueError("ORDS path parameter 'id' must be a non-empty value")
                return await handler.put_document(id, document, etag=etag, context=context)
            if id is not None and id != "":
                return await handler.get_document(id, context=context)
            return {"view": handler.spec.view_name, "root_table": handler.spec.root_table}

        return _dv_fn

    @staticmethod
    def _default_duality_schema() -> dict[str, Any]:
        """Return a fresh default JSON schema dictionary for a duality view tool."""
        return {
            "type": "object",
            "properties": {
                "id": {"type": "string", "description": "Document identifier"},
                "document": {"type": "object", "description": "Document payload for updates"},
                "etag": {"type": "string", "description": "Optimistic concurrency ETag"},
            },
        }


class ApexOpenAPIGenerator:
    """Compiles ORDS OpenAPI 3.0 catalogs and 26ai Duality Views into MCP tools and A2A skills."""

    __slots__ = ("_closed", "_default_transport", "_duality_views", "_endpoints", "_transport_lock", "base_ords_url")

    def __init__(self, base_ords_url: str) -> None:
        self.base_ords_url = base_ords_url.rstrip("/")
        self._endpoints: list[ORDSEndpointSpec] = []
        self._duality_views: list[DualityViewSpec] = []
        self._default_transport: _DefaultAsyncHttpORDSTransport | None = None
        self._transport_lock = threading.Lock()
        self._closed = False

    @property
    def endpoints(self) -> tuple[ORDSEndpointSpec, ...]:
        """Registered ORDS endpoint specifications."""
        return tuple(self._endpoints)

    @property
    def duality_views(self) -> tuple[DualityViewSpec, ...]:
        """Registered Oracle 26ai JSON Relational Duality View specifications."""
        return tuple(self._duality_views)

    async def aclose(self) -> None:
        """Close the generator's lazily created default ORDS transport."""
        with self._transport_lock:
            if self._closed:
                return
            self._closed = True
            transport = self._default_transport
        if transport is not None:
            transport.close()

    def register_endpoint(self, spec: ORDSEndpointSpec) -> None:
        """Register an ORDS REST endpoint specification."""
        self._endpoints.append(spec)

    def register_duality_view(self, spec: DualityViewSpec) -> None:
        """Register an Oracle 26ai JSON Relational Duality View specification."""
        self._duality_views.append(spec)

    def load_ords_openapi(self, module_name: str, openapi_doc: dict[str, Any]) -> list[ORDSEndpointSpec]:
        """Parse an ORDS OpenAPI 3.0 document and register discovered endpoints atomically."""
        discovered: list[ORDSEndpointSpec] = []
        paths = openapi_doc.get("paths", {})
        if not isinstance(paths, dict):
            return discovered

        for path_template, raw_operations in paths.items():
            operations = _resolve_top_level_ref(raw_operations, openapi_doc)
            if not isinstance(operations, dict):
                continue
            raw_path_params = operations.get("parameters", [])
            if not isinstance(raw_path_params, list):
                raise ValueError(f"Path parameters for {path_template!r} must be a list")

            for method_name, raw_op_data in operations.items():
                if method_name == "parameters" or method_name.lower() not in _HTTP_OPERATION_KEYS:
                    continue
                op_data = _resolve_top_level_ref(raw_op_data, openapi_doc)
                if not isinstance(op_data, dict):
                    continue
                discovered.append(
                    self._parse_operation(
                        module_name, path_template, method_name, raw_path_params, op_data, openapi_doc
                    )
                )

        self._endpoints.extend(discovered)
        return discovered

    def to_mcp_tools(self, transport: ORDSTransportProtocol | None = None) -> list[Tool]:
        """Convert registered ORDS endpoints and Duality Views into executable MCP tools."""
        resolved_transport = transport if transport is not None else self._get_default_transport()
        return ORDSMCPSynthesizer(self, transport=resolved_transport).build_tools()

    def to_mcp_resources(self, transport: ORDSTransportProtocol | None = None) -> list[ResourceEntry]:
        """Convert registered Duality Views into static MCP ResourceEntry descriptors."""
        resolved_transport = transport if transport is not None else self._get_default_transport()
        return ORDSMCPSynthesizer(self, transport=resolved_transport).build_resources()

    def to_a2a_skills(self) -> list[AgentSkill]:
        """Convert registered ORDS endpoints and Duality Views into A2A agent skills."""
        return [
            *(
                AgentSkill(
                    id=ep.operation_id,
                    name=ep.operation_id,
                    description=ep.description or f"ORDS {ep.method} {ep.uri_template}",
                    tags=("oracle", "ords", ep.module_name),
                )
                for ep in self._endpoints
            ),
            *(
                AgentSkill(
                    id=f"duality_{dv.view_name.lower()}",
                    name=dv.view_name,
                    description=f"Duality view over {dv.root_table}",
                    tags=("oracle", "26ai", "duality-view"),
                )
                for dv in self._duality_views
            ),
        ]

    def _get_default_transport(self) -> _DefaultAsyncHttpORDSTransport:
        if self._closed:
            raise RuntimeError("ApexOpenAPIGenerator default transport is closed")
        transport = self._default_transport
        if transport is None:
            with self._transport_lock:
                if self._closed:
                    raise RuntimeError("ApexOpenAPIGenerator default transport is closed")
                transport = self._default_transport
                if transport is None:
                    transport = _DefaultAsyncHttpORDSTransport()
                    self._default_transport = transport
        return transport

    @staticmethod
    def _parse_operation(
        module_name: str,
        path_template: str,
        method_name: str,
        raw_path_params: list[Any],
        op_data: dict[str, Any],
        openapi_doc: dict[str, Any],
    ) -> ORDSEndpointSpec:
        op_id = str(
            op_data.get(
                "operationId", f"{module_name}_{method_name.lower()}_{path_template.strip('/').replace('/', '_')}"
            )
        )
        raw_op_params = op_data.get("parameters", [])
        if not isinstance(raw_op_params, list):
            raise ValueError(f"Operation parameters for {op_id!r} must be a list")

        merged_params: dict[tuple[str, str], dict[str, Any]] = {}
        for raw_param in (*raw_path_params, *raw_op_params):
            resolved = _resolve_node(raw_param, openapi_doc)
            if not isinstance(resolved, dict) or "name" not in resolved:
                raise ValueError(f"Invalid OpenAPI parameter definition in {op_id!r}")
            merged_params[(str(resolved.get("in", "query")), str(resolved["name"]))] = resolved

        props: dict[str, Any] = {}
        required_fields: dict[str, None] = {}
        query_param_names: list[str] = []

        for (p_in, p_name), param_obj in merged_params.items():
            if p_name in props:
                raise ValueError(f"Ambiguous parameter name collision for {p_name!r} in {op_id!r}")
            param_schema = param_obj.get("schema", {"type": "string"})
            if not isinstance(param_schema, dict):
                raise ValueError(f"Parameter schema for {p_name!r} in {op_id!r} must be an object")
            props[p_name] = param_schema
            if p_in == "query":
                query_param_names.append(p_name)
            if param_obj.get("required") or p_in == "path":
                required_fields[p_name] = None

        for template_param in _extract_path_param_names(path_template):
            props.setdefault(template_param, {"type": "string"})
            required_fields[template_param] = None

        resolved_req_body: dict[str, Any] = {}
        if op_data.get("requestBody") is not None:
            rb = _resolve_node(op_data["requestBody"], openapi_doc)
            if not isinstance(rb, dict):
                raise ValueError(f"requestBody for {op_id!r} must resolve to an object")
            resolved_req_body = rb
            content = rb.get("content", {})
            json_content = content.get("application/json") if isinstance(content, dict) else None
            body_schema = json_content.get("schema") if isinstance(json_content, dict) else None
            if isinstance(body_schema, dict) and "properties" in body_schema:
                body_props = body_schema["properties"]
                if not isinstance(body_props, dict):
                    raise ValueError(f"requestBody properties for {op_id!r} must be an object")
                for body_key, body_val in body_props.items():
                    if body_key in props:
                        raise ValueError(
                            f"Ambiguous collision between parameter and requestBody property {body_key!r} in {op_id!r}"
                        )
                    props[body_key] = body_val
                if isinstance(body_required := body_schema.get("required"), list):
                    for req_field in body_required:
                        if isinstance(req_field, str):
                            required_fields[req_field] = None

        input_schema: dict[str, Any] = {"type": "object", "properties": props}
        if required_fields:
            input_schema["required"] = list(required_fields)

        return ORDSEndpointSpec(
            module_name=module_name,
            uri_template=path_template,
            method=method_name.upper(),
            operation_id=op_id,
            description=str(op_data.get("summary") or op_data.get("description") or ""),
            parameters=resolved_req_body,
            input_schema=input_schema,
            query_params=tuple(query_param_names),
        )
