"""ORDS REST catalog and Oracle 26ai JSON Relational Duality View OpenAPI/MCP generator."""

import re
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
        msg = f"ORDS path parameter {name!r} must be a non-empty value"
        raise ValueError(msg)
    raw = str(value)
    if not raw or raw in (".", ".."):
        msg = f"Invalid ORDS path segment for {name!r}"
        raise ValueError(msg)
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
    rendered_segments: list[str] = []
    for segment in uri_template.split("/"):
        match = _BRACE_SEGMENT_RE.match(segment) or _COLON_SEGMENT_RE.match(segment)
        if match is not None:
            param_name = match.group(1)
            if param_name not in kwargs:
                msg = f"Missing required ORDS path parameter: {param_name!r}"
                raise ValueError(msg)
            rendered_segments.append(_encode_path_segment(kwargs[param_name], name=param_name))
            used.add(param_name)
        else:
            rendered_segments.append(segment)
    return "/".join(rendered_segments), used


def _resolve_json_pointer(doc: dict[str, Any], ref: str) -> Any:
    if not ref.startswith("#"):
        msg = f"External $ref is not supported: {ref!r}"
        raise ValueError(msg)
    if ref == "#":
        msg = f"Cyclic root $ref is not supported: {ref!r}"
        raise ValueError(msg)
    if not ref.startswith("#/"):
        msg = f"Invalid local JSON Pointer $ref: {ref!r}"
        raise ValueError(msg)
    current: Any = doc
    for raw_token in ref[2:].split("/"):
        token = raw_token.replace("~1", "/").replace("~0", "~")
        if isinstance(current, dict):
            if token not in current:
                msg = f"Unresolvable $ref target: {ref!r}"
                raise ValueError(msg)
            current = current[token]
        elif isinstance(current, list):
            if not token.isdigit():
                msg = f"Invalid list index in $ref: {ref!r}"
                raise ValueError(msg)
            idx = int(token)
            if idx < 0 or idx >= len(current):
                msg = f"Out-of-range list index in $ref: {ref!r}"
                raise ValueError(msg)
            current = current[idx]
        else:
            msg = f"Unresolvable $ref target: {ref!r}"
            raise ValueError(msg)
    return current


def _merge_all_of(
    outer: dict[str, Any],
    doc: dict[str, Any],
    *,
    seen: frozenset[str],
    depth: int,
) -> dict[str, Any]:
    raw_branches = outer["allOf"]
    if not isinstance(raw_branches, list) or not raw_branches:
        msg = "allOf must be a non-empty list of schemas"
        raise ValueError(msg)

    merged_props: dict[str, Any] = {}
    merged_required: list[str] = []
    merged_required_set: set[str] = set()
    result: dict[str, Any] = {}

    for key, val in outer.items():
        if key in ("allOf", "properties", "required"):
            continue
        result[key] = _resolve_node(val, doc, seen=seen, depth=depth)

    if "type" in result and result["type"] != "object":
        msg = f"allOf object merge incompatible with type {result['type']!r}"
        raise ValueError(msg)

    def _merge_schema_dict(schema_dict: dict[str, Any]) -> None:
        branch_type = schema_dict.get("type")
        if branch_type is not None and branch_type != "object":
            msg = f"allOf branch has incompatible type {branch_type!r}"
            raise ValueError(msg)
        branch_props = schema_dict.get("properties")
        if branch_props is not None:
            if not isinstance(branch_props, dict):
                msg = "Schema properties must be an object"
                raise ValueError(msg)
            for prop_name, prop_schema in branch_props.items():
                if prop_name in merged_props:
                    if merged_props[prop_name] != prop_schema:
                        msg = f"Incompatible duplicate property {prop_name!r} in allOf"
                        raise ValueError(msg)
                else:
                    merged_props[prop_name] = prop_schema
        branch_req = schema_dict.get("required")
        if branch_req is not None:
            if not isinstance(branch_req, list):
                msg = "Schema required must be a list"
                raise ValueError(msg)
            for req_name in branch_req:
                if not isinstance(req_name, str):
                    msg = "Schema required entries must be strings"
                    raise ValueError(msg)
                if req_name not in merged_required_set:
                    merged_required_set.add(req_name)
                    merged_required.append(req_name)
        for extra_k, extra_v in schema_dict.items():
            if extra_k in ("type", "properties", "required"):
                continue
            if extra_k in result and result[extra_k] != extra_v:
                msg = f"Incompatible duplicate schema key {extra_k!r} in allOf"
                raise ValueError(msg)
            result.setdefault(extra_k, extra_v)

    for raw_branch in raw_branches:
        resolved_branch = _resolve_node(raw_branch, doc, seen=seen, depth=depth)
        if not isinstance(resolved_branch, dict):
            msg = "allOf entries must resolve to schema objects"
            raise ValueError(msg)
        _merge_schema_dict(resolved_branch)

    if "properties" in outer or "required" in outer:
        outer_overlay: dict[str, Any] = {}
        if "properties" in outer:
            outer_overlay["properties"] = _resolve_node(outer["properties"], doc, seen=seen, depth=depth)
        if "required" in outer:
            outer_overlay["required"] = _resolve_node(outer["required"], doc, seen=seen, depth=depth)
        _merge_schema_dict(outer_overlay)

    result["type"] = "object"
    result["properties"] = merged_props
    if merged_required:
        result["required"] = merged_required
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
        ref = node["$ref"]
        if not isinstance(ref, str):
            msg = f"$ref must be a string, got {type(ref).__name__}"
            raise ValueError(msg)
        if ref in seen:
            msg = f"Cyclic $ref detected: {ref!r}"
            raise ValueError(msg)
        if depth >= _MAX_REF_DEPTH:
            msg = f"$ref nesting depth exceeds {_MAX_REF_DEPTH}: {ref!r}"
            raise ValueError(msg)
        target = _resolve_json_pointer(doc, ref)
        resolved_target = _resolve_node(target, doc, seen=seen | {ref}, depth=depth + 1)
        if len(node) == 1:
            return resolved_target
        if not isinstance(resolved_target, dict):
            msg = f"$ref {ref!r} with sibling keywords must resolve to an object"
            raise ValueError(msg)
        merged = dict(resolved_target)
        for key, val in node.items():
            if key == "$ref":
                continue
            merged[key] = _resolve_node(val, doc, seen=seen, depth=depth)
        if "allOf" in merged:
            return _merge_all_of(merged, doc, seen=seen, depth=depth)
        return merged
    if "allOf" in node:
        return _merge_all_of(node, doc, seen=seen, depth=depth)
    return {key: _resolve_node(val, doc, seen=seen, depth=depth) for key, val in node.items()}


def _resolve_top_level_ref(node: Any, doc: dict[str, Any]) -> Any:
    current = node
    seen: set[str] = set()
    depth = 0
    while isinstance(current, dict) and "$ref" in current:
        ref = current["$ref"]
        if not isinstance(ref, str):
            msg = f"$ref must be a string, got {type(ref).__name__}"
            raise ValueError(msg)
        if ref in seen:
            msg = f"Cyclic $ref detected: {ref!r}"
            raise ValueError(msg)
        if depth >= _MAX_REF_DEPTH:
            msg = f"$ref nesting depth exceeds {_MAX_REF_DEPTH}: {ref!r}"
            raise ValueError(msg)
        seen.add(ref)
        depth += 1
        target = _resolve_json_pointer(doc, ref)
        if len(current) == 1:
            current = target
            continue
        if not isinstance(target, dict):
            msg = f"$ref {ref!r} with sibling keywords must resolve to an object"
            raise ValueError(msg)
        current = {**target, **{key: val for key, val in current.items() if key != "$ref"}}
    return current


class ORDSTransportProtocol(Protocol):
    """Protocol for sending HTTP requests to an Oracle REST Data Services (ORDS) endpoint."""

    async def send_request(
        self,
        method: str,
        url: str,
        headers: dict[str, str],
        body: bytes | None = None,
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

    __slots__ = ("_client", "_closed", "_owns_client", "_timeout_s")

    def __init__(
        self,
        client: AsyncHttpRequester | None = None,
        *,
        timeout_s: float = 30.0,
    ) -> None:
        self._client: AsyncHttpRequester | None = client
        self._owns_client = client is None
        self._closed = False
        self._timeout_s = timeout_s

    async def send_request(
        self,
        method: str,
        url: str,
        headers: dict[str, str],
        body: bytes | None = None,
    ) -> tuple[int, dict[str, str], bytes]:
        """Dispatch an ORDS HTTP request via ``AsyncHttpRequester``."""
        if self._closed:
            msg = "ORDS HTTP transport is closed"
            raise RuntimeError(msg)
        client = self._client
        if client is None:
            client = AsyncHttpClient(follow_redirects=False)
            self._client = client
        resp = await client.request(
            method,
            url,
            headers=headers,
            body=body,
            timeout_s=self._timeout_s,
        )
        return (int(resp.status), dict(resp.headers), bytes(resp.content))

    def close(self) -> None:
        """Close the internally created ``AsyncHttpClient`` if owned."""
        if not self._owns_client or self._closed:
            return
        self._closed = True
        client = self._client
        if client is not None:
            close_fn = getattr(client, "close", None)
            if callable(close_fn) and not getattr(client, "closed", False):
                close_fn()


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
        if transport is None:
            created = _DefaultAsyncHttpORDSTransport(client=http_client)
            self._owned_transport: _DefaultAsyncHttpORDSTransport | None = created
            self.transport: ORDSTransportProtocol = created
        else:
            self._owned_transport = None
            self.transport = transport

    async def aclose(self) -> None:
        """Close any internally owned HTTP client."""
        if self._owned_transport is not None:
            self._owned_transport.close()

    async def get_document(self, id: str | int, context: Any = None) -> dict[str, Any]:
        """Fetch a duality view document by its root key."""
        encoded_view = _encode_path_segment(self.spec.view_name, name="view_name")
        encoded_id = _encode_path_segment(id, name="id")
        url = f"{self.base_url}/duality/{encoded_view}/{encoded_id}"
        headers: dict[str, str] = {"Accept": "application/json"}
        if context is not None and getattr(context, "trace_context", None) is not None:
            inject_w3c_trace_context(context.trace_context, headers=headers)

        status, _, body = await self.transport.send_request("GET", url, headers)
        if not 200 <= status < 300:
            raise RuntimeError(f"ORDS Duality View GET returned HTTP {status}")
        if not body:
            return {}
        res = decode_json(body)
        return dict(res) if isinstance(res, dict) else {"data": res}

    async def put_document(
        self,
        id: str | int,
        document: dict[str, Any],
        etag: str | None = None,
        context: Any = None,
    ) -> dict[str, Any]:
        """Update a duality view document with optimistic concurrency ETag enforcement."""
        encoded_view = _encode_path_segment(self.spec.view_name, name="view_name")
        encoded_id = _encode_path_segment(id, name="id")
        headers: dict[str, str] = {"Content-Type": "application/json"}
        if self.spec.etag_checked:
            if not isinstance(etag, str) or not etag.strip() or etag.strip() == "*":
                msg = f"Nonblank non-wildcard ETag is required for duality view {self.spec.view_name!r}"
                raise ValueError(msg)
            headers["If-Match"] = etag.strip()
        if context is not None and getattr(context, "trace_context", None) is not None:
            inject_w3c_trace_context(context.trace_context, headers=headers)

        url = f"{self.base_url}/duality/{encoded_view}/{encoded_id}"
        body_bytes = encode_json_bytes(document)
        status, _, body = await self.transport.send_request("PUT", url, headers, body=body_bytes)
        if not 200 <= status < 300:
            raise RuntimeError(f"ORDS Duality View PUT returned HTTP {status}")
        if not body:
            return {}
        res = decode_json(body)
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
        if transport is None:
            created = _DefaultAsyncHttpORDSTransport(client=http_client)
            self._owned_transport: _DefaultAsyncHttpORDSTransport | None = created
            self.transport: ORDSTransportProtocol = created
        else:
            self._owned_transport = None
            self.transport = transport

    async def aclose(self) -> None:
        """Close any internally owned HTTP client."""
        if self._owned_transport is not None:
            self._owned_transport.close()

    def build_tools(self) -> list[Tool]:
        """Construct executable Tool instances for all registered endpoints and duality views."""
        tools: list[Tool] = []
        base_url = self.generator.base_ords_url

        for ep in self.generator.endpoints:
            ep_method = ep.method.upper()
            openapi_param_names = set(_extract_path_param_names(ep.uri_template))
            openapi_param_names.update(ep.query_params)
            raw_props = ep.input_schema.get("properties")
            if isinstance(raw_props, dict):
                openapi_param_names.update(raw_props.keys())

            def _create_endpoint_fn(
                endpoint: ORDSEndpointSpec,
                method: str,
                declared_names: frozenset[str],
                declared_query_params: frozenset[str],
            ) -> Callable[..., Any]:
                async def _endpoint_fn(
                    *,
                    _vertebra_context: AgentContext | None = None,
                    **kwargs: Any,
                ) -> Any:
                    resolved_context: Any = _vertebra_context
                    if resolved_context is None and "context" in kwargs:
                        candidate = kwargs["context"]
                        if isinstance(candidate, AgentContext) or (
                            "context" not in declared_names and hasattr(candidate, "trace_context")
                        ):
                            resolved_context = kwargs.pop("context")

                    rendered_path, used_path_params = _render_ords_path(endpoint.uri_template, kwargs)
                    query_params: dict[str, Any] = {}
                    body_data: dict[str, Any] = {}

                    for k, v in kwargs.items():
                        if k in used_path_params:
                            continue
                        if k in declared_query_params:
                            query_params[k] = v
                        elif method in _BODY_METHODS:
                            body_data[k] = v
                        else:
                            query_params[k] = v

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

            tools.append(
                Tool(
                    name=ep.operation_id,
                    description=ep.description or f"{ep_method} {ep.uri_template}",
                    fn=_create_endpoint_fn(ep, ep_method, frozenset(openapi_param_names), frozenset(ep.query_params)),
                    input_schema=ep.input_schema or ep.parameters or {"type": "object", "properties": {}},
                    requires_confirmation=ep_method not in _READ_ONLY_METHODS,
                )
            )

        for dv in self.generator.duality_views:
            handler = DualityViewMCPHandler(base_url, dv, transport=self.transport)

            def _create_dv_fn(h: DualityViewMCPHandler) -> Callable[..., Any]:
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
                            msg = "ORDS path parameter 'id' must be a non-empty value"
                            raise ValueError(msg)
                        return await h.put_document(id, document, etag=etag, context=context)
                    if id is not None and id != "":
                        return await h.get_document(id, context=context)
                    return {"view": h.spec.view_name, "root_table": h.spec.root_table}

                return _dv_fn

            schema = (
                dict(dv.json_schema)
                if dv.json_schema
                else {
                    "type": "object",
                    "properties": {
                        "id": {"type": "string", "description": "Document identifier"},
                        "document": {"type": "object", "description": "Document payload for updates"},
                        "etag": {"type": "string", "description": "Optimistic concurrency ETag"},
                    },
                }
            )
            tools.append(
                Tool(
                    name=f"duality_{dv.view_name.lower()}",
                    description=(
                        f"Oracle 26ai JSON Relational Duality View {dv.view_name} "
                        f"over {dv.root_table} (ETag optimistic concurrency: {dv.etag_checked})"
                    ),
                    fn=_create_dv_fn(handler),
                    input_schema=schema,
                    requires_confirmation=True,
                )
            )

        return tools

    def build_resources(self) -> list[ResourceEntry]:
        """Construct ResourceEntry descriptors for all registered duality views."""
        resources: list[ResourceEntry] = []
        base_url = self.generator.base_ords_url

        for dv in self.generator.duality_views:
            handler = DualityViewMCPHandler(base_url, dv, transport=self.transport)

            async def _dv_reader(_h: DualityViewMCPHandler = handler) -> str:
                return encode_json_bytes(
                    {
                        "viewName": _h.spec.view_name,
                        "rootTable": _h.spec.root_table,
                        "etagChecked": _h.spec.etag_checked,
                        "schema": _h.spec.json_schema,
                    }
                ).decode("utf-8")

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


class ApexOpenAPIGenerator:
    """Compiles ORDS OpenAPI 3.0 catalogs and 26ai Duality Views into MCP tools and A2A skills."""

    __slots__ = ("_closed", "_default_transport", "_duality_views", "_endpoints", "base_ords_url")

    def __init__(self, base_ords_url: str) -> None:
        self.base_ords_url = base_ords_url.rstrip("/")
        self._endpoints: list[ORDSEndpointSpec] = []
        self._duality_views: list[DualityViewSpec] = []
        self._default_transport: _DefaultAsyncHttpORDSTransport | None = None
        self._closed = False

    async def aclose(self) -> None:
        """Close the generator's lazily created default ORDS transport."""
        if self._closed:
            return
        self._closed = True
        if self._default_transport is not None:
            self._default_transport.close()

    def _get_default_transport(self) -> _DefaultAsyncHttpORDSTransport:
        if self._closed:
            msg = "ApexOpenAPIGenerator default transport is closed"
            raise RuntimeError(msg)
        if self._default_transport is None:
            self._default_transport = _DefaultAsyncHttpORDSTransport()
        return self._default_transport

    @property
    def endpoints(self) -> tuple[ORDSEndpointSpec, ...]:
        """Registered ORDS endpoint specifications."""
        return tuple(self._endpoints)

    @property
    def duality_views(self) -> tuple[DualityViewSpec, ...]:
        """Registered Oracle 26ai JSON Relational Duality View specifications."""
        return tuple(self._duality_views)

    def register_endpoint(self, spec: ORDSEndpointSpec) -> None:
        """Register an ORDS REST endpoint specification."""
        self._endpoints.append(spec)

    def register_duality_view(self, spec: DualityViewSpec) -> None:
        """Register an Oracle 26ai JSON Relational Duality View specification."""
        self._duality_views.append(spec)

    def load_ords_openapi(
        self,
        module_name: str,
        openapi_doc: dict[str, Any],
    ) -> list[ORDSEndpointSpec]:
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
                msg = f"Path parameters for {path_template!r} must be a list"
                raise ValueError(msg)

            for method_name, raw_op_data in operations.items():
                if method_name == "parameters" or method_name.lower() not in _HTTP_OPERATION_KEYS:
                    continue
                op_data = _resolve_top_level_ref(raw_op_data, openapi_doc)
                if not isinstance(op_data, dict):
                    continue
                op_id = str(
                    op_data.get(
                        "operationId",
                        f"{module_name}_{method_name.lower()}_{path_template.strip('/').replace('/', '_')}",
                    )
                )

                raw_op_params = op_data.get("parameters", [])
                if not isinstance(raw_op_params, list):
                    msg = f"Operation parameters for {op_id!r} must be a list"
                    raise ValueError(msg)

                merged_params: dict[tuple[str, str], dict[str, Any]] = {}
                for raw_param in (*raw_path_params, *raw_op_params):
                    resolved_param = _resolve_node(raw_param, openapi_doc)
                    if not isinstance(resolved_param, dict) or "name" not in resolved_param:
                        msg = f"Invalid OpenAPI parameter definition in {op_id!r}"
                        raise ValueError(msg)
                    p_name = str(resolved_param["name"])
                    p_in = str(resolved_param.get("in", "query"))
                    merged_params[(p_in, p_name)] = resolved_param

                props: dict[str, Any] = {}
                required_fields: list[str] = []
                required_set: set[str] = set()
                query_param_names: list[str] = []

                for (p_in, p_name), param_obj in merged_params.items():
                    if p_name in props:
                        msg = f"Ambiguous parameter name collision for {p_name!r} in {op_id!r}"
                        raise ValueError(msg)
                    param_schema = param_obj.get("schema", {"type": "string"})
                    if not isinstance(param_schema, dict):
                        msg = f"Parameter schema for {p_name!r} in {op_id!r} must be an object"
                        raise ValueError(msg)
                    props[p_name] = param_schema
                    if p_in == "query":
                        query_param_names.append(p_name)
                    if (param_obj.get("required") or p_in == "path") and p_name not in required_set:
                        required_set.add(p_name)
                        required_fields.append(p_name)

                for template_param in _extract_path_param_names(path_template):
                    if template_param not in props:
                        props[template_param] = {"type": "string"}
                    if template_param not in required_set:
                        required_set.add(template_param)
                        required_fields.append(template_param)

                resolved_req_body: dict[str, Any] = {}
                if "requestBody" in op_data and op_data["requestBody"] is not None:
                    rb = _resolve_node(op_data["requestBody"], openapi_doc)
                    if not isinstance(rb, dict):
                        msg = f"requestBody for {op_id!r} must resolve to an object"
                        raise ValueError(msg)
                    resolved_req_body = rb
                    content = rb.get("content", {})
                    if isinstance(content, dict) and "application/json" in content:
                        json_content = content["application/json"]
                        if isinstance(json_content, dict) and "schema" in json_content:
                            body_schema = json_content["schema"]
                            if isinstance(body_schema, dict) and "properties" in body_schema:
                                body_props = body_schema["properties"]
                                if not isinstance(body_props, dict):
                                    msg = f"requestBody properties for {op_id!r} must be an object"
                                    raise ValueError(msg)
                                for body_key, body_val in body_props.items():
                                    if body_key in props:
                                        msg = (
                                            f"Ambiguous collision between parameter and requestBody "
                                            f"property {body_key!r} in {op_id!r}"
                                        )
                                        raise ValueError(msg)
                                    props[body_key] = body_val
                                body_required = body_schema.get("required", [])
                                if isinstance(body_required, list):
                                    for req_field in body_required:
                                        if isinstance(req_field, str) and req_field not in required_set:
                                            required_set.add(req_field)
                                            required_fields.append(req_field)

                input_schema: dict[str, Any] = {
                    "type": "object",
                    "properties": props,
                }
                if required_fields:
                    input_schema["required"] = required_fields

                spec = ORDSEndpointSpec(
                    module_name=module_name,
                    uri_template=path_template,
                    method=method_name.upper(),
                    operation_id=op_id,
                    description=str(op_data.get("summary") or op_data.get("description") or ""),
                    parameters=resolved_req_body,
                    input_schema=input_schema,
                    query_params=tuple(query_param_names),
                )
                discovered.append(spec)

        self._endpoints.extend(discovered)
        return discovered

    def to_mcp_tools(self, transport: ORDSTransportProtocol | None = None) -> list[Tool]:
        """Convert registered ORDS endpoints and Duality Views into executable MCP tools."""
        resolved_transport = transport if transport is not None else self._get_default_transport()
        synthesizer = ORDSMCPSynthesizer(self, transport=resolved_transport)
        return synthesizer.build_tools()

    def to_mcp_resources(self, transport: ORDSTransportProtocol | None = None) -> list[ResourceEntry]:
        """Convert registered Duality Views into static MCP ResourceEntry descriptors."""
        resolved_transport = transport if transport is not None else self._get_default_transport()
        synthesizer = ORDSMCPSynthesizer(self, transport=resolved_transport)
        return synthesizer.build_resources()

    def to_a2a_skills(self) -> list[AgentSkill]:
        """Convert registered ORDS endpoints and Duality Views into A2A agent skills."""
        skills: list[AgentSkill] = [
            AgentSkill(
                id=ep.operation_id,
                name=ep.operation_id,
                description=ep.description or f"ORDS {ep.method} {ep.uri_template}",
                tags=("oracle", "ords", ep.module_name),
            )
            for ep in self._endpoints
        ]
        skills.extend(
            AgentSkill(
                id=f"duality_{dv.view_name.lower()}",
                name=dv.view_name,
                description=f"Duality view over {dv.root_table}",
                tags=("oracle", "26ai", "duality-view"),
            )
            for dv in self._duality_views
        )
        return skills
