"""OpenAPI 3.1.0 specification generator with Litestar v2 and v3 parameter marker support."""

import copy
import re
from collections.abc import Iterable, Mapping, Sequence
from typing import Any

from vertebra.build.codegen._emitter import SchemaEmitter
from vertebra.build.codegen._ir import (
    AnnotatedType,
    ArrayType,
    GenericType,
    LiteralType,
    NamedTypeRef,
    ObjectType,
    PrimitiveType,
    StreamType,
    TupleType,
    TypeNode,
    UnionType,
)
from vertebra.build.codegen._json_schema import resolve_parameter_node
from vertebra.build.codegen.metadata import RouteMetadata, visible_parameters
from vertebra.utils.humanize import titleize
from vertebra.utils.serializers import encode_json

__all__ = ("OpenAPIGenerator",)

_BRACE_PARAM_RE = re.compile(r"\{(?:\*)?([^}:/]+)(?::[^}]+)?\}")
_ANGLE_PARAM_RE = re.compile(r"<(?:[^:<>]+:)?([^<>]+)>")
_COLON_PARAM_RE = re.compile(r"(^|/)(:)([A-Za-z_][A-Za-z0-9_]*)")
_SCHEMA_REF_PREFIX = f"{chr(35)}/components/schemas/"
_DECIMAL_PATTERN = r"^[+-]?(?:\d+(?:\.\d+)?|\.\d+)(?:[eE][+-]?\d+)?$"


class OpenAPIGenerator(SchemaEmitter):
    """Generate OpenAPI 3.1.0 specifications from collected RouteMetadata."""

    __slots__ = ()

    def generate(
        self,
        routes: Iterable[RouteMetadata],
        *,
        title: str = "Vertebra API",
        version: str = "1.0.0",
        document: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Build an OpenAPI 3.1.0 dictionary from the given routes."""
        doc_extras = _extract_document_extras(document)
        visible_routes = [route for route in routes if route.include_in_schema and route.protocol != "websocket"]
        route_list = self._collect_route_objects(visible_routes)

        paths: dict[str, dict[str, Any]] = {}
        seen_operation_ids: set[str] = set()
        for route in sorted(route_list, key=lambda r: (self._normalize_path(r.path), r.method, r.handler_name)):
            norm_path = self._normalize_path(route.path)
            method_key = route.method.lower()
            path_item = paths.setdefault(norm_path, {})
            if method_key in path_item:
                msg = f"Duplicate OpenAPI operation for {route.method.upper()} {norm_path!r}"
                raise ValueError(msg)
            if route.operation_id in seen_operation_ids:
                msg = f"Duplicate OpenAPI operationId {route.operation_id!r}"
                raise ValueError(msg)
            seen_operation_ids.add(route.operation_id)
            path_item[method_key] = self._build_operation(route)

        schemas: dict[str, Any] = {}
        for name in sorted(self._declared):
            schemas[name] = self._type_to_schema(self._declared[name], in_component=True)

        components: dict[str, Any] = {"schemas": schemas}
        if "securitySchemes" in doc_extras:
            components["securitySchemes"] = doc_extras["securitySchemes"]

        spec: dict[str, Any] = {
            "openapi": "3.1.0",
            "info": {"title": title, "version": version},
            "paths": paths,
            "components": components,
        }
        for key in ("servers", "security", "tags", "webhooks"):
            if key in doc_extras:
                spec[key] = doc_extras[key]
        return spec

    def generate_json(
        self,
        routes: Iterable[RouteMetadata],
        *,
        title: str = "Vertebra API",
        version: str = "1.0.0",
        document: dict[str, Any] | None = None,
    ) -> str:
        """Render the OpenAPI 3.1.0 specification as a JSON string."""
        doc = self.generate(routes, title=title, version=version, document=document)
        return encode_json(doc)

    @staticmethod
    def _normalize_path(path: str) -> str:
        normalized = _BRACE_PARAM_RE.sub(lambda m: "{" + m.group(1) + "}", path)
        normalized = _ANGLE_PARAM_RE.sub(lambda m: "{" + m.group(1) + "}", normalized)
        return _COLON_PARAM_RE.sub(lambda m: f"{m.group(1)}{{{m.group(3)}}}", normalized)

    def _build_operation(self, route: RouteMetadata) -> dict[str, Any]:
        parameters: list[dict[str, Any]] = []
        request_body_content: dict[str, Any] = {}
        request_body_required = False

        for res in visible_parameters(route):
            schema = self._apply_constraints(self._type_to_schema(res.base_type), res.constraints)
            if res.location == "body":
                media = res.media_type or "application/json"
                request_body_content[media] = {"schema": schema}
                if res.required:
                    request_body_required = True
            else:
                is_required = True if res.location == "path" else res.required
                parameters.append(
                    {
                        "name": res.external_name,
                        "in": res.location,
                        "required": is_required,
                        "schema": schema,
                    }
                )

        responses: dict[str, Any] = {
            "200": {
                "description": "Successful response",
                "content": {
                    "application/json": {
                        "schema": self._type_to_schema(route.return_type),
                    }
                },
            }
        }
        operation: dict[str, Any] = {
            "operationId": route.operation_id,
            "summary": titleize(route.handler_name),
            "parameters": parameters,
            "responses": responses,
        }
        if request_body_content:
            operation["requestBody"] = {
                "required": request_body_required,
                "content": request_body_content,
            }

        handler_meta = _extract_handler_openapi(route.handler_fn, route.operation_id)
        if "description" in handler_meta:
            operation["description"] = handler_meta["description"]
        if "deprecated" in handler_meta:
            operation["deprecated"] = handler_meta["deprecated"]
        if "tags" in handler_meta:
            operation["tags"] = handler_meta["tags"]
        if "security" in handler_meta:
            operation["security"] = handler_meta["security"]
        if "responses" in handler_meta:
            responses.update(handler_meta["responses"])
        return operation

    def _type_to_schema(self, node: TypeNode, *, in_component: bool = False) -> dict[str, Any]:
        if isinstance(node, AnnotatedType):
            res = resolve_parameter_node("_", node)
            return self._apply_constraints(
                self._type_to_schema(res.base_type, in_component=in_component),
                res.constraints,
            )

        if isinstance(node, PrimitiveType):
            return self._primitive_schema(node)

        if isinstance(node, ArrayType):
            return {"type": "array", "items": self._type_to_schema(node.item)}

        if isinstance(node, StreamType):
            return {"type": "array", "items": self._type_to_schema(node.item)}

        if isinstance(node, TupleType):
            return {
                "type": "array",
                "prefixItems": [self._type_to_schema(i) for i in node.items],
                "minItems": len(node.items),
                "maxItems": len(node.items),
            }

        if isinstance(node, UnionType):
            return {"anyOf": [self._type_to_schema(v) for v in node.variants]}

        if isinstance(node, LiteralType):
            return {"const": node.value}

        if isinstance(node, GenericType):
            if node.name in {"Set", "ReadonlySet"} and node.params:
                return {"type": "array", "items": self._type_to_schema(node.params[0]), "uniqueItems": True}
            if node.name == "Record" and len(node.params) == 2:
                return {"type": "object", "additionalProperties": self._type_to_schema(node.params[1])}

        if isinstance(node, NamedTypeRef):
            return {"$ref": f"{_SCHEMA_REF_PREFIX}{node.name}"}

        if isinstance(node, ObjectType):
            if node.name and not in_component:
                return {"$ref": f"{_SCHEMA_REF_PREFIX}{node.name}"}
            properties: dict[str, Any] = {}
            for field_name, field_type in node.fields.items():
                f_res = resolve_parameter_node(field_name, field_type)
                f_schema = self._apply_constraints(
                    self._type_to_schema(f_res.base_type),
                    f_res.constraints,
                )
                if field_name in node.defaults and "default" not in f_schema:
                    f_schema["default"] = copy.deepcopy(node.defaults[field_name])
                properties[field_name] = f_schema
            required_fields = sorted(set(node.fields) - set(node.optional_fields))
            doc: dict[str, Any] = {"type": "object", "properties": properties}
            if required_fields:
                doc["required"] = required_fields
            if node.closed:
                doc["additionalProperties"] = False
            return doc

        return {}

    @staticmethod
    def _primitive_schema(node: PrimitiveType) -> dict[str, Any]:
        if node.kind == "number" and node.format == "integer":
            return {"type": "integer"}
        if node.kind == "string" and node.format == "decimal":
            return {"type": "string", "format": "decimal", "pattern": _DECIMAL_PATTERN}
        if node.kind == "string" and node.format:
            return {"type": "string", "format": node.format}
        mapping = {
            "string": {"type": "string"},
            "number": {"type": "number"},
            "boolean": {"type": "boolean"},
            "null": {"type": "null"},
            "Uint8Array": {"type": "string", "format": "binary"},
        }
        return mapping.get(node.kind, {})

    @staticmethod
    def _apply_constraints(
        schema: dict[str, Any],
        constraints: Sequence[tuple[str, object]],
    ) -> dict[str, Any]:
        result = dict(schema)
        for key, value in constraints:
            if key == "ge":
                result["minimum"] = value
            elif key == "gt":
                result["exclusiveMinimum"] = value
            elif key == "le":
                result["maximum"] = value
            elif key == "lt":
                result["exclusiveMaximum"] = value
            elif key == "multiple_of":
                result["multipleOf"] = value
            elif key == "min_length":
                result["minLength"] = value
            elif key == "max_length":
                result["maxLength"] = value
            elif key == "min_items":
                result["minItems"] = value
            elif key == "max_items":
                result["maxItems"] = value
            elif key == "unique_items" and value is True:
                result["uniqueItems"] = True
            elif key == "pattern":
                result["pattern"] = value
            elif key == "default":
                result["default"] = copy.deepcopy(value)
        return result


def _extract_document_extras(document: object) -> dict[str, Any]:
    """Validate and deep-copy supported OpenAPI document-level sections without mutating input."""
    if document is None:
        return {}
    if not isinstance(document, Mapping):
        raise ValueError("OpenAPI document must be a mapping")
    extras: dict[str, Any] = {}
    for list_key in ("servers", "security", "tags"):
        if list_key in document and document[list_key] is not None:
            raw = document[list_key]
            if not isinstance(raw, list):
                msg = f"OpenAPI document.{list_key} must be a list"
                raise ValueError(msg)
            extras[list_key] = copy.deepcopy(raw)
    if "webhooks" in document and document["webhooks"] is not None:
        raw_webhooks = document["webhooks"]
        if not isinstance(raw_webhooks, Mapping):
            raise ValueError("OpenAPI document.webhooks must be a mapping")
        extras["webhooks"] = copy.deepcopy(dict(raw_webhooks))
    if "components" in document and document["components"] is not None:
        raw_components = document["components"]
        if not isinstance(raw_components, Mapping):
            raise ValueError("OpenAPI document.components must be a mapping")
        if "securitySchemes" in raw_components and raw_components["securitySchemes"] is not None:
            raw_schemes = raw_components["securitySchemes"]
            if not isinstance(raw_schemes, Mapping):
                raise ValueError("OpenAPI document.components.securitySchemes must be a mapping")
            extras["securitySchemes"] = copy.deepcopy(dict(raw_schemes))
    return extras


def _extract_handler_openapi(handler: Any, operation_id: str) -> dict[str, Any]:
    """Read and validate optional ``handler.__openapi__`` metadata mapping."""
    raw = getattr(handler, "__openapi__", None)
    if raw is None:
        return {}
    if not isinstance(raw, Mapping):
        msg = f"Handler __openapi__ on {operation_id!r} must be a mapping"
        raise ValueError(msg)
    result: dict[str, Any] = {}
    if "description" in raw and raw["description"] is not None:
        if not isinstance(raw["description"], str):
            msg = f"Handler __openapi__.description on {operation_id!r} must be a string"
            raise ValueError(msg)
        result["description"] = raw["description"]
    if "deprecated" in raw and raw["deprecated"] is not None:
        if not isinstance(raw["deprecated"], bool):
            msg = f"Handler __openapi__.deprecated on {operation_id!r} must be a boolean"
            raise ValueError(msg)
        result["deprecated"] = raw["deprecated"]
    if "tags" in raw and raw["tags"] is not None:
        raw_tags = raw["tags"]
        if not isinstance(raw_tags, list) or not all(isinstance(tag, str) for tag in raw_tags):
            msg = f"Handler __openapi__.tags on {operation_id!r} must be a list of strings"
            raise ValueError(msg)
        result["tags"] = list(raw_tags)
    if "security" in raw and raw["security"] is not None:
        raw_sec = raw["security"]
        if not isinstance(raw_sec, list) or not all(isinstance(item, Mapping) for item in raw_sec):
            msg = f"Handler __openapi__.security on {operation_id!r} must be a list of mappings"
            raise ValueError(msg)
        result["security"] = copy.deepcopy(raw_sec)
    if "responses" in raw and raw["responses"] is not None:
        raw_resps = raw["responses"]
        if not isinstance(raw_resps, Mapping):
            msg = f"Handler __openapi__.responses on {operation_id!r} must be a mapping"
            raise ValueError(msg)
        normalized_resps: dict[str, Any] = {}
        for code, resp_obj in raw_resps.items():
            if not isinstance(resp_obj, Mapping):
                msg = f"Handler __openapi__.responses[{code!r}] on {operation_id!r} must be a mapping"
                raise ValueError(msg)
            normalized_resps[str(code)] = copy.deepcopy(dict(resp_obj))
        result["responses"] = normalized_resps
    return result
