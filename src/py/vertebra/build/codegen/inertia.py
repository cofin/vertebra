"""Inertia.js page metadata extraction and TypeScript page-prop codegen."""

import types
import typing
from collections.abc import Mapping, Sequence
from typing import Any, Literal

import msgspec

from vertebra.build.codegen._emitter import allocate_safe_ts_identifier
from vertebra.build.codegen._extractor import TypeExtractor
from vertebra.build.codegen._ir import (
    AnnotatedType,
    ArrayType,
    GenericType,
    LiteralType,
    NamedTypeRef,
    ObjectType,
    PrimitiveType,
    RawType,
    StreamType,
    TupleType,
    TypeNode,
    UnionType,
    UnknownType,
)
from vertebra.build.codegen.metadata import (
    RouteCollector,
    RouteMetadata,
    _extract_opt_component,
    _extract_opt_route_name,
    _is_type_gen_disabled,
    _matches_route_patterns,
)
from vertebra.framework.frontend.inertia import InertiaConfig, InertiaPlugin, InertiaResponse
from vertebra.utils.serializers import encode_json

__all__ = (
    "InertiaPageMetadata",
    "extract_inertia_pages",
    "generate_inertia_pages_json",
    "render_inertia_dts",
    "render_page_props_ts",
)


class InertiaPageMetadata(msgspec.Struct, frozen=True, gc=False):
    """Codegen metadata describing a single Inertia page component route."""

    component: str
    """Frontend page component identifier declared via ``opt['component']`` or ``opt['page']``."""
    route_path: str
    """URL path template registered for the Inertia page handler."""
    props_type: str
    """TypeScript type expression representing the handler's page props payload."""
    handler_name: str
    """Python function or method name of the route handler."""
    wrap_with_content: bool = False
    """Whether non-object return values are wrapped under a ``content`` prop key."""
    method: str = "GET"
    """HTTP method registered for the Inertia page handler."""
    named_types: tuple[tuple[str, str], ...] = ()
    """Named recursive TypeScript type declarations referenced by ``props_type``."""


def extract_inertia_pages(
    app: Any,
    *,
    only_routes: Sequence[str] = (),
    exclude_routes: Sequence[str] = (),
    fallback_type: Literal["unknown", "any"] = "unknown",
) -> list[InertiaPageMetadata]:
    """Discover Inertia page routes on ``app`` and extract their TypeScript prop types."""
    if isinstance(app, Sequence) and not isinstance(app, (str, bytes)):
        route_items = [item for item in app if isinstance(item, RouteMetadata)]
        return _extract_pages_from_routes(
            route_items,
            only_routes=only_routes,
            exclude_routes=exclude_routes,
            fallback_type=fallback_type,
        )
    extractor = TypeExtractor()
    candidates = _discover_app_inertia_candidates(app)
    by_triple: dict[tuple[str, str, str], InertiaPageMetadata] = {}

    for method, path, opt, explicit_name, handler, include_in_schema in candidates:
        if not include_in_schema or _is_type_gen_disabled(opt) or _is_schema_excluded(opt):
            continue
        component = _extract_opt_component(opt)
        if component is None:
            continue
        op_id = _extract_opt_route_name(opt) or explicit_name or RouteCollector._operation_id(method, path)
        if only_routes and not _matches_route_patterns((op_id, path, component), only_routes):
            continue
        if exclude_routes and _matches_route_patterns((op_id, path, component), exclude_routes):
            continue

        props_type, wrap_with_content, named_types = _extract_handler_props_type(
            handler,
            extractor=extractor,
            fallback_type=fallback_type,
        )
        handler_name = getattr(handler, "__name__", getattr(handler, "__qualname__", "handler"))
        method_up = method.upper()
        metadata = InertiaPageMetadata(
            component=component,
            route_path=path,
            props_type=props_type,
            handler_name=handler_name,
            wrap_with_content=wrap_with_content,
            method=method_up,
            named_types=named_types,
        )
        triple = (component, method_up, path)
        by_triple.setdefault(triple, metadata)

    return sorted(by_triple.values(), key=_page_sort_key)


def generate_inertia_pages_json(
    app: Any,
    *,
    only_routes: Sequence[str] = (),
    exclude_routes: Sequence[str] = (),
    fallback_type: Literal["unknown", "any"] = "unknown",
) -> dict[str, Any]:
    """Generate a deterministic JSON-serializable manifest of Inertia pages and shared props."""
    pages = extract_inertia_pages(
        app,
        only_routes=only_routes,
        exclude_routes=exclude_routes,
        fallback_type=fallback_type,
    )
    shared_props = _extract_shared_props_from_app(app, fallback_type=fallback_type)
    return _build_inertia_pages_payload(pages, shared_props)


def render_page_props_ts(
    pages: Sequence[InertiaPageMetadata],
    *,
    shared_props: Mapping[str, tuple[str, bool]] | None = None,
    include_default_auth: bool = True,
    include_default_flash: bool = True,
) -> str:
    """Render TypeScript definitions for Inertia ``SharedProps``, ``PagePropsMap``, and ``PageProps<T>``."""
    custom_props = dict(shared_props) if shared_props is not None else {}
    lines: list[str] = [
        "// Auto-generated Inertia page props types",
        "export type FlashMessages = Record<string, string[]>;",
        "",
    ]

    if include_default_auth:
        lines.extend(
            [
                "export interface User {",
                "  readonly id: string | number;",
                "  readonly email?: string;",
                "  readonly name?: string;",
                "  readonly [key: string]: unknown;",
                "}",
                "",
                "export interface AuthData {",
                "  readonly user: User | null;",
                "}",
                "",
            ]
        )

    shared_fields: dict[str, tuple[str, bool]] = {
        "errors": ("Record<string, string>", False),
    }
    if include_default_flash:
        shared_fields["flash"] = ("FlashMessages", True)
    if include_default_auth:
        shared_fields["auth"] = ("AuthData", True)
    shared_fields["csrf_token"] = ("string", True)
    for prop_name in sorted(custom_props):
        shared_fields[prop_name] = custom_props[prop_name]

    lines.append("export interface SharedProps {")
    for prop_name in sorted(shared_fields):
        ts_type, is_optional = shared_fields[prop_name]
        key = prop_name if prop_name.isidentifier() else encode_json(prop_name)
        opt_mark = "?" if is_optional else ""
        lines.append(f"  readonly {key}{opt_mark}: {ts_type};")
    lines.append("  readonly [key: string]: unknown;")
    lines.append("}")
    lines.append("")

    named_decls: dict[str, str] = {}
    for page in sorted(pages, key=_page_sort_key):
        for type_name, type_body in page.named_types:
            named_decls.setdefault(type_name, type_body)
    if named_decls:
        lines.extend(f"export type {type_name} = {named_decls[type_name]};" for type_name in sorted(named_decls))
        lines.append("")

    grouped_pages: dict[str, list[InertiaPageMetadata]] = {}
    for page in sorted(pages, key=_page_sort_key):
        grouped_pages.setdefault(page.component, []).append(page)

    if grouped_pages:
        lines.append("export interface PagePropsMap {")
        for component in sorted(grouped_pages):
            key = encode_json(component)
            shapes: list[str] = []
            for page in grouped_pages[component]:
                rendered = f"{{ readonly content: {page.props_type} }}" if page.wrap_with_content else page.props_type
                if rendered not in shapes:
                    shapes.append(rendered)
            lines.append(f"  {key}: {' | '.join(shapes)};")
        lines.append("}")
    else:
        lines.append("export interface PagePropsMap {}")

    lines.extend(
        [
            "",
            "export type PageName = keyof PagePropsMap;",
            "",
            "export type PageProps<T extends PageName> = PagePropsMap[T] & SharedProps;",
            "",
        ]
    )
    return "\n".join(lines)


def render_inertia_dts() -> str:
    """Render the ``@inertiajs/core`` module augmentation binding ``SharedProps`` and ``FlashMessages``."""
    return '// Auto-generated Inertia.js module augmentation\nimport type { FlashMessages, SharedProps } from "./page-props";\n\ndeclare module "@inertiajs/core" {\n  interface InertiaConfig {\n    sharedPageProps: SharedProps;\n    flashDataType: FlashMessages;\n  }\n}\n'


def _page_sort_key(page: InertiaPageMetadata) -> tuple[str, int, str, str]:
    """Deterministic sort key: component, GET first, then route path, then HTTP method."""
    method_up = page.method.upper()
    return (page.component, 0 if method_up == "GET" else 1, page.route_path, method_up)


def _is_schema_excluded(opt: Any) -> bool:
    """Return True when route options explicitly exclude the route from schema/codegen."""
    return isinstance(opt, Mapping) and bool(opt.get("exclude_from_schema"))


def _discover_app_inertia_candidates(app: Any) -> list[tuple[str, str, Any, str | None, Any, bool]]:
    """Collect ``(method, path, opt, explicit_name, handler, include_in_schema)`` tuples from Vertebra or Litestar apps."""
    if app is None:
        return []
    candidates: list[tuple[str, str, Any, str | None, Any, bool]] = []
    routes = getattr(app, "routes", ()) or ()
    for route in routes:
        handler_map = getattr(route, "route_handler_map", None)
        if isinstance(handler_map, dict):
            route_path = getattr(route, "path", "/")
            for method_key, handler_obj in handler_map.items():
                method_str = str(getattr(method_key, "value", method_key)).upper()
                if method_str in {"HEAD", "OPTIONS", "WEBSOCKET", "WS"}:
                    continue
                fn = getattr(handler_obj, "fn", handler_obj)
                opt = getattr(handler_obj, "opt", None)
                explicit_name = getattr(handler_obj, "name", None)
                include_in_schema = bool(getattr(handler_obj, "include_in_schema", True))
                candidates.append((method_str, route_path, opt, explicit_name, fn, include_in_schema))
            continue

        method_raw = getattr(route, "method", None)
        handler = getattr(route, "handler", None)
        path = getattr(route, "path", None)
        if not isinstance(method_raw, str) or handler is None or not isinstance(path, str):
            continue
        method_up = method_raw.upper()
        if method_up in {"HEAD", "OPTIONS", "WEBSOCKET", "WS"}:
            continue
        opt = getattr(route, "opt", None)
        explicit_name = getattr(route, "name", None)
        include_in_schema = bool(getattr(route, "include_in_schema", True))
        candidates.append((method_up, path, opt, explicit_name, handler, include_in_schema))
    return candidates


def _extract_pages_from_routes(
    routes: Sequence[RouteMetadata],
    *,
    only_routes: Sequence[str] = (),
    exclude_routes: Sequence[str] = (),
    fallback_type: Literal["unknown", "any"] = "unknown",
) -> list[InertiaPageMetadata]:
    """Derive InertiaPageMetadata entries from already-collected RouteMetadata."""
    by_triple: dict[tuple[str, str, str], InertiaPageMetadata] = {}
    for route in routes:
        if route.protocol != "http" or not route.component or not route.include_in_schema:
            continue
        if only_routes and not _matches_route_patterns((route.operation_id, route.path, route.component), only_routes):
            continue
        if exclude_routes and _matches_route_patterns(
            (route.operation_id, route.path, route.component), exclude_routes
        ):
            continue
        props_type, wrap_with_content, named_types = _type_node_to_props_type(
            route.return_type,
            fallback_type=fallback_type,
        )
        method_up = route.method.upper()
        metadata = InertiaPageMetadata(
            component=route.component,
            route_path=route.path,
            props_type=props_type,
            handler_name=route.handler_name,
            wrap_with_content=wrap_with_content,
            method=method_up,
            named_types=named_types,
        )
        triple = (route.component, method_up, route.path)
        by_triple.setdefault(triple, metadata)
    return sorted(by_triple.values(), key=_page_sort_key)


def _extract_handler_props_type(
    handler: Any,
    *,
    extractor: TypeExtractor,
    fallback_type: Literal["unknown", "any"],
) -> tuple[str, bool, tuple[tuple[str, str], ...]]:
    """Extract ``(ts_props_type, wrap_with_content, named_types)`` from a route handler's return annotation."""
    _, return_node = extractor.extract(handler)
    return _type_node_to_props_type(return_node, fallback_type=fallback_type)


def _collect_recursive_object_map(node: TypeNode) -> tuple[dict[str, ObjectType], set[str]]:
    """Collect named ``ObjectType`` definitions and names referenced via ``NamedTypeRef``."""
    objects: dict[str, ObjectType] = {}
    ref_names: set[str] = set()

    def _walk(cur: TypeNode) -> None:
        if isinstance(cur, ObjectType) and cur.name:
            objects.setdefault(cur.name, cur)
        elif isinstance(cur, NamedTypeRef) and cur.name:
            ref_names.add(cur.name)
        for child in cur.iter_children():
            _walk(child)

    _walk(node)
    return objects, ref_names


def _type_node_to_props_type(
    node: TypeNode,
    *,
    fallback_type: Literal["unknown", "any"],
) -> tuple[str, bool, tuple[tuple[str, str], ...]]:
    """Convert a return ``TypeNode`` into ``(ts_type, wrap_with_content, named_types)``."""
    unwrapped = _unwrap_annotated(node)
    if isinstance(unwrapped, UnknownType):
        return f"Record<string, {fallback_type}>", False, ()
    if isinstance(unwrapped, PrimitiveType) and unwrapped.kind == "null":
        return "Record<string, never>", False, ()

    objects, ref_names = _collect_recursive_object_map(unwrapped)
    recursive_names = {name for name in ref_names if name in objects}
    reserved: set[str] = {"FlashMessages", "User", "AuthData", "SharedProps", "PagePropsMap", "PageName", "PageProps"}
    ts_name_map: dict[str, str] = {}
    for name in sorted(recursive_names):
        ts_name_map[name] = allocate_safe_ts_identifier(name, reserved)

    named_decls: list[tuple[str, str]] = []
    for orig_name in sorted(recursive_names):
        ts_name = ts_name_map[orig_name]
        body = _render_object_body(objects[orig_name], fallback_type=fallback_type, recursive_map=ts_name_map)
        named_decls.append((ts_name, body))

    if isinstance(unwrapped, ObjectType):
        if unwrapped.name == InertiaResponse.__name__:
            return f"Record<string, {fallback_type}>", False, ()
        rendered = _render_inline_ts(unwrapped, fallback_type=fallback_type, recursive_map=ts_name_map)
        return rendered, False, tuple(named_decls)
    if isinstance(unwrapped, GenericType) and unwrapped.name == "Record":
        rendered = _render_inline_ts(unwrapped, fallback_type=fallback_type, recursive_map=ts_name_map)
        return rendered, False, tuple(named_decls)
    rendered = _render_inline_ts(unwrapped, fallback_type=fallback_type, recursive_map=ts_name_map)
    return rendered, True, tuple(named_decls)


def _render_object_body(
    node: ObjectType,
    *,
    fallback_type: Literal["unknown", "any"],
    recursive_map: Mapping[str, str],
) -> str:
    """Render the TypeScript object literal body of an ``ObjectType``."""
    if not node.fields:
        return "Record<string, never>"
    parts = ["{"]
    for field_name in sorted(node.fields):
        field_type = node.fields[field_name]
        optional = "?" if field_name in node.optional_fields else ""
        key = field_name if field_name.isidentifier() else encode_json(field_name)
        rendered_field = _render_inline_ts(field_type, fallback_type=fallback_type, recursive_map=recursive_map)
        parts.append(f"readonly {key}{optional}: {rendered_field};")
    parts.append("}")
    return " ".join(parts)


def _render_inline_ts(
    node: TypeNode,
    *,
    fallback_type: Literal["unknown", "any"],
    recursive_map: Mapping[str, str] | None = None,
) -> str:
    """Render a TypeScript type string preserving named recursive references."""
    rec_map: Mapping[str, str] = recursive_map if recursive_map is not None else {}
    if isinstance(node, AnnotatedType):
        return _render_inline_ts(node.base, fallback_type=fallback_type, recursive_map=rec_map)
    if isinstance(node, UnknownType):
        return fallback_type
    if isinstance(node, NamedTypeRef):
        return rec_map.get(node.name, fallback_type)
    if isinstance(node, PrimitiveType):
        return node.kind
    if isinstance(node, LiteralType):
        return node.to_typescript()
    if isinstance(node, RawType):
        return node.typescript
    if isinstance(node, ArrayType):
        item_ts = _render_inline_ts(node.item, fallback_type=fallback_type, recursive_map=rec_map)
        if " | " in item_ts:
            return f"({item_ts})[]"
        return f"{item_ts}[]"
    if isinstance(node, TupleType):
        rendered = ", ".join(
            _render_inline_ts(item, fallback_type=fallback_type, recursive_map=rec_map) for item in node.items
        )
        return f"[{rendered}]"
    if isinstance(node, UnionType):
        return " | ".join(
            _render_inline_ts(variant, fallback_type=fallback_type, recursive_map=rec_map) for variant in node.variants
        )
    if isinstance(node, GenericType):
        rendered = ", ".join(
            _render_inline_ts(param, fallback_type=fallback_type, recursive_map=rec_map) for param in node.params
        )
        return f"{node.name}<{rendered}>"
    if isinstance(node, StreamType):
        return f"AsyncIterable<{_render_inline_ts(node.item, fallback_type=fallback_type, recursive_map=rec_map)}>"
    if isinstance(node, ObjectType):
        if node.name and node.name in rec_map:
            return rec_map[node.name]
        return _render_object_body(node, fallback_type=fallback_type, recursive_map=rec_map)
    return fallback_type


def _unwrap_annotated(node: TypeNode) -> TypeNode:
    """Strip outer ``AnnotatedType`` wrappers from ``node``."""
    cursor = node
    while isinstance(cursor, AnnotatedType):
        cursor = cursor.base
    return cursor


def _resolve_inertia_config(app: Any) -> InertiaConfig | None:
    """Locate an active ``InertiaConfig`` attached to ``app`` state or plugins."""
    if app is None:
        return None
    state = getattr(app, "state", None)
    if isinstance(state, Mapping) or (state is not None and hasattr(state, "get")):
        cfg = state.get("inertia_config")
        if isinstance(cfg, InertiaConfig):
            return cfg
        plugin = state.get("inertia_plugin")
        if isinstance(plugin, InertiaPlugin):
            return plugin.config
        plugin_cfg = getattr(plugin, "config", None)
        if isinstance(plugin_cfg, InertiaConfig):
            return plugin_cfg

    plugins = getattr(app, "plugins", None)
    if plugins is not None:
        get_fn = getattr(plugins, "get", None)
        if callable(get_fn):
            found = get_fn(InertiaPlugin)
            if isinstance(found, InertiaPlugin):
                return found.config
        raw_plugins = getattr(plugins, "plugins", plugins)
        if isinstance(raw_plugins, (list, tuple, set)):
            for item in raw_plugins:
                if isinstance(item, InertiaPlugin):
                    return item.config
                item_cfg = getattr(item, "config", None)
                if isinstance(item_cfg, InertiaConfig):
                    return item_cfg
    return None


def _extract_shared_props_from_app(
    app: Any,
    *,
    fallback_type: Literal["unknown", "any"] = "unknown",
) -> dict[str, tuple[str, bool]]:
    """Resolve Inertia shared prop types from ``InertiaConfig`` on ``app``."""
    config = _resolve_inertia_config(app)
    if config is None:
        return {}
    extractor = TypeExtractor()
    resolved: dict[str, tuple[str, bool]] = {}

    for key in sorted(config.static_props):
        value = config.static_props[key]
        resolved[key] = (_infer_value_ts_type(value, extractor=extractor, fallback_type=fallback_type), False)

    for key in sorted(config.extra_session_page_props):
        resolved.setdefault(key, (fallback_type, True))

    for key in sorted(config.shared_page_prop_types):
        annotation = config.shared_page_prop_types[key]
        node = extractor.from_hint(annotation)
        ts_type = _render_inline_ts(node, fallback_type=fallback_type)
        is_optional = _annotation_allows_none(annotation)
        resolved[key] = (ts_type, is_optional)

    return resolved


def _build_inertia_pages_payload(
    pages: Sequence[InertiaPageMetadata],
    shared_props: Mapping[str, tuple[str, bool]],
) -> dict[str, Any]:
    """Assemble the deterministic sorted JSON dictionary for ``inertia-pages.json``."""
    sorted_pages = sorted(pages, key=_page_sort_key)
    pages_map: dict[str, dict[str, Any]] = {}
    route_entries: list[dict[str, Any]] = []
    for page in sorted_pages:
        entry: dict[str, Any] = {
            "component": page.component,
            "handler": page.handler_name,
            "method": page.method.upper(),
            "propsType": page.props_type,
            "route": page.route_path,
            "wrapWithContent": page.wrap_with_content,
        }
        route_entries.append(entry)
        existing = pages_map.get(page.component)
        if existing is None:
            pages_map[page.component] = {
                **entry,
                "routes": [entry],
            }
        else:
            existing["routes"].append(entry)
    shared_map: dict[str, dict[str, Any]] = {}
    for prop_name in sorted(shared_props):
        ts_type, is_optional = shared_props[prop_name]
        shared_map[prop_name] = {
            "optional": is_optional,
            "type": ts_type,
        }
    return {
        "pages": pages_map,
        "routes": route_entries,
        "sharedProps": shared_map,
    }


def _infer_value_ts_type(
    value: Any,
    *,
    extractor: TypeExtractor,
    fallback_type: Literal["unknown", "any"],
) -> str:
    """Infer a TypeScript type expression from a static Python runtime value."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, (int, float)):
        return "number"
    if isinstance(value, str):
        return "string"
    if isinstance(value, list):
        if not value:
            return f"{fallback_type}[]"
        elem_types = sorted(
            {_infer_value_ts_type(item, extractor=extractor, fallback_type=fallback_type) for item in value}
        )
        joined = " | ".join(elem_types)
        return f"({joined})[]" if len(elem_types) > 1 else f"{joined}[]"
    if isinstance(value, Mapping):
        if not value:
            return f"Record<string, {fallback_type}>"
        parts = ["{"]
        for k in sorted(value, key=str):
            k_str = str(k)
            key_repr = k_str if k_str.isidentifier() else encode_json(k_str)
            val_ts = _infer_value_ts_type(value[k], extractor=extractor, fallback_type=fallback_type)
            parts.append(f"readonly {key_repr}: {val_ts};")
        parts.append("}")
        return " ".join(parts)
    node = extractor.from_hint(type(value))
    return _render_inline_ts(node, fallback_type=fallback_type)


def _annotation_allows_none(annotation: Any) -> bool:
    """Return True when a Python type annotation is None or a union containing NoneType."""
    if annotation is None or annotation is type(None):
        return True
    origin = typing.get_origin(annotation)
    if origin is typing.Annotated:
        args = typing.get_args(annotation)
        return _annotation_allows_none(args[0]) if args else False
    if origin is typing.Union or origin is types.UnionType:
        return any(arg is type(None) for arg in typing.get_args(annotation))
    return False
