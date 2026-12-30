"""Composable catalog transforms for MCP tools, resources, templates, and prompts.

This module provides immutable catalog snapshots and reusable ``ComponentTransform``
implementations: ``ToolTransform`` for renaming, overriding metadata, hiding or
defaulting arguments, mutating/filtering tags, and transforming results;
``NamespaceTransform`` for prefixing names and namespacing resource URIs; and
``ResourcesAsTools`` / ``PromptsAsTools`` for projecting resources and prompts as
callable MCP tools for tool-only clients.
"""

import base64
import functools
import inspect
import re
from collections.abc import Callable, Collection, Mapping, Sequence
from typing import Any, Protocol, runtime_checkable

import msgspec

from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.guards import authorize as authorize_guards
from vertebra.agent.core.schema import (
    SchemaBuilder,
    Tool,
    ToolAnnotations,
    ToolArgumentError,
    ToolSpec,
)
from vertebra.agent.mcp.context import MCPContext
from vertebra.agent.mcp.controllers import coerce_prompt_messages
from vertebra.agent.mcp.models import (
    BlobContent,
    ContentBlock,
    EmbeddedResourceContent,
    PromptEntry,
    PromptMessage,
    ResourceEntry,
    ResourceTemplateEntry,
    TextContent,
)
from vertebra.typing import FrozenBaseStruct
from vertebra.utils.concurrency import run_sync

__all__ = (
    "ComponentCatalog",
    "ComponentTransform",
    "NamespaceTransform",
    "PromptsAsTools",
    "ResourcesAsTools",
    "ToolTransform",
    "coerce_tags",
    "matches_tag_filter",
)

_TEMPLATE_VARIABLE = re.compile(r"\{([a-zA-Z0-9_]+)\}")


def coerce_tags(tags: Collection[str] | None) -> frozenset[str]:
    """Normalize an optional collection of tag strings into a frozen set.

    Raises:
        TypeError: When ``tags`` is a bare ``str`` or ``bytes`` instance.
    """
    if tags is None:
        return frozenset()
    if isinstance(tags, (str, bytes)):
        msg = "tags must be a collection of strings, not a bare str or bytes"
        raise TypeError(msg)
    return frozenset(cleaned for item in tags if (cleaned := str(item).strip()))


def matches_tag_filter(
    item_tags: frozenset[str],
    *,
    include_tags: frozenset[str] | None = None,
    exclude_tags: frozenset[str] = frozenset(),
) -> bool:
    """Return True when ``item_tags`` satisfies ``include_tags`` and ``exclude_tags`` constraints."""
    if exclude_tags and (item_tags & exclude_tags):
        return False
    return include_tags is None or bool(item_tags & include_tags)


class ComponentCatalog(FrozenBaseStruct, frozen=True, kw_only=True):
    """Immutable snapshot of registered MCP tools, resources, templates, prompts, and tags."""

    tools: dict[str, tuple[ToolSpec, Tool]] = msgspec.field(default_factory=dict)
    """Mapping from tool name to ``(ToolSpec, Tool)`` pairs."""
    tool_tags: dict[str, frozenset[str]] = msgspec.field(default_factory=dict)
    """Mapping from tool name to its normalized tag set."""
    resources: dict[str, ResourceEntry] = msgspec.field(default_factory=dict)
    """Mapping from static resource URI to ``ResourceEntry``."""
    resource_tags: dict[str, frozenset[str]] = msgspec.field(default_factory=dict)
    """Mapping from static resource URI to its normalized tag set."""
    resource_templates: dict[str, ResourceTemplateEntry] = msgspec.field(default_factory=dict)
    """Mapping from URI template string to ``ResourceTemplateEntry``."""
    template_tags: dict[str, frozenset[str]] = msgspec.field(default_factory=dict)
    """Mapping from URI template string to its normalized tag set."""
    prompts: dict[str, PromptEntry] = msgspec.field(default_factory=dict)
    """Mapping from prompt name to ``PromptEntry``."""
    prompt_tags: dict[str, frozenset[str]] = msgspec.field(default_factory=dict)
    """Mapping from prompt name to its normalized tag set."""


@runtime_checkable
class ComponentTransform(Protocol):
    """Protocol implemented by reusable MCP catalog transformations."""

    def apply(self, catalog: ComponentCatalog) -> ComponentCatalog:
        """Return a transformed ``ComponentCatalog`` derived from ``catalog``."""
        ...


class ToolTransform:
    """Transform one or more MCP tools: rename, override metadata, hide/default args, filter/edit tags, or wrap results."""

    def __init__(
        self,
        target: str | None = None,
        *,
        rename: str | Callable[[str], str] | None = None,
        title: str | None = None,
        description: str | None = None,
        hide_args: Collection[str] | None = None,
        default_args: Mapping[str, Any] | None = None,
        add_tags: Collection[str] | None = None,
        remove_tags: Collection[str] | None = None,
        include_tags: Collection[str] | None = None,
        exclude_tags: Collection[str] | None = None,
        match_tags: Collection[str] | None = None,
        result_transform: Callable[[Any], Any] | None = None,
    ) -> None:
        if target is not None and not target.strip():
            msg = "ToolTransform.target must be a non-empty tool name"
            raise ValueError(msg)
        if isinstance(rename, str) and not rename.strip():
            msg = "ToolTransform.rename must be a non-empty string or callable"
            raise ValueError(msg)
        if hide_args is not None and isinstance(hide_args, (str, bytes)):
            msg = "ToolTransform.hide_args must be a collection of argument names"
            raise TypeError(msg)

        self._target: str | None = target.strip() if target is not None else None
        self._rename: str | Callable[[str], str] | None = rename.strip() if isinstance(rename, str) else rename
        self._title: str | None = title
        self._description: str | None = description
        self._hide_args: frozenset[str] = frozenset(str(arg) for arg in (hide_args or ()))
        self._default_args: dict[str, Any] = dict(default_args or {})
        self._add_tags: frozenset[str] = coerce_tags(add_tags)
        self._remove_tags: frozenset[str] = coerce_tags(remove_tags)
        self._include_tags: frozenset[str] | None = coerce_tags(include_tags) if include_tags is not None else None
        self._exclude_tags: frozenset[str] = coerce_tags(exclude_tags)
        self._match_tags: frozenset[str] | None = coerce_tags(match_tags) if match_tags is not None else None
        self._result_transform: Callable[[Any], Any] | None = result_transform

    def apply(self, catalog: ComponentCatalog) -> ComponentCatalog:
        """Apply filtering and tool mutations to ``catalog`` and return a new ``ComponentCatalog``."""
        new_tools: dict[str, tuple[ToolSpec, Tool]] = {}
        new_tool_tags: dict[str, frozenset[str]] = {}

        for name in sorted(catalog.tools):
            spec, tool_obj = catalog.tools[name]
            tags = catalog.tool_tags.get(name, frozenset())
            if not matches_tag_filter(tags, include_tags=self._include_tags, exclude_tags=self._exclude_tags):
                continue

            if not self._matches_tool(name, tags):
                if name in new_tools:
                    msg = f"ToolTransform produced duplicate tool name {name!r}"
                    raise ValueError(msg)
                new_tools[name] = (spec, tool_obj)
                new_tool_tags[name] = tags
                continue

            transformed_spec, transformed_tool, transformed_tags = self._transform_entry(spec, tool_obj, tags)
            new_name = transformed_spec.name
            if new_name in new_tools:
                msg = f"ToolTransform produced duplicate tool name {new_name!r}"
                raise ValueError(msg)
            new_tools[new_name] = (transformed_spec, transformed_tool)
            new_tool_tags[new_name] = transformed_tags

        return msgspec.structs.replace(catalog, tools=new_tools, tool_tags=new_tool_tags)

    def _matches_tool(self, name: str, tags: frozenset[str]) -> bool:
        if self._target is not None:
            return name == self._target
        if self._match_tags is not None:
            return bool(tags & self._match_tags)
        return any(
            (
                self._rename is not None,
                self._title is not None,
                self._description is not None,
                bool(self._hide_args),
                bool(self._default_args),
                bool(self._add_tags),
                bool(self._remove_tags),
                self._result_transform is not None,
            )
        )

    def _transform_entry(
        self,
        spec: ToolSpec,
        tool_obj: Tool,
        tags: frozenset[str],
    ) -> tuple[ToolSpec, Tool, frozenset[str]]:
        if callable(self._rename):
            new_name = str(self._rename(spec.name)).strip()
            if not new_name:
                msg = f"ToolTransform.rename callable returned empty name for tool {spec.name!r}"
                raise ValueError(msg)
        elif isinstance(self._rename, str):
            new_name = self._rename
        else:
            new_name = spec.name

        new_title = self._title if self._title is not None else spec.title
        new_description = self._description if self._description is not None else spec.description
        new_schema = _transform_input_schema(spec.input_schema, self._hide_args, self._default_args)
        new_output_schema = None if self._result_transform is not None else spec.output_schema
        new_tags = (tags | self._add_tags) - self._remove_tags

        new_spec = msgspec.structs.replace(
            spec,
            name=new_name,
            title=new_title,
            description=new_description,
            input_schema=new_schema,
            output_schema=new_output_schema,
        )

        needs_wrapper = bool(self._hide_args or self._default_args or self._result_transform is not None)
        if not needs_wrapper:
            rebuilt = Tool(
                tool_obj.fn,
                spec=new_spec,
                instance=tool_obj._instance,
                confirmation_predicate=tool_obj.confirmation_predicate,
                sync_to_thread=tool_obj._sync_to_thread,
            )
            return new_spec, rebuilt, new_tags

        wrapped_fn = _make_transformed_tool_callable(
            tool_obj,
            tool_name=new_name,
            hide_args=self._hide_args,
            default_args=self._default_args,
            result_transform=self._result_transform,
            expects_mcp_context=tool_obj._expects_mcp_context,
        )
        wrapped_tool = Tool(
            wrapped_fn,
            spec=new_spec,
            confirmation_predicate=tool_obj.confirmation_predicate,
            sync_to_thread=tool_obj._sync_to_thread,
        )
        return new_spec, wrapped_tool, new_tags


class NamespaceTransform:
    """Prefix tool and prompt names and namespace resource and template URIs consistently."""

    def __init__(self, namespace: str, separator: str = "_") -> None:
        cleaned = namespace.strip()
        if not cleaned or "/" in cleaned:
            msg = f"NamespaceTransform.namespace must be a non-empty segment without '/', got {namespace!r}"
            raise ValueError(msg)
        if not separator:
            msg = "NamespaceTransform.separator must be a non-empty string"
            raise ValueError(msg)
        self._namespace = cleaned
        self._separator = separator

    @property
    def namespace(self) -> str:
        """Return the configured namespace segment."""
        return self._namespace

    @property
    def separator(self) -> str:
        """Return the configured name separator."""
        return self._separator

    def prefix_name(self, name: str) -> str:
        """Prefix a tool, resource display, or prompt name with ``<namespace><separator>``."""
        return f"{self._namespace}{self._separator}{name}"

    def strip_name(self, name: str) -> str | None:
        """Strip the configured ``<namespace><separator>`` prefix, or return ``None`` when absent."""
        prefix = f"{self._namespace}{self._separator}"
        if name.startswith(prefix) and len(name) > len(prefix):
            return name[len(prefix) :]
        return None

    @staticmethod
    def namespace_uri(uri: str, namespace: str) -> str:
        """Insert ``namespace`` as the leading path/authority segment of a resource URI or template."""
        if "://" in uri:
            scheme, rest = uri.split("://", 1)
            if rest.startswith("/"):
                return f"{scheme}:///{namespace}/{rest.lstrip('/')}"
            return f"{scheme}://{namespace}/{rest}"
        if ":" in uri:
            scheme, rest = uri.split(":", 1)
            return f"{scheme}:{namespace}/{rest.lstrip('/')}"
        return f"{namespace}/{uri.lstrip('/')}"

    @staticmethod
    def strip_namespace_uri(uri: str, namespace: str) -> str | None:
        """Remove a leading ``namespace`` segment added by ``namespace_uri``, or return ``None``."""
        if "://" in uri:
            scheme, rest = uri.split("://", 1)
            if rest.startswith(f"/{namespace}/"):
                return f"{scheme}:///{rest[len(namespace) + 2 :]}"
            if rest.startswith(f"{namespace}/"):
                return f"{scheme}://{rest[len(namespace) + 1 :]}"
            return None
        if ":" in uri:
            scheme, rest = uri.split(":", 1)
            if rest.startswith(f"{namespace}/"):
                return f"{scheme}:{rest[len(namespace) + 1 :]}"
            return None
        if uri.startswith(f"{namespace}/"):
            return uri[len(namespace) + 1 :]
        return None

    def apply(self, catalog: ComponentCatalog) -> ComponentCatalog:
        """Apply namespace prefixing to all tools, resources, resource templates, and prompts."""
        known_resource_uris: set[str] = set(catalog.resources)
        compiled_templates = _compile_templates(catalog.resource_templates)

        new_resources: dict[str, ResourceEntry] = {}
        new_resource_tags: dict[str, frozenset[str]] = {}
        for uri in sorted(catalog.resources):
            res = catalog.resources[uri]
            ns_uri = self.namespace_uri(res.uri, self._namespace)
            new_resources[ns_uri] = msgspec.structs.replace(
                res,
                uri=ns_uri,
                name=self.prefix_name(res.name),
            )
            new_resource_tags[ns_uri] = catalog.resource_tags.get(uri, frozenset())

        new_templates: dict[str, ResourceTemplateEntry] = {}
        new_template_tags: dict[str, frozenset[str]] = {}
        for uri_t in sorted(catalog.resource_templates):
            tmpl = catalog.resource_templates[uri_t]
            ns_uri_t = self.namespace_uri(tmpl.uriTemplate, self._namespace)
            new_templates[ns_uri_t] = msgspec.structs.replace(
                tmpl,
                uriTemplate=ns_uri_t,
                name=self.prefix_name(tmpl.name),
            )
            new_template_tags[ns_uri_t] = catalog.template_tags.get(uri_t, frozenset())

        new_tools: dict[str, tuple[ToolSpec, Tool]] = {}
        new_tool_tags: dict[str, frozenset[str]] = {}
        for name in sorted(catalog.tools):
            spec, tool_obj = catalog.tools[name]
            ns_name = self.prefix_name(spec.name)
            rewritten_meta = _rewrite_ui_meta_uris(
                spec.meta,
                namespace=self._namespace,
                known_resource_uris=known_resource_uris,
                compiled_templates=compiled_templates,
            )
            new_spec = msgspec.structs.replace(spec, name=ns_name, meta=rewritten_meta)
            rebuilt_tool = Tool(
                tool_obj.fn,
                spec=new_spec,
                instance=tool_obj._instance,
                confirmation_predicate=tool_obj.confirmation_predicate,
                sync_to_thread=tool_obj._sync_to_thread,
            )
            new_tools[ns_name] = (new_spec, rebuilt_tool)
            new_tool_tags[ns_name] = catalog.tool_tags.get(name, frozenset())

        new_prompts: dict[str, PromptEntry] = {}
        new_prompt_tags: dict[str, frozenset[str]] = {}
        for name in sorted(catalog.prompts):
            prompt_entry = catalog.prompts[name]
            ns_name = self.prefix_name(prompt_entry.name)
            new_prompts[ns_name] = msgspec.structs.replace(prompt_entry, name=ns_name)
            new_prompt_tags[ns_name] = catalog.prompt_tags.get(name, frozenset())

        return ComponentCatalog(
            tools=new_tools,
            tool_tags=new_tool_tags,
            resources=new_resources,
            resource_tags=new_resource_tags,
            resource_templates=new_templates,
            template_tags=new_template_tags,
            prompts=new_prompts,
            prompt_tags=new_prompt_tags,
        )


class ResourcesAsTools:
    """Expose registered MCP resources and templates as callable ``list_resources`` and ``read_resource`` tools."""

    def __init__(
        self,
        *,
        list_tool_name: str = "list_resources",
        read_tool_name: str = "read_resource",
        include_templates: bool = True,
        keep_resources: bool = True,
        tags: Collection[str] | None = None,
    ) -> None:
        if not list_tool_name.strip() or not read_tool_name.strip():
            msg = "ResourcesAsTools tool names must be non-empty strings"
            raise ValueError(msg)
        self._list_tool_name = list_tool_name.strip()
        self._read_tool_name = read_tool_name.strip()
        self._include_templates = bool(include_templates)
        self._keep_resources = bool(keep_resources)
        self._tags = coerce_tags(tags)

    def apply(self, catalog: ComponentCatalog) -> ComponentCatalog:
        """Synthesize ``list_resources`` and ``read_resource`` tools backed by ``catalog`` resources."""
        static_resources = dict(catalog.resources)
        templates = dict(catalog.resource_templates) if self._include_templates else {}
        compiled_templates = _compile_templates(templates)
        static_meta = {
            uri: _inspect_callable_dispatch(entry.reader)
            for uri, entry in static_resources.items()
            if entry.reader is not None
        }
        template_meta = {
            uri_t: _inspect_callable_dispatch(entry.reader)
            for uri_t, entry in templates.items()
            if entry.reader is not None
        }

        serialized_resources = [
            _serialize_resource_descriptor(static_resources[uri]) for uri in sorted(static_resources)
        ]
        serialized_templates = [_serialize_template_descriptor(templates[uri_t]) for uri_t in sorted(templates)]
        include_templates = self._include_templates

        async def _list_resources_tool() -> dict[str, Any]:
            """List all available MCP resources and URI templates."""
            payload: dict[str, Any] = {"resources": [dict(item) for item in serialized_resources]}
            if include_templates:
                payload["resourceTemplates"] = [dict(item) for item in serialized_templates]
            return payload

        async def _read_resource_tool(uri: str, context: MCPContext | None = None) -> dict[str, Any]:
            """Read the contents of an MCP resource by URI."""
            entry = static_resources.get(uri)
            if entry is not None:
                if entry.guards:
                    await authorize_guards(context, _GuardCarrier(entry.guards))
                raw_value: Any = ""
                if entry.reader is not None:
                    raw_value = await _invoke_reader(entry.reader, static_meta[uri], context)
                return {
                    "uri": entry.uri,
                    "mimeType": entry.mimeType,
                    **_encode_resource_content(raw_value),
                }

            for pattern, param_names, tmpl in compiled_templates:
                matched = pattern.match(uri)
                if matched is not None:
                    if tmpl.guards:
                        await authorize_guards(context, _GuardCarrier(tmpl.guards))
                    variables = dict(zip(param_names, matched.groups(), strict=False))
                    tmpl_value: Any = ""
                    if tmpl.reader is not None:
                        tmpl_value = await _invoke_reader(
                            tmpl.reader, template_meta[tmpl.uriTemplate], context, **variables
                        )
                    return {
                        "uri": uri,
                        "mimeType": tmpl.mimeType,
                        **_encode_resource_content(tmpl_value),
                    }

            raise ToolArgumentError(param_name="uri", message=f"Resource not found: {uri}")

        read_only = ToolAnnotations(read_only=True, destructive=False, idempotent=True)
        list_tool = Tool(
            _list_resources_tool,
            name=self._list_tool_name,
            title="List Resources",
            description="List available MCP resources and URI templates.",
            input_schema={"type": "object", "properties": {}},
            annotations=read_only,
        )
        read_tool = Tool(
            _read_resource_tool,
            name=self._read_tool_name,
            title="Read Resource",
            description="Read the content of an MCP resource by URI.",
            input_schema={
                "type": "object",
                "properties": {
                    "uri": {"type": "string", "description": "URI of the resource to read"},
                },
                "required": ["uri"],
            },
            annotations=read_only,
        )

        new_tools = dict(catalog.tools)
        new_tool_tags = dict(catalog.tool_tags)
        new_tools[list_tool.name] = (list_tool.spec, list_tool)
        new_tool_tags[list_tool.name] = self._tags
        new_tools[read_tool.name] = (read_tool.spec, read_tool)
        new_tool_tags[read_tool.name] = self._tags

        if self._keep_resources:
            return msgspec.structs.replace(catalog, tools=new_tools, tool_tags=new_tool_tags)
        return msgspec.structs.replace(
            catalog,
            tools=new_tools,
            tool_tags=new_tool_tags,
            resources={},
            resource_tags={},
            resource_templates={},
            template_tags={},
        )


class PromptsAsTools:
    """Expose registered MCP prompts as callable ``list_prompts`` and ``get_prompt`` tools."""

    def __init__(
        self,
        *,
        list_tool_name: str = "list_prompts",
        get_tool_name: str = "get_prompt",
        keep_prompts: bool = True,
        tags: Collection[str] | None = None,
    ) -> None:
        if not list_tool_name.strip() or not get_tool_name.strip():
            msg = "PromptsAsTools tool names must be non-empty strings"
            raise ValueError(msg)
        self._list_tool_name = list_tool_name.strip()
        self._get_tool_name = get_tool_name.strip()
        self._keep_prompts = bool(keep_prompts)
        self._tags = coerce_tags(tags)

    def apply(self, catalog: ComponentCatalog) -> ComponentCatalog:
        """Synthesize ``list_prompts`` and ``get_prompt`` tools backed by ``catalog`` prompts."""
        prompts = dict(catalog.prompts)
        prompt_meta = {
            name: _inspect_callable_dispatch(entry.getter)
            for name, entry in prompts.items()
            if entry.getter is not None
        }
        serialized_prompts = [_serialize_prompt_descriptor(prompts[name]) for name in sorted(prompts)]

        async def _list_prompts_tool() -> dict[str, Any]:
            """List all available MCP prompt templates and their arguments."""
            return {"prompts": [dict(item) for item in serialized_prompts]}

        async def _get_prompt_tool(
            name: str,
            arguments: dict[str, Any] | None = None,
            context: MCPContext | None = None,
        ) -> dict[str, Any]:
            """Render an MCP prompt template by name and return its messages."""
            entry = prompts.get(name)
            if entry is None:
                raise ToolArgumentError(param_name="name", message=f"Prompt not found: {name}")
            rendered_messages: list[dict[str, Any]] = []
            if entry.getter is not None:
                raw_messages = await _invoke_reader(
                    entry.getter,
                    prompt_meta[name],
                    context,
                    **(arguments or {}),
                )
                for msg_item in coerce_prompt_messages(raw_messages):
                    if isinstance(msg_item, PromptMessage):
                        rendered_messages.append(
                            {"role": msg_item.role, "content": _serialize_content_block(msg_item.content)}
                        )
                    else:
                        rendered_messages.append(dict(msg_item))
            return {
                "name": entry.name,
                "description": entry.description,
                "messages": rendered_messages,
            }

        read_only = ToolAnnotations(read_only=True, destructive=False, idempotent=True)
        list_tool = Tool(
            _list_prompts_tool,
            name=self._list_tool_name,
            title="List Prompts",
            description="List available MCP prompt templates and their declared arguments.",
            input_schema={"type": "object", "properties": {}},
            annotations=read_only,
        )
        get_tool = Tool(
            _get_prompt_tool,
            name=self._get_tool_name,
            title="Get Prompt",
            description="Render a registered MCP prompt template by name and arguments.",
            input_schema={
                "type": "object",
                "properties": {
                    "name": {"type": "string", "description": "Name of the prompt template"},
                    "arguments": {
                        "type": "object",
                        "description": "Optional arguments for rendering the prompt template",
                    },
                },
                "required": ["name"],
            },
            annotations=read_only,
        )

        new_tools = dict(catalog.tools)
        new_tool_tags = dict(catalog.tool_tags)
        new_tools[list_tool.name] = (list_tool.spec, list_tool)
        new_tool_tags[list_tool.name] = self._tags
        new_tools[get_tool.name] = (get_tool.spec, get_tool)
        new_tool_tags[get_tool.name] = self._tags

        if self._keep_prompts:
            return msgspec.structs.replace(catalog, tools=new_tools, tool_tags=new_tool_tags)
        return msgspec.structs.replace(
            catalog,
            tools=new_tools,
            tool_tags=new_tool_tags,
            prompts={},
            prompt_tags={},
        )


type _CompiledTemplate = tuple[re.Pattern[str], tuple[str, ...], ResourceTemplateEntry]
type _CallableDispatchMeta = tuple[str | None, bool]


class _GuardCarrier:
    """Lightweight guard container passed to ``authorize_guards``."""

    __slots__ = ("guards",)

    def __init__(self, guards: tuple[Any, ...]) -> None:
        self.guards = guards


def _transform_input_schema(
    schema: Mapping[str, Any],
    hide_args: frozenset[str],
    default_args: Mapping[str, Any],
) -> dict[str, Any]:
    """Return a copied JSON Schema reflecting hidden and defaulted parameters."""
    updated = dict(schema)
    raw_props = schema.get("properties")
    props: dict[str, Any] = (
        {key: dict(val) if isinstance(val, Mapping) else val for key, val in raw_props.items()}
        if isinstance(raw_props, Mapping)
        else {}
    )
    raw_required = schema.get("required")
    required = [str(item) for item in raw_required] if isinstance(raw_required, Sequence) else []

    for hidden in hide_args:
        props.pop(hidden, None)
        if hidden in required:
            required.remove(hidden)

    for arg_name, default_val in default_args.items():
        if arg_name in props and isinstance(props[arg_name], dict):
            props[arg_name]["default"] = default_val
        if arg_name in required:
            required.remove(arg_name)

    updated["properties"] = props
    if required:
        updated["required"] = required
    else:
        updated.pop("required", None)
    return updated


def _make_transformed_tool_callable(
    orig_tool: Tool,
    *,
    tool_name: str,
    hide_args: frozenset[str],
    default_args: Mapping[str, Any],
    result_transform: Callable[[Any], Any] | None,
    expects_mcp_context: bool,
) -> Callable[..., Any]:
    """Build an async wrapper enforcing hidden args, injecting defaults, preserving DI, and transforming results."""
    frozen_defaults = dict(default_args)
    di_params = tuple(
        param.replace(
            kind=inspect.Parameter.KEYWORD_ONLY,
            annotation=orig_tool.resolved_hints.get(param_name, param.annotation),
        )
        for param_name, param in orig_tool.signature.parameters.items()
        if param_name in orig_tool._injected_params and param_name != "context"
    )
    di_param_names = frozenset(param.name for param in di_params)
    var_kw_name = "kwargs"
    while var_kw_name in di_param_names:
        var_kw_name = f"_{var_kw_name}"

    async def _call_inner(context: Any, kwargs: dict[str, Any]) -> Any:
        resolved_deps: dict[str, Any] = {}
        if di_param_names:
            for dep_name in di_param_names:
                if dep_name in kwargs:
                    resolved_deps[dep_name] = kwargs.pop(dep_name)
        for arg_name in kwargs:
            if arg_name in hide_args:
                raise ToolArgumentError(
                    param_name=arg_name,
                    message=f"Argument '{arg_name}' is not accepted by tool '{tool_name}'",
                )
        effective_args = dict(frozen_defaults)
        effective_args.update(kwargs)
        for hidden_name in hide_args:
            if hidden_name in frozen_defaults:
                effective_args[hidden_name] = frozen_defaults[hidden_name]
        result = await orig_tool.call(
            effective_args,
            context=context,
            resolved_dependencies=resolved_deps or None,
        )
        if result_transform is not None:
            result = result_transform(result)
            if inspect.isawaitable(result):
                result = await result
        return result

    ctx_annotation: Any = MCPContext | None if expects_mcp_context else AgentContext | None

    async def _wrapper(context: Any = None, **kwargs: Any) -> Any:
        return await _call_inner(context, kwargs)

    sig_params: list[inspect.Parameter] = [
        inspect.Parameter(
            "context",
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            default=None,
            annotation=ctx_annotation,
        ),
        *di_params,
        inspect.Parameter(var_kw_name, inspect.Parameter.VAR_KEYWORD, annotation=Any),
    ]
    annotations: dict[str, Any] = {"context": ctx_annotation, var_kw_name: Any, "return": Any}
    for param in di_params:
        if param.annotation is not inspect.Parameter.empty:
            annotations[param.name] = param.annotation
    _wrapper.__name__ = tool_name
    _wrapper.__annotations__ = annotations
    wrapper_obj: Any = _wrapper
    wrapper_obj.__signature__ = inspect.Signature(sig_params, return_annotation=Any)
    return _wrapper


def _compile_uri_template(uri_template: str) -> tuple[re.Pattern[str], tuple[str, ...]]:
    """Compile a URI template into a regex pattern and parameter names with escaped literals."""
    parts: list[str] = ["^"]
    param_names: list[str] = []
    last_end = 0
    for match in _TEMPLATE_VARIABLE.finditer(uri_template):
        parts.append(re.escape(uri_template[last_end : match.start()]))
        parts.append(r"([^/]+)")
        param_names.append(match.group(1))
        last_end = match.end()
    parts.append(re.escape(uri_template[last_end:]))
    parts.append("$")
    return re.compile("".join(parts)), tuple(param_names)


def _compile_templates(templates: Mapping[str, ResourceTemplateEntry]) -> tuple[_CompiledTemplate, ...]:
    compiled: list[_CompiledTemplate] = []
    for uri_t, entry in templates.items():
        pattern, param_names = _compile_uri_template(uri_t)
        compiled.append((pattern, param_names, entry))
    return tuple(compiled)


def _rewrite_ui_meta_uris(
    meta: dict[str, Any] | None,
    *,
    namespace: str,
    known_resource_uris: set[str],
    compiled_templates: tuple[_CompiledTemplate, ...],
) -> dict[str, Any] | None:
    """Rewrite SEP-1865 ``ui://`` links in ``meta`` when they reference catalog resources."""
    if not isinstance(meta, Mapping):
        return None

    def _matches_catalog_uri(uri: Any) -> bool:
        if not isinstance(uri, str) or not uri:
            return False
        if uri in known_resource_uris:
            return True
        return any(pattern.match(uri) is not None for pattern, _, _ in compiled_templates)

    updated = dict(meta)
    raw_ui = updated.get("ui")
    if isinstance(raw_ui, Mapping) and _matches_catalog_uri(raw_ui.get("resourceUri")):
        ui_copy = dict(raw_ui)
        ui_copy["resourceUri"] = NamespaceTransform.namespace_uri(str(raw_ui["resourceUri"]), namespace)
        updated["ui"] = ui_copy
    if _matches_catalog_uri(updated.get("ui/resourceUri")):
        updated["ui/resourceUri"] = NamespaceTransform.namespace_uri(str(updated["ui/resourceUri"]), namespace)
    return updated


def _inspect_callable_dispatch(fn: Callable[..., Any]) -> _CallableDispatchMeta:
    """Extract ``(context_param_name, sync_offload)`` once when constructing tool wrappers."""
    sync_flag = bool(getattr(fn, "_mcp_sync_to_thread", False))
    unwrapped = inspect.unwrap(fn)
    is_async = inspect.iscoroutinefunction(unwrapped) or (
        not isinstance(unwrapped, type)
        and callable(unwrapped)
        and inspect.iscoroutinefunction(inspect.unwrap(type(unwrapped).__call__))
    )
    sync_offload = sync_flag and not is_async
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return None, sync_offload
    hints = SchemaBuilder.resolve_callable_hints(fn)
    for param_name, param in sig.parameters.items():
        if param_name in ("self", "cls"):
            continue
        if param.kind in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD):
            continue
        ann = hints.get(param_name, param.annotation)
        if SchemaBuilder._is_mcp_context_annotation(ann) or SchemaBuilder.is_stripped_annotation(ann):
            return param_name, sync_offload
    return None, sync_offload


async def _invoke_reader(
    fn: Callable[..., Any],
    meta: _CallableDispatchMeta,
    context: Any,
    **kwargs: Any,
) -> Any:
    """Invoke a resource reader or prompt getter with optional context injection and thread offload."""
    context_param, sync_offload = meta
    call_kwargs = dict(kwargs)
    if context_param is not None and context_param not in call_kwargs and context is not None:
        call_kwargs[context_param] = context
    if sync_offload:
        bound = functools.partial(fn, **call_kwargs)
        result = await run_sync(bound)
    else:
        result = fn(**call_kwargs)
    if inspect.isawaitable(result):
        return await result
    return result


def _encode_resource_content(value: Any) -> dict[str, str]:
    if isinstance(value, (bytes, bytearray, memoryview)):
        raw = value.tobytes() if isinstance(value, memoryview) else bytes(value)
        return {"blob": base64.b64encode(raw).decode("ascii")}
    return {"text": value if isinstance(value, str) else str(value)}


def _serialize_resource_descriptor(entry: ResourceEntry) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "uri": entry.uri,
        "name": entry.name,
        "description": entry.description,
        "mimeType": entry.mimeType,
    }
    if entry.title:
        payload["title"] = entry.title
    return payload


def _serialize_template_descriptor(entry: ResourceTemplateEntry) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "uriTemplate": entry.uriTemplate,
        "name": entry.name,
        "description": entry.description,
        "mimeType": entry.mimeType,
    }
    if entry.title:
        payload["title"] = entry.title
    return payload


def _serialize_prompt_descriptor(entry: PromptEntry) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "name": entry.name,
        "description": entry.description,
        "arguments": [
            {"name": arg.name, "description": arg.description, "required": arg.required} for arg in entry.arguments
        ],
    }
    if entry.title:
        payload["title"] = entry.title
    return payload


def _serialize_content_block(content: ContentBlock) -> dict[str, Any]:
    if isinstance(content, TextContent):
        return {"type": "text", "text": content.text}
    if isinstance(content, BlobContent):
        return {"type": content.type, "data": content.data, "mimeType": content.mimeType}
    if isinstance(content, EmbeddedResourceContent):
        return content.to_mcp_dict()
    link: dict[str, Any] = {"type": "resource_link", "uri": content.uri, "name": content.name or content.uri}
    if content.description is not None:
        link["description"] = content.description
    return link
