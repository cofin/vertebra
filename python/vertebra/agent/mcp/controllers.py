"""Class-based controllers for MCP prompts, resources, and skills.

This module provides PromptController and SkillController alongside @prompt and @resource
decorators for grouping tools, prompts, and resources with shared guards and instructions.
"""

import functools
import inspect
import types
from collections.abc import Callable, Mapping, Sequence
from typing import Annotated, Any, Union, get_args, get_origin, overload

import msgspec

from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.guards import GuardChain, GuardProtocol
from vertebra.agent.core.schema import (
    TASK_SUPPORT_VALUES,
    ConfirmationPredicate,
    IconDescriptor,
    SchemaBuilder,
    Tool,
    ToolTaskSupport,
    coerce_icons,
    strip_docstring_sections,
)
from vertebra.agent.core.validation import require_positive_finite
from vertebra.agent.mcp.models import (
    PromptArgument,
    PromptEntry,
    PromptMessage,
    ResourceEntry,
    ResourceTemplateEntry,
    TextContent,
    coerce_mcp_icons,
)

__all__ = (
    "MCP_DECORATOR_ATTRS",
    "UI_VISIBILITY_VALUES",
    "PromptController",
    "SkillController",
    "coerce_prompt_messages",
    "infer_prompt_arguments",
    "is_mcp_decorated",
    "mcp_prompt",
    "mcp_resource",
    "mcp_tool",
    "prompt",
    "resource",
)

UI_VISIBILITY_VALUES: frozenset[str] = frozenset({"model", "app"})
MCP_DECORATOR_ATTRS: tuple[str, ...] = (
    "_mcp_tool_meta",
    "_mcp_resource",
    "_mcp_resource_template",
    "_mcp_prompt",
)
_MCP_TOOL_ATTR, _MCP_RESOURCE_ATTR, _MCP_RESOURCE_TEMPLATE_ATTR, _MCP_PROMPT_ATTR = MCP_DECORATOR_ATTRS


def is_mcp_decorated(obj: Any) -> bool:
    """Return True when ``obj`` carries any explicit Vertebra MCP decorator attribute."""
    return any(hasattr(obj, attr) for attr in MCP_DECORATOR_ATTRS)


def mcp_tool(
    name: str | None = None,
    description: str | None = None,
    *,
    title: str | None = None,
    requires_confirmation: bool | ConfirmationPredicate = False,
    timeout_seconds: float | None = None,
    annotations: dict[str, Any] | None = None,
    webmcp: bool = False,
    icons: Sequence[IconDescriptor | Mapping[str, Any]] | None = None,
    meta: Mapping[str, Any] | None = None,
    ui_resource_uri: str | None = None,
    ui_visibility: Sequence[str] | None = None,
    task_support: ToolTaskSupport | None = None,
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Decorator marking a route handler or function as an explicit MCP tool without wrapping its type.

    Args:
        name: Optional override for the MCP tool name.
        description: Optional override for the MCP tool description.
        title: Optional human-readable title for the tool.
        requires_confirmation: Require a human confirmation ticket before invoking the tool.
        timeout_seconds: Optional execution timeout in seconds.
        annotations: Optional metadata dictionary attached to the tool descriptor.
        webmcp: List the tool in the browser WebMCP manifest. Defaults to `False`; browser
            exposure is opt-in per tool.
        icons: Optional sequence of ``IconDescriptor`` / ``MCPIcon`` objects or icon mappings.
        meta: Optional extension ``_meta`` payload attached to the tool specification.
        ui_resource_uri: Optional SEP-1865 ``ui://`` resource URI merged into ``_meta['ui']['resourceUri']``.
        ui_visibility: Optional sequence of SEP-1865 visibility targets (`'model'`, `'app'`).
        task_support: Optional MCP 2025-11-25 task-support mode (`'forbidden'`, `'optional'`, or `'required'`).
    """
    validated_timeout = (
        require_positive_finite(timeout_seconds, "timeout_seconds") if timeout_seconds is not None else None
    )
    if task_support is not None and task_support not in TASK_SUPPORT_VALUES:
        msg = f"Invalid task_support value {task_support!r}; expected one of {sorted(TASK_SUPPORT_VALUES)}"
        raise ValueError(msg)
    resolved_name = name.strip() if isinstance(name, str) and name.strip() else None
    normalized_icons = coerce_icons(icons)
    validated_visibility: list[str] | None = None
    if ui_visibility is not None:
        if isinstance(ui_visibility, (str, bytes)):
            raise ValueError("ui_visibility must be a sequence of 'model' and/or 'app'")
        seen_vis: list[str] = []
        for token in ui_visibility:
            if token not in UI_VISIBILITY_VALUES:
                raise ValueError(
                    f"Invalid ui_visibility value {token!r}; expected entries from {sorted(UI_VISIBILITY_VALUES)}"
                )
            if token not in seen_vis:
                seen_vis.append(token)
        validated_visibility = seen_vis

    merged_meta: dict[str, Any] = dict(meta) if meta is not None else {}
    if ui_resource_uri is not None or validated_visibility:
        raw_ui = merged_meta.get("ui")
        ui_block: dict[str, Any] = dict(raw_ui) if isinstance(raw_ui, Mapping) else {}
        if ui_resource_uri is not None:
            ui_block["resourceUri"] = ui_resource_uri
        if validated_visibility:
            ui_block["visibility"] = validated_visibility
        if ui_block:
            merged_meta["ui"] = ui_block
    final_meta = merged_meta or None

    def decorator(fn: Callable[..., Any]) -> Callable[..., Any]:
        target_fn: Any = fn
        target_fn._mcp_tool_meta = {
            "name": resolved_name or fn.__name__,
            "title": title or "",
            "description": description if description is not None else strip_docstring_sections(inspect.getdoc(fn)),
            "requires_confirmation": requires_confirmation,
            "timeout_seconds": validated_timeout,
            "annotations": dict(annotations or {}),
            "webmcp": webmcp,
            "icons": normalized_icons,
            "meta": final_meta,
            "task_support": task_support,
        }
        return fn

    return decorator


def mcp_resource(
    uri: str,
    name: str | None = None,
    description: str | None = None,
    mime_type: str = "text/plain",
    *,
    title: str | None = None,
    icons: Sequence[IconDescriptor | Mapping[str, Any]] | None = None,
    meta: Mapping[str, Any] | None = None,
    guards: Sequence[Any] = (),
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Decorator marking a route handler or method as an MCP resource or resource template."""

    def decorator(fn: Callable[..., Any]) -> Callable[..., Any]:
        return _attach_resource_meta(
            fn,
            uri=uri,
            name=name,
            description=description,
            mime_type=mime_type,
            title=title,
            icons=icons,
            meta=meta,
            guards=guards,
            allow_template=True,
        )

    return decorator


def infer_prompt_arguments(fn: Callable[..., Any]) -> tuple[PromptArgument, ...]:
    """Infer ``PromptArgument`` declarations from ``fn``'s signature, excluding injected contexts."""
    sig = inspect.signature(fn)
    hints = SchemaBuilder.resolve_callable_hints(fn)
    inferred: list[PromptArgument] = []
    for param_name, param in sig.parameters.items():
        if param_name in ("self", "cls"):
            continue
        if param.kind in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD):
            continue
        if hasattr(param.default, "dependency"):
            continue
        ann = hints.get(param_name, param.annotation)
        if SchemaBuilder.is_stripped_annotation(ann) or _is_context_annotation(ann):
            continue
        arg_desc = _extract_annotated_description(ann)
        inferred.append(
            PromptArgument(
                name=param_name,
                description=arg_desc,
                required=param.default is inspect.Parameter.empty,
            )
        )
    return tuple(inferred)


def coerce_prompt_messages(result: Any) -> list[PromptMessage | dict[str, Any]]:
    """Normalize prompt getter output, coercing strings and single messages into message lists."""
    if isinstance(result, str):
        return [PromptMessage(role="user", content=TextContent(text=result))]
    if isinstance(result, PromptMessage):
        return [result]
    if isinstance(result, dict):
        return [result]
    messages: list[PromptMessage | dict[str, Any]] = []
    for item in result:
        if isinstance(item, str):
            messages.append(PromptMessage(role="user", content=TextContent(text=item)))
        elif isinstance(item, (PromptMessage, dict)):
            messages.append(item)
    return messages


@overload
def mcp_prompt[F: Callable[..., Any]](
    name: F,
    description: None = None,
    arguments: None = None,
    *,
    title: None = None,
    icons: None = None,
    meta: None = None,
) -> F: ...


@overload
def mcp_prompt[F: Callable[..., Any]](
    name: str | None = None,
    description: str | None = None,
    arguments: Sequence[PromptArgument] | None = None,
    *,
    title: str | None = None,
    icons: Sequence[IconDescriptor | Mapping[str, Any]] | None = None,
    meta: Mapping[str, Any] | None = None,
) -> Callable[[F], F]: ...


def mcp_prompt(
    name: str | Callable[..., Any] | None = None,
    description: str | None = None,
    arguments: Sequence[PromptArgument] | None = None,
    *,
    title: str | None = None,
    icons: Sequence[IconDescriptor | Mapping[str, Any]] | None = None,
    meta: Mapping[str, Any] | None = None,
) -> Any:
    """Decorator marking a route handler or method as an MCP prompt template."""
    return _build_prompt_decorator(
        name=name,
        description=description,
        arguments=arguments,
        title=title,
        icons=icons,
        meta=meta,
    )


@overload
def prompt[F: Callable[..., Any]](
    name: F,
    description: None = None,
    arguments: None = None,
    *,
    title: None = None,
    icons: None = None,
    meta: None = None,
) -> F: ...


@overload
def prompt[F: Callable[..., Any]](
    name: str | None = None,
    description: str | None = None,
    arguments: Sequence[PromptArgument] | None = None,
    *,
    title: str | None = None,
    icons: Sequence[IconDescriptor | Mapping[str, Any]] | None = None,
    meta: Mapping[str, Any] | None = None,
) -> Callable[[F], F]: ...


def prompt(
    name: str | Callable[..., Any] | None = None,
    description: str | None = None,
    arguments: Sequence[PromptArgument] | None = None,
    *,
    title: str | None = None,
    icons: Sequence[IconDescriptor | Mapping[str, Any]] | None = None,
    meta: Mapping[str, Any] | None = None,
) -> Any:
    """Decorator marking a function or method as an MCP prompt template.

    When ``arguments`` is omitted, ``PromptArgument`` declarations are inferred automatically
    from the callable's parameter names and defaults (excluding injected context parameters).
    """
    return _build_prompt_decorator(
        name=name,
        description=description,
        arguments=arguments,
        title=title,
        icons=icons,
        meta=meta,
    )


def resource(
    uri: str,
    name: str | None = None,
    description: str | None = None,
    mime_type: str = "text/plain",
    *,
    title: str | None = None,
    icons: Sequence[IconDescriptor | Mapping[str, Any]] | None = None,
    meta: Mapping[str, Any] | None = None,
    guards: Sequence[Any] = (),
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Decorator marking a method as an MCP resource provider."""

    def decorator(fn: Callable[..., Any]) -> Callable[..., Any]:
        return _attach_resource_meta(
            fn,
            uri=uri,
            name=name,
            description=description,
            mime_type=mime_type,
            title=title,
            icons=icons,
            meta=meta,
            guards=guards,
            allow_template=False,
        )

    return decorator


class PromptController:
    """Class grouping prompt templates with shared prefix, instructions, and guards."""

    prefix: str | None = None
    instructions: str | None = None
    guards: Sequence[GuardProtocol] = ()

    def get_prompts(self) -> list[PromptEntry]:
        """Discover and instantiate PromptEntry descriptors for all @prompt methods."""
        entries: list[PromptEntry] = []
        for attr_name in dir(self):
            val = getattr(self, attr_name)
            if callable(val) and hasattr(val, _MCP_PROMPT_ATTR):
                target_val: Any = val
                meta = getattr(target_val, _MCP_PROMPT_ATTR)
                base_name = meta["name"]
                full_name = f"{self.prefix}_{base_name}" if self.prefix else base_name
                desc = meta["description"]
                args = meta["arguments"]

                @functools.wraps(val)
                async def wrapped_getter(
                    *call_args: Any, _fn: Callable[..., Any] = val, **call_kwargs: Any
                ) -> list[PromptMessage | dict[str, Any]]:
                    res = await maybe_await(_fn(*call_args, **call_kwargs))
                    messages = coerce_prompt_messages(res)
                    if self.instructions:
                        if messages and isinstance(messages[0], PromptMessage) and messages[0].role == "user":
                            first = messages[0]
                            existing_text = first.content.text if isinstance(first.content, TextContent) else ""
                            combined = f"{self.instructions}\n\n{existing_text}" if existing_text else self.instructions
                            messages[0] = PromptMessage(
                                role=first.role,
                                content=TextContent(text=combined),
                            )
                        else:
                            messages.insert(
                                0,
                                PromptMessage(
                                    role="user",
                                    content=TextContent(text=self.instructions),
                                ),
                            )
                    return messages

                entries.append(
                    PromptEntry(
                        name=full_name,
                        title=meta.get("title"),
                        description=desc,
                        arguments=args,
                        icons=meta.get("icons", ()),
                        meta=meta.get("meta"),
                        getter=wrapped_getter,
                    )
                )
        return entries


class SkillController(PromptController):
    """Controller grouping tools, resources, and prompts into a cohesive agent skill."""

    skill_id: str | None = None
    skill_name: str | None = None
    description: str | None = None
    tags: tuple[str, ...] = ()
    examples: tuple[str, ...] = ()

    def get_guard_chain(self) -> GuardChain:
        """Construct the resolved guard chain for this controller."""
        return GuardChain(self.guards)

    def get_tools(self) -> list[Tool]:
        """Discover and bind all Tool descriptors defined on this controller."""
        tools: list[Tool] = []
        cls = type(self)
        for attr_name in dir(cls):
            val = getattr(cls, attr_name, None)
            if isinstance(val, Tool):
                bound_tool = getattr(self, attr_name)
                if isinstance(bound_tool, Tool):
                    if self.guards:
                        bound_tool = Tool(
                            bound_tool.fn,
                            annotations=bound_tool.annotations,
                            guards=(*self.guards, *bound_tool.guards),
                            spec=bound_tool.spec,
                            instance=bound_tool._instance,
                            confirmation_predicate=bound_tool.confirmation_predicate,
                        )
                    tools.append(bound_tool)
            elif callable(val) and (hasattr(val, "_tool_meta") or hasattr(val, _MCP_TOOL_ATTR)):
                bound_tool = getattr(self, attr_name)
                if isinstance(bound_tool, Tool):
                    if self.guards:
                        bound_tool = Tool(
                            bound_tool.fn,
                            annotations=bound_tool.annotations,
                            guards=(*self.guards, *bound_tool.guards),
                            spec=bound_tool.spec,
                            instance=bound_tool._instance,
                            confirmation_predicate=bound_tool.confirmation_predicate,
                        )
                    tools.append(bound_tool)
                elif callable(bound_tool):
                    meta = getattr(val, _MCP_TOOL_ATTR, {})
                    tools.append(
                        Tool(
                            bound_tool,
                            name=meta.get("name") or attr_name,
                            title=meta.get("title") or "",
                            description=meta.get("description") or strip_docstring_sections(inspect.getdoc(bound_tool)),
                            requires_confirmation=meta.get("requires_confirmation", False),
                            timeout_seconds=meta.get("timeout_seconds"),
                            webmcp=bool(meta.get("webmcp", False)),
                            annotations=dict(meta.get("annotations", {})),
                            guards=tuple(self.guards),
                            icons=meta.get("icons"),
                            meta=meta.get("meta"),
                        )
                    )
        return tools

    def get_resource_templates(self) -> list[ResourceTemplateEntry]:
        """Discover all @mcp_resource(uri='.../{param}') template methods on this controller."""
        entries: list[ResourceTemplateEntry] = []
        for attr_name in dir(self):
            val = getattr(self, attr_name)
            if callable(val) and hasattr(val, _MCP_RESOURCE_TEMPLATE_ATTR):
                target_val: Any = val
                meta = getattr(target_val, _MCP_RESOURCE_TEMPLATE_ATTR)
                entries.append(
                    ResourceTemplateEntry(
                        uriTemplate=meta["uriTemplate"],
                        name=meta["name"],
                        title=meta.get("title"),
                        description=meta["description"],
                        mimeType=meta["mimeType"],
                        icons=meta.get("icons", ()),
                        meta=meta.get("meta"),
                        guards=(*self.guards, *tuple(meta.get("guards", ()))),
                        reader=val,
                    )
                )
        return entries

    def get_resources(self) -> list[ResourceEntry]:
        """Discover all @resource decorated methods on this controller."""
        entries: list[ResourceEntry] = []
        for attr_name in dir(self):
            val = getattr(self, attr_name)
            if callable(val) and hasattr(val, _MCP_RESOURCE_ATTR):
                target_val: Any = val
                meta = getattr(target_val, _MCP_RESOURCE_ATTR)
                entries.append(
                    ResourceEntry(
                        uri=meta["uri"],
                        name=meta["name"],
                        title=meta.get("title"),
                        description=meta["description"],
                        mimeType=meta["mimeType"],
                        icons=meta.get("icons", ()),
                        meta=meta.get("meta"),
                        guards=(*self.guards, *tuple(meta.get("guards", ()))),
                        reader=val,
                    )
                )
        return entries

    def to_agent_skill(self) -> dict[str, Any]:
        """Project this controller into an A2A-compatible AgentSkill dictionary."""
        effective_id = self.skill_id or self.prefix or self.__class__.__name__.lower().removesuffix("controller")
        effective_name = self.skill_name or self.__class__.__name__
        effective_desc = self.description or inspect.getdoc(self.__class__) or ""
        return {
            "id": effective_id,
            "name": effective_name,
            "description": effective_desc,
            "tags": list(self.tags),
            "examples": list(self.examples),
        }


def _attach_resource_meta(
    fn: Callable[..., Any],
    *,
    uri: str,
    name: str | None,
    description: str | None,
    mime_type: str,
    title: str | None,
    icons: Sequence[IconDescriptor | Mapping[str, Any]] | None,
    meta: Mapping[str, Any] | None,
    guards: Sequence[Any],
    allow_template: bool,
) -> Callable[..., Any]:
    res_name = name or fn.__name__
    res_desc = description or inspect.getdoc(fn) or ""
    normalized_icons = coerce_mcp_icons(icons)
    resolved_meta = dict(meta) if meta is not None else None
    resolved_guards = tuple(guards)
    target_fn: Any = fn
    if allow_template and "{" in uri and "}" in uri:
        target_fn._mcp_resource_template = {
            "uriTemplate": uri,
            "name": res_name,
            "title": title,
            "description": res_desc,
            "mimeType": mime_type,
            "icons": normalized_icons,
            "meta": resolved_meta,
            "guards": resolved_guards,
        }
    else:
        target_fn._mcp_resource = {
            "uri": uri,
            "name": res_name,
            "title": title,
            "description": res_desc,
            "mimeType": mime_type,
            "icons": normalized_icons,
            "meta": resolved_meta,
            "guards": resolved_guards,
        }
    return fn


def _is_context_annotation(ann: Any) -> bool:
    if isinstance(ann, type) and issubclass(ann, AgentContext):
        return True
    origin = get_origin(ann)
    if origin is Annotated:
        args = get_args(ann)
        return bool(args) and _is_context_annotation(args[0])
    if origin is types.UnionType or origin is Union:
        non_none = [arg for arg in get_args(ann) if arg is not types.NoneType]
        return bool(non_none) and all(_is_context_annotation(arg) for arg in non_none)
    return False


def _extract_annotated_description(ann: Any) -> str:
    if get_origin(ann) is not Annotated:
        return ""
    for meta in get_args(ann)[1:]:
        if isinstance(meta, str):
            return meta
        if isinstance(meta, msgspec.Meta) and isinstance(meta.description, str):
            return meta.description
    return ""


def _build_prompt_decorator(
    *,
    name: str | Callable[..., Any] | None,
    description: str | None,
    arguments: Sequence[PromptArgument] | None,
    title: str | None,
    icons: Sequence[IconDescriptor | Mapping[str, Any]] | None,
    meta: Mapping[str, Any] | None,
) -> Any:
    normalized_icons = coerce_mcp_icons(icons)
    resolved_meta = dict(meta) if meta is not None else None

    def decorator(fn: Callable[..., Any]) -> Callable[..., Any]:
        explicit_name = name if isinstance(name, str) else None
        prompt_name = explicit_name or fn.__name__
        prompt_desc = description if description is not None else strip_docstring_sections(inspect.getdoc(fn))
        resolved_args = tuple(arguments) if arguments is not None else infer_prompt_arguments(fn)
        target_fn: Any = fn
        target_fn._mcp_prompt = {
            "name": prompt_name,
            "title": title,
            "description": prompt_desc,
            "arguments": resolved_args,
            "icons": normalized_icons,
            "meta": resolved_meta,
        }
        return fn

    if callable(name):
        return decorator(name)
    return decorator
