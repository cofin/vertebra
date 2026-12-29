"""Resources, prompts, subscriptions, and argument completion handler mixin for ``MCPCore``."""

import base64
import inspect
import mimetypes
import time
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any

from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.cursor import paginate_sequence
from vertebra.agent.core.guards import BudgetExceededError, PermissionDeniedError, RateLimitExceededError
from vertebra.agent.core.jsonrpc import (
    INTERNAL_ERROR,
    INVALID_PARAMS,
    UNKNOWN_CALL_SHAPE,
    CallableShape,
    JSONRPCError,
    JSONRPCException,
)
from vertebra.agent.core.schema import ToolArgumentError
from vertebra.agent.mcp._core.base import MAX_STATEFUL_INPUT_ROUNDS, CoreBase, logger
from vertebra.agent.mcp.models import (
    SESSION_CAPACITY_EXHAUSTED,
    PromptEntry,
    PromptMessage,
    ResourceEntry,
    ResourceTemplateEntry,
    TextContent,
)
from vertebra.agent.mcp.mrtr import MCPInputRequired, MCPStepContinuation
from vertebra.agent.mcp.skills import (
    SKILL_FILE_NAME,
    SKILL_URI_PREFIX,
    Skill,
    SkillAccessError,
    SkillIntegrityError,
    has_invalid_skill_uri_chars,
)
from vertebra.utils.validation import contains_control_or_whitespace

if TYPE_CHECKING:
    from vertebra.agent.mcp.sessions import MCPSession

__all__ = ("ResourceHandlers", "SkillHandlers")


class ResourceHandlers(CoreBase):
    """Resources, resource templates, resource subscriptions, prompts, and completion handlers for ``MCPCore``."""

    def _is_resolvable_resource_uri(self, uri: str) -> bool:
        if self.registry.get_resource(uri) is not None:
            return True
        if self.registry.match_resource_template(uri) is not None:
            return True
        if uri.startswith("skill://") and self.skill_catalog is not None:
            raw = uri.removeprefix("skill://").strip("/")
            if not raw:
                return False
            parts = raw.split("/", 1)
            skill = self.skill_catalog.get_skill(parts[0])
            if skill is None:
                return False
            if len(parts) == 1:
                return True
            subpath = parts[1]
            return subpath in skill.files or any(file_path.startswith(f"{subpath}/") for file_path in skill.files)
        return False

    async def _ais_resolvable_resource_uri(self, uri: str, context: AgentContext) -> bool:
        if self.registry.get_resource(uri) is not None:
            return True
        if self.registry.match_resource_template(uri) is not None:
            return True
        if uri.startswith("skill://") and self.skill_catalog is not None:
            raw = uri.removeprefix("skill://").strip("/")
            if not raw:
                return False
            parts = raw.split("/", 1)
            skill = await self.skill_catalog.aget_skill(context, parts[0])
            if skill is None:
                return False
            if len(parts) == 1:
                return True
            subpath = parts[1]
            return subpath in skill.files or any(file_path.startswith(f"{subpath}/") for file_path in skill.files)
        return False

    async def _combined_resources(self, context: AgentContext) -> list[ResourceEntry]:
        merged: dict[str, ResourceEntry] = {}
        binding = self._skills_binding
        if self.config.skills_enabled and self.skill_catalog is not None:
            for entry in await self.skill_catalog.aresource_entries(context):
                if (
                    binding is None
                    or not binding.has_authorization
                    or await binding.can_read_slug_resource(entry.uri, context)
                ):
                    merged[entry.uri] = entry
        for entry in self.registry.list_resources():
            merged[entry.uri] = entry
        return [merged[k] for k in sorted(merged.keys())]

    def _combined_resource_templates(self) -> list[ResourceTemplateEntry]:
        merged: dict[str, ResourceTemplateEntry] = {t.uriTemplate: t for t in self.registry.list_resource_templates()}
        skill_template_uri = "skill://{name}/{path}"
        if (
            self.config.skills_enabled
            and self.skill_catalog is not None
            and skill_template_uri not in merged
            and (self._skills_binding is None or not self._skills_binding.has_authorization)
        ):
            merged[skill_template_uri] = ResourceTemplateEntry(
                uriTemplate=skill_template_uri,
                name="skill_file",
                description="Read a file inside a configured skill package",
                mimeType="application/octet-stream",
            )
        return [merged[k] for k in sorted(merged.keys())]

    def _combined_prompts_map(self) -> dict[str, PromptEntry]:
        """Return registry and skill prompts by name, rebuilt only when either catalog changes."""
        generations = (
            self.registry.generation,
            self.skill_catalog.generation if self.skill_catalog is not None else 0,
        )
        stored = self._prompts_map
        if stored is not None and stored[0] == generations:
            return stored[1]
        merged: dict[str, PromptEntry] = {p.name: p for p in self.registry.list_prompts()}
        if (
            self.config.skills_enabled
            and self.skill_catalog is not None
            and self.skill_catalog.expose_as_prompts
            and (self._skills_binding is None or not self._skills_binding.has_authorization)
        ):
            for skill in self.skill_catalog.list_skills():
                if skill.name in merged:
                    continue

                def _skill_getter(_body: str = skill.body, **_: Any) -> list[PromptMessage]:
                    return [PromptMessage(role="user", content=TextContent(text=_body))]

                merged[skill.name] = PromptEntry(
                    name=skill.name,
                    description=skill.description,
                    arguments=(),
                    getter=_skill_getter,
                )
        self._prompts_map = (generations, merged)
        return merged

    async def _acombined_prompts_map(self, context: AgentContext) -> dict[str, PromptEntry]:
        """Return registry and request-scoped skill prompts by name."""
        if self.skill_catalog is None or not self.skill_catalog.has_dynamic_sources:
            return self._combined_prompts_map()
        merged: dict[str, PromptEntry] = {p.name: p for p in self.registry.list_prompts()}
        if (
            self.config.skills_enabled
            and self.skill_catalog.expose_as_prompts
            and (self._skills_binding is None or not self._skills_binding.has_authorization)
        ):
            for skill in await self.skill_catalog.alist_skills(context):
                if skill.name in merged:
                    continue

                def _skill_getter(_body: str = skill.body, **_: Any) -> list[PromptMessage]:
                    return [PromptMessage(role="user", content=TextContent(text=_body))]

                merged[skill.name] = PromptEntry(
                    name=skill.name,
                    description=skill.description,
                    arguments=(),
                    getter=_skill_getter,
                )
        return merged

    @staticmethod
    def _serialize_resource_entry(entry: ResourceEntry) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "uri": entry.uri,
            "name": entry.name,
            "description": entry.description,
            "mimeType": entry.mimeType,
        }
        if entry.title:
            payload["title"] = entry.title
        if entry.icons:
            payload["icons"] = [icon.to_mcp_dict() for icon in entry.icons]
        if entry.meta:
            payload["_meta"] = dict(entry.meta)
        return payload

    @staticmethod
    def _serialize_template_entry(entry: ResourceTemplateEntry) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "uriTemplate": entry.uriTemplate,
            "name": entry.name,
            "description": entry.description,
            "mimeType": entry.mimeType,
        }
        if entry.title:
            payload["title"] = entry.title
        if entry.icons:
            payload["icons"] = [icon.to_mcp_dict() for icon in entry.icons]
        if entry.meta:
            payload["_meta"] = dict(entry.meta)
        return payload

    @staticmethod
    def _is_binary_mime(mime_type: str) -> bool:
        normalized = mime_type.split(";", 1)[0].strip().lower()
        if normalized == "image/svg+xml":
            return False
        if normalized.startswith(("image/", "audio/", "video/", "font/")):
            return True
        return normalized in {"application/octet-stream", "application/pdf", "application/zip", "application/wasm"}

    async def _handle_resources_list(self, params: dict[str, Any] | None, context: AgentContext) -> dict[str, Any]:
        """List registered static resources and projected skill entries with cursor pagination."""
        cursor = params.get("cursor") if params is not None else None
        if context.metadata.get("mcp_stateless_mode"):
            combined = {
                entry.uri: entry
                for entry in (
                    await self._skills_binding.resource_entries(context) if self._skills_binding is not None else []
                )
            }
            combined.update({entry.uri: entry for entry in self.registry.list_resources()})
            resources = [combined[uri] for uri in sorted(combined)]
        else:
            resources = await self._combined_resources(context)
        scopes = self._catalog_scopes(params, context)
        if scopes:
            resources = [entry for entry in resources if all(entry.uri in scope.resources for scope in scopes)]
        page = paginate_sequence(resources, cursor=cursor, page_size=50)

        res_dicts = [self._serialize_resource_entry(r) for r in page.items]

        res: dict[str, Any] = {"resources": res_dicts}
        if page.next_cursor is not None:
            res["nextCursor"] = page.next_cursor
        return self._with_meta("resources/list", res, cacheable=True, context=context)

    async def _handle_resources_read(self, params: dict[str, Any] | None, context: AgentContext) -> dict[str, Any]:
        """Read content of a static resource or matched template or skill."""
        if params is None or "uri" not in params:
            msg = "Missing required 'uri' in resources/read parameters"
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=msg))

        uri = str(params["uri"])
        if any(uri not in scope.resources for scope in self._catalog_scopes(params, context)):
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Resource is unavailable"))
        if uri.startswith("skill://") and context.metadata.get("mcp_stateless_mode"):
            if self._skills_binding is None:
                raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Skill resources are not available"))
            return await self._skills_binding.read_resource(params, context)

        if uri.startswith("skill://") and self.config.skills_enabled and self.skill_catalog is not None:
            binding = self._skills_binding
            if (
                binding is not None
                and binding.has_authorization
                and not await binding.can_read_slug_resource(uri, context)
            ):
                raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Skill resource is unavailable"))
            try:
                descriptor = await self.skill_catalog.aget_file_descriptor(context, uri)
                file_bytes = await self.skill_catalog.aread_file(context, uri)
                mime_type = "text/markdown"
                content_meta: dict[str, Any] | None = None
                if descriptor is not None:
                    skill_obj, skill_file, subpath = descriptor
                    if skill_file is not None:
                        mime_type = skill_file.mime_type
                    else:
                        guessed, _ = mimetypes.guess_type(uri)
                        mime_type = guessed or "text/markdown"
                    if subpath == SKILL_FILE_NAME and skill_obj.meta:
                        content_meta = dict(skill_obj.meta)
                else:
                    guessed, _ = mimetypes.guess_type(uri)
                    mime_type = guessed or "text/markdown"
                content_item: dict[str, Any] = {"uri": uri, "mimeType": mime_type}
                if self._is_binary_mime(mime_type):
                    content_item["blob"] = base64.b64encode(file_bytes).decode("ascii")
                else:
                    try:
                        content_item["text"] = file_bytes.decode("utf-8")
                    except UnicodeDecodeError:
                        content_item["blob"] = base64.b64encode(file_bytes).decode("ascii")
                if content_meta:
                    content_item["_meta"] = content_meta
                return self._with_meta("resources/read", {"contents": [content_item]}, context=context)
            except (SkillAccessError, SkillIntegrityError, KeyError, FileNotFoundError) as exc:
                msg = f"Failed to read skill resource '{uri}': {exc}"
                raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=msg)) from exc
            except Exception as exc:
                logger.exception("Unexpected error reading skill resource '%s'", uri)
                raise JSONRPCException(
                    JSONRPCError(code=INVALID_PARAMS, message="Failed to read skill resource")
                ) from exc

        with self.telemetry.span_resource(uri):
            stateless = bool(context.metadata.get("mcp_stateless_mode"))
            res_entry = self.registry.get_resource(uri)
            if res_entry is not None:
                resumed = await self._consume_continuation("resources/read", params, context)
                if isinstance(resumed, dict):
                    return resumed
                exec_ctx = self._context_with_continuation(
                    context, resumed if isinstance(resumed, MCPStepContinuation) else None
                )
                res_val: Any = ""
                if res_entry.reader is not None:
                    res_val = await self._invoke_with_context(res_entry.reader, exec_ctx, context)
                    rounds = 0
                    while isinstance(res_val, MCPInputRequired):
                        if not stateless and self._has_stateful_request_channel(context) and res_val.input_requests:
                            rounds += 1
                            self._check_stateful_input_rounds(rounds)
                            fulfilled = await self._fulfill_stateful_input_requests(
                                context, res_val, timeout_s=self.config.confirmation_timeout_seconds
                            )
                            exec_ctx = self._context_with_continuation(context, fulfilled)
                            res_val = await self._invoke_with_context(res_entry.reader, exec_ctx, context)
                            continue
                        return await self._issue_continuation("resources/read", params, context, res_val)
                item: dict[str, Any] = {
                    "uri": res_entry.uri,
                    "mimeType": res_entry.mimeType,
                    **self._encode_resource_value(res_val),
                }
                if res_entry.meta:
                    item["_meta"] = dict(res_entry.meta)
                return self._with_meta("resources/read", {"contents": [item]}, context=context)

            matched = self.registry.match_resource_template(uri)
            if matched is not None:
                resumed_tmpl = await self._consume_continuation("resources/read", params, context)
                if isinstance(resumed_tmpl, dict):
                    return resumed_tmpl
                exec_ctx = self._context_with_continuation(
                    context, resumed_tmpl if isinstance(resumed_tmpl, MCPStepContinuation) else None
                )
                tmpl, variables = matched
                res_val = ""
                if tmpl.reader is not None:
                    res_val = await self._invoke_with_context(tmpl.reader, exec_ctx, context, **variables)
                    rounds = 0
                    while isinstance(res_val, MCPInputRequired):
                        if not stateless and self._has_stateful_request_channel(context) and res_val.input_requests:
                            rounds += 1
                            self._check_stateful_input_rounds(rounds)
                            fulfilled = await self._fulfill_stateful_input_requests(
                                context, res_val, timeout_s=self.config.confirmation_timeout_seconds
                            )
                            exec_ctx = self._context_with_continuation(context, fulfilled)
                            res_val = await self._invoke_with_context(tmpl.reader, exec_ctx, context, **variables)
                            continue
                        return await self._issue_continuation("resources/read", params, context, res_val)
                tmpl_item: dict[str, Any] = {
                    "uri": uri,
                    "mimeType": tmpl.mimeType,
                    **self._encode_resource_value(res_val),
                }
                if tmpl.meta:
                    tmpl_item["_meta"] = dict(tmpl.meta)
                return self._with_meta("resources/read", {"contents": [tmpl_item]}, context=context)

        msg = f"Resource not found: {uri}"
        raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=msg, data={"uri": uri}))

    def _encode_resource_value(self, value: Any) -> dict[str, str]:
        if isinstance(value, (bytes, bytearray, memoryview)):
            size = value.nbytes if isinstance(value, memoryview) else len(value)
            if size > self.config.max_blob_bytes:
                raise JSONRPCException(
                    JSONRPCError(code=INVALID_PARAMS, message="Resource binary payload is too large")
                )
            content = value.tobytes() if isinstance(value, memoryview) and not value.contiguous else value
            return {"blob": base64.b64encode(content).decode("ascii")}
        return {"text": value if isinstance(value, str) else str(value)}

    async def _require_initialized_session(self, context: AgentContext) -> "tuple[MCPSession, str | None]":
        owner_id = self.caller_owner(context)
        raw_sid = context.metadata.get("mcp_session_id") or context.session_id
        session_id = raw_sid if isinstance(raw_sid, str) and raw_sid else None
        if not session_id:
            raise JSONRPCException(
                JSONRPCError(
                    code=INVALID_PARAMS,
                    message="Resource subscriptions require an initialized MCP session",
                )
            )
        session = await self.session_store.get(session_id, owner_id)
        if session is None:
            raise JSONRPCException(
                JSONRPCError(
                    code=INVALID_PARAMS,
                    message="Session not found or expired",
                )
            )
        return session, owner_id

    async def _handle_resources_subscribe(self, params: dict[str, Any] | None, context: AgentContext) -> dict[str, Any]:
        """Subscribe an initialized session to updates for a resolvable, authorized resource URI."""
        session, owner_id = await self._require_initialized_session(context)
        if params is None or not isinstance(params.get("uri"), str) or not params["uri"]:
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message="Missing required 'uri' in resources/subscribe parameters")
            )
        uri = str(params["uri"])
        if not await self._ais_resolvable_resource_uri(uri, context):
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message=f"Unknown or unresolvable resource URI: {uri}")
            )
        await self._authorize_subscription(uri, context)
        if uri not in session.subscriptions and len(session.subscriptions) >= self.config.max_subscriptions_per_session:
            raise JSONRPCException(
                JSONRPCError(
                    code=SESSION_CAPACITY_EXHAUSTED,
                    message=f"Maximum resource subscriptions ({self.config.max_subscriptions_per_session}) exceeded for session",
                )
            )
        if uri not in session.subscriptions:
            await self.session_store.update(
                session.session_id,
                owner_id,
                subscriptions=session.subscriptions | {uri},
            )
        if uri.startswith("skill://") and self._skills_binding is not None and self._skills_binding.has_authorization:
            now = time.time_ns() // 1_000_000
            if now >= self._session_skill_cleanup_at:
                self._session_skill_subscribers = {
                    key: item for key, item in self._session_skill_subscribers.items() if item[0] > now
                }
                self._session_skill_cleanup_at = now + 60_000
            self._session_skill_subscribers[(session.session_id, uri)] = (session.expires_at_unix_ms, context)
        return {}

    async def _handle_resources_unsubscribe(
        self, params: dict[str, Any] | None, context: AgentContext
    ) -> dict[str, Any]:
        """Unsubscribe a session from resource updates idempotently."""
        session, owner_id = await self._require_initialized_session(context)
        if params is None or not isinstance(params.get("uri"), str) or not params["uri"]:
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message="Missing required 'uri' in resources/unsubscribe parameters")
            )
        uri = str(params["uri"])
        self._session_skill_subscribers.pop((session.session_id, uri), None)
        if uri in session.subscriptions:
            await self.session_store.update(
                session.session_id,
                owner_id,
                subscriptions=session.subscriptions - {uri},
            )
        return {}

    async def _handle_resources_templates_list(
        self, params: dict[str, Any] | None, context: AgentContext
    ) -> dict[str, Any]:
        """List registered resource URI templates and skill templates with cursor pagination."""
        cursor = params.get("cursor") if params is not None else None
        templates = self._combined_resource_templates()
        scopes = self._catalog_scopes(params, context)
        if scopes:
            templates = [entry for entry in templates if all(entry.uriTemplate in scope.resources for scope in scopes)]
        page = paginate_sequence(templates, cursor=cursor, page_size=50)

        tmpl_dicts = [self._serialize_template_entry(t) for t in page.items]

        res: dict[str, Any] = {"resourceTemplates": tmpl_dicts}
        if page.next_cursor is not None:
            res["nextCursor"] = page.next_cursor
        return self._with_meta("resources/templates/list", res, cacheable=True, context=context)

    async def _handle_prompts_list(self, params: dict[str, Any] | None, context: AgentContext) -> dict[str, Any]:
        """List registered prompt templates and opt-in skill prompts with cursor pagination."""
        cursor = params.get("cursor") if params is not None else None
        prompts_map = await self._acombined_prompts_map(context)
        prompts = [prompts_map[k] for k in sorted(prompts_map.keys())]
        page = paginate_sequence(prompts, cursor=cursor, page_size=50)

        prompt_dicts: list[dict[str, Any]] = [
            {
                "name": p.name,
                "description": p.description,
                "arguments": [
                    {"name": a.name, "description": a.description, "required": a.required} for a in p.arguments
                ],
            }
            for p in page.items
        ]

        res: dict[str, Any] = {"prompts": prompt_dicts}
        if page.next_cursor is not None:
            res["nextCursor"] = page.next_cursor
        return self._with_meta("prompts/list", res, cacheable=True, context=context)

    async def _handle_prompts_get(self, params: dict[str, Any] | None, context: AgentContext) -> dict[str, Any]:
        """Retrieve and instantiate an MCP prompt template."""
        if params is None or "name" not in params:
            msg = "Missing required 'name' in prompts/get parameters"
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=msg))

        prompt_name = str(params["name"])
        arguments = params.get("arguments", {})
        if not isinstance(arguments, dict):
            arguments = {}

        with self.telemetry.span_prompt(prompt_name):
            prompt_entry = (await self._acombined_prompts_map(context)).get(prompt_name)
            if prompt_entry is None:
                msg = f"Prompt not found: {prompt_name}"
                raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=msg))

            stateless = bool(context.metadata.get("mcp_stateless_mode"))
            resumed_prompt = await self._consume_continuation("prompts/get", params, context)
            if isinstance(resumed_prompt, dict):
                return resumed_prompt
            exec_ctx = self._context_with_continuation(
                context, resumed_prompt if isinstance(resumed_prompt, MCPStepContinuation) else None
            )
            messages: list[dict[str, Any]] = []
            if prompt_entry.getter is not None:
                try:
                    raw_messages = await self._invoke_with_context(prompt_entry.getter, exec_ctx, context, **arguments)
                    rounds = 0
                    while isinstance(raw_messages, MCPInputRequired):
                        if (
                            not stateless
                            and self._has_stateful_request_channel(context)
                            and raw_messages.input_requests
                        ):
                            rounds += 1
                            self._check_stateful_input_rounds(rounds)
                            fulfilled = await self._fulfill_stateful_input_requests(
                                context, raw_messages, timeout_s=self.config.confirmation_timeout_seconds
                            )
                            exec_ctx = self._context_with_continuation(context, fulfilled)
                            raw_messages = await self._invoke_with_context(
                                prompt_entry.getter, exec_ctx, context, **arguments
                            )
                            continue
                        return await self._issue_continuation("prompts/get", params, context, raw_messages)
                except JSONRPCException:
                    raise
                except ToolArgumentError as exc:
                    raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=str(exc))) from exc
                except (PermissionDeniedError, RateLimitExceededError, BudgetExceededError) as exc:
                    self._raise_guard_error(prompt_name, exc)
                except Exception as exc:
                    logger.exception("Unexpected error rendering prompt '%s'", prompt_name)
                    raise JSONRPCException(
                        JSONRPCError(code=INTERNAL_ERROR, message="Prompt rendering failed")
                    ) from exc
                for m in raw_messages:
                    if isinstance(m, PromptMessage):
                        messages.append({"role": m.role, "content": self._format_content(m.content)})
                    elif isinstance(m, dict):
                        msg_content = m.get("content")
                        if isinstance(msg_content, Mapping):
                            self._check_raw_content_blob_size(msg_content)
                        messages.append(m)

            return self._with_meta(
                "prompts/get",
                {
                    "description": prompt_entry.description,
                    "messages": messages,
                },
                context=context,
            )

    async def _handle_completion(self, params: dict[str, Any] | None, context: AgentContext) -> dict[str, Any]:
        """Handle argument completion request."""
        if params is None:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Invalid completion params"))
        ref = params.get("ref")
        argument = params.get("argument")
        if not isinstance(ref, Mapping) or not isinstance(argument, Mapping):
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message="Missing 'ref' or 'argument' in completion/complete")
            )
        ref_type = ref.get("type")
        if ref_type == "ref/prompt":
            ref_name = ref.get("name")
        elif ref_type == "ref/resource":
            ref_name = ref.get("uri")
        else:
            ref_name = ref.get("name") or ref.get("uri")
        if not isinstance(ref_name, str) or not ref_name:
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message="Missing completion reference 'name' or 'uri'")
            )
        arg_name = argument.get("name")
        if not isinstance(arg_name, str) or not arg_name:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Missing completion argument 'name'"))
        arg_value = str(argument.get("value", ""))
        completion = self.registry.get_completion_shape(ref_name)
        if completion is None:
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message=f"Unknown completion reference: {ref_name}")
            )
        callback, shape = completion
        raw_result = await self._invoke_completion_callback(callback, shape, ref_name, arg_name, arg_value, context)
        if isinstance(raw_result, Mapping):
            raw_values = [str(v) for v in raw_result.get("values", ())]
            total_raw = raw_result.get("total")
            total = (
                int(total_raw) if isinstance(total_raw, int) and not isinstance(total_raw, bool) else len(raw_values)
            )
            values = raw_values[:100]
            explicit_more = raw_result.get("hasMore", raw_result.get("has_more"))
            has_more = bool(len(raw_values) > 100 or explicit_more or total > len(values))
        else:
            raw_values = [str(v) for v in raw_result] if raw_result is not None else []
            total = len(raw_values)
            values = raw_values[:100]
            has_more = total > 100
        return self._with_meta(
            "completion/complete",
            {"completion": {"values": values, "total": total, "hasMore": has_more}},
            context=context,
        )

    async def _invoke_completion_callback(
        self,
        callback: Callable[..., Any],
        shape: CallableShape,
        ref_name: str,
        arg_name: str,
        arg_value: str,
        context: AgentContext,
    ) -> Any:
        """Call a completion callback in the form its stored call shape accepts."""
        if shape is UNKNOWN_CALL_SHAPE:
            raw = callback(arg_name, arg_value)
        else:
            positional = shape.positional
            has_varargs = shape.has_varargs
            if len(positional) >= 3:
                if positional[2] in ("ctx", "context"):
                    raw = callback(arg_name, arg_value, context)
                else:
                    raw = callback(ref_name, arg_name, arg_value)
            elif len(positional) == 2 or has_varargs:
                raw = callback(arg_name, arg_value)
            elif len(positional) == 1:
                raw = callback(arg_value)
            else:
                raw = callback()
        if inspect.isawaitable(raw):
            raw = await raw
        return raw

    @staticmethod
    def _check_stateful_input_rounds(rounds: int) -> None:
        if rounds > MAX_STATEFUL_INPUT_ROUNDS:
            raise JSONRPCException(
                JSONRPCError(
                    code=INTERNAL_ERROR,
                    message="Exceeded maximum stateful MCP input request rounds",
                )
            )


class SkillHandlers(CoreBase):
    """Skills listing, inspection, file read, and directory read handlers for ``MCPCore``."""

    async def _slug_skills(
        self,
        context: AgentContext,
        *,
        tags: Sequence[str] | None = None,
        query: str | None = None,
    ) -> list[Skill]:
        if not self.config.skills_enabled or self.skill_catalog is None:
            return []
        skills = await self.skill_catalog.alist_skills(context, tags=tags, query=query)
        binding = self._skills_binding
        if binding is None or not binding.has_authorization:
            return skills
        return [skill for skill in skills if await binding.can_view_slug_skill(skill, context)]

    async def _handle_skills_list(self, params: dict[str, Any] | None, context: AgentContext) -> dict[str, Any]:
        """List discovered skills from the configured skill catalog with filtering and pagination."""
        if self.skill_catalog is None:
            return self._with_meta("skills/list", {"skills": []}, cacheable=True, context=context)

        cursor: str | None = None
        parsed_tags: list[str] | None = None
        parsed_query: str | None = None
        if params is not None:
            raw_cursor = params.get("cursor")
            cursor = str(raw_cursor) if raw_cursor is not None else None
            raw_tags = params.get("tags")
            if raw_tags is not None:
                if isinstance(raw_tags, str):
                    parsed_tags = [raw_tags]
                elif isinstance(raw_tags, Sequence) and not isinstance(raw_tags, bytes):
                    parsed_tags = [str(t) for t in raw_tags]
                else:
                    raise JSONRPCException(
                        JSONRPCError(code=INVALID_PARAMS, message="Invalid 'tags' parameter in skills/list")
                    )
            raw_query = params.get("query")
            if raw_query is not None:
                if not isinstance(raw_query, str):
                    raise JSONRPCException(
                        JSONRPCError(code=INVALID_PARAMS, message="Invalid 'query' parameter in skills/list")
                    )
                parsed_query = raw_query

        skills = await self._slug_skills(context, tags=parsed_tags, query=parsed_query)
        page = paginate_sequence(skills, cursor=cursor, page_size=50)
        skill_items: list[dict[str, Any]] = []
        for s in page.items:
            entry: dict[str, Any] = {
                "name": s.name,
                "description": s.description,
                "files": sorted(s.files.keys()),
                "frontmatter": s.frontmatter,
            }
            if s.title:
                entry["title"] = s.title
            if s.tags:
                entry["tags"] = list(s.tags)
            if s.icons:
                entry["icons"] = [icon.to_mcp_dict() for icon in s.icons]
            if s.meta:
                entry["_meta"] = dict(s.meta)
            skill_items.append(entry)

        payload: dict[str, Any] = {"skills": skill_items}
        if page.next_cursor is not None:
            payload["nextCursor"] = page.next_cursor
        return self._with_meta("skills/list", payload, cacheable=True, context=context)

    async def _handle_skills_get(self, params: dict[str, Any] | None, context: AgentContext) -> dict[str, Any]:
        """Retrieve complete skill package details by name or uri."""
        if params is None:
            msg = "Missing required parameters in skills/get"
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=msg))
        skill_name = params.get("name") or params.get("uri")
        if not skill_name:
            msg = "Missing required 'name' or 'uri' in skills/get parameters"
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=msg))
        if self.skill_catalog is None:
            msg = "Skill catalog not configured"
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=msg))
        skill = await self.skill_catalog.aget_skill(context, str(skill_name))
        binding = self._skills_binding
        if skill is None or (
            binding is not None and binding.has_authorization and not await binding.can_view_slug_skill(skill, context)
        ):
            msg = "Skill is unavailable"
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=msg))
        files_summary = {
            k: {"digest": f.digest, "sizeBytes": f.size_bytes, "mimeType": f.mime_type} for k, f in skill.files.items()
        }
        skill_payload: dict[str, Any] = {
            "name": skill.name,
            "description": skill.description,
            "body": skill.body,
            "files": files_summary,
            "frontmatter": skill.frontmatter,
        }
        if skill.title:
            skill_payload["title"] = skill.title
        if skill.tags:
            skill_payload["tags"] = list(skill.tags)
        if skill.icons:
            skill_payload["icons"] = [icon.to_mcp_dict() for icon in skill.icons]
        if skill.meta:
            skill_payload["_meta"] = dict(skill.meta)
        return self._with_meta("skills/get", {"skill": skill_payload}, context=context)

    async def _handle_skills_read_file(self, params: dict[str, Any] | None, context: AgentContext) -> dict[str, Any]:
        """Read a verified file inside a configured skill package (SEP-2640 ``skills/read_file``)."""
        if params is None:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Missing parameters in skills/read_file"))
        if self.skill_catalog is None:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Skill catalog not configured"))

        raw_uri = params.get("uri")
        if raw_uri is not None:
            if (
                not isinstance(raw_uri, str)
                or not raw_uri.startswith(SKILL_URI_PREFIX)
                or has_invalid_skill_uri_chars(raw_uri)
            ):
                raise JSONRPCException(
                    JSONRPCError(code=INVALID_PARAMS, message="Invalid 'uri' parameter in skills/read_file")
                )
            uri = raw_uri
        else:
            raw_name = params.get("name")
            raw_path = params.get("path", SKILL_FILE_NAME)
            if (
                not isinstance(raw_name, str)
                or not raw_name
                or "/" in raw_name
                or has_invalid_skill_uri_chars(raw_name)
                or contains_control_or_whitespace(raw_name)
                or raw_name in {".", ".."}
            ):
                raise JSONRPCException(
                    JSONRPCError(code=INVALID_PARAMS, message="Missing or invalid 'name' in skills/read_file")
                )
            if (
                not isinstance(raw_path, str)
                or not raw_path
                or raw_path.startswith("/")
                or has_invalid_skill_uri_chars(raw_path)
                or any(seg in {"", ".", ".."} for seg in raw_path.split("/"))
            ):
                raise JSONRPCException(
                    JSONRPCError(code=INVALID_PARAMS, message="Invalid 'path' parameter in skills/read_file")
                )
            uri = f"{SKILL_URI_PREFIX}{raw_name}/{raw_path}"

        binding = self._skills_binding
        if binding is not None and binding.has_authorization:
            allowed = await binding.can_read_slug_resource(uri, context) or await binding.can_read_resource(
                uri, context
            )
            if not allowed:
                raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Skill file is unavailable"))

        if (
            context.metadata.get("mcp_stateless_mode")
            and binding is not None
            and raw_uri
            and await binding.can_read_resource(uri, context)
        ):
            return await binding.read_resource({"uri": uri}, context)

        try:
            descriptor = await self.skill_catalog.aget_file_descriptor(context, uri)
            file_bytes = await self.skill_catalog.aread_file(context, uri)
        except SkillAccessError as exc:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=str(exc))) from exc
        except (KeyError, OSError, FileNotFoundError) as exc:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Skill file is unavailable")) from exc
        except Exception as exc:
            logger.exception("Unexpected error reading skill file '%s'", uri)
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Skill resource read failed")) from exc

        mime_type = "text/markdown"
        content_meta: dict[str, Any] | None = None
        if descriptor is not None:
            skill_obj, skill_file, subpath = descriptor
            if skill_file is not None:
                mime_type = skill_file.mime_type
            else:
                guessed, _ = mimetypes.guess_type(uri)
                mime_type = guessed or "text/markdown"
            if subpath == SKILL_FILE_NAME and skill_obj.meta:
                content_meta = dict(skill_obj.meta)
        else:
            guessed, _ = mimetypes.guess_type(uri)
            mime_type = guessed or "text/markdown"

        content_item: dict[str, Any] = {"uri": uri, "mimeType": mime_type}
        if self._is_binary_mime(mime_type):
            content_item["blob"] = base64.b64encode(file_bytes).decode("ascii")
        else:
            try:
                content_item["text"] = file_bytes.decode("utf-8")
            except UnicodeDecodeError:
                content_item["blob"] = base64.b64encode(file_bytes).decode("ascii")
        if content_meta:
            content_item["_meta"] = content_meta
        return self._with_meta("skills/read_file", {"contents": [content_item]}, context=context)

    async def _handle_resources_directory_read(
        self, params: dict[str, Any] | None, context: AgentContext
    ) -> dict[str, Any]:
        """Read directory listing for a skill package URI."""
        if params is None or "uri" not in params:
            msg = "Missing required 'uri' in resources/directory/read parameters"
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=msg))
        if self.skill_catalog is None:
            return self._with_meta("resources/directory/read", {"files": []}, context=context)
        uri = str(params["uri"])
        binding = self._skills_binding
        if binding is not None and binding.has_authorization and not await binding.can_read_slug_resource(uri, context):
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Skill directory is unavailable"))
        try:
            files = await self.skill_catalog.aread_directory(context, uri)
        except SkillAccessError as exc:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=str(exc))) from exc
        return self._with_meta("resources/directory/read", {"files": files}, context=context)
