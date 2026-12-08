"""Skills catalog and directory read handler mixin for ``MCPCore``."""

from __future__ import annotations

import base64
import mimetypes
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

from vertebra.agent.core.cursor import paginate_sequence
from vertebra.agent.core.jsonrpc import INVALID_PARAMS, JSONRPCError, JSONRPCException
from vertebra.agent.mcp._core.base import CoreBase, logger
from vertebra.agent.mcp.skills import (
    SKILL_FILE_NAME,
    SKILL_URI_PREFIX,
    Skill,
    SkillAccessError,
    has_invalid_skill_uri_chars,
)
from vertebra.utils.validation import contains_control_or_whitespace

if TYPE_CHECKING:
    from vertebra.agent.core.context import AgentContext

__all__ = ("SkillHandlers",)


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
