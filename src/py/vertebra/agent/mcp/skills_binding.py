"""Project an on-server SkillCatalog onto the pinned MCP Skills beta protocol."""

from __future__ import annotations

import base64
import re
from collections.abc import Mapping, Sequence
from typing import Any
from urllib.parse import quote, unquote

import msgspec

from vertebra.agent.core._async import maybe_await
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.cursor import paginate_sequence
from vertebra.agent.core.jsonrpc import INVALID_PARAMS, JSONRPCError, JSONRPCException
from vertebra.agent.mcp.extensions import ExtensionBinding
from vertebra.agent.mcp.models import SKILLS_EXTENSION, ResourceEntry
from vertebra.agent.mcp.skills import (
    SKILL_FILE_NAME,
    SKILL_URI_PREFIX,
    AsyncSkillSource,
    Skill,
    SkillAccessError,
    SkillCatalog,
    SkillFile,
    SkillIntegrityError,
    SkillResourceAuthorizer,
    describe_skill_file,
    is_json_skill_metadata,
    parse_skill_frontmatter,
)
from vertebra.utils.serializers import encode_json

__all__ = ("SkillsBinding",)


class SkillsBinding:
    """Project and authorize URI-addressed local skill resources for stateless MCP.

    Packages, nested-file merges, resource maps, and manifest entries are built once per
    ``SkillCatalog.generation`` and reused until the catalog changes.
    """

    def __init__(self, catalog: SkillCatalog, *, authorize: SkillResourceAuthorizer | None = None) -> None:
        self.catalog = catalog
        self.authorize = authorize if authorize is not None else catalog.config.authorize if catalog.config else None
        self._package_index: _PackageIndex | None = None
        catalog.add_listener(self._clear_index)

    @property
    def capability_settings(self) -> dict[str, bool]:
        """Return the directory capability when configured."""
        return {"directoryRead": True} if self.catalog.directory_read else {}

    @property
    def has_authorization(self) -> bool:
        """Report whether exposure must pass an application visibility policy."""
        return self.authorize is not None

    def binding(self) -> ExtensionBinding:
        """Build the stateless extension registry entry for this catalog."""
        methods = {"skills/list": self.list_skills, "skills/get": self.get_skill}
        if self.catalog.directory_read:
            methods["resources/directory/read"] = self.read_directory
        return ExtensionBinding(
            identifier=SKILLS_EXTENSION,
            revision=_REVISION,
            source=_SOURCE,
            advertised_settings=self.capability_settings,
            methods=methods,
            require_peer_opt_in=False,
        )

    async def list_skills(self, params: Mapping[str, Any], context: AgentContext) -> dict[str, Any]:
        """Return a page of complete, authorized catalog manifests."""
        index = await self._aindex(context)
        visible = await self._visible(index, context)
        return _page_result(
            "skills",
            [dict(index.entries[(*package.root, SKILL_FILE_NAME)]) for package in visible.packages],
            params,
        )

    async def get_skill(self, params: Mapping[str, Any], context: AgentContext) -> dict[str, Any]:
        """Return the full manifest for a canonical SKILL.md URI."""
        path = _requested_path(params)
        index = await self._aindex(context)
        entry = index.entries.get(path)
        if entry is not None:
            package = index.files[path][0]
            if path == (*package.root, SKILL_FILE_NAME) and any(
                item is package for item in (await self._visible(index, context)).packages
            ):
                return _result(skill=dict(entry))
        raise _invalid("Skill resource is unavailable")

    async def resource_entries(self, context: AgentContext) -> list[ResourceEntry]:
        """Return authorized file descriptors for the core resources/list handler."""
        index = await self._aindex(context)
        if self.authorize is None:
            return list(index.resources)
        files = (await self._visible(index, context)).files
        return [_resource_entry(path, *files[path]) for path in sorted(files)]

    async def can_read_resource(self, uri: object, context: AgentContext) -> bool:
        """Check the same file boundary for subscriptions and delivery."""
        if not isinstance(uri, str):
            return False
        try:
            path = _requested_path({"uri": uri})
        except JSONRPCException:
            return False
        return path in (await self._visible(await self._aindex(context), context)).files

    async def can_read_slug_resource(self, uri: object, context: AgentContext) -> bool:
        """Authorize a slug-addressed resource without changing its wire shape."""
        if not isinstance(uri, str) or not uri.startswith(SKILL_URI_PREFIX):
            return False
        relative = _segments(uri.removeprefix(SKILL_URI_PREFIX).strip("/"))
        if relative is None or (skill := await self.catalog.aget_skill(context, relative[0])) is None:
            return False
        if len(relative) > 1:
            path = "/".join(relative[1:])
            if (
                path not in skill.files
                and path != SKILL_FILE_NAME
                and not any(item.startswith(f"{path}/") for item in skill.files)
            ):
                return False
        return await self.can_view_slug_skill(skill, context)

    async def can_view_slug_skill(self, skill: Skill, context: AgentContext) -> bool:
        """Use canonical URI authorization for a slug-addressed skill projection."""
        root = _segments(skill.resource_path or skill.name)
        if root is None or not await self._allowed(context, (*root, SKILL_FILE_NAME)):
            return False
        for path in skill.files:
            if path == SKILL_FILE_NAME:
                continue
            relative = _segments(path)
            if relative is None or not await self._allowed(context, (*root, *relative)):
                return False
        return True

    async def read_resource(self, params: Mapping[str, Any], context: AgentContext) -> dict[str, Any]:
        """Return the exact verified bytes of a file in an authorized skill."""
        path = _requested_path(params)
        entry = (await self._visible(await self._aindex(context), context)).files.get(path)
        if entry is None:
            raise _invalid("Skill resource is unavailable")
        package, descriptor = entry
        uri = _uri(path)
        try:
            content = await self.catalog.aread_descriptor(
                context,
                uri,
                package.skill,
                descriptor,
                source=package.source,
            )
        except SkillIntegrityError as exc:
            raise _invalid("Skill resource integrity check failed") from exc
        except (OSError, SkillAccessError) as exc:
            raise _invalid("Skill resource is unavailable") from exc
        resource = _resource_entry(path, package, descriptor)
        mime_type = resource.mimeType
        item: dict[str, Any] = {"uri": uri, "mimeType": mime_type}
        if mime_type.startswith(("text/", "application/json", "application/xml")):
            try:
                item["text"] = content.decode("utf-8")
            except UnicodeDecodeError:
                item["blob"] = base64.b64encode(content).decode("ascii")
        else:
            item["blob"] = base64.b64encode(content).decode("ascii")
        if resource.meta:
            item["_meta"] = resource.meta
        return _result(contents=[item])

    async def read_directory(self, params: Mapping[str, Any], context: AgentContext) -> dict[str, Any]:
        """Return only immediate file and directory children of an authorized directory."""
        path = _requested_path(params)
        if not self.catalog.directory_read or not await self._allowed(context, path):
            raise _invalid("Skill directory is unavailable")
        index = await self._aindex(context)
        visible = await self._visible(index, context)
        files = visible.files
        dirs = (
            index.directories
            if self.authorize is None
            else frozenset(directory for item in visible.packages for directory in item.directories)
        )
        if path not in dirs or path in files:
            raise _invalid("Skill directory is unavailable")
        depth = len(path) + 1
        children: list[dict[str, Any]] = []
        for child in sorted(dirs.union(files)):
            if len(child) != depth or child[:-1] != path or not await self._allowed(context, child):
                continue
            if child in files:
                package, descriptor = files[child]
                resource = _resource_entry(child, package, descriptor)
                entry: dict[str, Any] = {
                    "uri": resource.uri,
                    "name": resource.name,
                    "mimeType": resource.mimeType,
                    "size": descriptor.size_bytes,
                }
                if resource.description:
                    entry["description"] = resource.description
                if resource.title:
                    entry["title"] = resource.title
                if resource.icons:
                    entry["icons"] = [icon.to_mcp_dict() for icon in resource.icons]
                if resource.meta:
                    entry["_meta"] = resource.meta
            else:
                entry = {"uri": _uri(child), "name": child[-1], "mimeType": "inode/directory"}
            children.append(entry)
        return _page_result("resources", children, params)

    async def _allowed(self, context: AgentContext, path: _Path) -> bool:
        if self.authorize is None:
            return True
        return await maybe_await(self.authorize(context, _uri(path)))

    def _clear_index(self) -> None:
        self._package_index = None

    def _index(self) -> _PackageIndex:
        """Return the package index for the current catalog generation, building it when stale."""
        index = self._package_index
        generation = self.catalog.generation
        if index is None or index.generation != generation:
            index = self._build_index(generation, [(skill, None) for skill in self.catalog.list_wire_skills()])
            self._package_index = index
        return index

    async def _aindex(self, context: AgentContext) -> _PackageIndex:
        """Return a per-request index when dynamic async sources are present, else the cached index."""
        if not self.catalog.has_dynamic_sources:
            return self._index()
        return self._build_index(
            self.catalog.generation,
            await self.catalog._acollect_wire_skills_with_sources(context),
        )

    async def _visible(self, index: _PackageIndex, context: AgentContext) -> _Visible:
        """Filter indexed packages through the authorizer without rebuilding any package."""
        if self.authorize is None:
            return _Visible(index.packages, index.files)
        visible: list[_Package] = []
        for package in index.packages:
            for path in package.files:
                if not await self._allowed(context, path):
                    break
            else:
                visible.append(package)
        return _Visible(tuple(visible), _resource_files(visible))

    @classmethod
    def _build_index(
        cls,
        generation: int,
        skills: Sequence[tuple[Skill, AsyncSkillSource | None]],
    ) -> _PackageIndex:
        """Build packages, merge nested files, and derive every map for one catalog generation."""
        packages = sorted(
            (package for skill, source in skills if (package := cls._package(skill, source=source)) is not None),
            key=lambda package: package.root,
        )
        conflicted = cls._include_nested_files(packages)
        survivors = tuple(
            package
            for package in packages
            if cls._valid_manifest(package) and package.files.keys().isdisjoint(conflicted)
        )
        files = _resource_files(survivors)
        return _PackageIndex(
            generation=generation,
            packages=survivors,
            conflicted=frozenset(conflicted),
            files=files,
            directories=frozenset(directory for package in survivors for directory in package.directories),
            entries={(*package.root, SKILL_FILE_NAME): cls._entry(package) for package in survivors},
            resources=tuple(_resource_entry(path, *files[path]) for path in sorted(files)),
        )

    @staticmethod
    def _package(skill: Skill, *, source: AsyncSkillSource | None = None) -> _Package | None:
        if not skill.manifest_complete or not (root := _segments(skill.resource_path or skill.name)):
            return None
        if len(skill.name) > 64 or not _SKILL_NAME.fullmatch(skill.name) or root[-1] != skill.name:
            return None
        frontmatter = dict(skill.frontmatter)
        descriptors = dict(skill.files)
        document = descriptors.get(SKILL_FILE_NAME)
        if document is None:
            frontmatter.setdefault("name", skill.name)
            frontmatter.setdefault("description", skill.description)
            if not is_json_skill_metadata(frontmatter):
                return None
            fields = "\n".join(f"{encode_json(key)}: {encode_json(value)}" for key, value in frontmatter.items())
            descriptors[SKILL_FILE_NAME] = describe_skill_file(
                SKILL_FILE_NAME, f"---\n{fields}\n---\n{skill.body}".encode()
            )
        elif document.content_bytes is not None:
            try:
                frontmatter, _ = parse_skill_frontmatter(document.content_bytes.decode())
            except UnicodeDecodeError:
                return None
        if (
            frontmatter.get("name") != skill.name
            or not isinstance(frontmatter.get("description"), str)
            or not is_json_skill_metadata(frontmatter)
        ):
            return None
        if not frontmatter["description"].strip():
            return None
        files: dict[_Path, SkillFile] = {}
        dirs = {root[:length] for length in range(1, len(root) + 1)}
        for relative, descriptor in descriptors.items():
            segments = _segments(relative)
            if segments is None or descriptor.size_bytes < 0 or not _DIGEST.fullmatch(descriptor.digest):
                return None
            path = (*root, *segments)
            files[path] = descriptor
            dirs.update(path[:length] for length in range(len(root) + 1, len(path)))
        for directory in skill.directories:
            if segments := _segments(directory):
                dirs.add((*root, *segments))
        return _Package(skill, root, frontmatter, files, dirs, source)

    @staticmethod
    def _include_nested_files(packages: list[_Package]) -> set[_Path]:
        by_root = {package.root: package for package in packages}
        conflicts: set[_Path] = set()
        for package in reversed(packages):
            for depth in range(len(package.root) - 1, 0, -1):
                if (parent := by_root.get(package.root[:depth])) is None:
                    continue
                parent.directories.update(package.directories)
                for path, descriptor in package.files.items():
                    existing = parent.files.setdefault(path, descriptor)
                    if (existing.digest, existing.size_bytes) != (descriptor.digest, descriptor.size_bytes):
                        conflicts.add(path)
                break
        return conflicts

    @staticmethod
    def _valid_manifest(package: _Package) -> bool:
        return package.directories.isdisjoint(package.files) and (
            package.skill.dynamic_resources
            or (
                len(package.files) <= _MAX_RESOURCES
                and sum(descriptor.size_bytes for descriptor in package.files.values()) <= _MAX_BYTES
            )
        )

    @staticmethod
    def _entry(package: _Package) -> dict[str, Any]:
        result: dict[str, Any] = {
            "uri": _uri((*package.root, SKILL_FILE_NAME)),
            "frontmatter": package.frontmatter,
            "resources": "dynamic"
            if package.skill.dynamic_resources
            else [
                {"uri": _uri(path), "digest": descriptor.digest, "size": descriptor.size_bytes}
                for path, descriptor in sorted(package.files.items())
            ],
        }
        if meta := _namespaced_meta(package.skill):
            result["_meta"] = meta
        return result


_REVISION = "ba23984ab9859c88663d1ce1d93fa81942cae5a2"
_SOURCE = f"https://github.com/modelcontextprotocol/ext-skills/blob/{_REVISION}/specification/beta/skills.mdx"
_META_PREFIX = "io.modelcontextprotocol.skills/"
_SKILL_NAME = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*")
_MAX_RESOURCES = 512
_MAX_BYTES = 16 * 1024 * 1024
_DIGEST = re.compile(r"sha256:[0-9a-f]{64}")

type _Path = tuple[str, ...]


class _Package(msgspec.Struct, frozen=True, gc=False):
    skill: Skill
    root: _Path
    frontmatter: dict[str, Any]
    files: dict[_Path, SkillFile]
    directories: set[_Path]
    source: AsyncSkillSource | None = None


class _PackageIndex(msgspec.Struct, frozen=True, gc=False):
    """Packages and derived maps built once per catalog generation."""

    generation: int
    packages: tuple[_Package, ...]
    conflicted: frozenset[_Path]
    files: dict[_Path, tuple[_Package, SkillFile]]
    directories: frozenset[_Path]
    entries: dict[_Path, dict[str, Any]]
    resources: tuple[ResourceEntry, ...]


class _Visible(msgspec.Struct, frozen=True, gc=False):
    """Packages and file map visible to one caller."""

    packages: tuple[_Package, ...]
    files: dict[_Path, tuple[_Package, SkillFile]]


def _resource_files(packages: Sequence[_Package]) -> dict[_Path, tuple[_Package, SkillFile]]:
    return {path: (package, descriptor) for package in packages for path, descriptor in package.files.items()}


def _resource_entry(path: _Path, package: _Package, descriptor: SkillFile) -> ResourceEntry:
    if path == (*package.root, SKILL_FILE_NAME):
        return ResourceEntry(
            uri=_uri(path),
            name=package.skill.name,
            title=package.skill.title,
            description=package.frontmatter["description"],
            mimeType="text/markdown",
            icons=package.skill.icons,
            meta=_namespaced_meta(package.skill),
        )
    return ResourceEntry(uri=_uri(path), name=path[-1], mimeType=descriptor.mime_type)


def _namespaced_meta(skill: Skill) -> dict[str, Any] | None:
    projected = {key: value for key, value in skill.meta.items() if key.startswith(_META_PREFIX)}
    return projected if projected and is_json_skill_metadata(projected) else None


def _segments(path: str) -> _Path | None:
    pieces = tuple(path.split("/"))
    if any(
        not piece or piece in {".", ".."} or "\\" in piece or any(ord(ch) < 32 or ord(ch) == 127 for ch in piece)
        for piece in pieces
    ):
        return None
    return pieces


def _uri(path: _Path) -> str:
    return SKILL_URI_PREFIX + "/".join(quote(piece, safe="-._~") for piece in path)


def _requested_path(params: Mapping[str, Any]) -> _Path:
    uri = params.get("uri")
    if isinstance(uri, str) and uri.startswith(SKILL_URI_PREFIX):
        try:
            pieces = _segments(unquote(uri.removeprefix(SKILL_URI_PREFIX), errors="strict"))
            if pieces is not None and _uri(pieces) == uri:
                return pieces
        except UnicodeError:
            pass
    raise _invalid("Expected a canonical skill resource URI")


def _page_result(field: str, items: list[dict[str, Any]], params: Mapping[str, Any]) -> dict[str, Any]:
    cursor = params.get("cursor")
    if cursor is not None and not isinstance(cursor, str):
        raise _invalid("Invalid pagination cursor")
    page = paginate_sequence(items, cursor)
    result = _result(**{field: list(page.items)})
    if page.next_cursor is not None:
        result["nextCursor"] = page.next_cursor
    return result


def _result(**content: Any) -> dict[str, Any]:
    return {"resultType": "complete", **content, "ttlMs": 0, "cacheScope": "private"}


def _invalid(message: str) -> JSONRPCException:
    return JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=message))
