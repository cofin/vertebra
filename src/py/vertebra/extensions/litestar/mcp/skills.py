"""Bounded ObjectStore skill manifests for the upstream Litestar MCP catalog."""

from __future__ import annotations

import hashlib
import inspect
from threading import Lock
from typing import TYPE_CHECKING, Any

import anyio

from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from litestar import Request
    from litestar_mcp import Skill, SkillFile
    from litestar_mcp.mcp.skills import SkillCatalog


class ObjectStoreSkillSource:
    """Serve indexed skill versions with bounded, digest-verified object reads."""

    __slots__ = (
        "_catalogs",
        "_integrity_error",
        "_lock",
        "_max_bytes_per_skill",
        "_max_files_per_skill",
        "_prefix",
        "_skills",
        "_skills_by_name",
        "_store",
    )

    def __init__(
        self,
        store: Any,
        *,
        prefix: str = "skills",
        max_files_per_skill: int = 512,
        max_bytes_per_skill: int = 16_777_216,
    ) -> None:
        """Initialize an index over the configured object storage key prefix."""
        module = ensure_module("litestar_mcp", package="litestar-mcp")
        self._integrity_error = module.SkillIntegrityError
        self._store = store
        self._prefix = prefix.strip("/")
        self._max_files_per_skill = max(1, max_files_per_skill)
        self._max_bytes_per_skill = max(1, max_bytes_per_skill)
        self._lock = Lock()
        self._skills: tuple[Skill, ...] = ()
        self._skills_by_name: dict[str, Skill] = {}
        self._catalogs: list[SkillCatalog] = []

    @property
    def prefix(self) -> str:
        """Return the configured object storage key prefix."""
        return self._prefix

    @property
    def skills(self) -> tuple[Skill, ...]:
        """Return the current immutable catalog snapshot in name order."""
        with self._lock:
            return self._skills

    def bind_catalog(self, catalog: SkillCatalog) -> None:
        """Publish change notifications through a catalog owning this source."""
        with self._lock:
            if catalog not in self._catalogs:
                self._catalogs.append(catalog)

    def register_skill(self, skill: Skill) -> None:
        """Register a validated manifest and replace the current snapshot atomically."""
        self._validate_manifest(skill)
        with self._lock:
            self._skills_by_name[skill.name] = skill
            self._refresh_snapshot()

    async def update_skill(self, skill: Skill) -> None:
        """Register an updated manifest and notify subscribed catalog readers."""
        self.register_skill(skill)
        await self._notify_catalogs()

    async def remove_skill(self, name: str) -> bool:
        """Remove the indexed skill and notify catalog readers if it existed."""
        with self._lock:
            if self._skills_by_name.pop(name, None) is None:
                return False
            self._refresh_snapshot()
        await self._notify_catalogs()
        return True

    async def list_skills(self, request: Request[Any, Any, Any], /) -> Sequence[Skill]:
        """Return the current skill snapshot."""
        return self.skills

    async def get_skill(self, request: Request[Any, Any, Any], name: str, /) -> Skill | None:
        """Return the current skill matching the indexed name."""
        with self._lock:
            return self._skills_by_name.get(name)

    async def read_file(self, request: Request[Any, Any, Any], skill: Skill, file: SkillFile, /) -> bytes:
        """Read only the selected manifest entry and verify its byte length and digest."""
        self._validate_manifest(skill)
        if file not in skill.files:
            raise LookupError(f"Skill file is absent from its manifest: {file.uri}")
        path = file.uri.removeprefix("skill://")
        key = f"{self._prefix}/{path}" if self._prefix else path
        head = getattr(self._store, "head", None)
        get_range = getattr(self._store, "get_range", None)
        if callable(head) and callable(get_range):
            metadata = await self._read(head, key)
            if metadata is None:
                raise LookupError(f"Skill file not found in storage: {key}")
            if metadata.size != file.size:
                raise self._integrity_error(f"Skill file size mismatch for {file.uri}")
            raw = await self._read(get_range, key, 0, file.size) if file.size else b""
        else:
            get = getattr(self._store, "get", None)
            raw = await self._read(get, key) if callable(get) else None
        if raw is None:
            raise LookupError(f"Skill file not found in storage: {key}")
        if len(raw) != file.size:
            raise self._integrity_error(f"Skill file size mismatch for {file.uri}")
        data = bytes(raw)
        if f"sha256:{hashlib.sha256(data).hexdigest()}" != file.digest:
            raise self._integrity_error(f"Skill file digest mismatch for {file.uri}")
        return data

    async def _notify_catalogs(self) -> None:
        with self._lock:
            catalogs = tuple(self._catalogs)
        for catalog in catalogs:
            await catalog.notify_list_changed()

    def _validate_manifest(self, skill: Skill) -> None:
        if len(skill.files) > self._max_files_per_skill:
            raise self._integrity_error(f"Skill {skill.name} exceeds its file count limit")
        if sum(file.size for file in skill.files) > self._max_bytes_per_skill:
            raise self._integrity_error(f"Skill {skill.name} exceeds its aggregate byte limit")

    def _refresh_snapshot(self) -> None:
        self._skills = tuple(self._skills_by_name[name] for name in sorted(self._skills_by_name))

    @staticmethod
    async def _read(get: Callable[..., Any], *args: Any) -> Any:
        if inspect.iscoroutinefunction(get):
            return await get(*args)
        value = await anyio.to_thread.run_sync(get, *args)
        return await value if inspect.isawaitable(value) else value
