"""Vertebra + Oracle APEX reactive islands, offline HLC sync, and federated DataFusion queries."""

import asyncio
import html
import re
import threading
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Sequence
from typing import Any, Literal

import msgspec

from vertebra.db.adapters.datafusion import DataFusionEngine, TableRegistration
from vertebra.extensions.apex.session import (
    ApexSessionContext,
    OraclePoolLike,
    OracleSessionManager,
    _validate_apex_ident,
)
from vertebra.framework.realtime.live import HybridLogicalClock, LiveState
from vertebra.utils.serializers import encode_json

__all__ = (
    "ApexFederatedQuery",
    "ApexFederatedSource",
    "ApexIslandRegistry",
    "ApexIslandSpec",
    "ApexOfflineMutation",
    "ApexOfflineSyncEngine",
    "ApexOfflineSyncResult",
)

_SAFE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_-]{0,127}$")


class ApexIslandSpec(msgspec.Struct, frozen=True, kw_only=True):
    """Specification for mounting a reactive Vertebra island inside an Oracle APEX region."""

    component_name: str
    region_static_id: str
    live_channel: str | None = None
    bound_page_items: tuple[str, ...] = ()
    props: dict[str, Any] = msgspec.field(default_factory=dict)

    def __post_init__(self) -> None:
        if not _SAFE_IDENT_RE.match(self.component_name):
            raise ValueError(f"Invalid APEX island component_name: {self.component_name!r}")
        if not _SAFE_IDENT_RE.match(self.region_static_id):
            raise ValueError(f"Invalid APEX region_static_id: {self.region_static_id!r}")
        for item_name in self.bound_page_items:
            _validate_apex_ident(item_name, "bound APEX page item identifier")


class ApexIslandRegistry:
    """Renders ``<vertebra-island>`` mounts and synchronizes APEX page items with ``LiveState``."""

    __slots__ = ("_islands",)

    def __init__(self) -> None:
        self._islands: dict[str, ApexIslandSpec] = {}

    @property
    def islands(self) -> dict[str, ApexIslandSpec]:
        """Registered island specifications keyed by ``region_static_id``."""
        return dict(self._islands)

    def register(self, spec: ApexIslandSpec) -> ApexIslandSpec:
        """Register an ``ApexIslandSpec`` for an APEX region static ID."""
        self._islands[spec.region_static_id] = spec
        return spec

    def render_island_html(
        self,
        region_static_id: str,
        context: ApexSessionContext | None = None,
        *,
        extra_props: dict[str, Any] | None = None,
    ) -> str:
        """Render a ``<vertebra-island>`` HTML element hydrated with bound APEX page items."""
        spec = self._islands.get(region_static_id)
        if spec is None:
            raise KeyError(f"Unknown APEX island region_static_id: {region_static_id!r}")
        merged_props: dict[str, Any] = dict(spec.props)
        if context is not None:
            bound_values = {
                item: context.page_items[item] for item in spec.bound_page_items if item in context.page_items
            }
            if bound_values:
                merged_props["pageItems"] = bound_values
            merged_props["apexSession"] = {
                "appId": context.app_id,
                "pageId": context.page_id,
                "sessionId": context.session_id,
                "appUser": context.app_user,
            }
        if extra_props:
            merged_props.update(extra_props)
        attrs = [
            f'data-component="{html.escape(spec.component_name, quote=True)}"',
            f'data-region-id="{html.escape(spec.region_static_id, quote=True)}"',
            f'data-props="{html.escape(encode_json(merged_props), quote=True)}"',
        ]
        if spec.live_channel is not None:
            attrs.append(f'data-live-channel="{html.escape(spec.live_channel, quote=True)}"')
        if spec.bound_page_items:
            attrs.append(f'data-bound-items="{html.escape(",".join(spec.bound_page_items), quote=True)}"')
        return f"<vertebra-island {' '.join(attrs)}></vertebra-island>"

    @staticmethod
    def sync_context_to_live_state(
        context: ApexSessionContext, state: LiveState, *, item_to_field_map: dict[str, str] | None = None
    ) -> list[str]:
        """Push ``ApexSessionContext.page_items`` into a ``LiveState`` instance."""
        updated: list[str] = []
        mapping = item_to_field_map or {item: item.lower() for item in context.page_items}
        for item_name, field_name in mapping.items():
            if item_name in context.page_items:
                setattr(state, field_name, context.page_items[item_name])
                updated.append(field_name)
        return updated

    @staticmethod
    def sync_live_state_to_context(
        state: LiveState, context: ApexSessionContext, *, field_to_item_map: dict[str, str]
    ) -> ApexSessionContext:
        """Project ``LiveState`` fields back into an updated ``ApexSessionContext``."""
        snap = state.snapshot()
        merged_items = dict(context.page_items)
        for field_name, item_name in field_to_item_map.items():
            _validate_apex_ident(item_name, "APEX page item identifier")
            if field_name in snap and snap[field_name] is not None:
                merged_items[item_name] = str(snap[field_name])
        return msgspec.structs.replace(context, page_items=merged_items)


class ApexOfflineMutation(msgspec.Struct, frozen=True, kw_only=True):
    """Client mutation queued while an Oracle APEX browser client was offline."""

    mutation_id: str
    region_id: str
    operation: Literal["set_item", "row_upsert", "row_delete", "duality_patch"]
    hlc_timestamp: int
    item_name: str | None = None
    value: Any = None
    etag: str | None = None

    def __post_init__(self) -> None:
        if self.operation == "set_item":
            if not self.item_name:
                raise ValueError(f"Invalid APEX page item identifier for set_item: {self.item_name!r}")
            _validate_apex_ident(self.item_name, "APEX page item identifier for set_item")


class ApexOfflineSyncResult(msgspec.Struct, frozen=True, kw_only=True):
    """Outcome of synchronizing an offline batch of Oracle APEX client mutations."""

    applied_ids: tuple[str, ...]
    conflict_ids: tuple[str, ...]
    server_hlc: int
    updated_context: ApexSessionContext


class ApexOfflineSyncEngine:
    """Reconciles offline Oracle APEX mutations using Hybrid Logical Clocks and ETag checks."""

    __slots__ = ("_clock", "_etags", "_item_watermarks", "_lock", "_max_tracked_entries", "_row_handler", "_state_lock")

    def __init__(
        self,
        *,
        row_handler: Callable[[ApexSessionContext, ApexOfflineMutation], Awaitable[bool]] | None = None,
        max_tracked_entries: int = 10_000,
    ) -> None:
        if max_tracked_entries < 1:
            raise ValueError("max_tracked_entries must be >= 1")
        self._clock = HybridLogicalClock()
        self._item_watermarks: OrderedDict[str, int] = OrderedDict()
        self._etags: OrderedDict[str, str] = OrderedDict()
        self._lock = asyncio.Lock()
        self._state_lock = threading.Lock()
        self._max_tracked_entries = max_tracked_entries
        self._row_handler = row_handler

    @property
    def current_hlc(self) -> int:
        """Current packed 64-bit Hybrid Logical Clock value."""
        with self._state_lock:
            return self._clock.pack()

    def register_etag(self, resource_key: str, etag: str) -> None:
        """Record the current server ETag for a region row or 26ai Duality View document."""
        if not resource_key or not resource_key.strip():
            raise ValueError("resource_key must not be blank")
        if not etag or not etag.strip():
            raise ValueError("etag must not be blank")
        with self._state_lock:
            self._record_bounded(self._etags, resource_key, etag)

    def record_server_item_write(self, item_name: str, hlc_timestamp: int | None = None) -> int:
        """Record a server-side write watermark for ``item_name``."""
        with self._state_lock:
            ts = self._clock.tick() if hlc_timestamp is None else self._clock.receive(hlc_timestamp)
            self._record_bounded(self._item_watermarks, item_name, ts)
            return ts

    async def sync_batch(
        self,
        context: ApexSessionContext,
        mutations: Sequence[ApexOfflineMutation],
        *,
        pool: OraclePoolLike | None = None,
        live_state: LiveState | None = None,
    ) -> ApexOfflineSyncResult:
        """Replay offline APEX mutations in HLC order on this engine instance and persist accepted state."""
        async with self._lock:
            ordered = sorted(mutations, key=lambda m: m.hlc_timestamp)
            applied: list[str] = []
            conflicts: list[str] = []
            updated_items = dict(context.page_items)
            accepted_items: list[tuple[str, str | None]] = []
            delta_watermarks: dict[str, int] = {}
            delta_etags: dict[str, str] = {}
            observed_etags: dict[str, str | None] = {}
            staged_live_updates: dict[str, str] = {}

            for mutation in ordered:
                with self._state_lock:
                    self._clock.receive(mutation.hlc_timestamp)
                    resource_key = f"{mutation.region_id}:{mutation.item_name or mutation.mutation_id}"
                    if resource_key in delta_etags:
                        expected_etag: str | None = delta_etags[resource_key]
                    else:
                        expected_etag = self._etags.get(resource_key)
                        observed_etags[resource_key] = expected_etag
                supplied_etag = mutation.etag
                if supplied_etag is not None and not supplied_etag.strip():
                    conflicts.append(mutation.mutation_id)
                    continue
                if expected_etag is not None:
                    if supplied_etag is None or supplied_etag != expected_etag:
                        conflicts.append(mutation.mutation_id)
                        continue
                elif supplied_etag is not None or mutation.operation != "set_item":
                    conflicts.append(mutation.mutation_id)
                    continue

                if mutation.operation == "set_item" and mutation.item_name is not None:
                    item_name = mutation.item_name
                    if item_name in delta_watermarks:
                        watermark: int | None = delta_watermarks[item_name]
                    else:
                        with self._state_lock:
                            watermark = self._item_watermarks.get(item_name)
                    if watermark is not None and mutation.hlc_timestamp <= watermark:
                        conflicts.append(mutation.mutation_id)
                        continue
                    delta_watermarks[item_name] = mutation.hlc_timestamp
                    if mutation.value is None:
                        updated_items.pop(item_name, None)
                        accepted_items.append((item_name, None))
                        if live_state is not None:
                            staged_live_updates[item_name.lower()] = ""
                    else:
                        str_val = _serialize_item_value(mutation.value)
                        updated_items[item_name] = str_val
                        accepted_items.append((item_name, str_val))
                        if live_state is not None:
                            staged_live_updates[item_name.lower()] = str_val
                    applied.append(mutation.mutation_id)
                else:
                    if self._row_handler is None or not await self._row_handler(context, mutation):
                        conflicts.append(mutation.mutation_id)
                        continue
                    applied.append(mutation.mutation_id)

                if expected_etag is not None:
                    delta_etags[resource_key] = f"hlc:{mutation.hlc_timestamp}:{mutation.mutation_id}"

            new_context = msgspec.structs.replace(context, page_items=updated_items)
            if pool is not None and accepted_items:
                statements: list[str] = []
                binds: dict[str, Any] = {}
                for idx, (item_name, item_val) in enumerate(accepted_items):
                    k_bind, v_bind = f"item_k_{idx}", f"item_v_{idx}"
                    statements.append(f"APEX_UTIL.SET_SESSION_STATE(:{k_bind}, :{v_bind});")
                    binds[k_bind], binds[v_bind] = item_name, item_val
                plsql = f"BEGIN\n    {'\n    '.join(statements)}\nEND;"
                async with OracleSessionManager.acquire_scoped(
                    pool, context, module="VertebraAPEX", action="apex.offline_sync"
                ) as conn:
                    await conn.execute(plsql, binds)

            with self._state_lock:
                for item_name, ts in delta_watermarks.items():
                    existing = self._item_watermarks.get(item_name)
                    if existing is None or ts > existing:
                        self._record_bounded(self._item_watermarks, item_name, ts)
                for res_key, etag_val in delta_etags.items():
                    if self._etags.get(res_key) == observed_etags.get(res_key):
                        self._record_bounded(self._etags, res_key, etag_val)
                server_hlc = self._clock.tick()

            if live_state is not None:
                for attr_name, attr_value in staged_live_updates.items():
                    setattr(live_state, attr_name, attr_value)
            return ApexOfflineSyncResult(
                applied_ids=tuple(applied),
                conflict_ids=tuple(conflicts),
                server_hlc=server_hlc,
                updated_context=new_context,
            )

    def _record_bounded[T](self, mapping: OrderedDict[str, T], key: str, value: T) -> None:
        if key in mapping:
            mapping.move_to_end(key)
        mapping[key] = value
        while len(mapping) > self._max_tracked_entries:
            mapping.popitem(last=False)


class ApexFederatedSource(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """External or Oracle dataset registered for federated queries alongside an APEX session."""

    alias: str
    uri: str
    format: Literal["parquet", "vortex", "arrow", "postgres", "oracle"] = "parquet"

    def __post_init__(self) -> None:
        _validate_apex_ident(self.alias, "federated table alias")


class ApexFederatedQuery:
    """Federates Oracle APEX session and ORDS datasets with Arrow/Parquet/Postgres in DataFusion."""

    __slots__ = ("_engine", "_logical_sources")

    def __init__(self, engine: DataFusionEngine | None = None) -> None:
        self._engine = engine or DataFusionEngine()
        self._logical_sources: dict[str, TableRegistration] = {}

    @property
    def engine(self) -> DataFusionEngine:
        """Underlying ``DataFusionEngine``."""
        return self._engine

    def register_source(self, source: ApexFederatedSource) -> TableRegistration:
        """Register an Oracle, Postgres, Parquet, or Arrow source in the federated engine."""
        reg = TableRegistration(name=source.alias, uri=source.uri, format=source.format)
        if self._is_local_datafusion_source(source):
            return self._engine.register_table(reg)
        self._logical_sources[source.alias] = reg
        return reg

    def build_federated_plan(self, context: ApexSessionContext, sql: str) -> dict[str, Any]:
        """Compile a federated execution plan enriched with ``ApexSessionContext`` bindings."""
        if self._logical_sources:
            all_tables = {**self._engine.tables, **self._logical_sources}
            plan: dict[str, Any] = {
                "mode": self._engine.config.mode,
                "media_type": self._engine.ARROW_STREAM_MEDIA_TYPE,
                "logical_plan": "",
                "physical_plan": "",
                "plan": "",
                "referenced_tables": [name for name in all_tables if re.search(rf"\b{re.escape(name)}\b", sql)],
                "sql": sql,
            }
        else:
            plan = self._engine.explain_plan(sql)
        return {
            **plan,
            "apex_session": {
                "app_id": context.app_id,
                "page_id": context.page_id,
                "session_id": context.session_id,
                "app_user": context.app_user,
            },
            "session_binds": {
                "APP_ID": context.app_id,
                "APP_PAGE_ID": context.page_id,
                "APP_SESSION": context.session_id,
                "APP_USER": context.app_user,
                **context.page_items,
            },
        }

    @staticmethod
    def _is_local_datafusion_source(source: ApexFederatedSource) -> bool:
        return source.format == "arrow" or (
            source.format == "parquet" and (source.uri.startswith("file://") or "://" not in source.uri)
        )


def _serialize_item_value(value: Any) -> str:
    if isinstance(value, str):
        return value
    if isinstance(value, (dict, list, tuple, bool)):
        return encode_json(value)
    return str(value)
