"""Live Event State subdomain with MessagePack binary deltas, HLC LWW sync, and stream bridges."""

import asyncio
import contextlib
import hashlib
import inspect
import logging
import threading
import time
from collections import deque
from collections.abc import Awaitable, Callable, Iterable
from enum import IntEnum
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, Protocol, cast, runtime_checkable

import msgspec

from vertebra.cache.lease import CLAIM_LEASE_S, CLAIM_WRITE_WINDOW_S, claim_revision
from vertebra.utils.concurrency import running_loop_or_none
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_msgpack, encode_json_bytes, encode_msgpack_bytes

if TYPE_CHECKING:
    from vertebra.agent.core.sse import SseStreamBroker
    from vertebra.db.cdc import ChangeEvent, ChangeFeed
    from vertebra.framework.queues.events import QueueEvent, QueueEventLog
    from vertebra.framework.realtime.streams import StreamBody
    from vertebra.framework.security import Principal
    from vertebra.server.channels import ChannelBus, ChannelMessage

type SnapshotProjector = Callable[[dict[str, Any], Principal | None], dict[str, Any]]
type DeltaProjector = Callable[[StateDeltaFrame, Principal | None], StateDeltaFrame | None]
type ViewerKeyFn = Callable[[Principal | None], str]

__all__ = (
    "AsyncSnapshotStore",
    "DeltaProjector",
    "HybridLogicalClock",
    "LiveState",
    "LiveStateRoom",
    "SnapshotProjector",
    "StateDeltaFrame",
    "StateOpcode",
    "ViewerKeyFn",
    "live_action",
)

_logger = logging.getLogger(__name__)


@runtime_checkable
class AsyncSnapshotStore(Protocol):
    """Minimal async KV store protocol for revision-leased ``LiveState`` snapshots."""

    async def get(self, key: str) -> bytes | None:
        """Return stored bytes at ``key``, or ``None`` when absent."""
        ...

    async def set(self, key: str, value: bytes, *, ttl: float | None = None) -> None:
        """Store ``value`` at ``key`` with an optional TTL in seconds."""
        ...

    async def add(self, key: str, value: bytes, *, ttl: float | None = None) -> bool:
        """Atomically insert ``value`` at ``key`` only when absent, expiring after ``ttl`` seconds."""
        ...


class StateOpcode(IntEnum):
    """Binary opcodes for Live Event State MessagePack delta frames."""

    FIELD_SET = 0x01
    FIELD_DELETE = 0x02
    OBJECT_REPLACE = 0x03
    SYNC_REQUEST = 0x04
    SYNC_RESPONSE = 0x05
    ACTION_CALL = 0x06
    ACTION_RESULT = 0x07
    BATCH_PATCH = 0x08
    PING = 0x09
    PONG = 0x0A


class HybridLogicalClock:
    """64-bit Hybrid Logical Clock packing 48-bit physical milliseconds and 16-bit logical counter."""

    __slots__ = ("logical", "wall_ms")

    def __init__(self, wall_ms: int = 0, logical: int = 0) -> None:
        """Initialize hybrid logical clock with wall clock milliseconds and logical counter."""
        self.wall_ms = wall_ms & _HLC_WALL_MASK
        self.logical = logical & 0xFFFF

    def pack(self) -> int:
        """Pack the clock state into an unsigned 64-bit integer."""
        return ((self.wall_ms & _HLC_WALL_MASK) << 16) | (self.logical & 0xFFFF)

    @classmethod
    def unpack(cls, packed: int) -> "HybridLogicalClock":
        """Unpack a 64-bit integer into a HybridLogicalClock instance."""
        return cls(wall_ms=(packed >> 16) & _HLC_WALL_MASK, logical=packed & 0xFFFF)

    def tick(self, now_ms: int | None = None) -> int:
        """Advance the clock for a local event and return the packed 64-bit timestamp."""
        current_ms = (int(time.time() * 1000) if now_ms is None else now_ms) & _HLC_WALL_MASK
        if current_ms > self.wall_ms:
            self.wall_ms = current_ms
            self.logical = 0
        else:
            self._advance_logical(self.logical + 1)
        return self.pack()

    def receive(self, remote_packed: int, now_ms: int | None = None) -> int:
        """Merge a remote HLC timestamp with local wall time and return the new packed timestamp."""
        remote = self.unpack(remote_packed)
        current_ms = (int(time.time() * 1000) if now_ms is None else now_ms) & _HLC_WALL_MASK
        if current_ms > self.wall_ms and current_ms > remote.wall_ms:
            self.wall_ms = current_ms
            self.logical = 0
        elif self.wall_ms == remote.wall_ms:
            self._advance_logical(max(self.logical, remote.logical) + 1)
        elif remote.wall_ms > self.wall_ms:
            self.wall_ms = remote.wall_ms
            self._advance_logical(remote.logical + 1)
        else:
            self._advance_logical(self.logical + 1)
        return self.pack()

    def _advance_logical(self, next_logical: int) -> None:
        if next_logical > 0xFFFF:
            self.wall_ms = (self.wall_ms + 1) & _HLC_WALL_MASK
            self.logical = 0
        else:
            self.logical = next_logical


class StateDeltaFrame(msgspec.Struct, frozen=True, kw_only=True, array_like=True):
    """Decoded representation of a Live Event State wire frame."""

    opcode: StateOpcode
    state_id: int
    field_id: int = 0
    timestamp_ns: int = 0
    value: Any = None
    call_id: int = 0
    sequence: int = 0
    last_sequence: int = 0

    def encode(self) -> bytes:
        """Encode this StateDeltaFrame into a compact positional MessagePack array the TypeScript client decodes."""
        op = int(self.opcode)
        if op in (StateOpcode.FIELD_SET, StateOpcode.OBJECT_REPLACE):
            payload: list[Any] = [
                op,
                self.state_id,
                self.field_id,
                self.timestamp_ns,
                self.value,
            ]
            if self.sequence > 0:
                payload.append(self.sequence)
        elif op == StateOpcode.FIELD_DELETE:
            payload = [op, self.state_id, self.field_id, self.timestamp_ns]
            if self.sequence > 0:
                payload.append(self.sequence)
        elif op == StateOpcode.SYNC_REQUEST:
            payload = [op, self.state_id]
            if self.last_sequence > 0:
                payload.append(self.last_sequence)
        elif op == StateOpcode.SYNC_RESPONSE:
            payload = [op, self.state_id, self.value]
            if self.sequence > 0:
                payload.append(self.sequence)
        elif op == StateOpcode.ACTION_CALL:
            payload = [op, self.state_id, self.field_id, self.call_id, self.value]
        elif op == StateOpcode.ACTION_RESULT:
            payload = [op, self.state_id, self.call_id, self.value]
        elif op == StateOpcode.BATCH_PATCH:
            payload = [op, self.state_id, self.timestamp_ns, self.value]
            if self.sequence > 0:
                payload.append(self.sequence)
        elif op == StateOpcode.PING:
            payload = [op, self.state_id]
            if self.timestamp_ns != 0:
                payload.append(self.timestamp_ns)
        elif op == StateOpcode.PONG:
            payload = [op, self.state_id]
            if self.sequence > 0:
                payload.append(self.timestamp_ns)
                payload.append(self.sequence)
            elif self.timestamp_ns != 0:
                payload.append(self.timestamp_ns)
        else:
            msg = f"Unsupported state opcode: {self.opcode}"
            raise ValueError(msg)
        return encode_msgpack_bytes(payload)

    @classmethod
    def decode(cls, data: bytes | bytearray | memoryview) -> "StateDeltaFrame":
        """Decode a compact MessagePack array into a StateDeltaFrame."""
        try:
            raw = decode_msgpack(data)
        except msgspec.DecodeError as exc:
            msg = f"Invalid MessagePack state delta frame: {exc}"
            raise ValueError(msg) from exc
        if not isinstance(raw, list | tuple) or len(raw) < 2:
            msg = "State delta wire payload must be a sequence of at least 2 elements"
            raise ValueError(msg)
        opcode_int = _require_wire_int(raw[0], "opcode")
        opcode = StateOpcode(opcode_int)
        allowed_arities = _OPCODE_ARITIES.get(opcode)
        if allowed_arities is None or len(raw) not in allowed_arities:
            msg = f"State delta opcode {opcode.name} requires {allowed_arities} elements, got {len(raw)}"
            raise ValueError(msg)
        sid = _require_wire_int(raw[1], "state_id")
        if opcode in (StateOpcode.FIELD_SET, StateOpcode.OBJECT_REPLACE):
            return cls(
                opcode=opcode,
                state_id=sid,
                field_id=_require_wire_int(raw[2], "field_id"),
                timestamp_ns=_require_wire_int(raw[3], "timestamp_ns"),
                value=raw[4],
                sequence=_require_non_negative_int(raw[5], "sequence") if len(raw) == 6 else 0,
            )
        if opcode == StateOpcode.FIELD_DELETE:
            return cls(
                opcode=opcode,
                state_id=sid,
                field_id=_require_wire_int(raw[2], "field_id"),
                timestamp_ns=_require_wire_int(raw[3], "timestamp_ns"),
                sequence=_require_non_negative_int(raw[4], "sequence") if len(raw) == 5 else 0,
            )
        if opcode == StateOpcode.SYNC_REQUEST:
            return cls(
                opcode=opcode,
                state_id=sid,
                last_sequence=_require_non_negative_int(raw[2], "last_sequence") if len(raw) == 3 else 0,
            )
        if opcode == StateOpcode.SYNC_RESPONSE:
            return cls(
                opcode=opcode,
                state_id=sid,
                value=raw[2],
                sequence=_require_non_negative_int(raw[3], "sequence") if len(raw) == 4 else 0,
            )
        if opcode == StateOpcode.ACTION_CALL:
            return cls(
                opcode=opcode,
                state_id=sid,
                field_id=_require_wire_int(raw[2], "field_id"),
                call_id=_require_wire_int(raw[3], "call_id"),
                value=raw[4],
            )
        if opcode == StateOpcode.ACTION_RESULT:
            return cls(
                opcode=opcode,
                state_id=sid,
                call_id=_require_wire_int(raw[2], "call_id"),
                value=raw[3],
            )
        if opcode == StateOpcode.BATCH_PATCH:
            return cls(
                opcode=opcode,
                state_id=sid,
                timestamp_ns=_require_wire_int(raw[2], "timestamp_ns"),
                value=raw[3],
                sequence=_require_non_negative_int(raw[4], "sequence") if len(raw) == 5 else 0,
            )
        if opcode == StateOpcode.PING:
            return cls(
                opcode=opcode,
                state_id=sid,
                timestamp_ns=_require_wire_int(raw[2], "timestamp_ns") if len(raw) == 3 else 0,
            )
        return cls(
            opcode=opcode,
            state_id=sid,
            timestamp_ns=_require_wire_int(raw[2], "timestamp_ns") if len(raw) >= 3 else 0,
            sequence=_require_non_negative_int(raw[3], "sequence") if len(raw) == 4 else 0,
        )


class LiveState:
    """Reactive server-client synchronized state object with LWW conflict resolution."""

    __slots__ = (
        "__dict__",
        "_delete_overflow",
        "_field_names",
        "_field_timestamps",
        "_hlc",
        "_needs_full_sync",
        "_pending_deletes",
        "_pending_deltas",
        "_snapshot_revision",
    )

    state_name: ClassVar[str] = ""
    state_id: ClassVar[int] = 0
    _field_ids: ClassVar[dict[str, int]] = {}
    __vertebra_state_id__: ClassVar[int] = 0
    __vertebra_field_map__: ClassVar[dict[int, str]] = {}
    __vertebra_actions__: ClassVar[dict[int, str]] = {}
    _max_pending_deltas: ClassVar[int] = 256

    _hlc: HybridLogicalClock
    _field_timestamps: dict[int, int]
    _pending_deltas: dict[int, StateDeltaFrame]
    _pending_deletes: dict[int, StateDeltaFrame]
    _field_names: dict[int, str]
    _needs_full_sync: bool
    _delete_overflow: bool
    _snapshot_revision: int

    def __init__(self, *, state_key: str | None = None, **initial: Any) -> None:
        """Initialize reactive state instance with optional per-room key and initial field values."""
        object.__setattr__(self, "_hlc", HybridLogicalClock())
        object.__setattr__(self, "_field_timestamps", {})
        object.__setattr__(self, "_pending_deltas", {})
        object.__setattr__(self, "_pending_deletes", {})
        object.__setattr__(self, "_field_names", dict(self.__class__.__vertebra_field_map__))
        object.__setattr__(self, "_needs_full_sync", False)
        object.__setattr__(self, "_delete_overflow", False)
        object.__setattr__(self, "_snapshot_revision", 0)
        if state_key:
            qualified = f"{self.__class__.state_name}:{state_key}"
            object.__setattr__(self, "state_name", qualified)
            object.__setattr__(self, "state_id", self.compute_state_id(qualified))
        for base in reversed(type(self).__mro__):
            if base is LiveState or not issubclass(base, LiveState):
                continue
            for key, value in base.__dict__.items():
                if (
                    key not in _RESERVED_STATE_ATTRS
                    and not key.startswith("_")
                    and not callable(value)
                    and not isinstance(value, (classmethod, staticmethod, property))
                ):
                    fid = self._field_ids.get(key) or self.compute_field_id(key)
                    self._field_names[fid] = key
                    object.__setattr__(self, key, value)
        for key, value in initial.items():
            setattr(self, key, value)
        self._pending_deltas.clear()
        self._pending_deletes.clear()
        object.__setattr__(self, "_needs_full_sync", False)
        object.__setattr__(self, "_delete_overflow", False)

    @staticmethod
    def compute_state_id(name: str, *, key: str | None = None) -> int:
        """Compute the deterministic 64-bit FNV-1a state identifier shared with the TypeScript client."""
        qualified = f"{name}:{key}" if key else name
        digest = _FNV64_OFFSET
        for byte in qualified.encode("utf-8"):
            digest ^= byte
            digest = (digest * _FNV64_PRIME) & _FNV64_MASK
        return digest

    @staticmethod
    def compute_field_id(name: str) -> int:
        """Compute the deterministic 32-bit FNV-1a field identifier shared with the TypeScript client."""
        digest = _FNV32_OFFSET
        for byte in name.encode("utf-8"):
            digest ^= byte
            digest = (digest * _FNV32_PRIME) & _FNV32_MASK
        return digest

    def __init_subclass__(cls, *, state_name: str | None = None, **kwargs: Any) -> None:
        """Compile qualified state identifier and field identifier maps across the LiveState MRO."""
        super().__init_subclass__(**kwargs)
        qualified = state_name if state_name is not None else f"{cls.__module__}.{cls.__qualname__}"
        sid = cls.compute_state_id(qualified)
        cls.state_name = qualified
        cls.state_id = sid
        cls.__vertebra_state_id__ = sid
        field_ids: dict[str, int] = {}
        field_map: dict[int, str] = {}
        actions: dict[int, str] = {}
        for base in reversed(cls.__mro__):
            if base is LiveState or not issubclass(base, LiveState):
                continue
            for name in inspect.get_annotations(base):
                if not name.startswith("_") and name not in _RESERVED_STATE_ATTRS:
                    fid = cls.compute_field_id(name)
                    field_ids[name] = fid
                    field_map[fid] = name
            for attr_name, attr_val in base.__dict__.items():
                if getattr(attr_val, "__vertebra_live_action__", False):
                    actions[cls.compute_field_id(attr_name)] = attr_name
        cls._field_ids = field_ids
        cls.__vertebra_field_map__ = field_map
        cls.__vertebra_actions__ = actions

    def __setattr__(self, name: str, value: Any) -> None:
        """Record reactive mutations, advancing the HLC clock and queuing LWW deltas without drops."""
        if name.startswith("_") or name in _RESERVED_STATE_ATTRS:
            object.__setattr__(self, name, value)
            return
        fid = self._field_ids.get(name)
        if fid is None:
            fid = self.compute_field_id(name)
        self._field_names[fid] = name
        ts = self._hlc.tick()
        self._field_timestamps[fid] = ts
        object.__setattr__(self, name, value)
        self._pending_deletes.pop(fid, None)
        if self._needs_full_sync:
            return
        if fid not in self._pending_deltas and len(self._pending_deltas) >= self._max_pending_deltas:
            object.__setattr__(self, "_needs_full_sync", True)
            self._pending_deltas.clear()
            return
        self._pending_deltas[fid] = StateDeltaFrame(
            opcode=StateOpcode.FIELD_SET,
            state_id=self.state_id,
            field_id=fid,
            timestamp_ns=ts,
            value=value,
        )

    def delete_field(self, name: str) -> None:
        """Delete a reactive field and emit a FIELD_DELETE tombstone delta without dropping mutations."""
        fid = self._field_ids.get(name) or self.compute_field_id(name)
        ts = self._hlc.tick()
        self._field_timestamps[fid] = ts
        with contextlib.suppress(AttributeError):
            object.__delattr__(self, name)
        self._pending_deltas.pop(fid, None)
        if self._delete_overflow:
            return
        if fid not in self._pending_deletes and len(self._pending_deletes) >= self._max_pending_deltas:
            object.__setattr__(self, "_delete_overflow", True)
            object.__setattr__(self, "_needs_full_sync", True)
            self._pending_deltas.clear()
            self._pending_deletes.clear()
            return
        self._pending_deletes[fid] = StateDeltaFrame(
            opcode=StateOpcode.FIELD_DELETE,
            state_id=self.state_id,
            field_id=fid,
            timestamp_ns=ts,
        )

    def drain_deltas(self) -> list[StateDeltaFrame]:
        """Drain pending mutations, emitting a BATCH_PATCH when flushing multiple fields or full sync."""
        if self._delete_overflow:
            object.__setattr__(self, "_delete_overflow", False)
            object.__setattr__(self, "_needs_full_sync", False)
            self._pending_deltas.clear()
            self._pending_deletes.clear()
            return [
                StateDeltaFrame(
                    opcode=StateOpcode.SYNC_RESPONSE,
                    state_id=self.state_id,
                    value=self.snapshot(),
                )
            ]
        if self._needs_full_sync:
            object.__setattr__(self, "_needs_full_sync", False)
            self._pending_deltas.clear()
            deletes = list(self._pending_deletes.values())
            self._pending_deletes.clear()
            return [
                StateDeltaFrame(
                    opcode=StateOpcode.BATCH_PATCH,
                    state_id=self.state_id,
                    timestamp_ns=self._hlc.tick(),
                    value=self.snapshot(),
                ),
                *deletes,
            ]
        sets = list(self._pending_deltas.values())
        deletes = list(self._pending_deletes.values())
        self._pending_deltas.clear()
        self._pending_deletes.clear()
        if len(sets) >= 2:
            patch = {
                self._field_names[frame.field_id]: frame.value for frame in sets if frame.field_id in self._field_names
            }
            max_ts = max(frame.timestamp_ns for frame in sets)
            return [
                StateDeltaFrame(
                    opcode=StateOpcode.BATCH_PATCH,
                    state_id=self.state_id,
                    timestamp_ns=max_ts,
                    value=patch,
                ),
                *deletes,
            ]
        return [*sets, *deletes]

    def flush_deltas(self) -> list[StateDeltaFrame]:
        """Flush and return all pending state delta frames."""
        return self.drain_deltas()

    def drain_encoded_deltas(self) -> list[bytes]:
        """Drain and encode all pending state deltas as MessagePack frames."""
        return [frame.encode() for frame in self.drain_deltas()]

    def field_name(self, field_id: int) -> str | None:
        """Resolve a 32-bit FNV-1a field identifier to its registered field name."""
        return self._field_names.get(field_id)

    def snapshot(self) -> dict[str, Any]:
        """Return a dictionary snapshot of all current reactive fields."""
        result: dict[str, Any] = {}
        for name in self._field_names.values():
            if hasattr(self, name):
                result[name] = getattr(self, name)
        return result

    def encode_sync_response(self, *, sequence: int = 0) -> bytes:
        """Encode a full SYNC_RESPONSE frame for initial client hydration."""
        return StateDeltaFrame(
            opcode=StateOpcode.SYNC_RESPONSE,
            state_id=self.state_id,
            value=self.snapshot(),
            sequence=sequence,
        ).encode()

    async def save_snapshot(
        self,
        store: AsyncSnapshotStore,
        key: str,
        *,
        ttl: float = 3600.0,
        expected_revision: int | None = None,
        clock: Callable[[], float] = time.monotonic,
        max_attempts: int = 8,
    ) -> int:
        """Persist a revisioned MessagePack snapshot using ``claim_revision`` lease coordination.

        Args:
            store: Async KV store implementing ``get``, ``set``, and atomic ``add``.
            key: Storage key for the state snapshot.
            ttl: Snapshot lifetime in seconds.
            expected_revision: Optional optimistic concurrency revision check.
            clock: Monotonic clock callable for lease window checks.
            max_attempts: Maximum claim attempts under concurrent write contention.

        Returns:
            Committed revision number.

        Raises:
            RuntimeError: When ``expected_revision`` mismatches or concurrent writers block commit.
        """
        attempts = 1 if expected_revision is not None else max(1, max_attempts)
        for _ in range(attempts):
            existing_raw = await store.get(key)
            current_rev = _decode_snapshot_revision(existing_raw)
            if expected_revision is not None and current_rev != expected_revision:
                msg = (
                    f"LiveState snapshot revision conflict for {key!r}: "
                    f"expected {expected_revision}, actual {current_rev}"
                )
                raise RuntimeError(msg)
            next_rev = current_rev + 1
            started = clock()
            if not await claim_revision(store, key, next_rev, ttl=ttl):
                if expected_revision is not None:
                    msg = f"LiveState snapshot revision conflict for {key!r}: revision {next_rev} already claimed"
                    raise RuntimeError(msg)
                await asyncio.sleep(0)
                continue
            recheck_raw = await store.get(key)
            rechecked_rev = _decode_snapshot_revision(recheck_raw)
            if rechecked_rev != current_rev:
                if expected_revision is not None:
                    msg = (
                        f"LiveState snapshot revision conflict for {key!r}: "
                        f"expected {expected_revision}, actual {rechecked_rev}"
                    )
                    raise RuntimeError(msg)
                continue
            if clock() - started >= CLAIM_WRITE_WINDOW_S:
                continue
            envelope = {
                "revision": next_rev,
                "state_id": self.state_id,
                "hlc": self._hlc.pack(),
                "field_timestamps": dict(self._field_timestamps),
                "fields": self.snapshot(),
            }
            await store.set(key, encode_msgpack_bytes(envelope), ttl=ttl)
            if clock() - started < CLAIM_LEASE_S:
                object.__setattr__(self, "_snapshot_revision", next_rev)
                return next_rev
        msg = f"Failed to commit leased LiveState snapshot for {key!r}"
        raise RuntimeError(msg)

    async def load_snapshot(self, store: AsyncSnapshotStore, key: str) -> bool:
        """Hydrate reactive fields and HLC state from a persisted revisioned snapshot.

        Returns:
            ``True`` when a snapshot existed and was loaded, ``False`` when absent.
        """
        raw = await store.get(key)
        if raw is None:
            return False
        decoded = decode_msgpack(raw)
        if not isinstance(decoded, dict):
            msg = f"Invalid LiveState snapshot payload at {key!r}"
            raise ValueError(msg)
        fields = decoded.get("fields")
        if not isinstance(fields, dict):
            msg = f"Invalid LiveState snapshot fields at {key!r}"
            raise ValueError(msg)
        hlc_packed = decoded.get("hlc")
        if isinstance(hlc_packed, int) and not isinstance(hlc_packed, bool):
            self._hlc.receive(hlc_packed)
        raw_timestamps = decoded.get("field_timestamps")
        if isinstance(raw_timestamps, dict):
            self._field_timestamps.clear()
            for raw_fid, raw_ts in raw_timestamps.items():
                if isinstance(raw_fid, int) and isinstance(raw_ts, int):
                    self._field_timestamps[raw_fid] = raw_ts
        for name in list(self._field_names.values()):
            if name not in fields:
                with contextlib.suppress(AttributeError):
                    object.__delattr__(self, name)
        for name, value in fields.items():
            if not isinstance(name, str) or name.startswith("_") or name in _RESERVED_STATE_ATTRS:
                continue
            fid = self._field_ids.get(name) or self.compute_field_id(name)
            self._field_names[fid] = name
            object.__setattr__(self, name, value)
        self._pending_deltas.clear()
        self._pending_deletes.clear()
        object.__setattr__(self, "_needs_full_sync", False)
        object.__setattr__(self, "_delete_overflow", False)
        revision = decoded.get("revision")
        if isinstance(revision, int) and not isinstance(revision, bool):
            object.__setattr__(self, "_snapshot_revision", revision)
        return True

    def apply_delta(self, frame: StateDeltaFrame) -> bool:
        """Apply an incoming client or peer delta using HLC Last-Write-Wins resolution."""
        if frame.state_id != self.state_id:
            return False
        if frame.opcode in (StateOpcode.FIELD_SET, StateOpcode.OBJECT_REPLACE):
            current_ts = self._field_timestamps.get(frame.field_id, 0)
            if frame.timestamp_ns < current_ts:
                return False
            self._hlc.receive(frame.timestamp_ns)
            self._field_timestamps[frame.field_id] = frame.timestamp_ns
            field_name = self._field_names.get(frame.field_id)
            if field_name is not None:
                object.__setattr__(self, field_name, frame.value)
            return True
        if frame.opcode == StateOpcode.FIELD_DELETE:
            current_ts = self._field_timestamps.get(frame.field_id, 0)
            if frame.timestamp_ns < current_ts:
                return False
            self._hlc.receive(frame.timestamp_ns)
            self._field_timestamps[frame.field_id] = frame.timestamp_ns
            field_name = self._field_names.get(frame.field_id)
            if field_name is not None:
                with contextlib.suppress(AttributeError):
                    object.__delattr__(self, field_name)
            return True
        if frame.opcode == StateOpcode.BATCH_PATCH:
            if not isinstance(frame.value, dict):
                return False
            self._hlc.receive(frame.timestamp_ns)
            accepted = False
            for name, field_val in frame.value.items():
                if not isinstance(name, str) or name.startswith("_") or name in _RESERVED_STATE_ATTRS:
                    continue
                fid = self._field_ids.get(name)
                if fid is None:
                    fid = self.compute_field_id(name)
                if frame.timestamp_ns < self._field_timestamps.get(fid, 0):
                    continue
                self._field_timestamps[fid] = frame.timestamp_ns
                self._field_names[fid] = name
                object.__setattr__(self, name, field_val)
                accepted = True
            return accepted
        return False

    async def dispatch_action(self, frame: StateDeltaFrame) -> StateDeltaFrame:
        """Execute a @live_action method from an ACTION_CALL frame and return ACTION_RESULT."""
        if frame.opcode != StateOpcode.ACTION_CALL or frame.state_id != self.state_id:
            msg = "Expected ACTION_CALL frame for matching state_id"
            raise ValueError(msg)
        action_name = self.__class__.__vertebra_actions__.get(frame.field_id)
        if action_name is None:
            msg = f"Unknown live action id: {frame.field_id}"
            raise KeyError(msg)
        method = getattr(self, action_name)
        args = frame.value if isinstance(frame.value, dict) else {}
        outcome = method(**args)
        if inspect.isawaitable(outcome):
            outcome = await outcome
        return StateDeltaFrame(
            opcode=StateOpcode.ACTION_RESULT,
            state_id=self.state_id,
            call_id=frame.call_id,
            value=outcome,
        )


def live_action[F: Callable[..., Any]](fn: F) -> F:
    """Decorate a method on a LiveState subclass as an invokable client action."""
    fn.__dict__["__vertebra_live_action__"] = True
    return fn


class _ViewerBucket:
    """Reference-counted viewer visibility group tracked by a projected LiveStateRoom."""

    __slots__ = ("principal", "refcount", "topic")

    def __init__(self, principal: "Principal | None", topic: str, refcount: int = 1) -> None:
        self.principal = principal
        self.topic = topic
        self.refcount = refcount


class LiveStateRoom:
    """Synchronizes a LiveState across connected WebSocket, SSE hub, or ChannelBus subscribers.

    When snapshot or delta projection is enabled, viewers are grouped by ``resolve_viewer_key``.
    Custom ``viewer_key`` functions must encode every authorization attribute (such as tenant,
    roles, scopes, capabilities, or claims) that ``project_snapshot`` or ``project_delta``
    depends on, so sessions with distinct visibility never share a viewer channel bucket.

    ``project_delta`` must treat its input frame as read-only and return a new ``StateDeltaFrame``
    with a new value to redact. Returning the input frame means "send unchanged" and delivers the
    canonical encoding made before projection. When a group's projection returns the input frame,
    the room re-encodes that frame once; if the bytes differ or encoding fails, the projector
    edited it in place, so the room withholds the frame from every viewer group and fails the
    caller's reply. The edit has still changed the shared state. A frame returned from
    ``project_delta``, and its value, must not be mutated afterwards; returning one object for
    several groups sends them identical bytes.
    """

    __slots__ = (
        "_bridge_cleanups",
        "_bridge_tasks",
        "_history",
        "_history_lock",
        "_project_delta",
        "_project_snapshot",
        "_publish_fn",
        "_sequence",
        "_snapshot_key",
        "_snapshot_ttl",
        "_store",
        "_stream_broker",
        "_viewer_key",
        "_viewer_lock",
        "_viewers",
        "channel",
        "state",
    )

    def __init__(
        self,
        channel: str,
        state: LiveState,
        publish_fn: Callable[[str, bytes], Awaitable[None]] | None = None,
        *,
        project_snapshot: SnapshotProjector | None = None,
        project_delta: DeltaProjector | None = None,
        viewer_key: ViewerKeyFn | None = None,
        max_history_size: int = 1024,
        stream_broker: "SseStreamBroker | None" = None,
        store: AsyncSnapshotStore | None = None,
        snapshot_ttl: float = 3600.0,
        snapshot_key: str | None = None,
    ) -> None:
        """Initialize live state room for channel and backing state instance.

        Args:
            channel: Pub/sub channel the room broadcasts on.
            state: Backing ``LiveState`` instance.
            publish_fn: Optional async callback that publishes encoded frames to a channel.
            project_snapshot: Optional per-viewer snapshot projector.
            project_delta: Optional per-viewer delta projector.
            viewer_key: Optional function grouping principals into visibility groups.
            max_history_size: Maximum number of recent canonical frames kept for ``replay_since``.
            stream_broker: Optional ``HubStreamBroker`` or ``SseStreamBroker`` for SSE fan-out.
            store: Optional revisioned KV store for ``save_snapshot`` / ``load_snapshot``.
            snapshot_ttl: Default TTL in seconds for persisted snapshots.
            snapshot_key: Optional storage key override (defaults to ``vtb:live:{channel}``).
        """
        self.channel = channel
        self.state = state
        self._publish_fn = publish_fn
        self._stream_broker = stream_broker
        self._store = store
        self._snapshot_ttl = snapshot_ttl
        self._snapshot_key = snapshot_key or f"vtb:live:{channel}"
        self._history: deque[bytes] = deque(maxlen=max_history_size)
        self._history_lock = threading.Lock()
        self._sequence = 0
        self._project_snapshot = project_snapshot
        self._project_delta = project_delta
        self._viewer_key = viewer_key
        self._bridge_tasks: set[asyncio.Task[None]] = set()
        self._bridge_cleanups: list[Callable[[], None]] = []
        if project_snapshot is not None or project_delta is not None:
            self._viewers: dict[str, _ViewerBucket] | None = {}
            self._viewer_lock: threading.Lock | None = threading.Lock()
        else:
            self._viewers = None
            self._viewer_lock = None

    @property
    def has_publisher(self) -> bool:
        """Whether the room broadcasts frames through an external publish callback."""
        return self._publish_fn is not None

    @property
    def stream_broker(self) -> "SseStreamBroker | None":
        """Optional SSE stream broker receiving room delta frames."""
        return self._stream_broker

    @property
    def is_projected(self) -> bool:
        """Whether snapshot or delta projection is configured on this room."""
        return self._project_snapshot is not None or self._project_delta is not None

    @property
    def active_viewer_channels(self) -> tuple[str, ...]:
        """Tuple of currently attached viewer-specific channel topics."""
        if self._viewers is None or self._viewer_lock is None:
            return ()
        with self._viewer_lock:
            return tuple(f"{self.channel}#{key}" for key in self._viewers)

    @property
    def published_frames(self) -> list[bytes]:
        """Retained canonical MessagePack delta frames, oldest first, at most ``max_history_size``."""
        with self._history_lock:
            return list(self._history)

    @property
    def history_sequence(self) -> int:
        """Sequence number of the latest canonical frame, counting every frame the room has recorded."""
        with self._history_lock:
            return self._sequence

    @property
    def max_history_size(self) -> int:
        """Maximum number of canonical frames retained for ``replay_since``."""
        return self._history.maxlen or 0

    def bind_publisher(self, publish_fn: Callable[[str, bytes], Awaitable[None]] | None) -> None:
        """Attach or replace the room's outbound frame publisher callback."""
        self._publish_fn = publish_fn

    def bind_stream_broker(self, stream_broker: "SseStreamBroker | None") -> None:
        """Attach or replace the room's SSE stream broker."""
        self._stream_broker = stream_broker

    async def save_snapshot(
        self,
        *,
        store: AsyncSnapshotStore | None = None,
        key: str | None = None,
        ttl: float | None = None,
        expected_revision: int | None = None,
    ) -> int:
        """Persist the room's state snapshot through the configured or supplied KV store."""
        target_store = store if store is not None else self._store
        if target_store is None:
            msg = "LiveStateRoom.save_snapshot requires a configured store"
            raise RuntimeError(msg)
        return await self.state.save_snapshot(
            target_store,
            key if key is not None else self._snapshot_key,
            ttl=ttl if ttl is not None else self._snapshot_ttl,
            expected_revision=expected_revision,
        )

    async def load_snapshot(
        self,
        *,
        store: AsyncSnapshotStore | None = None,
        key: str | None = None,
    ) -> bool:
        """Hydrate the room's state from the configured or supplied KV store."""
        target_store = store if store is not None else self._store
        if target_store is None:
            msg = "LiveStateRoom.load_snapshot requires a configured store"
            raise RuntimeError(msg)
        return await self.state.load_snapshot(
            target_store,
            key if key is not None else self._snapshot_key,
        )

    def attach_sse(
        self,
        *,
        principal: "Principal | None" = None,
        last_event_id: str = "",
        owner_id: str | None = None,
    ) -> "StreamBody":
        """Attach an SSE stream to this room's ``stream_broker`` with initial snapshot prelude or cursor replay."""
        broker = self._stream_broker
        if broker is None:
            msg = "LiveStateRoom.attach_sse requires a configured stream_broker"
            raise RuntimeError(msg)
        sse_mod = ensure_module("vertebra.agent.core.sse")
        topic = self.viewer_channel(principal)
        replay: Literal["live", "cursor", "retained"] = "cursor" if last_event_id else "live"
        prelude: tuple[Any, ...] = ()
        if not last_event_id:
            snapshot_payload = (
                self._project_snapshot(self.state.snapshot(), principal)
                if self._project_snapshot is not None
                else self.state.snapshot()
            )
            prelude = (
                sse_mod.SseFrame(
                    id=str(self.history_sequence),
                    event="snapshot",
                    data=encode_json_bytes(
                        {
                            "state_id": self.state.state_id,
                            "sequence": self.history_sequence,
                            "state": snapshot_payload,
                        }
                    ),
                ),
            )
        return broker.attach(
            topic,
            owner_id=owner_id,
            replay=replay,
            cursor=last_event_id,
            prelude=prelude,
        )

    async def attach_sse_async(
        self,
        *,
        principal: "Principal | None" = None,
        last_event_id: str = "",
        owner_id: str | None = None,
    ) -> "StreamBody":
        """Asynchronously attach an SSE stream, supporting shared-log replay on ``HubStreamBroker``."""
        broker = self._stream_broker
        if broker is None:
            msg = "LiveStateRoom.attach_sse_async requires a configured stream_broker"
            raise RuntimeError(msg)
        attach_async = getattr(broker, "attach_async", None)
        if not callable(attach_async):
            return self.attach_sse(principal=principal, last_event_id=last_event_id, owner_id=owner_id)
        sse_mod = ensure_module("vertebra.agent.core.sse")
        topic = self.viewer_channel(principal)
        replay: Literal["live", "cursor", "retained"] = "cursor" if last_event_id else "live"
        prelude: tuple[Any, ...] = ()
        if not last_event_id:
            snapshot_payload = (
                self._project_snapshot(self.state.snapshot(), principal)
                if self._project_snapshot is not None
                else self.state.snapshot()
            )
            prelude = (
                sse_mod.SseFrame(
                    id=str(self.history_sequence),
                    event="snapshot",
                    data=encode_json_bytes(
                        {
                            "state_id": self.state.state_id,
                            "sequence": self.history_sequence,
                            "state": snapshot_payload,
                        }
                    ),
                ),
            )
        return await cast(
            "Awaitable[StreamBody]",
            attach_async(
                topic,
                owner_id=owner_id,
                replay=replay,
                cursor=last_event_id,
                prelude=prelude,
            ),
        )

    def bridge_channel_bus(
        self,
        bus: "ChannelBus",
        channels: Iterable[str],
        reducer: Callable[[LiveState, "ChannelMessage"], Awaitable[None] | None],
    ) -> asyncio.Task[None]:
        """Forward ``ChannelBus`` messages into ``self.state`` via ``reducer`` and broadcast deltas."""
        topics = tuple(channels)

        async def _pump() -> None:
            async with bus.subscription(topics) as stream:
                async for message in stream:
                    outcome = reducer(self.state, message)
                    if inspect.isawaitable(outcome):
                        await outcome
                    await self.broadcast_pending()

        task = asyncio.create_task(_pump(), name=f"livestate-channel-bridge:{self.channel}")
        self._track_bridge_task(task)
        return task

    def bridge_change_feed(
        self,
        feed: "ChangeFeed",
        reducer: Callable[[LiveState, "ChangeEvent"], Awaitable[None] | None],
        *,
        channels: Iterable[str] | None = None,
    ) -> Callable[[], None]:
        """Attach a ``ChangeFeed`` listener that reduces matching events into ``self.state`` and broadcasts."""
        allowed = frozenset(channels) if channels is not None else None
        loop = running_loop_or_none()

        async def _apply(event: "ChangeEvent") -> None:
            outcome = reducer(self.state, event)
            if inspect.isawaitable(outcome):
                await outcome
            await self.broadcast_pending()

        detached = False

        def _on_event(event: "ChangeEvent") -> None:
            if detached:
                return
            if allowed is not None and event.channel not in allowed:
                return
            active_loop = running_loop_or_none() or loop
            if active_loop is not None and not active_loop.is_closed():
                if active_loop is running_loop_or_none():
                    task = active_loop.create_task(_apply(event))
                    self._track_bridge_task(task)
                else:

                    def _schedule(
                        target_loop: asyncio.AbstractEventLoop = active_loop,
                        target_event: "ChangeEvent" = event,
                    ) -> None:
                        self._track_bridge_task(target_loop.create_task(_apply(target_event)))

                    active_loop.call_soon_threadsafe(_schedule)
            else:
                outcome = reducer(self.state, event)
                if inspect.isawaitable(outcome):
                    _logger.warning("Async ChangeFeed reducer skipped without an active event loop")

        feed.add_listener(_on_event)

        def _detach() -> None:
            nonlocal detached
            if detached:
                return
            detached = True
            remove_fn = getattr(feed, "remove_listener", None)
            if callable(remove_fn):
                remove_fn(_on_event)
                return
            listeners = getattr(feed, "_listeners", None)
            lock = getattr(feed, "_id_lock", None)
            if isinstance(listeners, list):
                if lock is not None:
                    with lock, contextlib.suppress(ValueError):
                        listeners.remove(_on_event)
                else:
                    with contextlib.suppress(ValueError):
                        listeners.remove(_on_event)

        self._bridge_cleanups.append(_detach)
        return _detach

    def bridge_queue_events(
        self,
        event_log: "QueueEventLog",
        reducer: Callable[[LiveState, "QueueEvent"], Awaitable[None] | None],
        *,
        task_id: str | None = None,
        event_type: str | None = None,
        replay: bool = False,
    ) -> asyncio.Task[None]:
        """Forward ``QueueEventLog`` events into ``self.state`` via ``reducer`` and broadcast deltas."""

        async def _pump() -> None:
            async for event in event_log.stream_events(
                task_id,
                event_type=event_type,
                replay=replay,
            ):
                outcome = reducer(self.state, event)
                if inspect.isawaitable(outcome):
                    await outcome
                await self.broadcast_pending()

        task = asyncio.create_task(_pump(), name=f"livestate-queue-bridge:{self.channel}")
        self._track_bridge_task(task)
        return task

    async def stop_bridges(self) -> None:
        """Detach all feed listeners and cancel and await every active room bridge task."""
        cleanups = list(self._bridge_cleanups)
        self._bridge_cleanups.clear()
        for cleanup in cleanups:
            with contextlib.suppress(Exception):
                cleanup()
        tasks = list(self._bridge_tasks)
        self._bridge_tasks.clear()
        for task in tasks:
            if not task.done():
                task.cancel()
        for task in tasks:
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task

    def resolve_viewer_key(self, principal: "Principal | None" = None) -> str:
        """Resolve and validate the visibility-group key for a viewer principal.

        Default keys disambiguate tenant-scoped subjects from colon-containing subjects without
        a tenant, and append a deterministic grant digest whenever ``principal.roles`` or
        ``principal.scopes`` is non-empty so sessions with different authorization grants never
        share a viewer bucket.
        """
        if self._viewer_key is not None:
            raw_key: Any = self._viewer_key(principal)
            if not isinstance(raw_key, str) or not raw_key or "\x00" in raw_key:
                msg = "viewer_key must return a non-empty string without null bytes"
                raise ValueError(msg)
            return raw_key
        if principal is None:
            return "anonymous"
        subject = principal.subject
        tenant_id = principal.tenant_id
        if "\x00" in subject or (tenant_id is not None and "\x00" in tenant_id):
            msg = "viewer_key must not contain null bytes"
            raise ValueError(msg)
        if tenant_id:
            safe_tenant = tenant_id.replace("%", "%25").replace(":", "%3A").replace("~", "%7E")
            base = f"{safe_tenant}:{subject}"
        elif not subject:
            base = "anonymous"
        elif ":" in subject or subject.startswith("~"):
            base = f"~{subject}"
        else:
            base = subject
        if principal.roles or principal.scopes:
            grant_payload = encode_msgpack_bytes((tuple(sorted(principal.roles)), tuple(sorted(principal.scopes))))
            digest = hashlib.sha256(grant_payload).hexdigest()[:12]
            return f"{base}~{digest}"
        return base

    def viewer_channel(self, principal: "Principal | None" = None) -> str:
        """Return the broadcast channel for a viewer principal."""
        if not self.is_projected:
            return self.channel
        return f"{self.channel}#{self.resolve_viewer_key(principal)}"

    def attach_viewer(self, principal: "Principal | None") -> str:
        """Register a viewer subscription and return the channel topic it should subscribe to."""
        if not self.is_projected or self._viewers is None or self._viewer_lock is None:
            return self.channel
        key = self.resolve_viewer_key(principal)
        with self._viewer_lock:
            bucket = self._viewers.get(key)
            if bucket is None:
                topic = f"{self.channel}#{key}"
                self._viewers[key] = _ViewerBucket(principal=principal, topic=topic, refcount=1)
                return topic
            bucket.refcount += 1
            return bucket.topic

    def detach_viewer(self, viewer_channel: str) -> None:
        """Decrement the reference count for a previously attached viewer channel or key."""
        if (
            not self.is_projected
            or self._viewers is None
            or self._viewer_lock is None
            or viewer_channel == self.channel
        ):
            return
        prefix = f"{self.channel}#"
        key = viewer_channel.removeprefix(prefix)
        with self._viewer_lock:
            bucket = self._viewers.get(key)
            if bucket is None:
                return
            bucket.refcount -= 1
            if bucket.refcount <= 0:
                del self._viewers[key]

    def encode_sync_response(self, principal: "Principal | None" = None) -> bytes:
        """Encode a SYNC_RESPONSE frame carrying the latest sequence, applying projection when configured."""
        seq = self.history_sequence
        if self._project_snapshot is None:
            return self.state.encode_sync_response(sequence=seq)
        projected = self._project_snapshot(self.state.snapshot(), principal)
        return StateDeltaFrame(
            opcode=StateOpcode.SYNC_RESPONSE,
            state_id=self.state.state_id,
            value=projected,
            sequence=seq,
        ).encode()

    def replay_since(self, last_sequence: int, principal: "Principal | None" = None) -> list[tuple[int, bytes]]:
        """Return the frames a viewer missed after ``last_sequence``, projected for ``principal``.

        A resume older than the retained window, or ahead of ``history_sequence``, gets one
        ``SYNC_RESPONSE`` snapshot tagged with ``history_sequence`` instead, so the viewer never
        skips a frame. Frames the projection suppresses are left out without renumbering the rest.

        Args:
            last_sequence: Sequence number of the last frame the viewer applied.
            principal: Viewer principal used for projection.

        Returns:
            ``(sequence, frame)`` pairs in order, or a single ``(history_sequence, snapshot)`` pair.
        """
        _, replayed = self._replay_since_with_sequence(last_sequence, principal=principal)
        return replayed

    def project_frame(
        self,
        frame: StateDeltaFrame,
        principal: "Principal | None" = None,
    ) -> StateDeltaFrame | None:
        """Project or suppress a delta or sync frame for a viewer principal."""
        if frame.opcode == StateOpcode.SYNC_RESPONSE:
            if self._project_snapshot is None:
                return frame
            snapshot = dict(frame.value) if isinstance(frame.value, dict) else {}
            return StateDeltaFrame(
                opcode=StateOpcode.SYNC_RESPONSE,
                state_id=frame.state_id,
                value=self._project_snapshot(snapshot, principal),
                sequence=frame.sequence,
            )
        if self._project_delta is None or frame.opcode not in _DELTA_OPCODES:
            return frame
        projected = self._project_delta(frame, principal)
        if projected is None or projected is frame:
            return projected
        if frame.sequence > 0 and projected.sequence == 0:
            return msgspec.structs.replace(projected, sequence=frame.sequence)
        return projected

    async def broadcast_pending(
        self,
        *,
        publish_fn: Callable[[str, bytes], Awaitable[None]] | None = None,
    ) -> list[bytes]:
        """Drain pending mutations from state, stamp sequence numbers, and broadcast to subscribers.

        Returns:
            Canonical encoded frames, in drain order.

        Raises:
            Exception: The first projector or publisher error, raised after every other
                viewer channel receives its frames.
        """
        effective_publish_fn = publish_fn if publish_fn is not None else self._publish_fn
        drained = self.state.drain_deltas()
        if not drained:
            return []
        pairs = self._stamp_and_record(drained)
        canonical = [payload for _, payload in pairs]
        if not self.is_projected:
            for stamped, payload in pairs:
                if effective_publish_fn is not None:
                    await effective_publish_fn(self.channel, payload)
                self._publish_sse_frame(self.channel, stamped)
            return canonical
        if effective_publish_fn is not None or self._stream_broker is not None:
            await self._publish_projected_frames(pairs, effective_publish_fn, raise_projection_errors=True)
        return canonical

    async def handle_client_frame(
        self,
        raw_bytes: bytes,
        *,
        principal: "Principal | None" = None,
        publish_fn: Callable[[str, bytes], Awaitable[None]] | None = None,
    ) -> list[bytes]:
        """Process an incoming client delta, sync, ping, or action frame and return outbound frames.

        Projector errors for other viewer groups are logged and never raised here.
        Client MessagePack can use noncanonical encodings. Encode each accepted
        delta once for history, publication and the caller.

        Raises:
            ValueError: When the frame is malformed.
            RuntimeError: When a projector edited a frame in place that the caller would receive.
            Exception: The first publisher error, or an error from the caller's own projection.
        """
        effective_publish_fn = publish_fn if publish_fn is not None else self._publish_fn
        frame = StateDeltaFrame.decode(raw_bytes)
        if frame.opcode == StateOpcode.PING:
            return [
                StateDeltaFrame(
                    opcode=StateOpcode.PONG,
                    state_id=self.state.state_id,
                    timestamp_ns=frame.timestamp_ns,
                    sequence=self.history_sequence,
                ).encode()
            ]
        if frame.opcode == StateOpcode.PONG:
            return []
        if frame.opcode == StateOpcode.SYNC_REQUEST:
            if frame.last_sequence > 0:
                current_sequence, replayed = self._replay_since_with_sequence(
                    frame.last_sequence,
                    principal=principal,
                )
                if not replayed:
                    return [
                        StateDeltaFrame(
                            opcode=StateOpcode.PONG,
                            state_id=self.state.state_id,
                            sequence=current_sequence,
                        ).encode()
                    ]
                return [raw for _, raw in replayed]
            return [self.encode_sync_response(principal=principal)]
        if frame.opcode == StateOpcode.ACTION_CALL:
            result_frame = await self.state.dispatch_action(frame)
            if not self.is_projected:
                outbound = await self.broadcast_pending(publish_fn=effective_publish_fn)
                outbound.append(result_frame.encode())
                return outbound
            drained = self.state.drain_deltas()
            pairs = self._stamp_and_record(drained) if drained else []
            if pairs and (effective_publish_fn is not None or self._stream_broker is not None):
                await self._publish_projected_frames(pairs, effective_publish_fn, raise_projection_errors=False)
            caller_outbound: list[bytes] = []
            for delta, payload in pairs:
                caller_frame = self._encode_for_caller(delta, payload, principal)
                if caller_frame is not None:
                    caller_outbound.append(caller_frame)
            caller_outbound.append(result_frame.encode())
            return caller_outbound
        if self.state.apply_delta(frame):
            ((stamped, encoded),) = self._stamp_and_record([frame])
            if not self.is_projected:
                if effective_publish_fn is not None:
                    await effective_publish_fn(self.channel, encoded)
                self._publish_sse_frame(self.channel, stamped)
                return [encoded]
            if effective_publish_fn is not None or self._stream_broker is not None:
                await self._publish_projected_frames(
                    [(stamped, encoded)], effective_publish_fn, raise_projection_errors=False
                )
            caller_frame = self._encode_for_caller(stamped, encoded, principal)
            return [] if caller_frame is None else [caller_frame]
        return []

    def _replay_since_with_sequence(
        self,
        last_sequence: int,
        principal: "Principal | None" = None,
    ) -> tuple[int, list[tuple[int, bytes]]]:
        with self._history_lock:
            current_sequence = self._sequence
            missing = current_sequence - last_sequence
            if missing < 0 or missing > len(self._history):
                snapshot_frames: list[bytes] | None = None
            elif missing == 0:
                return current_sequence, []
            else:
                snapshot_frames = list(self._history)[-missing:]
        if snapshot_frames is None:
            return current_sequence, [(current_sequence, self.encode_sync_response(principal=principal))]
        frames = enumerate(snapshot_frames, start=current_sequence - missing + 1)
        if not self.is_projected:
            return current_sequence, list(frames)
        replayed: list[tuple[int, bytes]] = []
        for sequence, raw in frames:
            encoded = self._encode_for_caller(StateDeltaFrame.decode(raw), raw, principal)
            if encoded is not None:
                replayed.append((sequence, encoded))
        return current_sequence, replayed

    def _stamp_and_record(self, frames: list[StateDeltaFrame]) -> list[tuple[StateDeltaFrame, bytes]]:
        pairs: list[tuple[StateDeltaFrame, bytes]] = []
        with self._history_lock:
            for frame in frames:
                self._sequence += 1
                stamped = msgspec.structs.replace(frame, sequence=self._sequence)
                encoded = stamped.encode()
                self._history.append(encoded)
                pairs.append((stamped, encoded))
        return pairs

    def _publish_sse_frame(self, topic: str, frame: StateDeltaFrame) -> None:
        broker = self._stream_broker
        if broker is None:
            return
        sse_mod = ensure_module("vertebra.agent.core.sse")
        payload: dict[str, Any] = {
            "opcode": int(frame.opcode),
            "state_id": frame.state_id,
            "sequence": frame.sequence,
            "timestamp_ns": frame.timestamp_ns,
        }
        if frame.opcode in (StateOpcode.FIELD_SET, StateOpcode.OBJECT_REPLACE):
            payload["field"] = self.state.field_name(frame.field_id)
            payload["field_id"] = frame.field_id
            payload["value"] = frame.value
        elif frame.opcode == StateOpcode.FIELD_DELETE:
            payload["field"] = self.state.field_name(frame.field_id)
            payload["field_id"] = frame.field_id
        elif frame.opcode in (StateOpcode.BATCH_PATCH, StateOpcode.SYNC_RESPONSE):
            payload["value"] = frame.value
        sse_frame = sse_mod.SseFrame(
            id=str(frame.sequence) if frame.sequence > 0 else "",
            event="snapshot" if frame.opcode == StateOpcode.SYNC_RESPONSE else "delta",
            data=encode_json_bytes(payload),
        )
        broker.publish(topic, sse_frame)

    def _track_bridge_task(self, task: asyncio.Task[None]) -> None:
        self._bridge_tasks.add(task)
        task.add_done_callback(self._bridge_tasks.discard)

    async def _publish_projected_frames(
        self,
        frames: list[tuple[StateDeltaFrame, bytes]],
        publish_fn: Callable[[str, bytes], Awaitable[None]] | None,
        *,
        raise_projection_errors: bool,
    ) -> None:
        """Project, encode once per distinct projected frame, and publish to each viewer channel."""
        if self._viewers is None or self._viewer_lock is None:
            return
        with self._viewer_lock:
            viewers = list(self._viewers.items())
        if not viewers:
            return
        deliveries: list[tuple[str, StateDeltaFrame, bytes]] = []
        projection_error: Exception | None = None
        for frame, canonical in frames:
            memo: dict[int, tuple[StateDeltaFrame, StateDeltaFrame, bytes]] = {id(frame): (frame, frame, canonical)}
            frame_deliveries: list[tuple[str, StateDeltaFrame, bytes]] = []
            reuses_canonical = False
            for _vkey, bucket in viewers:
                topic = bucket.topic
                try:
                    if frame.opcode == StateOpcode.SYNC_RESPONSE:
                        if self._project_snapshot is None:
                            raw_projected: StateDeltaFrame | None = frame
                        else:
                            snapshot = dict(frame.value) if isinstance(frame.value, dict) else {}
                            raw_projected = StateDeltaFrame(
                                opcode=StateOpcode.SYNC_RESPONSE,
                                state_id=frame.state_id,
                                value=self._project_snapshot(snapshot, bucket.principal),
                                sequence=frame.sequence,
                            )
                    elif self._project_delta is None or frame.opcode not in _DELTA_OPCODES:
                        raw_projected = frame
                    else:
                        raw_projected = self._project_delta(frame, bucket.principal)
                    if raw_projected is None:
                        continue
                    entry = memo.get(id(raw_projected))
                    if entry is not None:
                        projected = entry[1]
                        encoded = entry[2]
                        reuses_canonical = reuses_canonical or raw_projected is frame
                    else:
                        projected = (
                            msgspec.structs.replace(raw_projected, sequence=frame.sequence)
                            if frame.sequence > 0 and raw_projected.sequence == 0
                            else raw_projected
                        )
                        encoded = projected.encode()
                        memo[id(raw_projected)] = (raw_projected, projected, encoded)
                except Exception as exc:
                    _logger.exception("LiveStateRoom projection failed for viewer channel %r", topic)
                    if projection_error is None:
                        projection_error = exc
                    continue
                frame_deliveries.append((topic, projected, encoded))
            if (
                reuses_canonical
                and self._project_delta is not None
                and frame.opcode in _DELTA_OPCODES
                and _encoding_changed(frame, canonical)
            ):
                _logger.error(_MUTATED_FRAME_LOG, self.channel)
                if projection_error is None:
                    projection_error = RuntimeError(_MUTATED_FRAME_MSG)
                continue
            deliveries.extend(frame_deliveries)
        publish_error: Exception | None = None
        for channel_topic, projected_frame, encoded in deliveries:
            if publish_fn is not None:
                try:
                    await publish_fn(channel_topic, encoded)
                except Exception as exc:
                    _logger.exception("LiveStateRoom publish failed for viewer channel %r", channel_topic)
                    if publish_error is None:
                        publish_error = exc
            self._publish_sse_frame(channel_topic, projected_frame)
        if raise_projection_errors and projection_error is not None:
            raise projection_error
        if publish_error is not None:
            raise publish_error

    def _encode_for_caller(
        self,
        frame: StateDeltaFrame,
        canonical: bytes,
        principal: "Principal | None",
    ) -> bytes | None:
        """Encode the caller's projection of a frame, reusing the canonical bytes when unchanged."""
        projected = self.project_frame(frame, principal)
        if projected is None:
            return None
        if projected is not frame:
            return projected.encode()
        if self._project_delta is not None and frame.opcode in _DELTA_OPCODES and _encoding_changed(frame, canonical):
            raise RuntimeError(_MUTATED_FRAME_MSG)
        return canonical


_MUTATED_FRAME_MSG = "project_delta edited a delta frame in place; the frame is withheld"
_MUTATED_FRAME_LOG = (
    "LiveStateRoom project_delta edited a delta frame in place on room %r; withholding it from every viewer channel"
)
_IMMUTABLE_DELTA_TYPES: Final = (type(None), bool, int, float, str, bytes)
_RESERVED_STATE_ATTRS: Final[frozenset[str]] = frozenset({"state_id", "state_name"})


def _decode_snapshot_revision(raw: bytes | None) -> int:
    if raw is None:
        return 0
    try:
        decoded = decode_msgpack(raw)
    except msgspec.DecodeError:
        return 0
    if isinstance(decoded, dict):
        rev = decoded.get("revision")
        if isinstance(rev, int) and not isinstance(rev, bool) and rev >= 0:
            return rev
    return 0


def _encoding_changed(frame: StateDeltaFrame, canonical: bytes) -> bool:
    """Check mutable values for edits made by a projector returning the original frame."""
    if type(frame.value) in _IMMUTABLE_DELTA_TYPES:
        return False
    try:
        return frame.encode() != canonical
    except Exception:
        _logger.exception("LiveStateRoom could not re-encode a delta frame that project_delta returned unchanged")
        return True


_FNV64_OFFSET = 0xCBF29CE484222325
_FNV64_PRIME = 0x100000001B3
_FNV64_MASK = 0xFFFFFFFFFFFFFFFF

_FNV32_OFFSET = 0x811C9DC5
_FNV32_PRIME = 0x01000193
_FNV32_MASK = 0xFFFFFFFF
_HLC_WALL_MASK = 0x0000FFFFFFFFFFFF

_DELTA_OPCODES: frozenset[StateOpcode] = frozenset(
    {
        StateOpcode.FIELD_SET,
        StateOpcode.FIELD_DELETE,
        StateOpcode.OBJECT_REPLACE,
        StateOpcode.BATCH_PATCH,
    }
)

_OPCODE_ARITIES: dict[StateOpcode, tuple[int, ...]] = {
    StateOpcode.FIELD_SET: (5, 6),
    StateOpcode.FIELD_DELETE: (4, 5),
    StateOpcode.OBJECT_REPLACE: (5, 6),
    StateOpcode.SYNC_REQUEST: (2, 3),
    StateOpcode.SYNC_RESPONSE: (3, 4),
    StateOpcode.ACTION_CALL: (5,),
    StateOpcode.ACTION_RESULT: (4,),
    StateOpcode.BATCH_PATCH: (4, 5),
    StateOpcode.PING: (2, 3),
    StateOpcode.PONG: (2, 3, 4),
}


def _require_wire_int(value: Any, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        msg = f"State delta frame {field_name} must be an integer, got {type(value).__name__}"
        raise ValueError(msg)
    return value


def _require_non_negative_int(value: Any, field_name: str) -> int:
    parsed = _require_wire_int(value, field_name)
    if parsed < 0:
        msg = f"State delta frame {field_name} must be non-negative, got {parsed}"
        raise ValueError(msg)
    return parsed
