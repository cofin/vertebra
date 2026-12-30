"""Live Event State subdomain with MessagePack binary deltas and HLC Last-Write-Wins sync."""

import contextlib
import hashlib
import inspect
import logging
import threading
import time
from collections import deque
from collections.abc import Awaitable, Callable
from enum import IntEnum
from typing import TYPE_CHECKING, Any, ClassVar, Final

import msgspec

from vertebra.utils.serializers import decode_msgpack, encode_msgpack_bytes

if TYPE_CHECKING:
    from vertebra.framework.security import Principal

type SnapshotProjector = Callable[[dict[str, Any], Principal | None], dict[str, Any]]
type DeltaProjector = Callable[[StateDeltaFrame, Principal | None], StateDeltaFrame | None]
type ViewerKeyFn = Callable[[Principal | None], str]

__all__ = (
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
        elif op == StateOpcode.FIELD_DELETE:
            payload = [op, self.state_id, self.field_id, self.timestamp_ns]
        elif op == StateOpcode.SYNC_REQUEST:
            payload = [op, self.state_id]
        elif op == StateOpcode.SYNC_RESPONSE:
            payload = [op, self.state_id, self.value]
        elif op == StateOpcode.ACTION_CALL:
            payload = [op, self.state_id, self.field_id, self.call_id, self.value]
        elif op == StateOpcode.ACTION_RESULT:
            payload = [op, self.state_id, self.call_id, self.value]
        elif op == StateOpcode.BATCH_PATCH:
            payload = [op, self.state_id, self.timestamp_ns, self.value]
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
        expected_len = _OPCODE_ARITY.get(opcode)
        if expected_len is None or len(raw) != expected_len:
            msg = f"State delta opcode {opcode.name} requires {expected_len} elements, got {len(raw)}"
            raise ValueError(msg)
        sid = _require_wire_int(raw[1], "state_id")
        if opcode in (StateOpcode.FIELD_SET, StateOpcode.OBJECT_REPLACE):
            return cls(
                opcode=opcode,
                state_id=sid,
                field_id=_require_wire_int(raw[2], "field_id"),
                timestamp_ns=_require_wire_int(raw[3], "timestamp_ns"),
                value=raw[4],
            )
        if opcode == StateOpcode.FIELD_DELETE:
            return cls(
                opcode=opcode,
                state_id=sid,
                field_id=_require_wire_int(raw[2], "field_id"),
                timestamp_ns=_require_wire_int(raw[3], "timestamp_ns"),
            )
        if opcode == StateOpcode.SYNC_REQUEST:
            return cls(opcode=opcode, state_id=sid)
        if opcode == StateOpcode.SYNC_RESPONSE:
            return cls(opcode=opcode, state_id=sid, value=raw[2])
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
        return cls(
            opcode=opcode,
            state_id=sid,
            timestamp_ns=_require_wire_int(raw[2], "timestamp_ns"),
            value=raw[3],
        )


class LiveState:
    """Reactive server-client synchronized state object with LWW conflict resolution."""

    __slots__ = ("__dict__", "_field_names", "_field_timestamps", "_hlc", "_pending_deltas")

    state_id: ClassVar[int] = 0
    _field_ids: ClassVar[dict[str, int]] = {}
    __vertebra_state_id__: ClassVar[int] = 0
    __vertebra_field_map__: ClassVar[dict[int, str]] = {}
    __vertebra_actions__: ClassVar[dict[int, str]] = {}
    _max_pending_deltas: ClassVar[int] = 256

    _hlc: HybridLogicalClock
    _field_timestamps: dict[int, int]
    _pending_deltas: dict[int, StateDeltaFrame]
    _field_names: dict[int, str]

    def __init__(self, **initial: Any) -> None:
        """Initialize reactive state instance with initial field values."""
        object.__setattr__(self, "_hlc", HybridLogicalClock())
        object.__setattr__(self, "_field_timestamps", {})
        object.__setattr__(self, "_pending_deltas", {})
        object.__setattr__(self, "_field_names", dict(self.__class__.__vertebra_field_map__))
        for base in reversed(type(self).__mro__):
            if base is LiveState or not issubclass(base, LiveState):
                continue
            for key, value in base.__dict__.items():
                if (
                    key != "state_id"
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

    @staticmethod
    def compute_state_id(name: str) -> int:
        """Compute the deterministic 64-bit FNV-1a state identifier shared with the TypeScript client."""
        digest = _FNV64_OFFSET
        for byte in name.encode("utf-8"):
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

    def __init_subclass__(cls, **kwargs: Any) -> None:
        """Compile state and field identifier maps across the LiveState MRO."""
        super().__init_subclass__(**kwargs)
        sid = cls.compute_state_id(cls.__name__)
        cls.state_id = sid
        cls.__vertebra_state_id__ = sid
        field_ids: dict[str, int] = {}
        field_map: dict[int, str] = {}
        actions: dict[int, str] = {}
        for base in reversed(cls.__mro__):
            if base is LiveState or not issubclass(base, LiveState):
                continue
            for name in inspect.get_annotations(base):
                if not name.startswith("_"):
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
        """Record reactive mutations, advancing the HLC clock and emitting an LWW delta frame."""
        if name.startswith("_"):
            object.__setattr__(self, name, value)
            return
        fid = self._field_ids.get(name)
        if fid is None:
            fid = self.compute_field_id(name)
        self._field_names[fid] = name
        ts = self._hlc.tick()
        self._field_timestamps[fid] = ts
        object.__setattr__(self, name, value)
        frame = StateDeltaFrame(
            opcode=StateOpcode.FIELD_SET,
            state_id=self.state_id,
            field_id=fid,
            timestamp_ns=ts,
            value=value,
        )
        if fid not in self._pending_deltas and len(self._pending_deltas) >= self._max_pending_deltas:
            oldest_key = next(iter(self._pending_deltas))
            del self._pending_deltas[oldest_key]
        self._pending_deltas[fid] = frame

    def delete_field(self, name: str) -> None:
        """Delete a reactive field and emit a FIELD_DELETE tombstone delta."""
        fid = self._field_ids.get(name) or self.compute_field_id(name)
        ts = self._hlc.tick()
        self._field_timestamps[fid] = ts
        with contextlib.suppress(AttributeError):
            object.__delattr__(self, name)
        frame = StateDeltaFrame(
            opcode=StateOpcode.FIELD_DELETE,
            state_id=self.state_id,
            field_id=fid,
            timestamp_ns=ts,
        )
        if fid not in self._pending_deltas and len(self._pending_deltas) >= self._max_pending_deltas:
            oldest_key = next(iter(self._pending_deltas))
            del self._pending_deltas[oldest_key]
        self._pending_deltas[fid] = frame

    def drain_deltas(self) -> list[StateDeltaFrame]:
        """Drain and return all pending state delta frames."""
        deltas = list(self._pending_deltas.values())
        self._pending_deltas.clear()
        return deltas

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

    def encode_sync_response(self) -> bytes:
        """Encode a full SYNC_RESPONSE frame for initial client hydration."""
        return StateDeltaFrame(
            opcode=StateOpcode.SYNC_RESPONSE,
            state_id=self.state_id,
            value=self.snapshot(),
        ).encode()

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
                if not isinstance(name, str) or name.startswith("_"):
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
    """Synchronizes a LiveState across connected WebSocket or Litestar Channels subscribers.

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
        "_history",
        "_history_lock",
        "_project_delta",
        "_project_snapshot",
        "_publish_fn",
        "_sequence",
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
        """
        self.channel = channel
        self.state = state
        self._publish_fn = publish_fn
        self._history: deque[bytes] = deque(maxlen=max_history_size)
        self._history_lock = threading.Lock()
        self._sequence = 0
        self._project_snapshot = project_snapshot
        self._project_delta = project_delta
        self._viewer_key = viewer_key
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
        """Encode a SYNC_RESPONSE frame, applying snapshot projection when configured."""
        if self._project_snapshot is None:
            return self.state.encode_sync_response()
        projected = self._project_snapshot(self.state.snapshot(), principal)
        return StateDeltaFrame(
            opcode=StateOpcode.SYNC_RESPONSE,
            state_id=self.state.state_id,
            value=projected,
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
        with self._history_lock:
            current_sequence = self._sequence
            missing = current_sequence - last_sequence
            if missing < 0 or missing > len(self._history):
                snapshot_frames: list[bytes] | None = None
            elif missing == 0:
                return []
            else:
                snapshot_frames = list(self._history)[-missing:]
        if snapshot_frames is None:
            return [(current_sequence, self.encode_sync_response(principal=principal))]
        frames = enumerate(snapshot_frames, start=current_sequence - missing + 1)
        if not self.is_projected:
            return list(frames)
        replayed: list[tuple[int, bytes]] = []
        for sequence, raw in frames:
            encoded = self._encode_for_caller(StateDeltaFrame.decode(raw), raw, principal)
            if encoded is not None:
                replayed.append((sequence, encoded))
        return replayed

    def project_frame(
        self,
        frame: StateDeltaFrame,
        principal: "Principal | None" = None,
    ) -> StateDeltaFrame | None:
        """Project or suppress a delta frame for a viewer principal."""
        if self._project_delta is None or frame.opcode not in _DELTA_OPCODES:
            return frame
        return self._project_delta(frame, principal)

    async def _publish_projected_frames(
        self,
        frames: list[tuple[StateDeltaFrame, bytes]],
        publish_fn: Callable[[str, bytes], Awaitable[None]],
        *,
        raise_projection_errors: bool,
    ) -> None:
        """Project, encode once per distinct projected frame, and publish to each viewer channel.

        Args:
            frames: Canonical frames paired with their canonical encodings.
            publish_fn: Callback that publishes encoded bytes to a viewer channel.
            raise_projection_errors: Whether to raise the first projector error after publishing.
                A frame whose projector edited it in place counts as a projector error and is
                withheld from every viewer channel.

        Raises:
            Exception: The first projector error when ``raise_projection_errors`` is set, otherwise
                the first publisher error.
        """
        if self._viewers is None or self._viewer_lock is None:
            return
        with self._viewer_lock:
            viewers = list(self._viewers.items())
        if not viewers:
            return
        deliveries: list[tuple[str, bytes]] = []
        projection_error: Exception | None = None
        for frame, canonical in frames:
            memo: dict[int, tuple[StateDeltaFrame, bytes]] = {id(frame): (frame, canonical)}
            frame_deliveries: list[tuple[str, bytes]] = []
            reuses_canonical = False
            for _vkey, bucket in viewers:
                topic = bucket.topic
                try:
                    projected = self.project_frame(frame, bucket.principal)
                    if projected is None:
                        continue
                    entry = memo.get(id(projected))
                    if entry is not None:
                        encoded = entry[1]
                        reuses_canonical = reuses_canonical or projected is frame
                    else:
                        encoded = projected.encode()
                        memo[id(projected)] = (projected, encoded)
                except Exception as exc:
                    _logger.exception("LiveStateRoom projection failed for viewer channel %r", topic)
                    if projection_error is None:
                        projection_error = exc
                    continue
                frame_deliveries.append((topic, encoded))
            if reuses_canonical and self._project_delta is not None and _encoding_changed(frame, canonical):
                _logger.error(_MUTATED_FRAME_LOG, self.channel)
                if projection_error is None:
                    projection_error = RuntimeError(_MUTATED_FRAME_MSG)
                continue
            deliveries.extend(frame_deliveries)
        publish_error: Exception | None = None
        for channel_topic, encoded in deliveries:
            try:
                await publish_fn(channel_topic, encoded)
            except Exception as exc:
                _logger.exception("LiveStateRoom publish failed for viewer channel %r", channel_topic)
                if publish_error is None:
                    publish_error = exc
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
        """Encode the caller's projection of a frame, reusing the canonical bytes when unchanged.

        Returns:
            The caller's encoded frame, or ``None`` when the projection suppresses it.

        Raises:
            RuntimeError: When the projector returned the input frame after editing it in place.
        """
        projected = self.project_frame(frame, principal)
        if projected is None:
            return None
        if projected is not frame:
            return projected.encode()
        if self._project_delta is not None and _encoding_changed(frame, canonical):
            raise RuntimeError(_MUTATED_FRAME_MSG)
        return canonical

    async def broadcast_pending(
        self,
        *,
        publish_fn: Callable[[str, bytes], Awaitable[None]] | None = None,
    ) -> list[bytes]:
        """Drain pending mutations from state and broadcast them to channel or attached viewer channels.

        Returns:
            Canonical encoded frames, in drain order.

        Raises:
            Exception: The first projector or publisher error, raised after every other
                viewer channel receives its frames.
        """
        effective_publish_fn = publish_fn if publish_fn is not None else self._publish_fn
        if not self.is_projected:
            frames = self.state.drain_encoded_deltas()
            for payload in frames:
                with self._history_lock:
                    self._history.append(payload)
                    self._sequence += 1
                if effective_publish_fn is not None:
                    await effective_publish_fn(self.channel, payload)
            return frames
        pairs = [(frame, frame.encode()) for frame in self.state.drain_deltas()]
        canonical = [payload for _, payload in pairs]
        if canonical:
            with self._history_lock:
                self._history.extend(canonical)
                self._sequence += len(canonical)
        if pairs and effective_publish_fn is not None:
            await self._publish_projected_frames(pairs, effective_publish_fn, raise_projection_errors=True)
        return canonical

    async def handle_client_frame(
        self,
        raw_bytes: bytes,
        *,
        principal: "Principal | None" = None,
        publish_fn: Callable[[str, bytes], Awaitable[None]] | None = None,
    ) -> list[bytes]:
        """Process an incoming client delta or action frame and return outbound response frames.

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
        if frame.opcode == StateOpcode.SYNC_REQUEST:
            return [self.encode_sync_response(principal=principal)]
        if frame.opcode == StateOpcode.ACTION_CALL:
            result_frame = await self.state.dispatch_action(frame)
            if not self.is_projected:
                outbound = await self.broadcast_pending(publish_fn=effective_publish_fn)
                outbound.append(result_frame.encode())
                return outbound
            pairs = [(delta, delta.encode()) for delta in self.state.drain_deltas()]
            if pairs:
                with self._history_lock:
                    self._history.extend(payload for _, payload in pairs)
                    self._sequence += len(pairs)
            if pairs and effective_publish_fn is not None:
                await self._publish_projected_frames(pairs, effective_publish_fn, raise_projection_errors=False)
            caller_outbound: list[bytes] = []
            for delta, payload in pairs:
                caller_frame = self._encode_for_caller(delta, payload, principal)
                if caller_frame is not None:
                    caller_outbound.append(caller_frame)
            caller_outbound.append(result_frame.encode())
            return caller_outbound
        if self.state.apply_delta(frame):
            encoded = frame.encode()
            with self._history_lock:
                self._history.append(encoded)
                self._sequence += 1
            if not self.is_projected:
                if effective_publish_fn is not None:
                    await effective_publish_fn(self.channel, encoded)
                return [encoded]
            if effective_publish_fn is not None:
                await self._publish_projected_frames(
                    [(frame, encoded)], effective_publish_fn, raise_projection_errors=False
                )
            caller_frame = self._encode_for_caller(frame, encoded, principal)
            return [] if caller_frame is None else [caller_frame]
        return []


_MUTATED_FRAME_MSG = "project_delta edited a delta frame in place; the frame is withheld"
_MUTATED_FRAME_LOG = (
    "LiveStateRoom project_delta edited a delta frame in place on room %r; withholding it from every viewer channel"
)


_IMMUTABLE_DELTA_TYPES: Final = (type(None), bool, int, float, str, bytes)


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

_OPCODE_ARITY: dict[StateOpcode, int] = {
    StateOpcode.FIELD_SET: 5,
    StateOpcode.FIELD_DELETE: 4,
    StateOpcode.OBJECT_REPLACE: 5,
    StateOpcode.SYNC_REQUEST: 2,
    StateOpcode.SYNC_RESPONSE: 3,
    StateOpcode.ACTION_CALL: 5,
    StateOpcode.ACTION_RESULT: 4,
    StateOpcode.BATCH_PATCH: 4,
}


def _require_wire_int(value: Any, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        msg = f"State delta frame {field_name} must be an integer, got {type(value).__name__}"
        raise ValueError(msg)
    return value
