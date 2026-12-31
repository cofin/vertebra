"""Unit tests for Live Event State MessagePack deltas, HLC LWW, and LiveStateRoom."""

import asyncio
import time
from typing import Any

import pytest

from tests.unit.agent._sse import HubCapture
from vertebra._vertebra import TopicSubscription
from vertebra.cache import AsyncCacheStore
from vertebra.db import CDCConfig, ChangeFeed
from vertebra.framework.queues.events import QueueEventLog
from vertebra.framework.realtime import live as live_mod
from vertebra.framework.realtime.channels import ChannelBus
from vertebra.framework.realtime.live import (
    HybridLogicalClock,
    LiveState,
    LiveStateRoom,
    StateDeltaFrame,
    StateOpcode,
    live_action,
)
from vertebra.framework.realtime.streams import HubStreamBroker
from vertebra.framework.security import Principal
from vertebra.utils.serializers import decode_json, encode_msgpack_bytes


class GameState(LiveState):
    """Test LiveState matching Rust state_id('GameState') and field_id('score')."""

    score: int = 0
    player: str = "anon"

    @live_action
    async def add_points(self, delta: int) -> int:
        self.score += delta
        return self.score


def test_fnv1a_hashes_match_rust_core() -> None:
    """Verify Python FNV-1a state_id and field_id match vertebra-core::protocol::state."""
    assert LiveState.compute_state_id("GameState") == 0x374157F8DDD4C9A8
    assert LiveState.compute_field_id("score") == 0xD22F9095


def test_hlc_tick_and_receive_monotonicity() -> None:
    """Verify HybridLogicalClock advances monotonically across same-millisecond ticks."""
    clock = HybridLogicalClock(wall_ms=1000, logical=0)
    ts1 = clock.tick(now_ms=1000)
    ts2 = clock.tick(now_ms=1000)
    assert ts2 > ts1

    remote_clock = HybridLogicalClock(wall_ms=2000, logical=5)
    merged = clock.receive(remote_clock.pack(), now_ms=1500)
    unpacked = HybridLogicalClock.unpack(merged)
    assert unpacked.wall_ms == 2000
    assert unpacked.logical == 6


def test_live_state_mutation_and_lww_resolution() -> None:
    """Verify field mutations emit MessagePack deltas and resolve LWW conflicts."""
    state = GameState(score=10)
    state.score = 25
    deltas = state.drain_deltas()
    assert len(deltas) == 1
    assert deltas[0].opcode == StateOpcode.FIELD_SET
    assert deltas[0].field_id == LiveState.compute_field_id("score")
    assert deltas[0].value == 25

    stale_frame = StateDeltaFrame(
        opcode=StateOpcode.FIELD_SET,
        state_id=state.state_id,
        field_id=LiveState.compute_field_id("score"),
        timestamp_ns=deltas[0].timestamp_ns - 1,
        value=5,
    )
    assert not state.apply_delta(stale_frame)
    assert state.score == 25

    newer_frame = StateDeltaFrame(
        opcode=StateOpcode.FIELD_SET,
        state_id=state.state_id,
        field_id=LiveState.compute_field_id("score"),
        timestamp_ns=deltas[0].timestamp_ns + 100,
        value=99,
    )
    assert state.apply_delta(newer_frame)
    assert state.score == 99


async def test_live_state_room_action_call_and_broadcast() -> None:
    """Verify LiveStateRoom processes ACTION_CALL frames and broadcasts state deltas."""
    published: list[tuple[str, bytes]] = []

    async def publish_fn(channel: str, payload: bytes) -> None:
        published.append((channel, payload))

    state = GameState(score=10)
    room = LiveStateRoom("room:1", state, publish_fn=publish_fn)

    call_frame = StateDeltaFrame(
        opcode=StateOpcode.ACTION_CALL,
        state_id=state.state_id,
        field_id=LiveState.compute_field_id("add_points"),
        call_id=42,
        value={"delta": 15},
    ).encode()
    responses = await room.handle_client_frame(call_frame)
    assert len(responses) == 2
    delta_out = StateDeltaFrame.decode(responses[0])
    result_out = StateDeltaFrame.decode(responses[1])
    assert delta_out.opcode == StateOpcode.FIELD_SET
    assert delta_out.value == 25
    assert result_out.opcode == StateOpcode.ACTION_RESULT
    assert result_out.call_id == 42
    assert result_out.value == 25
    assert len(published) == 1


def test_live_state_coalesces_and_promotes_overflow_without_dropping_mutations() -> None:
    """Mutating one field 1,000 times coalesces to 1 delta; >256 fields promote to a lossless full BATCH_PATCH."""
    state = GameState(score=0)
    for i in range(1, 1001):
        state.score = i
    deltas = state.flush_deltas()
    assert len(deltas) == 1
    assert deltas[0].value == 1000
    assert deltas[0].field_id == LiveState.compute_field_id("score")

    for i in range(300):
        setattr(state, f"dynamic_field_{i}", i)
    dynamic_deltas = state.flush_deltas()
    assert len(dynamic_deltas) == 1
    assert dynamic_deltas[0].opcode == StateOpcode.BATCH_PATCH
    assert isinstance(dynamic_deltas[0].value, dict)
    for i in range(300):
        assert dynamic_deltas[0].value[f"dynamic_field_{i}"] == i

    for i in range(260):
        state.delete_field(f"dynamic_field_{i}")
    delete_overflow = state.flush_deltas()
    assert len(delete_overflow) == 1
    assert delete_overflow[0].opcode == StateOpcode.SYNC_RESPONSE
    assert "dynamic_field_0" not in delete_overflow[0].value
    assert delete_overflow[0].value["dynamic_field_299"] == 299


def test_live_state_wire_hex_format() -> None:
    """Verify StateDeltaFrame MessagePack encoding matches expected wire hex string."""
    frame = StateDeltaFrame(
        opcode=StateOpcode.FIELD_SET,
        state_id=0x374157F8DDD4C9A8,
        field_id=0xD22F9095,
        timestamp_ns=1000,
        value=42,
    )
    assert frame.encode().hex() == "9501cf374157f8ddd4c9a8ced22f9095cd03e82a"


@pytest.mark.parametrize(
    "payload",
    [
        {"not": "a-list"},
        [StateOpcode.FIELD_SET],
        [StateOpcode.FIELD_SET, 1, 2],
        [StateOpcode.SYNC_REQUEST, 1, 99, 100],
        [StateOpcode.SYNC_REQUEST, 1, -1],
        [StateOpcode.FIELD_DELETE, 1, 2, 3, 4, 5],
        [StateOpcode.SYNC_RESPONSE, 1],
        [StateOpcode.ACTION_CALL, 1, 2, 3],
        [StateOpcode.ACTION_RESULT, 1, 2],
        [StateOpcode.BATCH_PATCH, 1, 2, 3, 4, 5],
        [StateOpcode.PING, 1, 2, 3],
        [StateOpcode.PONG, 1, 2, 3, 4],
        [True, 1],
        ["FIELD_SET", 1, 2, 3, 4],
        [0xFE, 1, 2],
        [StateOpcode.FIELD_SET, 1, True, 3, "x"],
    ],
    ids=[
        "non-list",
        "single-item",
        "field-set-short",
        "sync-request-extra",
        "sync-request-negative-seq",
        "field-delete-extra",
        "sync-response-short",
        "action-call-short",
        "action-result-short",
        "batch-patch-extra",
        "ping-extra",
        "pong-extra",
        "bool-opcode",
        "str-opcode",
        "unknown-opcode",
        "bool-field-id",
    ],
)
def test_state_delta_frame_decode_rejects_invalid_arity_and_types(payload: Any) -> None:
    """Verify StateDeltaFrame.decode raises ValueError on wrong sequence arity, non-list, or bad opcode."""
    encoded = encode_msgpack_bytes(payload)
    with pytest.raises(ValueError):
        StateDeltaFrame.decode(encoded)


async def test_live_state_subclass_inherits_mro_annotations_and_actions() -> None:
    """Verify LiveState subclasses inherit base annotations, defaults, deltas, and @live_action methods."""

    class BaseState(LiveState):
        count: int = 0

        @live_action
        async def bump(self, amount: int = 1) -> int:
            self.count += amount
            return self.count

    class ChildState(BaseState):
        label: str = "init"

    state = ChildState()
    assert state.snapshot() == {"count": 0, "label": "init"}

    state.count = 5
    state.label = "updated"
    deltas = state.drain_deltas()
    assert len(deltas) == 1
    assert deltas[0].opcode == StateOpcode.BATCH_PATCH
    assert deltas[0].value == {"count": 5, "label": "updated"}

    room = LiveStateRoom("room:mro", state)
    call_frame = StateDeltaFrame(
        opcode=StateOpcode.ACTION_CALL,
        state_id=state.state_id,
        field_id=LiveState.compute_field_id("bump"),
        call_id=7,
        value={"amount": 3},
    ).encode()
    responses = await room.handle_client_frame(call_frame)
    assert len(responses) == 2
    assert state.count == 8


class SecretDocState(LiveState):
    """Test LiveState holding both public and sensitive fields for projection tests."""

    title: str = "draft"
    secret_note: str = "classified"

    @live_action
    async def update_secret(self, title: str, secret_note: str) -> str:
        self.title = title
        self.secret_note = secret_note
        return "ok"


def _role_viewer_key(principal: Principal | None) -> str:
    if principal is None:
        return "guest"
    if "admin" in principal.roles:
        return "admin"
    if "member" in principal.roles:
        return "member"
    return "guest"


def _project_doc_snapshot(snapshot: dict[str, Any], principal: Principal | None) -> dict[str, Any]:
    if principal is not None and "admin" in principal.roles:
        return dict(snapshot)
    if principal is not None and "member" in principal.roles:
        redacted = dict(snapshot)
        if "secret_note" in redacted:
            redacted["secret_note"] = "***"
        return redacted
    return {k: v for k, v in snapshot.items() if k != "secret_note"}


def _project_doc_delta(
    state: SecretDocState,
    frame: StateDeltaFrame,
    principal: Principal | None,
) -> StateDeltaFrame | None:
    if principal is None or ("admin" not in principal.roles and "member" not in principal.roles):
        return None
    if "admin" in principal.roles:
        return frame
    if frame.opcode == StateOpcode.BATCH_PATCH and isinstance(frame.value, dict):
        redacted_patch = {k: ("***" if k == "secret_note" else v) for k, v in frame.value.items()}
        return StateDeltaFrame(
            opcode=frame.opcode,
            state_id=frame.state_id,
            field_id=frame.field_id,
            timestamp_ns=frame.timestamp_ns,
            value=redacted_patch,
        )
    if state.field_name(frame.field_id) == "secret_note":
        if frame.opcode == StateOpcode.FIELD_DELETE:
            return StateDeltaFrame(
                opcode=StateOpcode.FIELD_SET,
                state_id=frame.state_id,
                field_id=frame.field_id,
                timestamp_ns=frame.timestamp_ns,
                value="***",
            )
        return StateDeltaFrame(
            opcode=frame.opcode,
            state_id=frame.state_id,
            field_id=frame.field_id,
            timestamp_ns=frame.timestamp_ns,
            value="***",
        )
    return frame


async def test_unprojected_room_preserves_single_channel_fast_path() -> None:
    """Verify unprojected LiveStateRoom allocates no viewer tracking and publishes once to room.channel."""
    published: list[tuple[str, bytes]] = []

    async def publish_fn(channel: str, payload: bytes) -> None:
        published.append((channel, payload))

    state = GameState(score=1)
    room = LiveStateRoom("room:fast", state, publish_fn=publish_fn)
    principal = Principal(subject="alice", roles=frozenset({"admin"}))

    assert room.is_projected is False
    assert room._viewers is None
    assert room._viewer_lock is None
    assert room.active_viewer_channels == ()
    assert room.viewer_channel(principal) == "room:fast"
    assert room.attach_viewer(principal) == "room:fast"
    room.detach_viewer("room:fast")

    state.score = 7
    sent = await room.broadcast_pending()
    assert len(sent) == 1
    assert len(published) == 1
    assert published[0][0] == "room:fast"
    assert published[0][1] == sent[0]
    assert room.published_frames == sent


@pytest.mark.parametrize(
    ("principal", "expected_key"),
    [
        (None, "anonymous"),
        (Principal(subject=""), "anonymous"),
        (Principal(subject="alice"), "alice"),
        (Principal(subject="alice", tenant_id="acme"), "acme:alice"),
    ],
    ids=["none", "empty-subject", "subject-only", "tenant-and-subject"],
)
def test_resolve_viewer_key_default_behavior(principal: Principal | None, expected_key: str) -> None:
    """Verify default viewer key resolution for anonymous, subject-only, and tenant principals."""
    room = LiveStateRoom("room:keys", SecretDocState(), project_snapshot=_project_doc_snapshot)
    assert room.resolve_viewer_key(principal) == expected_key
    assert room.viewer_channel(principal) == f"room:keys#{expected_key}"


async def test_snapshot_projection_for_sync_response_and_sync_request() -> None:
    """Verify encode_sync_response and SYNC_REQUEST project snapshots per principal."""
    state = SecretDocState(title="plan", secret_note="top-secret")
    room = LiveStateRoom(
        "doc:1",
        state,
        project_snapshot=_project_doc_snapshot,
        viewer_key=_role_viewer_key,
    )
    admin = Principal(subject="adm-1", roles=frozenset({"admin"}))
    member = Principal(subject="mem-1", roles=frozenset({"member"}))
    guest = Principal(subject="gst-1", roles=frozenset())

    admin_snap = StateDeltaFrame.decode(room.encode_sync_response(principal=admin))
    member_snap = StateDeltaFrame.decode(room.encode_sync_response(principal=member))
    guest_snap = StateDeltaFrame.decode(room.encode_sync_response(principal=guest))

    assert admin_snap.value == {"title": "plan", "secret_note": "top-secret"}
    assert member_snap.value == {"title": "plan", "secret_note": "***"}
    assert guest_snap.value == {"title": "plan"}

    sync_req = StateDeltaFrame(opcode=StateOpcode.SYNC_REQUEST, state_id=state.state_id).encode()
    admin_resp = await room.handle_client_frame(sync_req, principal=admin)
    guest_resp = await room.handle_client_frame(sync_req, principal=guest)

    assert len(admin_resp) == 1
    assert len(guest_resp) == 1
    assert StateDeltaFrame.decode(admin_resp[0]).value == {"title": "plan", "secret_note": "top-secret"}
    assert StateDeltaFrame.decode(guest_resp[0]).value == {"title": "plan"}


@pytest.mark.parametrize(
    ("opcode", "value", "expected_member_opcode", "expected_member_value"),
    [
        (StateOpcode.FIELD_SET, "secret-v2", StateOpcode.FIELD_SET, "***"),
        (StateOpcode.OBJECT_REPLACE, {"nested": "secret-obj"}, StateOpcode.OBJECT_REPLACE, "***"),
        (StateOpcode.FIELD_DELETE, None, StateOpcode.FIELD_SET, "***"),
        (
            StateOpcode.BATCH_PATCH,
            {"title": "public-v2", "secret_note": "secret-batch"},
            StateOpcode.BATCH_PATCH,
            {"title": "public-v2", "secret_note": "***"},
        ),
    ],
    ids=["field-set", "object-replace", "field-delete", "batch-patch"],
)
async def test_delta_projection_across_all_four_opcodes(
    opcode: StateOpcode,
    value: Any,
    expected_member_opcode: StateOpcode,
    expected_member_value: Any,
) -> None:
    """Verify per-viewer projection, redaction, suppression, and canonical history across all delta opcodes."""
    published: list[tuple[str, bytes]] = []

    async def publish_fn(channel: str, payload: bytes) -> None:
        published.append((channel, payload))

    state = SecretDocState(title="init", secret_note="initial-secret")
    room = LiveStateRoom(
        "doc:2",
        state,
        publish_fn=publish_fn,
        project_snapshot=_project_doc_snapshot,
        project_delta=lambda f, p: _project_doc_delta(state, f, p),
        viewer_key=_role_viewer_key,
    )
    admin = Principal(subject="adm", roles=frozenset({"admin"}))
    member = Principal(subject="mem", roles=frozenset({"member"}))
    guest = Principal(subject="gst", roles=frozenset())

    assert room.attach_viewer(admin) == "doc:2#admin"
    assert room.attach_viewer(member) == "doc:2#member"
    assert room.attach_viewer(guest) == "doc:2#guest"

    secret_fid = LiveState.compute_field_id("secret_note")
    ts = state._hlc.tick() + 100
    incoming = StateDeltaFrame(
        opcode=opcode,
        state_id=state.state_id,
        field_id=0 if opcode == StateOpcode.BATCH_PATCH else secret_fid,
        timestamp_ns=ts,
        value=value,
    )
    raw = incoming.encode()

    caller_frames = await room.handle_client_frame(raw, principal=member)
    assert len(caller_frames) == 1
    caller_decoded = StateDeltaFrame.decode(caller_frames[0])
    assert caller_decoded.opcode == expected_member_opcode
    assert caller_decoded.value == expected_member_value

    by_channel = {channel: StateDeltaFrame.decode(payload) for channel, payload in published}
    assert set(by_channel) == {"doc:2#admin", "doc:2#member"}
    assert by_channel["doc:2#admin"].opcode == opcode
    assert by_channel["doc:2#admin"].value == value
    assert by_channel["doc:2#member"].opcode == expected_member_opcode
    assert by_channel["doc:2#member"].value == expected_member_value

    assert len(room.published_frames) == 1
    canonical = StateDeltaFrame.decode(room.published_frames[0])
    assert canonical.opcode == opcode
    assert canonical.value == value

    guest_ts = ts + 100
    guest_incoming = StateDeltaFrame(
        opcode=opcode,
        state_id=state.state_id,
        field_id=0 if opcode == StateOpcode.BATCH_PATCH else secret_fid,
        timestamp_ns=guest_ts,
        value=value,
    )
    guest_caller_frames = await room.handle_client_frame(guest_incoming.encode(), principal=guest)
    assert guest_caller_frames == []
    assert len(room.published_frames) == 2


async def test_action_call_projects_deltas_per_viewer_and_for_caller() -> None:
    """Verify ACTION_CALL broadcasts projected deltas to viewers and returns caller-projected deltas plus ACTION_RESULT."""
    published: list[tuple[str, bytes]] = []

    async def publish_fn(channel: str, payload: bytes) -> None:
        published.append((channel, payload))

    state = SecretDocState(title="v1", secret_note="s1")
    room = LiveStateRoom(
        "doc:action",
        state,
        publish_fn=publish_fn,
        project_delta=lambda f, p: _project_doc_delta(state, f, p),
        viewer_key=_role_viewer_key,
    )
    admin = Principal(subject="adm", roles=frozenset({"admin"}))
    member = Principal(subject="mem", roles=frozenset({"member"}))
    guest = Principal(subject="gst", roles=frozenset())

    room.attach_viewer(admin)
    room.attach_viewer(member)
    room.attach_viewer(guest)

    call_bytes = StateDeltaFrame(
        opcode=StateOpcode.ACTION_CALL,
        state_id=state.state_id,
        field_id=LiveState.compute_field_id("update_secret"),
        call_id=9,
        value={"title": "v2", "secret_note": "s2"},
    ).encode()

    member_out = await room.handle_client_frame(call_bytes, principal=member)
    decoded_out = [StateDeltaFrame.decode(raw) for raw in member_out]
    assert decoded_out[-1].opcode == StateOpcode.ACTION_RESULT
    assert decoded_out[-1].call_id == 9
    assert decoded_out[-1].value == "ok"

    assert len(decoded_out) == 2
    assert decoded_out[0].opcode == StateOpcode.BATCH_PATCH
    assert decoded_out[0].value == {"title": "v2", "secret_note": "***"}

    admin_published = [StateDeltaFrame.decode(p) for ch, p in published if ch == "doc:action#admin"]
    member_published = [StateDeltaFrame.decode(p) for ch, p in published if ch == "doc:action#member"]
    guest_published = [StateDeltaFrame.decode(p) for ch, p in published if ch == "doc:action#guest"]
    assert len(admin_published) == 1 and admin_published[0].value == {"title": "v2", "secret_note": "s2"}
    assert len(member_published) == 1 and member_published[0].value == {"title": "v2", "secret_note": "***"}
    assert guest_published == []

    assert len(room.published_frames) == 1
    assert StateDeltaFrame.decode(room.published_frames[0]).opcode == StateOpcode.BATCH_PATCH
    assert StateDeltaFrame.decode(room.published_frames[0]).value == {"title": "v2", "secret_note": "s2"}

    guest_call = StateDeltaFrame(
        opcode=StateOpcode.ACTION_CALL,
        state_id=state.state_id,
        field_id=LiveState.compute_field_id("update_secret"),
        call_id=10,
        value={"title": "v3", "secret_note": "s3"},
    ).encode()
    guest_out = await room.handle_client_frame(guest_call, principal=guest)
    assert len(guest_out) == 1
    assert StateDeltaFrame.decode(guest_out[0]).opcode == StateOpcode.ACTION_RESULT
    assert StateDeltaFrame.decode(guest_out[0]).call_id == 10


async def test_visibility_group_refcounting_role_downgrade_and_concurrent_mutation() -> None:
    """Verify visibility-group deduplication, role-downgrade safe detach, and safe await-time attach/detach."""
    published: list[tuple[str, bytes]] = []
    project_calls = 0
    mutate_during_publish = False

    state = SecretDocState(title="open", secret_note="hidden")
    staff_a = Principal(subject="staff-a", roles=frozenset({"staff"}))
    staff_b = Principal(subject="staff-b", roles=frozenset({"staff"}))
    public_u = Principal(subject="pub-1", roles=frozenset())
    late_joiner = Principal(subject="late-1", roles=frozenset({"staff"}))

    def group_key(principal: Principal | None) -> str:
        return "staff" if principal is not None and "staff" in principal.roles else "public"

    def projector(frame: StateDeltaFrame, principal: Principal | None) -> StateDeltaFrame | None:
        nonlocal project_calls
        project_calls += 1
        if principal is not None and "staff" in principal.roles:
            return frame
        if state.field_name(frame.field_id) == "secret_note":
            return None
        return frame

    room: LiveStateRoom

    async def publish_fn(channel: str, payload: bytes) -> None:
        nonlocal mutate_during_publish
        published.append((channel, payload))
        if mutate_during_publish:
            mutate_during_publish = False
            room.detach_viewer(public_channel)
            room.attach_viewer(late_joiner)

    room = LiveStateRoom(
        "team:room",
        state,
        publish_fn=publish_fn,
        project_delta=projector,
        viewer_key=group_key,
    )

    staff_ch_a = room.attach_viewer(staff_a)
    staff_ch_b = room.attach_viewer(staff_b)
    public_channel = room.attach_viewer(public_u)
    assert staff_ch_a == "team:room#staff"
    assert staff_ch_b == "team:room#staff"
    assert public_channel == "team:room#public"
    assert set(room.active_viewer_channels) == {"team:room#staff", "team:room#public"}

    state.title = "hello"
    await room.broadcast_pending()
    assert [ch for ch, _ in published] == ["team:room#staff", "team:room#public"]
    assert project_calls == 2

    published.clear()
    room.detach_viewer(staff_ch_a)
    assert set(room.active_viewer_channels) == {"team:room#staff", "team:room#public"}

    state.title = "still-one-staff"
    await room.broadcast_pending()
    assert [ch for ch, _ in published] == ["team:room#staff", "team:room#public"]

    published.clear()
    downgraded_staff_b = Principal(subject="staff-b", roles=frozenset())
    assert room.viewer_channel(downgraded_staff_b) == "team:room#public"
    room.detach_viewer(staff_ch_b)
    assert room.active_viewer_channels == ("team:room#public",)

    state.title = "public-only"
    await room.broadcast_pending()
    assert [ch for ch, _ in published] == ["team:room#public"]

    published.clear()
    mutate_during_publish = True
    state.title = "during-await"
    await room.broadcast_pending()
    assert [ch for ch, _ in published] == ["team:room#public"]
    assert room.active_viewer_channels == ("team:room#staff",)

    room.detach_viewer("staff")
    room.detach_viewer("staff")
    assert not room.active_viewer_channels


def test_live_state_field_name_and_batch_patch_lww() -> None:
    """Verify LiveState.field_name resolves field IDs and apply_delta handles BATCH_PATCH with LWW."""
    state = SecretDocState(title="start", secret_note="s0")
    title_fid = LiveState.compute_field_id("title")
    secret_fid = LiveState.compute_field_id("secret_note")

    assert state.field_name(title_fid) == "title"
    assert state.field_name(secret_fid) == "secret_note"
    assert state.field_name(0xDEADBEEF) is None

    state.title = "newer-local"
    local_deltas = state.drain_deltas()
    title_ts = local_deltas[0].timestamp_ns

    stale_and_fresh_patch = StateDeltaFrame(
        opcode=StateOpcode.BATCH_PATCH,
        state_id=state.state_id,
        timestamp_ns=title_ts - 1,
        value={"title": "stale-title", "secret_note": "fresh-secret", "extra": 42, "_internal": "ignored"},
    )
    assert state.apply_delta(stale_and_fresh_patch) is True
    assert state.title == "newer-local"
    assert state.secret_note == "fresh-secret"
    assert state.snapshot()["extra"] == 42
    assert not hasattr(state, "_internal")
    assert state.field_name(LiveState.compute_field_id("extra")) == "extra"

    all_stale_patch = StateDeltaFrame(
        opcode=StateOpcode.BATCH_PATCH,
        state_id=state.state_id,
        timestamp_ns=title_ts - 10,
        value={"title": "older", "secret_note": "older"},
    )
    assert state.apply_delta(all_stale_patch) is False

    bad_payload_patch = StateDeltaFrame(
        opcode=StateOpcode.BATCH_PATCH,
        state_id=state.state_id,
        timestamp_ns=title_ts + 50,
        value=["not-a-dict"],
    )
    assert state.apply_delta(bad_payload_patch) is False


@pytest.mark.parametrize(
    "bad_key",
    ["", "\x00", "group\x00bad"],
    ids=["empty", "null-only", "embedded-null"],
)
def test_invalid_viewer_key_raises_value_error(bad_key: str) -> None:
    """Verify empty or null-containing viewer_key outputs raise ValueError."""
    room = LiveStateRoom(
        "doc:bad",
        SecretDocState(),
        project_snapshot=_project_doc_snapshot,
        viewer_key=lambda _p: bad_key,
    )
    with pytest.raises(ValueError):
        room.resolve_viewer_key(None)
    with pytest.raises(ValueError):
        room.attach_viewer(None)


def test_project_frame_passes_through_non_delta_opcodes() -> None:
    """Verify project_frame does not invoke project_delta for control opcodes."""
    called = False

    def projector(frame: StateDeltaFrame, principal: Principal | None) -> StateDeltaFrame | None:
        nonlocal called
        called = True
        return None

    state = SecretDocState()
    room = LiveStateRoom("doc:ctrl", state, project_delta=projector)
    sync_frame = StateDeltaFrame(opcode=StateOpcode.SYNC_REQUEST, state_id=state.state_id)
    assert room.project_frame(sync_frame) is sync_frame
    assert called is False


def test_live_module_does_not_eagerly_import_security_principal() -> None:
    """Verify vertebra.framework.realtime.live keeps Principal strictly under TYPE_CHECKING."""
    assert "Principal" not in vars(live_mod)


@pytest.mark.parametrize(
    ("principal_a", "principal_b"),
    [
        (Principal(subject="alice", tenant_id="t1"), Principal(subject="t1:alice")),
        (Principal(subject="sub:alice", tenant_id="t1"), Principal(subject="alice", tenant_id="t1:sub")),
        (Principal(subject="alice", tenant_id="~t1"), Principal(subject="t1:alice")),
        (
            Principal(subject="alice", roles=frozenset({"admin"})),
            Principal(subject="alice", roles=frozenset({"member"})),
        ),
        (
            Principal(subject="alice", scopes=frozenset({"read"})),
            Principal(subject="alice", scopes=frozenset({"read", "write"})),
        ),
        (
            Principal(subject="alice"),
            Principal(subject="alice", roles=frozenset({"member"})),
        ),
    ],
    ids=[
        "tenant-vs-colon-subject",
        "colon-in-tenant-vs-colon-in-subject",
        "tilde-in-tenant-vs-colon-subject",
        "same-user-different-roles",
        "same-user-different-scopes",
        "same-user-no-roles-vs-role",
    ],
)
def test_resolve_viewer_key_disambiguates_tenants_and_grants(
    principal_a: Principal,
    principal_b: Principal,
) -> None:
    """Verify default viewer keys disambiguate tenant/subject colons and distinct role/scope grants."""
    room = LiveStateRoom("room:disambig", SecretDocState(), project_snapshot=_project_doc_snapshot)
    key_a = room.resolve_viewer_key(principal_a)
    key_b = room.resolve_viewer_key(principal_b)
    assert key_a != key_b
    assert room.resolve_viewer_key(principal_a) == key_a


async def test_default_viewer_key_isolates_same_user_sessions_with_different_roles() -> None:
    """Verify two sessions for the same subject with different roles receive distinct projected deltas."""
    published: list[tuple[str, bytes]] = []

    async def publish_fn(channel: str, payload: bytes) -> None:
        published.append((channel, payload))

    state = SecretDocState(title="v1", secret_note="s1")
    room = LiveStateRoom(
        "doc:same-user",
        state,
        publish_fn=publish_fn,
        project_snapshot=_project_doc_snapshot,
        project_delta=lambda f, p: _project_doc_delta(state, f, p),
    )
    admin_session = Principal(subject="alice", tenant_id="acme", roles=frozenset({"admin"}))
    member_session = Principal(subject="alice", tenant_id="acme", roles=frozenset({"member"}))

    admin_channel = room.attach_viewer(admin_session)
    member_channel = room.attach_viewer(member_session)
    assert admin_channel != member_channel
    assert set(room.active_viewer_channels) == {admin_channel, member_channel}

    state.secret_note = "top-secret-update"
    await room.broadcast_pending()

    by_channel = {ch: StateDeltaFrame.decode(raw) for ch, raw in published}
    assert set(by_channel) == {admin_channel, member_channel}
    assert by_channel[admin_channel].value == "top-secret-update"
    assert by_channel[member_channel].value == "***"


def _with_value(frame: StateDeltaFrame, value: Any) -> StateDeltaFrame:
    return StateDeltaFrame(
        opcode=frame.opcode,
        state_id=frame.state_id,
        field_id=frame.field_id,
        timestamp_ns=frame.timestamp_ns,
        value=value,
    )


def _field_set(state: LiveState, field: str, value: Any) -> bytes:
    return StateDeltaFrame(
        opcode=StateOpcode.FIELD_SET,
        state_id=state.state_id,
        field_id=state.compute_field_id(field),
        timestamp_ns=time.time_ns(),
        value=value,
    ).encode()


def _subject_viewer_key(principal: Principal | None) -> str:
    return "anonymous" if principal is None else principal.subject


_ADMIN = Principal(subject="adm", roles=frozenset({"admin"}))


def _admin_member_broken_key(principal: Principal | None) -> str:
    if principal is not None and "broken" in principal.roles:
        return "broken"
    return _role_viewer_key(principal)


def _project_or_crash(
    state: SecretDocState, frame: StateDeltaFrame, principal: Principal | None
) -> StateDeltaFrame | None:
    if principal is not None and "broken" in principal.roles:
        msg = "boom"
        raise RuntimeError(msg)
    return _project_doc_delta(state, frame, principal)


@pytest.fixture
def broken_group_room() -> tuple[SecretDocState, LiveStateRoom, list[tuple[str, bytes]]]:
    """Projected room with admin, member, and broken viewer groups whose broken projector raises."""
    published: list[tuple[str, bytes]] = []

    async def publish_fn(channel: str, payload: bytes) -> None:
        published.append((channel, payload))

    state = SecretDocState(title="v1", secret_note="s1")
    room = LiveStateRoom(
        "doc:groups",
        state,
        publish_fn=publish_fn,
        project_delta=lambda f, p: _project_or_crash(state, f, p),
        viewer_key=_admin_member_broken_key,
    )
    room.attach_viewer(_ADMIN)
    room.attach_viewer(Principal(subject="mem", roles=frozenset({"member"})))
    room.attach_viewer(Principal(subject="brk", roles=frozenset({"broken"})))
    return state, room, published


async def test_projected_publish_isolates_publish_and_projector_failures(
    broken_group_room: tuple[SecretDocState, LiveStateRoom, list[tuple[str, bytes]]],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify a failing publish or projector skips only its viewer group and re-raises after the others publish."""
    delivered: list[tuple[str, bytes]] = []

    async def flaky_publish(channel: str, payload: bytes) -> None:
        if channel.endswith("#admin"):
            msg = "broker publish failed for admin"
            raise RuntimeError(msg)
        delivered.append((channel, payload))

    state = SecretDocState(title="init", secret_note="s0")
    room = LiveStateRoom(
        "doc:isolation",
        state,
        publish_fn=flaky_publish,
        project_delta=lambda f, p: _project_doc_delta(state, f, p),
        viewer_key=_role_viewer_key,
    )
    room.attach_viewer(_ADMIN)
    room.attach_viewer(Principal(subject="mem", roles=frozenset({"member"})))

    state.secret_note = "next-secret"
    with pytest.raises(RuntimeError, match="broker publish failed for admin"):
        await room.broadcast_pending()

    assert [ch for ch, _ in delivered] == ["doc:isolation#member"]
    assert StateDeltaFrame.decode(delivered[0][1]).value == "***"

    groups_state, groups_room, published = broken_group_room
    groups_state.secret_note = "s2"
    with caplog.at_level("ERROR", logger="vertebra.framework.realtime.live"), pytest.raises(RuntimeError, match="boom"):
        await groups_room.broadcast_pending()

    by_channel = {ch: StateDeltaFrame.decode(payload).value for ch, payload in published}
    assert by_channel == {"doc:groups#admin": "s2", "doc:groups#member": "***"}
    assert [StateDeltaFrame.decode(raw).value for raw in groups_room.published_frames] == ["s2"]
    assert "doc:groups#broken" in caplog.text


async def test_projected_broadcast_reuses_canonical_bytes_for_unchanged_frames() -> None:
    """Verify every viewer group receives the canonical bytes object when the projector returns the frame."""
    published: list[tuple[str, bytes]] = []

    async def publish_fn(channel: str, payload: bytes) -> None:
        published.append((channel, payload))

    state = SecretDocState(title="v1", secret_note="s1")
    room = LiveStateRoom(
        "doc:shared",
        state,
        publish_fn=publish_fn,
        project_delta=lambda frame, _principal: frame,
        viewer_key=_subject_viewer_key,
    )
    room.attach_viewer(Principal(subject="ann"))
    room.attach_viewer(Principal(subject="bob"))

    state.title = "v2"
    returned = await room.broadcast_pending()

    canonical = room.published_frames[-1]
    assert [ch for ch, _ in published] == ["doc:shared#ann", "doc:shared#bob"]
    assert all(payload is canonical for _, payload in published)
    assert returned[-1] is canonical
    assert StateDeltaFrame.decode(canonical).value == "v2"


async def test_projected_broadcast_encodes_shared_projected_object_once() -> None:
    """Verify groups that receive one projected frame object share a single encoding distinct from the canonical one."""
    published: list[tuple[str, bytes]] = []
    redacted_cache: dict[int, StateDeltaFrame] = {}

    async def publish_fn(channel: str, payload: bytes) -> None:
        published.append((channel, payload))

    def redact_for_everyone_but_owner(frame: StateDeltaFrame, principal: Principal | None) -> StateDeltaFrame | None:
        if principal is not None and principal.subject == "owner":
            return frame
        cached = redacted_cache.get(frame.timestamp_ns)
        if cached is None:
            cached = _with_value(frame, "***")
            redacted_cache[frame.timestamp_ns] = cached
        return cached

    state = SecretDocState(title="v1", secret_note="s1")
    room = LiveStateRoom(
        "doc:redact",
        state,
        publish_fn=publish_fn,
        project_delta=redact_for_everyone_but_owner,
        viewer_key=_subject_viewer_key,
    )
    room.attach_viewer(Principal(subject="owner"))
    room.attach_viewer(Principal(subject="ann"))
    room.attach_viewer(Principal(subject="bob"))

    state.secret_note = "s2"
    await room.broadcast_pending()

    by_channel = dict(published)
    canonical = room.published_frames[-1]
    assert set(by_channel) == {"doc:redact#owner", "doc:redact#ann", "doc:redact#bob"}
    assert by_channel["doc:redact#owner"] is canonical
    assert by_channel["doc:redact#ann"] is by_channel["doc:redact#bob"]
    assert by_channel["doc:redact#ann"] is not canonical
    assert StateDeltaFrame.decode(by_channel["doc:redact#owner"]).value == "s2"
    assert StateDeltaFrame.decode(by_channel["doc:redact#ann"]).value == "***"


async def test_client_delta_reply_reuses_canonical_bytes_when_projection_is_identity() -> None:
    """Verify the caller's reply to a client delta is the canonical bytes object when its projection is unchanged."""
    published: list[tuple[str, bytes]] = []

    async def publish_fn(channel: str, payload: bytes) -> None:
        published.append((channel, payload))

    state = SecretDocState(title="v1", secret_note="s1")
    room = LiveStateRoom(
        "doc:reply",
        state,
        publish_fn=publish_fn,
        project_delta=lambda f, p: _project_doc_delta(state, f, p),
        viewer_key=_role_viewer_key,
    )
    room.attach_viewer(_ADMIN)
    room.attach_viewer(Principal(subject="mem", roles=frozenset({"member"})))

    reply = await room.handle_client_frame(_field_set(state, "secret_note", "s2"), principal=_ADMIN)

    canonical = room.published_frames[-1]
    assert len(reply) == 1
    assert reply[0] is canonical
    by_channel = dict(published)
    assert by_channel["doc:reply#admin"] is canonical
    assert StateDeltaFrame.decode(by_channel["doc:reply#member"]).value == "***"


async def test_client_frame_logs_other_group_projector_failure_without_raising(
    broken_group_room: tuple[SecretDocState, LiveStateRoom, list[tuple[str, bytes]]],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify a client frame reaches healthy groups and the caller while another group's projector error is only logged."""
    state, room, published = broken_group_room

    with caplog.at_level("ERROR", logger="vertebra.framework.realtime.live"):
        reply = await room.handle_client_frame(_field_set(state, "secret_note", "s2"), principal=_ADMIN)

    assert [StateDeltaFrame.decode(raw).value for raw in reply] == ["s2"]
    by_channel = {ch: StateDeltaFrame.decode(payload).value for ch, payload in published}
    assert by_channel == {"doc:groups#admin": "s2", "doc:groups#member": "***"}
    assert state.secret_note == "s2"
    assert "doc:groups#broken" in caplog.text


async def test_client_action_logs_other_group_projector_failure_without_raising(
    broken_group_room: tuple[SecretDocState, LiveStateRoom, list[tuple[str, bytes]]],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify an ACTION_CALL reaches healthy groups and returns the caller reply while another group's projector fails."""
    state, room, published = broken_group_room
    call_bytes = StateDeltaFrame(
        opcode=StateOpcode.ACTION_CALL,
        state_id=state.state_id,
        field_id=LiveState.compute_field_id("update_secret"),
        call_id=4,
        value={"title": "v2", "secret_note": "s2"},
    ).encode()
    with caplog.at_level("ERROR", logger="vertebra.framework.realtime.live"):
        reply = await room.handle_client_frame(call_bytes, principal=_ADMIN)

    assert reply[:-1] == room.published_frames
    assert all(out is canonical for out, canonical in zip(reply[:-1], room.published_frames, strict=True))
    assert StateDeltaFrame.decode(reply[-1]).opcode == StateOpcode.ACTION_RESULT
    member_frames = [StateDeltaFrame.decode(payload) for ch, payload in published if ch == "doc:groups#member"]
    assert len(member_frames) == 1
    assert member_frames[0].opcode == StateOpcode.BATCH_PATCH
    assert member_frames[0].value == {"title": "v2", "secret_note": "***"}
    assert {ch for ch, _ in published} == {"doc:groups#admin", "doc:groups#member"}
    assert "doc:groups#broken" in caplog.text


async def test_snapshot_projector_failure_sends_no_snapshot() -> None:
    """Verify a raising project_snapshot fails SYNC_REQUEST without sending the unprojected snapshot."""

    def broken_snapshot(snapshot: dict[str, Any], principal: Principal | None) -> dict[str, Any]:
        msg = "snapshot projector down"
        raise RuntimeError(msg)

    state = SecretDocState(title="v1", secret_note="s1")
    room = LiveStateRoom("doc:snap", state, project_snapshot=broken_snapshot, viewer_key=_role_viewer_key)
    sync_req = StateDeltaFrame(opcode=StateOpcode.SYNC_REQUEST, state_id=state.state_id).encode()

    with pytest.raises(RuntimeError, match="snapshot projector down"):
        await room.handle_client_frame(sync_req, principal=_ADMIN)


async def test_projected_broadcast_delivers_each_group_its_own_temporary_projection() -> None:
    """Verify fresh per-group projected frames, including discarded temporaries, never reuse another group's bytes.

    This is a best-effort guard: it relies on CPython's allocator reusing the address of a discarded
    frame, which is likely but not guaranteed.
    """
    published: list[tuple[str, bytes]] = []
    subjects = [f"viewer-{index}" for index in range(8)]

    async def publish_fn(channel: str, payload: bytes) -> None:
        published.append((channel, payload))

    def fresh_projection(frame: StateDeltaFrame, principal: Principal | None) -> StateDeltaFrame | None:
        subject = "anonymous" if principal is None else principal.subject
        discarded = _with_value(frame, f"discarded:{subject}")
        del discarded
        if subject == "viewer-3":
            return None
        return _with_value(frame, f"{subject}:{frame.value}")

    state = SecretDocState(title="v1", secret_note="s1")
    room = LiveStateRoom(
        "doc:temps",
        state,
        publish_fn=publish_fn,
        project_delta=fresh_projection,
        viewer_key=_subject_viewer_key,
    )
    for subject in subjects:
        room.attach_viewer(Principal(subject=subject))

    state.title = "v2"
    await room.broadcast_pending()
    state.secret_note = "s2"
    await room.broadcast_pending()

    received: dict[str, list[str]] = {}
    for channel, payload in published:
        received.setdefault(channel, []).append(StateDeltaFrame.decode(payload).value)
    assert received == {
        f"doc:temps#{subject}": [f"{subject}:v2", f"{subject}:s2"] for subject in subjects if subject != "viewer-3"
    }
    assert all(payload not in room.published_frames for _, payload in published)


def _per_subject_projection(frame: StateDeltaFrame, principal: Principal | None) -> StateDeltaFrame | None:
    return _with_value(frame, f"{_subject_viewer_key(principal)}:{frame.value}")


@pytest.mark.parametrize(
    ("projectors", "encodes_per_frame"),
    [
        ({"project_delta": lambda frame, _principal: frame}, 1),
        ({"project_delta": _per_subject_projection}, 5),
        ({"project_snapshot": lambda snapshot, _principal: snapshot}, 1),
    ],
    ids=["identity-delta", "per-subject-delta", "snapshot-only"],
)
async def test_projected_broadcast_encode_count_per_frame(
    projectors: dict[str, Any],
    encodes_per_frame: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Only distinct projected frames require extra encodes for scalar fields."""
    encode_calls: list[int] = []
    original_encode = StateDeltaFrame.encode

    def counting_encode(self: StateDeltaFrame) -> bytes:
        encode_calls.append(id(self))
        return original_encode(self)

    async def publish_fn(channel: str, payload: bytes) -> None:
        """Discard the published frame."""

    state = SecretDocState(title="v1", secret_note="s1")
    room = LiveStateRoom("doc:count", state, publish_fn=publish_fn, viewer_key=_subject_viewer_key, **projectors)
    for index in range(4):
        room.attach_viewer(Principal(subject=f"viewer-{index}"))
    monkeypatch.setattr(StateDeltaFrame, "encode", counting_encode)

    state.title = "v2"
    frames = await room.broadcast_pending()
    state.secret_note = "s2"
    frames.extend(await room.broadcast_pending())

    assert len(frames) == 2
    assert len(encode_calls) == encodes_per_frame * len(frames)


class Ledger(LiveState):
    """Test LiveState whose fields misbehaving projectors edit in place."""

    note: str = ""
    entry: dict[str, Any] | None = None

    @live_action
    async def record(self, secret: str) -> str:
        self.entry = {"secret": secret}
        return "ok"


def _redact_ledger_in_place(frame: StateDeltaFrame, principal: Principal | None) -> StateDeltaFrame | None:
    if principal is not None and principal.subject == "guest" and isinstance(frame.value, dict):
        frame.value["secret"] = "***"
    return frame


async def test_projector_mutating_its_input_frame_is_withheld_from_every_group(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify an in-place edit to the input frame withholds that frame from every group and fails the caller's reply."""
    published: list[tuple[str, bytes]] = []

    async def publish_fn(channel: str, payload: bytes) -> None:
        published.append((channel, payload))

    state = Ledger()
    room = LiveStateRoom(
        "ledger",
        state,
        publish_fn=publish_fn,
        project_delta=_redact_ledger_in_place,
        viewer_key=_subject_viewer_key,
    )
    room.attach_viewer(Principal(subject="owner"))
    guest = Principal(subject="guest")
    room.attach_viewer(guest)

    state.entry = {"secret": "s1"}
    with (
        caplog.at_level("ERROR", logger="vertebra.framework.realtime.live"),
        pytest.raises(RuntimeError, match="in place"),
    ):
        await room.broadcast_pending()
    assert published == []
    assert StateDeltaFrame.decode(room.published_frames[-1]).value == {"secret": "s1"}
    assert "'ledger'" in caplog.text

    call_bytes = StateDeltaFrame(
        opcode=StateOpcode.ACTION_CALL,
        state_id=state.state_id,
        field_id=LiveState.compute_field_id("record"),
        call_id=1,
        value={"secret": "s3"},
    ).encode()
    for client_frame in (_field_set(state, "entry", {"secret": "s2"}), call_bytes):
        caplog.clear()
        with (
            caplog.at_level("ERROR", logger="vertebra.framework.realtime.live"),
            pytest.raises(RuntimeError, match="in place"),
        ):
            await room.handle_client_frame(client_frame, principal=guest)
        assert published == []
        assert "'ledger'" in caplog.text


def _poison_entry_in_place(frame: StateDeltaFrame, principal: Principal | None) -> StateDeltaFrame | None:
    if not isinstance(frame.value, dict):
        return frame
    if principal is not None and principal.subject == "blind":
        return None
    frame.value["x"] = object()
    return frame


async def test_unencodable_in_place_edit_withholds_only_its_own_frame(caplog: pytest.LogCaptureFixture) -> None:
    """Verify an in-place edit that cannot be encoded counts as an edit, withholding only that frame.

    An earlier healthy frame in the same batch is still delivered, and a client frame logs the
    other group's edit without raising when the caller's own projection suppresses the frame.
    """
    published: list[tuple[str, bytes]] = []

    async def publish_fn(channel: str, payload: bytes) -> None:
        published.append((channel, payload))

    state = Ledger()
    room = LiveStateRoom(
        "ledger",
        state,
        publish_fn=publish_fn,
        project_delta=_poison_entry_in_place,
        viewer_key=_subject_viewer_key,
    )
    room.attach_viewer(Principal(subject="guest"))
    blind = Principal(subject="blind")
    room.attach_viewer(blind)

    state.delete_field("note")
    state.entry = {"secret": "s1"}
    with (
        caplog.at_level("ERROR", logger="vertebra.framework.realtime.live"),
        pytest.raises(RuntimeError, match="in place"),
    ):
        await room.broadcast_pending()
    assert {ch: StateDeltaFrame.decode(payload).opcode for ch, payload in published} == {
        "ledger#guest": StateOpcode.FIELD_DELETE,
        "ledger#blind": StateOpcode.FIELD_DELETE,
    }
    assert "'ledger'" in caplog.text

    published.clear()
    caplog.clear()
    with caplog.at_level("ERROR", logger="vertebra.framework.realtime.live"):
        reply = await room.handle_client_frame(_field_set(state, "entry", {"secret": "s2"}), principal=blind)
    assert reply == []
    assert published == []
    assert "'ledger'" in caplog.text


async def _broadcast_titles(room: LiveStateRoom, state: SecretDocState, count: int) -> list[bytes]:
    frames: list[bytes] = []
    for index in range(count):
        state.title = f"t{index}"
        frames.extend(await room.broadcast_pending())
    return frames


async def test_history_keeps_only_the_newest_frames_within_max_history_size() -> None:
    """Verify frames beyond max_history_size drop out oldest first while the sequence keeps counting."""
    state = SecretDocState(title="v1", secret_note="s1")
    room = LiveStateRoom("doc:bounded", state, max_history_size=3)

    frames = await _broadcast_titles(room, state, 5)

    assert room.published_frames == frames[-3:]
    assert room.history_sequence == 5
    assert room.max_history_size == 3


@pytest.mark.parametrize(
    ("principal", "expected"),
    [
        (None, [(4, "t3"), (5, "t4")]),
        (_ADMIN, [(4, "t3"), (5, "t4")]),
        (Principal(subject="mem", roles=frozenset({"member"})), [(4, "member:t3"), (5, "member:t4")]),
        (Principal(subject="gst"), [(5, "t4")]),
    ],
    ids=["unprojected", "projected-identity", "projected-redacted", "projected-suppressed"],
)
async def test_replay_since_returns_only_the_missing_frames_inside_the_window(
    principal: Principal | None,
    expected: list[tuple[int, str]],
) -> None:
    """Verify a resume inside the window replays exactly the missed frames, projected and numbered for the viewer."""

    def tag_members(frame: StateDeltaFrame, viewer: Principal | None) -> StateDeltaFrame | None:
        if viewer is not None and "member" in viewer.roles:
            return _with_value(frame, f"member:{frame.value}")
        if viewer is not None and not viewer.roles and frame.value == "t3":
            return None
        return frame

    state = SecretDocState(title="v1", secret_note="s1")
    projectors: dict[str, Any] = {} if principal is None else {"project_delta": tag_members}
    room = LiveStateRoom("doc:resume", state, max_history_size=3, viewer_key=_role_viewer_key, **projectors)
    frames = await _broadcast_titles(room, state, 5)

    replayed = room.replay_since(3, principal=principal)

    assert [(sequence, StateDeltaFrame.decode(raw).value) for sequence, raw in replayed] == expected
    if principal is _ADMIN:
        assert replayed == list(enumerate(frames[-2:], start=4))
    assert room.replay_since(room.history_sequence, principal=principal) == []


@pytest.mark.parametrize("last_sequence", [0, 1, 99], ids=["from-start", "older-than-window", "ahead-of-room"])
async def test_replay_since_outside_the_window_returns_a_projected_snapshot(last_sequence: int) -> None:
    """Verify a resume older than the retained window, or ahead of the room, gets a projected snapshot, never a gap."""
    state = SecretDocState(title="v1", secret_note="s1")
    room = LiveStateRoom(
        "doc:resume",
        state,
        max_history_size=3,
        project_snapshot=_project_doc_snapshot,
        viewer_key=_role_viewer_key,
    )
    await _broadcast_titles(room, state, 5)

    replayed = room.replay_since(last_sequence, principal=Principal(subject="mem", roles=frozenset({"member"})))

    ((sequence, raw),) = replayed
    snapshot = StateDeltaFrame.decode(raw)
    assert sequence == room.history_sequence == 5
    assert snapshot.opcode == StateOpcode.SYNC_RESPONSE
    assert snapshot.value == {"title": "t4", "secret_note": "***"}


async def test_default_max_history_size_bounds_history() -> None:
    """Verify a room built without max_history_size still bounds its history and falls back to a snapshot."""
    state = SecretDocState(title="v1", secret_note="s1")
    room = LiveStateRoom("doc:default", state)
    bound = room.max_history_size

    frames = await _broadcast_titles(room, state, bound + 2)

    assert room.published_frames == frames[-bound:]
    assert room.history_sequence == bound + 2
    assert room.replay_since(1) == [(bound + 2, state.encode_sync_response(sequence=bound + 2))]
    assert room.replay_since(2) == list(enumerate(frames[2:], start=3))


@pytest.mark.parametrize("value", [None, False, 42, 3.5, "title", b"payload"])
def test_projection_can_reuse_immutable_frame(value: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    frame = StateDeltaFrame(opcode=StateOpcode.FIELD_SET, state_id=1, value=value)
    canonical = frame.encode()

    def unexpected_encode(self: StateDeltaFrame) -> bytes:
        pytest.fail("A scalar frame cannot change in place")

    monkeypatch.setattr(StateDeltaFrame, "encode", unexpected_encode)
    assert not live_mod._encoding_changed(frame, canonical)


def test_projector_editing_list_withholds_caller_frame() -> None:
    def edit(frame: StateDeltaFrame, principal: Principal | None) -> StateDeltaFrame:
        frame.value.append("added")
        return frame

    room = LiveStateRoom("ledger", Ledger(), project_delta=edit)
    frame = StateDeltaFrame(opcode=StateOpcode.FIELD_SET, state_id=1, value=["original"])
    with pytest.raises(RuntimeError, match="in place"):
        room._encode_for_caller(frame, frame.encode(), None)


async def test_client_scalar_uses_one_canonical_encoding(monkeypatch: pytest.MonkeyPatch) -> None:
    state = GameState()
    room = LiveStateRoom("scores", state, project_delta=lambda frame, _principal: frame)
    ts = time.time_ns()
    raw_frame = StateDeltaFrame(
        opcode=StateOpcode.FIELD_SET,
        state_id=state.state_id,
        field_id=state.compute_field_id("score"),
        timestamp_ns=ts,
        value=7,
    )
    canonical_in = raw_frame.encode()
    assert canonical_in.endswith(b"\x07")
    noncanonical = canonical_in[:-1] + b"\xcc\x07"
    expected_stamped = StateDeltaFrame(
        opcode=StateOpcode.FIELD_SET,
        state_id=state.state_id,
        field_id=state.compute_field_id("score"),
        timestamp_ns=ts,
        value=7,
        sequence=1,
    ).encode()
    encoded: list[bytes] = []
    original = StateDeltaFrame.encode

    def track(frame: StateDeltaFrame) -> bytes:
        encoded.append(original(frame))
        return encoded[-1]

    monkeypatch.setattr(StateDeltaFrame, "encode", track)
    assert await room.handle_client_frame(noncanonical) == [expected_stamped]
    assert encoded == [expected_stamped]
    assert state.score == 7


@pytest.mark.parametrize(
    ("local_wall", "local_logical", "remote_wall", "remote_logical", "now_ms", "expected_wall"),
    [
        (1000, 0xFFFF, None, None, 1000, 1001),
        (1000, 0xFFFF, 1000, 0xFFFF, 1000, 1001),
        (990, 3, 1005, 0xFFFF, 990, 1006),
        (1005, 0xFFFF, 1000, 1, 1000, 1006),
    ],
)
def test_hlc_carries_logical_overflow_into_wall_ms(
    local_wall: int,
    local_logical: int,
    remote_wall: int | None,
    remote_logical: int | None,
    now_ms: int,
    expected_wall: int,
) -> None:
    clock = HybridLogicalClock(wall_ms=local_wall, logical=local_logical)
    if remote_wall is None or remote_logical is None:
        packed = clock.tick(now_ms=now_ms)
    else:
        remote = HybridLogicalClock(wall_ms=remote_wall, logical=remote_logical).pack()
        packed = clock.receive(remote, now_ms=now_ms)
    assert packed == ((expected_wall << 16) | 0)
    assert clock.wall_ms == expected_wall
    assert clock.logical == 0


def test_qualified_state_id_and_per_room_state_key_avoid_collisions() -> None:
    """Two classes with the same bare name or two keyed instances produce distinct state_ids."""

    def _make_first() -> type[LiveState]:
        class Shared(LiveState):
            value: int = 0

        return Shared

    def _make_second() -> type[LiveState]:
        class Shared(LiveState):
            value: int = 0

        return Shared

    first_cls = _make_first()
    second_cls = _make_second()
    assert first_cls.state_name != second_cls.state_name
    assert first_cls.state_id != second_cls.state_id
    assert GameState.state_name == f"{GameState.__module__}.{GameState.__qualname__}"

    class ExplicitState(LiveState, state_name="app.explicit"):
        count: int = 0

    assert ExplicitState.state_name == "app.explicit"
    assert ExplicitState.state_id == LiveState.compute_state_id("app.explicit")

    room_a = ExplicitState(state_key="room-a")
    room_b = ExplicitState(state_key="room-b")
    assert room_a.state_name == "app.explicit:room-a"
    assert room_a.state_id == LiveState.compute_state_id("app.explicit", key="room-a")
    assert room_a.state_id != room_b.state_id


async def test_room_ping_pong_and_sync_request_sequence_replay() -> None:
    """PING returns PONG with sequence, and SYNC_REQUEST(last_sequence) replays or sends PONG/SYNC_RESPONSE."""
    state = GameState(score=0, player="ada")
    room = LiveStateRoom("game:seq", state, max_history_size=2)
    state.score = 1
    await room.broadcast_pending()
    state.score = 2
    await room.broadcast_pending()
    state.score = 3
    await room.broadcast_pending()

    ping_reply = await room.handle_client_frame(
        StateDeltaFrame(opcode=StateOpcode.PING, state_id=state.state_id, timestamp_ns=777).encode()
    )
    assert len(ping_reply) == 1
    pong = StateDeltaFrame.decode(ping_reply[0])
    assert (pong.opcode, pong.timestamp_ns, pong.sequence) == (StateOpcode.PONG, 777, 3)

    in_window = await room.handle_client_frame(
        StateDeltaFrame(opcode=StateOpcode.SYNC_REQUEST, state_id=state.state_id, last_sequence=1).encode()
    )
    assert [(StateDeltaFrame.decode(raw).sequence, StateDeltaFrame.decode(raw).value) for raw in in_window] == [
        (2, 2),
        (3, 3),
    ]

    caught_up = await room.handle_client_frame(
        StateDeltaFrame(opcode=StateOpcode.SYNC_REQUEST, state_id=state.state_id, last_sequence=3).encode()
    )
    assert len(caught_up) == 1
    caught_frame = StateDeltaFrame.decode(caught_up[0])
    assert (caught_frame.opcode, caught_frame.sequence) == (StateOpcode.PONG, 3)

    stale = await room.handle_client_frame(
        StateDeltaFrame(opcode=StateOpcode.SYNC_REQUEST, state_id=state.state_id, last_sequence=1).encode()
    )
    assert len(stale) == 2

    state.score = 4
    await room.broadcast_pending()
    expired = await room.handle_client_frame(
        StateDeltaFrame(opcode=StateOpcode.SYNC_REQUEST, state_id=state.state_id, last_sequence=1).encode()
    )
    assert len(expired) == 1
    snap = StateDeltaFrame.decode(expired[0])
    assert (snap.opcode, snap.sequence, snap.value) == (StateOpcode.SYNC_RESPONSE, 4, {"score": 4, "player": "ada"})


async def test_live_state_and_room_snapshot_persistence_via_claim_revision() -> None:
    """LiveState and LiveStateRoom persist and hydrate snapshots over AsyncCacheStore with monotonic revisions."""
    store = AsyncCacheStore("memory://")
    try:
        state_a = GameState(score=10, player="ada")
        room_a = LiveStateRoom("game:persist", state_a, store=store)
        rev1 = await room_a.save_snapshot()
        assert rev1 == 1

        state_b = GameState()
        room_b = LiveStateRoom("game:persist", state_b, store=store)
        loaded = await room_b.load_snapshot()
        assert loaded is True
        assert state_b._snapshot_revision == 1
        assert state_b.snapshot() == {"score": 10, "player": "ada"}

        state_a.score = 42
        rev2 = await room_a.save_snapshot(expected_revision=1)
        assert rev2 == 2
        with pytest.raises(RuntimeError, match="conflict"):
            await room_b.save_snapshot(expected_revision=1)
    finally:
        await store.aclose()


async def test_live_state_room_stream_broker_sse_fanout_and_attach() -> None:
    """LiveStateRoom emits JSON delta frames to a configured HubStreamBroker and supports attach_sse."""
    with HubCapture() as hub:
        broker = HubStreamBroker(namespace="live")
        state = GameState(score=5, player="ada")
        room = LiveStateRoom("game:sse", state, stream_broker=broker)
        marker = room.attach_sse(owner_id="ada")
        assert isinstance(marker, TopicSubscription)
        assert marker.topic == "live:game:sse"
        assert b"event: snapshot\n" in marker.prelude

        state.score = 9
        await room.broadcast_pending()
        events = [frame for frame in hub.frames() if frame["op"] == "event"]
    assert len(events) == 1
    assert events[0]["topic"] == "live:game:sse"
    assert events[0]["id"] == "1"
    payload = decode_json(events[0]["data"])
    assert payload["sequence"] == 1
    assert payload["field"] == "score"
    assert payload["value"] == 9


async def test_live_state_room_bridges_channel_bus_change_feed_and_queue_events() -> None:
    """Opt-in bridges reduce ChannelBus, ChangeFeed, and QueueEventLog updates into state and cancel cleanly."""
    state = GameState(score=0, player="init")
    published: list[bytes] = []

    async def publish_fn(_channel: str, payload: bytes) -> None:
        published.append(payload)

    room = LiveStateRoom("game:bridges", state, publish_fn=publish_fn)
    bus = ChannelBus(history=4)
    feed = ChangeFeed(CDCConfig(channel="players"))
    event_log = QueueEventLog()

    await bus.on_startup()
    try:
        bus_task = room.bridge_channel_bus(bus, ["scores"], lambda st, msg: setattr(st, "score", int(msg.data)))
        detach_feed = room.bridge_change_feed(
            feed,
            lambda st, ev: setattr(st, "player", str(ev.payload["name"])),
            channels=["players"],
        )
        queue_task = room.bridge_queue_events(
            event_log,
            lambda st, ev: setattr(st, "score", int(ev.payload["score"])),
            task_id="job-1",
        )
        await asyncio.sleep(0)

        await bus.publish(b"15", ["scores"])
        feed.publish_event("update", {"name": "grace"})
        await event_log.emit("job-1", "progress", payload={"score": 30})

        for _ in range(50):
            if state.score == 30 and state.player == "grace":
                break
            await asyncio.sleep(0.01)

        assert state.score == 30
        assert state.player == "grace"
        assert len(published) >= 3

        detach_feed()
        await room.stop_bridges()
        assert bus_task.done()
        assert queue_task.done()
    finally:
        await bus.on_shutdown()


def test_live_state_empty_state_key_matches_compute_state_id_without_trailing_colon() -> None:
    """Passing state_key='' matches compute_state_id(name, key='') without appending a trailing colon."""

    class KeyedState(LiveState, state_name="app.keyed"):
        value: int = 0

    plain = KeyedState()
    empty_key = KeyedState(state_key="")
    assert empty_key.state_name == "app.keyed"
    assert empty_key.state_id == plain.state_id
    assert empty_key.state_id == LiveState.compute_state_id("app.keyed", key="")


class _ProjectedOverflowDoc(LiveState):
    """Projected state with low pending-delta limit to trigger _delete_overflow SYNC_RESPONSE."""

    _max_pending_deltas = 2
    title: str = "v1"
    secret_note: str = "classified"
    extra_a: int
    extra_b: int
    extra_c: int

    @live_action
    def wipe_extras(self) -> str:
        """Delete three fields to overflow _pending_deletes and emit SYNC_RESPONSE."""
        self.delete_field("extra_a")
        self.delete_field("extra_b")
        self.delete_field("extra_c")
        return "wiped"


async def test_delete_overflow_sync_response_is_projected_for_viewers_and_replay() -> None:
    """_delete_overflow SYNC_RESPONSE frames are projected through project_snapshot across publish, caller, and replay."""
    published: list[tuple[str, bytes]] = []

    async def publish_fn(channel: str, payload: bytes) -> None:
        published.append((channel, payload))

    def mutating_snapshot_projector(snapshot: dict[str, Any], principal: Principal | None) -> dict[str, Any]:
        if principal is not None and "admin" in principal.roles:
            return snapshot
        snapshot["secret_note"] = "***"
        return snapshot

    state = _ProjectedOverflowDoc(extra_a=1, extra_b=2, extra_c=3)
    room = LiveStateRoom(
        "doc:overflow",
        state,
        publish_fn=publish_fn,
        project_snapshot=mutating_snapshot_projector,
        viewer_key=_role_viewer_key,
    )
    member = Principal(subject="mem", roles=frozenset({"member"}))
    room.attach_viewer(member)
    room.attach_viewer(_ADMIN)

    raw_sync = StateDeltaFrame(
        opcode=StateOpcode.SYNC_RESPONSE,
        state_id=state.state_id,
        value={"title": "v1", "secret_note": "classified"},
        sequence=7,
    )
    projected_member = room.project_frame(raw_sync, member)
    assert projected_member is not None
    assert (projected_member.opcode, projected_member.state_id, projected_member.sequence) == (
        StateOpcode.SYNC_RESPONSE,
        state.state_id,
        7,
    )
    assert projected_member.value == {"title": "v1", "secret_note": "***"}
    assert raw_sync.value == {"title": "v1", "secret_note": "classified"}

    action_bytes = StateDeltaFrame(
        opcode=StateOpcode.ACTION_CALL,
        state_id=state.state_id,
        field_id=_ProjectedOverflowDoc.compute_field_id("wipe_extras"),
        call_id=9,
        value={},
    ).encode()
    caller_frames = await room.handle_client_frame(action_bytes, principal=member)
    assert len(caller_frames) == 2
    caller_sync = StateDeltaFrame.decode(caller_frames[0])
    assert caller_sync.opcode == StateOpcode.SYNC_RESPONSE
    assert caller_sync.sequence == 1
    assert caller_sync.value == {"title": "v1", "secret_note": "***"}
    assert StateDeltaFrame.decode(caller_frames[1]).opcode == StateOpcode.ACTION_RESULT

    by_channel = {channel: StateDeltaFrame.decode(raw) for channel, raw in published}
    assert by_channel["doc:overflow#member"].opcode == StateOpcode.SYNC_RESPONSE
    assert by_channel["doc:overflow#member"].sequence == 1
    assert by_channel["doc:overflow#member"].value == {"title": "v1", "secret_note": "***"}
    assert by_channel["doc:overflow#admin"].opcode == StateOpcode.SYNC_RESPONSE
    assert by_channel["doc:overflow#admin"].sequence == 1
    assert by_channel["doc:overflow#admin"].value == {"title": "v1", "secret_note": "classified"}

    replayed = room.replay_since(0, principal=member)
    assert len(replayed) == 1
    replayed_sync = StateDeltaFrame.decode(replayed[0][1])
    assert replayed_sync.opcode == StateOpcode.SYNC_RESPONSE
    assert replayed_sync.value == {"title": "v1", "secret_note": "***"}


async def test_sync_request_catchup_pong_uses_atomic_sequence_when_concurrent_delta_lands() -> None:
    """Catch-up PONG reports the sequence captured under _history_lock so a concurrent visible delta is not skipped."""
    state = SecretDocState(title="v0", secret_note="s0")
    injected = False

    def suppress_secret_and_race_visible(
        frame: StateDeltaFrame,
        principal: Principal | None,
    ) -> StateDeltaFrame | None:
        nonlocal injected
        if frame.field_id == SecretDocState.compute_field_id("secret_note"):
            if not injected:
                injected = True
                state.title = "concurrent-visible"
                room._stamp_and_record(state.drain_deltas())
            return None
        return frame

    room = LiveStateRoom(
        "doc:atomic-pong",
        state,
        project_delta=suppress_secret_and_race_visible,
        viewer_key=_role_viewer_key,
    )
    member = Principal(subject="mem", roles=frozenset({"member"}))

    state.title = "v1"
    await room.broadcast_pending()
    state.secret_note = "hidden-update"
    await room.broadcast_pending()
    assert room.history_sequence == 2

    sync_reply = await room.handle_client_frame(
        StateDeltaFrame(opcode=StateOpcode.SYNC_REQUEST, state_id=state.state_id, last_sequence=1).encode(),
        principal=member,
    )
    assert len(sync_reply) == 1
    pong = StateDeltaFrame.decode(sync_reply[0])
    assert pong.opcode == StateOpcode.PONG
    assert pong.sequence == 2
    assert room.history_sequence == 3

    followup = await room.handle_client_frame(
        StateDeltaFrame(opcode=StateOpcode.SYNC_REQUEST, state_id=state.state_id, last_sequence=pong.sequence).encode(),
        principal=member,
    )
    assert len(followup) == 1
    visible = StateDeltaFrame.decode(followup[0])
    assert visible.opcode == StateOpcode.FIELD_SET
    assert visible.sequence == 3
    assert visible.value == "concurrent-visible"
