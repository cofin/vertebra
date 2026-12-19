"""Unit tests for gRPC ProtobufSchemaGenerator complete service schemas (t21)."""

import datetime
import decimal
import enum
import shutil
import subprocess
import uuid
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Annotated, Any

import msgspec
import pytest

from vertebra.extensions.grpc.proto import ProtobufSchemaGenerator
from vertebra.extensions.grpc.registry import GrpcServiceRegistry, grpc_method

PROTOC_BIN = Path("/opt/homebrew/bin/protoc")
PROTOC_WKT_INCLUDE = Path("/opt/homebrew/include")


def _compile_with_protoc(tmp_path: Path, proto_text: str, filename: str = "service.proto") -> None:
    protoc = str(PROTOC_BIN) if PROTOC_BIN.exists() else shutil.which("protoc")
    if protoc is None:
        pytest.skip("protoc binary not available")
    tmp_path.mkdir(parents=True, exist_ok=True)
    proto_file = tmp_path / filename
    proto_file.write_text(proto_text, encoding="utf-8")
    out_desc = tmp_path / "out.pb"
    cmd = [protoc, f"-I{tmp_path}"]
    if PROTOC_WKT_INCLUDE.exists():
        cmd.append(f"-I{PROTOC_WKT_INCLUDE}")
    cmd.extend([f"--descriptor_set_out={out_desc}", str(proto_file)])
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    assert proc.returncode == 0, f"protoc failed:\n{proc.stdout}\n{proc.stderr}"
    assert out_desc.exists() and out_desc.stat().st_size > 0


class Status(enum.IntEnum):
    """Valid proto3 IntEnum with required zero value."""

    STATUS_UNSPECIFIED = 0
    STATUS_READY = 1
    STATUS_FAILED = 2


class BadStatusNoZero(enum.IntEnum):
    """Invalid proto3 IntEnum missing zero value."""

    ACTIVE = 1
    INACTIVE = 2


class EmptyReq(msgspec.Struct, frozen=True, gc=False):
    """Empty struct mapped to google.protobuf.Empty."""


class AlphaScope:
    """Scope A holding a colliding Item struct."""

    class Item(msgspec.Struct, frozen=True, gc=False):
        """Alpha item."""

        a_label: str


class BetaScope:
    """Scope B holding a colliding Item struct."""

    class Item(msgspec.Struct, frozen=True, gc=False):
        """Beta item."""

        b_count: int


class OrderRequest(msgspec.Struct, frozen=True):
    """Complex request with annotated tags, WKT, Decimal, UUID, IntEnum, maps, colliding types, and oneof union."""

    order_id: Annotated[uuid.UUID, {"proto_tag": 10}]
    amount: decimal.Decimal
    created_at: datetime.datetime
    status: Status
    alpha_items: dict[int, AlphaScope.Item]
    beta_item: BetaScope.Item
    note_or_code: str | int


class OrderRequestReordered(msgspec.Struct, frozen=True):
    """Reordered fields preserving explicit proto_tag."""

    amount: decimal.Decimal
    order_id: Annotated[uuid.UUID, {"proto_tag": 10}]


class BadAnyStruct(msgspec.Struct, frozen=True):
    """Struct containing Any."""

    raw: Any


class BadDupTagStruct(msgspec.Struct, frozen=True):
    """Struct with duplicate explicit proto_tag."""

    a: Annotated[str, {"proto_tag": 2}]
    b: Annotated[int, {"proto_tag": 2}]


class BadReservedTagStruct(msgspec.Struct, frozen=True):
    """Struct with reserved proto_tag."""

    a: Annotated[str, {"proto_tag": 19001}]


class BadEnumStruct(msgspec.Struct, frozen=True):
    """Struct referencing IntEnum without zero value."""

    status: BadStatusNoZero


class ReorderedStatus(enum.IntEnum):
    """Valid proto3 IntEnum declaring non-zero members before zero."""

    REORDERED_READY = 1
    REORDERED_UNSPECIFIED = 0
    REORDERED_FAILED = 2


class ReorderedEnumStruct(msgspec.Struct, frozen=True):
    """Struct referencing an IntEnum whose zero member is not declared first."""

    status: ReorderedStatus


def test_grpc_proto_generator_complete_service_compiles_with_protoc(tmp_path: Path) -> None:
    """t21: Compile nested maps, colliding names, annotated tags, WKT imports, IntEnum, oneof, and streaming RPCs with protoc."""
    registry = GrpcServiceRegistry()

    @grpc_method(service="OrderService", package="shop.v1")
    async def submit_order(req: OrderRequest) -> EmptyReq:
        _ = req
        return EmptyReq()

    @grpc_method(service="OrderService", package="shop.v1")
    async def watch_orders(stream: AsyncIterator[EmptyReq]) -> AsyncIterator[OrderRequest]:
        async for _ in stream:
            break
        if False:
            yield OrderRequest(
                order_id=uuid.uuid4(),
                amount=decimal.Decimal("1.00"),
                created_at=datetime.datetime.now(datetime.UTC),
                status=Status.STATUS_READY,
                alpha_items={},
                beta_item=BetaScope.Item(b_count=1),
                note_or_code="ok",
            )

    registry.register(submit_order)
    registry.register(watch_orders)

    gen = ProtobufSchemaGenerator(package="shop.v1")
    proto_text = gen.generate_from_registry(registry)

    assert 'import "google/protobuf/empty.proto";' in proto_text
    assert 'import "google/protobuf/timestamp.proto";' in proto_text
    assert "enum Status {" in proto_text
    assert "STATUS_UNSPECIFIED = 0;" in proto_text
    assert "string order_id = 10;" in proto_text
    assert "string amount = 1;" in proto_text
    assert "google.protobuf.Timestamp created_at = 2;" in proto_text
    assert "oneof note_or_code {" in proto_text
    assert "rpc SubmitOrder(OrderRequest) returns (google.protobuf.Empty);" in proto_text
    assert "rpc WatchOrders(stream google.protobuf.Empty) returns (stream OrderRequest);" in proto_text
    assert "message EmptyReq" not in proto_text

    _compile_with_protoc(tmp_path, proto_text, "orders.proto")

    reordered_text = gen.render_struct_message(OrderRequestReordered)
    assert "string order_id = 10;" in reordered_text
    assert "string amount = 1;" in reordered_text
    _compile_with_protoc(tmp_path / "reordered", reordered_text, "reordered.proto")


def test_grpc_proto_generator_rejects_invalid_tags_any_and_missing_enum_zero() -> None:
    """t21: Reject Any, duplicate proto_tag, reserved proto_tag, and IntEnum missing zero value."""
    gen = ProtobufSchemaGenerator(package="err.v1")

    with pytest.raises(ValueError, match="Any"):
        gen.render_struct_message(BadAnyStruct)

    with pytest.raises(ValueError, match="Duplicate proto_tag"):
        gen.render_struct_message(BadDupTagStruct)

    with pytest.raises(ValueError, match="reserved proto_tag"):
        gen.render_struct_message(BadReservedTagStruct)

    with pytest.raises(ValueError, match="zero"):
        gen.render_struct_message(BadEnumStruct)


def test_grpc_proto_generator_places_zero_enum_member_first_for_protoc(tmp_path: Path) -> None:
    """Proto3 enums emit their zero-valued member first even when Python IntEnum declares non-zero first."""
    gen = ProtobufSchemaGenerator(package="reordered.v1")
    proto_text = gen.render_struct_message(ReorderedEnumStruct)

    zero_idx = proto_text.index("REORDERED_UNSPECIFIED = 0;")
    ready_idx = proto_text.index("REORDERED_READY = 1;")
    failed_idx = proto_text.index("REORDERED_FAILED = 2;")
    assert zero_idx < ready_idx < failed_idx

    _compile_with_protoc(tmp_path, proto_text, "reordered_enum.proto")
