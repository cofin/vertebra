"""Unit tests for Protobuf v3 parsing (t18), runtime type loading (t19), and round-trip rendering/stubs (t20)."""

import enum
import shutil
import subprocess
from pathlib import Path
from typing import Any

import msgspec
import pytest

from vertebra.build.codegen._ir import (
    ObjectType,
    PrimitiveType,
    StreamType,
    UnionType,
    UnknownType,
)
from vertebra.build.codegen.metadata import RouteMetadata
from vertebra.build.codegen.protobuf import (
    ProtobufGenerator,
    ProtobufParser,
    ProtoFieldSpec,
    ProtoMessageSpec,
    ProtoMethodSpec,
    ProtoServiceSpec,
    ProtoSpec,
)

PROTOC_BIN = Path("/opt/homebrew/bin/protoc")
PROTOC_WKT_INCLUDE = Path("/opt/homebrew/include")


def _compile_with_protoc(tmp_path: Path, files: dict[str, str], main_file: str) -> None:
    protoc = str(PROTOC_BIN) if PROTOC_BIN.exists() else shutil.which("protoc")
    if protoc is None:
        pytest.skip("protoc binary not available")
    for rel_path, content in files.items():
        target = tmp_path / rel_path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
    out_desc = tmp_path / "out.pb"
    cmd = [protoc, f"-I{tmp_path}"]
    if PROTOC_WKT_INCLUDE.exists():
        cmd.append(f"-I{PROTOC_WKT_INCLUDE}")
    cmd.extend([f"--descriptor_set_out={out_desc}", str(tmp_path / main_file)])
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    assert proc.returncode == 0, f"protoc failed:\n{proc.stdout}\n{proc.stderr}"
    assert out_desc.exists() and out_desc.stat().st_size > 0


def test_protobuf_parse_declarations_tags_oneof_enums_imports_and_streams() -> None:
    """t18: Parse nested messages, forward maps, non-contiguous tags, imports, oneof, signed enums, and all four stream shapes."""
    common_proto = """
    syntax = "proto3";
    package common.v1;

    message SharedTag {
      string key = 1;
      int64 score = 5;
    }
    """
    common_spec = ProtobufParser.parse(common_proto)

    main_proto = """
    syntax = "proto3";
    package acme.v1;

    import "common.proto";
    import "google/protobuf/empty.proto";

    enum Delta {
      DELTA_UNSPECIFIED = 0;
      DELTA_NEG = -1;
      DELTA_POS = 7;
    }

    message Envelope {
      message Nested {
        string note = 10;
      }

      map<int64, Target> by_id = 3;
      map<bool, Delta> flags = 8;
      common.v1.SharedTag shared = 12;
      Nested nested = 25;

      oneof choice {
        string text = 30;
        int32 code = 31;
      }
    }

    message Target {
      string label = 2;
    }

    service StreamService {
      rpc Unary (Envelope) returns (google.protobuf.Empty);
      rpc ClientStream (stream Envelope) returns (Target);
      rpc ServerStream (Target) returns (stream Envelope);
      rpc BidiStream (stream Envelope) returns (stream Target);
    }
    """

    spec = ProtobufGenerator.parse_proto(main_proto, imports={"common.proto": common_spec})
    assert spec.imports == ("common.proto", "google/protobuf/empty.proto")
    assert spec.enum_numbers["Delta"] == {"DELTA_UNSPECIFIED": 0, "DELTA_NEG": -1, "DELTA_POS": 7}

    env_fields = {f.name: f for f in spec.messages["Envelope"].fields}
    assert env_fields["by_id"].number == 3
    assert env_fields["by_id"].map_key_type == "int64"
    assert env_fields["by_id"].map_value_type == "Target"
    assert env_fields["flags"].number == 8
    assert env_fields["flags"].map_key_type == "bool"
    assert env_fields["flags"].map_value_type == "Delta"
    assert env_fields["shared"].proto_type == "common.v1.SharedTag"
    assert env_fields["text"].oneof == "choice"
    assert env_fields["code"].oneof == "choice"
    assert env_fields["text"].number == 30
    assert env_fields["code"].number == 31

    methods = {m.name: m for m in spec.services["StreamService"].methods}
    assert (methods["Unary"].client_streaming, methods["Unary"].server_streaming) == (False, False)
    assert (methods["ClientStream"].client_streaming, methods["ClientStream"].server_streaming) == (True, False)
    assert (methods["ServerStream"].client_streaming, methods["ServerStream"].server_streaming) == (False, True)
    assert (methods["BidiStream"].client_streaming, methods["BidiStream"].server_streaming) == (True, True)

    routes_by_name = {r.handler_name: r for r in spec.routes}
    assert isinstance(routes_by_name["client_stream"].params["body"], StreamType)
    assert not isinstance(routes_by_name["client_stream"].return_type, StreamType)
    assert not isinstance(routes_by_name["server_stream"].params["body"], StreamType)
    assert isinstance(routes_by_name["server_stream"].return_type, StreamType)
    assert isinstance(routes_by_name["bidi_stream"].params["body"], StreamType)
    assert isinstance(routes_by_name["bidi_stream"].return_type, StreamType)


def test_protobuf_parse_rejects_malformed_declarations() -> None:
    """t18: Reject duplicate tags, reserved ranges, illegal map keys, duplicate names, and malformed oneofs."""
    bad_cases = [
        'syntax = "proto3"; message M { string a = 1; int32 b = 1; }',
        'syntax = "proto3"; message M { string a = 19000; }',
        'syntax = "proto3"; message M { reserved 5 to 7; string a = 6; }',
        'syntax = "proto3"; message M { map<double, string> bad = 1; }',
        'syntax = "proto3"; message M { string a = 1; string a = 2; }',
        'syntax = "proto3"; message M { oneof g { repeated string a = 1; } }',
        'syntax = "proto3"; message M { oneof g { map<string, string> a = 1; } }',
        'syntax = "proto3"; message M { oneof empty {} }',
        'syntax = "proto3"; message Dup { string a = 1; } message Dup { string b = 1; }',
        'syntax = "proto3"; message M { UnknownType x = 1; }',
    ]
    for proto_text in bad_cases:
        with pytest.raises(ValueError):
            ProtobufParser.parse(proto_text)


def test_protobuf_runtime_types_imports_recursion_oneof_and_errors() -> None:
    """t19: Resolve imported/recursive messages, preserve StrEnum & map keys, enforce oneof exclusivity, reject missing/cyclic/ambiguous imports."""
    shared_proto = """
    syntax = "proto3";
    package shared.v1;

    enum Level {
      LEVEL_UNSPECIFIED = 0;
      LEVEL_WARN = 1;
      LEVEL_ERR = 2;
    }

    message Tag {
      string name = 1;
    }
    """
    shared_spec = ProtobufParser.parse(shared_proto)

    main_proto = """
    syntax = "proto3";
    package app.v1;

    import "shared.proto";
    import "google/protobuf/empty.proto";

    message TreeNode {
      string title = 1;
      repeated TreeNode children = 2;
      map<int64, Leaf> leaves = 3;
      map<bool, shared.v1.Level> levels = 4;
      optional shared.v1.Tag tag = 5;
      google.protobuf.Empty marker = 6;
      oneof payload {
        string text = 10;
        int64 count = 11;
      }
    }

    message Leaf {
      string value = 1;
    }
    """

    runtime = ProtobufGenerator.load_runtime_types(main_proto, imports={"shared.proto": shared_spec})
    tree_cls: Any = runtime["TreeNode"]
    leaf_cls: Any = runtime["Leaf"]

    decoded: Any = msgspec.convert(
        {
            "title": "root",
            "children": [{"title": "child", "marker": {}, "count": 4}],
            "leaves": {7: {"value": "ok"}},
            "levels": {True: "LEVEL_WARN"},
            "tag": {"name": "v1"},
            "marker": {},
            "text": "hello",
        },
        type=tree_cls,
    )
    assert decoded.title == "root"
    assert decoded.children[0].title == "child"
    assert decoded.children[0].count == 4
    assert decoded.children[0].text is None
    assert decoded.leaves == {7: leaf_cls(value="ok")}
    assert isinstance(decoded.levels[True], enum.StrEnum)
    assert decoded.levels[True].__proto_numbers__ == {"LEVEL_UNSPECIFIED": 0, "LEVEL_WARN": 1, "LEVEL_ERR": 2}
    assert decoded.tag.name == "v1"
    assert decoded.text == "hello"
    assert decoded.count is None

    with pytest.raises(ValueError, match="Conflicting oneof"):
        msgspec.convert(
            {"title": "bad", "marker": {}, "text": "a", "count": 1},
            type=tree_cls,
        )

    with pytest.raises(ValueError, match="Missing proto import"):
        ProtobufGenerator.load_runtime_types('syntax = "proto3"; import "missing.proto"; message A { string x = 1; }')

    cyc_a = ProtoSpec(
        package="a",
        messages={"A": ProtoMessageSpec(name="A", fields=())},
        enums={},
        services={},
        declared_types={},
        routes=[],
        imports=("b.proto",),
    )
    cyc_b = ProtoSpec(
        package="b",
        messages={"B": ProtoMessageSpec(name="B", fields=())},
        enums={},
        services={},
        declared_types={},
        routes=[],
        imports=("a.proto",),
    )
    with pytest.raises(ValueError, match="Cyclic proto import"):
        ProtobufGenerator.parse_proto(
            'syntax = "proto3"; import "a.proto"; message Root { string x = 1; }',
            imports={"a.proto": cyc_a, "b.proto": cyc_b},
        )

    dup_a = ProtobufParser.parse('syntax = "proto3"; package pa; message Dup { string a = 1; }')
    dup_b = ProtobufParser.parse('syntax = "proto3"; package pb; message Dup { string b = 1; }')
    with pytest.raises(ValueError, match="Ambiguous proto symbol"):
        ProtobufGenerator.parse_proto(
            'syntax = "proto3"; import "a.proto"; import "b.proto"; message Use { Dup d = 1; }',
            imports={"a.proto": dup_a, "b.proto": dup_b},
        )


def test_protobuf_round_trip_generate_spec_stubs_and_protoc(tmp_path: Path) -> None:
    """t20: Round-trip generate_spec, emit streaming Python stubs, compile with protoc, and reject duplicate RPCs / unrepresentable types."""
    spec = ProtoSpec(
        package="roundtrip.v1",
        imports=("google/protobuf/empty.proto",),
        enums={"Mode": ("MODE_UNSPECIFIED", "MODE_FAST", "MODE_SAFE")},
        enum_numbers={"Mode": {"MODE_UNSPECIFIED": 0, "MODE_FAST": 2, "MODE_SAFE": 5}},
        messages={
            "WorkItem": ProtoMessageSpec(
                name="WorkItem",
                fields=(
                    ProtoFieldSpec(name="id", proto_type="int64", number=1),
                    ProtoFieldSpec(name="mode", proto_type="Mode", number=4),
                    ProtoFieldSpec(
                        name="labels", proto_type="string", number=7, map_key_type="string", map_value_type="int64"
                    ),
                    ProtoFieldSpec(name="raw_text", proto_type="string", number=20, optional=True, oneof="body"),
                    ProtoFieldSpec(name="raw_bytes", proto_type="bytes", number=21, optional=True, oneof="body"),
                ),
            ),
        },
        services={
            "Worker": ProtoServiceSpec(
                name="Worker",
                methods=(
                    ProtoMethodSpec(
                        name="Process",
                        input_type="WorkItem",
                        output_type="google.protobuf.Empty",
                        client_streaming=True,
                        server_streaming=True,
                    ),
                ),
            )
        },
        declared_types={},
        routes=[],
    )

    rendered = ProtobufGenerator.generate_spec(spec)
    reparsed = ProtobufGenerator.parse_proto(rendered)
    assert reparsed.imports == ("google/protobuf/empty.proto",)
    assert reparsed.enum_numbers["Mode"] == {"MODE_UNSPECIFIED": 0, "MODE_FAST": 2, "MODE_SAFE": 5}
    fields_by_name = {f.name: f for f in reparsed.messages["WorkItem"].fields}
    assert fields_by_name["id"].number == 1
    assert fields_by_name["mode"].number == 4
    assert fields_by_name["labels"].number == 7
    assert fields_by_name["labels"].map_key_type == "string"
    assert fields_by_name["labels"].map_value_type == "int64"
    assert fields_by_name["raw_text"].oneof == "body"
    assert fields_by_name["raw_bytes"].oneof == "body"
    assert reparsed.services["Worker"].methods[0].client_streaming is True
    assert reparsed.services["Worker"].methods[0].server_streaming is True

    _compile_with_protoc(tmp_path, {"roundtrip.proto": rendered}, "roundtrip.proto")

    stubs = ProtobufGenerator.generate_python_stubs(rendered)
    assert "from collections.abc import AsyncIterator" in stubs
    assert "async def process(payload: AsyncIterator[WorkItem]) -> AsyncIterator[google_protobuf_Empty]:" in stubs
    compile(stubs, "roundtrip_stubs.py", "exec")

    item_obj = ObjectType(
        name="UnionItem",
        fields={
            "id": PrimitiveType("number", format="integer"),
            "choice": UnionType((PrimitiveType("string"), PrimitiveType("number", format="integer"))),
        },
    )
    route_stream = RouteMetadata(
        operation_id="post.stream",
        handler_fn=None,
        source_file=Path("<test>"),
        params={"body": StreamType(item_obj)},
        return_type=StreamType(item_obj),
        path="/stream",
        method="POST",
        handler_name="bidi_work",
    )
    gen_text = ProtobufGenerator(package="gen.v1", service_name="GenSvc").generate([route_stream])
    assert "oneof choice {" in gen_text
    assert "rpc BidiWork (stream UnionItem) returns (stream UnionItem);" in gen_text
    _compile_with_protoc(tmp_path / "gen", {"gen.proto": gen_text}, "gen.proto")

    with pytest.raises(ValueError, match="Duplicate RPC"):
        ProtobufGenerator(package="gen.v1", service_name="GenSvc").generate([route_stream, route_stream])

    bad_route = RouteMetadata(
        operation_id="post.bad",
        handler_fn=None,
        source_file=Path("<test>"),
        params={"x": UnknownType()},
        return_type=PrimitiveType("string"),
        path="/bad",
        method="POST",
        handler_name="bad_rpc",
    )
    with pytest.raises(ValueError, match="Unrepresentable"):
        ProtobufGenerator().generate([bad_route])
