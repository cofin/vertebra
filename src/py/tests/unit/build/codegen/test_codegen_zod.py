"""Tests for Zod generation from route metadata."""

import datetime
import decimal
import enum
import shutil
import subprocess
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated

import msgspec
import pytest

from vertebra.build.codegen._ir import NamedTypeRef, ObjectType, PrimitiveType, UnionType
from vertebra.build.codegen.markers import ParameterKwarg
from vertebra.build.codegen.metadata import RouteCollector, RouteMetadata
from vertebra.build.codegen.typescript import TypeScriptGenerator
from vertebra.build.codegen.valibot import ValibotGenerator
from vertebra.build.codegen.zod import ZodGenerator
from vertebra.framework.app import Vertebra
from vertebra.framework.routing.router import Route, WebSocketRouteOptions
from vertebra.utils.serializers import encode_json

_REPO_ROOT = Path(__file__).resolve().parents[6]
_CLIENT_NODE_MODULES = _REPO_ROOT / "src" / "ts" / "vertebra-client" / "node_modules"
_LOCAL_TSC = _CLIENT_NODE_MODULES / ".bin" / "tsc"
_LOCAL_ZOD = _CLIENT_NODE_MODULES / "zod"


class User(msgspec.Struct):
    id: int
    name: str


class Status(enum.Enum):
    """String enum rendered as ``z.enum``."""

    OPEN = "open"
    CLOSED = "closed"


class Ticket(msgspec.Struct):
    """Model covering the scalar formats msgspec encodes as strings."""

    id: uuid.UUID
    opened: datetime.datetime
    due: datetime.date
    status: Status
    counts: dict[str, int]


@dataclass
class Payload:
    value: int


class ZCredentialData(msgspec.Struct, rename="camel"):
    client_data_json: str = msgspec.field(name="clientDataJSON")
    user_handle: str | None = None


class CredentialEnvelope(msgspec.Struct, rename="camel"):
    auth_response: ZCredentialData


def test_generated_validation_uses_encoded_fields_and_initializes_children_first() -> None:
    app = Vertebra()

    @app.post("/check")
    def verify(credential: CredentialEnvelope) -> CredentialEnvelope:
        return credential

    routes = RouteCollector().collect(app)
    output = ZodGenerator().generate(routes)
    assert output.index("const ZCredentialDataSchema") < output.index("const CredentialEnvelopeSchema")
    assert "authResponse: ZCredentialDataSchema" in output
    assert "clientDataJSON: z.string()" in output
    assert "userHandle: z.union([z.string(), z.null()]).default(null)" in output
    declarations = TypeScriptGenerator().generate(routes)
    assert "clientDataJSON: string" in declarations and "authResponse: ZCredentialData" in declarations


def test_generate_zod_named_schemas() -> None:
    app = Vertebra()

    @app.get("/users/{user_id}")
    def get_user(user_id: int) -> User:
        return User(id=user_id, name="Ada")

    routes = RouteCollector().collect(app)
    output = ZodGenerator().generate(routes)

    assert 'from "zod"' in output
    assert "export const UserSchema = z.object" in output
    assert "export const get_users_by_user_idParams" in output
    assert "z.int()" in output


def test_generate_zod_for_dataclass_payload() -> None:
    app = Vertebra()

    @app.post("/payload")
    def create_payload(payload: Payload) -> Payload:
        return payload

    routes = RouteCollector().collect(app)
    output = ZodGenerator().generate(routes)

    assert "PayloadSchema" in output
    assert "z.object" in output
    assert "post_payloadResponse" in output


def test_generate_zod_4_formats_enums_records_and_optional_params() -> None:
    """Formatted scalars, enums, records, and defaulted parameters use the Zod 4 API."""
    app = Vertebra()

    @app.get("/tickets/{ticket_id}")
    def get_ticket(ticket_id: int, verbose: bool = False) -> Ticket:
        raise NotImplementedError

    output = ZodGenerator().generate(RouteCollector().collect(app))

    assert "id: z.uuid()" in output
    assert "opened: z.iso.datetime({ offset: true, local: true })" in output
    assert "due: z.iso.date()" in output
    assert 'status: z.enum(["open","closed"])' in output
    assert "counts: z.record(z.string(), z.int())" in output
    assert "z.object({ticket_id: z.int(), verbose: z.boolean().default(false)})" in output


@pytest.mark.parametrize(
    ("pattern", "expected_literal"),
    [
        (r"^\d+/[a-z]+$", r"/^\d+\/[a-z]+$/"),
        (r"\w+-\d{2,4}/item", r"/\w+-\d{2,4}\/item/"),
        (r"^/api/v\d+/$", r"/^\/api\/v\d+\/$/"),
    ],
)
def test_generate_zod_preserves_regex_escapes_and_escapes_slashes(pattern: str, expected_literal: str) -> None:
    """Zod regex constraints preserve single backslashes and escape forward slashes."""
    app = Vertebra()

    @app.get("/items")
    def list_items(slug: Annotated[str, msgspec.Meta(pattern=pattern)]) -> User:
        return User(id=1, name=slug)

    output = ZodGenerator().generate(RouteCollector().collect(app))

    assert f".regex({expected_literal})" in output
    assert "\\\\" not in output


def test_generate_zod_empty_union_never_emits_empty_enum() -> None:
    """Empty UnionType falls back to union emission instead of z.enum([])."""
    output = ZodGenerator().emit_schema("EmptyChoice", UnionType(()))

    assert "z.enum([])" not in output
    assert "z.union([])" in output


def test_zod_rejects_invalid_default_before_emission() -> None:
    """Invalid default literals raise ValueError before emitting Zod code."""
    bad = ObjectType(
        fields={"count": PrimitiveType("number", format="integer")},
        name="BadDefaults",
        optional_fields={"count"},
        defaults={"count": "not-an-int"},
    )
    with pytest.raises(ValueError, match="Invalid default"):
        ZodGenerator().emit_schema("BadDefaults", bad)


@pytest.mark.skipif(
    shutil.which("bun") is None or not _LOCAL_TSC.is_file() or not _LOCAL_ZOD.is_dir(),
    reason="Requires bun, local tsc, and installed zod package in src/ts/vertebra-client/node_modules",
)
def test_zod_4_recursive_strict_defaults_decimal_and_unique_items_compile_and_run(tmp_path: Path) -> None:
    """Compile and execute Zod 4 recursive schema with defaults, strictObject, decimals, and uniqueItems."""
    schema: dict[str, object] = {
        "title": "TreeNode",
        "type": "object",
        "additionalProperties": False,
        "required": ["amount", "tags"],
        "properties": {
            "amount": {"type": "string", "format": "decimal"},
            "active": {"type": "boolean", "default": False},
            "retries": {"type": "integer", "default": 0},
            "tags": {
                "type": "array",
                "minItems": 1,
                "maxItems": 3,
                "uniqueItems": True,
                "items": {
                    "type": "object",
                    "required": ["a", "b"],
                    "properties": {"a": {"type": "integer"}, "b": {"type": "string"}},
                },
            },
            "child": {"$ref": "#"},
        },
    }
    generated = ZodGenerator().emit_schema("TreeNode", schema)
    assert "z.ZodType<TreeNode, TreeNodeInput>" in generated
    assert "z.lazy(() => TreeNodeSchema)" in generated
    assert "z.strictObject(" in generated
    assert ".default(false)" in generated
    assert ".default(0)" in generated

    (tmp_path / "schemas.zod.ts").write_text(generated, encoding="utf-8")
    (tmp_path / "node_modules").symlink_to(_CLIENT_NODE_MODULES, target_is_directory=True)

    consumer_ts = """\
import { TreeNodeSchema, type TreeNode, type TreeNodeInput } from "./schemas.zod.ts";

const input: TreeNodeInput = {
  amount: "-12.50e+2",
  tags: [{ a: 1, b: "x" }, { b: "y", a: 2 }],
  child: {
    amount: ".5",
    tags: [{ a: 3, b: "z" }],
  },
};
const parsed: TreeNode = TreeNodeSchema.parse(input);
if (parsed.active !== false || parsed.retries !== 0) {
  throw new Error("Expected false and 0 defaults on undefined");
}
if (!parsed.child || parsed.child.active !== false || parsed.child.retries !== 0) {
  throw new Error("Expected recursive defaults on child");
}

const invalidCases: Array<[string, unknown]> = [
  ["reordered duplicate objects", { amount: "1.0", tags: [{ a: 1, b: "x" }, { b: "x", a: 1 }] }],
  ["extra key on closed object", { amount: "1.0", tags: [{ a: 1, b: "x" }], extra: 123 }],
  ["invalid decimal", { amount: "12.3.4", tags: [{ a: 1, b: "x" }] }],
  ["empty tags minItems", { amount: "1.0", tags: [] }],
  ["too many tags maxItems", { amount: "1.0", tags: [{ a: 1, b: "a" }, { a: 2, b: "b" }, { a: 3, b: "c" }, { a: 4, b: "d" }] }],
  ["null does not trigger default", { amount: "1.0", active: null, tags: [{ a: 1, b: "x" }] }],
];

for (const [label, sample] of invalidCases) {
  const res = TreeNodeSchema.safeParse(sample);
  if (res.success) {
    throw new Error(`Expected failure for ${label}`);
  }
}
"""
    (tmp_path / "verify.ts").write_text(consumer_ts, encoding="utf-8")
    tsconfig = {
        "compilerOptions": {
            "target": "ES2022",
            "module": "ESNext",
            "moduleResolution": "Bundler",
            "strict": True,
            "noEmit": True,
            "allowImportingTsExtensions": True,
            "skipLibCheck": True,
        },
        "include": ["schemas.zod.ts", "verify.ts"],
    }
    (tmp_path / "tsconfig.json").write_text(encode_json(tsconfig), encoding="utf-8")

    tsc_res = subprocess.run(
        [str(_LOCAL_TSC), "--project", str(tmp_path / "tsconfig.json")],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )
    assert tsc_res.returncode == 0, f"tsc failed:\n{tsc_res.stdout}\n{tsc_res.stderr}"

    bun_res = subprocess.run(
        ["bun", "run", str(tmp_path / "verify.ts")],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )
    assert bun_res.returncode == 0, f"bun failed:\n{bun_res.stdout}\n{bun_res.stderr}"

    decimal_app = Vertebra()

    @decimal_app.get("/price")
    def get_price() -> decimal.Decimal:
        return decimal.Decimal("1.25")

    dec_output = ZodGenerator().generate(RouteCollector().collect(decimal_app))
    assert r"z.string().regex(/^[+-]?(?:\d+(?:\.\d+)?|\.\d+)(?:[eE][+-]?\d+)?$/)" in dec_output


@pytest.mark.skipif(
    shutil.which("bun") is None or not _LOCAL_TSC.is_file() or not _LOCAL_ZOD.is_dir(),
    reason="Requires bun, local tsc, and installed zod package in src/ts/vertebra-client/node_modules",
)
def test_zod_4_recursive_parent_referencing_non_recursive_child_with_defaults_compiles(tmp_path: Path) -> None:
    """Recursive Zod 4 schema referencing a non-recursive child with defaults passes tsc --strict and parses."""
    schema: dict[str, object] = {
        "title": "RecursiveParent",
        "type": "object",
        "required": ["name", "leaf"],
        "$defs": {
            "ChildConfig": {
                "type": "object",
                "required": ["label"],
                "properties": {
                    "label": {"type": "string"},
                    "active": {"type": "boolean", "default": False},
                    "retries": {"type": "integer", "default": 2},
                },
            },
        },
        "properties": {
            "name": {"type": "string"},
            "leaf": {"$ref": "#/$defs/ChildConfig"},
            "next": {"$ref": "#"},
        },
    }
    generated = ZodGenerator().emit_schema("RecursiveParent", schema)
    assert "z.ZodType<RecursiveParent, RecursiveParentInput>" in generated
    assert "leaf: z.input<typeof ChildConfigSchema>;" in generated
    assert "leaf: ChildConfig;" in generated

    (tmp_path / "schemas.zod.ts").write_text(generated, encoding="utf-8")
    (tmp_path / "node_modules").symlink_to(_CLIENT_NODE_MODULES, target_is_directory=True)

    consumer_ts = """\
import {
  RecursiveParentSchema,
  type RecursiveParent,
  type RecursiveParentInput,
} from "./schemas.zod.ts";

const input: RecursiveParentInput = {
  name: "root",
  leaf: { label: "primary" },
  next: {
    name: "child",
    leaf: { label: "secondary", retries: 5 },
  },
};
const parsed: RecursiveParent = RecursiveParentSchema.parse(input);
if (parsed.leaf.active !== false || parsed.leaf.retries !== 2) {
  throw new Error("Expected child defaults on root");
}
if (!parsed.next || parsed.next.leaf.active !== false || parsed.next.leaf.retries !== 5) {
  throw new Error("Expected child defaults on recursive descendant");
}
"""
    (tmp_path / "verify.ts").write_text(consumer_ts, encoding="utf-8")
    tsconfig = {
        "compilerOptions": {
            "target": "ES2022",
            "module": "ESNext",
            "moduleResolution": "Bundler",
            "strict": True,
            "noEmit": True,
            "allowImportingTsExtensions": True,
            "skipLibCheck": True,
        },
        "include": ["schemas.zod.ts", "verify.ts"],
    }
    (tmp_path / "tsconfig.json").write_text(encode_json(tsconfig), encoding="utf-8")

    tsc_res = subprocess.run(
        [str(_LOCAL_TSC), "--project", str(tmp_path / "tsconfig.json")],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )
    assert tsc_res.returncode == 0, f"tsc failed:\n{tsc_res.stdout}\n{tsc_res.stderr}"

    bun_res = subprocess.run(
        ["bun", "run", str(tmp_path / "verify.ts")],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )
    assert bun_res.returncode == 0, f"bun failed:\n{bun_res.stdout}\n{bun_res.stderr}"


class ClientEvent(msgspec.Struct):
    kind: str


class ServerEvent(msgspec.Struct):
    ok: bool


def test_validators_share_visible_inputs_and_emit_declared_socket_directions() -> None:
    """Zod and Valibot exclude hidden parameters and emit Receive/Send only when declared."""
    app = Vertebra()

    @app.get("/search")
    def search(
        query: Annotated[str, ParameterKwarg(name="q")],
        hidden: Annotated[str, ParameterKwarg(include_in_schema=False)] = "secret",
    ) -> str:
        return f"{query}:{hidden}"

    async def recv_only(room: str) -> None:
        _ = room

    async def send_only(room: str) -> None:
        _ = room

    app.add_route(
        Route(
            method="WEBSOCKET",
            path="/ws/in/{room}",
            handler=recv_only,
            name="ws_in",
            websocket=WebSocketRouteOptions(receives=ClientEvent),
        )
    )
    app.add_route(
        Route(
            method="WEBSOCKET",
            path="/ws/out/{room}",
            handler=send_only,
            name="ws_out",
            websocket=WebSocketRouteOptions(sends=ServerEvent),
        )
    )

    routes = RouteCollector().collect(app)
    for gen in (ZodGenerator(), ValibotGenerator()):
        output = gen.generate(routes)
        assert "hidden" not in output
        assert "q:" in output
        assert "export const ws_inReceive =" in output
        assert "export const ws_inSend =" not in output
        assert "export const ws_outSend =" in output
        assert "export const ws_outReceive =" not in output


def test_validators_detect_self_mutual_and_acyclic_references() -> None:
    """Self and mutual cycles emit lazy references and structural aliases; acyclic refs stay direct."""
    leaf = ObjectType(fields={"id": PrimitiveType("string")}, name="Leaf", origin="m.Leaf")
    mutual_a = ObjectType(
        fields={"b": NamedTypeRef("MutualB", origin="m.MutualB"), "leaf": leaf},
        name="MutualA",
        optional_fields={"b"},
        origin="m.MutualA",
    )
    mutual_b = ObjectType(
        fields={"a": NamedTypeRef("MutualA", origin="m.MutualA")},
        name="MutualB",
        optional_fields={"a"},
        origin="m.MutualB",
    )

    def fn() -> None:
        return None

    routes = [
        RouteMetadata(
            operation_id="get.graph",
            handler_fn=fn,
            source_file=Path("g.py"),
            params={"b": mutual_b},
            return_type=mutual_a,
            path="/graph",
            method="GET",
            handler_name="fn",
        )
    ]

    zod_out = ZodGenerator().generate(routes)
    assert "export type MutualA =" in zod_out
    assert "export type MutualB =" in zod_out
    assert "z.lazy(() => MutualBSchema)" in zod_out
    assert "z.lazy(() => MutualASchema)" in zod_out
    assert "z.lazy(() => LeafSchema)" not in zod_out
    assert "leaf: LeafSchema" in zod_out

    valibot_out = ValibotGenerator().generate(routes)
    assert "export type MutualA =" in valibot_out
    assert "export type MutualB =" in valibot_out
    assert "v.lazy(() => MutualBSchema)" in valibot_out
    assert "v.lazy(() => MutualASchema)" in valibot_out
    assert "v.lazy(() => LeafSchema)" not in valibot_out
    assert "leaf: LeafSchema" in valibot_out
