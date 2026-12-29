"""Unified unit tests for Zod 4 and Valibot 1 code generation, tsc strict checks, and runtime validation."""

import datetime
import decimal
import enum
import shutil
import subprocess
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Any, Literal

import msgspec
import pytest

from vertebra.build.codegen._ir import NamedTypeRef, ObjectType, PrimitiveType, UnionType
from vertebra.build.codegen.metadata import RouteCollector, RouteMetadata
from vertebra.build.codegen.typescript import TypeScriptGenerator
from vertebra.build.codegen.valibot import ValibotGenerator
from vertebra.build.codegen.zod import ZodGenerator
from vertebra.framework.app import Vertebra
from vertebra.framework.params import ParameterKwarg
from vertebra.framework.routing.router import Route, WebSocketRouteOptions
from vertebra.utils.serializers import encode_json

_REPO_ROOT = Path(__file__).resolve().parents[6]
_CLIENT_NODE_MODULES = _REPO_ROOT / "src" / "ts" / "vertebra-client" / "node_modules"
_LOCAL_TSC = _CLIENT_NODE_MODULES / ".bin" / "tsc"
_LOCAL_ZOD = _CLIENT_NODE_MODULES / "zod"
_LOCAL_VALIBOT = _CLIENT_NODE_MODULES / "valibot"

_REQUIRES_ZOD_RUNTIME = pytest.mark.skipif(
    shutil.which("bun") is None or not _LOCAL_TSC.is_file() or not _LOCAL_ZOD.is_dir(),
    reason="Requires bun, local tsc, and installed zod package in src/ts/vertebra-client/node_modules",
)
_REQUIRES_VALIBOT_RUNTIME = pytest.mark.skipif(
    shutil.which("bun") is None or not _LOCAL_TSC.is_file() or not _LOCAL_VALIBOT.is_dir(),
    reason="Requires bun, local tsc, and installed valibot package in src/ts/vertebra-client/node_modules",
)

type _ValidatorGenerator = ZodGenerator | ValibotGenerator


class User(msgspec.Struct):
    """Simple user model."""

    id: int
    name: str


class Status(enum.Enum):
    """String enum rendered as ``z.enum`` or ``v.picklist``."""

    OPEN = "open"
    CLOSED = "closed"


class EmptyPayload(msgspec.Struct):
    """Empty struct ensuring clean empty object output."""


class AuditMeta(msgspec.Struct, rename="camel"):
    """Nested model using camelCase encoding and optional nullable fields."""

    created_by: str
    trace_label: str | None = None


class ZodTicket(msgspec.Struct):
    """Model covering scalar formats for Zod 4 emission checks."""

    id: uuid.UUID
    opened: datetime.datetime
    due: datetime.date
    status: Status
    counts: dict[str, int]


class ValibotTicket(msgspec.Struct, rename="camel"):
    """Model covering scalar formats msgspec encodes as strings, nested structs, and records."""

    id: uuid.UUID
    opened_at: datetime.datetime
    due_on: datetime.date
    reminder_at: datetime.time
    sla: datetime.timedelta
    status: Status
    priority: Literal["low", "normal", "high"]
    counts: dict[str, int]
    audit: AuditMeta
    notes: str | None = None


@dataclass
class Payload:
    """Dataclass payload model."""

    value: int


class ZCredentialData(msgspec.Struct, rename="camel"):
    """Child struct with explicit encoded name and optional nullable field."""

    client_data_json: str = msgspec.field(name="clientDataJSON")
    user_handle: str | None = None


class CredentialEnvelope(msgspec.Struct, rename="camel"):
    """Parent struct referencing child struct emitted before parent."""

    auth_response: ZCredentialData


class ClientEvent(msgspec.Struct):
    """WebSocket inbound client event."""

    kind: str


class ServerEvent(msgspec.Struct):
    """WebSocket outbound server event."""

    ok: bool


def _make_generator(kind: str) -> _ValidatorGenerator:
    return ZodGenerator() if kind == "zod" else ValibotGenerator()


def _tree_node_schema() -> dict[str, object]:
    return {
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


def _recursive_parent_schema() -> dict[str, object]:
    return {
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


def _run_tsc_and_bun(
    tmp_path: Path,
    schema_filename: str,
    schema_source: str,
    consumer_ts: str,
    *,
    resolve_json: bool = False,
) -> None:
    """Write generated schemas, link client node_modules, typecheck with strict tsc, and execute via bun."""
    (tmp_path / schema_filename).write_text(schema_source, encoding="utf-8")
    (tmp_path / "node_modules").symlink_to(_CLIENT_NODE_MODULES, target_is_directory=True)
    (tmp_path / "verify.ts").write_text(consumer_ts, encoding="utf-8")

    compiler_options: dict[str, Any] = {
        "target": "ES2022",
        "module": "ESNext",
        "moduleResolution": "Bundler",
        "strict": True,
        "noEmit": True,
        "allowImportingTsExtensions": True,
        "skipLibCheck": True,
    }
    if resolve_json:
        compiler_options["resolveJsonModule"] = True
    tsconfig = {"compilerOptions": compiler_options, "include": [schema_filename, "verify.ts"]}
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


@pytest.mark.parametrize(
    ("kind", "expected_client_field", "expected_handle_field"),
    [
        ("zod", "clientDataJSON: z.string()", "userHandle: z.union([z.string(), z.null()]).default(null)"),
        ("valibot", "clientDataJSON: v.string()", "userHandle: v.optional(v.union([v.string(), v.null()]), null)"),
    ],
    ids=["zod", "valibot"],
)
def test_generated_validation_uses_encoded_fields_and_initializes_children_first(
    kind: str,
    expected_client_field: str,
    expected_handle_field: str,
) -> None:
    """Generated validators emit child schemas before parents and use encoded camelCase field names."""
    app = Vertebra()

    @app.post("/check")
    def verify(credential: CredentialEnvelope) -> CredentialEnvelope:
        return credential

    routes = RouteCollector().collect(app)
    output = _make_generator(kind).generate(routes)
    assert output.index("const ZCredentialDataSchema") < output.index("const CredentialEnvelopeSchema")
    assert "authResponse: ZCredentialDataSchema" in output
    assert expected_client_field in output
    assert expected_handle_field in output
    if kind == "zod":
        declarations = TypeScriptGenerator().generate(routes)
        assert "clientDataJSON: string" in declarations and "authResponse: ZCredentialData" in declarations


@pytest.mark.parametrize("kind", ["zod", "valibot"], ids=["zod", "valibot"])
def test_generate_named_schemas_and_empty_struct(kind: str) -> None:
    """Generated validators emit named schemas, type aliases, route params, and clean empty objects."""
    app = Vertebra()

    @app.get("/users/{user_id}")
    def get_user(user_id: int) -> User:
        return User(id=user_id, name="Ada")

    @app.get("/empty")
    def get_empty() -> EmptyPayload:
        return EmptyPayload()

    output = _make_generator(kind).generate(RouteCollector().collect(app))
    if kind == "zod":
        assert 'from "zod"' in output
        assert "export const UserSchema = z.object" in output
        assert "export const get_users_by_user_idParams" in output
        assert "z.int()" in output
    else:
        assert "import * as v from 'valibot';" in output
        assert "export const UserSchema = v.object({" in output
        assert "export type User = v.InferOutput<typeof UserSchema>;" in output
        assert "export const EmptyPayloadSchema = v.object({});" in output
        assert (
            "export const get_users_by_user_idParams = v.object({user_id: v.pipe(v.number(), v.integer())});" in output
        )


@pytest.mark.parametrize("kind", ["zod", "valibot"], ids=["zod", "valibot"])
def test_generate_for_dataclass_payload(kind: str) -> None:
    """Generated validators emit object schemas for dataclass route payloads."""
    app = Vertebra()

    @app.post("/payload")
    def create_payload(payload: Payload) -> Payload:
        return payload

    output = _make_generator(kind).generate(RouteCollector().collect(app))
    assert "PayloadSchema" in output
    assert "post_payloadResponse" in output
    if kind == "zod":
        assert "z.object" in output
    else:
        assert "value: v.pipe(v.number(), v.integer())" in output


def test_generate_zod_4_formats_enums_records_and_optional_params() -> None:
    """Formatted scalars, enums, records, and defaulted parameters use the Zod 4 API."""
    app = Vertebra()

    @app.get("/tickets/{ticket_id}")
    def get_ticket(ticket_id: int, verbose: bool = False) -> ZodTicket:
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


def test_generate_valibot_v1_formats_picklist_records_constraints_and_optional_params() -> None:
    """Valibot v1 formats, picklist, records, optional params, and flattened pipe constraints emit cleanly."""
    app = Vertebra()

    @app.get("/tickets/{ticket_id}")
    def get_ticket(
        ticket_id: Annotated[int, ParameterKwarg(ge=1, le=1000)],
        threshold: Annotated[float, ParameterKwarg(gt=0.0, lt=1.0)],
        code: Annotated[str, ParameterKwarg(pattern=r"^[a-z]+/\d{4}$")],
        tag: Annotated[str, ParameterKwarg(default="all")] = "all",
        verbose: bool = False,
    ) -> ValibotTicket:
        raise NotImplementedError

    output = ValibotGenerator().generate(RouteCollector().collect(app))
    assert "id: v.pipe(v.string(), v.uuid())" in output
    assert "dueOn: v.pipe(v.string(), v.isoDate())" in output
    assert "openedAt: v.pipe(v.string(), v.regex(" in output
    assert "reminderAt: v.pipe(v.string(), v.regex(" in output
    assert "sla: v.pipe(v.string(), v.regex(" in output
    assert 'status: v.picklist(["open","closed"])' in output
    assert 'priority: v.picklist(["low","normal","high"])' in output
    assert "counts: v.record(v.string(), v.pipe(v.number(), v.integer()))" in output
    assert "ticket_id: v.pipe(v.number(), v.integer(), v.minValue(1), v.maxValue(1000))" in output
    assert "threshold: v.pipe(v.number(), v.gtValue(0.0), v.ltValue(1.0))" in output
    assert r"code: v.pipe(v.string(), v.regex(/^[a-z]+\/\d{4}$/))" in output
    assert 'tag: v.optional(v.string(), "all")' in output
    assert "verbose: v.optional(v.boolean(), false)" in output
    assert "v.pipe(v.pipe(" not in output
    assert "v.pipe(v.string())" not in output


@pytest.mark.parametrize(
    ("kind", "field_name", "field_type", "default_value"),
    [
        ("zod", "count", PrimitiveType("number", format="integer"), "not-an-int"),
        ("valibot", "flag", PrimitiveType("boolean"), "yes"),
    ],
    ids=["zod", "valibot"],
)
def test_rejects_invalid_default_before_emission(
    kind: str,
    field_name: str,
    field_type: PrimitiveType,
    default_value: str,
) -> None:
    """Invalid default literals raise ValueError before emitting validator code."""
    bad = ObjectType(
        fields={field_name: field_type},
        name="BadDefaults",
        optional_fields={field_name},
        defaults={field_name: default_value},
    )
    with pytest.raises(ValueError, match="Invalid default"):
        _make_generator(kind).emit_schema("BadDefaults", bad)


@pytest.mark.parametrize(
    "kind",
    [
        pytest.param("zod", id="zod", marks=_REQUIRES_ZOD_RUNTIME),
        pytest.param("valibot", id="valibot", marks=_REQUIRES_VALIBOT_RUNTIME),
    ],
)
def test_recursive_strict_defaults_decimal_and_unique_items_compile_and_run(tmp_path: Path, kind: str) -> None:
    """Compile and execute recursive Zod 4 and Valibot 1 schemas with strict objects, decimals, and uniqueItems."""
    generated = _make_generator(kind).emit_schema("TreeNode", _tree_node_schema())
    if kind == "zod":
        assert "z.ZodType<TreeNode, TreeNodeInput>" in generated
        assert "z.lazy(() => TreeNodeSchema)" in generated
        assert "z.strictObject(" in generated
        assert ".default(false)" in generated
        assert ".default(0)" in generated
        schema_file = "schemas.zod.ts"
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
    else:
        assert "v.GenericSchema<TreeNodeInput, TreeNode>" in generated
        assert "v.lazy(() => TreeNodeSchema)" in generated
        assert "v.strictObject(" in generated
        assert "v.optional(v.boolean(), false)" in generated
        assert "v.optional(v.pipe(v.number(), v.integer()), 0)" in generated
        schema_file = "schemas.valibot.ts"
        consumer_ts = """\
import * as v from 'valibot';
import { TreeNodeSchema, type TreeNode, type TreeNodeInput } from './schemas.valibot.ts';

const input: TreeNodeInput = {
  amount: '+42.0e-1',
  tags: [{ a: 1, b: 'x' }, { b: 'y', a: 2 }],
  child: {
    amount: '.25',
    tags: [{ a: 3, b: 'z' }],
  },
};
const parsed: TreeNode = v.parse(TreeNodeSchema, input);
if (parsed.active !== false || parsed.retries !== 0) {
  throw new Error('Expected false and 0 defaults on undefined');
}
if (!parsed.child || parsed.child.active !== false || parsed.child.retries !== 0) {
  throw new Error('Expected recursive defaults on child');
}

const invalidCases: Array<[string, unknown]> = [
  ['reordered duplicate objects', { amount: '1.0', tags: [{ a: 1, b: 'x' }, { b: 'x', a: 1 }] }],
  ['extra key on closed object', { amount: '1.0', tags: [{ a: 1, b: 'x' }], extra: 123 }],
  ['invalid decimal', { amount: '1e', tags: [{ a: 1, b: 'x' }] }],
  ['empty tags minItems', { amount: '1.0', tags: [] }],
  ['too many tags maxItems', { amount: '1.0', tags: [{ a: 1, b: 'a' }, { a: 2, b: 'b' }, { a: 3, b: 'c' }, { a: 4, b: 'd' }] }],
  ['null does not trigger default', { amount: '1.0', active: null, tags: [{ a: 1, b: 'x' }] }],
];

for (const [label, sample] of invalidCases) {
  const res = v.safeParse(TreeNodeSchema, sample);
  if (res.success) {
    throw new Error(`Expected failure for ${label}`);
  }
}
"""

    _run_tsc_and_bun(tmp_path, schema_file, generated, consumer_ts)

    if kind == "zod":
        decimal_app = Vertebra()

        @decimal_app.get("/price")
        def get_price() -> decimal.Decimal:
            return decimal.Decimal("1.25")

        dec_output = ZodGenerator().generate(RouteCollector().collect(decimal_app))
        assert r"z.string().regex(/^[+-]?(?:\d+(?:\.\d+)?|\.\d+)(?:[eE][+-]?\d+)?$/)" in dec_output


@pytest.mark.parametrize(
    "kind",
    [
        pytest.param("zod", id="zod", marks=_REQUIRES_ZOD_RUNTIME),
        pytest.param("valibot", id="valibot", marks=_REQUIRES_VALIBOT_RUNTIME),
    ],
)
def test_recursive_parent_referencing_non_recursive_child_with_defaults_compiles(
    tmp_path: Path,
    kind: str,
) -> None:
    """Recursive Zod 4 and Valibot 1 schemas referencing non-recursive defaulted children pass tsc and parse."""
    generated = _make_generator(kind).emit_schema("RecursiveParent", _recursive_parent_schema())
    if kind == "zod":
        assert "z.ZodType<RecursiveParent, RecursiveParentInput>" in generated
        assert "leaf: z.input<typeof ChildConfigSchema>;" in generated
        assert "leaf: ChildConfig;" in generated
        schema_file = "schemas.zod.ts"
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
    else:
        assert "v.GenericSchema<RecursiveParentInput, RecursiveParent>" in generated
        assert "leaf: v.InferInput<typeof ChildConfigSchema>;" in generated
        assert "leaf: ChildConfig;" in generated
        schema_file = "schemas.valibot.ts"
        consumer_ts = """\
import * as v from 'valibot';
import {
  RecursiveParentSchema,
  type RecursiveParent,
  type RecursiveParentInput,
} from './schemas.valibot.ts';

const input: RecursiveParentInput = {
  name: 'root',
  leaf: { label: 'primary' },
  next: {
    name: 'child',
    leaf: { label: 'secondary', retries: 5 },
  },
};
const parsed: RecursiveParent = v.parse(RecursiveParentSchema, input);
if (parsed.leaf.active !== false || parsed.leaf.retries !== 2) {
  throw new Error('Expected child defaults on root');
}
if (!parsed.next || parsed.next.leaf.active !== false || parsed.next.leaf.retries !== 5) {
  throw new Error('Expected child defaults on recursive descendant');
}
"""

    _run_tsc_and_bun(tmp_path, schema_file, generated, consumer_ts)


@_REQUIRES_VALIBOT_RUNTIME
def test_generated_valibot_typechecks_and_parses_msgspec_payloads(tmp_path: Path) -> None:
    """Generated Valibot schemas pass tsc --strict and parse real msgspec-encoded payloads."""
    app = Vertebra()

    @app.get("/tickets/{ticket_id}")
    def get_ticket(
        ticket_id: Annotated[int, ParameterKwarg(ge=1, le=1000)],
        ratio: Annotated[float, ParameterKwarg(gt=0.0, lt=1.0)] = 0.5,
        code: Annotated[str, ParameterKwarg(pattern=r"^[a-z]+/\d{4}$")] = "eng/2026",
        verbose: bool = False,
    ) -> ValibotTicket:
        raise NotImplementedError

    generated = ValibotGenerator().generate(RouteCollector().collect(app))
    aware_ticket = ValibotTicket(
        id=uuid.UUID("e5815b7a-ef09-4e4f-9342-1475e271d830"),
        opened_at=datetime.datetime(2026, 11, 29, 15, 30, 0, 123456, tzinfo=datetime.UTC),
        due_on=datetime.date(2026, 12, 15),
        reminder_at=datetime.time(9, 15, 30, tzinfo=datetime.UTC),
        sla=datetime.timedelta(days=1, seconds=7384, microseconds=500000),
        status=Status.OPEN,
        priority="high",
        counts={"comments": 3, "watchers": 12},
        audit=AuditMeta(created_by="ada", trace_label="req-1"),
        notes="urgent",
    )
    offset_ticket = ValibotTicket(
        id=uuid.UUID("123e4567-e89b-12d3-a456-426614174000"),
        opened_at=datetime.datetime(2026, 11, 29, 10, 30, 0, tzinfo=datetime.timezone(datetime.timedelta(hours=-5))),
        due_on=datetime.date(2026, 12, 16),
        reminder_at=datetime.time(14, 45, 0, 250000),
        sla=datetime.timedelta(seconds=-30),
        status=Status.CLOSED,
        priority="low",
        counts={"comments": 0},
        audit=AuditMeta(created_by="grace"),
    )
    naive_ticket = ValibotTicket(
        id=uuid.UUID("987e6543-e21b-12d3-a456-426614174000"),
        opened_at=datetime.datetime(2026, 11, 29, 15, 30, 0, 654321),
        due_on=datetime.date(2026, 12, 20),
        reminder_at=datetime.time(8, 0, 0),
        sla=datetime.timedelta(0),
        status=Status.OPEN,
        priority="normal",
        counts={},
        audit=AuditMeta(created_by="linus", trace_label=None),
        notes=None,
    )
    (tmp_path / "payloads.json").write_text(
        encode_json({"aware": aware_ticket, "offset": offset_ticket, "naive": naive_ticket}),
        encoding="utf-8",
    )

    consumer_ts = """\
import * as v from 'valibot';
import {
  ValibotTicketSchema,
  get_tickets_by_ticket_idParams,
  get_tickets_by_ticket_idResponse,
  type ValibotTicket,
} from './schemas.valibot.ts';
import payloads from './payloads.json';

const parsedAware: ValibotTicket = v.parse(get_tickets_by_ticket_idResponse, payloads.aware);
const parsedOffset: ValibotTicket = v.parse(ValibotTicketSchema, payloads.offset);
const parsedNaive: ValibotTicket = v.parse(ValibotTicketSchema, payloads.naive);

if (parsedAware.status !== 'open' || parsedAware.audit.createdBy !== 'ada') {
  throw new Error('Aware payload mismatch');
}
if (parsedOffset.status !== 'closed' || parsedOffset.notes !== null) {
  throw new Error('Offset payload mismatch');
}
if (parsedNaive.priority !== 'normal' || parsedNaive.audit.traceLabel !== null) {
  throw new Error('Naive payload mismatch');
}

const omittedOptional = { ...payloads.naive };
delete (omittedOptional as Record<string, unknown>).notes;
const parsedOmitted: ValibotTicket = v.parse(ValibotTicketSchema, omittedOptional);
if (parsedOmitted.notes !== null) {
  throw new Error('Expected omitted defaulted field to evaluate to null');
}

const minimalParams = v.parse(get_tickets_by_ticket_idParams, { ticket_id: 42 });
if (minimalParams.ticket_id !== 42 || minimalParams.verbose !== false) {
  throw new Error('Defaulted query parameter mismatch');
}
const fullParams = v.parse(get_tickets_by_ticket_idParams, {
  ticket_id: 42,
  ratio: 0.25,
  code: 'ops/2026',
  verbose: true,
});
if (fullParams.verbose !== true || fullParams.ratio !== 0.25 || fullParams.code !== 'ops/2026') {
  throw new Error('Explicit query parameter mismatch');
}

const invalidCases: Array<[string, unknown, v.BaseSchema<unknown, unknown, v.BaseIssue<unknown>>]> = [
  ['invalid uuid', { ...payloads.aware, id: 'not-a-uuid' }, ValibotTicketSchema],
  ['invalid enum', { ...payloads.aware, status: 'pending' }, ValibotTicketSchema],
  ['invalid datetime', { ...payloads.aware, openedAt: '2026-11-29' }, ValibotTicketSchema],
  ['invalid date', { ...payloads.aware, dueOn: '2026-13-40' }, ValibotTicketSchema],
  ['invalid time', { ...payloads.aware, reminderAt: '25:99:99' }, ValibotTicketSchema],
  ['invalid duration', { ...payloads.aware, sla: 'P' }, ValibotTicketSchema],
  ['non-integer record count', { ...payloads.aware, counts: { comments: 1.5 } }, ValibotTicketSchema],
  ['missing required field', { ...payloads.aware, audit: undefined }, ValibotTicketSchema],
  ['exclusive lower bound', { ticket_id: 1, ratio: 0.0 }, get_tickets_by_ticket_idParams],
  ['exclusive upper bound', { ticket_id: 1, ratio: 1.0 }, get_tickets_by_ticket_idParams],
  ['non-integer param', { ticket_id: 1.5 }, get_tickets_by_ticket_idParams],
  ['invalid pattern param', { ticket_id: 1, code: 'ops/abcd' }, get_tickets_by_ticket_idParams],
];

for (const [label, sample, schema] of invalidCases) {
  const result = v.safeParse(schema, sample);
  if (result.success) {
    throw new Error(`Expected validation failure for ${label}`);
  }
}
"""
    _run_tsc_and_bun(tmp_path, "schemas.valibot.ts", generated, consumer_ts, resolve_json=True)


@pytest.mark.parametrize("kind", ["zod", "valibot"], ids=["zod", "valibot"])
def test_validators_share_visible_inputs_and_emit_declared_socket_directions(kind: str) -> None:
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

    output = _make_generator(kind).generate(RouteCollector().collect(app))
    assert "hidden" not in output
    assert "q:" in output
    assert "export const ws_inReceive =" in output
    assert "export const ws_inSend =" not in output
    assert "export const ws_outSend =" in output
    assert "export const ws_outReceive =" not in output


@pytest.mark.parametrize(("kind", "prefix"), [("zod", "z"), ("valibot", "v")], ids=["zod", "valibot"])
def test_validators_detect_self_mutual_and_acyclic_references(kind: str, prefix: str) -> None:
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

    output = _make_generator(kind).generate(routes)
    assert "export type MutualA =" in output
    assert "export type MutualB =" in output
    assert f"{prefix}.lazy(() => MutualBSchema)" in output
    assert f"{prefix}.lazy(() => MutualASchema)" in output
    assert f"{prefix}.lazy(() => LeafSchema)" not in output
    assert "leaf: LeafSchema" in output
