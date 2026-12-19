"""Tests for Valibot v1 generation, tsc strict checking, and runtime msgspec validation."""

import datetime
import enum
import shutil
import subprocess
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Literal

import msgspec
import pytest

from vertebra.build.codegen._ir import ObjectType, PrimitiveType
from vertebra.build.codegen.markers import ParameterKwarg
from vertebra.build.codegen.metadata import RouteCollector
from vertebra.build.codegen.valibot import ValibotGenerator
from vertebra.framework.app import Vertebra
from vertebra.utils.serializers import encode_json

_REPO_ROOT = Path(__file__).resolve().parents[6]
_CLIENT_NODE_MODULES = _REPO_ROOT / "src" / "ts" / "vertebra-client" / "node_modules"
_LOCAL_TSC = _CLIENT_NODE_MODULES / ".bin" / "tsc"
_LOCAL_VALIBOT = _CLIENT_NODE_MODULES / "valibot"


class User(msgspec.Struct):
    """Simple user model."""

    id: int
    name: str


class Status(enum.Enum):
    """String enum rendered as ``v.picklist``."""

    OPEN = "open"
    CLOSED = "closed"


class EmptyPayload(msgspec.Struct):
    """Empty struct ensuring clean ``v.object({})`` output."""


class AuditMeta(msgspec.Struct, rename="camel"):
    """Nested model using camelCase encoding and optional nullable fields."""

    created_by: str
    trace_label: str | None = None


class Ticket(msgspec.Struct, rename="camel"):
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


def test_generated_valibot_uses_encoded_fields_and_initializes_children_first() -> None:
    """Verify Valibot emits child schemas before parents and uses encoded camelCase names."""
    app = Vertebra()

    @app.post("/check")
    def verify(credential: CredentialEnvelope) -> CredentialEnvelope:
        return credential

    routes = RouteCollector().collect(app)
    output = ValibotGenerator().generate(routes)
    assert output.index("const ZCredentialDataSchema") < output.index("const CredentialEnvelopeSchema")
    assert "authResponse: ZCredentialDataSchema" in output
    assert "clientDataJSON: v.string()" in output
    assert "userHandle: v.optional(v.union([v.string(), v.null()]), null)" in output


def test_generate_valibot_named_schemas_and_empty_struct() -> None:
    """Verify Valibot emits named schemas, v.InferOutput aliases, and clean empty objects."""
    app = Vertebra()

    @app.get("/users/{user_id}")
    def get_user(user_id: int) -> User:
        return User(id=user_id, name="Ada")

    @app.get("/empty")
    def get_empty() -> EmptyPayload:
        return EmptyPayload()

    routes = RouteCollector().collect(app)
    output = ValibotGenerator().generate(routes)

    assert "import * as v from 'valibot';" in output
    assert "export const UserSchema = v.object({" in output
    assert "export type User = v.InferOutput<typeof UserSchema>;" in output
    assert "export const EmptyPayloadSchema = v.object({});" in output
    assert "export const get_users_by_user_idParams = v.object({user_id: v.pipe(v.number(), v.integer())});" in output


def test_generate_valibot_for_dataclass_payload() -> None:
    """Verify Valibot emits schemas for dataclass route payloads."""
    app = Vertebra()

    @app.post("/payload")
    def create_payload(payload: Payload) -> Payload:
        return payload

    output = ValibotGenerator().generate(RouteCollector().collect(app))

    assert "PayloadSchema" in output
    assert "value: v.pipe(v.number(), v.integer())" in output
    assert "post_payloadResponse" in output


def test_generate_valibot_v1_formats_picklist_records_constraints_and_optional_params() -> None:
    """Verify Valibot v1 formats, picklist, records, optional params, and flattened pipe constraints."""
    app = Vertebra()

    @app.get("/tickets/{ticket_id}")
    def get_ticket(
        ticket_id: Annotated[int, ParameterKwarg(ge=1, le=1000)],
        threshold: Annotated[float, ParameterKwarg(gt=0.0, lt=1.0)],
        code: Annotated[str, ParameterKwarg(pattern=r"^[a-z]+/\d{4}$")],
        tag: Annotated[str, ParameterKwarg(default="all")] = "all",
        verbose: bool = False,
    ) -> Ticket:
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


@pytest.mark.skipif(
    shutil.which("bun") is None or not _LOCAL_TSC.is_file() or not _LOCAL_VALIBOT.is_dir(),
    reason="Requires bun, local tsc, and installed valibot package in src/ts/vertebra-client/node_modules",
)
def test_generated_valibot_typechecks_and_parses_msgspec_payloads(tmp_path: Path) -> None:
    """Verify generated Valibot schemas pass tsc --strict and parse real msgspec-encoded payloads."""
    app = Vertebra()

    @app.get("/tickets/{ticket_id}")
    def get_ticket(
        ticket_id: Annotated[int, ParameterKwarg(ge=1, le=1000)],
        ratio: Annotated[float, ParameterKwarg(gt=0.0, lt=1.0)] = 0.5,
        code: Annotated[str, ParameterKwarg(pattern=r"^[a-z]+/\d{4}$")] = "eng/2026",
        verbose: bool = False,
    ) -> Ticket:
        raise NotImplementedError

    generated = ValibotGenerator().generate(RouteCollector().collect(app))
    (tmp_path / "schemas.valibot.ts").write_text(generated, encoding="utf-8")
    (tmp_path / "node_modules").symlink_to(_CLIENT_NODE_MODULES, target_is_directory=True)

    aware_ticket = Ticket(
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
    offset_ticket = Ticket(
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
    naive_ticket = Ticket(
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

    payloads_json = encode_json(
        {
            "aware": aware_ticket,
            "offset": offset_ticket,
            "naive": naive_ticket,
        }
    )
    (tmp_path / "payloads.json").write_text(payloads_json, encoding="utf-8")

    consumer_ts = """\
import * as v from 'valibot';
import {
  TicketSchema,
  get_tickets_by_ticket_idParams,
  get_tickets_by_ticket_idResponse,
  type Ticket,
} from './schemas.valibot.ts';
import payloads from './payloads.json';

const parsedAware: Ticket = v.parse(get_tickets_by_ticket_idResponse, payloads.aware);
const parsedOffset: Ticket = v.parse(TicketSchema, payloads.offset);
const parsedNaive: Ticket = v.parse(TicketSchema, payloads.naive);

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
const parsedOmitted: Ticket = v.parse(TicketSchema, omittedOptional);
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
  ['invalid uuid', { ...payloads.aware, id: 'not-a-uuid' }, TicketSchema],
  ['invalid enum', { ...payloads.aware, status: 'pending' }, TicketSchema],
  ['invalid datetime', { ...payloads.aware, openedAt: '2026-11-29' }, TicketSchema],
  ['invalid date', { ...payloads.aware, dueOn: '2026-13-40' }, TicketSchema],
  ['invalid time', { ...payloads.aware, reminderAt: '25:99:99' }, TicketSchema],
  ['invalid duration', { ...payloads.aware, sla: 'P' }, TicketSchema],
  ['non-integer record count', { ...payloads.aware, counts: { comments: 1.5 } }, TicketSchema],
  ['missing required field', { ...payloads.aware, audit: undefined }, TicketSchema],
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
    (tmp_path / "verify.ts").write_text(consumer_ts, encoding="utf-8")

    tsconfig = {
        "compilerOptions": {
            "target": "ES2022",
            "module": "ESNext",
            "moduleResolution": "Bundler",
            "strict": True,
            "noEmit": True,
            "resolveJsonModule": True,
            "allowImportingTsExtensions": True,
            "skipLibCheck": True,
        },
        "include": ["schemas.valibot.ts", "verify.ts"],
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
    assert bun_res.returncode == 0, f"bun runtime validation failed:\n{bun_res.stdout}\n{bun_res.stderr}"


def test_valibot_rejects_invalid_default_before_emission() -> None:
    """Invalid default literals raise ValueError before emitting Valibot code."""
    bad = ObjectType(
        fields={"flag": PrimitiveType("boolean")},
        name="BadValibotDefaults",
        optional_fields={"flag"},
        defaults={"flag": "yes"},
    )
    with pytest.raises(ValueError, match="Invalid default"):
        ValibotGenerator().emit_schema("BadValibotDefaults", bad)


@pytest.mark.skipif(
    shutil.which("bun") is None or not _LOCAL_TSC.is_file() or not _LOCAL_VALIBOT.is_dir(),
    reason="Requires bun, local tsc, and installed valibot package in src/ts/vertebra-client/node_modules",
)
def test_valibot_1_recursive_strict_defaults_decimal_and_unique_items_compile_and_run(tmp_path: Path) -> None:
    """Compile and execute Valibot 1 recursive schema with defaults, strictObject, decimals, and uniqueItems."""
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
    generated = ValibotGenerator().emit_schema("TreeNode", schema)
    assert "v.GenericSchema<TreeNodeInput, TreeNode>" in generated
    assert "v.lazy(() => TreeNodeSchema)" in generated
    assert "v.strictObject(" in generated
    assert "v.optional(v.boolean(), false)" in generated
    assert "v.optional(v.pipe(v.number(), v.integer()), 0)" in generated

    (tmp_path / "schemas.valibot.ts").write_text(generated, encoding="utf-8")
    (tmp_path / "node_modules").symlink_to(_CLIENT_NODE_MODULES, target_is_directory=True)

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
        "include": ["schemas.valibot.ts", "verify.ts"],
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


@pytest.mark.skipif(
    shutil.which("bun") is None or not _LOCAL_TSC.is_file() or not _LOCAL_VALIBOT.is_dir(),
    reason="Requires bun, local tsc, and installed valibot package in src/ts/vertebra-client/node_modules",
)
def test_valibot_1_recursive_parent_referencing_non_recursive_child_with_defaults_compiles(tmp_path: Path) -> None:
    """Recursive Valibot 1 schema referencing a non-recursive child with defaults passes tsc --strict and parses."""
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
    generated = ValibotGenerator().emit_schema("RecursiveParent", schema)
    assert "v.GenericSchema<RecursiveParentInput, RecursiveParent>" in generated
    assert "leaf: v.InferInput<typeof ChildConfigSchema>;" in generated
    assert "leaf: ChildConfig;" in generated

    (tmp_path / "schemas.valibot.ts").write_text(generated, encoding="utf-8")
    (tmp_path / "node_modules").symlink_to(_CLIENT_NODE_MODULES, target_is_directory=True)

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
        "include": ["schemas.valibot.ts", "verify.ts"],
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
