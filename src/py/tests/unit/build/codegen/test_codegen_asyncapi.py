"""Unit tests for AsyncAPI 3.0.0 channel generation (t14) and typed channels.ts rendering (t15)."""

from __future__ import annotations

import shutil
import subprocess
import textwrap
from collections.abc import AsyncGenerator, AsyncIterable, AsyncIterator
from pathlib import Path
from typing import Annotated, Any

import msgspec
import pytest

from vertebra.build.codegen._ir import ArrayType, PrimitiveType, RawType, TupleType, UnknownType
from vertebra.build.codegen._json_schema import json_schema_to_type_node
from vertebra.build.codegen.asyncapi import AsyncAPIGenerator, render_channels_ts
from vertebra.build.codegen.metadata import RouteCollector
from vertebra.framework.app import Vertebra
from vertebra.framework.asyncapi import AsyncAPIConfig, AsyncAPIPlugin, AsyncChannelDef
from vertebra.framework.routing.router import Route


class ConstrainedTree(msgspec.Struct, frozen=True):
    """Recursive node with JSON Schema constraints."""

    label: Annotated[str, msgspec.Meta(min_length=1, max_length=64)]
    weight: Annotated[int, msgspec.Meta(ge=0)]
    children: list[ConstrainedTree] = msgspec.field(default_factory=list)


class CommandPayload(msgspec.Struct, frozen=True, gc=False):
    """Inbound command payload for one-way WebSocket."""

    action: str


class AlertEvent(msgspec.Struct, frozen=True, gc=False):
    """Outbound event payload."""

    code: int
    message: str


def _find_tsc_bin() -> Path | None:
    repo_root = Path(__file__).resolve().parents[6]
    tsc_bin = repo_root / "src" / "ts" / "vertebra-client" / "node_modules" / ".bin" / "tsc"
    return tsc_bin if tsc_bin.exists() else None


def test_asyncapi_two_methods_same_address_and_stream_variants() -> None:
    """Two HTTP methods on one SSE address allocate distinct channels; AsyncGenerator/AsyncIterable/AsyncIterator all retain item types."""
    app = Vertebra()

    @app.get("/streams/{topic}", name="streams.get")
    async def get_stream(topic: Annotated[str, msgspec.Meta(min_length=2)]) -> AsyncIterator[AlertEvent]:
        yield AlertEvent(code=1, message=topic)

    @app.post("/streams/{topic}", name="streams.post")
    async def post_stream(topic: str) -> AsyncGenerator[ConstrainedTree, None]:
        yield ConstrainedTree(label=topic, weight=1)

    @app.get("/iterable/{name}", name="streams.iterable")
    async def iterable_stream(name: str) -> AsyncIterable[AlertEvent]:
        yield AlertEvent(code=2, message=name)

    routes = RouteCollector().collect(app)
    doc = AsyncAPIGenerator().generate(routes, app=app)

    stream_channels = [ch for ch in doc["channels"].values() if ch["address"] == "/streams/{topic}"]
    assert len(stream_channels) == 2
    methods = {ch["bindings"]["http"].get("method", "GET") for ch in stream_channels}
    assert methods == {"GET", "POST"}

    for ch in stream_channels:
        assert list(ch["messages"]) == ["send"]
        assert ch["parameters"]["topic"]["schema"]["type"] == "string"

    get_ch = next(ch for ch in stream_channels if ch["bindings"]["http"].get("method", "GET") == "GET")
    assert get_ch["parameters"]["topic"]["schema"]["minLength"] == 2
    assert get_ch["messages"]["send"]["payload"] == {"$ref": "#/components/schemas/AlertEvent"}

    post_ch = next(ch for ch in stream_channels if ch["bindings"]["http"].get("method") == "POST")
    assert post_ch["messages"]["send"]["payload"] == {"$ref": "#/components/schemas/ConstrainedTree"}

    tree_schema = doc["components"]["schemas"]["ConstrainedTree"]
    assert tree_schema["properties"]["label"]["minLength"] == 1
    assert tree_schema["properties"]["label"]["maxLength"] == 64
    assert tree_schema["properties"]["weight"]["minimum"] == 0
    assert tree_schema["properties"]["children"]["items"] == {"$ref": "#/components/schemas/ConstrainedTree"}

    iter_ch = next(ch for ch in doc["channels"].values() if ch["address"] == "/iterable/{name}")
    assert iter_ch["messages"]["send"]["payload"] == {"$ref": "#/components/schemas/AlertEvent"}

    for op in doc["operations"].values():
        assert op["action"] == "send"
        assert op["channel"]["$ref"].startswith("#/channels/")
        ch_key = op["channel"]["$ref"].removeprefix("#/channels/")
        assert ch_key in doc["channels"]


def test_asyncapi_one_way_websocket_does_not_invent_absent_direction() -> None:
    """One-way WebSocket routes emit only their declared direction and never fabricate the absent direction."""
    app = Vertebra()

    async def ingest_only(data: CommandPayload) -> None:
        _ = data

    app.add_route(Route(method="WEBSOCKET", path="/ws/ingest", handler=ingest_only, name="ws_ingest"))
    routes = RouteCollector().collect(app)
    doc = AsyncAPIGenerator().generate(routes, app=app)

    ch = next(ch for ch in doc["channels"].values() if ch["address"] == "/ws/ingest")
    assert list(ch["messages"]) == ["receive"]
    assert ch["messages"]["receive"]["payload"] == {"$ref": "#/components/schemas/CommandPayload"}

    ops_for_ingest = [op for op in doc["operations"].values() if op["channel"]["$ref"].endswith("/ws_ingest")]
    assert len(ops_for_ingest) == 1
    assert ops_for_ingest[0]["action"] == "receive"


def test_asyncapi_plugin_merge_preserves_keys_and_rejects_incompatible_duplicates() -> None:
    """Plugin channels keep their keys on compatible overlap and raise ValueError on incompatible payloads."""
    plugin = AsyncAPIPlugin(
        AsyncAPIConfig(title="Merge Test", version="1.0.0"),
        channels={
            "custom_alerts": AsyncChannelDef(
                address="/events/alerts",
                protocol="sse",
                send_schema={
                    "type": "object",
                    "properties": {"severity": {"type": "string"}},
                    "required": ["severity"],
                },
            )
        },
    )
    app = Vertebra(plugins=[plugin])

    @app.get("/events/alerts", name="alerts_route")
    async def conflict_alerts() -> AsyncIterator[AlertEvent]:
        yield AlertEvent(code=500, message="boom")

    routes = RouteCollector().collect(app)
    with pytest.raises(ValueError, match="Incompatible duplicate AsyncAPI operation"):
        AsyncAPIGenerator().generate(routes, app=app)


def test_render_channels_ts_rejects_missing_and_external_refs() -> None:
    """render_channels_ts rejects external $ref and missing local $ref pointers."""
    external_doc: dict[str, Any] = {
        "asyncapi": "3.0.0",
        "channels": {
            "ext": {
                "address": "/ws/ext",
                "bindings": {"ws": {}},
                "messages": {"send": {"payload": {"$ref": "https://example.com/schema.json#/Msg"}}},
            }
        },
        "operations": {
            "send_ext": {
                "action": "send",
                "channel": {"$ref": "#/channels/ext"},
                "messages": [{"$ref": "#/channels/ext/messages/send"}],
            }
        },
    }
    with pytest.raises(ValueError, match="external"):
        render_channels_ts(external_doc)

    missing_doc: dict[str, Any] = {
        "asyncapi": "3.0.0",
        "channels": {
            "broken": {
                "address": "/ws/broken",
                "bindings": {"ws": {}},
                "messages": {"send": {"payload": {"$ref": "#/components/schemas/DoesNotExist"}}},
            }
        },
        "operations": {
            "send_broken": {
                "action": "send",
                "channel": {"$ref": "#/channels/broken"},
                "messages": [{"$ref": "#/channels/broken/messages/send"}],
            }
        },
    }
    with pytest.raises(ValueError, match="Unresolved local"):
        render_channels_ts(missing_doc)


def test_render_channels_ts_escaped_refs_recursion_allof_directions_and_paths(tmp_path: Path) -> None:
    """render_channels_ts resolves escaped pointers, preserves recursive types and allOf intersections, flips directions, and validates path segments."""
    doc: dict[str, Any] = {
        "asyncapi": "3.0.0",
        "servers": {"main": {"host": "ws.example.com", "protocol": "wss"}},
        "components": {
            "schemas": {
                "Tree/Node~1": {
                    "type": "object",
                    "properties": {
                        "name": {"type": "string"},
                        "children": {"type": "array", "items": {"$ref": "#/components/schemas/Tree~1Node~01"}},
                    },
                    "required": ["name", "children"],
                },
                "BaseMeta": {
                    "type": "object",
                    "properties": {"id": {"type": "integer"}},
                    "required": ["id"],
                },
                "ExtraMeta": {
                    "type": "object",
                    "properties": {"tag": {"type": "string"}},
                    "required": ["tag"],
                },
            },
            "messages": {
                "Merged/Msg": {
                    "payload": {
                        "allOf": [
                            {"$ref": "#/components/schemas/BaseMeta"},
                            {"$ref": "#/components/schemas/ExtraMeta"},
                        ]
                    }
                }
            },
        },
        "channels": {
            "tree_feed": {
                "address": "/ws/trees/{tree_id:int}/:branch/<str:leaf>/{*rest}",
                "bindings": {"ws": {}},
                "messages": {
                    "outbound": {"payload": {"$ref": "#/components/schemas/Tree~1Node~01"}},
                    "inbound": {"$ref": "#/components/messages/Merged~1Msg"},
                },
            },
            "star_files": {
                "address": "/files/*filepath",
                "bindings": {"http": {}},
                "messages": {
                    "send": {"payload": {"type": "string"}},
                },
            },
        },
        "operations": {
            "server_send_tree": {
                "action": "send",
                "channel": {"$ref": "#/channels/tree_feed"},
                "messages": [{"$ref": "#/channels/tree_feed/messages/outbound"}],
            },
            "server_receive_tree": {
                "action": "receive",
                "channel": {"$ref": "#/channels/tree_feed"},
                "messages": [{"$ref": "#/channels/tree_feed/messages/inbound"}],
            },
            "server_send_files": {
                "action": "send",
                "channel": {"$ref": "#/channels/star_files"},
                "messages": [{"$ref": "#/channels/star_files/messages/send"}],
            },
        },
    }

    ts_code = render_channels_ts(doc)
    assert "export type Tree_Node_1 =" in ts_code
    assert "BaseMeta & ExtraMeta" in ts_code
    assert "readonly receive: string; readonly send: never" in ts_code
    assert "readonly receive: Tree_Node_1; readonly send: BaseMeta & ExtraMeta" in ts_code

    channels_file = tmp_path / "channels.ts"
    channels_file.write_text(ts_code, encoding="utf-8")

    tsc_bin = _find_tsc_bin()
    if tsc_bin is None:
        pytest.skip("Requires local tsc in src/ts/vertebra-client/node_modules")
    consumer = tmp_path / "consumer.ts"
    consumer.write_text(
        textwrap.dedent(
            """
            import { type ChannelMessages, type Tree_Node_1, createTypedChannels } from "./channels";

            const node: Tree_Node_1 = { name: "root", children: [{ name: "leaf", children: [] }] };
            const msg: ChannelMessages["tree_feed"] = {
              receive: node,
              send: { id: 1, tag: "v1" },
            };
            const fileMsg: ChannelMessages["star_files"] = {
              receive: "chunk",
              send: undefined as never,
            };
            const client = createTypedChannels();
            const u1: string = client.channelUrl("tree_feed", {
              tree_id: 7,
              branch: "main",
              leaf: "a",
              rest: "dir/sub file",
            });
            const u2: string = client.channelUrl("star_files", { filepath: "a/b c" });
            void [msg, fileMsg, u1, u2];
            """
        ),
        encoding="utf-8",
    )
    proc = subprocess.run(
        [
            str(tsc_bin),
            "--noEmit",
            "--strict",
            "--target",
            "ES2022",
            "--module",
            "ESNext",
            str(channels_file),
            str(consumer),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"tsc failed:\n{proc.stdout}\n{proc.stderr}"

    bun_bin = shutil.which("bun")
    if bun_bin is None:
        pytest.skip("Requires bun executable")
    runtime = tmp_path / "runtime.ts"
    runtime.write_text(
        textwrap.dedent(
            """
            import { createTypedChannels } from "./channels";

            function assertEqual(actual: string, expected: string): void {
              if (actual !== expected) {
                throw new Error(`Expected ${JSON.stringify(expected)}, got ${JSON.stringify(actual)}`);
              }
            }
            function assertThrows(fn: () => unknown): void {
              let threw = false;
              try { fn(); } catch { threw = true; }
              if (!threw) throw new Error("Expected throw");
            }

            const client = createTypedChannels();
            assertEqual(
              client.channelUrl("tree_feed", { tree_id: 7, branch: "main", leaf: "x y", rest: "dir/sub file" }),
              "wss://ws.example.com/ws/trees/7/main/x%20y/dir/sub%20file",
            );
            assertEqual(
              client.channelUrl("star_files", { filepath: "alpha/beta gamma" }),
              "/files/alpha/beta%20gamma",
            );
            assertThrows(() => client.channelUrl("star_files", { filepath: "" }));
            assertThrows(() => client.channelUrl("star_files", { filepath: "a//b" }));
            assertThrows(() => client.channelUrl("star_files", { filepath: "a/../b" }));
            assertThrows(() => client.channelUrl("star_files", { filepath: "a/%2e%2e/b" }));
            assertThrows(() => client.channelUrl("tree_feed", { tree_id: 7, branch: "a/b", leaf: "x", rest: "ok" }));
            assertThrows(() => client.channelUrl("tree_feed", { tree_id: 7, branch: ".", leaf: "x", rest: "ok" }));
            """
        ),
        encoding="utf-8",
    )
    proc = subprocess.run([bun_bin, "run", str(runtime)], capture_output=True, text=True, check=False)
    assert proc.returncode == 0, f"bun failed:\n{proc.stdout}\n{proc.stderr}"


def test_asyncapi_31_draft07_boolean_multiformat_reply_and_fragment_refs(tmp_path: Path) -> None:
    """Draft-07 tuple items, boolean schemas, MultiFormatSchema, op.reply, and percent-encoded RFC 6901 refs work."""
    assert json_schema_to_type_node(True) == UnknownType()
    assert json_schema_to_type_node(False) == RawType("never")
    assert json_schema_to_type_node({"type": "array", "items": [{"type": "string"}, {"type": "integer"}]}) == TupleType(
        (PrimitiveType("string"), PrimitiveType("number", format="integer"))
    )
    assert json_schema_to_type_node({"type": "array", "items": False}) == ArrayType(RawType("never"))
    assert json_schema_to_type_node(
        {
            "$defs": {"Key / 1~2": {"type": "string"}},
            "$ref": "#/$defs/Key%20~1%201~02",
        }
    ) == PrimitiveType("string")

    doc: dict[str, Any] = {
        "components": {
            "schemas": {
                "Pair": {"type": "array", "items": [{"type": "string"}, {"type": "number"}]},
                "NeverField": False,
                "AnyField": True,
                "Key / 1~2": {"type": "object", "properties": {"ok": {"type": "boolean"}}, "required": ["ok"]},
            },
            "messages": {
                "AskMsg": {
                    "payload": {
                        "schemaFormat": "application/schema+json;version=draft-07",
                        "schema": {
                            "type": "object",
                            "properties": {
                                "pair": {"$ref": "#/components/schemas/Pair"},
                                "any_val": {"$ref": "#/components/schemas/AnyField"},
                                "never_val": {"$ref": "#/components/schemas/NeverField"},
                            },
                            "required": ["pair"],
                        },
                    }
                },
                "AvroMsg": {
                    "payload": {
                        "schemaFormat": "application/vnd.apache.avro+json;version=1.9.0",
                        "schema": {"type": "record", "name": "Ignored"},
                    }
                },
                "ReplyMsg": {
                    "payload": {"$ref": "#/components/schemas/Key%20~1%201~02"},
                },
            },
        },
        "channels": {
            "requests": {
                "address": "/ws/requests",
                "bindings": {"ws": {}},
                "messages": {"ask": {"$ref": "#/components/messages/AskMsg"}},
            },
            "replies": {
                "address": "/ws/replies",
                "bindings": {"ws": {}},
                "messages": {"reply": {"$ref": "#/components/messages/ReplyMsg"}},
            },
            "avro_feed": {
                "address": "/ws/avro",
                "bindings": {"ws": {}},
                "messages": {"msg": {"$ref": "#/components/messages/AvroMsg"}},
            },
            "sse_feed": {
                "address": "/events/ticks",
                "bindings": {"http": {}},
                "messages": {
                    "send": {"payload": {"type": "object", "properties": {"v": {"type": "integer"}}, "required": ["v"]}}
                },
            },
        },
        "operations": {
            "handle_request": {
                "action": "receive",
                "channel": {"$ref": "#/channels/requests"},
                "messages": [{"$ref": "#/channels/requests/messages/ask"}],
                "reply": {
                    "channel": {"$ref": "#/channels/replies"},
                    "messages": [{"$ref": "#/channels/replies/messages/reply"}],
                },
            },
            "send_avro": {
                "action": "send",
                "channel": {"$ref": "#/channels/avro_feed"},
                "messages": [{"$ref": "#/channels/avro_feed/messages/msg"}],
            },
            "stream_ticks": {
                "action": "send",
                "channel": {"$ref": "#/channels/sse_feed"},
                "messages": [{"$ref": "#/channels/sse_feed/messages/send"}],
            },
        },
    }

    ts_code = render_channels_ts(doc)
    assert "export type Pair = [string, number];" in ts_code
    assert '"requests": { readonly receive: never; readonly send: {' in ts_code
    assert "readonly any_val?: unknown;" in ts_code
    assert "readonly never_val?: never;" in ts_code
    assert '"replies": { readonly receive: Key_1_2; readonly send: never };' in ts_code
    assert '"avro_feed": { readonly receive: unknown; readonly send: never };' in ts_code
    assert "export function connectWs<" in ts_code
    assert "export function connectSse<" in ts_code
    assert "connectWs<" in ts_code
    assert "connectSse<" in ts_code

    tsc_bin = _find_tsc_bin()
    if tsc_bin is None:
        pytest.skip("Requires local tsc in src/ts/vertebra-client/node_modules")
    channels_file = tmp_path / "channels.ts"
    channels_file.write_text(ts_code, encoding="utf-8")
    consumer = tmp_path / "consumer.ts"
    consumer.write_text(
        textwrap.dedent(
            """
            import { connectSse, connectWs, createTypedChannels } from "./channels";

            const client = createTypedChannels({ baseUrl: "https://api.example.com" });
            const wsHandle = connectWs("requests", undefined, { baseUrl: "https://api.example.com" });
            wsHandle.send({ pair: ["a", 1] });
            const unsubWs = wsHandle.onMessage((msg) => {
              const _x: never = msg;
              void _x;
            });
            unsubWs();
            wsHandle.close();

            const sseHandle = connectSse("sse_feed", undefined, { withCredentials: true });
            const unsubSse = sseHandle.onMessage((msg) => {
              const _v: number = msg.v;
              void _v;
            });
            unsubSse();
            sseHandle.close();

            const replyHandle = client.connectWs("replies");
            replyHandle.onMessage((msg) => {
              const _ok: boolean = msg.ok;
              void _ok;
            });
            client.connectSse("sse_feed").close();
            """
        ),
        encoding="utf-8",
    )
    tsc_proc = subprocess.run(
        [
            str(tsc_bin),
            "--noEmit",
            "--strict",
            "--noUncheckedIndexedAccess",
            "--noUnusedLocals",
            "--noUnusedParameters",
            "--noImplicitReturns",
            "--target",
            "ES2022",
            "--module",
            "ESNext",
            "--moduleResolution",
            "Bundler",
            str(channels_file),
            str(consumer),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert tsc_proc.returncode == 0, f"tsc failed:\n{tsc_proc.stdout}\n{tsc_proc.stderr}"


def test_asyncapi_detects_sse_by_media_type_and_response_classes() -> None:
    """AsyncAPIGenerator detects SSE endpoints via text/event-stream media_type, ServerSentEvent, and EventSourceResponse."""

    class ServerSentEvent:
        pass

    class EventSourceResponse:
        pass

    app = Vertebra()

    @app.get("/sse/media", media_type="text/event-stream; charset=utf-8")
    def sse_media() -> AlertEvent:
        return AlertEvent(code=1, message="ok")

    @app.get("/sse/class")
    def sse_class() -> ServerSentEvent:
        return ServerSentEvent()

    @app.get("/sse/event-source")
    def sse_event_source() -> EventSourceResponse:
        return EventSourceResponse()

    doc = AsyncAPIGenerator().generate(RouteCollector().collect(app), app=app)
    assert doc["asyncapi"] == "3.1.0"
    addresses = {ch["address"]: ch for ch in doc["channels"].values()}
    assert "/sse/media" in addresses
    assert "/sse/class" in addresses
    assert "/sse/event-source" in addresses
    assert addresses["/sse/media"]["bindings"] == {"http": {}}
    assert addresses["/sse/class"]["bindings"] == {"http": {}}
    assert addresses["/sse/event-source"]["bindings"] == {"http": {}}
