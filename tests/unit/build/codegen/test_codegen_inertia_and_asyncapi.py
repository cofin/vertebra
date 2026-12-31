"""Unit tests for Inertia TypeGen and AsyncAPI 3.0 normalization / channels.ts codegen."""

import shutil
import subprocess
import textwrap
from collections.abc import AsyncIterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import msgspec
import pytest

from vertebra.build.codegen.asyncapi import (
    AsyncAPIGenerator,
    extract_ws_server_url,
    normalize_asyncapi_document,
    render_channels_ts,
)
from vertebra.build.codegen.inertia import (
    InertiaPageMetadata,
    extract_inertia_pages,
    generate_inertia_pages_json,
    render_inertia_dts,
    render_page_props_ts,
)
from vertebra.build.codegen.metadata import RouteCollector
from vertebra.framework.app import Vertebra
from vertebra.framework.asyncapi import (
    AsyncAPIConfig,
    AsyncAPIPlugin,
    AsyncChannelDef,
    AsyncServerDef,
)
from vertebra.framework.frontend.inertia import InertiaConfig, InertiaPlugin, InertiaResponse, InertiaTypeGenConfig
from vertebra.framework.routing.router import Route
from vertebra.utils.serializers import decode_json


class DashboardProps(msgspec.Struct, frozen=True, gc=False):
    """Dashboard page props."""

    title: str
    active_users: int
    banner: str | None = None


class ChatInbound(msgspec.Struct, frozen=True, gc=False):
    """Inbound WebSocket chat message."""

    text: str
    reply_to: int | None = None


class ChatOutbound(msgspec.Struct, frozen=True, gc=False):
    """Outbound WebSocket chat message."""

    id: int
    author: str
    text: str


class LiveTick(msgspec.Struct, frozen=True, gc=False):
    """SSE live tick event payload."""

    symbol: str
    price: float


def _find_tsc_bin() -> Path | None:
    repo_root = Path(__file__).resolve().parents[6]
    tsc_bin = repo_root / "src" / "ts" / "vertebra-client" / "node_modules" / ".bin" / "tsc"
    return tsc_bin if tsc_bin.exists() else None


def test_extract_inertia_pages_precedence_filtering_and_fallback() -> None:
    """extract_inertia_pages discovers component/page opt, prefers GET, skips type_gen=False, and wraps scalars."""
    app = Vertebra()

    @app.post("/dashboard", name="dashboard.submit", opt={"component": "Dashboard"})
    def submit_dashboard() -> dict[str, str]:
        return {"status": "saved"}

    @app.get("/dashboard", name="dashboard.index", opt={"component": "Dashboard"})
    def show_dashboard() -> DashboardProps:
        return DashboardProps(title="Overview", active_users=12)

    @app.get("/items", name="items.index", opt={"page": "Items/List"})
    def list_items() -> list[str]:
        return ["a", "b"]

    @app.get("/raw", name="raw.page", opt={"component": "RawPage"})
    def raw_page() -> InertiaResponse:
        return InertiaResponse(component="RawPage", props={})

    @app.get("/empty", name="empty.page", opt={"component": "EmptyPage"})
    def empty_page() -> None:
        return None

    @app.get("/ignored", name="ignored.page", opt={"component": "Ignored", "type_gen": False})
    def ignored_page() -> str:
        return "skip"

    pages = extract_inertia_pages(app)
    by_component: dict[str, InertiaPageMetadata] = {}
    for page in pages:
        by_component.setdefault(page.component, page)

    assert list(by_component) == ["Dashboard", "EmptyPage", "Items/List", "RawPage"]
    assert by_component["Dashboard"].handler_name == "show_dashboard"
    assert by_component["Dashboard"].route_path == "/dashboard"
    assert by_component["Dashboard"].wrap_with_content is False
    assert "readonly title: string;" in by_component["Dashboard"].props_type
    assert "readonly active_users: number;" in by_component["Dashboard"].props_type
    assert "readonly banner?: string | null;" in by_component["Dashboard"].props_type

    assert by_component["Items/List"].wrap_with_content is True
    assert by_component["Items/List"].props_type == "string[]"

    assert by_component["RawPage"].wrap_with_content is False
    assert by_component["RawPage"].props_type == "Record<string, unknown>"

    assert by_component["EmptyPage"].wrap_with_content is False
    assert by_component["EmptyPage"].props_type == "Record<string, never>"

    any_pages = extract_inertia_pages(app, fallback_type="any", only_routes=("raw.*",))
    assert len(any_pages) == 1
    assert any_pages[0].component == "RawPage"
    assert any_pages[0].props_type == "Record<string, any>"

    filtered = extract_inertia_pages(app, exclude_routes=("*Empty*", "/raw"))
    assert list(dict.fromkeys(p.component for p in filtered)) == ["Dashboard", "Items/List"]


def test_generate_inertia_pages_json_resolves_plugin_shared_props() -> None:
    """generate_inertia_pages_json resolves shared_page_prop_types, extra_session_page_props, and static_props."""
    plugin = InertiaPlugin(
        InertiaConfig(
            enabled=True,
            static_props={"appName": "Vertebra", "features": ["ssr", "hmr"], "meta": {"version": 3}},
            extra_session_page_props=("timezone", "locale"),
            shared_page_prop_types={"locale": str, "orgName": str | None},
            type_gen=InertiaTypeGenConfig(include_default_auth=False, include_default_flash=True),
        )
    )
    app = Vertebra(plugins=[plugin])

    @app.get("/z-page", opt={"component": "Zeta"})
    def zeta() -> DashboardProps:
        return DashboardProps(title="Z", active_users=1)

    @app.get("/a-page", opt={"page": "Alpha"})
    def alpha() -> list[int]:
        return [1, 2]

    payload = generate_inertia_pages_json(app)
    assert list(payload["pages"]) == ["Alpha", "Zeta"]
    assert payload["pages"]["Alpha"]["wrapWithContent"] is True
    assert payload["pages"]["Zeta"]["wrapWithContent"] is False

    shared = payload["sharedProps"]
    assert list(shared) == ["appName", "features", "locale", "meta", "orgName", "timezone"]
    assert shared["appName"] == {"optional": False, "type": "string"}
    assert shared["features"] == {"optional": False, "type": "string[]"}
    assert shared["meta"] == {"optional": False, "type": "{ readonly version: number; }"}
    assert shared["timezone"] == {"optional": True, "type": "unknown"}
    assert shared["locale"] == {"optional": False, "type": "string"}
    assert shared["orgName"] == {"optional": True, "type": "string | null"}


def test_normalize_asyncapi_document_keys_refs_and_bindings() -> None:
    """normalize_asyncapi_document sorts keys deterministically, rewrites RFC 6901 refs, and normalizes bindings."""
    raw_doc: dict[str, Any] = {
        "asyncapi": "3.0.0",
        "info": {"title": "Realtime", "version": "1.0.0"},
        "channels": {
            "/ws/rooms/{room_id}": {
                "address": "/ws/rooms/{room_id}",
                "bindings": {"websockets": {"method": "GET"}},
                "messages": {
                    "send": {"payload": {"type": "string"}},
                    "receive": {"payload": {"type": "number"}},
                },
            },
            "events~v1": {
                "address": "/events",
                "protocol": "sse",
                "bindings": {"sse": {}},
                "messages": {"send": {"payload": {"type": "object"}}},
            },
            "ws_rooms_by_room_id": {
                "address": "/ws/rooms/{room_id}/alt",
                "bindings": {"wss": {}},
                "messages": {"default": {"payload": {"type": "boolean"}}},
            },
        },
        "operations": {
            "sendRoom": {
                "action": "send",
                "channel": {"$ref": "#/channels/~1ws~1rooms~1{room_id}"},
                "messages": [{"$ref": "#/channels/~1ws~1rooms~1{room_id}/messages/send"}],
                "reply": {
                    "channel": {"$ref": "#/channels/~1ws~1rooms~1{room_id}"},
                    "messages": [{"$ref": "#/channels/~1ws~1rooms~1{room_id}/messages/receive"}],
                },
            },
            "streamEvents": {
                "action": "send",
                "channel": {"$ref": "#/channels/events~0v1"},
                "messages": [{"$ref": "#/channels/events~0v1/messages/send"}],
            },
            "unescapedLegacy": {
                "action": "receive",
                "channel": {"$ref": "#/channels//ws/rooms/{room_id}"},
                "messages": [{"$ref": "#/channels//ws/rooms/{room_id}/messages/receive"}],
            },
        },
    }

    normalized = normalize_asyncapi_document(raw_doc)
    assert list(normalized["channels"]) == ["events_v1", "ws_rooms_by_room_id", "ws_rooms_by_room_id_2"]
    assert normalized["channels"]["ws_rooms_by_room_id"]["bindings"] == {"ws": {"method": "GET"}}
    assert normalized["channels"]["ws_rooms_by_room_id_2"]["bindings"] == {"ws": {}}
    assert normalized["channels"]["events_v1"]["bindings"] == {"http": {}}

    ops = normalized["operations"]
    assert list(ops) == ["sendRoom", "streamEvents", "unescapedLegacy"]
    assert ops["sendRoom"]["channel"]["$ref"] == "#/channels/ws_rooms_by_room_id"
    assert ops["sendRoom"]["messages"][0]["$ref"] == "#/channels/ws_rooms_by_room_id/messages/send"
    assert ops["sendRoom"]["reply"]["channel"]["$ref"] == "#/channels/ws_rooms_by_room_id"
    assert ops["sendRoom"]["reply"]["messages"][0]["$ref"] == "#/channels/ws_rooms_by_room_id/messages/receive"
    assert ops["streamEvents"]["channel"]["$ref"] == "#/channels/events_v1"
    assert ops["streamEvents"]["messages"][0]["$ref"] == "#/channels/events_v1/messages/send"
    assert ops["unescapedLegacy"]["channel"]["$ref"] == "#/channels/ws_rooms_by_room_id"
    assert ops["unescapedLegacy"]["messages"][0]["$ref"] == "#/channels/ws_rooms_by_room_id/messages/receive"

    assert "/ws/rooms/{room_id}" in raw_doc["channels"]


def test_extract_ws_server_url_variants() -> None:
    """extract_ws_server_url prefers ws/wss servers, upgrades http/https fallbacks, and handles empty schemas."""
    assert extract_ws_server_url(None) == ""
    assert extract_ws_server_url({}) == ""
    assert (
        extract_ws_server_url(
            {
                "servers": {
                    "api": {"host": "api.example.com", "protocol": "https"},
                    "realtime": {"host": "ws.example.com:8443", "protocol": "wss", "pathname": "/live/"},
                }
            }
        )
        == "wss://ws.example.com:8443/live"
    )
    assert (
        extract_ws_server_url(
            {
                "servers": {
                    "web": {"host": "https://app.example.com/", "protocol": "https", "pathname": "socket"},
                }
            }
        )
        == "wss://app.example.com/socket"
    )
    assert (
        extract_ws_server_url(
            {
                "servers": {
                    "local": {"host": "localhost:8000", "protocol": "ws"},
                }
            }
        )
        == "ws://localhost:8000"
    )


def test_asyncapi_generator_merges_plugin_and_realtime_routes() -> None:
    """AsyncAPIGenerator merges AsyncAPIPlugin channels with collected WebSocket and SSE routes."""
    plugin = AsyncAPIPlugin(
        AsyncAPIConfig(title="Realtime Hub", version="3.1.0"),
        servers={"dev": AsyncServerDef(host="localhost:8000", protocol="ws")},
        channels={
            "alerts": AsyncChannelDef(
                address="/ws/alerts",
                protocol="ws",
                description="System alerts",
                send_schema={"type": "object", "properties": {"level": {"type": "string"}}, "required": ["level"]},
            )
        },
    )
    app = Vertebra(plugins=[plugin])

    async def chat_room(room_id: int, data: ChatInbound) -> ChatOutbound:
        return ChatOutbound(id=room_id, author="bot", text=data.text)

    @app.get("/events/{topic}", name="events.stream")
    async def stream_ticks(topic: str) -> AsyncIterator[LiveTick]:
        yield LiveTick(symbol=topic, price=1.0)

    app.add_route(Route(method="WEBSOCKET", path="/ws/rooms/{room_id:int}", handler=chat_room, name="chat_room"))

    routes = RouteCollector().collect(app)
    gen = AsyncAPIGenerator()
    doc = gen.generate(routes, app=app)
    parsed_json = decode_json(gen.generate_json(routes, app=app))
    assert parsed_json == doc

    assert doc["info"] == {"title": "Realtime Hub", "version": "3.1.0"}
    assert "alerts" in doc["channels"]
    assert "events_stream" in doc["channels"] or any(
        ch.get("address") == "/events/{topic}" for ch in doc["channels"].values()
    )
    assert any(ch.get("address") == "/ws/rooms/{room_id}" for ch in doc["channels"].values())

    sse_channel = next(ch for ch in doc["channels"].values() if ch["address"] == "/events/{topic}")
    assert sse_channel["bindings"] == {"http": {}}
    sse_payload = sse_channel["messages"]["send"]["payload"]
    if "$ref" in sse_payload:
        ref_name = sse_payload["$ref"].removeprefix("#/components/schemas/")
        assert "symbol" in doc["components"]["schemas"][ref_name]["properties"]
    else:
        assert "symbol" in sse_payload["properties"]


def test_generated_inertia_and_channels_ts_pass_strict_tsc_and_runtime(tmp_path: Path) -> None:
    """Generated populated and empty page-props.ts, inertia.d.ts, and channels.ts pass strict tsc and bun checks."""
    tsc_bin = _find_tsc_bin()
    if tsc_bin is None:
        pytest.skip("TypeScript compiler binary not installed in src/ts/vertebra-client/node_modules/.bin/tsc")

    pages = [
        InertiaPageMetadata(
            component="Dashboard",
            route_path="/dashboard",
            props_type="{ readonly title: string; readonly count: number; }",
            handler_name="show_dashboard",
            wrap_with_content=False,
        ),
        InertiaPageMetadata(
            component="Items/List",
            route_path="/items",
            props_type="string[]",
            handler_name="list_items",
            wrap_with_content=True,
        ),
    ]
    populated_page_props = render_page_props_ts(
        pages,
        shared_props={"locale": ("string", False), "tenant": ("string | null", True)},
        include_default_auth=True,
        include_default_flash=True,
    )
    empty_page_props = render_page_props_ts([], include_default_auth=False, include_default_flash=False)
    inertia_dts = render_inertia_dts()

    plugin = AsyncAPIPlugin(
        AsyncAPIConfig(title="Live API", version="1.0.0"),
        servers={"main": AsyncServerDef(host="ws.example.com", protocol="wss", pathname="/realtime")},
    )
    app = Vertebra(plugins=[plugin])

    async def chat_room(room_id: int, data: ChatInbound) -> ChatOutbound:
        return ChatOutbound(id=room_id, author="ada", text=data.text)

    @app.get("/events/{topic}", name="events.stream")
    async def stream_ticks(topic: str) -> AsyncIterator[LiveTick]:
        yield LiveTick(symbol=topic, price=10.5)

    app.add_route(Route(method="WEBSOCKET", path="/ws/rooms/{room_id:int}", handler=chat_room, name="chat_room"))
    asyncapi_doc = AsyncAPIGenerator().generate(RouteCollector().collect(app), app=app)
    populated_channels = render_channels_ts(asyncapi_doc)
    empty_channels = render_channels_ts({"asyncapi": "3.0.0", "info": {"title": "Empty", "version": "1.0.0"}})

    (tmp_path / "inertia-core-stub.d.ts").write_text(
        'declare module "@inertiajs/core" {\n  interface InertiaConfig {}\n}\n',
        encoding="utf-8",
    )
    page_props_file = tmp_path / "page-props.ts"
    empty_page_props_file = tmp_path / "page-props-empty.ts"
    inertia_dts_file = tmp_path / "inertia.d.ts"
    inertia_consumer = tmp_path / "inertia-consumer.ts"
    channels_file = tmp_path / "channels.ts"
    empty_channels_file = tmp_path / "channels-empty.ts"
    channels_consumer = tmp_path / "channels-consumer.ts"

    page_props_file.write_text(populated_page_props, encoding="utf-8")
    empty_page_props_file.write_text(empty_page_props, encoding="utf-8")
    inertia_dts_file.write_text(inertia_dts, encoding="utf-8")
    channels_file.write_text(populated_channels, encoding="utf-8")
    empty_channels_file.write_text(empty_channels, encoding="utf-8")

    inertia_consumer.write_text(
        textwrap.dedent(
            """
            import type { FlashMessages, PageName, PageProps, SharedProps } from "./page-props";

            const pageName: PageName = "Dashboard";
            const dashProps: PageProps<"Dashboard"> = {
              title: "Home",
              count: 3,
              errors: {},
              locale: "en",
              flash: { info: ["Welcome"] },
            };
            const listProps: PageProps<"Items/List"> = {
              content: ["a", "b"],
              errors: {},
              locale: "en",
            };
            const flash: FlashMessages = { success: ["ok"] };
            const shared: SharedProps = { errors: {}, locale: "en" };

            // @ts-expect-error unknown page component name
            const badPage: PageName = "DoesNotExist";

            void [pageName, dashProps, listProps, flash, shared, badPage];
            """
        ),
        encoding="utf-8",
    )

    channels_consumer.write_text(
        textwrap.dedent(
            """
            import {
              WS_SERVER_URL,
              type ChannelMessages,
              type ChannelName,
              type ChannelParams,
              channels,
              createTypedChannels,
            } from "./channels";

            const serverUrl: string = WS_SERVER_URL;
            const typed = createTypedChannels();
            const wsAddr: string = typed.channelUrl("ws_rooms_room_id", { room_id: 42 });
            const sseAddr: string = typed.channelUrl("events_stream", { topic: "btc" }, { baseUrl: "https://api.example.com" });
            const chMeta = typed.getChannel("ws_rooms_room_id");
            const names: ChannelName[] = typed.getChannelNames();
            const isKnown: boolean = typed.hasChannel("ws_rooms_room_id");
            const paramsCheck: ChannelParams["ws_rooms_room_id"] = { room_id: 1 };
            const msgCheck: ChannelMessages["events_stream"] = {
              receive: { price: 12.5, symbol: "BTC" },
              send: undefined as never,
            };

            // @ts-expect-error missing required room_id parameter
            typed.channelUrl("ws_rooms_room_id");
            // @ts-expect-error wrong type for room_id
            typed.channelUrl("ws_rooms_room_id", { room_id: "not-a-number" });
            // @ts-expect-error unknown channel name
            typed.channelUrl("does_not_exist");

            void [serverUrl, channels, wsAddr, sseAddr, chMeta, names, isKnown, paramsCheck, msgCheck];
            """
        ),
        encoding="utf-8",
    )

    strict_flags = [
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
    ]
    for target_files in (
        [page_props_file],
        [empty_page_props_file],
        [tmp_path / "inertia-core-stub.d.ts", page_props_file, inertia_dts_file, inertia_consumer],
        [channels_file, channels_consumer],
        [empty_channels_file],
    ):
        proc = subprocess.run(
            [str(tsc_bin), *strict_flags, *(str(f) for f in target_files)],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"tsc failed for {[f.name for f in target_files]}:\n{proc.stdout}\n{proc.stderr}"

    bun_bin = shutil.which("bun")
    if bun_bin is not None:
        runtime_check = tmp_path / "channels_runtime.ts"
        runtime_check.write_text(
            textwrap.dedent(
                """
                import { WS_SERVER_URL, createTypedChannels } from "./channels";

                function assertEqual(actual: string | boolean, expected: string | boolean): void {
                  if (actual !== expected) {
                    throw new Error(`Expected ${JSON.stringify(expected)}, got ${JSON.stringify(actual)}`);
                  }
                }

                function assertThrows(fn: () => unknown, pattern: RegExp): void {
                  let threw = false;
                  try {
                    fn();
                  } catch (err) {
                    threw = true;
                    const message = err instanceof Error ? err.message : String(err);
                    if (!pattern.test(message)) {
                      throw new Error(`Expected error matching ${pattern}, got ${message}`);
                    }
                  }
                  if (!threw) {
                    throw new Error(`Expected function to throw matching ${pattern}`);
                  }
                }

                assertEqual(WS_SERVER_URL, "wss://ws.example.com/realtime");
                const client = createTypedChannels();
                assertEqual(client.channelUrl("ws_rooms_room_id", { room_id: 9 }), "wss://ws.example.com/realtime/ws/rooms/9");
                assertEqual(
                  client.channelUrl("ws_rooms_room_id", { room_id: 9 }, { baseUrl: "http://localhost:9000/", query: { token: "abc" } }),
                  "ws://localhost:9000/ws/rooms/9?token=abc",
                );
                assertEqual(client.channelUrl("events_stream", { topic: "eth usd" }), "/events/eth%20usd");
                assertEqual(
                  client.channelUrl("events_stream", { topic: "btc" }, { baseUrl: "https://api.example.com/" }),
                  "https://api.example.com/events/btc",
                );
                assertEqual(client.hasChannel("ws_rooms_room_id"), true);
                assertEqual(client.hasChannel("toString"), false);
                assertEqual(client.getChannelNames().includes("events_stream"), true);

                assertThrows(
                  () => client.channelUrl("events_stream", { topic: ".." }),
                  /Invalid channel parameter/i,
                );
                assertThrows(
                  () => (client.channelUrl as (name: string) => string)("unknown"),
                  /Unknown channel: unknown/,
                );
                """
            ),
            encoding="utf-8",
        )
        bun_proc = subprocess.run(
            [bun_bin, "run", str(runtime_check)],
            capture_output=True,
            text=True,
            check=False,
        )
        assert bun_proc.returncode == 0, f"bun runtime check failed:\n{bun_proc.stdout}\n{bun_proc.stderr}"


class FolderNode(msgspec.Struct, frozen=True):
    """Recursive folder tree prop."""

    name: str
    children: list["FolderNode"] = msgspec.field(default_factory=list)


class EditViewProps(msgspec.Struct, frozen=True, gc=False):
    """GET edit page props."""

    mode: str
    tree: FolderNode


class SubmitErrorProps(msgspec.Struct, frozen=True, gc=False):
    """POST validation error props sharing the same page component."""

    mode: str
    failed_field: str


def test_inertia_shared_page_routes_ordering_hidden_exclusion_and_recursion(tmp_path: Path) -> None:
    """Shared page routes retain all (component, method, path) triples sorted GET-first, exclude hidden routes, and compile union/recursive TS props."""
    plugin = InertiaPlugin(
        InertiaConfig(
            enabled=True,
            static_props={"appName": "Vertebra"},
            shared_page_prop_types={"tenant": str | None, "locale": str},
        )
    )
    app = Vertebra(plugins=[plugin])

    @app.post("/docs/b", name="docs.post_b", opt={"component": "Docs/Editor"})
    def submit_b() -> SubmitErrorProps:
        return SubmitErrorProps(mode="submit", failed_field="title")

    @app.get("/docs/z", name="docs.get_z", opt={"component": "Docs/Editor"})
    def show_z() -> EditViewProps:
        return EditViewProps(mode="edit", tree=FolderNode(name="root"))

    @app.get("/docs/a", name="docs.get_a", opt={"component": "Docs/Editor"})
    def show_a() -> str:
        return "scalar"

    @app.get("/hidden-flag", name="hidden.flag", include_in_schema=False, opt={"component": "HiddenFlag"})
    def hidden_flag() -> str:
        return "secret"

    @app.get("/hidden-opt", name="hidden.opt", opt={"component": "HiddenOpt", "exclude_from_schema": True})
    def hidden_opt() -> str:
        return "secret"

    pages = extract_inertia_pages(app)
    assert [(p.component, p.method, p.route_path) for p in pages] == [
        ("Docs/Editor", "GET", "/docs/a"),
        ("Docs/Editor", "GET", "/docs/z"),
        ("Docs/Editor", "POST", "/docs/b"),
    ]

    payload = generate_inertia_pages_json(app)
    assert list(payload["pages"]) == ["Docs/Editor"]
    assert [(r["component"], r["method"], r["route"]) for r in payload["routes"]] == [
        ("Docs/Editor", "GET", "/docs/a"),
        ("Docs/Editor", "GET", "/docs/z"),
        ("Docs/Editor", "POST", "/docs/b"),
    ]
    assert len(payload["pages"]["Docs/Editor"]["routes"]) == 3
    assert payload["sharedProps"]["tenant"] == {"optional": True, "type": "string | null"}
    assert payload["sharedProps"]["locale"] == {"optional": False, "type": "string"}

    ts_with_defaults = render_page_props_ts(
        pages,
        shared_props={"locale": ("string", False), "tenant": ("string | null", True)},
        include_default_auth=True,
        include_default_flash=True,
    )
    assert "export type FolderNode =" in ts_with_defaults
    assert "readonly children?: FolderNode[];" in ts_with_defaults
    assert "{ readonly content: string }" in ts_with_defaults
    assert "readonly auth?: AuthData;" in ts_with_defaults
    assert "readonly flash?: FlashMessages;" in ts_with_defaults

    ts_no_defaults = render_page_props_ts(
        pages,
        shared_props={"locale": ("string", False), "tenant": ("string | null", True)},
        include_default_auth=False,
        include_default_flash=False,
    )
    assert "interface AuthData" not in ts_no_defaults
    assert "readonly auth?:" not in ts_no_defaults
    assert "readonly flash?:" not in ts_no_defaults

    tsc_bin = _find_tsc_bin()
    if tsc_bin is None:
        pytest.skip("Requires local tsc in src/ts/vertebra-client/node_modules")
    props_file = tmp_path / "page-props.ts"
    consumer_file = tmp_path / "consumer.ts"
    props_file.write_text(ts_with_defaults, encoding="utf-8")
    consumer_file.write_text(
        textwrap.dedent(
            """
            import type { FolderNode, PageProps } from "./page-props";

            const tree: FolderNode = { name: "root", children: [{ name: "child" }] };
            const p1: PageProps<"Docs/Editor"> = {
              mode: "edit",
              tree,
              errors: {},
              locale: "en",
            };
            const p2: PageProps<"Docs/Editor"> = {
              mode: "submit",
              failed_field: "title",
              errors: {},
              locale: "en",
              tenant: null,
            };
            const p3: PageProps<"Docs/Editor"> = {
              content: "scalar",
              errors: {},
              locale: "en",
            };
            void [p1, p2, p3];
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
            str(props_file),
            str(consumer_file),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"tsc failed:\n{proc.stdout}\n{proc.stderr}"


def test_inertia_and_litestar_collector_honor_opt_in_and_handler_names() -> None:
    """Hidden routes with vertebra_route or type_gen=True are collected, and Litestar handler names are preserved."""

    class Litestar:
        def __init__(self, routes: list[Any]) -> None:
            self.routes = routes

    def visible_fn() -> str:
        return "ok"

    def opted_in_fn() -> dict[str, str]:
        return {"page": "ok"}

    def hidden_fn() -> str:
        return "secret"

    def ws_fn() -> None:
        return None

    fake_app = Litestar(
        [
            SimpleNamespace(
                path="/users",
                route_handler_map={
                    "GET": SimpleNamespace(
                        fn=visible_fn,
                        name="users.list",
                        opt={"component": "Users/Index"},
                        include_in_schema=True,
                        media_type="application/json",
                    )
                },
            ),
            SimpleNamespace(
                path="/internal/page",
                route_handler_map={
                    "GET": SimpleNamespace(
                        fn=opted_in_fn,
                        name="internal.page",
                        opt={"component": "Internal/Page", "type_gen": True},
                        include_in_schema=False,
                        media_type="application/json",
                    )
                },
            ),
            SimpleNamespace(
                path="/internal/named",
                route_handler_map={
                    "POST": SimpleNamespace(
                        fn=opted_in_fn,
                        name="ignored.name",
                        opt={"vertebra_route": "internal:named"},
                        include_in_schema=False,
                        media_type=None,
                    )
                },
            ),
            SimpleNamespace(
                path="/internal/hidden",
                route_handler_map={
                    "GET": SimpleNamespace(
                        fn=hidden_fn,
                        name="internal.hidden",
                        opt={"component": "Internal/Hidden"},
                        include_in_schema=False,
                        media_type=None,
                    )
                },
            ),
            SimpleNamespace(
                path="/ws/hidden-opt-in",
                route_handler_map={
                    "WEBSOCKET": SimpleNamespace(
                        fn=ws_fn,
                        name="ws.hidden",
                        opt={"type_gen": True},
                        include_in_schema=False,
                    )
                },
            ),
        ]
    )

    collected = RouteCollector().collect(fake_app)
    by_op = {r.operation_id: r for r in collected}
    assert set(by_op) == {"users.list", "internal.page", "internal:named", "ws.hidden"}
    assert by_op["internal.page"].include_in_schema is False
    assert by_op["internal.page"].codegen_opt_in is True
    assert by_op["internal:named"].codegen_opt_in is True
    assert by_op["ws.hidden"].protocol == "websocket"
    assert by_op["ws.hidden"].codegen_opt_in is True

    pages_from_app = extract_inertia_pages(fake_app)
    assert [(p.component, p.route_path) for p in pages_from_app] == [
        ("Internal/Page", "/internal/page"),
        ("Users/Index", "/users"),
    ]
    pages_from_routes = extract_inertia_pages(collected)
    assert [(p.component, p.route_path) for p in pages_from_routes] == [
        ("Internal/Page", "/internal/page"),
        ("Users/Index", "/users"),
    ]
