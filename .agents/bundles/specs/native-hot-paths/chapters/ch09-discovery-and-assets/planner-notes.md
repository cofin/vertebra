# Planner notes: ch09-discovery-and-assets

## Files Written

- `chapters/ch09-discovery-and-assets/spec.md`
- `chapters/ch09-discovery-and-assets/tasks/t01-static-serving-bench.md`
- `chapters/ch09-discovery-and-assets/tasks/t02-discovery-cache-contract.md`
- `chapters/ch09-discovery-and-assets/tasks/t03-discovery-publish-bridge.md`
- `chapters/ch09-discovery-and-assets/tasks/t04-ingress-discovery-wiring.md`
- `chapters/ch09-discovery-and-assets/tasks/t05-discovery-document-and-associations.md`
- `chapters/ch09-discovery-and-assets/tasks/t06-mcp-discovery-documents.md`
- `chapters/ch09-discovery-and-assets/tasks/t07-a2a-agent-card-publication.md`
- `chapters/ch09-discovery-and-assets/tasks/t08-asset-path-rules.md`
- `chapters/ch09-discovery-and-assets/tasks/t09-asset-startup-index.md`
- `chapters/ch09-discovery-and-assets/tasks/t10-asset-body-streaming.md`
- `chapters/ch09-discovery-and-assets/tasks/t11-expiry-store-and-passkeys.md`
- `chapters/ch09-discovery-and-assets/tasks/t12-oauth-discovery-single-flight.md`
- `chapters/ch09-discovery-and-assets/planner-notes.md`

## Task Summaries

| Task | Title | Brief items | Production files | LOC | Depends on |
| --- | --- | --- | --- | --- | --- |
| t01 | Static and discovery serving benchmark | evidence for 1–8 | `vertebra-http/benches/static_serving.rs`, `vertebra-http/Cargo.toml` | 170 | none |
| t02 | Discovery cache document contract | 1, 2 | `vertebra-http/src/{discovery,config,server,response}.rs` | 300 | t01 |
| t03 | Discovery publish bridge and binding | 1, 2, 3 | `vertebra-core/src/bridge.rs`, `vertebra-py/src/{discovery,broker,lib}.rs`, `_vertebra.pyi` | 260 | none |
| t04 | Ingress startup read and change sink | 1, 2, 3 | `vertebra-http/src/{main,server,discovery}.rs` | 190 | t02, t03 |
| t05 | Discovery document and app associations | 1 | `server/_discovery.py`, `framework/_app.py`, `framework/auth/associations.py` | 220 | t03 |
| t06 | MCP discovery documents | 2 | `agent/mcp/{server_card,routes}.py`, `agent/plugin.py` | 230 | t05 |
| t07 | A2A agent card publication | 3 | `agent/a2a/routes.py` | 90 | t05 |
| t08 | Asset path rules and header constants | 4, 7, 8 | `vertebra-http/src/assets.rs` | 240 | t01 |
| t09 | Startup asset index and SPA response | 4, 5 | `vertebra-http/src/{assets,server}.rs` | 340 | t04, t08 |
| t10 | Streamed and cached asset bodies | 6 | `vertebra-http/src/{assets,response,dev_proxy}.rs` | 280 | t02, t09 |
| t11 | Expiry store and passkey options | 10, and the passkey part of the section 9 in-place items | `framework/_expiry.py`, `framework/auth/passkeys.py` | 210 | none |
| t12 | OAuth discovery single-flight | 9 | `framework/auth/oauth.py`, `utils/sync_tools.py` | 240 | t11 |

t02, t03, t09, and t10 exceed the 250 LOC or three-file guide. Each is one contract that does not compile in halves.

## Root Spec Issues

Shared files, with the part ch09 touches:

| File | ch09 tasks | ch09 edit | Other chapters likely to edit |
| --- | --- | --- | --- |
| `src/rs/vertebra-http/src/response.rs` | t02, t10 | Discovery branch; `static_asset_response` and its two call sites | ch06 (SSE branch), ch08 (WebSocket mount), ch12 |
| `src/rs/vertebra-http/src/config.rs` | t02 | `discovery` field type in `OffloadPlanPayload` and `ServerConfig` | ch08 |
| `src/rs/vertebra-http/src/server.rs` | t02, t04, t09 | `discovery_cache` becomes `Arc`; discovery sink; `StaticAssetMount::from_config(cfg, dev_mode)`; `frontend_assets` mode | ch06, ch08 |
| `src/rs/vertebra-http/src/main.rs` | t04 | `collect_discovery_documents`; withdraw forwarder spawn and join | ch06, ch08, ch12 |
| `src/rs/vertebra-core/src/bridge.rs` | t03 | Discovery sink, pending list, frame codec; two fields in three constructors | ch06, ch08 if they add sinks |
| `src/rs/vertebra-py/src/lib.rs` | t03 | One `pub mod` line and one `add_function` line | ch03, ch06, ch07, ch08 |
| `src/rs/vertebra-py/src/broker.rs` | t03 | `resolve_env_lease_table` becomes `pub(crate)` | ch06, ch08 |
| `src/py/vertebra/_vertebra.pyi` | t03 | `discovery_publish` stub and `__all__` entry | ch03, ch06, ch07, ch08 |
| `src/py/vertebra/agent/mcp/routes.py` | t06 | `_discovery` type, manifest memo, sync discovery handlers, publish in `mount` | ch01, ch03, ch06 |
| `src/py/vertebra/agent/mcp/server_card.py` | t06 | `_DiscoveryDocument` replaced by `discovery_document()` | ch01 |
| `src/py/vertebra/agent/a2a/routes.py` | t07 | `discovery_document()` replaces `register_in_discovery_cache`; publish in `mount` | ch01, ch04, ch06, ch12 |
| `src/py/vertebra/agent/plugin.py` | t06 | Three Litestar discovery handlers become sync | ch03, ch04, ch06 |
| `src/py/vertebra/framework/_app.py` | t05 | One slot, `publish_discovery_document`, `discovery_documents` | ch08 if it adds a WebSocket mount API |
| `src/py/vertebra/framework/auth/oauth.py` | t12 | Discovery, per-loop state, `_http_module()` | ch07 (library swap) |
| `src/py/vertebra/utils/sync_tools.py` | t12 | `drain()` on both loop-sharded classes | ch05, ch07 if they add loop sharding |
| `src/py/vertebra/cli/plugin_registry.py` | none | Not edited; see Open Questions 2 | ch08 |

Contracts ch09 needs from other chapters:

- ch01: the `v03_*` names in `agent/a2a/routes.py`.
- ch04: the name of the per-origin agent card memo and an accessor for its fixed-origin entry. t07 falls back to `self._card_bytes({})` when none exists.
- ch07: the `httpx2` extra in `pyproject.toml`. t12 isolates the library name in `OAuthClient._http_module()` so ch07 changes one line. If ch07 runs first, t12 uses `httpx2` directly.
- ch08: none required. ch09 provides `vertebra.framework._expiry.ExpiringStore` (t11) for the realtime ticket store. The ch08 spec did not exist at planning time, so the helper is defined in ch09.

Contracts ch09 provides that the root spec should list under Shared Contracts:

- `vertebra.server._discovery.DiscoveryDocument` and `App.publish_discovery_document` (the "Discovery registration from Python mounts" row).
- `_vertebra.discovery_publish`.
- `vertebra.framework._expiry.ExpiringStore`, consumers t12 and ch08.

Root spec corrections:

- Section 6 says ch09 runs on separate files from ch02 through ch05. It shares `agent/mcp/routes.py`, `agent/a2a/routes.py`, and `agent/plugin.py` with ch03 and ch04, which is why it depends on them. It also shares Rust files and `_vertebra.pyi` with ch06, ch07, and ch08, so it must not run beside them.
- Section 3 omits `knowledge/domains/framework/subdomains.md`, which names the discovery cache and needs the OAuth and expiry-store facts.

## Open Questions

1. Finding 8, fingerprint digit rule (SUSPECTED in the brief). Confirmed and wider than stated: a letter-only 8-character hash loses `immutable`, and so does any Vite hash holding `-` or `_`, because the name is split on `-`. Dropping the digit rule is unsafe: `jquery.plugin.js` would become immutable. t08 takes fingerprint status from the Vite manifest and keeps the digit rule only for directories with no manifest. A letter-only hash in a directory with no manifest still loses `immutable`.
2. Startup transport. The brief points at the offload plan `discovery` map. No Python code feeds that map today, and the ingress already imports the app in both topologies (`main.rs::run_server`). t04 reads `App.discovery_documents` directly, which avoids the per-string environment size limit. The offload field keeps the new typed shape so a host plugin can still carry documents. `cli/plugin_registry.py` therefore needs no edit. Confirm this is acceptable.
3. Shared-memory change rule. A lease-table frame holds 256 bytes, and each worker owns its registry. t03 and t04 make a diverging worker withdraw the ingress entry so the Python route answers. The ingress does not receive the new body. A full re-registration under shared memory would need a larger worker-to-ingress channel.
4. Host scope. "Non-Vertebra ASGI hosts" is read as hosts other than the native `App`. Litestar, Starlette, FastAPI, and Flask integrations keep Python discovery routes even when they run on the Vertebra ingress, and sub-apps under `App.mount` are not read. Litestar handlers become sync with `sync_to_thread=False`. Starlette and FastAPI handlers stay async because those frameworks run sync endpoints on a thread pool.
5. Indexed directories. A file added to a production build directory after startup is a miss until restart. In-place replacement is detected on the next read. Static mounts with no manifest stay live so upload directories keep working. Confirm the restart rule for build directories.
6. Signed A2A cards (SUSPECTED, not reproduced). If a card signer produces different bytes per process, shared-memory workers withdraw the ingress entry at import and the card stays on the Python path.
7. WebMCP manifest. The brief does not list it. It shares the per-GET rebuild in `MCPHttpHandler`, so t06 memoizes and publishes it with `mcp.json`.
8. OAuth values. The 3600 s stale window and the 1 s to 60 s backoff are planner choices. Loop sharding uses `AsyncLoopShardedResource`, which is asyncio-only; `OAuthClient` no longer runs on a Trio backend.
9. Duplicate Rust test. `tests/mcp_discovery_bridge_tests.rs` and `tests/it/mcp_discovery_bridge.rs` hold the same tests. t02 updates both. Deleting the standalone copy is a cleanup the reviewer may request.
10. ETag change. A2A cards and association documents served by the ingress carry the Python-computed ETag. MCP manifests gain an ETag they did not have. No existing test pins an ETag length.
