# Planner notes: ch07-native-outbound-http

## Files Written

- `chapters/ch07-native-outbound-http/spec.md`
- `chapters/ch07-native-outbound-http/tasks/t01-outbound-client-core.md`
- `chapters/ch07-native-outbound-http/tasks/t02-stream-framing.md`
- `chapters/ch07-native-outbound-http/tasks/t03-sigv4-core.md`
- `chapters/ch07-native-outbound-http/tasks/t04-http-client-binding.md`
- `chapters/ch07-native-outbound-http/tasks/t05-provider-stream-engine.md`
- `chapters/ch07-native-outbound-http/tasks/t06-provider-stream-binding.md`
- `chapters/ch07-native-outbound-http/tasks/t07-openai-chat-dialect.md`
- `chapters/ch07-native-outbound-http/tasks/t08-responses-dialect.md`
- `chapters/ch07-native-outbound-http/tasks/t09-anthropic-dialect.md`
- `chapters/ch07-native-outbound-http/tasks/t10-bedrock-eventstream.md`
- `chapters/ch07-native-outbound-http/tasks/t11-gemini-dialects.md`
- `chapters/ch07-native-outbound-http/tasks/t12-framework-clients.md`
- `chapters/ch07-native-outbound-http/tasks/t13-a2a-clients.md`
- `chapters/ch07-native-outbound-http/tasks/t14-mcp-clients.md`
- `chapters/ch07-native-outbound-http/tasks/t15-email-transport.md`
- `chapters/ch07-native-outbound-http/tasks/t16-remove-httpx.md`
- `chapters/ch07-native-outbound-http/tasks/t17-evidence-and-knowledge.md`
- `chapters/ch07-native-outbound-http/planner-notes.md`

## Task Summaries

| Task | Summary | Est. LOC | Depends on |
| --- | --- | --- | --- |
| t01 | `vertebra_core::outbound` client: reqwest pool, permits, timeouts, address policy, buffered and streaming responses, error enum | 520 | none |
| t02 | Incremental line splitter, SSE decoder, AWS event-stream decoder with frame bounds | 380 | t01 |
| t03 | SigV4 header signer moved to `vertebra-core` with double-encoded canonical URI; storage delegates | 260 | t02 |
| t04 | `SyncHttpClient`, `AsyncHttpClient`, `HttpResponse`, `HttpResponseStream`, exceptions, stub, facade with requester protocols, `WireServer` and `StubRequester` test helpers | 620 | t03 |
| t05 | Provider stream driver (bounded queue, cancel, errors) and `ollama_ndjson` | 520 | t03 |
| t06 | `ProviderStream`, `ProviderDeltaBatch`, `ProviderStreamSummary`, `ProviderToolCall` bindings, `ProviderTransport`, Ollama adapter, benchmark script, before figures | 560 | t04, t05 |
| t07 | `openai_chat` dialect; `OpenAICompatibleProvider` and `OpenRouterProvider` | 560 | t06 |
| t08 | `responses` dialect; `OpenAIProvider` and `AzureOpenAIProvider` | 440 | t07 |
| t09 | `anthropic` dialect; `AnthropicProvider` | 460 | t08 |
| t10 | `bedrock_eventstream` dialect, `AwsSigV4`, `BedrockProvider` off boto3 | 620 | t03, t09 |
| t11 | `gemini_generate_content` and `gemini_interactions` dialects; `GoogleGenAIProvider` off the SDK | 640 | t10 |
| t12 | `JWKSVerifier` and `OAuthClient` on the native client | 280 | t04 |
| t13 | A2A webhook dispatcher and A2A bridge transport on the native client | 240 | t04 |
| t14 | `MCPStreamableHttpClient` and MCP stdio bridge on the native client and SSE reader | 320 | t04 |
| t15 | Native `HTTPTransport` for `SESEmailBackend` | 160 | t04 |
| t16 | Delete Python framing, remove `httpx`, drop three extras, relock, docs | 300 | t07–t15 |
| t17 | Release-build measurement record, benchmark registration, knowledge chapters | 220 | t16 |

Several tasks exceed the 250 LOC guide because a dialect and its adapter form one vertical slice with one test oracle, and the two FFI tasks carry stubs, facade, and helpers together.

## Root Spec Issues

Shared files that other chapters also edit:

- `src/py/vertebra/_vertebra.pyi` — ch06 (SSE hub), ch08 (authorized WebSocket mount, ticket store), ch09 (discovery registration), and possibly ch10 add symbols and `__all__` entries. ch07 adds nine classes, nine exceptions, and one type alias (t04, t06, t10).
- `src/rs/vertebra-py/src/lib.rs` — every chapter that adds a `_vertebra` module adds a `mod` line and a `register` call. ch07 adds `http_client` and `provider_stream`.
- `src/rs/vertebra-py/src/errors.rs` — ch07 adds `HttpExceptionTypes`; ch06 or ch08 may add exception classes.
- `src/rs/vertebra-py/Cargo.toml` — ch07 enables `vertebra-core/outbound-http` and adds `http`; ch06 and ch08 may add `vertebra-http`-side dependencies.
- `src/rs/Cargo.toml` and `src/rs/Cargo.lock` — ch07 adds the `serde_json` `raw_value` feature and a `crc32fast` workspace entry; ch06, ch08, ch09, and ch10 (launcher `sha2`, zstd) also touch workspace dependencies and the lock.
- `src/rs/vertebra-core/Cargo.toml` and `src/rs/vertebra-core/src/lib.rs` — ch07 adds the `outbound-http` feature and module.
- `pyproject.toml` and `uv.lock` — ch07 removes the `httpx`, `bedrock`, and `google-genai` extras and adds `httpx2` to the dev group (t16); ch10 changes build defaults and may add dependencies; ch04 may add or drop A2A SDK pins.
- `tools/scripts/check_extras.py` — ch07 removes one mapping row.
- `src/py/vertebra/agent/runtime.py` — ch05 rewrites the turn loop and `GoogleGenAIProvider` replay storage; ch07 t11 rewrites `GoogleGenAIProvider`.
- `src/py/vertebra/agent/providers/*.py` — ch05 item 8 (wire history per step) and item 2 (Anthropic concatenation) edit the same adapters. ch07 t09 removes the Anthropic concatenation path entirely.
- `src/py/vertebra/agent/mcp/client.py`, `agent/mcp/bridge.py`, `agent/bridges/mcp.py` — ch01 renames, ch03 pooled clients and bridge decode fixes, ch07 t13 and t14.
- `src/py/vertebra/agent/a2a/service.py` — ch01 renames, ch04 webhook queue and DNS cache, ch06 streams, ch07 t13.
- `src/py/vertebra/framework/auth/oauth.py` — ch09 item 9 (discovery single-flight, per-loop lock and client), ch07 t12. ch09's "one lock and client across loops" fix is simpler after t12, because the native client has no loop affinity.
- `src/py/vertebra/framework/security.py` and `framework/auth/passkeys.py` neighbors — ch08 and ch09 edit nearby code.
- `src/py/tests/unit/framework/test_realtime_auth.py` — ch08 and ch07 t16.
- `docs/usage/a2a-and-workflows.md`, `docs/reference/agent.md`, `docs/reference/native-stubs.md` — ch01, ch04, ch05, ch06, and ch07.
- `knowledge/patterns/rust/ffi-and-gil-discipline.md` and `knowledge/domains/agent/mcp-and-a2a-protocol-harness.md` — ch06, ch08, and ch07 t17.

Contracts taken from other chapters (their chapter specs appeared while this chapter was being planned, and the worksheets were aligned to them):

- ch05 section 2.2: `BatchedModelProvider.stream_chat_batches` and its seven rules for ch07. Every adapter implements it (t06 through t11). ch05's planner notes ask for this contract in the root shared-contract table with owner ch05 and consumer ch07; ch07 agrees.
- ch05 section 2.3: Gemini replay-part coalescing. t11 moves that rule into the Rust `gemini_generate_content` dialect and deletes the Python accumulation, as ch05's notes request.
- ch03 section 2.10: `MCPStreamableHttpClient._http_client()` and `MCPToolBridge._http_client()` as swap points. t13 and t14 replace their bodies and remove the per-loop client maps.
- ch03 open question 9 asks whether `agent/mcp/bridge.py` moves to the native client. t14 moves it, because the bridge imports `iter_provider_lines`, which t16 deletes.
- ch04 section 2.9: `PushNotificationDispatcher._client(scheme, host, port)` as the swap point. t13 replaces its body with one native client and removes the per-host LRU and the connect-to-cached-address step.
- ch01: renamed MCP and A2A symbols; ch07 worksheets cite functions by role where a rename applies.

Conflicts to settle in the root spec:

- **`httpx2` extra.** ch03 t13 adds `httpx2 = ["httpx2>=2.16"]` to `pyproject.toml`. ch07 t16 removes it again and puts `httpx2` in the dev group, because no runtime import remains and `check_extras.py` rejects an extra with no import behind it. ch03 and ch04 also type public parameters as `httpx2.AsyncClient` and `httpx2.AsyncBaseTransport`; ch07 retypes them to `AsyncHttpClient` or `AsyncHttpRequester` and removes the `transport` parameters. If ch07 is certain to land on this branch, ch03 and ch04 could skip the `httpx2` step and keep `httpx` until ch07, which saves one churn of tests and signatures. That is a root-level sequencing choice.
- **Webhook address pinning.** ch04 delivers to the cached validated address. ch07 delivers to the hostname and enforces `address_policy="public"` at connect time. Both block private targets; ch07's form also verifies TLS against the hostname without an SNI override.

Root spec text that needs an update:

- Root spec section 1.3 and the research brief say the provider stream is "exposed from `_vertebra`". That holds. The GIL-free logic sits in `vertebra-core` behind a new `outbound-http` feature, which the root spec does not mention.
- Root R7 says "remaining Python clients use `httpx2`" and the brief says "the `httpx` extra becomes `httpx2`". This plan leaves no runtime Python client, so there is no `httpx2` extra; `httpx2` is a dev-group dependency for ASGI test transports. `check_extras.py` rejects an extra with no optional import behind it.
- The root spec's shared-contract table lists five dialect names by reference to the brief. This chapter defines seven: the brief's five plus `gemini_generate_content` and `gemini_interactions`.
- Root spec section 3 does not list `docs/reference/native-stubs.md` or `docs/usage/native-webview-identity.md`, which t16 edits.

## Open Questions

1. **SDK-client injection is removed for Gemini and Bedrock.** `GoogleGenAIProvider(client=<genai.Client>)` and `BedrockProvider(client=<boto3 client>)` stop working; `client` takes `AsyncHttpClient`. The `google-genai` and `bedrock` extras are removed because nothing imports those packages afterwards. This follows the no-alias rule and the instruction to leave the SDK validation path, but it is a user-visible break. A user decision is needed if injected SDK clients must stay supported as a second path.
2. **Bedrock credential sources.** The plan supports explicit keys, the three `AWS_*` environment variables, a `credentials_provider` callable, and a bearer API key. Shared config files, SSO, IRSA web identity, ECS container credentials, and IMDS are not resolved natively; users on instance roles must pass a `credentials_provider`. `boto3` did all of these by default. A user decision is needed on whether native IMDSv2, web-identity, and container-credential resolution belongs in this chapter. `vertebra_core::gcp_auth` already holds IMDS request code for workload-identity federation that could be reused.
3. **Bedrock bearer API keys.** The plan reads `AWS_BEARER_TOKEN_BEDROCK` and sends `Authorization: Bearer`. I did not verify this against AWS documentation in this session. t10's executor confirms it or drops that source.
4. **Gemini REST paths.** The Vertex Interactions path and API versions in t11 are written from memory of the API, not verified. t11 directs the executor to read the installed `google-genai` SDK source for exact paths and API-key environment precedence and treats the SDK as authoritative. The existing tests assert only path suffixes.
5. **Other urllib users.** `framework/email/providers.py` and `embeddings/_remote.py` send outbound HTTP with `urllib` on a worker thread. They are not `httpx` users and are not in brief section 8, so no task moves them. They fit the same native client; a follow-up spec can move them, or the user can add them here.
6. **Line-splitting duplication.** `outbound::lines::LineSplitter` ports the grammar of `vertebra-http/src/sse.rs::split_whatwg_lines` instead of sharing code, because `sse.rs` belongs to ch02 and ch06 in this flow and `vertebra-py` cannot depend on `vertebra-http`. `sse.rs` could call the core splitter after ch06 lands.
7. **One-token-per-wake cost.** With real model pacing each token is its own event-loop wake, which costs one future resolution. The plan targets no regression there (≤ 12 µs against 11.7 µs) and a large gain only when several tokens arrive per wake. If the paced figure regresses on the debug or release build, the fix is a direct waiter slot on the completion ring in `vertebra_core::py_async`, which is shared by all thirteen extensions and is not planned here.
8. **Brief finding check.** Brief item 8.1 says pool exhaustion "surfaces as `TimeoutError` and is retried". Verified: `HttpProviderTransport.post` catches `httpx.TimeoutException`, the base of `PoolTimeout`, and raises `TimeoutError`, which `AgentRuntime._is_retryable` accepts. The brief's line numbers for `providers/bedrock.py` (`:55-56`, `:164`, `:190`) match `_next_event`, the per-event `to_thread.run_sync`, and the threaded close. No finding in section 8 was found to be wrong.
9. **`/flow:validate`.** See the final report for whether the validator ran in this session.
