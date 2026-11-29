---
type: Task
id: native-hot-paths:ch07:t16
chapter_id: ch07-native-outbound-http
title: Remove httpx, framing, and unused extras
description: Delete Python provider framing, remove remaining httpx references from code, tests, and docs, drop the httpx, httpx2, bedrock, and google-genai extras, and relock.
status: draft
state: completed
priority: medium
verification_strategy: Targeted pytest files, check_extras, import check, grep
worksheet_format: compact
depends_on: ["native-hot-paths:ch07:t07", "native-hot-paths:ch07:t08", "native-hot-paths:ch07:t09", "native-hot-paths:ch07:t10", "native-hot-paths:ch07:t11", "native-hot-paths:ch07:t12", "native-hot-paths:ch07:t13", "native-hot-paths:ch07:t14", "native-hot-paths:ch07:t15"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
  - src/py/vertebra/agent/providers/_http.py
  - src/py/tests/unit/agent/test_provider_transport.py
  - src/py/tests/unit/framework/test_realtime_auth.py
  - src/py/tests/integration/framework/test_passkey_browser.py
  - pyproject.toml
  - tools/scripts/check_extras.py
  - Makefile
  - docs/usage/a2a-and-workflows.md
  - docs/usage/native-webview-identity.md
  - docs/reference/agent.md
  - docs/reference/native-stubs.md
files:
  - src/py/vertebra/agent/providers/_http.py
  - pyproject.toml
  - uv.lock
  - tools/scripts/check_extras.py
  - docs/usage/a2a-and-workflows.md
  - docs/usage/native-webview-identity.md
  - docs/reference/agent.md
  - docs/reference/native-stubs.md
tests:
  - src/py/tests/unit/agent/test_provider_transport.py
  - src/py/tests/unit/framework/test_realtime_auth.py
  - src/py/tests/integration/framework/test_passkey_browser.py
estimated_loc: 300
plan_revision: 1
plan_commit: null
commit: 862808b7
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
    title: Chapter spec sections 2.1, 2.9, 3
tags: [python, dependencies, docs, cleanup]
---
# t16 — Remove httpx, framing, and unused extras

## Objective & Scope Boundary

Delete the Python provider framing, remove every remaining `httpx` reference from Vertebra's code, tests, and docs, and bring `pyproject.toml`, `uv.lock`, and the extras check in line. [^chapter-spec] After this task no runtime module imports `httpx` or `httpx2`. `httpx2` is a dev-group dependency for in-process ASGI test transports, which the native client cannot provide because it speaks only over sockets. Third-party packages may still install `httpx` for their own use.

## Bounded Read Manifest

- `providers/_http.py` after t06 and t10.
- `test_provider_transport.py`, `test_realtime_auth.py` (`httpx.ASGITransport`), `integration/framework/test_passkey_browser.py` (`httpx.AsyncClient()` against a live URL).
- `pyproject.toml`: `[project.optional-dependencies]` entries `httpx`, `bedrock`, `google-genai`; `[dependency-groups].dev`; any aggregate extra that lists them.
- `tools/scripts/check_extras.py`: `_MODULE_TO_EXTRA`.
- `Makefile`: the `uv lock` and `uv sync` targets.
- Docs: `docs/usage/a2a-and-workflows.md`, `docs/usage/native-webview-identity.md`, `docs/reference/agent.md`, `docs/reference/native-stubs.md`.

## Contracts & Edge Cases

- `providers/_http.py`: delete `HttpProviderTransport`, `iter_provider_lines`, `iter_sse`, `_MAX_FRAME_BYTES`, `_LINE_END`, and the `re` and `ensure_module` imports. The module keeps `ProviderHTTPError` (from `_vertebra`) and `ProviderTransport`, with `__all__ = ("ProviderHTTPError", "ProviderTransport")` and a docstring that names the native provider stream.
- `test_provider_transport.py`: replace the four `httpx`-based tests with native equivalents and keep the t06 additions. The four behaviors stay covered: SSE event joining with an injected client left open, redacted HTTP errors, split line endings with a BOM and fragmented UTF-8, and an oversize unterminated line. They run through `AsyncHttpClient.stream(...).next_events()` and `provider_stream` on `WireServer`.
- `test_realtime_auth.py`: `import httpx2` and `httpx2.ASGITransport`, `httpx2.AsyncClient`. If ch08 has rewritten these tests without an ASGI transport, leave them as ch08 wrote them.
- `test_passkey_browser.py`: `AsyncHttpClient().request(...)` in place of `httpx.AsyncClient()`.
- Repo-wide check: `grep -rnE "\bhttpx\b" src/py tools docs pyproject.toml --include='*.py' --include='*.md' --include='*.toml'` returns only `httpx2` matches under `src/py/tests`, the dev-group line in `pyproject.toml`, and the `Literal` of upstream transport names in `extensions/litestar/email/backend.py`. `grep -rn "httpx2" src/py/vertebra` returns nothing.
- `pyproject.toml`: remove the `httpx`, `bedrock`, and `google-genai` extras and their entries in any aggregate extra. The `httpx2` extra stays while `agent/a2a/service.py` (ch04) imports it; it goes when t13's dispatcher step lands. Add `httpx2>=2.16` to the `test` dependency group, and an `aws = ["botocore>=1.35"]` extra for the Bedrock botocore credential chain.
- `tools/scripts/check_extras.py`: remove the `("google.genai", "google-genai")` row.
- `uv.lock`: regenerate with `uv lock` using the current uv release (the repo pins none), then `uv lock --check`. No version upgrades (`--upgrade` is not passed).
- Docs: the adapter install line reads that HTTP model adapters, Bedrock, and Gemini need no extra; document Bedrock credential sources from spec section 2.10, the Gemini API-key and Vertex credential paths, and `client=AsyncHttpClient(...)` injection. `native-webview-identity.md` asks for `vertebra-core[iap]` only. `native-stubs.md` lists the new `_vertebra` classes. User docs contain no `make` commands.
- Symbol names with `Native*` or `Vertebra*` prefixes, and aliases for removed names, are not introduced.

## Test Matrix

| Check | Expect |
| --- | --- |
| `test_provider_transport.py` | Passes with no `httpx` import |
| `test_realtime_auth.py` | Passes on `httpx2` |
| `python tools/scripts/check_extras.py` | Exit 0 |
| `python -c "import vertebra.agent.providers.chat, vertebra.agent.mcp.client, vertebra.framework.auth.oauth, vertebra.framework.security, sys; assert 'httpx' not in sys.modules and 'httpx2' not in sys.modules"` | Exit 0 |
| `src/py/tests/unit/tools` docs-tooling tests | Pass with the edited docs |
| The `grep` above | Only the allowed matches |

## Verification

```bash
uv lock
uv sync --all-extras --dev --group doc
uv run --no-sync python tools/scripts/check_extras.py
uv run --no-sync ruff check src/py/vertebra/agent/providers/_http.py src/py/tests/unit/agent/test_provider_transport.py src/py/tests/unit/framework/test_realtime_auth.py tools/scripts/check_extras.py
uv run --no-sync mypy src/py/vertebra/agent/providers
uv run --no-sync pytest src/py/tests/unit/agent/test_provider_transport.py src/py/tests/unit/framework/test_realtime_auth.py src/py/tests/unit/tools -q
grep -rnE "\bhttpx\b" src/py tools docs pyproject.toml --include='*.py' --include='*.md' --include='*.toml'
```

## Acceptance Criteria

- `providers/_http.py` holds no framing code.
- The four extras are gone, `httpx2` is in the dev group, and `uv.lock` matches.
- `check_extras` passes.
- The import check shows no HTTP client package loaded by Vertebra modules.
- Docs describe the native client and the removed extras in present tense.

## Notes & Discoveries

- Python framing deleted; `_http.py` exports `ProviderDialect`, `ProviderHTTPError`, `ProviderTransport`, `stream_batches`.
- Extras: `httpx`, `bedrock`, `google-genai` removed; `httpx2` extra removed once A2A webhooks moved to the native client (`862808b7`); new `aws` extra for the botocore default chain (t10); `httpx2>=2.16` added to the `test` dependency group (tests use `httpx2.ASGITransport` and the MCP OAuth transport protocol). `check_extras.py` drops the `google.genai` row.
- `uv.lock` relocked with `uvx uv@0.13.10 lock` (current uv; the repo pins none and local 0.10.10 rewrites markers); `uv lock --check` passes; diff is 12 lines; ch08's `websockets` entry kept. `uv sync` not run per coordinator.
- `check_extras.py` reports only ch04's `grpc_routes.py` `google.rpc` imports.
- `test_realtime_auth.py` and `test_mcp_auth_extensions.py` switched `httpx` to `httpx2` ; `MCPTokenProvider` in `agent/mcp/auth.py` requests tokens through the native client (`1c45da59`). `test_passkey_browser.py` uses `AsyncHttpClient`.
- Grep: no `httpx` or `httpx2` reference remains in `src/py/vertebra` or `docs`; the remaining test matches are the `sys.modules` blocking strings, and `httpx2` stays in the `test` dependency group.

[^chapter-spec]: [Chapter spec](../spec.md), sections 2.1, 2.9, and 3.
