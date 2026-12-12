# Planner Notes: webmcp-server-confirmation

## Files Written

- `spec.md`
- `tasks/t01-webmcp-confirmation-context.md`
- `tasks/t02-jsdom-round-trip-suite.md`
- `tasks/t03-manifest-confirmation-endpoint.md`
- `tasks/t04-docs-and-knowledge.md`
- `planner-notes.md`

## Task Summaries

- `t01`: `onConfirm` gains `signal` and `requestUserInteraction`, declines throw the exported `WebMCPConfirmationDeclinedError`, and the confirmation endpoint resolves from option, then manifest, then default (TypeScript, full worksheet, about 230 LOC).
- `t02`: Adds `jsdom` as a dev dependency and `tests/webmcp.jsdom.test.ts`, covering approve, reject, handler context, abort-then-approve, abort-then-decline, and the custom `fetchImpl` contract. Signals come from `globalThis.jsdom.window.AbortController` behind an `isRequestCompatibleSignal(signal) === false` precondition, because Vitest 5.1.2 keeps Node's `AbortController` on `globalThis`. Source changes only if the suite exposes a defect (about 170 LOC, depends on t01).
- `t03`: Adds `WebMCPConfig.confirmation_endpoint`, emits manifest `confirmationEndpoint`, and has `AgentPlugin` advertise `{agent_base_path}/confirmations/{token}` (Python, about 90 LOC, parallel with t01).
- `t04`: Updates two docs pages and four knowledge chapters (about 60 LOC, last).

## Root Spec Issues

None. Section 1.2 of `spec.md` records where issue #310 disagrees with the code: the challenge, approve, and retry loop, CSRF integration, modes, and cross-realm bridging already ship, and the `server/_js/bundle/` copy is gitignored build output.

## Open Questions

1. **Manifest discovery scope (recommended: keep).** `t03` changes Python (`WebMCPConfig.confirmation_endpoint` and the `AgentPlugin` default). Dropping it leaves R3 and R4 as client-only support for a field no server emits. If the user declines, remove `t03` and the manifest parts of `t01` and `t04`.
2. **Custom `fetchImpl` signal contract (recommended: keep).** Today a custom `fetchImpl` receives a signal derived from the call signal, even when that signal comes from another realm. `csrfFetch` already strips foreign signals for every fetch implementation. With a jsdom-window signal, a `fetchImpl` that forwards `init` unchanged to Node's `fetch` can therefore throw a cross-realm `TypeError`. The plan keeps the documented contract, and `t02` proves only the default `globalThis.fetch` path and library-internal `Request` construction. The alternative strips foreign signals for every `fetchImpl`, matching `csrfFetch`, but changes a documented contract and several existing assertions.
3. **Decline error shape (recommended: `Error` subclass).** `WebMCPConfirmationDeclinedError extends Error` keeps the current message. The alternative is a `DOMException` named `AbortError`, which merges user declines with signal aborts.
