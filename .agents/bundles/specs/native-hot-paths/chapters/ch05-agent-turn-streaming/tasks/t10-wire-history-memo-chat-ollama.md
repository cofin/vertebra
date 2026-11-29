---
type: Task
id: native-hot-paths:ch05:t10
chapter_id: ch05-agent-turn-streaming
title: Wire history memo for Chat Completions and Ollama
description: Add a bounded per-provider memo of per-message wire fragments and use it in the Chat Completions and Ollama history builders.
status: draft
state: completed
priority: low
verification_strategy: payload-equality-tests-plus-history-timing
worksheet_format: full
depends_on: []
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch05-agent-turn-streaming/spec.md
  - src/py/vertebra/agent/providers/chat.py
  - src/py/vertebra/agent/providers/ollama.py
  - src/py/vertebra/agent/providers/__init__.py
  - src/py/vertebra/agent/agents.py
  - src/py/vertebra/agent/runtime.py
  - src/py/tests/unit/agent/test_provider_chat.py
files:
  - src/py/vertebra/agent/providers/_history.py
  - src/py/vertebra/agent/providers/chat.py
  - src/py/vertebra/agent/providers/ollama.py
tests:
  - src/py/tests/unit/agent/test_provider_chat.py
estimated_loc: 140
plan_revision: 1
plan_commit: null
commit: b45d97e1
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch05-agent-turn-streaming/spec.md
    title: Chapter spec, section 2.8
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Section 6, item 8
tags: [agent, providers, wire-history, performance]
---
# Wire history memo for Chat Completions and Ollama

## Objective & Scope Boundary

A provider stops re-encoding unchanged messages on every step of a turn. [^research] This task adds `WireHistoryMemo` and applies it to `OpenAICompatibleProvider._history` and `OllamaProvider._history`. t11 applies it to the other three providers.

In scope: new module `providers/_history.py`, and the history builders in `chat.py` and `ollama.py`. Out of scope: `stream_chat` transport loops and `_http.py` (ch07), `_ChatStream`, and `GoogleGenAIProvider`.

## Bounded Read Manifest

- Chapter spec section 2.8. [^chapter-spec]
- `providers/chat.py`: `_scoped_replay`, `_tool_result_content`, `OpenAICompatibleProvider.__init__`, `_history`, `_mistral_call_aliases`.
- `providers/ollama.py`: `OllamaProvider.__init__`, `_history`.
- `agents.py`: `AgentMessage`, `ProviderReplay`.
- `runtime.py`: `AgentRuntime._filter_provider_replay`, to see which messages keep their identity across steps.
- `test_provider_chat.py`: the fake client and the Mistral and Ollama tests.

## Symbol & Signature Contracts

New module `providers/_history.py`, module docstring "Bounded per-message cache of provider wire history fragments.":

```python
__all__ = ("WireHistoryMemo",)

class WireHistoryMemo:
    """Reuse wire fragments for messages that are unchanged between model steps."""

    __slots__ = ("_capacity", "_entries", "_lock")

    def __init__(self, capacity: int = 256) -> None: ...

    def fragment[T](
        self,
        message: AgentMessage,
        variant: Hashable,
        build: Callable[[AgentMessage], T],
    ) -> T: ...
```

- `_entries` is an `OrderedDict[tuple[int, Hashable], tuple[AgentMessage, Any]]` keyed by `(id(message), variant)`.
- A hit requires the stored message to be the same object. The entry holds the message, so its id cannot be reused while cached.
- On a hit, move the entry to the end and return the fragment. On a miss, call `build(message)` outside the lock, then store under the lock and evict the oldest entry past `capacity`.
- `_lock` is a `threading.Lock`. One provider instance serves many loops and threads.
- `capacity < 1` raises `ValueError`.
- `providers/_history.py` imports only `AgentMessage` and standard library names, so `runtime.py` import order is unaffected.

`OpenAICompatibleProvider`:

- `self._history_memo = WireHistoryMemo()` in `__init__`.
- `_history` builds each message's wire dict through the memo. The system-instruction entry is built per call.
- Variant: `(self.model, alias_key)`. `alias_key` is `None` when the profile is not `mistral`. For `mistral` it is the tuple of aliases for that message's own call ids or tool call id.
- Extract the current per-message body into `_wire_message(self, message, aliases)`.

`OllamaProvider`:

- `self._history_memo = WireHistoryMemo()` in `__init__`.
- Variant: `(self.model, resolved_tool_name)`, where the name is resolved as today for tool messages and `None` otherwise.
- `tool_names` is still collected from every assistant message on each call; it is cheap and feeds the variant.

Fragments are read-only. `_history` returns a new list each call that holds the cached dicts. Nothing downstream mutates them: the payload is encoded once by the transport.

Repository rules: no inline `#` comments, Google-style docstrings, PEP 585/604/695 types, JSON through `vertebra.utils.serializers`, no `Native*` names.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| Same message object on the next step | Fragment reused; `encode_json` not called again for it. |
| Equal but distinct message object | Miss; rebuilt; result equal. |
| `provider.model` reassigned between steps | Variant differs; replay-scoped fields are rebuilt. |
| Mistral alias for a call id changes when a new call arrives | Variant differs for the affected messages only. |
| Ollama tool message with no resolvable name | Raises `ValueError` as today; nothing is cached. |
| `build` raises | Exception propagates; nothing is cached. |
| More than 256 distinct messages | Oldest entries are evicted; results stay correct. |
| Two threads build the same message | Both build; one entry remains; both results are equal. |
| Message with pending-approval fields | The runtime passes a cleared copy each step, so it misses each step. This is correct and bounded by the LRU. |

## Public-Seam Test Blueprint

Add to `test_provider_chat.py`, using the existing fake client that captures request payloads:

1. `test_chat_history_is_identical_with_and_without_reuse` — run two model steps through `AgentRuntime` with a tool round whose output is a 16 KiB dict. Assert the second request's `messages` equals the list built by a fresh provider from the same transcript.
2. `test_chat_history_encodes_each_tool_result_once_per_turn` — wrap `vertebra.agent.providers.chat.encode_json` with a counting function through `monkeypatch`. Across three steps, assert each tool result and each tool-call argument set is encoded once.
3. `test_mistral_aliases_stay_correct_when_reused` — extend the existing Mistral handoff scenario by one more step that adds a foreign call id. Assert every `tool_call_id` and call `id` on the wire matches the alias map of a fresh provider.
4. `test_ollama_history_reuses_fragments_and_keeps_tool_names` — two steps with a tool result; assert payload equality with a fresh provider.
5. `test_wire_history_memo_is_bounded_and_identity_keyed` — direct unit test of `WireHistoryMemo`: capacity eviction, miss on an equal copy, variant separation, and no caching when `build` raises.
6. Existing tests in the file pass unchanged.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_provider_chat.py -q
uv run --no-sync ruff check src/py/vertebra/agent/providers src/py/tests/unit/agent/test_provider_chat.py
uv run --no-sync mypy src/py/vertebra/agent/providers/_history.py src/py/vertebra/agent/providers/chat.py src/py/vertebra/agent/providers/ollama.py
```

Measurement script, before and after: build a 60-message transcript with twenty 16 KiB tool results, keep the message objects, and time `provider._history(messages, "")` on its tenth call for both providers.

## Acceptance Criteria

- The tenth history build over an unchanged 60-message transcript is at least 3 times faster than before for both providers.
- Request payloads are equal to those of a fresh provider in every test.
- Before and after timings are recorded under Notes & Discoveries.

## Notes & Discoveries

Tenth `provider._history(messages, "")` call over an unchanged 60-message transcript (20 user, 20 assistant with one tool call, 20 tool results of 16.1 KiB encoded each), median of 200 fresh providers, CPython debug-extension environment on the development host:

| Provider | Before | After | Speedup |
| --- | --- | --- | --- |
| `OpenAICompatibleProvider(profile="vllm")` | 208.2 us | 19.7 us | 10.6x |
| `OpenAICompatibleProvider(profile="mistral")` | 225.8 us | 51.4 us | 4.4x |
| `OllamaProvider` | 207.5 us | 28.9 us | 7.2x |

- The Mistral figure keeps the per-call `_mistral_call_aliases` scan, which hashes every foreign call id with SHA-256 on each call. The memo does not cover it.
- In the existing Mistral handoff scenario, `sha256("call_from_openai")[:9]` already equals the incoming id `4eda23cab`, so `call_from_openai` is aliased at attempt 1. `test_mistral_aliases_stay_correct_when_reused` adds the attempt-1 alias as a later call id to move it to attempt 2.
- The Mistral test adds the foreign call id through a second `run_turn` on the same provider instance. A model step inside one turn can only add native call ids.
- An assistant message whose `provider_replay` belongs to another endpoint is copied by `AgentRuntime._filter_provider_replay` on every step, so it misses the memo each step. Tool and user messages around it are reused.
- `OllamaProvider._history` passes `functools.partial(self._wire_message, tool_name=name)` as the builder for tool messages; other roles share the bound method and one variant tuple.

[^chapter-spec]: [Chapter spec](../spec.md), section 2.8.
[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 6 item 8.
