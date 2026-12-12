---
type: Task
id: "perf-headroom:ch09:t20"
chapter_id: ch09-rust-removals
title: Correct HTTP knowledge text
description: Rewrite the HTTP domain and architecture chapters so they name resolve_method, handle_buffered_with_peer, the current InFlightRequests methods, and ResponseReaderRegistry instead of the removed twins, and drop the deleted benchmark helper module.
status: stable
state: pending
priority: P3
verification_strategy: doc_sync
worksheet_format: compact
depends_on: ["perf-headroom:ch09:t08", "perf-headroom:ch09:t09", "perf-headroom:ch09:t10", "perf-headroom:ch09:t11", "perf-headroom:ch09:t12", "perf-headroom:ch09:t13"]
read_set:
  - .agents/bundles/knowledge/domains/http/server-and-dispatch.md
  - .agents/bundles/knowledge/architecture/http/ingress-and-routing.md
  - .agents/bundles/knowledge/architecture/http/batching-dispatch-and-backpressure.md
  - .agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md
files:
  - .agents/bundles/knowledge/domains/http/server-and-dispatch.md
  - .agents/bundles/knowledge/architecture/http/ingress-and-routing.md
  - .agents/bundles/knowledge/architecture/http/batching-dispatch-and-backpressure.md
  - .agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md
tests: []
estimated_loc: 35
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: http-domain
    resource: repo:.agents/bundles/knowledge/domains/http/server-and-dispatch.md
    title: "HTTP domain chapter"
  - id: ingress
    resource: repo:.agents/bundles/knowledge/architecture/http/ingress-and-routing.md
    title: "Ingress and routing chapter"
  - id: batching
    resource: repo:.agents/bundles/knowledge/architecture/http/batching-dispatch-and-backpressure.md
    title: "Batching and backpressure chapter"
  - id: offload
    resource: repo:.agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md
    title: "Protocol and offload modules chapter"
  - id: http-routing
    resource: repo:src/rs/vertebra-http/src/routing.rs::Router
    title: "Router after the lookup removal"
tags: [knowledge, http]
---

# ch09:t20 — Correct HTTP Knowledge Text

## Objective & Scope Boundary

After ch09:t08 to ch09:t13, four HTTP chapters still name removed items (R9.7). This task rewrites those sentences against the code as it stands.[^http-routing] It changes no other text, and leaves the client-identity and WebSocket mount descriptions alone.

ch06 edits `ingress-and-routing.md` and `protocol-and-offload-modules.md` first in the stack. This task rebases on ch06's text and changes only the sentences listed below. The `Router` row and the route-loading bullets already describe `Router::from_table`, the crate-private `RouteEntry`, and the longest-prefix mount list; those clauses stay, and only the lookup method names and `RouterError` change.

## Bounded Read Manifest

Each file under `files`, at the lines that match:

```bash
grep -nw -e handle_buffered -e lookup_method -e RouterError -e spawn_response_readers \
  -e complete -e sweep_expired -e sweep_for_worker <file>
grep -n 'benches/support' <file>
```

## Contracts & Edge Cases

| File | Sentence | Present-tense content |
| --- | --- | --- |
| `domains/http/server-and-dispatch.md`[^http-domain] | Crate-root re-export sentence | Drop `RouterError`. |
| same | `response.rs` table row | `handle_buffered_with_peer` in place of `handle_buffered`. |
| same | `Router` table row | `Router` / `RouteMatch` / `RouteResolution` (`Matched`, `NotFound`, `MethodNotAllowed`); `from_table`, `resolve_method`, and `allowed_methods`. Keep the rest of the row as it stands. |
| same | `InFlightRequests` row | Method list `insert`, `insert_with_now`, `take_completed`, `take_completed_with_worker`, `take_expired`, `take_expired_with_worker`, `take_for_worker`, `in_flight`. |
| same | `ResponseReaderRegistry` row | Drop `/ spawn_response_readers`; add `join_all` to the lifecycle list. |
| same | `dispatch_direct_vec` row | "Pushes drained `Vec<PendingRequest>` batches through the Direct-mode `mpsc::Sender<Batch>`." The clause naming `benches/support/mod.rs` and its helpers goes. |
| `architecture/http/ingress-and-routing.md`[^ingress] | Pipeline intro, HTTP/3 bullet, dispatch intro | `handle_buffered_with_peer` in place of `handle_buffered`. |
| same | Step 11, Route Lookup | "`Router::resolve_method` returns `Matched` with a `HandlerId`, `NotFound` (`404`), or `MethodNotAllowed` (`405` with `allow`)." |
| `architecture/http/batching-dispatch-and-backpressure.md`[^batching] | Mermaid node | `Router["Router::resolve_method"]`. |
| `architecture/http/protocol-and-offload-modules.md`[^offload] | Each mention of `handle_buffered` | `handle_buffered_with_peer` in place of `handle_buffered`. |
| same | `dispatcher/direct.rs` row | First cell names only `dispatcher/direct.rs`; second cell is `dispatch_direct_vec`; the third cell stays "Direct-mode channel producer for `DispatchBackend::Direct`". |

`-w complete` and `-w sweep_expired` also match the production `Dispatcher`, `BridgeCorrelation`, and `ShmDispatcher` methods. Rewrite a hit only when it describes `InFlightRequests`.

Keep every existing footnote id.

## Test Matrix

No code tests. The searches below are the check.

## Verification

```bash
source .tmp/bench-env.sh
grep -rnw -e handle_buffered -e lookup_method -e RouterError -e spawn_response_readers -e sweep_for_worker \
  -e compress_response_body -e RequestTags -e AdaptiveWorkerConfig -e DirectWorkerPool -e run_adaptive_worker \
  .agents/bundles/knowledge .agents/bundles/product
grep -rn -e 'Router::lookup\b' -e 'benches/support' .agents/bundles/knowledge .agents/bundles/product
flow okf validate
```

## Acceptance Criteria

- Both searches print nothing.
- `flow okf validate` reports no finding for the four files.

[^http-domain]: repo:.agents/bundles/knowledge/domains/http/server-and-dispatch.md
[^ingress]: repo:.agents/bundles/knowledge/architecture/http/ingress-and-routing.md
[^batching]: repo:.agents/bundles/knowledge/architecture/http/batching-dispatch-and-backpressure.md
[^offload]: repo:.agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md
[^http-routing]: repo:src/rs/vertebra-http/src/routing.rs::Router
