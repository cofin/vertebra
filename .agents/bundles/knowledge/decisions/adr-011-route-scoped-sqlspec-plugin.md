---
type: Decision
title: 'ADR-011: Route-Scoped SQLSpec Session Teardown'
description: Resolve transaction policy per route and release sessions through the request DI context.
status: stable
tags:
- decisions
- adr
- sqlspec
- di
- concurrency
generated:
  by: flow/0.40.0
  at: '2026-12-13T15:48:03Z'
verified:
- by: agent:flow-docs
  at: '2026-12-13T15:48:03Z'
  commit: 3521f1f7
sources:
- id: plan-status
  resource: repo:src/py/vertebra/server/dispatch/handlers.py::_route_captures_response_status
  title: Route status capture at compilation
- id: scope-lifecycle
  resource: repo:src/py/vertebra/framework/di/_context.py::DIContext
  title: Request-scoped cleanup and error handling
- id: sql-native
  resource: repo:src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin
  title: Session acquisition, commit policy and teardown
- id: session-tests
  resource: repo:src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
  title: Guard, transaction, cancellation and cleanup coverage
---

# ADR-011: Route-Scoped SQLSpec Session Teardown

<!-- truth: start -->
- During handler compilation, `SQLSpecPlugin.route_requires_session_teardown` checks direct and transitive provider keys. A route or provider that accepts `DIContext` can acquire a session dynamically and also needs status capture [^plan-status][^sql-native].
- Only a checkout registers a teardown callback. Routes with no session dependency or dynamic access incur no SQLSpec hook, teardown or plugin lock [^sql-native].
- Each request owns its callbacks. Registration uses the scope's lock. There is no shared session map or app-wide transaction lock [^scope-lifecycle][^sql-native].
<!-- truth: end -->

## Context

Handlers, guards and nested dependencies can each acquire sessions. Transaction cleanup needs the handler’s effective status or the exception, even when a handler never runs.

## Decision

At checkout, bind the session's commit, rollback and context-manager exit methods in `_ActiveSessionHandle`. Register its sync or async closer on the request's `DIContext`. Run closers in reverse checkout order before generator cleanup [^sql-native][^scope-lifecycle].

The binding evaluates the handler’s status before response middleware or streaming. Autocommit covers 2xx results. `autocommit_include_redirect` also covers 3xx. Per-status overrides apply in either mode. In manual mode the caller commits explicitly. Replica sessions only exit their context [^sql-native].

A guard or handler exception triggers rollback on a transactional session even if an error handler later returns HTTP 200. A failed commit attempts rollback, preserves the commit error and still exits the manager [^session-tests].

## Alternatives Rejected

An app-wide `before_send` hook and locked session map would impose lookup and contention on unrelated requests. Middleware using a `ContextVar` would also run on every request and duplicate ownership already expressed by the DI scope.

## Consequences

Concurrent requests close independently, including on free-threaded builds. A standalone scope with no response status commits on clean exit unless the binding selects manual mode. A checkout racing with scope close must release the manager if it cannot register its callback [^sql-native][^session-tests].

[^plan-status]: `src/py/vertebra/server/dispatch/handlers.py::_route_captures_response_status` — Route status capture at compilation.
[^scope-lifecycle]: `src/py/vertebra/framework/di/_context.py::DIContext` — Request-scoped cleanup and error handling.
[^sql-native]: `src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin` — Session acquisition, commit policy and teardown.
[^session-tests]: `src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py` — Guard, transaction, cancellation and cleanup coverage.
