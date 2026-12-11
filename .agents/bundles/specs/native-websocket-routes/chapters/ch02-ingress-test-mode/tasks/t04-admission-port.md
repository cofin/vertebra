---
type: Task
id: "native-websocket-routes:ch02:t04"
chapter_id: ch02-ingress-test-mode
title: Admission port and shared vectors
description: Port the Rust realtime admission order into vertebra.testing._ingress_admission, add the shared JSON admission vectors, and assert every vector against the Python port.
status: draft
state: completed
priority: P2
verification_strategy: tdd
worksheet_format: full
depends_on: ["native-websocket-routes:ch02:t03"]
read_set:
  - .agents/bundles/specs/native-websocket-routes/chapters/ch02-ingress-test-mode/spec.md
  - src/rs/vertebra-http/src/realtime.rs
  - src/rs/vertebra-http/src/config.rs
  - src/py/vertebra/framework/realtime_auth.py
  - src/py/vertebra/testing/_ingress_ops.py
files:
  - src/py/vertebra/testing/_ingress_admission.py
  - src/rs/vertebra-http/tests/fixtures/realtime_admission.json
  - src/py/tests/unit/testing/test_ingress_admission.py
tests:
  - src/py/tests/unit/testing/test_ingress_admission.py
estimated_loc: 240
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: c7ad9da3898ad33dbb5edb0699fd82f80d77622b
last_verified_at: 2026-12-11T17:16:53Z
last_verified_commit: ef917a9bb4007ebe356f807e9340d6ca8797c9b6
verification_evidence: "pytest test_ingress_admission.py test_ingress_ops.py: 52 passed (28 vectors); ruff, mypy, pyright clean"
sources:
  - id: realtime-ingress
    resource: repo:src/rs/vertebra-http/src/realtime.rs
    title: "admit_upgrade, valid_topic, origin_allowed, parse_offer, open_headers"
  - id: mount-config
    resource: repo:src/rs/vertebra-http/src/config.rs::RealtimeMountConfig
    title: "Mount config keys the vectors use"
  - id: live-mount
    resource: repo:src/py/vertebra/framework/realtime_auth.py::LiveStateTicketMount
    title: "ingress_config"
tags: [testing, realtime, ingress, conformance]
---

## Objective & Scope Boundary

Mirror the extracted Rust `admit_upgrade` (ch02:t01) in Python [^realtime-ingress], plus the topic match and open-header filtering. The vectors are shared with ch02:t05.

## Bounded Read Manifest

- `realtime.rs`: `admit_upgrade`, `valid_topic`, `origin_allowed`, `parse_offer`, `well_formed_ticket`, `ticket_digest`, `has_bearer_authorization`, `open_headers`, mount matching.
- `config.rs`: `RealtimeMountConfig` fields [^mount-config].
- `realtime_auth.py`: `ingress_config` [^live-mount].
- `_ingress_ops.py`: `IngressGrantTable` (t03).

## Symbol & Signature Contracts

```python
class IngressMountConfig(msgspec.Struct, frozen=True):
    path_prefix: str
    audience: str
    origins: tuple[str, ...]
    protocols: tuple[str, ...]
    socket_credentials: bool
    cookie_credentials: bool
    recheck_ms: int
    max_pending: int
    allow_insecure_loopback: bool

class Admission(msgspec.Struct, frozen=True):
    topic: str
    origin: str | None
    selected: str | None
    session: bytes | None
    open_headers: tuple[tuple[str, str], ...]

def match_ingress_mount(mounts: Sequence[IngressMountConfig], path: str) -> tuple[IngressMountConfig, str] | None: ...
def admit_upgrade(mount: IngressMountConfig, topic: str, headers: Sequence[tuple[str, str]], *,
                  secure: bool, bind_is_loopback: bool, grants: IngressGrantTable) -> Admission | int: ...
```

- `admit_upgrade` returns the HTTP status or an `Admission`, in the Rust order: transport, origin, offer, ticket or credentials.
- `open_headers` drop `sec-websocket-protocol`. The ticket path also drops `authorization` and `cookie`. The credential path keeps `cookie` only with `cookie_credentials` and an origin.
- Topic rule: `[A-Za-z0-9_][A-Za-z0-9_.:-]{0,127}`; an invalid topic is no match.

Vector file shape: a JSON list of cases with `name`, `mount` (the `ingress_config` keys), `path`, `headers`, `secure`, `bind_is_loopback`, `grants` (records with `ticket` instead of `digest`), `now_ms`, and `expect`: `{"match": false}` when no mount matches `path`, `{"status": int}` for a rejection, or `{"topic", "origin", "selected", "session_hex"}` for an admission. Keep each case on a few lines.

## Edge Cases & Error Semantics

Cover at least 16 cases: each status in ch02:t01's table, origin absent and duplicated, a short ticket, two tickets, server-order protocol selection, a binding mismatch that spends the grant, an expired grant, socket credentials with bearer and with cookie, and an invalid topic and a path outside every prefix, both as `{"match": false}`.

## Public-Seam Test Blueprint

| Test | Asserts |
| --- | --- |
| `test_admission_vectors` | Parametrized over the JSON file; `match_ingress_mount` returns `None` for `{"match": false}`, otherwise exact status or admission fields |
| `test_open_headers_filtering` | Ticket and credential header sets |
| `test_match_ingress_mount_longest_prefix_and_topic` | Prefix and topic split |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/testing/_ingress_admission.py src/py/tests/unit/testing/test_ingress_admission.py
uv run --no-sync ruff format --check src/py/vertebra/testing/_ingress_admission.py src/py/tests/unit/testing/test_ingress_admission.py
uv run --no-sync mypy src/py/vertebra/testing/_ingress_admission.py
uv run --no-sync pytest src/py/tests/unit/testing/test_ingress_admission.py src/py/tests/unit/testing/test_ingress_ops.py -q --tb=short
```

## Acceptance Criteria

- Every vector passes in Python.
- The vector file is plain JSON with no Python-specific values.

## Notes & Discoveries

The vector file holds 28 cases. Each case runs one upgrade, so `test_binding_mismatch_spends_grant` covers the retry after a mismatch.

[^realtime-ingress]: repo:src/rs/vertebra-http/src/realtime.rs
[^mount-config]: repo:src/rs/vertebra-http/src/config.rs::RealtimeMountConfig
[^live-mount]: repo:src/py/vertebra/framework/realtime_auth.py::LiveStateTicketMount
