---
type: Task
id: "ch04-sybase:t04"
chapter_id: ch04-sybase
title: "Capture golden Sybase wire fixtures from the real container"
description: "Add a socket-proxy capture script that records the LOGIN exchange and a multi-type SELECT reply from datagrip/sybase:16.0 into committed byte fixtures."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch04-sybase:t01"
read_set:
  - ".venv/lib/python3.12/site-packages/pytest_databases/docker/sybase.py::provide_sybase_service"
  - ".venv/lib/python3.12/site-packages/pytest_databases/docker/sybase.py::exec_isql"
files:
  - tools/scripts/capture_sybase_fixtures.py
  - src/rs/vertebra-sybase/tests/fixtures/README.md
  - src/rs/vertebra-sybase/tests/fixtures/*.bin
tests: []
estimated_loc: 200
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: pytest-databases-sybase
    resource: https://github.com/litestar-org/pytest-databases/blob/main/pytest_databases/docker/sybase.py
    title: "Sybase container service (datagrip/sybase:16.0, port 5000)"
  - id: go-dblib-login
    resource: https://github.com/SAP/go-dblib/blob/main/tds/loginConfig.go
    title: "Apache-2.0 TDS 5.0 login record field order and widths"
  - id: go-dblib-auth
    resource: https://github.com/SAP/go-dblib/blob/main/tds/login.go
    title: "Apache-2.0 ENCRYPT4 negotiation and LOGPWD3, REMPWD3, SYMKEY replies"
tags:
  - sybase
  - testing
  - fixtures
  - tds5
---

# Capture golden Sybase wire fixtures from the real container

## Objective & Scope Boundary

Record real Sybase TDS 5.0 bytes once so the login encoder, token parser, codecs, and loopback tests check against server truth instead of hand-built frames. The reference client is SAP `isql` inside the container, so the captured LOGIN record also shows the vendor field layout. [^pytest-databases-sybase] [^go-dblib-login] [^go-dblib-auth]

## Bounded Read Manifest

- `.venv/lib/python3.12/site-packages/pytest_databases/docker/sybase.py::provide_sybase_service`
- `.venv/lib/python3.12/site-packages/pytest_databases/docker/sybase.py::exec_isql`

## Contracts & Edge Cases

- `tools/scripts/capture_sybase_fixtures.py` (Google docstrings, no inline `#` comments):
  - Start the container with `pytest_databases.docker.sybase.provide_sybase_service` (`datagrip/sybase:16.0`, port `5000`, startup timeout `300`). The image is `amd64`-only and `provide_sybase_service` takes no platform argument, so the script first pulls it with `docker.from_env().images.pull("datagrip/sybase", tag="16.0", platform="linux/amd64")`; the run then reuses the local `amd64` image.
  - Run a plain TCP proxy on the host that forwards to the container port and records each direction as raw bytes.
  - Run `isql` inside the container through `container.exec_run`, using a temporary interfaces file that points at the host proxy through the container's default gateway. Exit non-zero with a clear message when the proxy is unreachable.
  - Split each recording at TDS message boundaries (`STATUS_EOM`): the login exchange ends at the reply message carrying the final `TDS_DONE`; the next request/reply pair is the query.
  - Session 1 (plain login) writes `login_plain_client.bin`, `login_plain_server.bin`, `select_types_client.bin`, and `select_types_server.bin`.
  - Session 2 runs `isql -X` (client password encryption) and writes `login_encrypt_client.bin` and `login_encrypt_server.bin` with every round trip of the negotiation.
  - The query is `SELECT CAST(7 AS INT) AS i, CAST(-12.34 AS NUMERIC(10,2)) AS n, CONVERT(MONEY, -1.0) AS m, CAST('hé' AS UNIVARCHAR(8)) AS u, CAST('x' AS UNITEXT) AS ut, CAST('2026-12-05 12:34:56.789012' AS BIGDATETIME) AS bdt, CAST('12:34:56.123456' AS BIGTIME) AS bt, CAST(NULL AS VARCHAR(8)) AS v, CAST(1 AS BIT) AS b`.
- `src/rs/vertebra-sybase/tests/fixtures/README.md` records the image tag, capture date, `isql` version, the exact query, the file list, and what each file shows: the LOGIN record length, whether the server sent `TDS_ROWFMT2` or `TDS_ROWFMT`, the message id the server sends after `TDS_LOG_NEGOTIATE`, the format of `UNITEXT` (`UNITEXT` or `IMAGE` with usertype `36`), and the `BIGDATETIMEN`/`BIGTIMEN` format bytes. It also states the regeneration command.
- When the negotiation message id is not `TDS_MSG_SEC_ENCRYPT4` (`35`), record it in the README and route the difference through `/flow:revise` before `t18` starts.
- Fixtures contain only the throwaway container password; never capture other credentials.
- Execution path: on an `arm64` dev host the container runs under Docker Desktop `linux/amd64` emulation, which is acceptable for a one-time recording; any `amd64` machine also works. If the server or `isql` fails to start under emulation, run the capture on an `amd64` host. The `.bin` fixtures are committed before `t08` starts, so every later task runs offline.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Plain login captured | `login_plain_*.bin` | Client starts with packet type `0x02`; server reply ends with a final `TDS_DONE` |
| Encrypted login captured | `login_encrypt_*.bin` | Server reply carries `TDS_LOGINACK` status `7` and a `TDS_MSG` token |
| Query captured | `select_types_server.bin` | Starts with `TDS_ROWFMT2` (`0x61`) or `TDS_ROWFMT` (`0xEE`) and contains one `TDS_ROW` |
| Proxy unreachable | No gateway route | Script exits non-zero with a clear message |

## Verification

```bash
uv run --no-sync ruff check tools/scripts/capture_sybase_fixtures.py
uv run --no-sync mypy tools/scripts/capture_sybase_fixtures.py
uv run --no-sync python tools/scripts/capture_sybase_fixtures.py --out src/rs/vertebra-sybase/tests/fixtures
uv run --no-sync python -c "import pathlib; d = pathlib.Path('src/rs/vertebra-sybase/tests/fixtures'); names = ['login_plain_client', 'login_plain_server', 'login_encrypt_client', 'login_encrypt_server', 'select_types_client', 'select_types_server']; assert all((d / f'{n}.bin').stat().st_size > 8 for n in names); assert (d / 'login_plain_client.bin').read_bytes()[0] == 0x02"
```

## Acceptance Criteria

- [ ] Six `.bin` fixtures and the fixture `README.md` exist under `src/rs/vertebra-sybase/tests/fixtures/`.
- [ ] The README records the LOGIN record length, row format token, negotiation message id, `UNITEXT` format, and `BIGDATETIMEN`/`BIGTIMEN` format bytes.
- [ ] The capture script passes Ruff and Mypy.

[^pytest-databases-sybase]: `https://github.com/litestar-org/pytest-databases/blob/main/pytest_databases/docker/sybase.py` — Sybase container service (datagrip/sybase:16.0, port 5000).
[^go-dblib-login]: `https://github.com/SAP/go-dblib/blob/main/tds/loginConfig.go` — Apache-2.0 TDS 5.0 login record field order and widths.
[^go-dblib-auth]: `https://github.com/SAP/go-dblib/blob/main/tds/login.go` — Apache-2.0 ENCRYPT4 negotiation and LOGPWD3, REMPWD3, SYMKEY replies.
