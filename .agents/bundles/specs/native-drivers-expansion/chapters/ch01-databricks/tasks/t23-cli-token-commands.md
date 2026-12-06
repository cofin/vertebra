---
type: Task
id: "ch01-databricks:t23"
chapter_id: ch01-databricks
title: "Implement CLI token commands"
description: "Add run_cli_token_command with subprocess timeouts and process-group kill, plus output parsers for the databricks, az, and gcloud CLIs."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/db/driver/_cloud_auth.py:1-60"
  - "src/py/vertebra/typing.py:1-40"
files:
  - src/py/vertebra/db/adapters/databricks/_cli.py
tests:
  - src/py/tests/unit/db/adapters/databricks/__init__.py
  - src/py/tests/unit/db/adapters/databricks/test_cli.py
estimated_loc: 230
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: cloud-auth
    resource: src/py/vertebra/db/driver/_cloud_auth.py
    title: "Existing cloud token provider conventions"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "Requirement REQ-13 and the CLI subprocess failure mode"
  - id: cleanup-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "R5 Python layout, R7 mirrored tests, and R8 lint rules"
tags:
  - databricks
  - auth
  - python
---

# Implement CLI token commands

## Objective & Scope Boundary

Add `src/py/vertebra/db/adapters/databricks/_cli.py` for CLI-sourced bearer tokens with enforced timeouts (`REQ-13`) [^root-spec] [^cloud-auth], and initialize the mirrored test package `src/py/tests/unit/db/adapters/databricks/__init__.py` with `test_cli.py` [^cleanup-spec].

No production `__init__.py` yet; PEP 420 namespace imports let tests import the module until `t29` adds it.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/_cloud_auth.py:1-60` — Stdlib, `decode_json`, and error conventions [^cloud-auth].
- `src/py/vertebra/typing.py:1-40` — `ImproperConfigurationError` import seam.

## Contracts & Edge Cases

- Module layout follows R5: docstring, imports, `TYPE_CHECKING`, `__all__` sorted per `RUF022`, public symbols, private helpers; no function-scoped imports (`PLC0415`), no `BLE001`/`S110`/`S112`, Pyright unnecessary-check rules clean, and complexity within workspace limits [^cleanup-spec].
- `AZURE_DATABRICKS_RESOURCE_ID: Final[str] = "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d"`.
- `DEFAULT_CLI_TIMEOUT_SECONDS: Final[float] = 15.0`; `DEFAULT_CLI_FALLBACK_TTL_SECONDS: Final[float] = 300.0`.
- `type DatabricksCliProvider = Literal["databricks", "az", "gcloud"]`.
- `class CliToken(NamedTuple)`: `token: str`, `expires_at: float | None` (epoch seconds).
- `def run_cli_token_command(argv: Sequence[str], *, timeout_s: float) -> str` runs `subprocess.Popen` with `shell=False` and `start_new_session=True` on POSIX. On `TimeoutExpired` it kills the process group and reaps the child. Timeout or non-zero exit raises `OperationalError` without stdout text [^root-spec].
- `def cli_argv(provider: DatabricksCliProvider, host_url: str) -> list[str]`:
  - `databricks`: `["databricks", "auth", "token", "--host", host_url]`.
  - `az`: `["az", "account", "get-access-token", "--resource", AZURE_DATABRICKS_RESOURCE_ID, "--output", "json"]`.
  - `gcloud`: `["gcloud", "auth", "print-access-token"]`.
- `def parse_cli_output(provider, stdout: str) -> CliToken`: `databricks` JSON `access_token` plus ISO-8601 `expiry`; `az` JSON `accessToken` plus `expires_on` epoch or `expiresOn`; `gcloud` stripped single line with `expires_at = None`.
- `timeout_s <= 0` raises `ImproperConfigurationError`.
- Empty, whitespace-only, or CRLF-containing tokens raise `ImproperConfigurationError`.
- Google-style docstrings and no inline `#` comments.

## Test Matrix

| Case | Expected Result |
| --- | --- |
| `parse_cli_output` for `databricks`, `az` (both expiry keys), `gcloud` | Token and expiry parsed |
| Hung child (`python -c "import time; time.sleep(30)"`) with `timeout_s=0.1` | `OperationalError` within 2 s; child reaped |
| Non-zero exit after printing a token | `OperationalError` whose text omits the token |
| `timeout_s=0` | `ImproperConfigurationError` |
| Token containing `\r\n` | `ImproperConfigurationError` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/adapters/databricks/test_cli.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/databricks/_cli.py src/py/tests/unit/db/adapters/databricks/test_cli.py
uv run --no-sync mypy src/py/vertebra/db/adapters/databricks/_cli.py
```

## Acceptance Criteria

- Hung CLI children die within the timeout and leave no orphans.
- `pytest`, `ruff check`, and `mypy` exit `0`.

[^cloud-auth]: `src/py/vertebra/db/driver/_cloud_auth.py` — Cloud token provider conventions.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — Requirement REQ-13.
[^cleanup-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — R5 Python layout, R7 mirrored tests, and R8 lint rules.
