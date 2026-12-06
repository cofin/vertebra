---
type: Task
id: "ch01-databricks:t24"
chapter_id: ch01-databricks
title: "Implement DatabricksTokenProvider"
description: "Add DatabricksTokenProvider resolving bearer tokens from a callback, PAT, OAuth client credentials, environment, config file, or an explicit CLI provider, with a thread-safe refresh cache."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t23"
read_set:
  - "src/py/vertebra/db/driver/_cloud_auth.py:1-60"
  - "src/py/vertebra/db/adapters/databricks/_cli.py:1-60"
files:
  - src/py/vertebra/db/adapters/databricks/auth.py
tests:
  - src/py/tests/unit/db/adapters/databricks/test_auth.py
estimated_loc: 290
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
    title: "Stdlib HTTP, configparser, and locking conventions"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "Requirement REQ-13"
  - id: cleanup-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "R5 Python layout, R7 mirrored tests, and R8 lint rules"
tags:
  - databricks
  - auth
  - oauth
  - python
---

# Implement DatabricksTokenProvider

## Objective & Scope Boundary

Add `src/py/vertebra/db/adapters/databricks/auth.py` with `DatabricksTokenProvider` (`REQ-13`) [^root-spec] [^cloud-auth]. CLI execution comes from `_cli.py` (`t23`), and unit tests live at `src/py/tests/unit/db/adapters/databricks/test_auth.py` [^cleanup-spec].

## Bounded Read Manifest

- `src/py/vertebra/db/driver/_cloud_auth.py:1-60` — `urllib.request`, `configparser`, `threading`, `decode_json` conventions [^cloud-auth].
- `src/py/vertebra/db/adapters/databricks/_cli.py:1-60` — `cli_argv`, `parse_cli_output`, `run_cli_token_command`, `DatabricksCliProvider`.

## Symbol & Signature Contracts

- Module and class ordering follow R5: docstring, imports, `TYPE_CHECKING`, `__all__` sorted per `RUF022`, public symbols, private helpers; class ordered as `__slots__`, `__init__`, properties, public methods, private methods; no `PLC0415`, no `BLE001`/`S110`/`S112`, Pyright unnecessary rules clean, and complexity split into small helper methods [^cleanup-spec].
- Constants: `DEFAULT_OAUTH_SCOPE = "all-apis"`, `DEFAULT_OAUTH_TIMEOUT_SECONDS = 10.0`, `DEFAULT_EXPIRY_MARGIN_SECONDS = 60.0`.
- `type DatabricksAuthType = Literal["auto", "pat", "oauth-m2m", "env", "config-file", "cli", "callback"]`.
- `class DatabricksTokenProvider` with `__slots__`:

```python
def __init__(
    self,
    *,
    host: str,
    auth_type: DatabricksAuthType = "auto",
    token: str | None = None,
    client_id: str | None = None,
    client_secret: str | None = None,
    oauth_scope: str = DEFAULT_OAUTH_SCOPE,
    config_file: str | Path | None = None,
    config_profile: str | None = None,
    cli_provider: DatabricksCliProvider | None = None,
    cli_timeout_s: float = DEFAULT_CLI_TIMEOUT_SECONDS,
    oauth_timeout_s: float = DEFAULT_OAUTH_TIMEOUT_SECONDS,
    expiry_margin_s: float = DEFAULT_EXPIRY_MARGIN_SECONDS,
    token_callback: Callable[..., str] | None = None,
    ca_pem: bytes | None = None,
    environ: Mapping[str, str] | None = None,
) -> None: ...
```

- `get_token(self, *, force_refresh: bool = False) -> str`, `clear_cache(self) -> None`, `make_callback(self) -> Callable[[bool], str]`, and `is_static(self) -> bool` (`True` only for a resolved PAT).

## Edge Cases & Error Semantics

- **`auto` precedence:**
  1. `token_callback`, 0-arg or 1-arg (`force_refresh`), detected with `inspect.signature`.
  2. Explicit `token`.
  3. Explicit `client_id` + `client_secret` (OAuth M2M).
  4. `environ`: `DATABRICKS_TOKEN`, else `DATABRICKS_CLIENT_ID` + `DATABRICKS_CLIENT_SECRET`.
  5. Config file (`config_file`, else `DATABRICKS_CONFIG_FILE`, else `~/.databrickscfg`) and profile (`config_profile`, else `DATABRICKS_CONFIG_PROFILE`, else `DEFAULT`): `token`, else `client_id` + `client_secret`.
  6. `cli_provider`, only when set or when `auth_type == "cli"`. Ambient CLIs never run implicitly.
- **OAuth:** `POST {host}/oidc/v1/token` with form body `grant_type=client_credentials&scope=<scope>` and HTTP Basic auth. Read `access_token` and `expires_in` from a response capped at `1 MiB`. `ca_pem` uses `ssl.create_default_context(cadata=...)`; `http://` hosts are allowed for loopback tests.
- **Cache:** a `threading.Lock` guards the cached token. Refresh when within `expiry_margin_s` of expiry or on `force_refresh`. CLI tokens without expiry use `DEFAULT_CLI_FALLBACK_TTL_SECONDS`.
- Non-positive timeouts, blank tokens, and CRLF tokens raise `ImproperConfigurationError`.
- Google-style docstrings and no inline `#` comments.

## Public-Seam Test Blueprint

In `src/py/tests/unit/db/adapters/databricks/test_auth.py`:

1. PAT resolution wins over env and config values; blank and CRLF tokens fail.
2. OAuth against a loopback `/oidc/v1/token`: Basic auth header, form body, cache reuse, pre-expiry refresh, and `force_refresh=True` bypass.
3. Environment resolution through an injected `environ`.
4. Config file `DEFAULT` and named profiles from `tmp_path`, for `token` and client credentials.
5. 0-arg and 1-arg callbacks through `make_callback()`.
6. `cli_provider="gcloud"` with `run_cli_token_command` monkeypatched returns the parsed token and caches it.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/adapters/databricks/test_auth.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/databricks/auth.py src/py/tests/unit/db/adapters/databricks/test_auth.py
uv run --no-sync mypy src/py/vertebra/db/adapters/databricks/auth.py
```

## Acceptance Criteria

- The six sources follow the precedence above and cache under a lock.
- Module layout, `__all__`, and complexity comply with R5/R8; `pytest`, `ruff check`, and `mypy` exit `0`.

## Notes & Discoveries

None yet.

[^cloud-auth]: `src/py/vertebra/db/driver/_cloud_auth.py` — Cloud token provider conventions.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — Requirement REQ-13.
[^cleanup-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — R5 Python layout, R7 mirrored tests, and R8 lint rules.
