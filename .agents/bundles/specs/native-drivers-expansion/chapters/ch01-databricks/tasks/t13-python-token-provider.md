---
type: Task
id: "ch01-databricks:t13"
chapter_id: ch01-databricks
title: "Implement Python bearer-token provider and CLI timeout tests"
description: "Add DatabricksTokenProvider supporting PAT, OAuth client-credentials /oidc/v1/token, env/config files, and CLI commands with subprocess timeouts."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/db/driver/_cloud_auth.py:1-60"
  - "src/py/vertebra/typing.py:1-40"
files:
  - src/py/vertebra/db/adapters/databricks/auth.py
tests:
  - src/py/tests/unit/db/test_databricks_auth.py
estimated_loc: 225
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: cloud-auth
    resource: src/py/vertebra/db/driver/_cloud_auth.py
    title: "Existing cloud IAM token provider conventions"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "Requirement REQ-13 Python token provider"
tags:
  - databricks
  - auth
  - oauth
  - python
---

# Implement Python bearer-token provider and CLI timeout tests

## Objective & Scope Boundary

Create `src/py/vertebra/db/adapters/databricks/auth.py` implementing `DatabricksTokenProvider` with thread-safe pre-expiry caching across PAT, OAuth 2.0 M2M client credentials (`/oidc/v1/token`), environment variables, INI config files (`~/.databrickscfg`), custom callbacks, and CLI commands (`databricks`, `az`, `gcloud`) with subprocess timeouts (`REQ-13`).

Do not create `src/py/vertebra/db/adapters/databricks/__init__.py` in this task; Python PEP 420 namespace imports let tests import `vertebra.db.adapters.databricks.auth` directly until `t17` adds `__init__.py`.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/_cloud_auth.py:1-60` — Stdlib `urllib.request`, `configparser`, `threading`, and `decode_json` conventions.
- `src/py/vertebra/typing.py:1-40` — `ImproperConfigurationError` import seam.

## Symbol & Signature Contracts

- Constants:
  - `AZURE_DATABRICKS_RESOURCE_ID: Final[str] = "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d"`
  - `DEFAULT_OAUTH_SCOPE: Final[str] = "all-apis"`
  - `DEFAULT_OAUTH_TIMEOUT_SECONDS: Final[float] = 10.0`
  - `DEFAULT_CLI_TIMEOUT_SECONDS: Final[float] = 15.0`
  - `DEFAULT_EXPIRY_MARGIN_SECONDS: Final[float] = 60.0`
  - `DEFAULT_CLI_FALLBACK_TTL_SECONDS: Final[float] = 300.0`
- Type aliases (PEP 695):
  - `type DatabricksAuthType = Literal["auto", "pat", "oauth-m2m", "env", "config-file", "cli", "callback"]`
  - `type DatabricksCliProvider = Literal["databricks", "az", "gcloud"]`
- `class DatabricksTokenProvider`:
  - `__slots__ = (...)`
  - Constructor signature:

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
  - `def get_token(self, *, force_refresh: bool = False) -> str`
  - `def clear_cache(self) -> None`
  - `def make_callback(self) -> Callable[[bool], str]` (returns a closure calling `self.get_token(force_refresh=force_refresh)` suitable for `vertebra._databricks`).
- Standalone helper:
  - `def run_cli_token_command(argv: Sequence[str], *, timeout_s: float) -> str`. Runs `subprocess.Popen` with `shell=False` and `start_new_session=True` on POSIX. Kills the process group on `TimeoutExpired` and reaps the child. Raises `OperationalError` on timeout or non-zero exit without embedding stdout tokens.

## Edge Cases & Error Semantics

- **Precedence in `auth_type == "auto"`:**
  1. `token_callback` (supports both 0-arg `() -> str` and 1-arg `(force_refresh: bool) -> str` inspected via `inspect.signature`).
  2. Explicit `token` (PAT).
  3. Explicit `client_id` and `client_secret` (OAuth M2M at `{base_url}/oidc/v1/token`).
  4. `environ` variables: `DATABRICKS_TOKEN`, else `DATABRICKS_CLIENT_ID` + `DATABRICKS_CLIENT_SECRET`.
  5. Config file (`config_file` or `DATABRICKS_CONFIG_FILE` or `~/.databrickscfg`, profile `config_profile` or `DATABRICKS_CONFIG_PROFILE` or `"DEFAULT"`): reads `token`, else `client_id` + `client_secret`.
  6. `cli_provider` when explicitly set (`databricks`, `az`, or `gcloud`). Never run ambient CLI tools implicitly unless `cli_provider` is specified or `auth_type == "cli"`.
- **OAuth `/oidc/v1/token`:** Sends `application/x-www-form-urlencoded` (`grant_type=client_credentials&scope=...`) with HTTP Basic auth (`base64(client_id:client_secret)`). Parses JSON `access_token` and `expires_in` (`<= 1 MiB` response cap) and caches under `threading.Lock`. Supports `ca_pem` via `ssl.create_default_context(cadata=...)` and `http://` loopback URLs.
- **CLI parsing:**
  - `databricks`: `["databricks", "auth", "token", "--host", base_url]` -> JSON `access_token` + optional ISO-8601 `expiry`.
  - `az`: `["az", "account", "get-access-token", "--resource", AZURE_DATABRICKS_RESOURCE_ID, "--output", "json"]` -> JSON `accessToken` + optional `expires_on` epoch or `expiresOn`.
  - `gcloud`: `["gcloud", "auth", "print-access-token"]` -> stripped single-line stdout.
- Reject empty, whitespace-only, or CRLF-containing tokens with `ImproperConfigurationError`.
- Reject `cli_timeout_s <= 0` or `oauth_timeout_s <= 0` at initialization with `ImproperConfigurationError`.
- Zero inline `#` comments in Python code; use Google-style docstrings.

## Public-Seam Test Blueprint

In `src/py/tests/unit/db/test_databricks_auth.py`:

1. Explicit PAT resolution, blank/CRLF rejection, and precedence over env/config-file values.
2. OAuth M2M client-credentials exchange against a local `http.server` `/oidc/v1/token` loopback server: verifies Basic auth header, form body, cache reuse before expiry, pre-expiry refresh, and `force_refresh=True` bypass.
3. Environment variable resolution (`DATABRICKS_TOKEN` and `DATABRICKS_CLIENT_ID`+`DATABRICKS_CLIENT_SECRET`) with isolated `environ` mapping.
4. `~/.databrickscfg` INI parsing using `tmp_path` with `DEFAULT` and named profiles (`token` and OAuth client credentials).
5. Custom 0-arg and 1-arg callbacks via `make_callback()`.
6. CLI token commands for `databricks` JSON, `az` JSON, and `gcloud` plain text, plus a real hung Python subprocess (`sleep 30`) killed promptly when `cli_timeout_s=0.1` raising `OperationalError`.
7. Non-zero CLI exit code raises `OperationalError` without leaking any token text written to stdout.

## Verification

Run targeted pytest, ruff, and mypy on the token provider and its unit tests.

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_databricks_auth.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/databricks/auth.py src/py/tests/unit/db/test_databricks_auth.py
uv run --no-sync mypy src/py/vertebra/db/adapters/databricks/auth.py
```

## Acceptance Criteria

- All 6 auth sources obey strict precedence and cache safely under a lock.
- Hung CLI subprocesses terminate within the configured timeout without leaving orphan processes.
- `pytest`, `ruff check`, and `mypy` all exit `0`.

## Notes & Discoveries

- Keeping `environ` injectable avoids mutating `os.environ` during concurrent test runs.

[^cloud-auth]: `src/py/vertebra/db/driver/_cloud_auth.py` — Cloud IAM token provider conventions.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — Requirement REQ-13.
