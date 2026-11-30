---
type: Task
id: "ch04-vtb-run-logging-and-runtime:t05"
chapter_id: ch04-vtb-run-logging-and-runtime
title: "Align Rust AccessLogger to stderr with TTY-default colorized formatting and env config"
description: "Enable tracing-subscriber json feature, route AccessLogger::new to stderr, add AccessLogFormat::Tty with optional ANSI status colors, and enable TTY-default access logging in ServerConfig::from_env with VERTEBRA_ACCESS_LOG=0 opt-out."
worksheet_format: compact
status: draft
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-http/Cargo.toml:55-79"
  - "src/rs/vertebra-http/src/access_log.rs:1-215"
  - "src/rs/vertebra-http/src/config.rs:225-235"
  - "src/rs/vertebra-http/src/config.rs:645-670"
  - "src/rs/vertebra-http/tests/it/assets_and_observability.rs:135-182"
files:
  - src/rs/vertebra-http/Cargo.toml
  - src/rs/vertebra-http/src/access_log.rs
  - src/rs/vertebra-http/src/config.rs
tests:
  - src/rs/vertebra-http/tests/it/assets_and_observability.rs
estimated_loc: 190
plan_revision: 1
plan_commit: a62dae6
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-11-30T17:02:00Z"
updated_at: "2026-11-30T17:02:00Z"
commit: 448f508d
sources:
  - id: vtb-http-access-log
    resource: src/rs/vertebra-http/src/access_log.rs::AccessLogger
    title: "Pre-compiled zero-GIL HTTP access logger"
  - id: vtb-http-config
    resource: src/rs/vertebra-http/src/config.rs::ServerConfig
    title: "Rust server environment configuration"
tags:
  - rust
  - http
  - access-log
  - logging
---

# Align Rust `AccessLogger` to `stderr` with TTY-Default Colorized Formatting and Env Config

## Objective & Scope Boundary

Route `AccessLogger::new()` to `stderr`, add a concise colorized TTY access format (`INFO  GET /items 200 1.4ms`), enable `tracing-subscriber`'s `"json"` feature for `vertebra-http`, and enable access logging by default on TTY in `ServerConfig::from_env()` with `VERTEBRA_ACCESS_LOG=0` opt-out.[^vtb-http-access-log][^vtb-http-config]

Out of scope: `src/rs/vertebra-http/src/main.rs` tracing subscriber setup (handled by `t06`).

## Bounded Read Manifest

- `src/rs/vertebra-http/Cargo.toml:55-79`
- `src/rs/vertebra-http/src/access_log.rs:1-215`
- `src/rs/vertebra-http/src/config.rs:225-235`
- `src/rs/vertebra-http/src/config.rs:645-670`
- `src/rs/vertebra-http/tests/it/assets_and_observability.rs:135-182`

## Contracts & Edge Cases

- `src/rs/vertebra-http/Cargo.toml`:
  - Update `tracing-subscriber = { version = "0.3", features = ["env-filter", "json"] }`.
- `src/rs/vertebra-http/src/access_log.rs`:
  - Add `Tty { color: bool }` variant to `AccessLogFormat` (derive `PartialEq, Eq` on `AccessLogFormat` to simplify assertions).
  - Change `AccessLogger::new(format: AccessLogFormat) -> Self` to stream to `std::io::stderr()` instead of `std::io::stdout()`. Update doc comment accordingly.
  - Replace `is_json: bool` with an internal `AccessLogMode` enum (`Json`, `Tty { color: bool }`, `Tokens(Vec<LogToken>)`).
  - Duration formatting helper for `Tty`:
    - `< 1_000` us -> `"{us}us"` (e.g. `420us`)
    - `< 1_000_000` us -> `"{:.1}ms"` using `duration_micros as f64 / 1_000.0` (e.g. `1400` -> `1.4ms`)
    - `>= 1_000_000` us -> `"{:.2}s"` using `duration_micros as f64 / 1_000_000.0` (e.g. `1_250_000` -> `1.25s`)
  - Line formatting for `AccessLogFormat::Tty { color }`:
    - When `color == false`: `INFO  {method} {path} {status} {duration}` (e.g. `INFO  GET /items 200 1.4ms`).
    - When `color == true`: ANSI-styled status code (`2xx` `\x1b[32m`, `3xx` `\x1b[36m`, `4xx` `\x1b[33m`, `5xx` `\x1b[31m`, other `\x1b[37m`) with `\x1b[0m` reset, e.g. `\x1b[2mINFO \x1b[0m \x1b[1mGET\x1b[0m /items \x1b[32m200\x1b[0m \x1b[2m1.4ms\x1b[0m`.
- `src/rs/vertebra-http/src/config.rs`:
  - Keep `ServerConfig::default().access_log == None` so library callers and unit tests constructing `ServerConfig::default()` keep existing behavior.
  - Add testable `apply_access_log_env<F>(&mut self, stderr_is_tty: bool, no_color: bool, get_env: F)` and call it from `ServerConfig::from_env()` with `std::io::IsTerminal::is_terminal(&std::io::stderr())` and `std::env::var_os("NO_COLOR").is_some()`:
    - Read `VERTEBRA_ACCESS_LOG`, `VERTEBRA_ACCESS_LOG_FORMAT`, `VERTEBRA_LOG_FORMAT`.
    - When `VERTEBRA_ACCESS_LOG` is `"0"`, `"false"`, `"off"`, or `"no"` (case-insensitive): set `self.access_log = None`.
    - When `VERTEBRA_ACCESS_LOG` is unset or empty:
      - If `stderr_is_tty`: enable access log using format resolved from `VERTEBRA_ACCESS_LOG_FORMAT` / `VERTEBRA_LOG_FORMAT` (defaulting to `AccessLogFormat::Tty { color: !no_color }`, or `Json` (`AccessLogFormat`) when `VERTEBRA_LOG_FORMAT == "json"` and `VERTEBRA_ACCESS_LOG_FORMAT` is unset/`"auto"`).
      - If `!stderr_is_tty`: leave `self.access_log = None`.
    - When `VERTEBRA_ACCESS_LOG` is `"1"`, `"true"`, `"on"`, or `"yes"`:
      - Resolve format from `VERTEBRA_ACCESS_LOG_FORMAT`: `"tty"`/`"pretty"` -> `Tty { color: stderr_is_tty && !no_color }`, `"json"` -> `Json`, `"common"` -> `Common`, `"combined"` -> `Combined`, other non-empty non-`"auto"` -> `Custom(val)`, unset/`"auto"` -> `Json` if `VERTEBRA_LOG_FORMAT == "json"` else `Tty { color: !no_color }` if `stderr_is_tty` else `Combined`.
    - When `VERTEBRA_ACCESS_LOG` is directly a format name or custom pattern (`"json"`, `"common"`, `"combined"`, `"tty"`, or `"%m %U %s"`): honor it directly for backward compatibility.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| `Tty { color: false }` formatting | `GET /items`, `200`, `1400` us | Exact string `"INFO  GET /items 200 1.4ms"` |
| `Tty { color: true }` status ANSI colors | Status `200`, `302`, `404`, `500` | Contains `\x1b[32m200`, `\x1b[36m302`, `\x1b[33m404`, `\x1b[31m500` respectively |
| `Tty` duration units | `420` us, `1400` us, `1_250_000` us | Formats as `420us`, `1.4ms`, `1.25s` |
| `apply_access_log_env` TTY default | `stderr_is_tty=true`, `no_color=false`, no env vars | `Some(AccessLogFormat::Tty { color: true })` |
| `apply_access_log_env` TTY with `NO_COLOR` | `stderr_is_tty=true`, `no_color=true`, no env vars | `Some(AccessLogFormat::Tty { color: false })` |
| `apply_access_log_env` TTY opt-out | `stderr_is_tty=true`, `VERTEBRA_ACCESS_LOG="0"` | `None` |
| `apply_access_log_env` non-TTY default vs opt-in | `stderr_is_tty=false`, unset vs `VERTEBRA_ACCESS_LOG="1"` | Unset -> `None`; `"1"` -> `Some(AccessLogFormat::Combined)` (or `Json` when `VERTEBRA_LOG_FORMAT="json"`) |
| `apply_access_log_env` explicit format | `VERTEBRA_ACCESS_LOG="1"`, `VERTEBRA_ACCESS_LOG_FORMAT="json"` | `Some(AccessLogFormat::Json)` |

## Verification

- Initial: Add unit tests in `src/rs/vertebra-http/src/access_log.rs`, `src/rs/vertebra-http/src/config.rs`, and `src/rs/vertebra-http/tests/it/assets_and_observability.rs`; run `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http access_log` and confirm failure before edits.
- Final: Run `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression,gcp access_log` and `cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression,gcp --all-targets -- -D warnings` and confirm exit `0`.

## Acceptance Criteria

- [ ] Maps to R5 (`REQ-11`).
- [ ] `AccessLogger::new()` writes to `stderr` and supports `AccessLogFormat::Tty { color }`.
- [ ] `ServerConfig::from_env()` defaults to TTY access logs when `stderr` is a terminal and honors `VERTEBRA_ACCESS_LOG=0`, `NO_COLOR`, `VERTEBRA_ACCESS_LOG_FORMAT`, and `VERTEBRA_LOG_FORMAT=json`.
- [ ] `tracing-subscriber` `"json"` feature compiles cleanly in `vertebra-http`.

## Notes & Discoveries

- The worksheet `Final` commands fail as written: `vertebra-http` has no `gcp` feature. Ran both with `--features tls,http3,compression` instead; tests pass (12 lib, 4 integration) and Clippy exits `0`.
- `src/rs/Cargo.lock` gains `tracing-serde` from the `json` feature. The file is not in `files:` but must ship with `Cargo.toml`.
- `make lint` was not run because it rewrites the whole workspace while other workers are editing. Ran `rustfmt --check` on the four touched files and package-scoped Clippy.
- The token enum keeps its existing name `CompiledLogToken` instead of `LogToken`.
- `VERTEBRA_ACCESS_LOG=1` on a terminal now yields `Tty`, not `Combined`. See `knowledge/domains/server/limitations.md`.

[^vtb-http-access-log]: `src/rs/vertebra-http/src/access_log.rs::AccessLogger`
[^vtb-http-config]: `src/rs/vertebra-http/src/config.rs::ServerConfig`
