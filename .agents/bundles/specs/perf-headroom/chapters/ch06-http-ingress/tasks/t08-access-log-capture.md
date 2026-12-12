---
type: Task
id: "perf-headroom:ch06:t08"
chapter_id: ch06-http-ingress
title: Reference-counted access-log capture
description: capture_request_log_state stores Method, Uri, header values, and the peer IpAddr instead of seven Strings, and emit_access_log applies today's fallbacks at emit time so every log line stays byte-identical.
status: stable
state: pending
priority: P2
verification_strategy: regression_tdd
worksheet_format: full
depends_on: ["perf-headroom:ch06:t07"]
read_set:
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/src/access_log.rs
files:
  - src/rs/vertebra-http/src/response.rs
tests:
  - src/rs/vertebra-http/src/response.rs
estimated_loc: 230
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: capture
    resource: repo:src/rs/vertebra-http/src/response.rs::capture_request_log_state
    title: "Request log capture"
  - id: emit
    resource: repo:src/rs/vertebra-http/src/response.rs::emit_access_log
    title: "Log emission"
  - id: log-types
    resource: repo:src/rs/vertebra-http/src/access_log.rs::AccessLogEntry
    title: "Classic and structured log record inputs"
  - id: structured-test
    resource: repo:src/rs/vertebra-http/src/response.rs::dispatch_applies_proxy_headers_allowed_hosts_and_outer_structured_logging
    title: "End-to-end structured logging test pattern"
  - id: benches
    resource: repo:src/rs/vertebra-http/benches/server_throughput.rs
    title: "access_log_capture group"
tags: [logging, http, allocation, performance]
---

# ch06:t08 — Reference-Counted Access-Log Capture

## Objective & Scope Boundary

With access logging on, `capture_request_log_state` allocates seven `String`s per request before the response exists (R6.7).[^capture]
Hold reference-counted request parts and format at emit time.[^emit]
Every emitted line, classic or structured, stays byte-identical.

## Bounded Read Manifest

- `response.rs` — `CapturedRequestLog`, `capture_request_log_state`, `emit_access_log`, `dispatch_request`, and the test `dispatch_applies_proxy_headers_allowed_hosts_and_outer_structured_logging`.[^structured-test]
- `access_log.rs` — `AccessLogEntry`, `StructuredLogContext`, `AccessLogFormat::Custom`, `AccessLogger::with_writer`, `AccessLogger::with_request_logging_writer`.[^log-types]

## Symbol & Signature Contracts

`CapturedRequestLog` field changes; everything else in the struct stays:

| Field today | Field after | Emit-time value |
| --- | --- | --- |
| `method: String` | `method: Method` | `method.as_str()` |
| `path: String`, `query: Option<String>` | `uri: Uri` (a clone of `parts.uri`) | `uri.path()`, `uri.query()` |
| `host: String` | `host: Option<HeaderValue>` | `host.and_then(to_str().ok())`, else `uri.authority()` as `&str`, else `""` |
| `client_ip: String` | `client_ip: IpAddr` | Formatted into a stack buffer through `std::fmt::Write`, same text as `IpAddr::to_string` |
| `referer: String`, `user_agent: String` | `capture_ref_ua: bool`, `referer: Option<HeaderValue>`, `user_agent: Option<HeaderValue>` | `""` when `!capture_ref_ua`; else `to_str().ok()` or `"-"` |

- `emit_access_log` builds the `&str` values once and passes them to `logger.log_structured` or `logger.record` as today.
- `request_id`, `trace_context`, `request_headers`, `protocol`, `scheme`, and `started` are captured exactly as today.

## Edge Cases & Error Semantics

| Case | Emitted value |
| --- | --- |
| `Referer` or `User-Agent` missing | `-` |
| `Referer` or `User-Agent` with a byte `>= 0x80` | `-` (`HeaderValue::to_str` fails) |
| `Host` missing, absolute-form URI | URI authority |
| `Host` with a byte `>= 0x80`, origin-form URI | `""` |
| Authority-form URI (`CONNECT host:443`) | `uri.path()` is `""`, as today |
| IPv6 and IPv4-mapped peers | `::1`, `::ffff:192.0.2.1`, as `IpAddr` `Display` prints them |
| Structured config without referer or agent fields | Those fields are `""` and not printed, as today |

## Public-Seam Test Blueprint

Add to `response.rs` `mod tests`, driving `dispatch_request` with buffered bodies and a `SharedBuf` writer as the structured test does. Write them first; they pin today's lines and must pass before and after.

| Test | Logger | Assertion |
| --- | --- | --- |
| `access_log_custom_format_lines_are_stable` | `AccessLogFormat::Custom("%h %m %U %H %s %b \"%R\" \"%A\"")` | Exact lines for: full headers; missing referer and agent; agent with byte `0xE9`; IPv6 peer `[::1]`; IPv4-mapped peer |
| `access_log_json_fields_are_stable` | `AccessLogFormat::Json`, request fields `method`, `path`, `query`, `protocol`, `scheme`, `host`, `client_ip`, `referer`, `user_agent`; response field `status` | Exact JSON lines for the same requests, plus `Host` with byte `0xE9` and an absolute-form URI with no `Host` |

- Route the requests to a path answered in Rust before admission, such as a health probe, so no worker is needed.
- Leave out `%D`, `duration_ms`, and timestamps; they vary between runs.

These existing tests pass unchanged: `dispatch_applies_proxy_headers_allowed_hosts_and_outer_structured_logging`, `server_state_text_request_logging_formats_key_value_not_literal_text`, and every `access_log.rs` test.

## Verification

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
(cd src/rs && cargo clippy -q -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings)
(cd src/rs && cargo test -q -p vertebra-http --features tls,http3,compression --lib -- response::tests access_log::tests)
```

Measure `access_log_capture/` inside the same environment with the chapter's interleaved Criterion protocol.[^benches] Primary ids: `livez_combined` and `livez_json`. Guard: `livez_unlogged` must not regress beyond its spread. Keep the change if either primary id improves by more than its spread.

## Acceptance Criteria

- Both new tests pass before and after the change with identical expected strings.
- The commit body lists before and after values for the three ids and the keep decision.

## Notes & Discoveries

- `Uri` and `HeaderValue` clones from a parsed request are reference-count increments on the request's buffers, which the request parts already keep alive until dispatch returns.

[^capture]: repo:src/rs/vertebra-http/src/response.rs::capture_request_log_state
[^emit]: repo:src/rs/vertebra-http/src/response.rs::emit_access_log
[^log-types]: repo:src/rs/vertebra-http/src/access_log.rs::AccessLogEntry
[^structured-test]: repo:src/rs/vertebra-http/src/response.rs::dispatch_applies_proxy_headers_allowed_hosts_and_outer_structured_logging
[^benches]: repo:src/rs/vertebra-http/benches/server_throughput.rs
