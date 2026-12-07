---
okf_version: "0.2"
kind: task
flow_id: native-http-and-data-ergonomics
task_id: t01
title: Rust Ingress Peer IP, Proxy Headers, Allowed Hosts, Structured Access Log & PyO3 Request/Response
state: completed
sources:
  - id: http3
    path: ../../../../../src/rs/vertebra-http/src/http3.rs
  - id: response
    path: ../../../../../src/rs/vertebra-http/src/response.rs
  - id: tls
    path: ../../../../../src/rs/vertebra-http/src/tls.rs
  - id: access_log
    path: ../../../../../src/rs/vertebra-http/src/access_log.rs
  - id: py_request
    path: ../../../../../src/rs/vertebra-py/src/request.rs
commit: 45766734
---

# t01: Rust Ingress Peer IP, Proxy Headers, Allowed Hosts, Structured Access Log & PyO3 Request/Response

## Scope

Implement the Rust runtime and PyO3 foundation for `#274`, `#276`, and `#273`[^http3][^response][^tls][^access_log][^py_request]:
- Plumb real `quic_conn.remote_address()` into HTTP/3 `handle_buffered` so HTTP/3 supplies `peer_addr` alongside HTTP/1.1 and HTTP/2.
- Extend `TrustedProxyConfig` / `ProxyHeadersOffloadConfig` in `vertebra-http` to strip untrusted `X-Forwarded-For`, `X-Forwarded-Proto`, `X-Forwarded-Host`, and `Forwarded` headers when peer IP is outside `trusted_cidrs`, and resolve effective client IP, scheme, and host from trusted proxy hops (respecting right-to-left CIDR chain walk and IPv4-mapped IPv6).
- Add `AllowedHostsOffloadConfig` to `ServerConfig`, `OffloadPlanPayload`, `ServerState`, and `dispatch_request_inner` (returning `400 Bad Request` for untrusted `Host` headers, supporting wildcards like `*.example.com`, optional `exclude_paths`, and `www_redirect`).
- Extend `AccessLogger` and `OffloadPlanPayload` with `RequestLoggingOffloadConfig`: precompiled `exclude_paths`, selectable request/response fields (`query`, `headers`, `response_headers`, `cookies`, `request_id`, `trace_id`, `span_id`, `scheme`, `host`, `client_ip`, `status`, `duration_ms`), case-insensitive header/cookie redaction, W3C `traceparent` extraction via `vertebra_core::telemetry::W3cTraceContext`, and outer `dispatch_request` coverage including 404/405/CORS preflight/allowed-host rejections.
- Add `client: tuple[str, int] | None = None` to `Request.from_parts`, `scheme: str` and `host: str` getters on `Request`, `Response.append_header(name: str, value: str) -> None`, and matching `_vertebra.pyi` stub updates.

## Verification

- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http -p vertebra-py`
- `gmake dev` + `gmake stubtest` + `gmake lint-rs`
- `uv run --no-sync pytest src/py/tests/unit/ffi/test_request_response_extensions.py -v`

[^http3]: `src/rs/vertebra-http/src/http3.rs`
[^response]: `src/rs/vertebra-http/src/response.rs`
[^tls]: `src/rs/vertebra-http/src/tls.rs`
[^access_log]: `src/rs/vertebra-http/src/access_log.rs`
[^py_request]: `src/rs/vertebra-py/src/request.rs`
