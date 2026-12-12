# Planner Notes: ch06-http-ingress

## Files Written

- `spec.md`
- `tasks/t01-ingress-micro-benches.md`
- `tasks/t02-ingress-body-benches.md`
- `tasks/t03-vectored-writes.md`
- `tasks/t04-compressor-reuse.md`
- `tasks/t05-proxy-header-single-pass.md`
- `tasks/t06-exact-size-encoding.md`
- `tasks/t07-shared-header-values.md`
- `tasks/t08-access-log-capture.md`
- `tasks/t09-upgrade-lookup.md`
- `tasks/t10-reader-scratch-vectors.md`
- `tasks/t11-single-eventfd-read.md`
- `tasks/t12-sweep-early-return.md`
- `tasks/t13-knowledge-results.md`

## Task Summaries

- t01 — Six Criterion micro groups in `server_throughput` (compression, proxy headers, header encoding, response build, access-log capture, correlation sweep) with before numbers.
- t02 — `ingress_bodies` socket group: HTTP/1.1 100 KiB; h2c 2 B, 512 B, 1 KiB, 10 KiB; with the `tls` feature, HTTP/2 over TLS 512 B and 10 KiB using an `rcgen` certificate.
- t03 — `IdleTimeoutStream` forwards vectored writes; `writev(false)` on HTTP/1.1 if an HTTP/1.1 guard regresses; kept only if a primary id improves and no guard, including h2c and TLS HTTP/2, regresses.
- t04 — Per-thread zstd context (bodies under 128 KiB) and gzip deflate state with one compressor reset per body; equivalence tests across zstd levels -1 to 19 and gzip levels 0 to 10.
- t05 — One scan of header names for the nine proxy names; security regression tests first.
- t06 — Exact buffer sizing in `encode_header_map_compact` and `encode_path_params` (new `Clone` bound; copyable wrapper in `RouteMatch::encoded_params`).
- t07 — Response header values sliced from the worker buffer; kept only if `headers_4` gains and `headers_1` holds.
- t08 — Access-log capture holds `Method`, `Uri`, `HeaderValue`s, and `IpAddr`; exact-line pinning tests for custom and JSON formats.
- t09 — `on_upgrade.is_some()` replaces the second `Upgrade` lookup for hyper-delivered requests.
- t10 — Reader-owned scratch vectors, `complete_many_drain`, and a cleared stream-frame vector on the shutdown early return.
- t11 — One eventfd read per wake on Linux; pipe loop elsewhere; 2,000-round wake test.
- t12 — Early return in `take_expired_with_worker` and `take_for_worker` when nothing is in flight.
- t13 — Knowledge chapters describe the write strategy, compressor reuse, kept changes, and new benchmark groups, with benchmark ids and no numbers.

## Root Spec Issues

None

## Open Questions

None
