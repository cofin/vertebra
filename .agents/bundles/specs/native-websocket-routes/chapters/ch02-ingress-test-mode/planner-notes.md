# Planner Notes: ch02-ingress-test-mode

## Files Written

- `chapters/ch02-ingress-test-mode/spec.md`
- `chapters/ch02-ingress-test-mode/tasks/t01-rust-admit-upgrade.md`
- `chapters/ch02-ingress-test-mode/tasks/t02-ingress-sink-seam.md`
- `chapters/ch02-ingress-test-mode/tasks/t03-grant-table-and-ops.md`
- `chapters/ch02-ingress-test-mode/tasks/t04-admission-port.md`
- `chapters/ch02-ingress-test-mode/tasks/t05-rust-vector-test.md`
- `chapters/ch02-ingress-test-mode/tasks/t06-connection-driver.md`
- `chapters/ch02-ingress-test-mode/tasks/t07-fanout-recheck.md`
- `chapters/ch02-ingress-test-mode/tasks/t08-client-ingress-mode.md`
- `chapters/ch02-ingress-test-mode/tasks/t09-ingress-docs.md`
- `chapters/ch02-ingress-test-mode/tasks/t10-testing-knowledge.md`

## Task Summaries

- `native-websocket-routes:ch02:t01`: Behaviour-preserving `admit_upgrade` extraction with unit tests. About 120 LOC of Rust.
- `native-websocket-routes:ch02:t02`: `IngressSink`, `_bind_ingress_sink`, `_detach_ingress`. About 120 LOC.
- `native-websocket-routes:ch02:t03`: `IngressGrantTable` with the Rust rules, op encoders, reply decoder. About 200 LOC.
- `native-websocket-routes:ch02:t04`: Python admission port, shared JSON vectors, vector test. About 240 LOC.
- `native-websocket-routes:ch02:t05`: Rust test that runs the vectors through `admit_upgrade`. About 90 LOC of Rust.
- `native-websocket-routes:ch02:t06`: Harness setup and the connection driver. About 230 LOC.
- `native-websocket-routes:ch02:t07`: Fan-out, the 1024-message lag close, rechecks, expiry, shutdown. About 200 LOC.
- `native-websocket-routes:ch02:t08`: `realtime_transport` and `recheck_realtime_sockets` on both clients. About 190 LOC.
- `native-websocket-routes:ch02:t09`: Testing and realtime guides. About 90 LOC.
- `native-websocket-routes:ch02:t10`: Test matrix and LiveState knowledge. About 40 LOC.

## Root Spec Issues

- Planning ran `cargo test -p vertebra-http --no-default-features --lib` at the plan commit: about 40 s cold build, 0.23 s for the timed `realtime::tests` run. t01, t05, and the chapter check use it as written.
- The realtime auth tests live in `src/py/tests/unit/framework/test_realtime_auth.py`; t02 extends that file.
- `RealtimeIngress::match_mount` owns prefix and topic matching, so t05 builds a `RealtimeIngress` and the vectors carry `{"match": false}` cases.

## Open Questions

None.
