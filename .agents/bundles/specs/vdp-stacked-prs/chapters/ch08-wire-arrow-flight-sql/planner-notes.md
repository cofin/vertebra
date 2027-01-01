# Planner Notes — `ch08-wire-arrow-flight-sql`

## Files Written

- `chapters/ch08-wire-arrow-flight-sql/spec.md`
- `chapters/ch08-wire-arrow-flight-sql/tasks/t01-arrow-flight-core-rpcs-and-h2-bridge.md`
- `chapters/ch08-wire-arrow-flight-sql/tasks/t02-flight-sql-python-bindings-and-docs.md`
- `chapters/ch08-wire-arrow-flight-sql/planner-notes.md`

## Task Summaries

- `ch08:t01` — Add `arrow-flight` (matched to the workspace Arrow version from `ch01:t01`) and `tonic` `server`/`router` features behind Cargo feature `flight` (enabling `vertebra-db/arrow-ffi`) in `crates/vertebra-wire`, implementing all 9 core Arrow Flight RPCs bound directly to `ch05` concrete symbols (`ServerState::with_streaming_service`, `StreamingService`, `StreamingBody`, `StreamingRequestContext`, `ResponseBody::Boxed`, `ServerState::with_tls_acceptor`), setting `ServerConfig.jwks = None` so `FlightAuthProvider` owns gRPC auth and decoding base64url `VerifiedJwtIngress.claims_header_value` into `FlightPrincipal.claims_json`.
- `ch08:t02` — Implement all 7 Flight SQL commands behind a pluggable `FlightSqlService` trait with bounded prepared-statement tracking, expose Python `FlightServer` and `FlightSqlServer` facades in `python/vertebra/extensions/wire/`, register `FlightServerHandle`/`FlightSqlServerHandle` in `_IMMUTABLE_PYCLASSES`, enable `flight` in `crates/vertebra-wire/pyproject.toml` and `vertebra-wire/flight` in `Makefile` `lint-rs`/`rs-test`, verify pure-Rust plus PyArrow Flight and ADBC Flight SQL TLS/`h2c` round-trips, and update `wire-protocols.md` OKF and user docs.

## Root Spec Issues

None.

## Open Questions

None.
