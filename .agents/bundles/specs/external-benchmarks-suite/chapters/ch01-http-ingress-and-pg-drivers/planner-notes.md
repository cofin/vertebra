## Files Written

- `chapters/ch01-http-ingress-and-pg-drivers/spec.md`
- `chapters/ch01-http-ingress-and-pg-drivers/tasks/t01-http-server-header-and-pipeline-flush.md`
- `chapters/ch01-http-ingress-and-pg-drivers/tasks/t02-fortune-items-seed-and-backend.md`
- `chapters/ch01-http-ingress-and-pg-drivers/tasks/t03-postgres-drivers-native-asyncpg-psycopg.md`
- `chapters/ch01-http-ingress-and-pg-drivers/tasks/t04-ch01-driver-backend-unit-tests.md`

## Task Summaries

- `ch01:t01`: Add opt-in `ServerConfig.server_header` (`VERTEBRA_SERVER_HEADER`) and `h1_pipeline_flush` (`VERTEBRA_H1_PIPELINE_FLUSH`) in `vertebra-http` with unit tests.
- `ch01:t02`: Add `HelloMessage`, `FortuneRow`, `AsyncDbItem`, `encode_json_hello()`, `render_fortunes_html()`, `fortune`/`items` seeders, and `DataBackend` + `WorldDriver` contract updates.
- `ch01:t03`: Implement `AsyncpgWorldDriver` and `PsycopgAsyncWorldDriver`, plus `fetch_fortunes_*` and `query_items_*` across Postgres, SQLite, SQLSpec, and Advanced Alchemy drivers.
- `ch01:t04`: Add offline unit tests in `test_external_bench_drivers.py` validating SQL/ORM parity, XSS escaping, and adapter factory routing.

## Root Spec Issues

None

## Open Questions

None
