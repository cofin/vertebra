## Files Written

- `chapters/ch02-benchmark-endpoints-and-matrix/spec.md`
- `chapters/ch02-benchmark-endpoints-and-matrix/tasks/t01-native-and-gateway-apps-compliance.md`
- `chapters/ch02-benchmark-endpoints-and-matrix/tasks/t02-scenarios-and-ablation-targets.md`
- `chapters/ch02-benchmark-endpoints-and-matrix/tasks/t03-ch02-apps-and-matrix-tests.md`

## Task Summaries

- `ch02:t01`: Update `data_native.py`, `data_asgi.py`, `data_rsgi.py`, and `data_wsgi.py` to serialize `/json` dynamically and add `/plaintext`, `/fortunes`, `/async-db`, and optional `Server` header emission.
- `ch02:t02`: Add `fortunes`/`async_db` scenarios, `PG_ABLATION_TARGETS` (`8171`–`8178`), and CLI presets in `scenarios.py`, `targets.py`, and `cli.py`.
- `ch02:t03`: Extend `test_data_apps_native.py`, `test_data_apps_gateways.py`, and `test_matrix_targets_and_scenarios.py` for full endpoint and matrix validation.

## Root Spec Issues

None

## Open Questions

None
