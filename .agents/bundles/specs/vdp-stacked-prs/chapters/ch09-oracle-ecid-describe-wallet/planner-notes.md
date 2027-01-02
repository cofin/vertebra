# Planner Notes — `ch09-oracle-ecid-describe-wallet`

## Files Written

- `chapters/ch09-oracle-ecid-describe-wallet/spec.md`
- `chapters/ch09-oracle-ecid-describe-wallet/tasks/t01-oracle-ecid-wire-propagation.md`
- `chapters/ch09-oracle-ecid-describe-wallet/tasks/t02-oracle-describe-parse-only.md`
- `chapters/ch09-oracle-ecid-describe-wallet/tasks/t03-oracle-proxy-tz-wallet-tls-lobs.md`
- `chapters/ch09-oracle-ecid-describe-wallet/planner-notes.md`

## Task Summaries

- `ch09:t01` (`P0`): Forward `attrs.ecid` / `cfg.ecid` onto `oracledb::Connection` in `dial_oracledb_inner` and `WorkerSession::ensure_connected_and_flush_attrs` with pool reset clearing and `SYS_CONTEXT('USERENV', 'ECID')` tests (or keep local-only diagnostic staging with pool reset plus an explicit Upstream Blocker Review Note in `database-driver-limitations.md` if `set_ecid` remains absent after `ch01:t01` upgrade).
- `ch09:t02` (`P2`): Add DDL-safe parse-only `WorkerCommand::Describe` using `stmt.ensure_fully_parsed()` and `stmt.out_metadata()`, add `char_length` on `OracleColumn`, and expose `describe()` across pure Rust, PyO3 clients, and Python sync/async drivers.
- `ch09:t03` (`P2`): Wire `proxy_user`, strictly validated `session_timezone` (`"inherit"` opt-out from UTC), in-memory `.zip`/PEM wallet loading (native or zeroized `0o700`/`0o600` ephemeral dir, plus `cwallet.sso` zip extraction inside `seps.rs::discover_seps_wallet` for `auth_mode="external"`), `tls_profile="strict"` probe, `LONG`/`CLOB` dictionary view conformance tests, and OKF updates.

## Root Spec Issues

- None.

## Open Questions

- Empirical post-`ch01:t01` check required on upgraded `oracledb`: confirm whether the upgraded release exposes `Connection::set_ecid`, native in-memory PEM/wallet loading without temp files, and a custom `rustls::ClientConfig` hook for `tls_profile="strict"`; follow the Upstream Honesty Policy for any hook still absent.
