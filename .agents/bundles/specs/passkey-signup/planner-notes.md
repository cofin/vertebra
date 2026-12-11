# Planner Notes: passkey-signup

## Files Written

- `spec.md`
- `tasks/t01-atomic-signup-store-write.md`
- `tasks/t02-signup-docs-and-knowledge.md`

## Task Summaries

- `passkey-signup:t01` — Replace `bind_user_handle` plus `add_credential` with one atomic `PasskeyStore.add_signup_credential`. Add a handle-owner index to `MemoryPasskeyStore`. Run persistence and `discard_account` to completion when the `finish_signup` caller is cancelled. On asyncio this uses a separate task waited on with `asyncio.wait`, and an anyio shield covers scope cancellation. Add a retry-after-race test and four cancellation cases: `Task.cancel()` and scope cancel, for each of persist and discard.
- `passkey-signup:t02` — Add a passwordless signup section to the usage guide and a `PasskeyStore` reference entry. Fix the 0.12.0 #305 line in both `docs/changelog/index.md` and root `CHANGELOG.md`, and the subdomains knowledge bullet.

## Root Spec Issues

None.

## Open Questions

- Issue #305 is mostly delivered on this branch: `begin_signup`, `finish_signup`, `PasskeySignupResult`, and tests already exist. This spec covers only the dangling-binding and cancellation gaps plus docs. Confirm that this narrower scope is what you want, or whether to close #305 when the spec lands.
- `bind_user_handle` is removed without an alias, because 0.12.0 is not tagged. Confirm that no downstream store already implements it.
- `MemoryPasskeyStore.add_signup_credential` drops the subject and handle-length checks that `bind_user_handle` had. This follows the repo rule against internal re-checks. Confirm you do not want them kept as a store-level guard for direct callers.
- Signup rate limiting reuses `REGISTRATION` and `PASSKEY_REGISTER_VERIFY` to keep exact litestar-security parity. Should dedicated signup operations go upstream into litestar-security first?
- Shared `PasskeyStore` implementations (KV, SQLSpec) and a browser virtual-authenticator signup test are out of scope. Should either become a follow-up spec?
- `_drain_loop` cancels every task on the loop, including a separate persistence task. So completion is guaranteed only for cancellation of the calling task. Under a forced drain the outcome falls back to the store's atomicity and the application's transaction. Is that limit acceptable, or should shutdown draining wait for in-flight signup persistence?
