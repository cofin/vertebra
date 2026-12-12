---
type: Task
id: "ch01:t02"
chapter_id: ch01-wire-routing-discovery
title: "Move matchit Router to vertebra-core with Litestar normalization, parameterized mounts, and DISCOVERY_HANDLER_ID"
description: "Relocate the matchit Router and RouteTable from vertebra-http into vertebra-core::router (re-exported by vertebra-http::routing) while preserving ZPAGES/REALTIME/WEBSOCKET handler IDs, RouteResolution, catch_all_depth <= mount.depth, and trailing_slash_forms, adding Litestar path normalization (#356), parameterized mount prefixes (#349), and DISCOVERY_HANDLER_ID."
worksheet_format: full
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-core/Cargo.toml:1-93"
  - "src/rs/vertebra-core/src/router.rs:1-133"
  - "src/rs/vertebra-core/src/transport/mod.rs:1985-2035"
  - "src/rs/vertebra-http/src/routing.rs:1-320"
  - "src/rs/vertebra-http/src/routing.rs:321-589"
  - "src/rs/vertebra-http/tests/it/router.rs:100-260"
files:
  - src/rs/vertebra-core/Cargo.toml
  - src/rs/vertebra-core/src/router.rs
  - src/rs/vertebra-http/src/routing.rs
tests:
  - src/rs/vertebra-http/tests/it/router.rs
estimated_loc: 260
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: ea60b4a6
sources:
  - id: core-router
    resource: "repo:src/rs/vertebra-core/src/router.rs::normalize_typed_path"
    title: "Core router module"
  - id: http-routing
    resource: "repo:src/rs/vertebra-http/src/routing.rs::Router"
    title: "Native matchit HTTP router"
  - id: transport-compact
    resource: "repo:src/rs/vertebra-core/src/transport/mod.rs::push_compact_pair"
    title: "Canonical compact pair wire format"
tags:
  - routing
  - matchit
  - normalization
  - mounts
  - rust
completed_at: 2026-12-12T22:07:08Z
blocked_reason: null
---

# Task ch01:t02 — Move matchit Router to vertebra-core with Litestar normalization, parameterized mounts, and DISCOVERY_HANDLER_ID

## Objective & Scope Boundary

Unify HTTP routing into one Rust implementation shared by `vertebra-http` and `vertebra-py` (which depends on `vertebra-core`, not `vertebra-http`):

1. Add `matchit = { workspace = true }` and `fnv = "1.0"` dependencies to `src/rs/vertebra-core/Cargo.toml` and move `Router`, `RouteTable`, `RouteMatch`, `RouteResolution`, `RouterError`, `HandlerId`, `MOUNT_HANDLER_BASE`, `ZPAGES_HANDLER_ID`, `REALTIME_HANDLER_ID`, `WEBSOCKET_HANDLER_ID`, `STANDARD_METHODS`, `standard_method_tag`, `handler_id`, `mount_handler_id`, and `trailing_slash_forms` into `src/rs/vertebra-core/src/router.rs`[^core-router][^http-routing].
2. Add `pub const DISCOVERY_HANDLER_ID: HandlerId = 0xFFFE_0000_0000_0004;` (`#347`, `#348`).
3. Implement Litestar path normalization (`collapse_repeated_slashes` and `normalize_request_path`, collapsing `//` and folding trailing `/` while preserving explicit `preserve_trailing_slash=True` routes, `#356`).
4. Support parameterized mount prefixes (such as `/tenants/{tenant_id:int}`) capturing prefix params in canonical `[name_len: u8][name][value_len: u16 LE][value]` wire format via `push_compact_pair` / `encode_path_params` and recording `matched_prefix_len` (`#349`)[^transport-compact].
5. Turn `src/rs/vertebra-http/src/routing.rs` into a thin `pub use vertebra_core::router::*;` re-export module so all existing `vertebra-http` imports (`response.rs`, `realtime.rs`, `asgi_ws.rs`, `discovery.rs`, integration tests) compile unchanged.

Do not touch `vertebra-py` (owned by `ch01:t11`) or `src/py/vertebra/server/_route_matcher.py` (deleted in `ch01:t18`).

## Bounded Read Manifest

- `src/rs/vertebra-core/Cargo.toml:1-93` — crate dependency list (`http` is already a dependency; `src/rs/Cargo.toml` defines `matchit = "0.9"` under `[workspace.dependencies]`, while `src/rs/vertebra-http/Cargo.toml:61` declares `fnv = "1.0"` directly).
- `src/rs/vertebra-core/src/router.rs:1-133` — existing `normalize_typed_path` and `RouterError` (to rename to `PathSyntaxError`).
- `src/rs/vertebra-core/src/transport/mod.rs:1985-2035` — `push_compact_pair` and `encode_path_params` (`[name_len: u8][name][value_len: u16 LE][value]`).
- `src/rs/vertebra-http/src/routing.rs:1-320` — reserved handler IDs (`ZPAGES`, `REALTIME`, `WEBSOCKET`), `STANDARD_METHODS`, `RouteTable`, `RouterError`, `RouteResolution`, `RouteMatch`, `Router::from_table`.
- `src/rs/vertebra-http/src/routing.rs:321-589` — `resolve_method(&http::Method, ...)`, `lookup_method`, `lookup`, `settle` (`catch_all_depth <= mount.depth`), `trailing_slash_forms`.
- `src/rs/vertebra-http/tests/it/router.rs:100-260` — catch-all vs mount precedence and `HEAD /admin` -> `mount(0)` assertions.

## Symbol & Signature Contracts

### `src/rs/vertebra-core/Cargo.toml`

- Add `matchit = { workspace = true }` and `fnv = "1.0"` under `[dependencies]` (`http = { workspace = true }` is already present; `fnv = "1.0"` matches `src/rs/vertebra-http/Cargo.toml:61` because `src/rs/Cargo.toml` does not declare `fnv` under `[workspace.dependencies]`).

### `src/rs/vertebra-core/src/router.rs`

- Disambiguate error enums:
  - Rename the existing typed-segment syntax error enum at line 4 from `RouterError` to `pub enum PathSyntaxError { InvalidParam { segment: String }, InvalidParamType { segment: String, param_type: String } }` (returned by `normalize_typed_path`).
  - Move `vertebra-http/src/routing.rs`'s lookup error enum into `vertebra-core::router` as `pub enum RouterError { NotFound { method: String, path: String }, MethodNotAllowed { path: String, allowed: Vec<String> } }`.
- Preserve live reserved constants and helpers unchanged, plus add `DISCOVERY_HANDLER_ID`:
  - `pub type HandlerId = u64;`
  - `pub const MOUNT_HANDLER_BASE: HandlerId = 0xFFFF_0000_0000_0000;`
  - `pub const ZPAGES_HANDLER_ID: HandlerId = 0xFFFE_0000_0000_0001;`
  - `pub const REALTIME_HANDLER_ID: HandlerId = 0xFFFE_0000_0000_0002;`
  - `pub const WEBSOCKET_HANDLER_ID: HandlerId = 0xFFFE_0000_0000_0003;`
  - `pub const DISCOVERY_HANDLER_ID: HandlerId = 0xFFFE_0000_0000_0004;`
  - `pub const fn mount_handler_id(mount_index: usize) -> HandlerId`
  - `pub const STANDARD_METHODS: [&str; 9] = ["GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS", "TRACE", "CONNECT"];`
  - `pub fn standard_method_tag(method: &str) -> u8` (`7 => TRACE`, `8 => CONNECT`)
  - `pub fn handler_id(method: &str, path: &str) -> HandlerId`
  - `pub fn trailing_slash_forms(path: &str) -> Option<(Option<&str>, &str)>` (`pub` so `vertebra-http/src/discovery.rs` can import it via `crate::routing::trailing_slash_forms`)
- Export Litestar path normalization helpers (`#356`):
  - `pub fn collapse_repeated_slashes(path: &str) -> Cow<'_, str>`: collapses any run of two or more `/` characters into one `/` while keeping a single trailing `/` when the input ended with `/`. Returns `Cow::Borrowed` when no `//` exists (zero allocation on clean paths).
  - `pub fn normalize_request_path(path: &str) -> Cow<'_, str>`: returns `Cow::Borrowed("/")` when `path.is_empty()`; otherwise collapses repeated slashes via `collapse_repeated_slashes` and strips a trailing `/` when `len > 1`, keeping `"/"` for root (matching `litestar.utils.path.normalize_path`).
- Define `MatchedParams<'a>` supporting borrowed AND owned paths (eliminating borrow-checker lifetime errors when `collapse_repeated_slashes` returns `Cow::Owned(String)`):
  - `pub enum MatchedParams<'a> { Empty, Matchit(matchit::Params<'a, 'a>), BorrowedPairs(Vec<(&'a str, &'a str)>), OwnedPairs(Vec<(String, String)>) }`
  - Implement `is_empty(&self) -> bool`, `len(&self) -> usize`, `get(&self, key: &str) -> Option<&str>`, `iter(&self) -> MatchedParamsIter<'_>` yielding `(&str, &str)`, and `encode_compact_into(&self, out: &mut Vec<u8>)` using `crate::transport::push_compact_pair(out, k.as_bytes(), v.as_bytes())` (canonical `[name_len: u8][name][value_len: u16 LE][value]` wire format).
- Preserve `RouteResolution<'a>` and `RouteMatch<'a>`:
  - `pub enum RouteResolution<'a> { Matched(RouteMatch<'a>), NotFound, MethodNotAllowed(Vec<String>) }`
  - `pub struct RouteMatch<'a> { pub handler_id: HandlerId, pub params: MatchedParams<'a>, pub matched_prefix_len: Option<usize> }`
  - `RouteMatch::encoded_params(&self) -> bytes::Bytes` delegates to `crate::transport::encode_path_params(self.params.iter())` (returning `Bytes::new()` without allocating when `self.params.is_empty()`).
- Support `ANY` wildcard method tree in `Router` alongside `standard: [Option<MatchitRouter<RouteTarget>>; 9]` and `custom: Vec<(Box<str>, MatchitRouter<RouteTarget>)>`, plus incremental constructors `Router::new() -> Self`, `Router::add_route(&mut self, method: &str, path: &str, handler_id: HandlerId) -> Result<(), Box<dyn std::error::Error + Send + Sync>>`, `Router::add_mount(&mut self, prefix: &str, mount_index: usize) -> Result<(), Box<dyn std::error::Error + Send + Sync>>`, `Router::route_count(&self) -> usize`, `Router::mount_count(&self) -> usize`, and existing `Router::from_table(table: RouteTable)`.
- Parameterized mount prefixes (`#349`):
  - Remove the restriction rejecting `{` in `Router::from_table` and `RouteTable::insert_mount_prefix_indexed`.
  - Parse each mount prefix into static segments and `{name}` / `{name:type}` parameter segments (stripping trailing `/` except for `"/"`; rejecting unmatched braces or empty `{}` names). Store `depth: u32` (total segment count), `static_segments: u32`, and `registration_order: usize`.
  - Sort mounts by specificity: static mounts and higher `static_segments` first, then longer `depth` (and byte length for static ties), then `registration_order`.
  - Static mounts keep the zero-allocation `covers` fast path returning `MatchedParams::Empty` and `matched_prefix_len = Some(prefix.len())`.
  - Parameterized mounts match segment-by-segment against `/`-delimited segments at exact boundaries, rejecting empty values and enforcing `:int` (signed base-10 `i64`), `:u64`, `:float` (`f64`), `:bool` (`true`/`false`/`1`/`0`), and `:uuid` (36-char hyphenated or 32-char hex UUID) predicates. Matches return `MatchedParams::BorrowedPairs` (or `OwnedPairs` on an owned collapsed path) and `matched_prefix_len = Some(concrete_byte_len)`.
- Preserve resolution signatures and semantics in `Router`:
  - `pub fn resolve_method<'r>(&'r self, method: &http::Method, path: &'r str) -> RouteResolution<'r>`
  - `pub fn resolve_str<'r>(&'r self, method: &str, path: &'r str) -> RouteResolution<'r>`
  - `pub fn lookup_method<'r>(&'r self, method: &http::Method, path: &'r str) -> Result<RouteMatch<'r>, RouterError>`
  - `pub fn lookup<'r>(&'r self, method: &str, path: &'r str) -> Result<RouteMatch<'r>, RouterError>`
  - `pub fn allowed_methods(&self, path: &str) -> Vec<String>`
  - Resolution order for `(method, raw_path)`:
    1. Collapse repeated slashes: `let collapsed = collapse_repeated_slashes(raw_path);`.
       - When `collapsed` is `Cow::Borrowed(p)`: match against `p` directly with zero-copy `MatchedParams::Matchit` / `BorrowedPairs`.
       - When `collapsed` is `Cow::Owned(ref s)`: materialize any matched params into `MatchedParams::OwnedPairs` so no reference escapes the local `String`.
    2. Probe exact collapsed path in the method tree (`tree`), falling back on miss or catch-all with trailing `/` to `find_folded` (using `trailing_slash_forms` so explicit `/strict/` routes match `/strict/` and `/strict//`, while `/users/{id}` matches `/users/42`, `/users/42/`, and `/users//42/`).
    3. If missed, repeat against the `ANY` method tree (`self.any`).
    4. Settle against mounts preserving live `catch_all_depth <= mount.depth` precedence (`settle` in `src/rs/vertebra-http/src/routing.rs:441-448`): a parent non-catch-all route always beats a mount; a parent catch-all loses to a mount with `mount.depth >= catch_all_depth`; if no parent route matched and a mount covers the normalized path, return `RouteResolution::Matched` with `mount.handler_id`, captured mount params, and `matched_prefix_len`.
    5. Do NOT add automatic `HEAD`-to-`GET` fallback: if `HEAD` is not registered on `/admin`, `settle` routes `HEAD /admin` to a mount covering `/admin`, or returns `MethodNotAllowed` when no mount covers it.
    6. Otherwise compute `allowed_methods` across all method trees (including `ANY` -> standard methods if needed, and custom methods) on the collapsed/folded path, returning `RouteResolution::MethodNotAllowed(allowed)` or `RouteResolution::NotFound`.

### `src/rs/vertebra-http/src/routing.rs`

- Replace duplicated implementation with `pub use vertebra_core::router::*;` so all `vertebra-http` callers (`response.rs`, `realtime.rs`, `asgi_ws.rs`, `discovery.rs`, `main.rs`, tests) resolve the shared symbols without duplication.

## Edge Cases & Error Semantics

- `normalize_request_path("")` returns `"/"`; `normalize_request_path("///")` returns `"/"`; `normalize_request_path("/users//42/")` returns `"/users/42"`; `normalize_request_path("/users/42")` returns `Cow::Borrowed("/users/42")`.
- An explicit route registered as `/strict/` matches `/strict/` and `/strict//` verbatim, while `/users/{id}` matches `/users/42`, `/users/42/`, and `/users//42/` (returning `OwnedPairs` for `//` inputs without borrow errors).
- Parameterized mount `/tenants/{tenant_id:int}` matches `/tenants/42`, `/tenants/42/`, and `/tenants/42/orders` (producing `params = [("tenant_id", "42")]`, `encoded_params()` = `\x09tenant_id\x02\x0042`, and `matched_prefix_len = Some(11)` for `"/tenants/42"`), and does NOT match `/tenants/abc/orders` or `/tenants/420extra`.
- A static mount `/tenants/admin` takes precedence over `/tenants/{tenant_id}` on `/tenants/admin/dashboard`.
- Catch-all precedence `catch_all_depth <= mount.depth` stays intact (`test_mount_shadows_a_catch_all_at_its_prefix` passes unchanged), and `HEAD /admin` with `GET /admin` + mount `/admin` keeps routing to `mount(0)` (`src/rs/vertebra-http/tests/it/router.rs:229-230`).
- Custom HTTP methods (such as `PROPFIND` or `PURGE`) registered via `insert` / `add_route` resolve cleanly and appear in `allowed_methods`.

## Public-Seam Test Blueprint

- Add unit tests in `src/rs/vertebra-core/src/router.rs` and expand `src/rs/vertebra-http/tests/it/router.rs`:
  - `normalize_request_path` and `collapse_repeated_slashes` table: `"/"`, `"///"`, `"/a//b/"`, `"/a/b"`, `"/strict/"` preservation vs trailing-slash folding, and `OwnedPairs` extraction on `"/users//42/"`.
  - `MatchedParams::encode_compact_into` and `RouteMatch::encoded_params` round-trip through `vertebra_core::transport::iter_raw_headers` verifying `[name_len: u8][name][value_len: u16 LE][value]`.
  - Parameterized mounts: `/tenants/{tenant_id:int}` exact match, subpath match, invalid `:int` non-match, static precedence over param mount, nested param mount `/orgs/{org}/teams/{team}`.
  - Existing `test_mount_shadows_a_catch_all_at_its_prefix` and `test_parent_keeps_its_methods_at_the_mount_prefix` (including `HEAD /admin` -> `mount(0)`) stay green.
  - Custom HTTP methods (`PROPFIND`, `PURGE`) resolution and `405` `Allow` reporting.
  - Verify `ZPAGES_HANDLER_ID`, `REALTIME_HANDLER_ID`, `WEBSOCKET_HANDLER_ID`, and `DISCOVERY_HANDLER_ID == 0xFFFE_0000_0000_0004` are all exported from `vertebra_http::routing`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --lib router -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --test it router -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings
```

## Acceptance Criteria

- `vertebra-core::router` owns `Router`, `RouteTable`, `RouteResolution`, `RouterError`, `PathSyntaxError`, `MatchedParams`, `trailing_slash_forms`, `normalize_request_path`, parameterized mounts, `ZPAGES_HANDLER_ID`, `REALTIME_HANDLER_ID`, `WEBSOCKET_HANDLER_ID`, and `DISCOVERY_HANDLER_ID`.
- `MatchedParams::encode_compact_into` writes canonical `[name_len: u8][name][value_len: u16 LE][value]` wire format via `push_compact_pair`.
- `vertebra-http::routing` re-exports `vertebra-core::router` with zero duplicated `matchit` logic.
- All `vertebra-core` router tests and `vertebra-http` `router` integration tests pass with zero Clippy warnings.

## Notes & Discoveries

- `vertebra-py` wraps `vertebra_core::router::Router` directly in `ch01:t11`, eliminating the need for any Python routing fallback.
