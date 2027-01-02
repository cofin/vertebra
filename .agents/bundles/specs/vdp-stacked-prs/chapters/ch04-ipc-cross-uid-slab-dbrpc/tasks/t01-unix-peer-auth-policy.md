---
type: Task
id: "ch04:t01"
chapter_id: ch04-ipc-cross-uid-slab-dbrpc
title: "Add opt-in Unix PeerAuthPolicy to broker_attach and shm"
description: "Introduce PeerAuthPolicy (SameUid, AllowGid, AllowUids) across Unix broker_attach and shm with SO_PEERCRED/getpeereid enforcement and negative tests."
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on:
  - "ch01:t02"
read_set:
  - crates/vertebra-core/src/lib.rs
  - crates/vertebra-core/src/broker_attach.rs
  - crates/vertebra-core/src/broker_attach/unix.rs
  - crates/vertebra-core/src/broker_attach/windows.rs
  - crates/vertebra-core/src/broker_attach/tests.rs
  - crates/vertebra-core/src/shm.rs
  - crates/vertebra-core/src/shm/unix.rs
  - crates/vertebra-core/tests/it/shm.rs
files:
  - crates/vertebra-core/src/lib.rs
  - crates/vertebra-core/src/shm.rs
  - crates/vertebra-core/src/shm/unix.rs
  - crates/vertebra-core/src/broker_attach.rs
  - crates/vertebra-core/src/broker_attach/unix.rs
  - crates/vertebra-core/src/broker_attach/windows.rs
tests:
  - crates/vertebra-core/src/broker_attach/tests.rs
  - crates/vertebra-core/src/shm/unix.rs
  - crates/vertebra-core/tests/it/shm.rs
estimated_loc: 380
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: "agent:executor"
claimed_at: "2027-01-02T02:44:00Z"
commit: "48de80298"
last_verified_commit: "48de80298"
last_verified_at: "2027-01-02T03:31:40Z"
verification_evidence: "cargo test -p vertebra-core --lib broker_attach (6/6), --lib shm (52/52), --test it shm (31/31)"
sources:
  - id: core-lib
    resource: repo:crates/vertebra-core/src/lib.rs
    title: "vertebra-core public module re-exports"
  - id: core-broker-attach
    resource: repo:crates/vertebra-core/src/broker_attach.rs::BrokerAttachServer
    title: "BrokerAttachServer, BrokerAttachClient, and AttachError definitions"
  - id: core-attach-unix
    resource: repo:crates/vertebra-core/src/broker_attach/unix.rs::verify_peer_uid
    title: "Unix UDS permission checks and peer credential verification"
  - id: core-attach-win
    resource: repo:crates/vertebra-core/src/broker_attach/windows.rs::derive_pipe_name
    title: "Windows Named Pipe broker attachment implementation"
  - id: core-shm
    resource: repo:crates/vertebra-core/src/shm.rs::ShmRegion
    title: "ShmRegion and ShmError types"
  - id: core-shm-unix
    resource: repo:crates/vertebra-core/src/shm/unix.rs::create_shm_open_region
    title: "Unix named SHM creation, opening, and stat UID validation"
tags:
  - ipc
  - security
  - broker
  - shm
  - unix
---

# `ch04:t01` — Add opt-in Unix `PeerAuthPolicy` to `broker_attach` and `shm`

## Objective & Scope Boundary

Add opt-in Unix `PeerAuthPolicy` (`SameUid` strict default `0o700`/`0o600`, `AllowGid(gid)` `0o750`/`0o660`, `AllowUids(Vec<u32>)` UID-allowlisted via `SO_PEERCRED`/`getpeereid` + constant-time shared secret) to `crates/vertebra-core/src/broker_attach/unix.rs` and `crates/vertebra-core/src/shm/unix.rs` [^core-attach-unix][^core-shm-unix]. Preserve existing `SameUid` defaults and Windows Named Pipe current-user-SID behavior verbatim [^core-attach-win].

Out of scope: `ArrowSlabRing` (`ch04:t02`), cross-process DBRPC endpoint (`ch04:t03`), and PyO3 wrapper changes.

## Bounded Read Manifest

- `crates/vertebra-core/src/lib.rs` — Public re-exports [^core-lib].
- `crates/vertebra-core/src/broker_attach.rs` and `broker_attach/{unix.rs,windows.rs,tests.rs}` — Current attach server/client, `RedactedSecret`, and Unix/Windows tests [^core-broker-attach][^core-attach-unix][^core-attach-win].
- `crates/vertebra-core/src/shm.rs` and `shm/unix.rs` — `ShmError`, `validate_stat_mode_and_uid`, `create_named`, and `open_named` [^core-shm][^core-shm-unix].
- `crates/vertebra-core/tests/it/shm.rs` — Existing SHM integration tests.

## Symbol & Signature Contracts

Implement the `PeerAuthPolicy` contracts from `chapters/ch04-ipc-cross-uid-slab-dbrpc/spec.md` Section 2:

- **`crates/vertebra-core/src/shm.rs` & `lib.rs`**:
  - Define `PeerAuthPolicy` (`SameUid` default, `AllowGid(u32)`, `AllowUids(Vec<u32>)`) and `ShmError::UnsupportedPolicy(&'static str)`.
  - Re-export `PeerAuthPolicy` in `vertebra_core::broker_attach` and crate root `vertebra_core::PeerAuthPolicy`.
- **`crates/vertebra-core/src/broker_attach.rs` & `broker_attach/unix.rs`**:
  - Store `policy: PeerAuthPolicy` on `BrokerAttachServer` (Unix) and add `BrokerAttachServer::bind_with_policy` and `BrokerAttachClient::attach_with_policy`.
  - Keep `BrokerAttachServer::bind` and `BrokerAttachClient::attach` delegating to `PeerAuthPolicy::SameUid`.
  - Factor `pub(crate) fn query_peer_creds(stream: &UnixStream) -> Result<(u32, u32), AttachError>` (`SO_PEERCRED` on Linux, `getpeereid` on macOS/BSD) and `pub(crate) fn authorize_peer_creds(peer_uid: u32, peer_gid: u32, local_uid: u32, policy: &PeerAuthPolicy) -> Result<(), AttachError>` so `ch04:t03` reuses the exact same verification logic. Document explicitly that `AllowGid(gid)` matches the peer's **primary effective GID** (`peer_gid == gid` from `SO_PEERCRED`/`getpeereid`; supplementary groups are not queried).
  - Factor `pub(crate) fn check_parent_dir_security_with_policy` and `pub(crate) fn check_socket_security_with_policy` with explicit **server-bind** vs **client-attach** role predicates (`SecurityCheckRole::{ServerBind, ClientAttach}` or separate `_for_bind` / `_for_attach` helpers) for reuse by `dbrpc/endpoint.rs` (`ch04:t03`):
    - **Server-bind predicates** (`meta.uid() == euid` required on the parent dir in all modes):
      - `SameUid`: parent dir owned by `euid` with exact mode `0o700`, socket chmod `0o600`.
      - `AllowGid(gid)`: parent dir owned by `euid` with exact mode `0o750` and group `gid`, socket chmod `0o660` (and group `gid`), rejecting world bits.
      - `AllowUids(uids)`: reject empty `uids`, require parent dir owned by `euid` with `(mode & 0o022) == 0` (not group/world writable, e.g. `0o711`/`0o755`), socket chmod `0o666` strictly gated by `SO_PEERCRED`/`getpeereid` UID check BEFORE secret verification.
    - **Client-attach predicates** (allow cross-UID peer server ownership under `AllowGid`/`AllowUids` while rejecting symlinks, non-sockets, and insecure permissions):
      - `SameUid`: parent dir `uid == client_euid` with mode `0o700`; socket `uid == client_euid` with mode `0o600`.
      - `AllowGid(gid)`: parent dir `(uid == client_euid || meta.gid() == gid)` with mode `0o750` (zero world bits, not group-writable); socket `(uid == client_euid || meta.gid() == gid)` with mode `0o660` (zero world bits).
      - `AllowUids(uids)`: reject empty `uids`; parent dir `(uid == client_euid || uids.contains(&uid))` with `(mode & 0o022) == 0`; socket `(uid == client_euid || uids.contains(&uid))` (socket mode `0o666` permitted because server credentials are verified via `query_peer_creds` before sending the secret).
- **`crates/vertebra-core/src/broker_attach/windows.rs`**:
  - Implement `bind_with_policy` and `attach_with_policy`: delegate `PeerAuthPolicy::SameUid` to the existing current-user-SID Named Pipe flow and return `Err(AttachError::UnsupportedPlatform)` for `AllowGid` / `AllowUids` (explicitly documented in rustdoc).
- **`crates/vertebra-core/src/shm/unix.rs`**:
  - Add `ShmRegion::create_named_with_policy(name, size, policy)` and `ShmRegion::open_named_with_policy(name, size, policy)` (plus `open_named_full_with_policy`).
  - Generalize `validate_stat_mode_and_uid` into `validate_stat_with_policy(st, is_file_backed, local_uid, policy)`:
    - `SameUid`: `st.st_uid == local_uid`.
    - `AllowGid(gid)`: `(st.st_mode & 0o007) == 0` and `(st.st_uid == local_uid || st.st_gid == gid)`.
    - `AllowUids(uids)`: non-empty `uids` and `(st.st_uid == local_uid || uids.contains(&st.st_uid))`.
  - In `create_named_with_policy`:
    - `SameUid`: mode `0o600` (existing path).
    - `AllowGid(gid)`: `shm_open(..., 0o660)` followed by `libc::fchmod(fd, 0o660)` to neutralize `umask` and `libc::fchown(fd, u32::MAX, gid)` when `gid != getegid()`. On macOS/XNU, where `fchmod`/`fchown` on a POSIX `shm_open` FD can fail with `EINVAL` or `ENOTSUP`, catch `EINVAL`/`ENOTSUP` specifically and verify the resulting mode and group via `libc::fstat` (failing closed with `EACCES` if `(st.st_mode & 0o007) != 0`, `(st.st_mode & 0o060) != 0o060`, or `st.st_gid != gid`), documenting the `umask` caveat for macOS callers.
    - `AllowUids(_)`: return `Err(ShmError::UnsupportedPolicy("AllowUids requires SCM_RIGHTS FD transfer rather than named SHM"))`.

## Edge Cases & Error Semantics

- **Empty `AllowUids`**: `AllowUids(vec![])` fails closed with `AttachError::AuthFailed` (never matches any peer) on both bind and attach, and fails `validate_stat_with_policy` with `EACCES`.
- **Symlink & world-writable rejection**: Parent directory or socket symlink always returns `AttachError::InsecurePermissions`. Under `SameUid`, `0o750` dir or `0o660` socket fails. Under `AllowGid`, `0o755` dir, `0o770` dir, or `0o664` socket fails. Under `AllowUids`, `0o775` or `0o777` parent dir fails.
- **Secret still mandatory**: `AllowGid` and `AllowUids` still enforce constant-time `RedactedSecret::matches_constant_time`; a peer with an allowed UID/GID and a wrong secret is rejected with `AttachError::AuthFailed` and receives zero `SCM_RIGHTS` FDs.
- **Primary Effective GID Matching**: `SO_PEERCRED` (Linux) and `getpeereid` (macOS/BSD) expose only the peer's primary effective GID (`egid`), not supplementary groups; `AllowGid(gid)` checks `peer_gid == gid` and documents this constraint in rustdoc.
- **Process `umask` & macOS `fchmod`/`fchown` Handling**: On Linux, `fchmod(fd, 0o660)` after `shm_open` under `AllowGid` ensures `0o660` holds even under restrictive `umask 0o077`. On macOS/XNU, `fchmod`/`fchown` on POSIX `shm_open` FDs can return `EINVAL` or `ENOTSUP`; catch those two errnos, verify actual permissions and group via `fstat`, and fail closed if the process `umask` stripped `0o060` or the group does not match `gid`.

## Public-Seam Test Blueprint

1. **Live UDS `PeerAuthPolicy` tests in `crates/vertebra-core/src/broker_attach/tests.rs`**:
   - `SameUid` default succeeds on `0o700`/`0o600` with valid secret, rejects wrong secret (`AuthFailed`), rejects `0o750` parent dir (`InsecurePermissions`).
   - `AllowGid(current_gid())` succeeds on `0o750`/`0o660` with valid secret, rejects wrong secret (`AuthFailed`), rejects `0o755` parent dir (`InsecurePermissions`).
   - `AllowUids(vec![current_uid()])` succeeds on `0o711` dir with valid secret; `AllowUids(vec![current_uid().wrapping_add(1)])` rejects the real local client over kernel `SO_PEERCRED`/`getpeereid` with `AttachError::AuthFailed` before secret exchange; `AllowUids(vec![])` fails closed; `0o777` parent dir fails with `InsecurePermissions`.
2. **Direct credential & server-bind vs client-attach predicate matrix tests (`authorize_peer_creds`, `check_*_security_with_policy`, `validate_stat_with_policy`)**:
   - Exhaustively test unauthorized UID, unauthorized primary effective GID, mismatched owner + world-readable bit `0o004`, server-bind rejecting non-`euid` parent dir while client-attach accepts an allowlisted peer UID or matching GID, and authorized cross-UID/cross-GID pairs without requiring root privileges.
3. **Unix SHM policy tests in `crates/vertebra-core/src/shm/unix.rs` & `tests/it/shm.rs`**:
   - `create_named_with_policy(..., AllowGid(current_gid()))` creates mode `0o660` (tolerating macOS `EINVAL`/`ENOTSUP` with `fstat` verification) and opens via `open_named_with_policy`.
   - `create_named_with_policy(..., AllowUids(vec![current_uid()]))` returns `Err(ShmError::UnsupportedPolicy(_))`.

## Verification

```bash
cargo test -p vertebra-core --lib broker_attach --quiet \
  && cargo test -p vertebra-core --lib shm --quiet \
  && cargo test -p vertebra-core --test it shm --quiet
```

## Acceptance Criteria

- Default `BrokerAttachServer::bind` / `BrokerAttachClient::attach` and `ShmRegion::create_named` / `open_named` preserve strict `SameUid` (`0o700`/`0o600`) behavior.
- Opt-in `AllowGid` and `AllowUids` enforce exact directory/socket/SHM modes, kernel `SO_PEERCRED`/`getpeereid` checks, and constant-time secret verification.
- Negative rejection tests cover unauthorized UID, unauthorized GID, empty allowlist, wrong secret, and insecure permissions.
- Windows code compiles cleanly and explicitly documents current-user-SID Named Pipe behavior (`UnsupportedPlatform` for Unix-only policies).

## Notes & Discoveries

- Factoring `query_peer_creds`, `authorize_peer_creds`, and `check_*_security_with_policy` as `pub(crate)` in `broker_attach/unix.rs` lets `ch04:t03` (`dbrpc/endpoint.rs`) reuse identical peer-auth enforcement with zero duplication.

[^core-lib]: `crates/vertebra-core/src/lib.rs` — `vertebra-core` public module re-exports.
[^core-broker-attach]: `crates/vertebra-core/src/broker_attach.rs::BrokerAttachServer` — `BrokerAttachServer`, `BrokerAttachClient`, and `AttachError` definitions.
[^core-attach-unix]: `crates/vertebra-core/src/broker_attach/unix.rs::verify_peer_uid` — Unix UDS permission checks and peer credential verification.
[^core-attach-win]: `crates/vertebra-core/src/broker_attach/windows.rs::derive_pipe_name` — Windows Named Pipe broker attachment implementation.
[^core-shm]: `crates/vertebra-core/src/shm.rs::ShmRegion` — `ShmRegion` and `ShmError` types.
[^core-shm-unix]: `crates/vertebra-core/src/shm/unix.rs::create_shm_open_region` — Unix named SHM creation, opening, and stat UID validation.
