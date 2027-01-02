# Planner Notes — `ch04-ipc-cross-uid-slab-dbrpc`

## Files Written

- `chapters/ch04-ipc-cross-uid-slab-dbrpc/spec.md`
- `chapters/ch04-ipc-cross-uid-slab-dbrpc/tasks/t01-unix-peer-auth-policy.md`
- `chapters/ch04-ipc-cross-uid-slab-dbrpc/tasks/t02-bounded-arrow-slab-ring-with-spill.md`
- `chapters/ch04-ipc-cross-uid-slab-dbrpc/tasks/t03-cross-process-dbrpc-uds-endpoint.md`
- `chapters/ch04-ipc-cross-uid-slab-dbrpc/planner-notes.md`

## Task Summaries

- `ch04:t01` — Add opt-in Unix `PeerAuthPolicy` (`SameUid` `0o700`/`0o600`, `AllowGid(gid)` `0o750`/`0o660` matching primary effective GID, `AllowUids(Vec<u32>)` UID-allowlisted via `SO_PEERCRED`/`getpeereid` + constant-time shared secret) with separate server-bind vs client-attach predicates in `broker_attach/unix.rs` and macOS `fchmod`/`fchown` `EINVAL`/`ENOTSUP` `fstat` verification in `shm/unix.rs`, keeping Windows Named Pipe behavior intact (`depends_on: ["ch01:t02"]`).
- `ch04:t02` — Add `ShmRegion::create_anonymous_or_spill` (`memfd` on Linux, unlinked `<= 30`-byte `shm_open` on macOS, immediately unlinked file-backed mmap spill with `unlink_name = None` under constrained `/dev/shm`, `WindowsSection` on Windows) and fixed-memory bounded `ArrowSlabRing` (`CacheLine<T>`-isolated `RT-07` header, `RT-03` memory ordering, `ArrowStreamSource` under `all(feature = "arrow-shm", feature = "arrow-ffi")`) in `vertebra-db/src/arrow_shm.rs` (`depends_on: ["ch04:t01", "ch02:t02"]`).
- `ch04:t03` — Implement cross-process DBRPC / Arrow-stream SPSC ring endpoint over UDS + `SCM_RIGHTS` (`crates/vertebra-core/src/dbrpc/endpoint.rs`), verify multi-process Arrow batch streaming between separate OS processes in `vertebra-core` and `vertebra-db`, and update OKF chapters `broker-and-shm-leases.md` and `ring-buffers-and-shm.md` (`depends_on: ["ch04:t01", "ch04:t02", "ch02:t04"]`).

## Root Spec Issues

- **Named SHM `AllowUids` safety boundary (`ch04:t01`)**: POSIX `shm_open` mode bits cannot express per-UID allowlists without world-writable `0o666` permissions; `create_named_with_policy(..., PeerAuthPolicy::AllowUids(_))` fails closed (`ShmError::UnsupportedPolicy`), while `open_named_with_policy` enforces UID allowlist `fstat` validation and cross-UID SHM uses `SCM_RIGHTS` anonymous `memfd`/`shm_open` FDs.

## Open Questions

None.
