# Planner Notes — `ch06-storage-enterprise-signing`

## Files Written

- `spec.md`
- `tasks/t01-s3-sts-session-token.md`
- `tasks/t02-azure-user-delegation-sas.md`
- `tasks/t03-oci-dynamic-par-and-docs.md`
- `planner-notes.md`

## Task Summaries

- `ch06:t01` — Adds optional `session_token` (`X-Amz-Security-Token`, sorted canonical query) to Rust `S3SignConfig`, PyO3 bindings, Python `SigningConfig`, `derive_signing_from_config`, `_SIGNING_BACKFILL_RULES`, and `_native.pyi`.
- `ch06:t02` — Adds pure-Rust Azure Entra ID User Delegation Key fetch (`POST /?restype=service&comp=userdelegationkey`), expiry-aware caching with `401` retry, and `sv=2022-11-02` User Delegation SAS signing/verification wired through `ObjectStoreEngine` and Python `AzureConfig`/`SigningConfig`/`ObjectStoreSigner`.
- `ch06:t03` — Retains `Option<Arc<OciObjectStore>>` on `ObjectStoreEngine`, adds dynamic object-scoped `create_oci_par` over existing Cavage signing in Rust and Python, and synchronizes OKF `object-storage.md` plus `docs/usage/storage*.md`.

## Root Spec Issues

None.

## Open Questions

None.
