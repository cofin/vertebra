---
type: Gotcha
title: Embeddings Limitations
description: Verified runtime boundaries and non-goals for Google Cloud OIDC identity caches, remote gRPC embeddings, and Oracle SQL pushdown.
status: stable
tags:
- agent
- embeddings
- gcp-identity
- vertex-ai
- gemini
- limitations
generated:
  by: flow/0.28.0
  at: "2026-11-12T01:15:00Z"
verified:
- by: agent:executor
  at: "2026-12-20T20:55:00Z"
  commit: "712f80c60"
- by: agent:bb-executor
  at: "2026-12-18T17:50:00Z"
  commit: "86a84d91b"
- by: agent:executor
  at: "2026-12-17T23:27:00Z"
  commit: cd553e2a4
- by: agent:executor
  at: "2026-12-17T01:45:00Z"
  commit: 5adf4c459
- by: agent:flow-executor
  at: "2026-11-17T05:50:00Z"
  commit: 5a833832
- by: agent:flow-executor
  at: "2026-11-13T05:25:00Z"
  commit: 93d7fb1f
- by: agent:flow-sync
  at: "2026-11-12T01:15:00Z"
  commit: c8722c76
sources:
- id: core-gcp-identity
  resource: repo:src/rs/vertebra-core/src/gcp_identity.rs
  title: Audience-scoped GCP OIDC ID token cache and credential paths
- id: gcp-wif-source
  resource: repo:src/rs/vertebra-core/src/gcp_auth/source.rs::parse_external_account_json
  title: Google Cloud external_account workload identity federation parser and source limits
- id: google-embedder
  resource: repo:src/py/vertebra/embeddings/_google.py
  title: VertexEmbedder REST and GeminiEmbedder gRPC embedders
- id: remote-embedder
  resource: repo:src/py/vertebra/embeddings/_remote.py
  title: RemoteEmbedder optional id_token_cache bearer attachment
- id: jwks-verifier
  resource: repo:src/py/vertebra/framework/security/jwt.py::JWKSVerifier
  title: Inbound HTTP and gRPC JWKS JWT verification with key rotation
- id: rust-jwks-ingress
  resource: repo:src/rs/vertebra-http/src/jwks.rs::JwksVerifier
  title: Native Rust HTTP ingress Bearer JWKS verification and claims injection
- id: oracle-embeddings
  resource: repo:src/py/vertebra/db/adapters/oracle/embeddings.py
  title: OracleEmbeddingPushdown optional token_cache and DBA credential boundary
- id: gcp-embeddings-live
  resource: repo:src/py/tests/integration/embeddings/test_gcp_embeddings_live.py
  title: Opt-in live Google Cloud embeddings and OIDC integration suite
---

# Embeddings Limitations

<!-- truth: start -->
- **`authorized_user` ADC OIDC audience boundary**: Google's OAuth token endpoint rejects custom `audience` targets on `authorized_user` refresh-token exchanges and returns an `id_token` whose `aud` claim equals the credential's own `client_id`. Callers targeting Cloud Run service URLs pass `target_service_account` for IAM Credentials `generateIdToken` impersonation, or add the `authorized_user` `client_id` to an IAP backend's `programmaticClients` allowlist [^core-gcp-identity].
- **Workload Identity Federation (`external_account`)**: `parse_external_account_json` (`src/rs/vertebra-core/src/gcp_auth/source.rs`) supports `external_account` credentials across `SyncGcpTokenCache`, `AsyncGcpTokenCache`, `SyncGcpIdTokenCache`, and `AsyncGcpIdTokenCache` for `file`, `url`, `certificate` (X.509 mTLS), and AWS (`environment_id` `aws1`) STS subject-token sources [^gcp-wif-source] [^core-gcp-identity]. `executable` credential sources are rejected for security reasons (raising `ValueError` during cache construction), non-loopback `token_url` and `service_account_impersonation_url` endpoints require `https://`, and OIDC ID token minting requires `service_account_impersonation_url` (`:generateAccessToken`) or `target_service_account` impersonation [^gcp-wif-source] [^core-gcp-identity].
- **Inbound JWKS verification placement**: `SyncGcpIdTokenCache`, `AsyncGcpIdTokenCache`, and `RemoteEmbedder(id_token_cache=...)` mint and attach outbound `Authorization: Bearer` ID tokens. For inbound HTTP requests served through `vertebra-http`, `JwksVerifier` (`src/rs/vertebra-http/src/jwks.rs`) verifies Bearer JWKS tokens natively at the Rust ingress before Python worker dispatch, stripping client-supplied claims headers and injecting verified claims headers [^rust-jwks-ingress]; Python-side [`JWKSVerifier`](../../../../../src/py/vertebra/framework/security/jwt.py)[^jwks-verifier] remains used for gRPC (`GrpcServiceRegistry(jwks_verifier=...)`), framework-level guards, and revocation/in-process ASGI fallback when Rust ingress JWKS offload is not configured [^remote-embedder] [^jwks-verifier] [^rust-jwks-ingress].
- **Oracle pushdown without explicit `token_cache`**: `OracleEmbeddingPushdown(..., token_cache=None)` omits OAuth token injection and requires DBA-configured database credentials such as `DBMS_VECTOR_CHAIN` credential objects [^oracle-embeddings].
- **`VectorBatchView.from_f32_bytes` buffer formats**: `VectorBatchView.from_f32_bytes` rejects buffers other than `u8` and native `f32` (such as `array.array('d')`) with `BufferError`. Byte buffers decode as little-endian, and `f` buffers copy as native-endian.
- **Loopback CI verification and opt-in live Google Cloud suite**: Default CI validates Vertex REST, Gemini multimodal gRPC protobuf frames, and OIDC token exchanges against in-process loopback HTTP/2 mock servers rather than live Google Cloud endpoints [^google-embedder]. Opt-in live coverage lives in `src/py/tests/integration/embeddings/test_gcp_embeddings_live.py` (`@pytest.mark.live_cloud`, `@pytest.mark.live_gcp`, run in both `ci.yml` and `ci-full.yml`) behind `VERTEBRA_LIVE_GCP_EMBEDDINGS=1`, gated per target on a project env var (`VERTEBRA_LIVE_GCP_PROJECT`, `GOOGLE_CLOUD_PROJECT`, or `GCP_PROJECT`, plus optional `VERTEBRA_LIVE_GCP_EMBEDDINGS_MULTIMODAL=1`, `VERTEBRA_LIVE_GCP_VERTEX_MULTIMODAL_LOCATION` defaulting to `global` for `gemini-embedding-2` when `VERTEBRA_LIVE_GCP_LOCATION` is unset, and `VERTEBRA_LIVE_GCP_EMBEDDINGS_GCS_URI`), `GEMINI_API_KEY` / `GOOGLE_API_KEY` or `VERTEBRA_LIVE_GCP_GEMINI_USE_ADC=1` (requires an API key or ADC credentials granted the `generative-language` scope), `VERTEBRA_LIVE_GCP_OIDC_AUDIENCE`, and optional `VERTEBRA_LIVE_GCP_TARGET_SERVICE_ACCOUNT` (`target_service_account`) / `VERTEBRA_LIVE_GCP_QUOTA_PROJECT` (`quota_project_id`) [^gcp-embeddings-live]. `GeminiEmbedder` sends `content-type: application/grpc` because `generativelanguage.googleapis.com` rejects `application/grpc+proto` with HTTP 404, merges HTTP/2 response trailers so `grpc-status` and percent-decoded `grpc-message` propagate, and retries once on `grpc-status: 16` [^google-embedder]. `VertexEmbedder.embed_multimodal` rejects known non-`embedContent` models while allowing unknown or preview model IDs (`get_model_spec(...) is None`) through [^google-embedder]. All four live tests skip cleanly offline when env vars are unset while unmarked config-resolver unit tests in the same module run in default CI; live Vertex AI text (`gemini-embedding-001`), Vertex AI multimodal (`gemini-embedding-2` on `global`), and OIDC ID token cache checks pass against a live Google Cloud project, while live `GeminiEmbedder` embedding returns require `GEMINI_API_KEY` or `generative-language`-scoped ADC [^gcp-embeddings-live].
<!-- truth: end -->

Current embedder architecture is documented in [Shared-Memory Vector Slabs, Zero-Weight Cloud & SQL Embeddings, and Local Broker](embeddings-and-vectors.md).

[^core-gcp-identity]: `src/rs/vertebra-core/src/gcp_identity.rs` — Audience-scoped GCP OIDC ID token cache and credential paths.
[^google-embedder]: `src/py/vertebra/embeddings/_google.py` — `VertexEmbedder` REST and `GeminiEmbedder` gRPC embedders.
[^remote-embedder]: `src/py/vertebra/embeddings/_remote.py` — `RemoteEmbedder` optional `id_token_cache` bearer attachment.
[^jwks-verifier]: `src/py/vertebra/framework/security/jwt.py::JWKSVerifier` — Inbound HTTP and gRPC JWKS JWT verification with key rotation.
[^rust-jwks-ingress]: `src/rs/vertebra-http/src/jwks.rs::JwksVerifier` — Native Rust HTTP ingress Bearer JWKS verification and claims injection.
[^oracle-embeddings]: `src/py/vertebra/db/adapters/oracle/embeddings.py` — `OracleEmbeddingPushdown` optional `token_cache` and DBA credential boundary.
[^gcp-wif-source]: `src/rs/vertebra-core/src/gcp_auth/source.rs::parse_external_account_json` — Google Cloud `external_account` workload identity federation parser and source limits.
[^gcp-embeddings-live]: `src/py/tests/integration/embeddings/test_gcp_embeddings_live.py` — Opt-in live Google Cloud embeddings and OIDC integration suite.
