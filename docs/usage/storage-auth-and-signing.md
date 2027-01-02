# Storage authentication and signed URLs

Configure signing on a store to generate method-specific presigned URLs:

```python
from vertebra.storage import MemoryConfig, SigningConfig, SyncObjectStore

store = SyncObjectStore(
    MemoryConfig(namespace="uploads"),
    signing=SigningConfig(
        provider="hmac", hmac_secret="documentation-example-key",
        endpoint="https://cdn.example.com",
    ),
)
download_url = store.presign_get("avatars/user-1.png", expires_in_secs=900)
upload_url = store.presign_put("avatars/user-1.png", expires_in_secs=300)
print(store.verify_presigned_url(download_url, method="GET"))
```

Output: True. HMAC URLs are verified by your own application before serving an object.

`presign_get`, `presign_put`, and the general `sign` method all default to one-hour expiry and have awaitable equivalents on async stores. `verify_presigned_url` checks HMAC, S3 and R2 SigV4, GCS V4, Azure SAS, and OCI PAR URLs locally, without a network call:

- **GCS**: Needs a local key. Pass `verify_key_pem` (to the method or to `SigningConfig`), or configure `private_key_pem` or HMAC access keys. A store that signs only through IAM `signBlob` has no local key, so verification raises `ValueError`.
- **Azure**: Shared Key SAS URLs verify directly with `azure_access_key`. User Delegation SAS URLs (`sv=2022-11-02`) require passing the 7-tuple `delegation_key=(signed_oid, signed_tid, signed_start, signed_expiry, signed_service, signed_version, value_b64)` to `verify_presigned_url`; omitting `delegation_key` on an Entra ID store raises `ValueError`.
- **OCI**: Static PAR URLs check against the configured PAR token/prefix. Pass `object_path` to also check the object key, and `expires_at` to check the expiry.

## Google Cloud credentials and token caches

Use Application Default Credentials (ADC) in Google Cloud environments, or pass explicit credentials:

```python
import os
from vertebra.storage import GCSConfig, SyncObjectStore

config = GCSConfig(
    bucket="app-assets",
    application_credentials=os.environ["GOOGLE_APPLICATION_CREDENTIALS"],
    service_account_email=os.environ["GCS_SIGNING_SERVICE_ACCOUNT"],
)
store = SyncObjectStore(config)
```

Credential resolution follows a strict order:

1. Explicit options (access token, service account key or path, or application credentials, plus optional target service account impersonation).
2. Ambient ADC file (`GOOGLE_APPLICATION_CREDENTIALS`, then the local gcloud ADC path).
3. Ambient environment bearer tokens (`GOOGLE_OAUTH_ACCESS_TOKEN` or `CLOUDSDK_AUTH_ACCESS_TOKEN`).
4. GCE metadata server (`metadata.google.internal`).

Import the token cache types from `vertebra.storage`:

```python
from vertebra.storage import (
    AsyncGcpIdTokenCache,
    AsyncGcpTokenCache,
    GcpIdTokenSnapshot,
    GcpTokenSnapshot,
    SyncGcpIdTokenCache,
    SyncGcpTokenCache,
)
```

Build a cache from a GCS config with `sync_token_cache()` or `async_token_cache()`, then pass it as `token_cache` to share one token and refresh schedule across multiple stores:

```python
import os
from vertebra.storage import GCSConfig, SyncObjectStore

config = GCSConfig(
    bucket="app-assets",
    service_account_email=os.environ["GCS_SIGNING_SERVICE_ACCOUNT"],
)
cache = config.sync_token_cache()
assets = SyncObjectStore(config, token_cache=cache)
reports = SyncObjectStore(GCSConfig(bucket="app-reports"), token_cache=cache)
```

Cache and store behavior:

- **Shared handles**: Converting a cache between sync and async shares the same underlying token state. Passing a sync cache to an async store converts it automatically, and converting a store between sync and async preserves its shared cache.
- **Proactive refresh**: Tokens refresh before expiry (default 300 seconds skew), coalescing concurrent refreshes. If IAM signing or server-side compose gets HTTP 401, the store drops the rejected token and retries once.
- **Quota project**: Setting `quota_project_id` sends the `x-goog-user-project` header on storage and IAM calls.
- **Ambient opt-out and emulators**: Pass `options={"allow_ambient_adc": "false"}` to require explicit credentials. Set `skip_signature=True` for public buckets or emulators. When `STORAGE_EMULATOR_HOST` is set without an explicit endpoint or credentials, the store targets the emulator unsigned.

### Audience-bound ID tokens (Cloud Run and IAP)

Use `SyncGcpIdTokenCache` or `AsyncGcpIdTokenCache` to mint and cache OIDC ID tokens keyed by audience via `get_token`:

```python
from vertebra.embeddings import RemoteEmbedder
from vertebra.storage import SyncGcpIdTokenCache

id_cache = SyncGcpIdTokenCache()
snapshot = id_cache.get_token("https://embed-svc-xyz.a.run.app")
embedder = RemoteEmbedder(
    endpoint="https://embed-svc-xyz.a.run.app",
    id_token_cache=id_cache,
)
```

- **Service-account keys, GCE metadata, and impersonation**: Mint tokens for any audience, including Cloud Run URLs and IAP OAuth client IDs.
- **Developer user ADC**: Google's OAuth endpoint only issues ID tokens whose audience matches the ADC credential's own client ID. Pass `target_service_account` to impersonate a service account for Cloud Run, or add the ADC client ID to your IAP backend's programmatic clients allowlist.

## GCS V4: local RSA or IAM signing

Configuring a service-account identity enables GCS V4 presigned URLs (1 to 604,800 seconds). With a local private key, signing runs locally. With a service account email or target impersonation account and no local key, signing calls IAM Credentials `signBlob` using ADC or an explicit bearer token:

```python
import os
from vertebra.storage import GCSConfig, SyncObjectStore

store = SyncObjectStore(GCSConfig(
    bucket="app-assets",
    service_account_email=os.environ["GCS_SIGNING_SERVICE_ACCOUNT"],
))
upload_url = store.presign_put("incoming/report.parquet", expires_in_secs=900)
```

The calling identity must have permission to invoke `signBlob` for the signing account. Setting a custom `endpoint` changes the host for both data requests and presigned URLs, so generated URLs are valid only at that custom origin.

## S3 SigV4, STS, and R2

`S3Config` with explicit access keys derives SigV4 presigning automatically (1 to 604,800 seconds). Include `session_token` for AWS STS, IRSA, IAM Roles Anywhere, or SSO temporary credentials:

```python
import os
from vertebra.storage import S3Config, SyncObjectStore

store = SyncObjectStore(S3Config(
    bucket="app-assets", region="us-east-1",
    access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
    secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
    session_token=os.environ.get("AWS_SESSION_TOKEN"),
))
download_url = store.presign_get("reports/latest.parquet", expires_in_secs=900)
```

- **STS session tokens**: When `session_token` is set, SigV4 emits RFC 3986 percent-encoded `X-Amz-Security-Token` sorted alphabetically between `X-Amz-Expires` and `X-Amz-SignedHeaders`, and `verify_presigned_url` enforces exact token parity and rejects duplicate token query parameters.
- **Endpoints**: Set `endpoint` for S3-compatible services, and `allow_http=True` for local HTTP endpoints.
- **Virtual-hosted style**: Setting `virtual_hosted_style=True` places the bucket in the host subdomain. Any custom endpoint must then be a DNS name rather than an IP address.
- **Cloudflare R2**: `R2Config` derives SigV4 signing using region auto and always targets the R2 S3 API host, even when a custom domain is configured.
- **Overrides**: Pass an explicit `SigningConfig` to override derived settings.

## Azure Blob SAS (Shared Key and Entra ID User Delegation)

`AzureConfig` with an `access_key` derives Shared Key Service SAS signing (`sv=2020-12-06`) automatically. You can also sign Shared Key URLs directly without constructing a store:

```python
import os
from vertebra.storage import SigningConfig

upload_url = SigningConfig.sign_azure_sas(
    account="storageaccount", access_key=os.environ["AZURE_STORAGE_KEY"],
    container="incoming", blob_name="report.parquet", method="PUT",
    expires_in_secs=900,
)
```

When `access_key` is omitted and Microsoft Entra ID credentials (`tenant_id`, `client_id`, `client_secret`) are provided, `SyncObjectStore` and `AsyncObjectStore` acquire an OAuth2 token, fetch and cache a User Delegation Key via `POST /?restype=service&comp=userdelegationkey` (`x-ms-version: 2022-11-02`), and mint `sv=2022-11-02` Blob User Delegation SAS URLs (1 to 604,800 seconds):

```python
import os
from vertebra.storage import AsyncObjectStore, AzureConfig

store = AsyncObjectStore(AzureConfig(
    account="storageaccount",
    container="incoming",
    tenant_id=os.environ["AZURE_TENANT_ID"],
    client_id=os.environ["AZURE_CLIENT_ID"],
    client_secret=os.environ["AZURE_CLIENT_SECRET"],
))
upload_url = await store.presign_put("report.parquet", expires_in_secs=900)
```

- GET and HEAD URLs grant read permission (`sp=r`); PUT and POST URLs grant create and write permission (`sp=cw`); DELETE URLs grant delete permission (`sp=d`).
- The native cache reuses bearer tokens and User Delegation Keys with expiry-aware refresh (5-minute refresh skew, max 7-day / `604_800` s lifetime), automatically refreshes when a requested SAS expiry exceeds the cached key's `signed_expiry`, and invalidates/retries once on HTTP `401`.
- Optional `token_endpoint` overrides the default Entra ID OAuth2 endpoint (`https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token`); non-loopback `http://` URLs and any `http://` URL under `tls_profile="strict"` are rejected.
- `AsyncObjectStore.presign_get` and `presign_put` await the native UDK request off the asyncio event loop.
- Partial or blank Entra ID credentials fail closed with `ImproperConfigurationError`.

## OCI pre-authenticated requests (Static and Dynamic)

Use an existing OCI PAR token or URL prefix with `OCIConfig` for zero-I/O static PAR URLs:

```python
import os
from vertebra.storage import OCIConfig, SyncObjectStore

store = SyncObjectStore(OCIConfig(
    bucket="app-assets", namespace="tenancy", region="us-ashburn-1",
    par_url_prefix=os.environ["OCI_PAR_URL_PREFIX"],
))
download_url = store.presign_get("reports/latest.parquet", expires_in_secs=900)
```

When Cavage API signing credentials (`tenancy_ocid`, `user_ocid`, `fingerprint`, and `private_key_pem` or `private_key_path`) are configured without a static PAR token or prefix, `presign_get`, `presign_put`, and `sign` mint dynamic object-scoped, time-bounded PARs (`POST /n/{ns}/b/{bucket}/p/`, 1 to 604,800 seconds). You can also call `create_oci_par` directly on any Cavage-authenticated `SyncObjectStore` or `AsyncObjectStore` to receive the full `OciParResult` metadata:

```python
import os
from vertebra.storage import AsyncObjectStore, OCIConfig

store = AsyncObjectStore(OCIConfig(
    bucket="app-assets",
    namespace="tenancy",
    region="us-ashburn-1",
    tenancy_ocid=os.environ["OCI_TENANCY_OCID"],
    user_ocid=os.environ["OCI_USER_OCID"],
    fingerprint=os.environ["OCI_KEY_FINGERPRINT"],
    private_key_path=os.environ["OCI_PRIVATE_KEY_PATH"],
))
download_url = await store.presign_get("reports/latest.parquet", expires_in_secs=900)
par = await store.create_oci_par(
    "incoming/report.parquet",
    access_type="ObjectWrite",
    expires_in_secs=900,
)
print(par.url, par.id, par.time_expires)
```

- Static `par_token` / `par_url_prefix` remains zero-I/O for `presign_get` and `presign_put` even when Cavage credentials are also configured; calling `create_oci_par` always creates a dynamic object-scoped PAR.
- Dynamic PAR presigning maps `GET`/`HEAD` to `ObjectRead` and `PUT`/`POST` to `ObjectWrite`; unsupported methods raise `ValueError`.
- Partial or blank Cavage credential sets fail closed with `ImproperConfigurationError`. Use `SigningConfig.sign_oci_headers` to generate standalone Cavage request headers.

See [object storage](storage.md), [Parquet and framework adapters](storage-parquet-and-orm.md), and the [storage API reference](../reference/storage/index.md).
