# Object Storage

`vertebra.storage` provides backend configs, sync and async object stores, file-like readers and writers, presigned URLs, and HTTP Range helpers backed by `vertebra-storage`. See the [object storage guide](../../usage/storage.md) for backend selection and examples.

| Page | Responsibility |
| --- | --- |
| **[Object Stores & Backend Configurations](stores.md)** | Construct sync and async object stores from URIs or backend configs for S3, GCS, Azure, R2, OCI, local, memory, and HTTP, and register them on an app with `StoragePlugin`. |
| **[Readers, Writers, Signing & Range Responses](io.md)** | Read and write objects through file handles, sign URLs, share GCS token caches, stream HTTP byte ranges, and handle storage errors. |
