"""Type stubs for the vertebra.storage._native native extension module."""

import asyncio
from collections.abc import Awaitable, Buffer, Callable, Generator, Sequence
from typing import Any, final

FREE_THREADED: bool
GIL_USED: bool

__all__ = [
    "FREE_THREADED",
    "GIL_USED",
    "AsyncMultipartUpload",
    "AsyncObjectStore",
    "AsyncStreamReader",
    "ObjectMeta",
    "StorageBuffer",
    "SyncMultipartUpload",
    "SyncObjectStore",
    "SyncStreamReader",
    "TaskAwaitable",
    "assemble_gcs_iam_v4_url",
    "build_gcs_v4_canonical_request",
    "chunk_r2_uniform_parts",
    "create_oci_par",
    "create_oci_par_async",
    "sign_aws_sigv4_headers",
    "sign_azure_sas_url",
    "sign_azure_user_delegation_sas_url",
    "sign_azure_user_delegation_sas_url_async",
    "sign_gcs_v4_iam_url",
    "sign_gcs_v4_iam_url_async",
    "sign_hmac_url",
    "sign_oci_cavage_headers",
    "sign_oci_par_url",
    "sign_s3_v4_url",
    "verify_azure_sas_url",
    "verify_azure_user_delegation_sas_url",
    "verify_gcs_v4_url",
    "verify_hmac_url",
    "verify_oci_par_url",
    "verify_s3_v4_url",
]

@final
class StorageBuffer:
    def __new__(cls) -> StorageBuffer: ...
    def __buffer__(self, flags: int, /) -> memoryview: ...
    def __len__(self) -> int: ...
    def to_bytes(self) -> bytes: ...

@final
class TaskAwaitable:
    def __new__(cls) -> TaskAwaitable: ...
    def __await__(self) -> Generator[object, None, Any]: ...
    def __repr__(self) -> str: ...
    def done(self) -> bool: ...
    def cancelled(self) -> bool: ...
    def result(self) -> Any: ...
    def exception(self) -> BaseException | None: ...
    def cancel(self, msg: object = None) -> bool: ...
    def add_done_callback(self, callback: Callable[..., object], *, context: object = None) -> None: ...
    def remove_done_callback(self, callback: object) -> int: ...
    def get_loop(self) -> asyncio.AbstractEventLoop: ...
    @property
    def _asyncio_future_blocking(self) -> bool: ...
    @_asyncio_future_blocking.setter
    def _asyncio_future_blocking(self, value: bool) -> None: ...
    @property
    def _loop(self) -> asyncio.AbstractEventLoop: ...
    @property
    def _log_traceback(self) -> bool: ...
    @_log_traceback.setter
    def _log_traceback(self, value: bool) -> None: ...
    @property
    def _state(self) -> str: ...

@final
class ObjectMeta:
    def __new__(cls) -> ObjectMeta: ...
    @property
    def path(self) -> str: ...
    @property
    def size(self) -> int: ...
    @property
    def last_modified(self) -> str: ...
    @property
    def etag(self) -> str | None: ...
    @property
    def version(self) -> str | None: ...
    @property
    def content_type(self) -> str | None: ...
    @property
    def attributes(self) -> dict[str, str]: ...
    @property
    def sha256(self) -> str | None: ...
    @property
    def crc32c(self) -> str | None: ...
    @property
    def md5(self) -> str | None: ...
    def fields(
        self,
    ) -> tuple[
        str, int, str, str | None, str | None, str | None, dict[str, str], str | None, str | None, str | None
    ]: ...
    def __repr__(self) -> str: ...

@final
class SyncStreamReader:
    def __new__(cls) -> SyncStreamReader: ...
    def __iter__(self) -> SyncStreamReader: ...
    def __next__(self) -> StorageBuffer: ...
    def next_chunk(self) -> StorageBuffer | None: ...
    def close(self) -> None: ...

@final
class AsyncStreamReader:
    def __new__(cls) -> AsyncStreamReader: ...
    def __aiter__(self) -> AsyncStreamReader: ...
    def __anext__(self) -> TaskAwaitable: ...
    def next_chunk(self) -> TaskAwaitable: ...
    def aclose(self) -> TaskAwaitable: ...
    def close(self) -> None: ...

@final
class SyncMultipartUpload:
    def __new__(cls) -> SyncMultipartUpload: ...
    def write_part(self, data: Buffer | bytes) -> None: ...
    def complete(self) -> ObjectMeta: ...
    def abort(self) -> None: ...

@final
class AsyncMultipartUpload:
    def __new__(cls) -> AsyncMultipartUpload: ...
    def write_part(self, data: Buffer | bytes) -> TaskAwaitable: ...
    def complete(self) -> TaskAwaitable: ...
    def abort(self) -> TaskAwaitable: ...

@final
class SyncObjectStore:
    def __new__(
        cls,
        url: str,
        options: dict[str, str] | None = None,
        token_cache_capsule: object | None = None,
    ) -> SyncObjectStore: ...
    @property
    def scheme(self) -> str: ...
    @property
    def supports_atomic_rename(self) -> bool: ...
    def to_async(self) -> AsyncObjectStore: ...
    def put(
        self,
        path: str,
        data: Buffer | bytes,
        *,
        content_type: str | None = None,
        attributes: dict[str, str] | None = None,
        if_not_exists: bool = False,
        if_match: str | None = None,
        if_none_match: str | None = None,
        checksum: bool = False,
        expected_sha256: str | None = None,
        expected_crc32c: str | None = None,
        expected_md5: str | None = None,
        kms_key_name: str | None = None,
    ) -> ObjectMeta: ...
    def put_file(
        self,
        path: str,
        file_path: str,
        *,
        checksum: bool = False,
        expected_sha256: str | None = None,
        expected_crc32c: str | None = None,
        expected_md5: str | None = None,
        kms_key_name: str | None = None,
    ) -> ObjectMeta: ...
    def get_file(
        self,
        path: str,
        file_path: str,
        *,
        expected_sha256: str | None = None,
    ) -> ObjectMeta: ...
    def get_files(self, pairs: list[tuple[str, str]], *, concurrency: int = 16) -> list[ObjectMeta]: ...
    def put_files(self, pairs: list[tuple[str, str]], *, concurrency: int = 16) -> list[ObjectMeta]: ...
    def compose(self, sources: list[str], dst: str, *, content_type: str | None = None) -> ObjectMeta: ...
    def create_multipart(
        self,
        path: str,
        *,
        content_type: str | None = None,
        attributes: dict[str, str] | None = None,
        if_not_exists: bool = False,
        if_match: str | None = None,
        if_none_match: str | None = None,
        checksum: bool = False,
        expected_sha256: str | None = None,
        expected_crc32c: str | None = None,
        expected_md5: str | None = None,
        kms_key_name: str | None = None,
    ) -> SyncMultipartUpload: ...
    def put_multipart(self, path: str, parts: list[Buffer | bytes]) -> ObjectMeta: ...
    def get(self, path: str, *, expected_sha256: str | None = None) -> bytes: ...
    def get_buffer(self, path: str) -> StorageBuffer: ...
    def get_stream(
        self,
        path: str,
        *,
        chunk_size: int | None = None,
        expected_sha256: str | None = None,
    ) -> SyncStreamReader: ...
    def get_range(
        self,
        path: str,
        offset: int,
        length: int,
        *,
        expected_sha256: str | None = None,
    ) -> bytes: ...
    def head(self, path: str) -> ObjectMeta: ...
    def exists(self, path: str) -> bool: ...
    def delete(self, path: str) -> None: ...
    def delete_many(self, paths: Sequence[str], *, batch_size: int = 1000) -> int: ...
    def delete_prefix(self, prefix: str, *, batch_size: int = 1000) -> int: ...
    def copy(self, src: str, dst: str, *, if_not_exists: bool = False) -> None: ...
    def rename(
        self,
        src: str,
        dst: str,
        *,
        if_not_exists: bool = False,
        atomic_only: bool = False,
    ) -> None: ...
    def list_page(
        self,
        prefix: str | None = None,
        offset: str | None = None,
        limit: int = 1000,
    ) -> tuple[list[ObjectMeta], str | None]: ...
    def list_with_delimiter(
        self,
        prefix: str | None = None,
    ) -> tuple[list[ObjectMeta], list[str]]: ...
    def list(self, prefix: str | None = None) -> list[ObjectMeta]: ...
    def sign_azure_user_delegation_sas(
        self,
        method: str,
        blob_path: str,
        expires_in_secs: int = 3600,
        timestamp: int | None = None,
    ) -> str: ...
    def create_oci_par(
        self,
        object_path: str,
        *,
        access_type: str = "ObjectRead",
        expires_in_secs: int = 3600,
        timestamp: int | None = None,
        name: str | None = None,
    ) -> tuple[str, str, str, str, str, str, str | None, str]: ...

@final
class AsyncObjectStore:
    def __new__(
        cls,
        url: str,
        options: dict[str, str] | None = None,
        token_cache_capsule: object | None = None,
    ) -> AsyncObjectStore: ...
    @property
    def scheme(self) -> str: ...
    @property
    def supports_atomic_rename(self) -> bool: ...
    def to_sync(self) -> SyncObjectStore: ...
    def put(
        self,
        path: str,
        data: Buffer | bytes,
        *,
        content_type: str | None = None,
        attributes: dict[str, str] | None = None,
        if_not_exists: bool = False,
        if_match: str | None = None,
        if_none_match: str | None = None,
        checksum: bool = False,
        expected_sha256: str | None = None,
        expected_crc32c: str | None = None,
        expected_md5: str | None = None,
        kms_key_name: str | None = None,
    ) -> TaskAwaitable: ...
    def put_file(
        self,
        path: str,
        file_path: str,
        *,
        checksum: bool = False,
        expected_sha256: str | None = None,
        expected_crc32c: str | None = None,
        expected_md5: str | None = None,
        kms_key_name: str | None = None,
    ) -> TaskAwaitable: ...
    def get_file(
        self,
        path: str,
        file_path: str,
        *,
        expected_sha256: str | None = None,
    ) -> TaskAwaitable: ...
    def get_files(self, pairs: list[tuple[str, str]], *, concurrency: int = 16) -> TaskAwaitable: ...
    def put_files(self, pairs: list[tuple[str, str]], *, concurrency: int = 16) -> TaskAwaitable: ...
    def compose(self, sources: list[str], dst: str, *, content_type: str | None = None) -> TaskAwaitable: ...
    def create_multipart(
        self,
        path: str,
        *,
        content_type: str | None = None,
        attributes: dict[str, str] | None = None,
        if_not_exists: bool = False,
        if_match: str | None = None,
        if_none_match: str | None = None,
        checksum: bool = False,
        expected_sha256: str | None = None,
        expected_crc32c: str | None = None,
        expected_md5: str | None = None,
        kms_key_name: str | None = None,
    ) -> TaskAwaitable: ...
    def put_multipart(self, path: str, parts: list[Buffer | bytes]) -> TaskAwaitable: ...
    def get(self, path: str, *, expected_sha256: str | None = None) -> Awaitable[bytes]: ...
    def get_buffer(self, path: str) -> Awaitable[StorageBuffer]: ...
    def get_stream(
        self,
        path: str,
        *,
        chunk_size: int | None = None,
        expected_sha256: str | None = None,
    ) -> AsyncStreamReader: ...
    def get_range(
        self,
        path: str,
        offset: int,
        length: int,
        *,
        expected_sha256: str | None = None,
    ) -> Awaitable[bytes]: ...
    def head(self, path: str) -> Awaitable[ObjectMeta]: ...
    def exists(self, path: str) -> Awaitable[bool]: ...
    def delete(self, path: str) -> TaskAwaitable: ...
    def delete_many(self, paths: Sequence[str], *, batch_size: int = 1000) -> Awaitable[int]: ...
    def delete_prefix(self, prefix: str, *, batch_size: int = 1000) -> TaskAwaitable: ...
    def copy(self, src: str, dst: str, *, if_not_exists: bool = False) -> TaskAwaitable: ...
    def rename(
        self,
        src: str,
        dst: str,
        *,
        if_not_exists: bool = False,
        atomic_only: bool = False,
    ) -> TaskAwaitable: ...
    def list(self, prefix: str | None = None) -> TaskAwaitable: ...
    def list_page(
        self,
        prefix: str | None = None,
        offset: str | None = None,
        limit: int = 1000,
    ) -> TaskAwaitable: ...
    def list_with_delimiter(
        self,
        prefix: str | None = None,
    ) -> TaskAwaitable: ...
    def sign_azure_user_delegation_sas(
        self,
        method: str,
        blob_path: str,
        expires_in_secs: int = 3600,
        timestamp: int | None = None,
    ) -> TaskAwaitable: ...
    def create_oci_par(
        self,
        object_path: str,
        *,
        access_type: str = "ObjectRead",
        expires_in_secs: int = 3600,
        timestamp: int | None = None,
        name: str | None = None,
    ) -> TaskAwaitable: ...

def sign_hmac_url(
    base_url: str,
    secret: str,
    method: str,
    expires_in_secs: int = 3600,
    timestamp: int | None = None,
) -> str: ...
def verify_hmac_url(
    signed_url: str,
    secret: str,
    method: str,
    timestamp: int,
) -> bool: ...
def sign_s3_v4_url(
    bucket: str,
    region: str,
    access_key_id: str,
    secret_access_key: str,
    method: str,
    object_path: str,
    expires_in_secs: int = 3600,
    timestamp: int | None = None,
    endpoint: str | None = None,
    virtual_hosted_style: bool = False,
    session_token: str | None = None,
) -> str: ...
def verify_s3_v4_url(
    bucket: str,
    region: str,
    access_key_id: str,
    secret_access_key: str,
    method: str,
    signed_url: str,
    timestamp: int,
    endpoint: str | None = None,
    virtual_hosted_style: bool = False,
    session_token: str | None = None,
) -> bool: ...
def sign_gcs_v4_iam_url(
    bucket: str,
    service_account_email: str,
    method: str,
    object_path: str,
    expires_in_secs: int = 3600,
    timestamp: int | None = None,
    iam_endpoint: str = "https://iamcredentials.googleapis.com",
    access_token: str | None = None,
    private_key_pem: str | None = None,
    endpoint: str | None = None,
    token_cache_capsule: object | None = None,
    kms_key_name: str | None = None,
) -> str: ...
def sign_gcs_v4_iam_url_async(
    bucket: str,
    service_account_email: str,
    method: str,
    object_path: str,
    expires_in_secs: int = 3600,
    timestamp: int | None = None,
    iam_endpoint: str = "https://iamcredentials.googleapis.com",
    access_token: str | None = None,
    private_key_pem: str | None = None,
    endpoint: str | None = None,
    token_cache_capsule: object | None = None,
    kms_key_name: str | None = None,
) -> TaskAwaitable: ...
def sign_oci_cavage_headers(
    tenancy_ocid: str,
    user_ocid: str,
    fingerprint: str,
    private_key_pem: str,
    method: str,
    url: str,
    body: bytes | None = None,
    content_type: str | None = None,
    timestamp: int | None = None,
) -> dict[str, str]: ...
def sign_azure_sas_url(
    account: str,
    container: str,
    access_key: str,
    method: str,
    blob_path: str,
    expires_in_secs: int = 3600,
    timestamp: int | None = None,
    endpoint: str | None = None,
) -> str: ...
def sign_azure_user_delegation_sas_url(
    account: str,
    container: str,
    method: str,
    blob_path: str,
    expires_in_secs: int = 3600,
    timestamp: int | None = None,
    *,
    tenant_id: str | None = None,
    client_id: str | None = None,
    client_secret: str | None = None,
    access_token: str | None = None,
    endpoint: str | None = None,
    token_endpoint: str | None = None,
    allow_http: bool = False,
    tls_profile: str = "compatible",
) -> str: ...
def sign_azure_user_delegation_sas_url_async(
    account: str,
    container: str,
    method: str,
    blob_path: str,
    expires_in_secs: int = 3600,
    timestamp: int | None = None,
    *,
    tenant_id: str | None = None,
    client_id: str | None = None,
    client_secret: str | None = None,
    access_token: str | None = None,
    endpoint: str | None = None,
    token_endpoint: str | None = None,
    allow_http: bool = False,
    tls_profile: str = "compatible",
) -> TaskAwaitable: ...
def verify_gcs_v4_url(
    bucket: str,
    service_account_email: str,
    method: str,
    signed_url: str,
    timestamp: int | None = None,
    verify_key_pem: str | None = None,
    access_key_id: str | None = None,
    secret_access_key: str | None = None,
    endpoint: str | None = None,
    kms_key_name: str | None = None,
) -> bool: ...
def verify_azure_sas_url(
    account: str,
    container: str,
    access_key: str,
    method: str,
    signed_url: str,
    timestamp: int | None = None,
    endpoint: str | None = None,
) -> bool: ...
def verify_azure_user_delegation_sas_url(
    account: str,
    container: str,
    signed_oid: str,
    signed_tid: str,
    signed_start: str,
    signed_expiry: str,
    signed_service: str,
    signed_version: str,
    value_b64: str,
    method: str,
    signed_url: str,
    timestamp: int | None = None,
    endpoint: str | None = None,
) -> bool: ...
def verify_oci_par_url(
    bucket: str,
    namespace: str,
    region: str,
    par_token: str,
    signed_url: str,
    object_path: str | None = None,
    expires_at: int | None = None,
    timestamp: int | None = None,
    endpoint: str | None = None,
) -> bool: ...
def chunk_r2_uniform_parts(
    data: Buffer | bytes,
    part_size: int = 8388608,
) -> list[StorageBuffer]: ...
def sign_aws_sigv4_headers(
    service: str,
    region: str,
    access_key_id: str,
    secret_access_key: str,
    method: str,
    url: str,
    payload: bytes,
    content_type: str = "application/json",
    timestamp: int | None = None,
    session_token: str | None = None,
) -> dict[str, str]: ...
def sign_oci_par_url(
    bucket: str,
    namespace: str,
    region: str,
    par_token: str,
    object_path: str,
    expires_in_secs: int = 3600,
    endpoint: str | None = None,
) -> str: ...
def create_oci_par(
    namespace: str,
    bucket: str,
    region: str,
    tenancy_ocid: str,
    user_ocid: str,
    fingerprint: str,
    private_key_pem: str,
    object_path: str,
    *,
    access_type: str = "ObjectRead",
    expires_in_secs: int = 3600,
    timestamp: int | None = None,
    name: str | None = None,
    endpoint: str | None = None,
    allow_http: bool = False,
    tls_profile: str = "compatible",
) -> tuple[str, str, str, str, str, str, str | None, str]: ...
def create_oci_par_async(
    namespace: str,
    bucket: str,
    region: str,
    tenancy_ocid: str,
    user_ocid: str,
    fingerprint: str,
    private_key_pem: str,
    object_path: str,
    *,
    access_type: str = "ObjectRead",
    expires_in_secs: int = 3600,
    timestamp: int | None = None,
    name: str | None = None,
    endpoint: str | None = None,
    allow_http: bool = False,
    tls_profile: str = "compatible",
) -> TaskAwaitable: ...
def build_gcs_v4_canonical_request(
    bucket: str,
    service_account_email: str,
    method: str,
    object_path: str,
    expires_in_secs: int = 3600,
    timestamp: int | None = None,
    endpoint: str | None = None,
    kms_key_name: str | None = None,
) -> tuple[str, str, str, str]: ...
def assemble_gcs_iam_v4_url(
    canonical_uri: str,
    canonical_querystring: str,
    signature_hex: str,
    endpoint: str | None = None,
) -> str: ...
