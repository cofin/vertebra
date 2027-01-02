use crate::{CountingStore, leftover_part_files, patterned_payload};
use _storage::signing::S3SignConfig;
use _storage::store::{BackendConfig, ObjectStoreEngine};
use bytes::Bytes;
use std::collections::HashMap;
use tempfile::TempDir;

#[tokio::test]
async fn test_memory_backend_crud_range_and_multipart() {
    let engine = ObjectStoreEngine::new(BackendConfig::Memory).expect("memory engine");

    let put_meta = engine
        .put(
            "datasets/events.bin",
            Bytes::from_static(b"0123456789abcdef"),
        )
        .await
        .expect("put bytes");
    assert_eq!(put_meta.path, "datasets/events.bin");
    assert_eq!(put_meta.size, 16);

    let full = engine.get("datasets/events.bin").await.expect("get full");
    assert_eq!(&full[..], b"0123456789abcdef");

    let slice = engine
        .get_range("datasets/events.bin", 4, 8)
        .await
        .expect("get range");
    assert_eq!(&slice[..], b"456789ab");

    let head = engine.head("datasets/events.bin").await.expect("head");
    assert_eq!(head.size, 16);

    engine
        .copy("datasets/events.bin", "datasets/events_copy.bin", false)
        .await
        .expect("copy");

    let listed = engine.list(Some("datasets")).await.expect("list");
    assert_eq!(listed.len(), 2);

    let mp_meta = engine
        .put_multipart(
            "datasets/multipart.bin",
            vec![
                Bytes::from_static(b"part-one-"),
                Bytes::from_static(b"part-two"),
            ],
        )
        .await
        .expect("multipart upload");
    assert_eq!(mp_meta.size, 17);

    engine
        .delete("datasets/events_copy.bin")
        .await
        .expect("delete");
    let remaining = engine
        .list(Some("datasets"))
        .await
        .expect("list after delete");
    assert_eq!(remaining.len(), 2);
}

#[tokio::test]
async fn test_local_filesystem_backend_roundtrip() {
    let tmp = TempDir::new().expect("tempdir");
    let url = format!("file://{}", tmp.path().display());
    let engine = ObjectStoreEngine::from_url(&url, None).expect("local engine");

    engine
        .put(
            "nested/report.txt",
            Bytes::from_static(b"vertebra-storage-local"),
        )
        .await
        .expect("put local");
    let data = engine.get("nested/report.txt").await.expect("get local");
    assert_eq!(&data[..], b"vertebra-storage-local");
}

#[test]
fn block_on_storage_succeeds_inside_multi_thread_runtime_and_enter() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime");
    let out = rt.block_on(async {
        _storage::store::block_on_storage(async {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            42_u64
        })
    });
    assert_eq!(out, 42);

    let _guard = rt.enter();
    let entered = _storage::store::block_on_storage(async { 7_u64 });
    assert_eq!(entered, 7);
}

#[tokio::test]
async fn test_streaming_chunk_read_memory_and_local() {
    use futures_util::TryStreamExt;

    let expected: Vec<u8> = (0..(3 * 65536)).map(|i| (i % 251) as u8).collect();
    let payload = Bytes::from(expected.clone());

    let mem_engine = ObjectStoreEngine::new(BackendConfig::Memory).expect("memory engine");
    mem_engine
        .put("blobs/stream.bin", payload.clone())
        .await
        .expect("put memory stream blob");
    let mem_chunks: Vec<Bytes> = mem_engine
        .get_stream("blobs/stream.bin")
        .await
        .expect("open memory stream")
        .try_collect()
        .await
        .expect("collect memory stream");
    assert!(!mem_chunks.is_empty());
    let mem_joined: Vec<u8> = mem_chunks.iter().flat_map(|b| b.iter().copied()).collect();
    assert_eq!(mem_joined.len(), 196_608);
    assert_eq!(mem_joined, expected);

    let tmp = TempDir::new().expect("tempdir");
    let url = format!("file://{}", tmp.path().display());
    let local_engine = ObjectStoreEngine::from_url(&url, None).expect("local engine");
    local_engine
        .put("blobs/stream.bin", payload)
        .await
        .expect("put local stream blob");
    let local_chunks: Vec<Bytes> = local_engine
        .get_stream("blobs/stream.bin")
        .await
        .expect("open local stream")
        .try_collect()
        .await
        .expect("collect local stream");
    assert!(!local_chunks.is_empty());
    let local_joined: Vec<u8> = local_chunks
        .iter()
        .flat_map(|b| b.iter().copied())
        .collect();
    assert_eq!(local_joined.len(), 196_608);
    assert_eq!(local_joined, expected);
}

#[test]
fn test_s3_and_b2_url_aliases_normalize_to_s3_backend() {
    let options = HashMap::from([
        ("access_key_id".to_string(), "test".to_string()),
        ("secret_access_key".to_string(), "test".to_string()),
    ]);
    for scheme in ["s3", "b2"] {
        let engine = ObjectStoreEngine::from_url(&format!("{scheme}://fixture"), Some(&options))
            .expect("S3-family backend");
        assert_eq!(engine.scheme(), "s3");
    }
}

#[tokio::test]
async fn test_conditional_put_if_not_exists_if_match_and_metadata() {
    use _storage::store::{ObjectStoreError, PutConditionalOptions};

    let engine = ObjectStoreEngine::new(BackendConfig::Memory).expect("memory engine");
    let mut attrs = HashMap::new();
    attrs.insert("owner".to_string(), "worker-1".to_string());

    let meta1 = engine
        .put_opts(
            "locks/a",
            Bytes::from_static(b"v1"),
            PutConditionalOptions {
                if_not_exists: true,
                content_type: Some("text/plain".to_string()),
                attributes: attrs.clone(),
                ..Default::default()
            },
        )
        .await
        .expect("initial conditional create");
    let etag1 = meta1.etag.clone().expect("etag1 must be present");
    assert_eq!(meta1.content_type.as_deref(), Some("text/plain"));
    assert_eq!(meta1.attributes, attrs);

    let head_meta = engine.head("locks/a").await.expect("head locks/a");
    assert_eq!(head_meta.content_type.as_deref(), Some("text/plain"));
    assert_eq!(head_meta.attributes, attrs);

    let dup_err = engine
        .put_opts(
            "locks/a",
            Bytes::from_static(b"v2"),
            PutConditionalOptions {
                if_not_exists: true,
                ..Default::default()
            },
        )
        .await
        .expect_err("second if_not_exists must fail");
    assert!(
        matches!(dup_err, ObjectStoreError::AlreadyExists { .. }),
        "expected AlreadyExists, got {dup_err:?}"
    );

    let precond_err = engine
        .put_opts(
            "locks/a",
            Bytes::from_static(b"v2"),
            PutConditionalOptions {
                if_match: Some("wrong-etag".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect_err("wrong if_match must fail");
    assert!(
        matches!(precond_err, ObjectStoreError::Precondition { .. }),
        "expected Precondition, got {precond_err:?}"
    );

    let meta2 = engine
        .put_opts(
            "locks/a",
            Bytes::from_static(b"v2"),
            PutConditionalOptions {
                if_match: Some(etag1),
                ..Default::default()
            },
        )
        .await
        .expect("matching if_match must update");
    assert_eq!(meta2.size, 2);
    let updated = engine.get("locks/a").await.expect("get updated locks/a");
    assert_eq!(&updated[..], b"v2");
}

#[tokio::test]
async fn test_cursor_pagination_and_delimiter_listing() {
    use _storage::store::ObjectStoreError;

    async fn verify_pagination_and_delimiter(engine: &ObjectStoreEngine) {
        engine
            .put("dir/sub/c.txt", Bytes::from_static(b"c"))
            .await
            .expect("put c");
        engine
            .put("dir/a.txt", Bytes::from_static(b"a"))
            .await
            .expect("put a");
        engine
            .put("dir/b.txt", Bytes::from_static(b"b"))
            .await
            .expect("put b");

        let zero_err = engine
            .list_page(Some("dir/"), None, 0)
            .await
            .expect_err("limit 0 must fail");
        assert!(matches!(zero_err, ObjectStoreError::InvalidInput(_)));

        let (page1, cursor1) = engine
            .list_page(Some("dir/"), None, 2)
            .await
            .expect("list_page 1");
        let page1_paths: Vec<&str> = page1.iter().map(|m| m.path.as_str()).collect();
        assert_eq!(page1_paths, vec!["dir/a.txt", "dir/b.txt"]);
        assert_eq!(cursor1.as_deref(), Some("dir/b.txt"));

        let (page2, cursor2) = engine
            .list_page(Some("dir/"), cursor1.as_deref(), 2)
            .await
            .expect("list_page 2");
        let page2_paths: Vec<&str> = page2.iter().map(|m| m.path.as_str()).collect();
        assert_eq!(page2_paths, vec!["dir/sub/c.txt"]);
        assert_eq!(cursor2, None);

        let (objs, prefixes) = engine
            .list_with_delimiter(Some("dir/"))
            .await
            .expect("list_with_delimiter");
        let obj_paths: Vec<&str> = objs.iter().map(|m| m.path.as_str()).collect();
        assert_eq!(obj_paths, vec!["dir/a.txt", "dir/b.txt"]);
        assert_eq!(prefixes, vec!["dir/sub".to_string()]);
    }

    let mem_engine = ObjectStoreEngine::new(BackendConfig::Memory).expect("memory engine");
    verify_pagination_and_delimiter(&mem_engine).await;

    let tmp = TempDir::new().expect("tempdir");
    let local_url = format!("file://{}", tmp.path().display());
    let local_engine = ObjectStoreEngine::from_url(&local_url, None).expect("local engine");
    verify_pagination_and_delimiter(&local_engine).await;
}

#[tokio::test]
async fn test_atomic_rename_and_conflict() {
    use _storage::store::ObjectStoreError;

    async fn verify_rename(engine: &ObjectStoreEngine) {
        engine
            .put("dir/a.txt", Bytes::from_static(b"alpha"))
            .await
            .expect("put a");
        engine
            .put("dir/b.txt", Bytes::from_static(b"beta"))
            .await
            .expect("put b");

        engine
            .rename("dir/a.txt", "dir/moved.txt", true)
            .await
            .expect("rename a -> moved");
        assert!(!engine.exists("dir/a.txt").await.expect("exists a"));
        let moved = engine.get("dir/moved.txt").await.expect("get moved");
        assert_eq!(&moved[..], b"alpha");

        let conflict_err = engine
            .rename("dir/b.txt", "dir/moved.txt", true)
            .await
            .expect_err("rename onto existing dst must fail");
        assert!(
            matches!(conflict_err, ObjectStoreError::AlreadyExists { .. }),
            "expected AlreadyExists, got {conflict_err:?}"
        );
        let b_data = engine.get("dir/b.txt").await.expect("b must remain intact");
        assert_eq!(&b_data[..], b"beta");
    }

    let mem_engine = ObjectStoreEngine::new(BackendConfig::Memory).expect("memory engine");
    verify_rename(&mem_engine).await;

    let tmp = TempDir::new().expect("tempdir");
    let local_url = format!("file://{}", tmp.path().display());
    let local_engine = ObjectStoreEngine::from_url(&local_url, None).expect("local engine");
    verify_rename(&local_engine).await;
}

#[tokio::test]
async fn test_local_conditional_put_if_none_match_and_traversal_rejection() {
    use _storage::store::{ObjectStoreError, PutConditionalOptions};

    let tmp = TempDir::new().expect("tempdir");
    let local_url = format!("file://{}", tmp.path().display());
    let local = ObjectStoreEngine::from_url(&local_url, None).expect("local engine");

    async fn assert_traversal_rejected(engine: &ObjectStoreEngine, bad_path: &str) {
        let err = engine
            .put(bad_path, Bytes::from_static(b"nope"))
            .await
            .expect_err("traversal must fail");
        assert!(matches!(err, ObjectStoreError::InvalidInput(_)));
    }

    assert_traversal_rejected(&local, "../escape.txt").await;
    assert_traversal_rejected(&local, "nested/../../escape.txt").await;
    assert_traversal_rejected(&local, "dir/%2e%2e/x").await;

    let meta1 = local
        .put_opts(
            "locks/local.txt",
            Bytes::from_static(b"v1"),
            PutConditionalOptions {
                if_not_exists: true,
                content_type: Some("text/plain".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect("local conditional create");
    let etag1 = meta1.etag.expect("local etag");

    let dup = local
        .put_opts(
            "locks/local.txt",
            Bytes::from_static(b"v2"),
            PutConditionalOptions {
                if_none_match: Some("*".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect_err("if_none_match=* on existing local file must fail");
    assert!(dup.is_already_exists());

    let none_match_hit = local
        .put_opts(
            "locks/local.txt",
            Bytes::from_static(b"v2"),
            PutConditionalOptions {
                if_none_match: Some(etag1.clone()),
                ..Default::default()
            },
        )
        .await
        .expect_err("if_none_match matching current etag must fail");
    assert!(none_match_hit.is_precondition());

    let wrong_match = local
        .put_opts(
            "locks/local.txt",
            Bytes::from_static(b"v2"),
            PutConditionalOptions {
                if_match: Some("stale-etag".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect_err("stale if_match on local file must fail");
    assert!(wrong_match.is_precondition());

    local
        .put_opts(
            "locks/local.txt",
            Bytes::from_static(b"v2"),
            PutConditionalOptions {
                if_match: Some(etag1),
                ..Default::default()
            },
        )
        .await
        .expect("matching if_match on local file must update");
    assert_eq!(
        &local.get("locks/local.txt").await.expect("get local")[..],
        b"v2"
    );
}

#[cfg(feature = "pyo3")]
#[test]
fn test_pyo3_sync_and_async_streaming_multipart_conditional_pagination_and_rename() {
    use pyo3::ffi::c_str;
    use pyo3::prelude::*;
    use pyo3::types::PyModule;

    Python::initialize();
    Python::attach(|py| {
        let storage_mod = PyModule::new(py, "_storage").expect("create _storage module");
        _storage::_storage(&storage_mod).expect("populate _storage module");
        let sys_mod = py.import("sys").expect("import sys");
        let sys_path = sys_mod.getattr("path").expect("sys.path");
        let py_src_dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../python");
        let _ = sys_path.call_method1("insert", (0, py_src_dir));
        let vertebra_pkg = py.import("vertebra").expect("import vertebra");
        let storage_pkg = PyModule::new(py, "vertebra.storage").expect("create vertebra.storage");
        storage_pkg
            .setattr("_native", &storage_mod)
            .expect("bind vertebra.storage._native");
        vertebra_pkg
            .setattr("storage", &storage_pkg)
            .expect("bind vertebra.storage");
        let sys_modules = sys_mod.getattr("modules").expect("sys.modules");
        sys_modules
            .set_item("vertebra.storage", &storage_pkg)
            .expect("register vertebra.storage");
        sys_modules
            .set_item("vertebra.storage._native", &storage_mod)
            .expect("register vertebra.storage._native");

        py.run(
            c_str!(
                r#"
import asyncio
import sys
import vertebra.storage._native as st

_saved_msgspec = sys.modules.get("msgspec", ...)
sys.modules["msgspec"] = None
sys.modules.pop("vertebra.typing", None)
sys.modules.pop("vertebra._typing", None)
try:
    from vertebra.typing import PreconditionError
finally:
    if _saved_msgspec is ...:
        sys.modules.pop("msgspec", None)
    else:
        sys.modules["msgspec"] = _saved_msgspec
"#
            ),
            None,
            None,
        )
        .expect("import vertebra.typing without msgspec installed");

        py.run(
            c_str!(
                r#"
import asyncio
import vertebra.storage._native as st
from vertebra.typing import PreconditionError

sync_store = st.SyncObjectStore("memory://")
m1 = sync_store.put(
    "locks/item.txt",
    b"hello",
    content_type="text/plain",
    attributes={"env": "test"},
    if_not_exists=True,
)
assert m1.content_type == "text/plain"
assert m1.attributes == {"env": "test"}
assert sync_store.head("locks/item.txt").content_type == "text/plain"
assert sync_store.head("locks/item.txt").attributes == {"env": "test"}

try:
    sync_store.put("locks/item.txt", b"dup", if_not_exists=True)
    raise AssertionError("expected FileExistsError")
except FileExistsError:
    pass

try:
    sync_store.put("locks/item.txt", b"stale", if_match="bad-etag")
    raise AssertionError("expected PreconditionError")
except PreconditionError:
    pass

sync_store.put("locks/item.txt", b"updated", if_match=m1.etag)
assert sync_store.get("locks/item.txt") == b"updated"

mp = sync_store.create_multipart("blobs/mp.bin", content_type="application/octet-stream")
mp.write_part(b"alpha-")
mp.write_part(memoryview(b"beta"))
mp_meta = mp.complete()
assert mp_meta.size == 10

chunks = [ bytes(memoryview(c)) for c in sync_store.get_stream("blobs/mp.bin", chunk_size=4) ]
assert [len(c) for c in chunks] == [4, 4, 2]
assert b"".join(chunks) == b"alpha-beta"

try:
    sync_store.get_stream("blobs/mp.bin", chunk_size=0)
    raise AssertionError("expected ValueError for chunk_size=0")
except ValueError:
    pass

try:
    sync_store.list_page(limit=0)
    raise AssertionError("expected ValueError for limit=0")
except ValueError as exc:
    assert "limit must be >= 1" in str(exc)

async def run_async_checks():
    astore = st.AsyncObjectStore("memory://")
    am1 = await astore.put(
        "dir/a.txt",
        b"a-val",
        content_type="text/plain",
        attributes={"k": "v"},
        if_not_exists=True,
    )
    assert am1.content_type == "text/plain"
    assert am1.attributes == {"k": "v"}
    await astore.put("dir/b.txt", b"b-val")
    await astore.put("dir/sub/c.txt", b"c-val")

    p1, cur1 = await astore.list_page("dir/", None, 2)
    assert [x.path for x in p1] == ["dir/a.txt", "dir/b.txt"]
    assert cur1 == "dir/b.txt"
    p2, cur2 = await astore.list_page("dir/", cur1, 2)
    assert [x.path for x in p2] == ["dir/sub/c.txt"]
    assert cur2 is None

    objs, prefixes = await astore.list_with_delimiter("dir/")
    assert [x.path for x in objs] == ["dir/a.txt", "dir/b.txt"]
    assert prefixes == ["dir/sub"]

    amp = await astore.create_multipart("dir/streamed.bin")
    await amp.write_part(b"chunk-1-")
    await amp.write_part(b"chunk-2")
    amp_meta = await amp.complete()
    assert amp_meta.size == 15

    aborted = await astore.create_multipart("dir/aborted.bin")
    await aborted.write_part(b"discard")
    await aborted.abort()
    await aborted.abort()
    assert not await astore.exists("dir/aborted.bin")

    parts = []
    async for buf in astore.get_stream("dir/streamed.bin", chunk_size=6):
        parts.append(bytes(memoryview(buf)))
    assert [len(p) for p in parts] == [6, 6, 3]
    assert b"".join(parts) == b"chunk-1-chunk-2"

    await astore.rename("dir/a.txt", "dir/moved.txt", if_not_exists=True)
    assert not await astore.exists("dir/a.txt")
    try:
        await astore.rename("dir/b.txt", "dir/moved.txt", if_not_exists=True)
        raise AssertionError("expected FileExistsError on rename conflict")
    except FileExistsError:
        pass
    assert await astore.get("dir/b.txt") == b"b-val"

asyncio.run(run_async_checks())
"#
            ),
            None,
            None,
        )
        .expect("run Python sync + asyncio verification");
    });
}

#[tokio::test]
async fn test_checked_get_range_raw_keys_local_metadata_and_s3_http_options() {
    use _storage::store::{ObjectStoreError, PutConditionalOptions, StorageError};
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let engine = ObjectStoreEngine::new(BackendConfig::Memory).expect("memory engine");
    engine
        .put("exists.bin", Bytes::from_static(b"0123456789"))
        .await
        .expect("put exists.bin");

    let overflow_err = engine
        .get_range("exists.bin", 5, u64::MAX)
        .await
        .expect_err("offset + length overflow must fail");
    assert!(matches!(overflow_err, StorageError::InvalidInput(_)));

    let zero_ok = engine
        .get_range("exists.bin", 5, 0)
        .await
        .expect("zero-length range on existing key must succeed");
    assert!(zero_ok.is_empty());

    let zero_missing = engine
        .get_range("missing.bin", 0, 0)
        .await
        .expect_err("zero-length range on missing key must return NotFound");
    assert!(matches!(
        zero_missing,
        ObjectStoreError::ObjectStore(object_store::Error::NotFound { .. })
    ));

    let raw_key = "a~b/c%25d.txt";
    engine
        .put(raw_key, Bytes::from_static(b"verbatim"))
        .await
        .expect("put raw key");
    let listed = engine.list(Some("a~b")).await.expect("list raw prefix");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].path, raw_key);
    assert_eq!(
        &engine.get(raw_key).await.expect("get raw key")[..],
        b"verbatim"
    );

    let tmp = TempDir::new().expect("tempdir");
    let local_url = format!("file://{}", tmp.path().display());
    let local = ObjectStoreEngine::from_url(&local_url, None).expect("local engine");
    let attrs = HashMap::from([("owner".to_string(), "worker-7".to_string())]);
    let local_meta = local
        .put_opts(
            "meta~dir/item%251.txt",
            Bytes::from_static(b"payload-1"),
            PutConditionalOptions {
                if_not_exists: true,
                content_type: Some("application/json".to_string()),
                attributes: attrs.clone(),
                ..Default::default()
            },
        )
        .await
        .expect("local conditional put with metadata");
    assert_eq!(local_meta.path, "meta~dir/item%251.txt");
    assert_eq!(local_meta.content_type.as_deref(), Some("application/json"));
    assert_eq!(local_meta.attributes, attrs);

    let local_head = local
        .head("meta~dir/item%251.txt")
        .await
        .expect("local head preserves metadata");
    assert_eq!(local_head.content_type.as_deref(), Some("application/json"));
    assert_eq!(local_head.attributes, attrs);

    local
        .copy("meta~dir/item%251.txt", "meta~dir/copied.txt", false)
        .await
        .expect("local copy");
    let copied_head = local
        .head("meta~dir/copied.txt")
        .await
        .expect("copied local head");
    assert_eq!(
        copied_head.content_type.as_deref(),
        Some("application/json")
    );
    assert_eq!(copied_head.attributes, attrs);

    local
        .rename("meta~dir/copied.txt", "meta~dir/renamed.txt", true)
        .await
        .expect("local rename");
    let renamed_head = local
        .head("meta~dir/renamed.txt")
        .await
        .expect("renamed local head");
    assert_eq!(
        renamed_head.content_type.as_deref(),
        Some("application/json")
    );
    assert_eq!(renamed_head.attributes, attrs);

    let vhost_default = S3SignConfig {
        bucket: "assets".to_string(),
        region: "us-east-1".to_string(),
        access_key_id: "AKIAIOSFODNN7EXAMPLE".to_string(),
        secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_string(),
        session_token: None,
        endpoint: None,
        virtual_hosted_style: true,
    };
    let signed_vhost = vhost_default
        .sign_v4_url("GET", "dir/report 1.parquet", 900, 1_700_000_000)
        .expect("sign default vhost");
    assert!(
        signed_vhost
            .starts_with("https://assets.s3.us-east-1.amazonaws.com/dir/report%201.parquet?"),
        "unexpected signed_vhost: {signed_vhost}"
    );
    assert!(
        vhost_default
            .verify_v4_url("GET", &signed_vhost, 1_700_000_100)
            .expect("verify default vhost")
    );

    let vhost_custom = S3SignConfig {
        bucket: "assets".to_string(),
        region: "us-east-1".to_string(),
        access_key_id: "AKIAIOSFODNN7EXAMPLE".to_string(),
        secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_string(),
        session_token: None,
        endpoint: Some("https://s3.example.com:9000/v1".to_string()),
        virtual_hosted_style: true,
    };
    let signed_custom = vhost_custom
        .sign_v4_url("PUT", "k/obj.bin", 900, 1_700_000_000)
        .expect("sign custom vhost");
    assert!(
        signed_custom.starts_with("https://assets.s3.example.com:9000/v1/k/obj.bin?"),
        "unexpected signed_custom: {signed_custom}"
    );
    assert!(
        vhost_custom
            .verify_v4_url("PUT", &signed_custom, 1_700_000_100)
            .expect("verify custom vhost")
    );

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback server");
    let addr = listener.local_addr().expect("addr");
    let captured: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let captured_srv = Arc::clone(&captured);
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let log = Arc::clone(&captured_srv);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                let n = socket.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).into_owned();
                log.lock().expect("lock").push(req);
                let resp = "HTTP/1.1 200 OK\r\nETag: \"etag-1\"\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok";
                let _ = socket.write_all(resp.as_bytes()).await;
            });
        }
    });

    let proxy_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback http proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy addr");
    let captured_proxy = Arc::clone(&captured);
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = proxy_listener.accept().await {
            let log = Arc::clone(&captured_proxy);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                let n = socket.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).into_owned();
                log.lock().expect("lock").push(req);
                let resp = "HTTP/1.1 200 OK\r\nETag: \"etag-1\"\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok";
                let _ = socket.write_all(resp.as_bytes()).await;
            });
        }
    });

    let s3_opts = HashMap::from([
        ("region".to_string(), "us-east-1".to_string()),
        ("access_key_id".to_string(), "ak".to_string()),
        ("secret_access_key".to_string(), "sk".to_string()),
        ("session_token".to_string(), "sts-tok-123".to_string()),
        ("virtual_hosted_style".to_string(), "true".to_string()),
        (
            "endpoint".to_string(),
            "http://s3.example.test:9000".to_string(),
        ),
        (
            "proxy_url".to_string(),
            format!("http://127.0.0.1:{}", proxy_addr.port()),
        ),
        ("allow_http".to_string(), "true".to_string()),
    ]);
    let s3_engine =
        ObjectStoreEngine::from_url("s3://bkt", Some(&s3_opts)).expect("s3 engine with sts+vhost");
    let s3_bytes = s3_engine.get("item.txt").await.expect("s3 get");
    assert_eq!(&s3_bytes[..], b"ok");

    let http_opts = HashMap::from([
        (
            "headers".to_string(),
            r#"{"X-Api-Key":"secret-api-key"}"#.to_string(),
        ),
        ("header.X-Trace-Id".to_string(), "trace-42".to_string()),
        ("http_header.X-Tenant".to_string(), "tenant-7".to_string()),
        ("region".to_string(), "x".to_string()),
    ]);
    let http_engine = ObjectStoreEngine::from_url(
        &format!("http://127.0.0.1:{}", addr.port()),
        Some(&http_opts),
    )
    .expect("http engine with headers");
    let http_bytes = http_engine.get("doc.txt").await.expect("http get");
    assert_eq!(&http_bytes[..], b"ok");

    let logs = captured.lock().expect("lock");
    assert!(logs.len() >= 2);
    let s3_req = logs[0].to_ascii_lowercase();
    assert!(
        s3_req.starts_with("get http://bkt.s3.example.test:9000/item.txt http/1.1\r\n")
            || s3_req.starts_with("get /item.txt http/1.1\r\n"),
        "expected virtual-hosted S3 request line, got: {s3_req}"
    );
    assert!(
        s3_req.contains("host: bkt.s3.example.test:9000"),
        "expected virtual-hosted Host header, got: {s3_req}"
    );
    assert!(
        s3_req.contains("x-amz-security-token: sts-tok-123"),
        "expected x-amz-security-token header, got: {s3_req}"
    );
    let http_req = logs[1].to_ascii_lowercase();
    assert!(
        http_req.contains("x-api-key: secret-api-key"),
        "expected x-api-key header, got: {http_req}"
    );
    assert!(
        http_req.contains("x-trace-id: trace-42"),
        "expected x-trace-id header, got: {http_req}"
    );
    assert!(
        http_req.contains("x-tenant: tenant-7"),
        "expected x-tenant header, got: {http_req}"
    );
    assert!(
        !http_req.contains("\r\nregion:"),
        "unrelated option keys must not become headers, got: {http_req}"
    );
    assert!(
        !http_req.contains("\r\nheaders:"),
        "the JSON headers option must not be sent verbatim, got: {http_req}"
    );
}

#[tokio::test]
async fn test_get_files_put_files_bounded_concurrency_order_and_cleanup() {
    use _storage::store::StorageError;
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    let tmp = TempDir::new().expect("tempdir");
    let counting = Arc::new(CountingStore::new(std::time::Duration::from_millis(25)));
    let engine = ObjectStoreEngine::with_store(counting.clone(), "memory");

    let mut upload_pairs = Vec::new();
    for i in 0..8u8 {
        let src = tmp.path().join(format!("src-{i}.bin"));
        std::fs::write(&src, patterned_payload(1000 + usize::from(i) * 17, i)).expect("write src");
        upload_pairs.push((format!("batch/obj-{i}"), src.display().to_string()));
    }
    let put_metas = engine
        .put_files(upload_pairs.clone(), 3)
        .await
        .expect("put_files");
    assert_eq!(put_metas.len(), 8);
    for (i, meta) in put_metas.iter().enumerate() {
        assert_eq!(meta.path, format!("batch/obj-{i}"));
        assert_eq!(meta.size, 1000 + i as u64 * 17);
        let stored = engine.get(&meta.path).await.expect("get uploaded");
        assert_eq!(&stored[..], &patterned_payload(1000 + i * 17, i as u8)[..]);
    }

    counting.get_max_in_flight.store(0, Ordering::SeqCst);
    let dl_dir = tmp.path().join("dl");
    let download_pairs: Vec<(String, String)> = (0..8)
        .map(|i| {
            (
                format!("batch/obj-{i}"),
                dl_dir.join(format!("obj-{i}.bin")).display().to_string(),
            )
        })
        .collect();
    let got = engine
        .get_files(download_pairs.clone(), 3)
        .await
        .expect("get_files");
    assert_eq!(got.len(), 8);
    for (i, meta) in got.iter().enumerate() {
        assert_eq!(meta.path, format!("batch/obj-{i}"));
        let on_disk = std::fs::read(&download_pairs[i].1).expect("read downloaded");
        assert_eq!(on_disk, patterned_payload(1000 + i * 17, i as u8));
    }
    let max_in_flight = counting.get_max_in_flight.load(Ordering::SeqCst);
    assert!(
        (2..=3).contains(&max_in_flight),
        "get_files must overlap requests but never exceed concurrency=3 (observed {max_in_flight})"
    );

    let fail_dir = tmp.path().join("dl-fail");
    std::fs::create_dir_all(&fail_dir).expect("create fail dir");
    let preexisting = fail_dir.join("obj-0.bin");
    std::fs::write(&preexisting, b"stale").expect("write pre-existing destination");
    counting.get_ok.store(0, Ordering::SeqCst);
    let failing_pairs: Vec<(String, String)> = (0..8)
        .map(|i| {
            let key = if i == 5 {
                "batch/missing".to_string()
            } else {
                format!("batch/obj-{i}")
            };
            (
                key,
                fail_dir.join(format!("obj-{i}.bin")).display().to_string(),
            )
        })
        .collect();
    let err = engine
        .get_files(failing_pairs, 3)
        .await
        .expect_err("missing item must fail the batch");
    assert!(matches!(
        err,
        StorageError::ObjectStore(object_store::Error::NotFound { .. })
    ));
    let completed_before_failure = counting.get_ok.load(Ordering::SeqCst);
    assert!(
        completed_before_failure >= 3,
        "item 5 only starts after earlier downloads free a slot (observed {completed_before_failure})"
    );
    let leftovers: Vec<_> = std::fs::read_dir(&fail_dir)
        .expect("fail dir survives cleanup")
        .flatten()
        .map(|e| e.path())
        .collect();
    assert_eq!(
        leftovers,
        vec![preexisting.clone()],
        "failed get_files must unlink only destinations it created"
    );
    assert_eq!(
        std::fs::read(&preexisting).expect("read replaced destination"),
        patterned_payload(1000, 0),
        "a pre-existing destination that was replaced stays replaced"
    );

    for zero in [
        engine.get_files(download_pairs.clone(), 0).await,
        engine.put_files(upload_pairs.clone(), 0).await,
    ] {
        match zero {
            Err(StorageError::InvalidInput(msg)) => {
                assert!(msg.contains("concurrency must be >= 1"))
            }
            other => panic!("concurrency=0 must be rejected, got {other:?}"),
        }
    }
}

async fn copy_if_not_exists_server() -> (String, tokio::task::JoinHandle<()>) {
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let objects = Arc::new(Mutex::new(HashMap::<String, Vec<u8>>::new()));
    let uploads = Arc::new(Mutex::new(HashMap::<String, Vec<u8>>::new()));
    let server = tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let objects = objects.clone();
            let uploads = uploads.clone();
            tokio::spawn(async move {
                let mut request = Vec::new();
                let mut chunk = [0; 4096];
                let header_end = loop {
                    let count = socket.read(&mut chunk).await.unwrap();
                    if count == 0 {
                        return;
                    }
                    request.extend_from_slice(&chunk[..count]);
                    if let Some(end) = request.windows(4).position(|w| w == b"\r\n\r\n") {
                        break end + 4;
                    }
                };
                let headers = String::from_utf8_lossy(&request[..header_end]).to_string();
                let mut first = headers.lines().next().unwrap().split_whitespace();
                let method = first.next().unwrap();
                let target = first.next().unwrap();
                let parsed = url::Url::parse(&format!("http://localhost{target}")).unwrap();
                let key = parsed
                    .path()
                    .trim_start_matches('/')
                    .trim_start_matches("bucket/")
                    .to_string();
                let query: HashMap<_, _> = parsed.query_pairs().into_owned().collect();
                let fields: HashMap<_, _> = headers
                    .lines()
                    .skip(1)
                    .filter_map(|line| {
                        line.split_once(':')
                            .map(|(k, v)| (k.to_ascii_lowercase(), v.trim().to_string()))
                    })
                    .collect();
                let length = fields
                    .get("content-length")
                    .and_then(|v| v.parse::<usize>().ok())
                    .unwrap_or(0);
                while request.len() < header_end + length {
                    let count = socket.read(&mut chunk).await.unwrap();
                    assert_ne!(count, 0);
                    request.extend_from_slice(&chunk[..count]);
                }
                let (status, body) = {
                    let mut objects = objects.lock().unwrap();
                    let mut uploads = uploads.lock().unwrap();
                    let mut status = "200 OK";
                    let body = if method == "POST" && query.contains_key("delete") {
                        let xml =
                            String::from_utf8_lossy(&request[header_end..header_end + length]);
                        let deleted = xml
                            .split_once("<Key>")
                            .unwrap()
                            .1
                            .split_once("</Key>")
                            .unwrap()
                            .0;
                        objects.remove(deleted);
                        format!(
                            "<DeleteResult><Deleted><Key>{deleted}</Key></Deleted></DeleteResult>"
                        )
                        .into_bytes()
                    } else if method == "POST" && query.contains_key("uploads") {
                        b"<InitiateMultipartUploadResult><UploadId>fixture</UploadId></InitiateMultipartUploadResult>".to_vec()
                    } else if method == "PUT" && query.contains_key("partNumber") {
                        let source = fields
                            .get("x-amz-copy-source")
                            .unwrap()
                            .trim_start_matches('/')
                            .trim_start_matches("bucket/");
                        uploads.insert(key.clone(), objects.get(source).unwrap().clone());
                        b"<CopyPartResult><ETag>\"fixture\"</ETag><LastModified>2026-11-12T00:00:00Z</LastModified></CopyPartResult>".to_vec()
                    } else if method == "POST" && query.contains_key("uploadId") {
                        assert_eq!(fields.get("if-none-match").map(String::as_str), Some("*"));
                        if let std::collections::hash_map::Entry::Vacant(entry) =
                            objects.entry(key.clone())
                        {
                            entry.insert(uploads.remove(&key).unwrap());
                            b"<CompleteMultipartUploadResult><ETag>\"fixture\"</ETag></CompleteMultipartUploadResult>".to_vec()
                        } else {
                            status = "412 Precondition Failed";
                            b"<Error><Code>PreconditionFailed</Code></Error>".to_vec()
                        }
                    } else if method == "DELETE" {
                        if query.contains_key("uploadId") {
                            uploads.remove(&key);
                        } else {
                            objects.remove(&key);
                        }
                        Vec::new()
                    } else if method == "PUT" {
                        if let Some(source) = fields.get("x-amz-copy-source") {
                            assert_eq!(
                                fields
                                    .get("cf-copy-destination-if-none-match")
                                    .map(String::as_str),
                                Some("*")
                            );
                            if key == "unsupported" {
                                status = "501 Not Implemented";
                                b"<Error><Code>NotImplemented</Code></Error>".to_vec()
                            } else if objects.contains_key(&key) {
                                status = "412 Precondition Failed";
                                b"<Error><Code>PreconditionFailed</Code></Error>".to_vec()
                            } else {
                                let data = objects
                                    .get(
                                        source
                                            .trim_start_matches('/')
                                            .trim_start_matches("bucket/"),
                                    )
                                    .unwrap()
                                    .clone();
                                objects.insert(key, data);
                                b"<CopyObjectResult><ETag>\"fixture\"</ETag></CopyObjectResult>"
                                    .to_vec()
                            }
                        } else {
                            objects.insert(key, request[header_end..header_end + length].to_vec());
                            Vec::new()
                        }
                    } else if let Some(data) = objects.get(&key) {
                        data.clone()
                    } else {
                        status = "404 Not Found";
                        b"<Error><Code>NoSuchKey</Code></Error>".to_vec()
                    };
                    (status, body)
                };
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nETag: \"fixture\"\r\nLast-Modified: Thu, 12 Nov 2026 00:00:00 GMT\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                socket.write_all(response.as_bytes()).await.unwrap();
                if method != "HEAD" {
                    socket.write_all(&body).await.unwrap();
                }
            });
        }
    });
    (endpoint, server)
}

#[tokio::test]
async fn test_copy_if_not_exists_s3_compatible() {
    use _storage::store::StorageError;

    let tmp = TempDir::new().unwrap();
    for scheme in ["memory", "file", "s3", "b2", "r2"] {
        let (endpoint, server) = copy_if_not_exists_server().await;
        let options = HashMap::from([
            ("endpoint".to_string(), endpoint),
            ("allow_http".to_string(), "true".to_string()),
            ("access_key_id".to_string(), "fixture".to_string()),
            ("secret_access_key".to_string(), "fixture".to_string()),
            ("account_id".to_string(), "fixture".to_string()),
            ("region".to_string(), "us-east-1".to_string()),
        ]);
        let url = if scheme == "file" {
            format!("file://{}", tmp.path().display())
        } else {
            format!("{scheme}://bucket")
        };
        let engine = ObjectStoreEngine::from_url(&url, Some(&options)).unwrap();
        engine.put("a", Bytes::from_static(b"alpha")).await.unwrap();
        engine.put("b", Bytes::from_static(b"bravo")).await.unwrap();
        for rename in [false, true] {
            let result = if rename {
                engine.rename("a", "b", true).await
            } else {
                engine.copy("a", "b", true).await
            };
            assert!(
                matches!(result, Err(StorageError::AlreadyExists { .. })),
                "{scheme}: {result:?}"
            );
            assert_eq!(engine.get("b").await.unwrap().as_ref(), b"bravo");
            assert_eq!(engine.get("a").await.unwrap().as_ref(), b"alpha");
        }
        engine.copy("a", "c", true).await.unwrap();
        assert_eq!(engine.get("c").await.unwrap().as_ref(), b"alpha");
        engine.rename("a", "d", true).await.unwrap();
        assert!(!engine.exists("a").await.unwrap());
        assert_eq!(engine.get("d").await.unwrap().as_ref(), b"alpha");
        if scheme == "r2" {
            let err = engine.copy("d", "unsupported", true).await.unwrap_err();
            assert!(!matches!(err, StorageError::AlreadyExists { .. }));
            assert_eq!(engine.get("d").await.unwrap().as_ref(), b"alpha");
        }
        server.abort();
    }
}

#[tokio::test]
async fn test_get_file_cancelled_mid_stream_removes_part_file() {
    use std::sync::Arc;

    let tmp = TempDir::new().expect("tempdir");
    let counting = Arc::new(
        CountingStore::new(std::time::Duration::ZERO)
            .with_stream_stall(std::time::Duration::from_secs(30)),
    );
    let engine = ObjectStoreEngine::with_store(counting, "memory");
    engine
        .put(
            "slow/object.bin",
            Bytes::from(patterned_payload(64 * 1024, 9)),
        )
        .await
        .expect("seed object");

    let out_dir = tmp.path().join("cancel");
    let target = out_dir.join("object.bin");
    let task_engine = engine.clone();
    let task_target = target.display().to_string();
    let task =
        tokio::spawn(async move { task_engine.get_file("slow/object.bin", &task_target).await });

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    while leftover_part_files(&out_dir).is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "get_file never created its .part file"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    task.abort();
    let joined = task.await.expect_err("aborted download must not finish");
    assert!(joined.is_cancelled());

    assert!(
        leftover_part_files(&out_dir).is_empty(),
        "cancelled get_file must unlink its .part file: {:?}",
        leftover_part_files(&out_dir)
    );
    assert!(!target.exists());
}

#[tokio::test]
async fn test_atomic_rename_support_and_atomic_only_guard() {
    use _storage::store::{ObjectStoreEngine, StorageError};
    use std::sync::atomic::Ordering;

    let tmp = TempDir::new().expect("tempdir");
    let mem_cfg = BackendConfig::Memory;
    let local_cfg = BackendConfig::Local {
        root: tmp.path().to_string_lossy().into_owned(),
    };
    let oci_cfg = BackendConfig::Oci {
        bucket: "b".to_string(),
        namespace: "ns".to_string(),
        region: "us-ashburn-1".to_string(),
        endpoint: Some("http://127.0.0.1:9".to_string()),
        credentials: None,
        tls_profile: vertebra_core::TlsProfile::Compatible,
        timeouts: Default::default(),
    };
    let s3_cfg = BackendConfig::S3 {
        bucket: "b".to_string(),
        region: Some("us-east-1".to_string()),
        access_key_id: Some("ak".to_string()),
        secret_access_key: Some("sk".to_string()),
        session_token: None,
        virtual_hosted_style: false,
        endpoint: Some("http://127.0.0.1:9".to_string()),
        proxy_url: None,
        allow_http: true,
        tls_profile: vertebra_core::TlsProfile::Compatible,
        timeouts: Default::default(),
    };
    let r2_cfg = BackendConfig::R2 {
        bucket: "b".to_string(),
        account_id: "acct".to_string(),
        access_key_id: Some("ak".to_string()),
        secret_access_key: Some("sk".to_string()),
        jurisdiction: None,
        endpoint: Some("http://127.0.0.1:9".to_string()),
        allow_http: true,
        tls_profile: vertebra_core::TlsProfile::Compatible,
        timeouts: Default::default(),
    };
    let gcs_cfg = BackendConfig::Gcs {
        bucket: "b".to_string(),
        service_account_path: None,
        service_account_key: None,
        application_credentials_path: None,
        access_token: Some("tok".to_string()),
        credential_cache: None,
        quota_project_id: None,
        kms_key_name: None,
        endpoint: Some("http://127.0.0.1:9".to_string()),
        allow_http: true,
        skip_signature: true,
        allow_ambient_adc: false,
        tls_profile: vertebra_core::TlsProfile::Compatible,
        timeouts: Default::default(),
    };
    let azure_cfg = BackendConfig::Azure {
        container: "c".to_string(),
        account: Some("acct".to_string()),
        access_key: Some("Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==".to_string()),
        sas_token: None,
        tenant_id: None,
        client_id: None,
        client_secret: None,
        endpoint: Some("http://127.0.0.1:9/acct".to_string()),
        token_endpoint: None,
        allow_http: true,
        tls_profile: vertebra_core::TlsProfile::Compatible,
        timeouts: Default::default(),
    };
    let http_cfg = BackendConfig::Http {
        url: "http://127.0.0.1:9".to_string(),
        allow_http: true,
        headers: HashMap::new(),
        tls_profile: vertebra_core::TlsProfile::Compatible,
        timeouts: Default::default(),
    };

    assert!(mem_cfg.supports_atomic_rename());
    assert!(local_cfg.supports_atomic_rename());
    assert!(oci_cfg.supports_atomic_rename());
    assert!(!s3_cfg.supports_atomic_rename());
    assert!(!r2_cfg.supports_atomic_rename());
    assert!(!gcs_cfg.supports_atomic_rename());
    assert!(!azure_cfg.supports_atomic_rename());
    assert!(!http_cfg.supports_atomic_rename());

    let mem_engine = ObjectStoreEngine::new(mem_cfg).expect("mem engine");
    let local_engine = ObjectStoreEngine::new(local_cfg).expect("local engine");
    let oci_engine = ObjectStoreEngine::new(oci_cfg).expect("oci engine");
    assert!(mem_engine.supports_atomic_rename());
    assert!(local_engine.supports_atomic_rename());
    assert!(oci_engine.supports_atomic_rename());

    for cfg in [s3_cfg, r2_cfg, gcs_cfg, azure_cfg, http_cfg] {
        let eng = ObjectStoreEngine::new(cfg).expect("non-atomic engine");
        assert!(!eng.supports_atomic_rename());
        let err = eng
            .rename_with_options("a.txt", "b.txt", false, true)
            .await
            .expect_err("atomic_only=true must fail loudly on non-atomic backend");
        assert!(matches!(err, StorageError::InvalidInput(_)));
    }

    for scheme in ["s3", "gs", "az", "r2", "http"] {
        let inner = std::sync::Arc::new(CountingStore::new(std::time::Duration::ZERO));
        let engine = ObjectStoreEngine::with_store(inner.clone(), scheme);
        assert!(!engine.supports_atomic_rename());
        engine
            .put("src.txt", Bytes::from_static(b"payload"))
            .await
            .expect("seed src");
        let err = engine
            .rename_with_options("src.txt", "dst.txt", false, true)
            .await
            .expect_err("atomic_only must reject non-atomic store");
        assert!(matches!(err, StorageError::InvalidInput(_)));
        assert_eq!(inner.put_calls.load(Ordering::SeqCst), 1);
        assert!(engine.exists("src.txt").await.expect("src remains"));
        assert!(!engine.exists("dst.txt").await.expect("dst untouched"));
    }

    mem_engine
        .put("one.txt", Bytes::from_static(b"v1"))
        .await
        .expect("put one");
    mem_engine
        .rename_with_options("one.txt", "two.txt", true, true)
        .await
        .expect("atomic_only succeeds on memory");
    assert_eq!(
        &mem_engine.get("two.txt").await.expect("get two")[..],
        b"v1"
    );
}

#[tokio::test]
async fn test_get_file_sync_durability_and_cleanup_on_stream_error() {
    #[derive(Debug)]
    struct FailingGetStore {
        inner: object_store::memory::InMemory,
    }

    impl std::fmt::Display for FailingGetStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("FailingGetStore")
        }
    }

    #[async_trait::async_trait]
    impl object_store::ObjectStore for FailingGetStore {
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &object_store::path::Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &object_store::path::Path,
            _options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            let stream: futures_util::stream::BoxStream<'static, object_store::Result<Bytes>> =
                Box::pin(futures_util::stream::iter(vec![
                    Ok(Bytes::from_static(b"partial-chunk")),
                    Err(object_store::Error::Generic {
                        store: "FailingGetStore",
                        source: "simulated mid-stream failure".into(),
                    }),
                ]));
            let meta = object_store::ObjectMeta {
                location: location.clone(),
                last_modified: chrono::Utc::now(),
                size: 25,
                e_tag: None,
                version: None,
            };
            Ok(object_store::GetResult {
                payload: object_store::GetResultPayload::Stream(stream),
                meta,
                range: 0..25,
                attributes: Default::default(),
                extensions: Default::default(),
            })
        }

        fn delete_stream(
            &self,
            locations: futures_util::stream::BoxStream<
                'static,
                object_store::Result<object_store::path::Path>,
            >,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
        {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    let tmp = TempDir::new().expect("tempdir");
    let local_root = tmp.path().join("store");
    let local_url = format!("file://{}", local_root.display());
    let local_engine = ObjectStoreEngine::from_url(&local_url, None).expect("local engine");
    local_engine
        .put("durable/item.bin", Bytes::from_static(b"fsynced-payload"))
        .await
        .expect("put durable");

    let dest_dir = tmp.path().join("downloads/nested");
    let dest_file = dest_dir.join("item.bin");
    local_engine
        .get_file("durable/item.bin", dest_file.to_str().expect("utf8"))
        .await
        .expect("get_file succeeds with sync_all");
    assert_eq!(
        std::fs::read(&dest_file).expect("read synced target"),
        b"fsynced-payload"
    );
    assert!(leftover_part_files(&dest_dir).is_empty());

    let failing_engine = ObjectStoreEngine::with_store(
        std::sync::Arc::new(FailingGetStore {
            inner: object_store::memory::InMemory::new(),
        }),
        "memory",
    );
    let fail_dir = tmp.path().join("fail-downloads");
    let fail_target = fail_dir.join("broken.bin");
    let err = failing_engine
        .get_file("broken.bin", fail_target.to_str().expect("utf8"))
        .await
        .expect_err("mid-stream error must propagate");
    assert!(matches!(err, _storage::store::StorageError::ObjectStore(_)));
    assert!(!fail_target.exists());
    assert!(leftover_part_files(&fail_dir).is_empty());
}

#[test]
fn test_from_url_tls_profile_validation_across_remote_backends() {
    use _storage::store::StorageError;

    let cases = [
        (
            "s3://analytics",
            HashMap::from([
                ("region".to_string(), "us-east-1".to_string()),
                ("access_key_id".to_string(), "ak".to_string()),
                ("secret_access_key".to_string(), "sk".to_string()),
                ("endpoint".to_string(), "https://s3.example.com".to_string()),
            ]),
        ),
        (
            "r2://assets",
            HashMap::from([
                ("account_id".to_string(), "acct123".to_string()),
                ("access_key_id".to_string(), "ak".to_string()),
                ("secret_access_key".to_string(), "sk".to_string()),
            ]),
        ),
        (
            "oci://models@mytenancy",
            HashMap::from([
                ("namespace".to_string(), "mytenancy".to_string()),
                ("region".to_string(), "us-ashburn-1".to_string()),
                (
                    "endpoint".to_string(),
                    "https://objectstorage.us-ashburn-1.oraclecloud.com".to_string(),
                ),
            ]),
        ),
        (
            "gs://ml-artifacts",
            HashMap::from([
                ("skip_signature".to_string(), "true".to_string()),
                (
                    "endpoint".to_string(),
                    "https://storage.googleapis.com".to_string(),
                ),
            ]),
        ),
        (
            "az://lake",
            HashMap::from([
                ("account".to_string(), "acct".to_string()),
                (
                    "sas_token".to_string(),
                    "sv=2024-01-01&sig=test".to_string(),
                ),
                (
                    "endpoint".to_string(),
                    "https://acct.blob.core.windows.net".to_string(),
                ),
            ]),
        ),
        ("https://cdn.example.com/files", HashMap::new()),
    ];

    for (url, base_opts) in &cases {
        for raw_profile in ["compatible", "STRICT", "  Strict "] {
            let mut opts = base_opts.clone();
            opts.insert("tls_profile".to_string(), raw_profile.to_string());
            let eng = ObjectStoreEngine::from_url(url, Some(&opts))
                .unwrap_or_else(|e| panic!("expected {url} with {raw_profile:?} to succeed: {e}"));
            assert!(!eng.scheme().is_empty());
        }

        let mut bad_opts = base_opts.clone();
        bad_opts.insert("tls_profile".to_string(), "tls1.3".to_string());
        let err = match ObjectStoreEngine::from_url(url, Some(&bad_opts)) {
            Ok(_) => panic!("invalid tls_profile must be rejected for {url}"),
            Err(err) => err,
        };
        assert!(matches!(err, StorageError::InvalidInput(_)));
    }

    let strict_allow_http_cases = [
        (
            "s3://analytics",
            HashMap::from([
                ("access_key_id".to_string(), "ak".to_string()),
                ("secret_access_key".to_string(), "sk".to_string()),
                ("allow_http".to_string(), "true".to_string()),
                ("tls_profile".to_string(), "strict".to_string()),
            ]),
        ),
        (
            "r2://assets",
            HashMap::from([
                ("account_id".to_string(), "acct123".to_string()),
                ("access_key_id".to_string(), "ak".to_string()),
                ("secret_access_key".to_string(), "sk".to_string()),
                ("endpoint".to_string(), "http://127.0.0.1:9".to_string()),
                ("tls_profile".to_string(), "strict".to_string()),
            ]),
        ),
        (
            "oci://models@mytenancy",
            HashMap::from([
                ("endpoint".to_string(), "http://127.0.0.1:9".to_string()),
                ("tls_profile".to_string(), "strict".to_string()),
            ]),
        ),
        (
            "gs://ml-artifacts",
            HashMap::from([
                ("skip_signature".to_string(), "true".to_string()),
                ("endpoint".to_string(), "http://127.0.0.1:9".to_string()),
                ("allow_http".to_string(), "true".to_string()),
                ("tls_profile".to_string(), "strict".to_string()),
            ]),
        ),
        (
            "az://lake",
            HashMap::from([
                ("account".to_string(), "acct".to_string()),
                (
                    "sas_token".to_string(),
                    "sv=2024-01-01&sig=test".to_string(),
                ),
                (
                    "endpoint".to_string(),
                    "http://127.0.0.1:9/acct".to_string(),
                ),
                ("tls_profile".to_string(), "strict".to_string()),
            ]),
        ),
        (
            "http://127.0.0.1:9/files",
            HashMap::from([("tls_profile".to_string(), "strict".to_string())]),
        ),
    ];

    for (url, opts) in strict_allow_http_cases {
        let err = match ObjectStoreEngine::from_url(url, Some(&opts)) {
            Ok(_) => panic!("strict profile with http/allow_http must fail for {url}"),
            Err(err) => err,
        };
        assert!(matches!(err, StorageError::InvalidInput(_)));
    }
}

#[tokio::test]
async fn test_strict_tls_profile_rejects_tls12_local_endpoint() {
    use std::sync::Arc;

    use _storage::store::StorageError;
    use rustls::pki_types::PrivatePkcs8KeyDer;
    use tokio::net::TcpListener;
    use tokio_rustls::TlsAcceptor;
    use vertebra_core::TlsProfile;

    let certified =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_string(), "localhost".to_string()])
            .expect("generate self-signed cert");
    let cert_der = certified.cert.der().clone();
    let key_der = PrivatePkcs8KeyDer::from(certified.signing_key.serialize_der());

    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let server_cfg = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS12])
        .expect("tls1.2 server config")
        .with_no_client_auth()
        .with_single_cert(vec![cert_der], key_der.into())
        .expect("server cert");

    let acceptor = TlsAcceptor::from(Arc::new(server_cfg));
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind tls12 listener");
    let addr = listener.local_addr().expect("listener addr");

    let accept_task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept tcp");
        acceptor
            .accept(stream)
            .await
            .expect_err("tls12 server must reject tls13-only client")
    });

    let http_engine = ObjectStoreEngine::new(BackendConfig::Http {
        url: format!("https://127.0.0.1:{}", addr.port()),
        allow_http: false,
        headers: HashMap::new(),
        tls_profile: TlsProfile::Strict,
        timeouts: Default::default(),
    })
    .expect("build strict http engine");

    let client_err = http_engine
        .get("probe.txt")
        .await
        .expect_err("strict client must reject TLS 1.2 endpoint");
    assert!(matches!(client_err, StorageError::ObjectStore(_)));

    let server_err = accept_task.await.expect("server accept task");
    let server_msg = server_err.to_string().to_ascii_lowercase();
    assert!(
        server_msg.contains("tls")
            || server_msg.contains("protocol")
            || server_msg.contains("version")
            || server_msg.contains("handshake")
            || server_msg.contains("peer"),
        "unexpected server error: {server_msg}"
    );
}

#[test]
fn test_from_url_timeout_options_validation_across_backends() {
    use _storage::store::StorageError;

    let valid_cases = [
        (
            "s3://analytics",
            HashMap::from([
                ("access_key_id".to_string(), "ak".to_string()),
                ("secret_access_key".to_string(), "sk".to_string()),
            ]),
        ),
        (
            "r2://assets",
            HashMap::from([
                ("account_id".to_string(), "acct".to_string()),
                ("access_key_id".to_string(), "ak".to_string()),
                ("secret_access_key".to_string(), "sk".to_string()),
            ]),
        ),
        (
            "gs://ml-artifacts",
            HashMap::from([("skip_signature".to_string(), "true".to_string())]),
        ),
        (
            "az://lake",
            HashMap::from([
                ("account".to_string(), "acct".to_string()),
                (
                    "sas_token".to_string(),
                    "sv=2024-01-01&sig=test".to_string(),
                ),
            ]),
        ),
        ("oci://models@ns", HashMap::new()),
        ("https://cdn.example.com/files", HashMap::new()),
    ];

    for (url, base_opts) in &valid_cases {
        let mut custom = base_opts.clone();
        custom.insert("request_timeout_seconds".to_string(), "12.5".to_string());
        custom.insert("connect_timeout_seconds".to_string(), "2.5".to_string());
        assert!(
            ObjectStoreEngine::from_url(url, Some(&custom)).is_ok(),
            "expected valid timeout options to succeed for {url}"
        );

        for bad in ["0", "-1", "nan", "inf", "-inf", "true", "not-a-number"] {
            for key in ["request_timeout_seconds", "connect_timeout_seconds"] {
                let mut invalid = base_opts.clone();
                invalid.insert(key.to_string(), bad.to_string());
                let err = match ObjectStoreEngine::from_url(url, Some(&invalid)) {
                    Ok(_) => panic!("expected invalid {key}={bad} to fail for {url}"),
                    Err(err) => err,
                };
                assert!(matches!(err, StorageError::InvalidInput(_)));
            }
        }
    }
}

#[tokio::test]
async fn test_request_timeout_enforced_against_stalling_loopback_server() {
    use std::time::{Duration, Instant};

    use _storage::store::StorageError;
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind stalling listener");
    let addr = listener.local_addr().expect("listener addr");

    let server_task = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut buf = [0_u8; 512];
            let _ = stream.read(&mut buf).await;
            held.push(stream);
        }
    });

    let base_url = format!("http://127.0.0.1:{}", addr.port());
    let cases = [
        (base_url.clone(), HashMap::new()),
        (
            "s3://stalling-bucket".to_string(),
            HashMap::from([
                ("region".to_string(), "us-east-1".to_string()),
                ("access_key_id".to_string(), "ak".to_string()),
                ("secret_access_key".to_string(), "sk".to_string()),
                ("endpoint".to_string(), base_url.clone()),
                ("allow_http".to_string(), "true".to_string()),
            ]),
        ),
        (
            "gs://stalling-bucket".to_string(),
            HashMap::from([
                ("skip_signature".to_string(), "true".to_string()),
                ("endpoint".to_string(), base_url.clone()),
                ("allow_http".to_string(), "true".to_string()),
            ]),
        ),
    ];

    for (url, mut opts) in cases {
        opts.insert("request_timeout_seconds".to_string(), "0.1".to_string());
        opts.insert("connect_timeout_seconds".to_string(), "1.0".to_string());
        let engine = ObjectStoreEngine::from_url(&url, Some(&opts))
            .unwrap_or_else(|e| panic!("build engine for {url}: {e}"));
        let started = Instant::now();
        let err = engine
            .get("slow.txt")
            .await
            .expect_err("stalling server must trigger request timeout");
        let elapsed = started.elapsed();
        assert!(
            matches!(err, StorageError::ObjectStore(_)),
            "expected StorageError::ObjectStore for {url}, got {err:?}"
        );
        assert!(
            elapsed < Duration::from_secs(2),
            "timeout for {url} took too long: {elapsed:?}"
        );
    }

    server_task.abort();
}

#[tokio::test]
async fn test_get_range_verified_checks_digest_zero_length_and_malformed_hex() {
    use _storage::store::StorageError;
    use sha2::{Digest, Sha256};

    let tmp = TempDir::new().expect("tempdir");
    let local_url = format!("file://{}", tmp.path().display());
    let mem_engine = ObjectStoreEngine::new(BackendConfig::Memory).expect("memory engine");
    let local_engine = ObjectStoreEngine::from_url(&local_url, None).expect("local engine");

    let payload = b"0123456789abcdef";
    let range_slice = &payload[4..12];
    let range_sha = hex::encode(Sha256::digest(range_slice));
    let empty_sha = hex::encode(Sha256::digest(b""));
    let wrong_sha = "f".repeat(64);

    for engine in [&mem_engine, &local_engine] {
        engine
            .put("ranges/data.bin", Bytes::from_static(payload))
            .await
            .expect("seed ranges/data.bin");

        let verified = engine
            .get_range_verified("ranges/data.bin", 4, 8, &range_sha)
            .await
            .expect("matching range sha256");
        assert_eq!(&verified[..], range_slice);

        let empty_verified = engine
            .get_range_verified("ranges/data.bin", 4, 0, &empty_sha)
            .await
            .expect("matching zero-length range sha256");
        assert!(empty_verified.is_empty());

        let mismatch_err = engine
            .get_range_verified("ranges/data.bin", 4, 8, &wrong_sha)
            .await
            .expect_err("mismatched range sha256");
        match mismatch_err {
            StorageError::Integrity {
                path,
                algorithm,
                expected,
                actual,
            } => {
                assert_eq!(path, "ranges/data.bin");
                assert_eq!(algorithm, "sha256");
                assert_eq!(expected, wrong_sha);
                assert_eq!(actual, range_sha);
            }
            other => panic!("expected StorageError::Integrity, got {other:?}"),
        }

        let empty_mismatch_err = engine
            .get_range_verified("ranges/data.bin", 4, 0, &range_sha)
            .await
            .expect_err("zero-length range with non-empty sha256 must fail");
        assert!(matches!(empty_mismatch_err, StorageError::Integrity { .. }));

        let missing_zero_err = engine
            .get_range_verified("ranges/missing.bin", 0, 0, &empty_sha)
            .await
            .expect_err("zero-length range on missing object must fail");
        assert!(matches!(
            missing_zero_err,
            StorageError::ObjectStore(object_store::Error::NotFound { .. })
        ));

        for bad_hex in [
            "",
            "abcd",
            &"A".repeat(64),
            &format!("{}g", "0".repeat(63)),
            &"0".repeat(65),
        ] {
            let err = engine
                .get_range_verified("ranges/missing.bin", 0, 4, bad_hex)
                .await
                .expect_err("malformed expected_sha256 must fail eagerly");
            assert!(
                matches!(err, StorageError::InvalidInput(_)),
                "expected StorageError::InvalidInput for {bad_hex:?}, got {err:?}"
            );
        }
    }
}
