use crate::{CountingStore, leftover_part_files, patterned_payload};
use _storage::oci::{R2_UNIFORM_PART_SIZE, chunk_uniform_parts};
use _storage::signing::AzureSasConfig;
use _storage::store::{BackendConfig, ObjectStoreEngine};
use bytes::Bytes;
use tempfile::TempDir;

#[test]
fn test_r2_uniform_part_chunking_and_azure_sas_signing() {
    let payload = Bytes::from(vec![b'a'; R2_UNIFORM_PART_SIZE * 2 + 1234]);
    let parts = chunk_uniform_parts(payload, R2_UNIFORM_PART_SIZE);
    assert_eq!(parts.len(), 3);
    assert_eq!(parts[0].len(), R2_UNIFORM_PART_SIZE);
    assert_eq!(parts[1].len(), R2_UNIFORM_PART_SIZE);
    assert_eq!(parts[2].len(), 1234);

    let sas_cfg = AzureSasConfig {
        account: "devstoreaccount1".to_string(),
        container: "datasets".to_string(),
        access_key_b64:
            "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
                .to_string(),
        endpoint: Some("http://127.0.0.1:4577/devstoreaccount1".to_string()),
    };
    let sas_url = sas_cfg
        .sign_sas_url("GET", "parquet/part-0.parquet", 3600, 1_700_000_000)
        .expect("azure sas url");
    assert!(sas_url.contains("sv=2020-12-06"));
    assert!(sas_url.contains("sp=r"));
    assert!(sas_url.contains("sig="));
}

#[tokio::test]
async fn test_incremental_r2_uniform_multipart_session() {
    assert_incremental_uniform_multipart_session("r2").await;
}

#[tokio::test]
async fn test_incremental_oci_uniform_multipart_session() {
    assert_incremental_uniform_multipart_session("oci").await;
}

#[tokio::test]
async fn test_incremental_s3_uniform_multipart_session() {
    assert_incremental_uniform_multipart_session("s3").await;
}

#[tokio::test]
async fn test_incremental_gcs_uniform_multipart_session() {
    assert_incremental_uniform_multipart_session("gs").await;
}

async fn write_small_multipart_chunks(
    scheme: &str,
    chunk_count: usize,
    chunk_len: usize,
) -> (Vec<usize>, Vec<u8>, Bytes) {
    use _storage::store::PutConditionalOptions;
    use std::sync::Arc;

    let counting = Arc::new(CountingStore::new(std::time::Duration::ZERO));
    let engine = ObjectStoreEngine::with_store(counting.clone(), scheme);
    let mut session = engine
        .create_multipart("blobs/small-chunks.bin", PutConditionalOptions::default())
        .await
        .expect("create multipart session");
    let mut expected = Vec::with_capacity(chunk_count * chunk_len);
    for chunk_idx in 0..chunk_count {
        let data: Vec<u8> = (0..chunk_len)
            .map(|offset| ((chunk_idx * 31 + offset) % 251) as u8)
            .collect();
        expected.extend_from_slice(&data);
        session
            .write_chunk(Bytes::from(data))
            .await
            .expect("write_chunk");
    }
    session.complete().await.expect("complete multipart");
    let stored_parts = counting
        .uploads
        .part_sizes
        .lock()
        .expect("part sizes lock")
        .clone();
    assert_eq!(
        stored_parts,
        session.part_sizes_flushed(),
        "session part ledger must match parts received by the store"
    );
    let fetched = engine
        .get("blobs/small-chunks.bin")
        .await
        .expect("get completed object");
    (stored_parts, expected, fetched)
}

#[tokio::test]
async fn test_gcs_multipart_coalesces_small_chunks_into_uniform_parts() {
    const CHUNK_LEN: usize = 64 * 1024;
    const CHUNK_COUNT: usize = 300;

    for scheme in ["gs", "gcs"] {
        let (parts, expected, fetched) =
            write_small_multipart_chunks(scheme, CHUNK_COUNT, CHUNK_LEN).await;
        let total = CHUNK_COUNT * CHUNK_LEN;
        assert_eq!(
            parts.len(),
            total.div_ceil(R2_UNIFORM_PART_SIZE),
            "{scheme}: unexpected part count {parts:?}"
        );
        let (tail, non_final) = parts.split_last().expect("at least one part");
        assert!(
            non_final.iter().all(|&len| len == R2_UNIFORM_PART_SIZE),
            "{scheme}: every non-final part must be exactly 8 MiB, got {parts:?}"
        );
        assert_eq!(*tail, total - non_final.len() * R2_UNIFORM_PART_SIZE);
        assert_eq!(fetched.len(), total);
        assert_eq!(
            &fetched[..],
            &expected[..],
            "{scheme}: bytes must round-trip"
        );
    }
}

#[tokio::test]
async fn test_non_uniform_backends_upload_chunks_as_written() {
    const CHUNK_LEN: usize = 64 * 1024;
    const CHUNK_COUNT: usize = 20;

    for scheme in ["az", "azure", "memory", "file"] {
        let (parts, expected, fetched) =
            write_small_multipart_chunks(scheme, CHUNK_COUNT, CHUNK_LEN).await;
        assert_eq!(
            parts,
            vec![CHUNK_LEN; CHUNK_COUNT],
            "{scheme}: chunks must pass through without coalescing"
        );
        assert_eq!(
            &fetched[..],
            &expected[..],
            "{scheme}: bytes must round-trip"
        );
    }
}

async fn assert_incremental_uniform_multipart_session(scheme: &str) {
    use _storage::store::PutConditionalOptions;
    use std::sync::Arc;

    let engine =
        ObjectStoreEngine::with_store(Arc::new(object_store::memory::InMemory::new()), scheme);
    let mut session = engine
        .create_multipart(
            "blobs/r2_incremental.bin",
            PutConditionalOptions {
                content_type: Some("application/octet-stream".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect("create r2 multipart session");

    let chunk_sizes = [
        3 * 1024 * 1024,
        3 * 1024 * 1024,
        3 * 1024 * 1024,
        1024 * 1024,
        512 * 1024,
    ];
    let mut expected = Vec::with_capacity(chunk_sizes.iter().sum());
    for (part_idx, &len) in chunk_sizes.iter().enumerate() {
        let data: Vec<u8> = (0..len)
            .map(|offset| ((part_idx * 37 + offset) % 253) as u8)
            .collect();
        expected.extend_from_slice(&data);
        session
            .write_chunk(Bytes::from(data))
            .await
            .expect("write_chunk");
        if part_idx < 2 {
            assert!(
                session.part_sizes_flushed().is_empty(),
                "must buffer until 8 MiB threshold"
            );
        } else {
            assert_eq!(
                session.part_sizes_flushed(),
                &[R2_UNIFORM_PART_SIZE],
                "must flush exact 8 MiB part immediately upon crossing threshold"
            );
        }
    }

    let _put_res = session.complete().await.expect("complete r2 multipart");
    assert_eq!(
        session.part_sizes_flushed(),
        &[R2_UNIFORM_PART_SIZE, 2 * 1024 * 1024 + 512 * 1024]
    );

    let fetched = engine
        .get("blobs/r2_incremental.bin")
        .await
        .expect("get completed r2 object");
    assert_eq!(fetched.len(), 10 * 1024 * 1024 + 512 * 1024);
    assert_eq!(&fetched[..], &expected[..]);

    let mut empty_session = engine
        .create_multipart("blobs/r2_empty.bin", PutConditionalOptions::default())
        .await
        .expect("create empty multipart");
    empty_session
        .complete()
        .await
        .expect("complete 0-byte multipart");
    let empty_fetched = engine.get("blobs/r2_empty.bin").await.expect("get empty");
    assert!(empty_fetched.is_empty());
}

#[tokio::test]
async fn test_multipart_abort_cleanup_and_idempotency() {
    use _storage::store::PutConditionalOptions;

    let engine = ObjectStoreEngine::new(BackendConfig::Memory).expect("memory engine");
    let mut session = engine
        .create_multipart("blobs/aborted.bin", PutConditionalOptions::default())
        .await
        .expect("create multipart");
    session
        .write_chunk(Bytes::from_static(b"part1"))
        .await
        .expect("write part1");
    session.abort().await.expect("first abort");
    session.abort().await.expect("second idempotent abort");

    assert!(
        !engine
            .exists("blobs/aborted.bin")
            .await
            .expect("exists check")
    );
}

#[tokio::test]
async fn test_put_file_streams_multipart_and_get_file_renames_atomically() {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    let tmp = TempDir::new().expect("tempdir");
    let large = patterned_payload(10 * 1024 * 1024, 7);
    let small = patterned_payload(4096, 3);
    let large_src = tmp.path().join("large.bin");
    let small_src = tmp.path().join("small.bin");
    std::fs::write(&large_src, &large).expect("write large source");
    std::fs::write(&small_src, &small).expect("write small source");

    let local_root = tmp.path().join("store-root");
    let local_url = format!("file://{}", local_root.display());
    let engines = [
        ObjectStoreEngine::new(BackendConfig::Memory).expect("memory engine"),
        ObjectStoreEngine::from_url(&local_url, None).expect("local engine"),
    ];

    for (idx, engine) in engines.iter().enumerate() {
        let meta = engine
            .put_file("files/large.bin", large_src.to_str().expect("utf8 path"))
            .await
            .expect("put_file large");
        assert_eq!(meta.size, large.len() as u64);
        assert_eq!(meta.path, "files/large.bin");
        let fetched = engine.get("files/large.bin").await.expect("get large");
        assert_eq!(fetched.len(), large.len());
        assert!(
            fetched[..] == large[..],
            "uploaded large payload must match"
        );

        let small_meta = engine
            .put_file("files/small.bin", small_src.to_str().expect("utf8 path"))
            .await
            .expect("put_file small");
        assert_eq!(small_meta.size, small.len() as u64);

        let out_dir = tmp.path().join(format!("out-{idx}"));
        let target = out_dir.join("nested").join("download.bin");
        let got = engine
            .get_file("files/large.bin", target.to_str().expect("utf8 path"))
            .await
            .expect("get_file large");
        assert_eq!(got.size, large.len() as u64);
        assert_eq!(got.path, "files/large.bin");
        let on_disk = std::fs::read(&target).expect("read downloaded file");
        assert!(on_disk == large, "downloaded large payload must match");
        assert!(leftover_part_files(&out_dir).is_empty());

        let missing_target = out_dir.join("missing.bin");
        let missing = engine
            .get_file(
                "files/absent.bin",
                missing_target.to_str().expect("utf8 path"),
            )
            .await
            .expect_err("missing key must fail");
        assert!(matches!(
            missing,
            _storage::store::StorageError::ObjectStore(object_store::Error::NotFound { .. })
        ));
        assert!(!missing_target.exists());
        assert!(leftover_part_files(&out_dir).is_empty());
    }

    let counting = Arc::new(CountingStore::new(std::time::Duration::ZERO));
    let counted = ObjectStoreEngine::with_store(counting.clone(), "memory");
    counted
        .put_file("c/large.bin", large_src.to_str().expect("utf8 path"))
        .await
        .expect("counted put_file large");
    assert_eq!(counting.multipart_calls.load(Ordering::SeqCst), 1);
    assert_eq!(counting.put_calls.load(Ordering::SeqCst), 0);
    counted
        .put_file("c/small.bin", small_src.to_str().expect("utf8 path"))
        .await
        .expect("counted put_file small");
    assert_eq!(counting.multipart_calls.load(Ordering::SeqCst), 1);
    assert_eq!(counting.put_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        counted.get("c/large.bin").await.expect("get counted").len(),
        large.len()
    );
}

#[tokio::test]
async fn test_compose_multipart_fallback_and_empty_sources() {
    use _storage::store::StorageError;

    let tmp = TempDir::new().expect("tempdir");
    let local_url = format!("file://{}", tmp.path().display());
    let engines = [
        ObjectStoreEngine::new(BackendConfig::Memory).expect("memory engine"),
        ObjectStoreEngine::from_url(&local_url, None).expect("local engine"),
    ];
    for engine in &engines {
        engine
            .put("parts/a", Bytes::from_static(b"alpha-"))
            .await
            .expect("put a");
        engine
            .put("parts/b", Bytes::from_static(b"bravo-"))
            .await
            .expect("put b");
        engine
            .put("parts/c", Bytes::from_static(b"charlie"))
            .await
            .expect("put c");

        let meta = engine
            .compose(
                vec![
                    "parts/a".to_string(),
                    "parts/b".to_string(),
                    "parts/c".to_string(),
                ],
                "joined.txt",
                Some("text/plain".to_string()),
            )
            .await
            .expect("fallback compose");
        assert_eq!(meta.size, 19);
        assert_eq!(meta.content_type.as_deref(), Some("text/plain"));
        assert_eq!(
            &engine.get("joined.txt").await.expect("get joined")[..],
            b"alpha-bravo-charlie"
        );

        let single = engine
            .compose(vec!["parts/c".to_string()], "single.txt", None)
            .await
            .expect("single-source compose");
        assert_eq!(single.size, 7);

        match engine.compose(Vec::new(), "empty.txt", None).await {
            Err(StorageError::InvalidInput(_)) => {}
            other => panic!("empty sources must be InvalidInput, got {other:?}"),
        }
        match engine
            .compose(vec!["../escape".to_string()], "bad.txt", None)
            .await
        {
            Err(StorageError::InvalidInput(_)) => {}
            other => panic!("traversal source must be InvalidInput, got {other:?}"),
        }

        let missing = engine
            .compose(
                vec!["parts/a".to_string(), "parts/missing".to_string()],
                "partial.txt",
                None,
            )
            .await
            .expect_err("missing source must fail");
        assert!(matches!(
            missing,
            StorageError::ObjectStore(object_store::Error::NotFound { .. })
        ));
        assert!(!engine.exists("partial.txt").await.expect("exists partial"));
    }
}

#[tokio::test]
async fn test_multipart_compose_frames_parts_and_cancellation_aborts_upload() {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    let counting = Arc::new(CountingStore::new(std::time::Duration::ZERO));
    let engine = ObjectStoreEngine::with_store(counting.clone(), "memory");
    let chunk = 64 * 1024;
    let mut sources = Vec::new();
    let mut expected = Vec::new();
    for i in 0..300u32 {
        let data = patterned_payload(chunk, (i % 251) as u8);
        expected.extend_from_slice(&data);
        let key = format!("small/part-{i:04}");
        engine
            .put(&key, Bytes::from(data))
            .await
            .expect("seed part");
        sources.push(key);
    }
    let total = expected.len();
    let meta = engine
        .compose(sources.clone(), "framed/out.bin", None)
        .await
        .expect("multipart compose");
    assert_eq!(meta.size, total as u64);
    let parts = counting.uploads.parts.load(Ordering::SeqCst);
    let max_parts = total.div_ceil(8 * 1024 * 1024);
    assert!(
        parts <= max_parts,
        "{} source chunks must be framed into at most {max_parts} parts, got {parts}",
        sources.len()
    );
    assert!(engine.get("framed/out.bin").await.expect("get composed") == expected);

    let stalled = Arc::new(
        CountingStore::new(std::time::Duration::ZERO)
            .with_stream_stall(std::time::Duration::from_secs(30)),
    );
    let stalled_engine = ObjectStoreEngine::with_store(stalled.clone(), "memory");
    stalled_engine
        .put("slow/a", Bytes::from_static(b"alpha"))
        .await
        .expect("seed slow source");
    let task_engine = stalled_engine.clone();
    let task = tokio::spawn(async move {
        task_engine
            .compose(vec!["slow/a".to_string()], "slow/out", None)
            .await
    });
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    while stalled.get_ok.load(Ordering::SeqCst) == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "compose never started reading its source"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert_eq!(stalled.multipart_calls.load(Ordering::SeqCst), 1);
    task.abort();
    assert!(task.await.expect_err("aborted compose").is_cancelled());
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    while stalled.uploads.aborts.load(Ordering::SeqCst) == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "dropped compose must abort its multipart upload"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert_eq!(stalled.uploads.completes.load(Ordering::SeqCst), 0);
    assert!(!stalled_engine.exists("slow/out").await.expect("exists"));
}

#[tokio::test]
async fn test_multipart_session_failed_part_or_commit_never_commits_and_stays_abortable() {
    use _storage::store::PutConditionalOptions;
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    let counting = Arc::new(CountingStore::new(std::time::Duration::ZERO));
    let engine = ObjectStoreEngine::with_store(counting.clone(), "memory");
    let probes = &counting.uploads;

    probes.fail_parts.store(true, Ordering::SeqCst);
    let mut session = engine
        .create_multipart("mp/failed-part", PutConditionalOptions::default())
        .await
        .expect("create session");
    session
        .write_chunk(Bytes::from_static(b"payload"))
        .await
        .expect_err("injected part failure");
    probes.fail_parts.store(false, Ordering::SeqCst);
    session
        .complete()
        .await
        .expect_err("a session with a failed part must not commit");
    assert_eq!(probes.completes.load(Ordering::SeqCst), 0);
    session.abort().await.expect("abort after failed part");
    assert_eq!(probes.aborts.load(Ordering::SeqCst), 1);
    assert!(!engine.exists("mp/failed-part").await.expect("exists"));

    probes.fail_complete.store(true, Ordering::SeqCst);
    let mut session = engine
        .create_multipart("mp/failed-commit", PutConditionalOptions::default())
        .await
        .expect("create session");
    session
        .write_chunk(Bytes::from_static(b"payload"))
        .await
        .expect("write chunk");
    session
        .complete()
        .await
        .expect_err("injected commit failure");
    assert_eq!(probes.completes.load(Ordering::SeqCst), 1);
    session
        .abort()
        .await
        .expect("abort reaches the upload whose commit failed");
    assert_eq!(probes.aborts.load(Ordering::SeqCst), 2);
    session.abort().await.expect("second abort is a no-op");
    assert_eq!(probes.aborts.load(Ordering::SeqCst), 2);
    assert!(!engine.exists("mp/failed-commit").await.expect("exists"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_create_only_multipart_atomic_race_and_conditional_rename() {
    use _storage::store::{PutConditionalOptions, StorageError};
    use std::collections::HashMap;
    use std::sync::Arc;
    use tokio::sync::Barrier;

    async fn verify_create_only_race_and_rename(
        engine: &ObjectStoreEngine,
        local_root: Option<&std::path::Path>,
    ) {
        let key = "race/atomic-join.bin";
        let mut attrs_a = HashMap::new();
        attrs_a.insert("winner".to_string(), "a".to_string());
        let mut attrs_b = HashMap::new();
        attrs_b.insert("winner".to_string(), "b".to_string());

        let mut session_a = engine
            .create_multipart(
                key,
                PutConditionalOptions {
                    if_not_exists: true,
                    content_type: Some("application/x-winner-a".to_string()),
                    attributes: attrs_a.clone(),
                    ..Default::default()
                },
            )
            .await
            .expect("create session a");
        let mut session_b = engine
            .create_multipart(
                key,
                PutConditionalOptions {
                    if_not_exists: true,
                    content_type: Some("application/x-winner-b".to_string()),
                    attributes: attrs_b.clone(),
                    ..Default::default()
                },
            )
            .await
            .expect("create session b");

        let payload_a = Bytes::from_static(b"payload-alpha-part-1|payload-alpha-part-2");
        let payload_b = Bytes::from_static(b"payload-bravo-part-1|payload-bravo-part-2-extra");
        session_a
            .write_chunk(payload_a.slice(..21))
            .await
            .expect("write a1");
        session_a
            .write_chunk(payload_a.slice(21..))
            .await
            .expect("write a2");
        session_b
            .write_chunk(payload_b.slice(..21))
            .await
            .expect("write b1");
        session_b
            .write_chunk(payload_b.slice(21..))
            .await
            .expect("write b2");

        let barrier = Arc::new(Barrier::new(2));
        let bar_a = Arc::clone(&barrier);
        let bar_b = Arc::clone(&barrier);
        let (res_a, res_b) = tokio::join!(
            async {
                bar_a.wait().await;
                let res = session_a.complete_with_meta().await;
                if res.is_err() {
                    session_a.abort().await.expect("abort loser a");
                }
                res
            },
            async {
                bar_b.wait().await;
                let res = session_b.complete_with_meta().await;
                if res.is_err() {
                    session_b.abort().await.expect("abort loser b");
                }
                res
            }
        );

        let (winner_payload, winner_ct, winner_attrs, winner_meta, loser_err) = match (res_a, res_b)
        {
            (Ok(meta), Err(err)) => (
                payload_a.clone(),
                "application/x-winner-a",
                attrs_a.clone(),
                meta,
                err,
            ),
            (Err(err), Ok(meta)) => (
                payload_b.clone(),
                "application/x-winner-b",
                attrs_b.clone(),
                meta,
                err,
            ),
            other => panic!("expected exactly one winner and one loser, got {other:?}"),
        };

        assert!(
            loser_err.is_already_exists(),
            "expected AlreadyExists for losing completion, got {loser_err:?}"
        );
        assert_eq!(engine.get(key).await.expect("get winner"), winner_payload);
        let head = engine.head(key).await.expect("head winner");
        assert_eq!(head.size, winner_payload.len() as u64);
        assert_eq!(head.content_type.as_deref(), Some(winner_ct));
        assert_eq!(head.attributes, winner_attrs);
        assert_eq!(head.etag, winner_meta.etag);

        if let Some(root) = local_root {
            let entries: Vec<String> = std::fs::read_dir(root.join("race"))
                .expect("read_dir race")
                .map(|e| {
                    e.expect("dir entry")
                        .file_name()
                        .to_string_lossy()
                        .into_owned()
                })
                .collect();
            assert_eq!(entries, vec!["atomic-join.bin".to_string()]);
            assert!(leftover_part_files(root).is_empty());
        }

        let fast_fail = engine
            .create_multipart(
                key,
                PutConditionalOptions {
                    if_not_exists: true,
                    ..Default::default()
                },
            )
            .await
            .err()
            .expect("existing key must fast-fail create_multipart");
        assert!(fast_fail.is_already_exists());
        assert_eq!(
            engine.get(key).await.expect("winner preserved"),
            winner_payload
        );

        engine
            .put("rename/src.bin", Bytes::from_static(b"src-bytes"))
            .await
            .expect("seed src");
        engine
            .put("rename/dst.bin", Bytes::from_static(b"dst-bytes"))
            .await
            .expect("seed dst");

        let conflict = engine
            .rename_with_options("rename/src.bin", "rename/dst.bin", true, true)
            .await
            .expect_err("conditional rename onto existing dst must fail");
        assert!(
            matches!(conflict, StorageError::AlreadyExists { .. }),
            "expected AlreadyExists, got {conflict:?}"
        );
        assert_eq!(
            engine.get("rename/src.bin").await.expect("src preserved"),
            Bytes::from_static(b"src-bytes")
        );
        assert_eq!(
            engine.get("rename/dst.bin").await.expect("dst preserved"),
            Bytes::from_static(b"dst-bytes")
        );

        let self_conflict = engine
            .rename_with_options("rename/src.bin", "rename/src.bin", true, true)
            .await
            .expect_err("conditional self-rename must fail");
        assert!(matches!(self_conflict, StorageError::AlreadyExists { .. }));
        assert_eq!(
            engine
                .get("rename/src.bin")
                .await
                .expect("self-rename src preserved"),
            Bytes::from_static(b"src-bytes")
        );

        engine
            .rename_with_options("rename/src.bin", "rename/src.bin", false, true)
            .await
            .expect("overwrite self-rename succeeds");
        assert_eq!(
            engine
                .get("rename/src.bin")
                .await
                .expect("self-rename overwrite preserved"),
            Bytes::from_static(b"src-bytes")
        );
    }

    let mem_engine = ObjectStoreEngine::new(BackendConfig::Memory).expect("memory engine");
    verify_create_only_race_and_rename(&mem_engine, None).await;

    let tmp = TempDir::new().expect("tempdir");
    let local_engine = ObjectStoreEngine::new(BackendConfig::Local {
        root: tmp.path().to_string_lossy().into_owned(),
    })
    .expect("local engine");
    verify_create_only_race_and_rename(&local_engine, Some(tmp.path())).await;

    for scheme in ["s3", "r2", "gs", "az", "http"] {
        let store = Arc::new(CountingStore::new(std::time::Duration::ZERO));
        let engine = ObjectStoreEngine::with_store(store, scheme);
        assert!(!engine.supports_atomic_rename());
        engine
            .put("src.bin", Bytes::from_static(b"remote-src"))
            .await
            .expect("put remote src");
        engine
            .put("dst.bin", Bytes::from_static(b"remote-dst"))
            .await
            .expect("put remote dst");

        let atomic_err = engine
            .rename_with_options("src.bin", "dst.bin", true, true)
            .await
            .expect_err("atomic_only=true rejected on non-atomic scheme");
        assert!(matches!(atomic_err, StorageError::InvalidInput(_)));

        let conflict_err = engine
            .rename_with_options("src.bin", "dst.bin", true, false)
            .await
            .expect_err("if_not_exists conflict on non-atomic scheme");
        assert!(matches!(conflict_err, StorageError::AlreadyExists { .. }));
        assert_eq!(
            engine.get("src.bin").await.expect("remote src preserved"),
            Bytes::from_static(b"remote-src")
        );
        assert_eq!(
            engine.get("dst.bin").await.expect("remote dst preserved"),
            Bytes::from_static(b"remote-dst")
        );
    }
}

#[tokio::test]
async fn test_write_chunk_pipelines_multiple_parts_and_fails_closed_on_error() {
    use _storage::store::PutConditionalOptions;
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    let counting = Arc::new(CountingStore::new(std::time::Duration::ZERO));
    let engine = ObjectStoreEngine::with_store(counting.clone(), "s3");
    let mut session = engine
        .create_multipart("mp/parallel-parts.bin", PutConditionalOptions::default())
        .await
        .expect("create s3 multipart");

    let payload = patterned_payload(R2_UNIFORM_PART_SIZE * 3 + 1234, 9);
    session
        .write_chunk(Bytes::from(payload.clone()))
        .await
        .expect("multi-part write_chunk");
    assert_eq!(
        session.part_sizes_flushed(),
        &[
            R2_UNIFORM_PART_SIZE,
            R2_UNIFORM_PART_SIZE,
            R2_UNIFORM_PART_SIZE
        ]
    );
    session.complete().await.expect("complete multi-part");
    assert_eq!(
        session.part_sizes_flushed(),
        &[
            R2_UNIFORM_PART_SIZE,
            R2_UNIFORM_PART_SIZE,
            R2_UNIFORM_PART_SIZE,
            1234
        ]
    );
    assert_eq!(
        &engine.get("mp/parallel-parts.bin").await.expect("get")[..],
        &payload[..]
    );

    counting.uploads.fail_parts.store(true, Ordering::SeqCst);
    let mut failing = engine
        .create_multipart("mp/parallel-fail.bin", PutConditionalOptions::default())
        .await
        .expect("create failing multipart");
    failing
        .write_chunk(Bytes::from(vec![0x5a; R2_UNIFORM_PART_SIZE * 2]))
        .await
        .expect_err("multi-part write_chunk must return error");
    counting.uploads.fail_parts.store(false, Ordering::SeqCst);
    failing
        .complete()
        .await
        .expect_err("failed multi-part session must block complete()");
    failing.abort().await.expect("abort failed session");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_conditional_multipart_unsupported_backends_fail_closed_and_memory_if_match_race() {
    use _storage::store::{PutConditionalOptions, StorageError};
    use std::sync::Arc;
    use tokio::sync::Barrier;

    for scheme in ["s3", "r2", "gs", "az", "http"] {
        let store = Arc::new(CountingStore::new(std::time::Duration::ZERO));
        let engine = ObjectStoreEngine::with_store(store, scheme);
        for opts in [
            PutConditionalOptions {
                if_not_exists: true,
                ..Default::default()
            },
            PutConditionalOptions {
                if_match: Some("etag-1".to_string()),
                ..Default::default()
            },
            PutConditionalOptions {
                if_none_match: Some("etag-1".to_string()),
                ..Default::default()
            },
        ] {
            let err = engine
                .create_multipart("guarded/mp.bin", opts)
                .await
                .err()
                .expect("unsupported remote conditional multipart must fail closed");
            assert!(
                matches!(err, StorageError::NotSupported(_)),
                "{scheme}: expected NotSupported, got {err:?}"
            );
        }
    }

    let tmp = TempDir::new().expect("tempdir");
    let local = ObjectStoreEngine::new(BackendConfig::Local {
        root: tmp.path().to_string_lossy().into_owned(),
    })
    .expect("local engine");
    let local_err = local
        .create_multipart(
            "guarded/local.bin",
            PutConditionalOptions {
                if_match: Some("etag-1".to_string()),
                ..Default::default()
            },
        )
        .await
        .err()
        .expect("local if_match multipart must fail closed");
    assert!(matches!(local_err, StorageError::NotSupported(_)));

    let mem = ObjectStoreEngine::new(BackendConfig::Memory).expect("memory engine");
    let seeded = mem
        .put("cas/item.bin", Bytes::from_static(b"v0"))
        .await
        .expect("seed");
    let etag = seeded.etag.expect("seeded etag");
    let mut s1 = mem
        .create_multipart(
            "cas/item.bin",
            PutConditionalOptions {
                if_match: Some(etag.clone()),
                ..Default::default()
            },
        )
        .await
        .expect("open s1");
    let mut s2 = mem
        .create_multipart(
            "cas/item.bin",
            PutConditionalOptions {
                if_match: Some(etag),
                ..Default::default()
            },
        )
        .await
        .expect("open s2");
    s1.write_chunk(Bytes::from_static(b"v1-from-s1"))
        .await
        .expect("write s1");
    s2.write_chunk(Bytes::from_static(b"v1-from-s2"))
        .await
        .expect("write s2");

    let barrier = Arc::new(Barrier::new(2));
    let b1 = Arc::clone(&barrier);
    let b2 = Arc::clone(&barrier);
    let (r1, r2) = tokio::join!(
        async {
            b1.wait().await;
            s1.complete_with_meta().await
        },
        async {
            b2.wait().await;
            s2.complete_with_meta().await
        }
    );
    match (r1, r2) {
        (Ok(_), Err(err)) | (Err(err), Ok(_)) => {
            assert!(
                err.is_precondition(),
                "expected Precondition for losing if_match race, got {err:?}"
            );
        }
        other => panic!("expected exactly one winner and one Precondition error, got {other:?}"),
    }
}
