//! Offline DRDA loopback replay integration tests for `vertebra-db2`.
//!
//! These tests use the `#[doc(hidden)]` `justybase_db2::replay` module (`spawn_replay_server`,
//! `connect_replay`, `ReplayFixture`) which carries no semver stability guarantee and is pinned to
//! `justybase-db2 = "=0.1.0-alpha.3"`. Revisit these tests whenever the `justybase-db2` pin is
//! upgraded.

use std::io::Cursor;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use arrow_ipc::reader::StreamReader;
use justybase_db2::replay::{ReplayFixture, connect_replay, spawn_replay_server};
use tokio::net::TcpListener;
use vertebra_db::arrow_shm::{ACTIVE_ARROW_SHM_REGIONS, ShmArrowFrameHeader};

use _db2::arrow_export::{
    Db2RowStream, build_arrow_schema, new_column_builders, next_shm_batch, stream_to_shm_region,
};
use _db2::config::{Db2AuthMethod, Db2TokenSource, parse_db2_dsn};
use _db2::errors::Db2ErrorKind;
use _db2::secrets::Db2StagedSecrets;
use _db2::streaming::UpstreamRowStream;
use _db2::transport::open_drda_connection;

#[tokio::test]
async fn test_replay_streams_over_32_mib_in_bounded_arrow_shm_chunks() {
    let target_rows: usize = 950_000;
    let chunk_rows: usize = 65_536;
    let (port, _server) = spawn_replay_server(ReplayFixture::Wide, target_rows, 32 * 1024).await;
    let mut session = connect_replay(port).await;

    let mut reader = session
        .query_stream("SELECT * FROM REPLAY_WIDE")
        .await
        .expect("open replay stream");
    let mut stream = UpstreamRowStream::open(&mut reader)
        .await
        .expect("wrap upstream row stream");
    let schema = build_arrow_schema(stream.columns());
    assert_eq!(schema.fields().len(), 10);

    let mut builders = new_column_builders(stream.columns(), chunk_rows);
    let mut emitted_any = false;
    let mut total_rows = 0usize;
    let mut total_arrow_bytes = 0usize;
    let mut batch_count = 0usize;
    let mut max_active_regions = 0usize;

    while let Some((_shm_name, byte_len, row_count, region)) = next_shm_batch(
        &mut stream,
        &schema,
        &mut builders,
        chunk_rows,
        &mut emitted_any,
    )
    .await
    .expect("next_shm_batch")
    {
        assert!(
            row_count <= chunk_rows,
            "batch row count {row_count} exceeded chunk bound {chunk_rows}"
        );
        let active_now = ACTIVE_ARROW_SHM_REGIONS.len();
        max_active_regions = max_active_regions.max(active_now);
        assert!(
            active_now <= 1,
            "ACTIVE_ARROW_SHM_REGIONS must stay bounded (observed {active_now})"
        );
        total_rows += row_count;
        total_arrow_bytes += byte_len;
        batch_count += 1;
        drop(region);
    }

    reader.close().await.expect("close replay reader");
    session.close().await.expect("close replay session");

    assert_eq!(total_rows, target_rows);
    assert!(
        total_arrow_bytes > 32 * 1024 * 1024,
        "expected > 32 MiB Arrow IPC payload, got {total_arrow_bytes} bytes across {batch_count} batches"
    );
    assert!(batch_count >= 15);
    assert!(max_active_regions <= 1);
}

#[tokio::test]
async fn test_replay_stream_to_shm_region_multi_chunk_round_trip() {
    let rows: usize = 5_000;
    let chunk_rows: usize = 1_024;
    let (port, _server) = spawn_replay_server(ReplayFixture::Wide, rows, 16 * 1024).await;
    let mut session = connect_replay(port).await;

    let mut reader = session
        .query_stream("SELECT * FROM REPLAY_WIDE")
        .await
        .expect("open replay stream");
    let mut stream = UpstreamRowStream::open(&mut reader)
        .await
        .expect("wrap stream");
    let (_shm_name, byte_len, row_count, region) = stream_to_shm_region(&mut stream, chunk_rows)
        .await
        .expect("stream_to_shm_region");
    reader.close().await.expect("close reader");
    session.close().await.expect("close session");

    assert_eq!(row_count, rows);
    assert!(byte_len > 0);
    assert!(ACTIVE_ARROW_SHM_REGIONS.len() <= 1);

    // SAFETY: `region` is uniquely owned by this test after `stream_to_shm_region` completed and
    // is read immutably while alive.
    let raw = unsafe { region.as_slice() };
    let header = ShmArrowFrameHeader::from_slice(&raw[..ShmArrowFrameHeader::SIZE])
        .expect("valid VTBARROW header");
    assert_eq!(header.byte_len as usize, byte_len);

    let payload = &raw[ShmArrowFrameHeader::SIZE..ShmArrowFrameHeader::SIZE + byte_len];
    let ipc_reader = StreamReader::try_new(Cursor::new(payload), None).expect("decode Arrow IPC");
    let mut decoded_rows = 0usize;
    let mut decoded_batches = 0usize;
    for batch_res in ipc_reader {
        let batch = batch_res.expect("record batch");
        assert_eq!(batch.num_columns(), 10);
        assert!(batch.num_rows() <= chunk_rows);
        decoded_rows += batch.num_rows();
        decoded_batches += 1;
    }
    assert_eq!(decoded_rows, rows);
    assert!(decoded_batches >= 5);
}

#[tokio::test]
async fn test_gssapi_empty_provider_token_fails_before_network_io() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback listener");
    let port = listener.local_addr().expect("local addr").port();
    let accepts = Arc::new(AtomicUsize::new(0));
    let accepts_bg = Arc::clone(&accepts);

    let server = tokio::spawn(async move {
        let _ = tokio::time::timeout(Duration::from_millis(150), async {
            if listener.accept().await.is_ok() {
                accepts_bg.fetch_add(1, Ordering::SeqCst);
            }
        })
        .await;
    });

    let mut cfg =
        parse_db2_dsn(&format!("db2://alice:pw@127.0.0.1:{port}/TESTDB")).expect("parse dsn");
    cfg.auth = Db2AuthMethod::Gssapi {
        token: Db2TokenSource::Provider(Arc::new(|| Ok(Vec::new()))),
        principal: None,
    };
    let cfg = cfg.validate().expect("validate");
    let secrets = Db2StagedSecrets::stage(&cfg).expect("stage secrets");

    let err = match open_drda_connection(&cfg, &secrets).await {
        Ok(_) => panic!("empty GSSAPI provider token must fail before TCP connect"),
        Err(err) => err,
    };
    assert_eq!(err.kind, Db2ErrorKind::Interface);
    assert_eq!(err.sqlstate.as_deref(), Some("28000"));

    server.await.expect("join server task");
    assert_eq!(
        accepts.load(Ordering::SeqCst),
        0,
        "listener must accept zero sockets when GSSAPI token provider returns empty bytes"
    );
}
