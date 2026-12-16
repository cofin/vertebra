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

fn make_dbrpc_frame(
    op: vertebra_core::dbrpc::DbRpcOp,
    request_id: u64,
    sql: Option<&str>,
    savepoint: Option<&str>,
) -> Vec<u8> {
    use vertebra_core::dbrpc::{DBRPC_VERSION, DbRpcHeader};

    let hdr = DbRpcHeader::new(op, request_id, 0, 1);
    let mut frame = Vec::new();
    frame.extend_from_slice(&hdr.encode());
    frame.push(0x99);
    frame.push(DBRPC_VERSION as u8);
    frame.push(op as u8);
    if request_id <= 0x7f {
        frame.push(request_id as u8);
    } else if request_id <= u8::MAX as u64 {
        frame.push(0xcc);
        frame.push(request_id as u8);
    } else {
        frame.push(0xcd);
        frame.extend_from_slice(&(request_id as u16).to_be_bytes());
    }
    frame.push(0);
    frame.push(1);
    match sql {
        Some(s) => {
            let b = s.as_bytes();
            frame.push(0xd9);
            frame.push(b.len() as u8);
            frame.extend_from_slice(b);
        }
        None => frame.push(0xc0),
    }
    frame.push(0x90);
    match savepoint {
        Some(sp) => {
            let b = sp.as_bytes();
            frame.push(0xd9);
            frame.push(b.len() as u8);
            frame.extend_from_slice(b);
        }
        None => frame.push(0xc0),
    }
    frame.push(0);
    frame
}

async fn drda_read_chain(
    socket: &mut tokio::net::TcpStream,
) -> Vec<justybase_db2::network::dss::DssPacket> {
    let mut out = Vec::new();
    loop {
        let Ok(pkt) = justybase_db2::network::dss::read_dss(socket).await else {
            return out;
        };
        let chained = pkt.header.chained;
        out.push(pkt);
        if !chained {
            return out;
        }
    }
}

async fn drda_send(
    socket: &mut tokio::net::TcpStream,
    codepoint: justybase_db2::network::codepoint::CodePoint,
    payload: &[u8],
    chained: bool,
) {
    use tokio::io::AsyncWriteExt;

    let obj = justybase_db2::network::ddm::pack_ddm_object(codepoint, payload);
    let bytes = justybase_db2::network::dss::encode_reply_dss(&obj, chained, 1);
    let _ = socket.write_all(&bytes).await;
}

fn sql_card(code: i32, state: &str) -> [u8; 54] {
    let mut out = [0u8; 54];
    out[1..5].copy_from_slice(&code.to_le_bytes());
    out[5..10].copy_from_slice(state.as_bytes());
    out
}

async fn drda_serve_handshake_and_until_opnqry(
    socket: &mut tokio::net::TcpStream,
    interrupt_token: Option<&[u8]>,
) -> Vec<justybase_db2::network::dss::DssPacket> {
    use justybase_db2::network::{codepoint as cp, ddm};

    let _ = drda_read_chain(socket).await;
    drda_send(socket, cp::ACCSECRD, &ddm::pack_u16(cp::SECMEC, 3), false).await;
    let _ = drda_read_chain(socket).await;
    drda_send(
        socket,
        cp::SECCHKRM,
        &ddm::pack_bytes(cp::SECCHKCD, &[0]),
        true,
    )
    .await;
    match interrupt_token {
        Some(token) => {
            drda_send(
                socket,
                cp::ACCRDBRM,
                &ddm::pack_bytes(cp::RDBINTTKN, token),
                false,
            )
            .await;
        }
        None => {
            drda_send(socket, cp::ACCRDBRM, &[], false).await;
        }
    }
    loop {
        let chain = drda_read_chain(socket).await;
        if chain.is_empty() || chain.iter().any(|p| p.codepoint == cp::OPNQRY) {
            return chain;
        }
        drda_send(socket, cp::SQLCARD, &sql_card(0, "00000"), false).await;
    }
}

async fn drda_serve_progressive_lob_chunks(
    socket: &mut tokio::net::TcpStream,
    expected_ref: u64,
    payload: &[u8],
) {
    use justybase_db2::network::{codepoint as cp, ddm};

    let mut offset = 0usize;
    while offset < payload.len() {
        let req = drda_read_chain(socket).await;
        if req.is_empty() || req[0].codepoint != cp::GETNXTCHK {
            return;
        }
        let params = ddm::parse_ddm_parameters(&req[0].payload).expect("parse GETNXTCHK");
        assert_eq!(
            u64::from_be_bytes(params[&cp::GETNXTREF][..8].try_into().expect("ref")),
            expected_ref
        );
        let end = (offset + 65_536).min(payload.len());
        let is_last = end == payload.len();
        let mut extdta = vec![0u8];
        extdta.extend_from_slice(&payload[offset..end]);
        drda_send(socket, cp::EXTDTA, &extdta, true).await;
        let flag = if is_last { [0xf1u8] } else { [0xf0u8] };
        let enddtarm = [
            ddm::pack_u16(cp::SVRCOD, 0),
            ddm::pack_bytes(cp::ENDREF, &flag),
            ddm::pack_bytes(cp::LSTCHK, &flag),
        ]
        .concat();
        drda_send(socket, cp::ENDDTARM, &enddtarm, false).await;
        offset = end;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_broker_execute_materializes_progressive_lobs() {
    use justybase_db2::network::{codepoint as cp, ddm};
    use vertebra_core::dbrpc::DbRpcOp;
    use vertebra_db::{
        BrokerPoolBackend, DbRpcEncodedResponse, DbRpcScalar, encode_dbrpc_response_frame,
    };

    use _db2::broker::Db2BrokerBackend;

    let blob_data: Vec<u8> = (0..128u8).collect();
    let clob_text = "progressive clob payload";
    let dbclob_text = "hi 🌍";
    let mut dbclob_utf16be = Vec::new();
    for unit in dbclob_text.encode_utf16() {
        dbclob_utf16be.extend_from_slice(&unit.to_be_bytes());
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();

    let blob_srv = blob_data.clone();
    let clob_srv = clob_text.as_bytes().to_vec();
    let dbclob_srv = dbclob_utf16be.clone();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        let open_chain = drda_serve_handshake_and_until_opnqry(&mut socket, None).await;
        assert!(open_chain.iter().any(|p| p.codepoint == cp::OPNQRY));
        drda_send(
            &mut socket,
            cp::QRYDSC,
            &[
                6, 0x76, 0xd0, 0xc9, 0x80, 9, 6, 0x76, 0xd0, 0xc7, 0x80, 9, 6, 0x76, 0xd0, 0xcd,
                0x80, 9,
            ],
            true,
        )
        .await;
        drda_send(
            &mut socket,
            cp::OPNQRYRM,
            &ddm::pack_bytes(cp::QRYINSID, &1u64.to_be_bytes()),
            false,
        )
        .await;

        let cntqry = drda_read_chain(&mut socket).await;
        assert_eq!(cntqry[0].codepoint, cp::CNTQRY);
        let mut row = vec![0xffu8, 0x00];
        for (len, r) in [
            (blob_srv.len() as u64, 0x1111_u64),
            (clob_srv.len() as u64, 0x2222_u64),
            ((dbclob_srv.len() / 2) as u64, 0x3333_u64),
        ] {
            row.push(0x00);
            row.push(0x03);
            row.extend_from_slice(&len.to_be_bytes());
            row.extend_from_slice(&r.to_be_bytes());
        }
        drda_send(&mut socket, cp::QRYDTA, &row, true).await;
        drda_send(&mut socket, cp::ENDQRYRM, &[], false).await;

        drda_serve_progressive_lob_chunks(&mut socket, 0x1111, &blob_srv).await;
        drda_serve_progressive_lob_chunks(&mut socket, 0x2222, &clob_srv).await;
        drda_serve_progressive_lob_chunks(&mut socket, 0x3333, &dbclob_srv).await;
    });

    let broker = Db2BrokerBackend::new_capsule_backend();
    let dsn = format!("db2://db2inst1:password@127.0.0.1:{port}/TESTDB");
    let pool_id = broker.open_pool(&dsn, 1).expect("open pool");
    let exec_frame = make_dbrpc_frame(
        DbRpcOp::Execute,
        101,
        Some("SELECT b, c, d FROM lob_tbl"),
        None,
    );
    let broker_bg = broker.clone();
    let resp = tokio::task::spawn_blocking(move || broker_bg.execute(pool_id, &exec_frame))
        .await
        .expect("join execute")
        .expect("execute ok");

    let expected = encode_dbrpc_response_frame(&DbRpcEncodedResponse::ok_rows(
        101,
        -1,
        vec![
            "col_0".to_string(),
            "col_1".to_string(),
            "col_2".to_string(),
        ],
        vec![vec![
            DbRpcScalar::Bytes(blob_data),
            DbRpcScalar::Str(clob_text.to_string()),
            DbRpcScalar::Str(dbclob_text.to_string()),
        ]],
    ));
    assert_eq!(resp, expected);

    tokio::task::spawn_blocking(move || broker.close_pool(pool_id))
        .await
        .expect("join close");
    server.await.expect("join server");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_broker_execute_rejects_oversized_progressive_lob() {
    use justybase_db2::network::{codepoint as cp, ddm};
    use vertebra_core::dbrpc::DbRpcOp;
    use vertebra_db::{BrokerPoolBackend, DbRpcEncodedResponse, encode_dbrpc_response_frame};

    use _db2::broker::Db2BrokerBackend;
    use _db2::config::DEFAULT_LOB_CHUNK_SIZE;

    let oversized_len = (DEFAULT_LOB_CHUNK_SIZE + 1) as u64;
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();

    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        let open_chain = drda_serve_handshake_and_until_opnqry(&mut socket, None).await;
        assert!(open_chain.iter().any(|p| p.codepoint == cp::OPNQRY));
        drda_send(
            &mut socket,
            cp::QRYDSC,
            &[6, 0x76, 0xd0, 0xc9, 0x80, 9],
            true,
        )
        .await;
        drda_send(
            &mut socket,
            cp::OPNQRYRM,
            &ddm::pack_bytes(cp::QRYINSID, &1u64.to_be_bytes()),
            false,
        )
        .await;

        let _ = drda_read_chain(&mut socket).await;
        let mut row = vec![0xffu8, 0x00, 0x00, 0x03];
        row.extend_from_slice(&oversized_len.to_be_bytes());
        row.extend_from_slice(&0x4444_u64.to_be_bytes());
        drda_send(&mut socket, cp::QRYDTA, &row, true).await;
        drda_send(&mut socket, cp::ENDQRYRM, &[], false).await;
        drop(socket);
    });

    let broker = Db2BrokerBackend::new_capsule_backend();
    let dsn = format!("db2://db2inst1:password@127.0.0.1:{port}/TESTDB");
    let pool_id = broker.open_pool(&dsn, 1).expect("open pool");
    let exec_frame = make_dbrpc_frame(DbRpcOp::Execute, 102, Some("SELECT b FROM big_lob"), None);
    let broker_bg = broker.clone();
    let resp = tokio::task::spawn_blocking(move || broker_bg.execute(pool_id, &exec_frame))
        .await
        .expect("join execute")
        .expect("execute returns encoded error frame");

    let expected = encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
        102,
        "Db2Error",
        format!(
            "Db2 progressive LOB in column `col_0` ({oversized_len} bytes) exceeds broker cap ({DEFAULT_LOB_CHUNK_SIZE} bytes)"
        ),
    ));
    assert_eq!(resp, expected);

    tokio::task::spawn_blocking(move || broker.close_pool(pool_id))
        .await
        .expect("join close");
    server.await.expect("join server");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_broker_cancel_interrupts_active_drda_query() {
    use justybase_db2::network::{codepoint as cp, ddm};
    use vertebra_core::dbrpc::DbRpcOp;
    use vertebra_db::{BrokerPoolBackend, DbRpcEncodedResponse, encode_dbrpc_response_frame};

    use _db2::broker::Db2BrokerBackend;

    let interrupt_token = [0x04u8, 0x1c, 0xa7, 0x32];
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let (query_active_tx, query_active_rx) = tokio::sync::oneshot::channel::<()>();

    let server = tokio::spawn(async move {
        let (mut main_sock, _) =
            tokio::time::timeout(std::time::Duration::from_secs(5), listener.accept())
                .await
                .expect("timeout waiting for main socket")
                .expect("accept main");
        let open_chain =
            drda_serve_handshake_and_until_opnqry(&mut main_sock, Some(&interrupt_token)).await;
        assert!(open_chain.iter().any(|p| p.codepoint == cp::OPNQRY));
        let _ = query_active_tx.send(());

        let (mut aux_sock, _) =
            tokio::time::timeout(std::time::Duration::from_secs(5), listener.accept())
                .await
                .expect("timeout waiting for aux interrupt socket")
                .expect("accept aux interrupt");
        let excsat = drda_read_chain(&mut aux_sock).await;
        assert_eq!(excsat[0].codepoint, cp::EXCSAT);
        drda_send(&mut aux_sock, cp::EXCSATRD, &[], false).await;

        let intr = drda_read_chain(&mut aux_sock).await;
        assert_eq!(intr[0].codepoint, cp::INTRDBRQS);
        let params = ddm::parse_ddm_parameters(&intr[0].payload).expect("parse INTRDBRQS");
        assert_eq!(params[&cp::RDBINTTKN].as_slice(), &interrupt_token);
        drda_send(
            &mut aux_sock,
            cp::CMDCMPRM,
            &ddm::pack_u16(cp::SVRCOD, 0),
            false,
        )
        .await;

        drda_send(&mut main_sock, cp::SQLCARD, &sql_card(-952, "57014"), false).await;
    });

    let broker = Db2BrokerBackend::new_capsule_backend();
    let dsn = format!("db2://db2inst1:password@127.0.0.1:{port}/TESTDB");
    let pool_id = broker.open_pool(&dsn, 2).expect("open pool");

    let exec_frame = make_dbrpc_frame(DbRpcOp::Execute, 201, Some("SELECT * FROM slow_tbl"), None);
    let broker_exec = broker.clone();
    let exec_task = tokio::task::spawn_blocking(move || broker_exec.execute(pool_id, &exec_frame));

    tokio::time::timeout(std::time::Duration::from_secs(5), query_active_rx)
        .await
        .expect("timeout waiting for query_active_rx")
        .expect("query became active");

    let cancel_frame = make_dbrpc_frame(DbRpcOp::Cancel, 202, None, None);
    let broker_cancel = broker.clone();
    let cancel_resp = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        tokio::task::spawn_blocking(move || broker_cancel.execute(pool_id, &cancel_frame)),
    )
    .await
    .expect("timeout waiting for cancel_resp")
    .expect("join cancel")
    .expect("cancel ok");
    assert_eq!(
        cancel_resp,
        encode_dbrpc_response_frame(&DbRpcEncodedResponse::ok_count(202, 0, None))
    );

    let exec_resp = tokio::time::timeout(std::time::Duration::from_secs(5), exec_task)
        .await
        .expect("timeout waiting for exec_task")
        .expect("join exec")
        .expect("exec returns encoded error frame");
    assert!(!exec_resp.is_empty());
    assert_ne!(
        exec_resp,
        encode_dbrpc_response_frame(&DbRpcEncodedResponse::ok_count(201, 0, None))
    );
    let msg = String::from_utf8_lossy(&exec_resp);
    assert!(
        msg.contains("Db2Error"),
        "expected Db2Error frame, got {msg}"
    );
    assert!(
        msg.contains("-952") || msg.contains("57014"),
        "expected SQLCODE -952 / SQLSTATE 57014 in response, got {msg}"
    );

    tokio::task::spawn_blocking(move || broker.close_pool(pool_id))
        .await
        .expect("join close");
    server.await.expect("join server");
}
