#[cfg(feature = "tls")]
#[test]
fn tls_bundle_generates_ca_server_and_client_material() {
    let bundle = crate::tls::TestTlsBundle::generate();
    assert!(bundle.ca_cert_pem.contains("BEGIN CERTIFICATE"));
    assert!(bundle.server_cert_pem.contains("BEGIN CERTIFICATE"));
    assert!(bundle.server_key_pem.contains("BEGIN PRIVATE KEY"));
    assert!(bundle.client_cert_pem.contains("BEGIN CERTIFICATE"));
    assert!(bundle.client_key_pem.contains("BEGIN PRIVATE KEY"));
    assert!(!bundle.ca_cert_der.is_empty());
    assert!(!bundle.server_cert_der.is_empty());
    assert!(!bundle.client_cert_der.is_empty());
    let _ = bundle.build_tls_acceptor();
    let _ = bundle.build_mtls_acceptor();
    let _ = bundle.build_client_config();
    let _ = bundle.build_mtls_client_config();
}

#[cfg(all(feature = "tls", feature = "loopback"))]
#[test]
fn tls_loopback_handshake_and_clean_drop() {
    use rustls::pki_types::ServerName;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio_rustls::TlsConnector;

    let bundle = crate::tls::TestTlsBundle::generate();
    let acceptor = bundle.build_mtls_acceptor();

    let server = crate::loopback::LoopbackServer::start(move |stream, ctx| {
        let acceptor = acceptor.clone();
        async move {
            let Ok(mut tls_stream) = acceptor.accept(stream).await else {
                return;
            };
            ctx.events.push(ctx.conn_id, "TLS_ACCEPTED");
            let mut buf = [0u8; 4];
            if tls_stream.read_exact(&mut buf).await.is_ok() {
                ctx.events
                    .push(ctx.conn_id, format!("RX:{}", String::from_utf8_lossy(&buf)));
                let _ = tls_stream.write_all(b"PONG").await;
                let _ = tls_stream.flush().await;
            }
        }
    });

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio rt");
    let reply = rt.block_on(async {
        let connector = TlsConnector::from(bundle.build_mtls_client_config());
        let tcp = tokio::net::TcpStream::connect(server.addr())
            .await
            .expect("connect loopback");
        let server_name = ServerName::try_from("localhost".to_string()).expect("server name");
        let mut tls = connector
            .connect(server_name, tcp)
            .await
            .expect("mTLS handshake");
        tls.write_all(b"PING").await.expect("write ping");
        tls.flush().await.expect("flush ping");
        let mut out = [0u8; 4];
        tls.read_exact(&mut out).await.expect("read pong");
        out
    });

    assert_eq!(&reply, b"PONG");
    assert_eq!(server.accepts(), 1);
    assert!(server.events().count_matching(|(_, e)| e == "TLS_ACCEPTED") == 1);
    assert!(server.events().count_matching(|(_, e)| e == "RX:PING") == 1);
    drop(server);
}

#[cfg(feature = "loopback")]
fn trigger_panicking_loopback_handler() -> crate::loopback::LoopbackServer {
    use std::io::Read;
    use std::net::TcpStream;
    use std::time::Duration;

    let server = crate::loopback::LoopbackServer::start(|stream, _ctx| async move {
        let _keep = stream;
        panic!("boom from loopback handler");
    });
    let mut client = TcpStream::connect(server.addr()).expect("connect loopback");
    client
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("set read timeout");
    let mut buf = [0u8; 1];
    // Wait until the panicking handler unwinds and drops the accepted socket.
    let _ = client.read(&mut buf);
    server
}

#[cfg(feature = "loopback")]
fn panic_message(payload: &(dyn std::any::Any + Send)) -> &str {
    payload
        .downcast_ref::<&'static str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("<non-string panic>")
}

#[cfg(feature = "loopback")]
#[test]
fn loopback_server_propagates_handler_panic_on_drop() {
    let server = trigger_panicking_loopback_handler();
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        drop(server);
    }));
    let payload = res.expect_err("LoopbackServer::drop must propagate handler panic");
    assert_eq!(panic_message(&*payload), "boom from loopback handler");
}

#[cfg(feature = "loopback")]
#[test]
fn loopback_server_skips_double_panic_while_unwinding() {
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _server = trigger_panicking_loopback_handler();
        panic!("caller panic");
    }));
    let payload = res.expect_err("caller panic must unwind cleanly without aborting");
    assert_eq!(panic_message(&*payload), "caller panic");
}

#[cfg(feature = "loopback")]
#[test]
fn wire_frame_roundtrips_pg_tds_drda() {
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::{Digest, Sha256};

    use crate::wire::{drda, pg, tds};

    // PostgreSQL frame builders and SCRAM verification.
    assert_eq!(pg::frame_auth_ok(), vec![b'R', 0, 0, 0, 8, 0, 0, 0, 0]);
    assert_eq!(
        pg::frame_ready_for_query(b'I'),
        vec![b'Z', 0, 0, 0, 5, b'I']
    );
    let err = pg::frame_error_response("42P01", "missing table", Some("detail"));
    assert_eq!(err[0], b'E');
    let err_len = u32::from_be_bytes([err[1], err[2], err[3], err[4]]) as usize;
    assert_eq!(err_len, err.len() - 1);

    let row_desc = pg::frame_row_description(&[("id", 23)]);
    assert_eq!(row_desc[0], b'T');
    let data_row = pg::frame_data_row(&[Some(b"42"), None]);
    assert_eq!(data_row[0], b'D');

    let client_first = b"n,,n=,r=clientnonce123";
    let mut sasl_init = b"SCRAM-SHA-256\0".to_vec();
    sasl_init.extend_from_slice(&(client_first.len() as u32).to_be_bytes());
    sasl_init.extend_from_slice(client_first);
    let parsed = pg::parse_sasl_initial(&sasl_init);
    assert_eq!(parsed.mechanism, "SCRAM-SHA-256");
    assert_eq!(parsed.client_nonce, "clientnonce123");

    let salt = b"somesalt";
    let iterations = 4u32;
    let password = b"secret";
    let server_first = format!(
        "r=clientnonce123servernonce,s={},i={iterations}",
        STANDARD.encode(salt)
    );
    let without_proof = format!("c={},r=clientnonce123servernonce", STANDARD.encode(b"n,,"));
    let mut u_prev = {
        let mut mac = Hmac::<Sha256>::new_from_slice(password).unwrap();
        mac.update(salt);
        mac.update(&[0, 0, 0, 1]);
        mac.finalize().into_bytes()
    };
    let mut salted = u_prev;
    for _ in 1..iterations {
        let mut mac = Hmac::<Sha256>::new_from_slice(password).unwrap();
        mac.update(&u_prev);
        u_prev = mac.finalize().into_bytes();
        for (a, b) in salted.iter_mut().zip(u_prev.iter()) {
            *a ^= *b;
        }
    }
    let client_key = {
        let mut mac = Hmac::<Sha256>::new_from_slice(&salted).unwrap();
        mac.update(b"Client Key");
        mac.finalize().into_bytes()
    };
    let stored_key = Sha256::digest(client_key);
    let auth_msg = format!(
        "{},{server_first},{without_proof}",
        parsed.client_first_bare
    );
    let client_sig = {
        let mut mac = Hmac::<Sha256>::new_from_slice(&stored_key).unwrap();
        mac.update(auth_msg.as_bytes());
        mac.finalize().into_bytes()
    };
    let mut proof = client_key;
    for (p, s) in proof.iter_mut().zip(client_sig.iter()) {
        *p ^= *s;
    }
    let client_final = format!("{without_proof},p={}", STANDARD.encode(proof));
    let server_final = pg::scram_verify_and_sign(
        password,
        &parsed,
        &server_first,
        salt,
        iterations,
        b"",
        &client_final,
    );
    assert!(server_final.starts_with("v="));

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("rt");

    // TDS round-trip.
    let mut tds_body = Vec::new();
    tds::append_loginack_token(&mut tds_body);
    tds::append_single_int_resultset(&mut tds_body, 99);
    tds::append_done_token(&mut tds_body, 0xFD, 0, 0, 1);
    let tds_pkt = tds::wrap_tds_packet(tds::PKT_TABULAR_RESULT, &tds_body);
    let (ty, decoded_tds) = rt
        .block_on(tds::read_tds_message(&mut tds_pkt.as_slice()))
        .expect("read tds");
    assert_eq!(ty, tds::PKT_TABULAR_RESULT);
    assert_eq!(decoded_tds, tds_body);

    // DRDA round-trip + SQLSTT extraction.
    let mut sqlstt_payload = vec![0u8];
    let sql = b"SELECT 1";
    sqlstt_payload.extend_from_slice(&(sql.len() as u32).to_be_bytes());
    sqlstt_payload.extend_from_slice(sql);
    let ddm = drda::pack_ddm_object(drda::CP_SQLSTT, &sqlstt_payload);
    let dss = drda::encode_request_dss(&ddm, false, 7);
    let chain = rt
        .block_on(drda::read_dss_chain(&mut dss.as_slice()))
        .expect("read drda chain");
    assert_eq!(chain.len(), 1);
    assert_eq!(chain[0].correlation_id, 7);
    assert_eq!(drda::extract_sqlstt(&chain).as_deref(), Some("SELECT 1"));
    let card = drda::sql_card(-204, "42704");
    assert_eq!(&card[5..10], b"42704");
}
