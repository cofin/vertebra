//! Shared RESP2/RESP3 loopback test harness for `vertebra-redis` and `vertebra-valkey`.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use bytes::{BufMut, BytesMut};
use parking_lot::Mutex;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;

use crate::client::{PipelineDecoder, QueuedCommand, RespEngine};
use crate::codec::{RespValue, try_decode_frame};
use crate::config::RespConfig;
use crate::error::RespErrorKind;
use crate::pubsub::{CommandDrivenListener, RespListenerCore};

/// Encode a RESP bulk string frame (`$<len>\r\n<bytes>\r\n`).
#[must_use]
pub fn encode_bulk(s: &[u8]) -> Vec<u8> {
    let mut out = format!("${}\r\n", s.len()).into_bytes();
    out.extend_from_slice(s);
    out.extend_from_slice(b"\r\n");
    out
}

/// Encode a RESP array frame (`*<len>\r\n<items...>`).
#[must_use]
pub fn encode_array(items: &[Vec<u8>]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", items.len()).into_bytes();
    for item in items {
        out.extend_from_slice(item);
    }
    out
}

/// Encode a RESP3 push frame (`><len>\r\n<items...>`).
#[must_use]
pub fn encode_push(items: &[Vec<u8>]) -> Vec<u8> {
    let mut out = format!(">{}\r\n", items.len()).into_bytes();
    for item in items {
        out.extend_from_slice(item);
    }
    out
}

/// Encode a RESP integer frame (`:<n>\r\n`).
#[must_use]
pub fn encode_int(n: i64) -> Vec<u8> {
    format!(":{n}\r\n").into_bytes()
}

/// Flatten a decoded RESP array command frame into UTF-8 string parts.
#[must_use]
pub fn cmd_parts(frame: RespValue) -> Vec<String> {
    frame
        .into_unattributed()
        .as_slice()
        .unwrap_or(&[])
        .iter()
        .map(|v| v.as_str().map_or_else(String::new, |s| s.into_owned()))
        .collect()
}

/// Read and decode the next RESP command frame from an async stream.
pub async fn read_next_cmd<S: AsyncRead + Unpin>(
    stream: &mut S,
    buf: &mut BytesMut,
) -> Option<Vec<String>> {
    let mut tmp = [0u8; 4096];
    loop {
        if let Ok(Some(frame)) = try_decode_frame(buf) {
            return Some(cmd_parts(frame));
        }
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.put_slice(&tmp[..n]);
    }
}

/// Verify active pool concurrency cap (`pool_max_size=2`) and checkout timeout on a single-slot pool.
pub async fn assert_active_pool_limit_and_checkout_timeout(
    make_pool_cfg: impl Fn(u16) -> RespConfig,
    make_timeout_cfg: impl Fn(u16) -> RespConfig,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let active_sockets = Arc::new(AtomicUsize::new(0));
    let max_simultaneous = Arc::new(AtomicUsize::new(0));
    let total_accepted = Arc::new(AtomicUsize::new(0));

    let active_srv = Arc::clone(&active_sockets);
    let max_srv = Arc::clone(&max_simultaneous);
    let total_srv = Arc::clone(&total_accepted);

    let srv = tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let _ = sock.set_nodelay(true);
            total_srv.fetch_add(1, Ordering::SeqCst);
            let cur = active_srv.fetch_add(1, Ordering::SeqCst) + 1;
            max_srv.fetch_max(cur, Ordering::SeqCst);
            let active_conn = Arc::clone(&active_srv);
            tokio::spawn(async move {
                let mut buf = BytesMut::new();
                while let Some(parts) = read_next_cmd(&mut sock, &mut buf).await {
                    let op = parts[0].to_ascii_uppercase();
                    if op == "HELLO" {
                        let _ = sock.write_all(b"%1\r\n$5\r\nproto\r\n:3\r\n").await;
                    } else if op == "GET" {
                        let key = parts.get(1).map(String::as_str).unwrap_or("");
                        if key.starts_with("slow:") {
                            tokio::time::sleep(Duration::from_millis(180)).await;
                            let _ = sock.write_all(&encode_bulk(b"slow")).await;
                        } else {
                            tokio::time::sleep(Duration::from_millis(30)).await;
                            let _ = sock.write_all(&encode_bulk(b"ok")).await;
                        }
                    } else {
                        let _ = sock.write_all(b"+OK\r\n").await;
                    }
                }
                active_conn.fetch_sub(1, Ordering::SeqCst);
            });
        }
    });

    let engine = RespEngine::new(Arc::new(make_pool_cfg(addr.port())));

    let mut handles = Vec::new();
    for i in 0..8 {
        let eng = Arc::clone(&engine);
        handles.push(tokio::spawn(async move {
            eng.get_bytes(format!("k:{i}").into_bytes()).await
        }));
    }
    for h in handles {
        let val = h.await.unwrap().unwrap();
        assert_eq!(val.as_deref(), Some(b"ok".as_slice()));
    }
    assert!(
        max_simultaneous.load(Ordering::SeqCst) <= 2,
        "observed more simultaneous sockets than pool_max_size=2"
    );
    assert!(
        total_accepted.load(Ordering::SeqCst) <= 2,
        "opened more total sockets than pool_max_size=2"
    );
    engine.close().await;

    let single_engine = RespEngine::new(Arc::new(make_timeout_cfg(addr.port())));
    let holder_eng = Arc::clone(&single_engine);
    let holder = tokio::spawn(async move { holder_eng.get_bytes(b"slow:1".to_vec()).await });
    tokio::time::sleep(Duration::from_millis(20)).await;

    let err = single_engine
        .get_bytes(b"fast:2".to_vec())
        .await
        .unwrap_err();
    assert_eq!(err.kind, RespErrorKind::Operational { is_transient: true });

    let held = holder.await.unwrap().unwrap();
    assert_eq!(held.as_deref(), Some(b"slow".as_slice()));

    let after = single_engine.get_bytes(b"fast:3".to_vec()).await.unwrap();
    assert_eq!(after.as_deref(), Some(b"ok".as_slice()));

    single_engine.close().await;
    srv.abort();
}

/// Verify RESP2 `CLIENT TRACKING ON REDIRECT` L1 cache invalidation, optional reconnect, and clean close.
pub async fn assert_client_tracking_resp2_redirect(
    make_cfg: impl Fn(u16) -> RespConfig,
    test_reconnect: bool,
    use_close_sync: bool,
) {
    type RedirectTxSlot = Arc<Mutex<Option<(u64, mpsc::UnboundedSender<Vec<u8>>)>>>;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let commands_seen: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let gets = Arc::new(AtomicUsize::new(0));
    let next_conn_id = Arc::new(AtomicU64::new(100));
    let active_subscribers = Arc::new(AtomicUsize::new(0));
    let redirect_tx: RedirectTxSlot = Arc::new(Mutex::new(None));

    let commands_srv = Arc::clone(&commands_seen);
    let gets_srv = Arc::clone(&gets);
    let next_id_srv = Arc::clone(&next_conn_id);
    let active_subs_srv = Arc::clone(&active_subscribers);
    let redirect_tx_srv = Arc::clone(&redirect_tx);

    let srv = tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let _ = sock.set_nodelay(true);
            let conn_id = next_id_srv.fetch_add(1, Ordering::SeqCst) + 1;
            let commands = Arc::clone(&commands_srv);
            let gets_conn = Arc::clone(&gets_srv);
            let active_subs = Arc::clone(&active_subs_srv);
            let redirect_slot = Arc::clone(&redirect_tx_srv);

            tokio::spawn(async move {
                let mut buf = BytesMut::new();
                let mut tmp = [0u8; 4096];
                let mut sub_rx: Option<mpsc::UnboundedReceiver<Vec<u8>>> = None;
                let mut is_subscriber = false;

                loop {
                    tokio::select! {
                        read_res = sock.read(&mut tmp) => {
                            let Ok(n) = read_res else {
                                break;
                            };
                            if n == 0 {
                                break;
                            }
                            buf.put_slice(&tmp[..n]);
                            while let Ok(Some(frame)) = try_decode_frame(&mut buf) {
                                let parts = cmd_parts(frame);
                                commands.lock().push(parts.clone());
                                let op = parts[0].to_ascii_uppercase();
                                match op.as_str() {
                                    "HELLO" => {
                                        let _ = sock.write_all(b"-ERR unknown subcommand '3'\r\n").await;
                                    }
                                    "CLIENT" => {
                                        let sub = parts
                                            .get(1)
                                            .map(|s| s.to_ascii_uppercase())
                                            .unwrap_or_default();
                                        if sub == "ID" {
                                            let reply = format!(":{conn_id}\r\n");
                                            let _ = sock.write_all(reply.as_bytes()).await;
                                        } else if sub == "CAPA" {
                                            let _ = sock.write_all(b"-ERR unknown subcommand 'CAPA'\r\n").await;
                                        } else {
                                            let _ = sock.write_all(b"+OK\r\n").await;
                                        }
                                    }
                                    "SUBSCRIBE" => {
                                        let ch = parts.get(1).map(String::as_bytes).unwrap_or(b"");
                                        let ack = encode_array(&[
                                            encode_bulk(b"subscribe"),
                                            encode_bulk(ch),
                                            b":1\r\n".to_vec(),
                                        ]);
                                        let _ = sock.write_all(&ack).await;
                                        let _ = sock.flush().await;
                                        let (tx, rx) = mpsc::unbounded_channel();
                                        *redirect_slot.lock() = Some((conn_id, tx));
                                        sub_rx = Some(rx);
                                        if !is_subscriber {
                                            is_subscriber = true;
                                            active_subs.fetch_add(1, Ordering::SeqCst);
                                        }
                                    }
                                    "GET" => {
                                        let n = gets_conn.fetch_add(1, Ordering::SeqCst);
                                        let body = if n == 0 {
                                            encode_bulk(b"old")
                                        } else {
                                            encode_bulk(b"new")
                                        };
                                        let _ = sock.write_all(&body).await;
                                    }
                                    "PING" => {
                                        let _ = sock.write_all(b"+PONG\r\n").await;
                                    }
                                    _ => {
                                        let _ = sock.write_all(b"+OK\r\n").await;
                                    }
                                }
                            }
                        }
                        maybe_msg = async {
                            match sub_rx.as_mut() {
                                Some(rx) => rx.recv().await,
                                None => std::future::pending().await,
                            }
                        } => {
                            if let Some(frame) = maybe_msg {
                                if sock.write_all(&frame).await.is_err() || sock.flush().await.is_err() {
                                    break;
                                }
                            } else {
                                break;
                            }
                        }
                    }
                }
                if is_subscriber {
                    active_subs.fetch_sub(1, Ordering::SeqCst);
                }
            });
        }
    });

    let engine = RespEngine::new(Arc::new(make_cfg(addr.port())));
    assert_eq!(
        engine
            .get_bytes(b"app:x".to_vec())
            .await
            .unwrap()
            .as_deref(),
        Some(b"old".as_slice())
    );
    assert!(engine.is_caching_active());
    assert_eq!(gets.load(Ordering::SeqCst), 1);
    assert_eq!(active_subscribers.load(Ordering::SeqCst), 1);

    assert_eq!(
        engine
            .get_bytes(b"app:x".to_vec())
            .await
            .unwrap()
            .as_deref(),
        Some(b"old".as_slice())
    );
    assert_eq!(gets.load(Ordering::SeqCst), 1);
    assert_eq!(engine.tracking_stats().0, 1);

    let (redirect_id, sub_tx) = {
        let guard = redirect_tx.lock();
        let (id, tx) = guard.as_ref().expect("redirect subscriber connected");
        (*id, tx.clone())
    };
    let redirect_id_str = redirect_id.to_string();

    {
        let recorded = commands_seen.lock();
        assert!(
            recorded
                .iter()
                .any(|c| c.first().map(String::as_str) == Some("HELLO")
                    && c.get(1).map(String::as_str) == Some("3"))
        );
        assert!(recorded.iter().any(|c| c == &["CLIENT", "ID"]));
        assert!(
            recorded
                .iter()
                .any(|c| c == &["SUBSCRIBE", "__redis__:invalidate"])
        );
        assert!(recorded.iter().any(|c| {
            c == &[
                "CLIENT",
                "TRACKING",
                "ON",
                "REDIRECT",
                redirect_id_str.as_str(),
                "PREFIX",
                "app:",
                "BCAST",
                "NOLOOP",
            ]
        }));
    }

    let inv_msg = encode_array(&[
        encode_bulk(b"message"),
        encode_bulk(b"__redis__:invalidate"),
        encode_array(&[encode_bulk(b"app:x")]),
    ]);
    sub_tx.send(inv_msg).unwrap();

    for _ in 0..100 {
        if engine.tracking_stats().2 >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        engine.tracking_stats().2 >= 1,
        "expected RESP2 redirect invalidation to evict L1 cache"
    );

    assert_eq!(
        engine
            .get_bytes(b"app:x".to_vec())
            .await
            .unwrap()
            .as_deref(),
        Some(b"new".as_slice())
    );
    assert_eq!(gets.load(Ordering::SeqCst), 2);

    if test_reconnect {
        engine.reconnect(None).await.unwrap();
        let (reconnected_id, _) = {
            let guard = redirect_tx.lock();
            let (id, tx) = guard.as_ref().expect("reconnected redirect subscriber");
            (*id, tx.clone())
        };
        assert_ne!(reconnected_id, redirect_id);
        for _ in 0..100 {
            if active_subscribers.load(Ordering::SeqCst) == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(active_subscribers.load(Ordering::SeqCst), 1);
    }

    if use_close_sync {
        engine.close_sync();
    } else {
        engine.close().await;
    }
    for _ in 0..100 {
        if active_subscribers.load(Ordering::SeqCst) == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(active_subscribers.load(Ordering::SeqCst), 0);
    srv.abort();
}

/// Verify that `shared_pubsub_socket=true` rejects servers that fail `HELLO 3`.
pub async fn assert_shared_pubsub_socket_rejects_resp2_hello(make_cfg: impl Fn(u16) -> RespConfig) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let srv = tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut buf = BytesMut::new();
                while let Some(parts) = read_next_cmd(&mut sock, &mut buf).await {
                    if parts[0].eq_ignore_ascii_case("HELLO") {
                        let _ = sock.write_all(b"-ERR unknown subcommand '3'\r\n").await;
                    } else {
                        let _ = sock.write_all(b"+OK\r\n").await;
                    }
                }
            });
        }
    });

    let engine = RespEngine::new(Arc::new(make_cfg(addr.port())));
    let cmd_err = engine.ping().await.unwrap_err();
    assert_eq!(
        cmd_err.kind,
        RespErrorKind::Operational {
            is_transient: false
        }
    );

    let sub_listener = RespListenerCore::from_engine(Arc::clone(&engine));
    let sub_err = sub_listener
        .subscribe(&["events".to_string()])
        .await
        .unwrap_err();
    assert_eq!(
        sub_err.kind,
        RespErrorKind::Operational {
            is_transient: false
        }
    );

    engine.close().await;
    srv.abort();
}

/// Verify RESP3 shared-socket Pub/Sub interleaving with commands, pipelines, multiple listeners,
/// refcounted unsubscribes, and dedicated-mode fallback.
pub async fn assert_shared_pubsub_socket_interleaved(
    make_shared_cfg: impl Fn(u16) -> RespConfig,
    make_dedicated_cfg: impl Fn(u16) -> RespConfig,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accept_count = Arc::new(AtomicUsize::new(0));
    let commands_seen: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));

    let accept_srv = Arc::clone(&accept_count);
    let cmds_srv = Arc::clone(&commands_seen);

    let srv = tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let _ = sock.set_nodelay(true);
            accept_srv.fetch_add(1, Ordering::SeqCst);
            let cmds_conn = Arc::clone(&cmds_srv);
            tokio::spawn(async move {
                let mut buf = BytesMut::new();
                let mut store: HashMap<String, String> = HashMap::new();

                while let Some(parts) = read_next_cmd(&mut sock, &mut buf).await {
                    cmds_conn.lock().push(parts.clone());
                    let op = parts[0].to_ascii_uppercase();
                    match op.as_str() {
                        "HELLO" => {
                            let _ = sock.write_all(b"%1\r\n$5\r\nproto\r\n:3\r\n").await;
                        }
                        "PING" => {
                            let push = encode_push(&[
                                encode_bulk(b"message"),
                                encode_bulk(b"events"),
                                encode_bulk(b"before-pong"),
                            ]);
                            let _ = sock.write_all(&push).await;
                            let _ = sock.write_all(b"+PONG\r\n").await;
                        }
                        "SET" => {
                            if parts.len() >= 3 {
                                store.insert(parts[1].clone(), parts[2].clone());
                            }
                            let _ = sock.write_all(b"+OK\r\n").await;
                        }
                        "GET" => {
                            if let Some(val) = parts.get(1).and_then(|k| store.get(k)) {
                                let _ = sock.write_all(&encode_bulk(val.as_bytes())).await;
                            } else {
                                let _ = sock.write_all(b"_\r\n").await;
                            }
                        }
                        "PUBLISH" => {
                            let ch = parts.get(1).map(String::as_str).unwrap_or("");
                            let payload = parts.get(2).map(String::as_bytes).unwrap_or(b"");
                            let frame = if ch.starts_with("jobs.") {
                                encode_push(&[
                                    encode_bulk(b"pmessage"),
                                    encode_bulk(b"jobs.*"),
                                    encode_bulk(ch.as_bytes()),
                                    encode_bulk(payload),
                                ])
                            } else {
                                encode_push(&[
                                    encode_bulk(b"message"),
                                    encode_bulk(ch.as_bytes()),
                                    encode_bulk(payload),
                                ])
                            };
                            let _ = sock.write_all(&frame).await;
                            let _ = sock.write_all(b":1\r\n").await;
                        }
                        "SPUBLISH" => {
                            let ch = parts.get(1).map(String::as_bytes).unwrap_or(b"");
                            let payload = parts.get(2).map(String::as_bytes).unwrap_or(b"");
                            let smsg = encode_push(&[
                                encode_bulk(b"smessage"),
                                encode_bulk(ch),
                                encode_bulk(payload),
                            ]);
                            let _ = sock.write_all(&smsg).await;
                            let _ = sock.write_all(b":1\r\n").await;
                        }
                        "SUBSCRIBE" | "PSUBSCRIBE" | "SSUBSCRIBE" | "UNSUBSCRIBE"
                        | "PUNSUBSCRIBE" | "SUNSUBSCRIBE" => {
                            let kind = op.to_ascii_lowercase();
                            for item in parts.iter().skip(1) {
                                let ack = encode_push(&[
                                    encode_bulk(kind.as_bytes()),
                                    encode_bulk(item.as_bytes()),
                                    b":1\r\n".to_vec(),
                                ]);
                                let _ = sock.write_all(&ack).await;
                            }
                        }
                        _ => {
                            let _ = sock.write_all(b"+OK\r\n").await;
                        }
                    }
                    let _ = sock.flush().await;
                }
            });
        }
    });

    let engine = RespEngine::new(Arc::new(make_shared_cfg(addr.port())));
    engine.connect().await.unwrap();
    assert!(engine.has_active_connection());

    let l1 = RespListenerCore::from_engine(Arc::clone(&engine));
    let l2 = RespListenerCore::from_engine(Arc::clone(&engine));
    let cmd_listener = CommandDrivenListener::from_engine(
        Arc::clone(&engine),
        false,
        &tokio::runtime::Handle::current(),
    );

    l1.subscribe(&["events".to_string(), "shared".to_string()])
        .await
        .unwrap();
    l2.subscribe(&["alerts".to_string(), "shared".to_string()])
        .await
        .unwrap();
    l2.psubscribe(&["jobs.*".to_string()]).await.unwrap();
    l2.ssubscribe(&["shard:{1}".to_string()]).await.unwrap();
    let op_id = cmd_listener.submit_subscribe(vec!["cmd_ch".to_string()]);
    let cmd_listener_wait = Arc::new(cmd_listener);
    let cl_sub = Arc::clone(&cmd_listener_wait);
    tokio::task::spawn_blocking(move || cl_sub.wait_completion(op_id, Duration::from_secs(2)))
        .await
        .unwrap()
        .unwrap();

    assert!(engine.ping().await.unwrap());
    let m_ping = l1.next_message(Some(1000)).await.unwrap().unwrap();
    assert_eq!(m_ping.channel, "events");
    assert_eq!(m_ping.data.as_ref(), b"before-pong");

    let pipe_cmds = vec![
        QueuedCommand {
            args: vec![b"SET".to_vec(), b"k:shared".to_vec(), b"v1".to_vec()],
            keys: vec![b"k:shared".to_vec()],
            read_only: false,
            decoder: PipelineDecoder::BoolOk,
        },
        QueuedCommand {
            args: vec![b"GET".to_vec(), b"k:shared".to_vec()],
            keys: vec![b"k:shared".to_vec()],
            read_only: true,
            decoder: PipelineDecoder::BytesOrNone,
        },
    ];
    let pipe_res = engine
        .execute_pipeline_commands(pipe_cmds, false)
        .await
        .unwrap();
    assert_eq!(pipe_res[0].1.as_bool_ok(), Some(true));
    assert_eq!(pipe_res[1].1.as_bytes(), Some(b"v1".as_slice()));

    assert_eq!(engine.publish("shared", b"both".to_vec()).await.unwrap(), 1);
    assert_eq!(
        engine.publish("jobs.run", b"job-1".to_vec()).await.unwrap(),
        1
    );
    assert_eq!(
        engine
            .spublish("shard:{1}", b"sh-1".to_vec())
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        engine.publish("cmd_ch", b"cmd-1".to_vec()).await.unwrap(),
        1
    );

    let l1_shared = l1.next_message(Some(1000)).await.unwrap().unwrap();
    assert_eq!(l1_shared.channel, "shared");
    assert_eq!(l1_shared.data.as_ref(), b"both");
    assert!(l1.next_message(Some(30)).await.unwrap().is_none());

    let l2_shared = l2.next_message(Some(1000)).await.unwrap().unwrap();
    assert_eq!(l2_shared.channel, "shared");
    assert_eq!(l2_shared.data.as_ref(), b"both");

    let l2_pat = l2.next_message(Some(1000)).await.unwrap().unwrap();
    assert_eq!(l2_pat.msg_type, "pmessage");
    assert_eq!(l2_pat.pattern.as_deref(), Some("jobs.*"));
    assert_eq!(l2_pat.channel, "jobs.run");

    let l2_shard = l2.next_message(Some(1000)).await.unwrap().unwrap();
    assert_eq!(l2_shard.msg_type, "smessage");
    assert_eq!(l2_shard.channel, "shard:{1}");
    assert_eq!(l2_shard.data.as_ref(), b"sh-1");

    let cl_msg = Arc::clone(&cmd_listener_wait);
    let cmd_msg = tokio::task::spawn_blocking(move || cl_msg.next_message_blocking(Some(1000)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cmd_msg.0, "message");
    assert_eq!(cmd_msg.1, "cmd_ch");
    assert_eq!(cmd_msg.2.as_ref(), b"cmd-1");

    l1.unsubscribe(&["shared".to_string()]).await.unwrap();
    assert_eq!(
        engine.publish("shared", b"only-l2".to_vec()).await.unwrap(),
        1
    );
    assert!(l1.next_message(Some(30)).await.unwrap().is_none());
    let l2_only = l2.next_message(Some(1000)).await.unwrap().unwrap();
    assert_eq!(l2_only.data.as_ref(), b"only-l2");

    l2.unsubscribe(&["shared".to_string()]).await.unwrap();
    {
        let recorded = commands_seen.lock();
        assert!(
            recorded.iter().any(|c| c == &["UNSUBSCRIBE", "shared"]),
            "expected final UNSUBSCRIBE shared once refcount hit 0"
        );
    }

    assert_eq!(accept_count.load(Ordering::SeqCst), 1);

    l1.close().await;
    l2.close().await;
    cmd_listener_wait.close();
    assert!(engine.ping().await.unwrap());
    assert_eq!(accept_count.load(Ordering::SeqCst), 1);

    engine.close().await;
    assert!(!engine.has_active_connection());

    let ded_cfg = make_dedicated_cfg(addr.port());
    assert!(!ded_cfg.shared_pubsub_socket);
    let ded_engine = RespEngine::new(Arc::new(ded_cfg));
    assert!(ded_engine.ping().await.unwrap());
    let ded_listener = RespListenerCore::from_engine(Arc::clone(&ded_engine));
    ded_listener
        .subscribe(&["events".to_string()])
        .await
        .unwrap();
    assert!(accept_count.load(Ordering::SeqCst) >= 3);
    ded_listener.close().await;
    ded_engine.close().await;

    srv.abort();
}
