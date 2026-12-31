use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, oneshot};

use super::engine::*;
use super::idle_watcher::*;
use super::*;
use crate::TlsProfile;
use crate::cluster::{ClusterTopology, is_read_only_command};
use crate::codec::try_decode_frame;
use crate::config::{RedisBuildOptions, RedisTopologyMode, RespConfig};
use crate::error::{RespError, RespErrorKind};
use crate::hash_slot;
use crate::pubsub::RespListenerCore;

fn test_mux_config(port: u16, command_timeout_ms: u64) -> RespConfig {
    RespConfig::build_redis_with_options(
        &format!("redis://127.0.0.1:{port}/0"),
        None,
        None,
        "vertebra-test".to_string(),
        3,
        RedisTopologyMode::Standalone,
        None,
        Vec::new(),
        Vec::new(),
        5,
        false,
        Vec::new(),
        128,
        None,
        false,
        None,
        4,
        TlsProfile::Compatible,
        RedisBuildOptions {
            command_timeout_ms: Some(command_timeout_ms),
            shared_pubsub_socket: true,
            ..RedisBuildOptions::default()
        },
    )
    .unwrap()
}

async fn read_next_cmd(sock: &mut TcpStream, buf: &mut BytesMut) -> Option<Vec<String>> {
    loop {
        if let Ok(Some(frame)) = try_decode_frame(buf)
            && let Some(items) = frame.as_slice()
        {
            return Some(
                items
                    .iter()
                    .map(|v| {
                        v.as_str()
                            .map(std::borrow::Cow::into_owned)
                            .unwrap_or_default()
                    })
                    .collect(),
            );
        }
        let mut tmp = [0u8; 4096];
        let n = sock.read(&mut tmp).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&tmp[..n]);
    }
}

#[test]
fn tracking_cache_only_accepts_keys_covered_by_broadcast_prefixes() {
    let mut config = test_mux_config(6379, 1000);
    config.client_tracking_enabled = true;
    config.client_tracking_prefixes = vec![String::new(), "app:".to_owned()];
    let engine = RespEngine::new(Arc::new(config));
    assert!(engine.cache_for_key(b"app:key").is_some());
    assert!(engine.cache_for_key(b"other:key").is_none());
}

#[tokio::test]
async fn local_writes_evict_without_waiting_for_tracking_pushes() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut buf = BytesMut::new();
        while let Some(parts) = read_next_cmd(&mut socket, &mut buf).await {
            let reply: &[u8] = match parts[0].as_str() {
                "HELLO" => b"%1\r\n$5\r\nproto\r\n:3\r\n",
                "INCR" | "EVAL" | "UNLINK" => b":1\r\n",
                "EVALSHA" => b"-NOSCRIPT No matching script.\r\n",
                _ => b"+OK\r\n",
            };
            socket.write_all(reply).await.unwrap();
        }
    });
    let mut config = test_mux_config(port, 1000);
    config.shared_pubsub_socket = false;
    config.client_tracking_enabled = true;
    let engine = RespEngine::new(Arc::new(config));
    let cache = engine.tracking_cache.as_ref().unwrap();
    let seed = || cache.insert(Bytes::from_static(b"k"), Bytes::from_static(b"0"));
    seed();
    engine
        .single_key_int_arg_cmd("INCR", b"k".to_vec(), None, false)
        .await
        .unwrap();
    assert!(cache.is_empty());
    seed();
    engine
        .execute_raw_command(vec![b"SET".to_vec(), b"k".to_vec(), b"1".to_vec()])
        .await
        .unwrap();
    assert!(cache.is_empty());
    seed();
    engine
        .eval_with_fallback(b"return 1".to_vec(), vec![b"k".to_vec()], vec![])
        .await
        .unwrap();
    assert!(cache.is_empty());
    seed();
    engine
        .multi_key_int_cmd("UNLINK", vec![b"k".to_vec()], true)
        .await
        .unwrap();
    assert!(cache.is_empty());
    for args in [
        vec!["FLUSHDB"],
        vec!["MSET", "other", "1", "k", "2"],
        vec!["RENAME", "other", "k"],
    ] {
        seed();
        let command = args
            .into_iter()
            .map(|arg| arg.as_bytes().to_vec())
            .collect();
        engine
            .execute_raw_pipeline(vec![command], false)
            .await
            .unwrap();
        assert!(cache.is_empty());
    }
    assert!(engine.drain_invalidations().is_empty());
    engine.close().await;
    server.abort();
}

#[tokio::test]
async fn cluster_reply_requires_tracking_on_the_serving_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut buf = BytesMut::new();
        while let Some(parts) = read_next_cmd(&mut socket, &mut buf).await {
            let reply: &[u8] = match parts[0].as_str() {
                "HELLO" => b"%1\r\n$5\r\nproto\r\n:3\r\n",
                "CLIENT" if parts[1] == "TRACKING" => b"-ERR unknown command 'CLIENT'\r\n",
                "GET" => b"$1\r\nx\r\n",
                _ => b"+OK\r\n",
            };
            socket.write_all(reply).await.unwrap();
        }
    });
    let mut config = test_mux_config(port, 1000);
    config.shared_pubsub_socket = false;
    config.client_tracking_enabled = true;
    config.cluster_enabled = true;
    let engine = RespEngine::new(Arc::new(config));
    *engine.topology.write() = Arc::new(ClusterTopology::initial_seed_fallback(
        "127.0.0.1".into(),
        port,
    ));
    let _other_primary = engine.tracking_cache.as_ref().unwrap().session();
    engine.tracking_active.store(true, Ordering::Release);
    assert_eq!(
        engine.get_bytes(b"k".to_vec()).await.unwrap().as_deref(),
        Some(b"x".as_slice())
    );
    assert!(engine.cached_keys().is_empty());
    engine.close().await;
    server.abort();
}

#[tokio::test]
async fn aborted_idle_reader_releases_its_session_before_pool_checkout() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut buf = BytesMut::new();
        while let Some(parts) = read_next_cmd(&mut socket, &mut buf).await {
            let reply: &[u8] = match parts[0].as_str() {
                "HELLO" => b"%1\r\n$5\r\nproto\r\n:3\r\n",
                "GET" => b"$1\r\nx\r\n",
                _ => b"+OK\r\n",
            };
            socket.write_all(reply).await.unwrap();
        }
    });
    let mut config = test_mux_config(port, 1000);
    config.shared_pubsub_socket = false;
    config.client_tracking_enabled = true;
    let engine = RespEngine::new(Arc::new(config));
    engine.get_bytes(b"k".to_vec()).await.unwrap();
    assert_eq!(engine.cached_keys(), vec!["k"]);
    let entry = engine
        .pools
        .get_mut(&PoolRoute::Standalone)
        .and_then(|mut bucket| bucket.pop())
        .unwrap();
    assert!(matches!(entry, PooledConn::TrackingWatched(_)));
    let task = engine.idle_watcher.abort_handle().expect("watcher task");
    task.abort();
    tokio::time::timeout(Duration::from_secs(1), async {
        while !task.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(engine.cached_keys().is_empty());
    assert!(!engine.is_caching_active());
    assert!(entry.reclaim().is_none());
    engine.close().await;
    server.abort();
}

#[tokio::test]
async fn reclaim_preserves_partial_tracking_frame_during_checkout() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (start, send_partial) = oneshot::channel();
    const PARTIAL: &[u8] = b">2\r\n$10\r\ninval";
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut buf = BytesMut::new();
        while let Some(parts) = read_next_cmd(&mut socket, &mut buf).await {
            let reply: &[u8] = match parts[0].as_str() {
                "HELLO" => b"%1\r\n$5\r\nproto\r\n:3\r\n",
                "GET" => break,
                _ => b"+OK\r\n",
            };
            socket.write_all(reply).await.unwrap();
        }
        socket.write_all(b"$1\r\nx\r\n").await.unwrap();
        send_partial.await.unwrap();
        socket.write_all(PARTIAL).await.unwrap();
        let request = read_next_cmd(&mut socket, &mut buf).await.unwrap();
        assert_eq!(request, ["GET", "other"]);
        socket
            .write_all(b"idate\r\n*1\r\n$1\r\nk\r\n$1\r\ny\r\n")
            .await
            .unwrap();
        let _ = read_next_cmd(&mut socket, &mut buf).await;
    });
    let mut config = test_mux_config(port, 1000);
    config.shared_pubsub_socket = false;
    config.client_tracking_enabled = true;
    let engine = RespEngine::new(Arc::new(config));
    engine.get_bytes(b"k".to_vec()).await.unwrap();
    start.send(()).unwrap();
    {
        let pools = engine.pools.get(&PoolRoute::Standalone).unwrap();
        let PooledConn::TrackingWatched(watcher) = &pools[0] else {
            panic!("expected watcher")
        };
        tokio::time::timeout(Duration::from_secs(2), async {
            while watcher.buffered_bytes() != Some(PARTIAL.len()) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
    assert_eq!(engine.cached_keys(), vec!["k"]);
    assert_eq!(
        engine
            .get_bytes(b"other".to_vec())
            .await
            .unwrap()
            .as_deref(),
        Some(b"y".as_slice())
    );
    assert!(!engine.cached_keys().iter().any(|k| k == "k"));
    assert_eq!(engine.drain_invalidations(), vec!["k"]);
    engine.close().await;
    server.await.unwrap();
}

#[tokio::test]
async fn coalesced_push_prevents_immediate_stale_cache_hit() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut buf = BytesMut::new();
        let mut reads = 0;
        while let Some(parts) = read_next_cmd(&mut socket, &mut buf).await {
            let reply: &[u8] = match parts[0].as_str() {
                "HELLO" => b"%1\r\n$5\r\nproto\r\n:3\r\n",
                "GET" => {
                    reads += 1;
                    if reads == 1 {
                        b"$3\r\nold\r\n>2\r\n$10\r\ninvalidate\r\n*1\r\n$1\r\nk\r\n"
                    } else {
                        b"$3\r\nnew\r\n"
                    }
                }
                _ => b"+OK\r\n",
            };
            socket.write_all(reply).await.unwrap();
        }
    });
    let mut config = test_mux_config(port, 1000);
    config.shared_pubsub_socket = false;
    config.client_tracking_enabled = true;
    let engine = RespEngine::new(Arc::new(config));
    assert_eq!(
        engine.get_bytes(b"k".to_vec()).await.unwrap().as_deref(),
        Some(b"old".as_slice())
    );
    assert_eq!(
        engine.get_bytes(b"k".to_vec()).await.unwrap().as_deref(),
        Some(b"new".as_slice())
    );
    assert_eq!(engine.cached_keys(), vec!["k"]);
    engine.close().await;
    server.abort();
}

#[tokio::test]
async fn mux_write_cancellation_resets_connection_and_wakes_waiters() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accept_count = Arc::new(AtomicUsize::new(0));
    let slow_seen = Arc::new(Notify::new());
    let accept_srv = Arc::clone(&accept_count);
    let slow_srv = Arc::clone(&slow_seen);

    let srv = tokio::spawn(async move {
        let mut held_sockets: Vec<TcpStream> = Vec::new();
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let conn_idx = accept_srv.fetch_add(1, Ordering::SeqCst);
            if conn_idx == 0 {
                let mut buf = BytesMut::new();
                while let Some(parts) = read_next_cmd(&mut sock, &mut buf).await {
                    let op = parts[0].to_ascii_uppercase();
                    if op == "HELLO" {
                        let _ = sock.write_all(b"%1\r\n$5\r\nproto\r\n:3\r\n").await;
                        let _ = sock.flush().await;
                    } else if op == "GET" {
                        slow_srv.notify_one();
                        break;
                    }
                }
                held_sockets.push(sock);
            } else {
                tokio::spawn(async move {
                    let mut buf = BytesMut::new();
                    while let Some(parts) = read_next_cmd(&mut sock, &mut buf).await {
                        let op = parts[0].to_ascii_uppercase();
                        match op.as_str() {
                            "HELLO" => {
                                let _ = sock.write_all(b"%1\r\n$5\r\nproto\r\n:3\r\n").await;
                            }
                            "PING" => {
                                let _ = sock.write_all(b"+PONG\r\n").await;
                            }
                            "GET" => {
                                let _ = sock.write_all(b"$2\r\nok\r\n").await;
                            }
                            _ => {
                                let _ = sock.write_all(b"+OK\r\n").await;
                            }
                        }
                        let _ = sock.flush().await;
                    }
                });
            }
        }
    });

    let engine = RespEngine::new(Arc::new(test_mux_config(addr.port(), 5000)));
    let slow_notified = slow_seen.notified();
    tokio::pin!(slow_notified);
    slow_notified.as_mut().enable();

    let eng_waiter = Arc::clone(&engine);
    let waiter_task = tokio::spawn(async move { eng_waiter.get_bytes(b"slow".to_vec()).await });
    slow_notified.await;

    let big_payload = vec![b'x'; 16 * 1024 * 1024];
    let write_fut = engine.execute_command_routed(
        vec![b"SET".to_vec(), b"big".to_vec(), big_payload],
        &[],
        false,
    );
    let cancelled = tokio::time::timeout(Duration::from_millis(50), write_fut).await;
    assert!(
        cancelled.is_err(),
        "expected large write to suspend mid-write before timeout cancellation"
    );

    let waiter_res = tokio::time::timeout(Duration::from_millis(500), waiter_task)
        .await
        .expect("in-flight waiter must not be orphaned")
        .unwrap();
    assert!(
        matches!(
            waiter_res,
            Err(RespError {
                kind: RespErrorKind::ConnectionFailure,
                ..
            })
        ),
        "expected ConnectionFailure for aborted waiter, got {waiter_res:?}"
    );

    assert!(!engine.pubsub_mux().is_connected());
    assert!(engine.pubsub_mux().state.lock().pending_ops.is_empty());

    assert!(engine.ping().await.unwrap());
    assert_eq!(
        engine.get_bytes(b"k".to_vec()).await.unwrap().as_deref(),
        Some(b"ok".as_slice())
    );
    assert_eq!(accept_count.load(Ordering::SeqCst), 2);

    engine.close().await;
    srv.abort();
}

#[tokio::test]
async fn mux_subscribe_error_with_inflight_command_routes_to_subscriber() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accept_count = Arc::new(AtomicUsize::new(0));
    let phase_one_ready = Arc::new(Notify::new());
    let phase_two_ready = Arc::new(Notify::new());
    let accept_srv = Arc::clone(&accept_count);
    let p1_srv = Arc::clone(&phase_one_ready);
    let p2_srv = Arc::clone(&phase_two_ready);

    let srv = tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let _ = sock.set_nodelay(true);
            accept_srv.fetch_add(1, Ordering::SeqCst);
            let p1 = Arc::clone(&p1_srv);
            let p2 = Arc::clone(&p2_srv);
            tokio::spawn(async move {
                let mut buf = BytesMut::new();
                let mut held_order: Vec<String> = Vec::new();
                while let Some(parts) = read_next_cmd(&mut sock, &mut buf).await {
                    let op = parts[0].to_ascii_uppercase();
                    if op == "HELLO" {
                        let _ = sock.write_all(b"%1\r\n$5\r\nproto\r\n:3\r\n").await;
                        let _ = sock.flush().await;
                        continue;
                    }
                    if op == "PING" {
                        let _ = sock.write_all(b"+PONG\r\n").await;
                        let _ = sock.flush().await;
                        continue;
                    }
                    held_order.push(op);
                    if held_order.len() == 1 {
                        if held_order[0] == "SUBSCRIBE" {
                            p1.notify_one();
                        } else {
                            p2.notify_one();
                        }
                        continue;
                    }
                    for cmd_op in held_order.drain(..) {
                        if cmd_op == "SUBSCRIBE" {
                            let _ = sock
                                .write_all(b"-NOPERM no permission to subscribe\r\n")
                                .await;
                        } else if cmd_op == "GET" {
                            let _ = sock.write_all(b"$2\r\nok\r\n").await;
                        }
                    }
                    let _ = sock.flush().await;
                }
            });
        }
    });

    let engine = RespEngine::new(Arc::new(test_mux_config(addr.port(), 2000)));
    assert!(engine.ping().await.unwrap());
    let l1 = RespListenerCore::from_engine(Arc::clone(&engine));

    let p1_wait = phase_one_ready.notified();
    tokio::pin!(p1_wait);
    p1_wait.as_mut().enable();
    let l1_sub = Arc::clone(&l1);
    let sub_task = tokio::spawn(async move { l1_sub.subscribe(&["restricted".to_string()]).await });
    p1_wait.await;
    let get_res = engine.get_bytes(b"k1".to_vec()).await.unwrap();
    let sub_res = sub_task.await.unwrap().unwrap_err();
    assert_eq!(get_res.as_deref(), Some(b"ok".as_slice()));
    assert!(sub_res.message.contains("NOPERM"), "{}", sub_res.message);

    let p2_wait = phase_two_ready.notified();
    tokio::pin!(p2_wait);
    p2_wait.as_mut().enable();
    let eng_get = Arc::clone(&engine);
    let get_task = tokio::spawn(async move { eng_get.get_bytes(b"k2".to_vec()).await });
    p2_wait.await;
    let sub_res2 = l1.subscribe(&["restricted".to_string()]).await.unwrap_err();
    let get_res2 = get_task.await.unwrap().unwrap();
    assert_eq!(get_res2.as_deref(), Some(b"ok".as_slice()));
    assert!(sub_res2.message.contains("NOPERM"), "{}", sub_res2.message);

    assert_eq!(accept_count.load(Ordering::SeqCst), 1);
    assert!(engine.pubsub_mux().state.lock().pending_ops.is_empty());

    l1.close().await;
    engine.close().await;
    srv.abort();
}

#[tokio::test]
async fn mux_subscribe_ack_timeout_and_cancel_clean_pending_op_and_reset() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accept_count = Arc::new(AtomicUsize::new(0));
    let sub_seen = Arc::new(Notify::new());
    let accept_srv = Arc::clone(&accept_count);
    let sub_srv = Arc::clone(&sub_seen);

    let srv = tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let conn_idx = accept_srv.fetch_add(1, Ordering::SeqCst);
            if conn_idx < 2 {
                let sub_notify = Arc::clone(&sub_srv);
                tokio::spawn(async move {
                    let mut buf = BytesMut::new();
                    while let Some(parts) = read_next_cmd(&mut sock, &mut buf).await {
                        let op = parts[0].to_ascii_uppercase();
                        if op == "HELLO" {
                            let _ = sock.write_all(b"%1\r\n$5\r\nproto\r\n:3\r\n").await;
                            let _ = sock.flush().await;
                        } else if op == "SUBSCRIBE" {
                            if conn_idx == 1 {
                                sub_notify.notify_one();
                            }
                            std::future::pending::<()>().await;
                            break;
                        }
                    }
                });
            } else {
                tokio::spawn(async move {
                    let mut buf = BytesMut::new();
                    while let Some(parts) = read_next_cmd(&mut sock, &mut buf).await {
                        let op = parts[0].to_ascii_uppercase();
                        if op == "HELLO" {
                            let _ = sock.write_all(b"%1\r\n$5\r\nproto\r\n:3\r\n").await;
                        } else if op == "PING" {
                            let _ = sock.write_all(b"+PONG\r\n").await;
                        }
                        let _ = sock.flush().await;
                    }
                });
            }
        }
    });

    let engine = RespEngine::new(Arc::new(test_mux_config(addr.port(), 60)));
    let l1 = RespListenerCore::from_engine(Arc::clone(&engine));
    let err = l1.subscribe(&["hang1".to_string()]).await.unwrap_err();
    assert!(
        err.message.contains("Timed out waiting for subscription"),
        "{}",
        err.message
    );
    assert!(engine.pubsub_mux().state.lock().pending_ops.is_empty());
    assert!(engine.pubsub_mux().state.lock().subscriptions.is_empty());
    assert!(!engine.pubsub_mux().is_connected());

    let l2 = RespListenerCore::from_engine(Arc::clone(&engine));
    let sub_wait = sub_seen.notified();
    tokio::pin!(sub_wait);
    sub_wait.as_mut().enable();
    let l2_sub = Arc::clone(&l2);
    let cancel_handle = tokio::spawn(async move { l2_sub.subscribe(&["hang2".to_string()]).await });
    sub_wait.await;
    cancel_handle.abort();
    let _ = cancel_handle.await;

    assert!(engine.pubsub_mux().state.lock().pending_ops.is_empty());
    assert!(engine.pubsub_mux().state.lock().subscriptions.is_empty());
    assert!(!engine.pubsub_mux().is_connected());

    assert!(engine.ping().await.unwrap());
    assert_eq!(accept_count.load(Ordering::SeqCst), 3);

    l1.close().await;
    l2.close().await;
    engine.close().await;
    srv.abort();
}

#[tokio::test]
async fn mux_reset_connection_wakes_active_listener_next_message() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let srv = tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let _ = sock.set_nodelay(true);
            tokio::spawn(async move {
                let mut buf = BytesMut::new();
                while let Some(parts) = read_next_cmd(&mut sock, &mut buf).await {
                    let op = parts[0].to_ascii_uppercase();
                    if op == "HELLO" {
                        let _ = sock.write_all(b"%1\r\n$5\r\nproto\r\n:3\r\n").await;
                    } else if op == "PING" {
                        let _ = sock.write_all(b"+PONG\r\n").await;
                    } else if op == "SUBSCRIBE" {
                        for ch in parts.iter().skip(1) {
                            let ack = format!(
                                ">3\r\n$9\r\nsubscribe\r\n${}\r\n{}\r\n:1\r\n",
                                ch.len(),
                                ch
                            );
                            let _ = sock.write_all(ack.as_bytes()).await;
                        }
                    }
                    let _ = sock.flush().await;
                }
            });
        }
    });

    let engine = RespEngine::new(Arc::new(test_mux_config(addr.port(), 2000)));
    let l1 = RespListenerCore::from_engine(Arc::clone(&engine));
    l1.subscribe(&["events".to_string()]).await.unwrap();

    let l1_wait = Arc::clone(&l1);
    let next_task = tokio::spawn(async move { l1_wait.next_message(None).await });
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;

    engine.pubsub_mux().reset_connection().await;

    let msg = tokio::time::timeout(Duration::from_millis(500), next_task)
        .await
        .expect("next_message(None) must wake up on reset_connection")
        .unwrap()
        .unwrap();
    assert!(msg.is_none());
    assert!(l1.is_closed());
    assert!(engine.pubsub_mux().state.lock().subscriptions.is_empty());

    assert!(engine.ping().await.unwrap());

    l1.close().await;
    engine.close().await;
    srv.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mux_listener_close_and_cancel_do_not_reset_shared_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accept_count = Arc::new(AtomicUsize::new(0));
    let unsub_seen = Arc::new(Notify::new());
    let release_unsub = Arc::new(Notify::new());
    let accept_srv = Arc::clone(&accept_count);
    let unsub_srv = Arc::clone(&unsub_seen);
    let release_srv = Arc::clone(&release_unsub);

    let srv = tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let _ = sock.set_nodelay(true);
            accept_srv.fetch_add(1, Ordering::SeqCst);
            let unsub_notify = Arc::clone(&unsub_srv);
            let release_wait = Arc::clone(&release_srv);
            tokio::spawn(async move {
                let mut buf = BytesMut::new();
                while let Some(parts) = read_next_cmd(&mut sock, &mut buf).await {
                    let op = parts[0].to_ascii_uppercase();
                    if op == "HELLO" {
                        let _ = sock.write_all(b"%1\r\n$5\r\nproto\r\n:3\r\n").await;
                    } else if op == "PING" {
                        let _ = sock.write_all(b"+PONG\r\n").await;
                    } else if op == "SUBSCRIBE" {
                        for ch in parts.iter().skip(1) {
                            let ack = format!(
                                ">3\r\n$9\r\nsubscribe\r\n${}\r\n{}\r\n:1\r\n",
                                ch.len(),
                                ch
                            );
                            let _ = sock.write_all(ack.as_bytes()).await;
                        }
                    } else if op == "UNSUBSCRIBE" {
                        unsub_notify.notify_one();
                        release_wait.notified().await;
                        for ch in parts.iter().skip(1) {
                            let ack = format!(
                                ">3\r\n$11\r\nunsubscribe\r\n${}\r\n{}\r\n:0\r\n",
                                ch.len(),
                                ch
                            );
                            let _ = sock.write_all(ack.as_bytes()).await;
                        }
                    }
                    let _ = sock.flush().await;
                }
            });
        }
    });

    let engine = RespEngine::new(Arc::new(test_mux_config(addr.port(), 2000)));
    assert!(engine.ping().await.unwrap());

    let handle = tokio::runtime::Handle::current();
    let cmd_listener =
        crate::pubsub::CommandDrivenListener::from_engine(Arc::clone(&engine), false, &handle);
    let op_id = cmd_listener.submit_subscribe(vec!["updates".to_string()]);
    tokio::task::spawn_blocking(move || {
        cmd_listener
            .wait_completion(op_id, Duration::from_secs(2))
            .unwrap();
        cmd_listener.close();
    })
    .await
    .unwrap();

    tokio::time::timeout(Duration::from_secs(1), unsub_seen.notified())
        .await
        .expect("command listener close must send UNSUBSCRIBE");
    assert!(engine.pubsub_mux().is_connected());
    release_unsub.notify_one();
    assert!(engine.ping().await.unwrap());
    assert_eq!(accept_count.load(Ordering::SeqCst), 1);

    let core_listener = RespListenerCore::from_engine(Arc::clone(&engine));
    core_listener
        .subscribe(&["updates2".to_string()])
        .await
        .unwrap();
    let core_close = Arc::clone(&core_listener);
    let close_task = tokio::spawn(async move {
        core_close.close().await;
    });
    tokio::time::timeout(Duration::from_secs(1), unsub_seen.notified())
        .await
        .expect("core listener close must send UNSUBSCRIBE");
    close_task.abort();
    let _ = close_task.await;

    assert!(engine.pubsub_mux().is_connected());
    release_unsub.notify_one();
    assert!(engine.ping().await.unwrap());
    assert_eq!(accept_count.load(Ordering::SeqCst), 1);

    engine.close().await;
    srv.abort();
}

#[tokio::test]
async fn cluster_topology_arc_pointer_stability_and_moved_swap() {
    let mut cfg = test_mux_config(6379, 2000);
    cfg.shared_pubsub_socket = false;
    cfg.cluster_enabled = true;
    let engine = RespEngine::new(Arc::new(cfg));

    let mut initial = ClusterTopology::initial_seed_fallback("127.0.0.1".to_string(), 7000);
    initial.update_moved_slot(10, "127.0.0.1", 7000);
    *engine.topology.write() = Arc::new(initial);

    let t1 = engine.ensure_cluster_topology().await.unwrap();
    let t2 = engine.ensure_cluster_topology().await.unwrap();
    assert!(
        Arc::ptr_eq(&t1, &t2),
        "repeated ensure_cluster_topology must share the same Arc handle"
    );
    assert_eq!(
        t1.route_for_slot(10, false, false).map(|(ep, _)| ep.port),
        Some(7000)
    );

    {
        let mut guard = engine.topology.write();
        Arc::make_mut(&mut *guard).update_moved_slot(10, "127.0.0.1", 7001);
    }

    let t3 = engine.ensure_cluster_topology().await.unwrap();
    assert!(
        !Arc::ptr_eq(&t1, &t3),
        "MOVED update while readers hold old Arc must swap to a new Arc"
    );
    assert_eq!(
        t1.route_for_slot(10, false, false).map(|(ep, _)| ep.port),
        Some(7000)
    );
    assert_eq!(
        t3.route_for_slot(10, false, false).map(|(ep, _)| ep.port),
        Some(7001)
    );
}

#[tokio::test]
async fn l1_cache_hit_skips_pool_lock_and_push_or_disconnect_invalidates() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let send_null_inv = Arc::new(Notify::new());
    let drop_conn = Arc::new(Notify::new());
    let send_null_srv = Arc::clone(&send_null_inv);
    let drop_srv = Arc::clone(&drop_conn);

    let srv = tokio::spawn(async move {
        let mut conn_num = 0usize;
        while let Ok((mut sock, _)) = listener.accept().await {
            let _ = sock.set_nodelay(true);
            let idx = conn_num;
            conn_num += 1;
            let send_null = Arc::clone(&send_null_srv);
            let drop_notify = Arc::clone(&drop_srv);
            tokio::spawn(async move {
                let mut buf = BytesMut::new();
                let mut k1_served = 0usize;
                while let Some(parts) = read_next_cmd(&mut sock, &mut buf).await {
                    let op = parts[0].to_ascii_uppercase();
                    if op == "HELLO" {
                        let _ = sock.write_all(b"%1\r\n$5\r\nproto\r\n:3\r\n").await;
                    } else if op == "CLIENT" {
                        let _ = sock.write_all(b"+OK\r\n").await;
                    } else if op == "GET" {
                        let key = parts.get(1).map(String::as_str).unwrap_or("");
                        let reply = if idx == 0 {
                            format!("${}\r\nv1_{key}\r\n", key.len() + 3)
                        } else {
                            format!("${}\r\nv2_{key}\r\n", key.len() + 3)
                        };
                        let _ = sock.write_all(reply.as_bytes()).await;
                        let _ = sock.flush().await;
                        if idx == 0 && key == "k2" {
                            send_null.notified().await;
                            let _ = sock.write_all(b">2\r\n$10\r\ninvalidate\r\n_\r\n").await;
                            let _ = sock.flush().await;
                        } else if idx == 0 && key == "k1" {
                            k1_served += 1;
                            if k1_served == 2 {
                                drop_notify.notified().await;
                                return;
                            }
                        }
                        continue;
                    }
                    let _ = sock.flush().await;
                }
            });
        }
    });

    let mut cfg = test_mux_config(addr.port(), 2000);
    cfg.shared_pubsub_socket = false;
    cfg.client_tracking_enabled = true;
    cfg.pool_max_size = 1;
    let engine = RespEngine::new(Arc::new(cfg));

    assert_eq!(
        engine.get_bytes(b"k1".to_vec()).await.unwrap().as_deref(),
        Some(b"v1_k1".as_slice())
    );

    {
        let _hold_pools = engine.pools.get_mut(&PoolRoute::Standalone);
        let hit =
            tokio::time::timeout(Duration::from_millis(200), engine.get_bytes(b"k1".to_vec()))
                .await
                .expect("L1 cache hit must not acquire pools lock")
                .unwrap();
        assert_eq!(hit.as_deref(), Some(b"v1_k1".as_slice()));
    }

    assert_eq!(
        engine.get_bytes(b"k2".to_vec()).await.unwrap().as_deref(),
        Some(b"v1_k2".as_slice())
    );
    send_null_inv.notify_one();
    tokio::time::timeout(Duration::from_secs(2), async {
        while !engine.cached_keys().is_empty() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("null invalidate push must flush all L1 entries");

    assert_eq!(
        engine.get_bytes(b"k1".to_vec()).await.unwrap().as_deref(),
        Some(b"v1_k1".as_slice())
    );
    drop_conn.notify_one();
    tokio::time::timeout(Duration::from_secs(2), async {
        while !engine.cached_keys().is_empty() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("tracked connection disconnect must clear stale L1 entries");
    assert_eq!(
        engine.get_bytes(b"k1".to_vec()).await.unwrap().as_deref(),
        Some(b"v2_k1".as_slice())
    );

    engine.close().await;
    srv.abort();
}

#[tokio::test]
async fn handshake_push_is_suppressed_without_wiping_sibling_invalidations() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut buf = BytesMut::new();
        while let Some(parts) = read_next_cmd(&mut socket, &mut buf).await {
            let reply: &[u8] = match parts[0].as_str() {
                "HELLO" => b"%1\r\n$5\r\nproto\r\n:3\r\n",
                "CLIENT" => b">2\r\n$10\r\ninvalidate\r\n*1\r\n$4\r\nwire\r\n+OK\r\n",
                _ => b"+PONG\r\n",
            };
            socket.write_all(reply).await.unwrap();
        }
    });

    let mut config = test_mux_config(port, 1000);
    config.shared_pubsub_socket = false;
    config.client_tracking_enabled = true;
    config.enable_capa_redirect = true;
    let engine = RespEngine::new(Arc::new(config));
    let cache = engine.tracking_cache.as_ref().unwrap();
    cache.invalidate_key(Some(b"sibling"));
    cache.insert(Bytes::from_static(b"wire"), Bytes::from_static(b"old"));
    cache.insert(Bytes::from_static(b"keep"), Bytes::from_static(b"v"));

    assert!(engine.ping().await.unwrap());
    assert_eq!(engine.cached_keys(), vec!["keep"]);
    assert_eq!(engine.drain_invalidations(), vec!["sibling"]);

    engine
        .execute_raw_command(vec![
            b"CLIENT".to_vec(),
            b"TRACKING".to_vec(),
            b"ON".to_vec(),
        ])
        .await
        .unwrap();
    assert_eq!(engine.drain_invalidations(), vec!["wire"]);
    assert!(engine.cached_keys().is_empty());

    engine.close().await;
    server.abort();
}

#[tokio::test]
async fn non_mutating_raw_and_pipeline_commands_preserve_l1() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut buf = BytesMut::new();
        let mut pings = 0usize;
        while let Some(parts) = read_next_cmd(&mut socket, &mut buf).await {
            let reply: &[u8] = match parts[0].as_str() {
                "HELLO" => b"%1\r\n$5\r\nproto\r\n:3\r\n",
                "PING" => {
                    pings += 1;
                    if pings == 1 {
                        b">2\r\n$10\r\ninvalidate\r\n*1\r\n$6\r\nuser:1\r\n+PONG\r\n"
                    } else {
                        b"+PONG\r\n"
                    }
                }
                "PUBLISH" | "SPUBLISH" | "DBSIZE" => b":1\r\n",
                "SCAN" => b"*2\r\n$1\r\n0\r\n*0\r\n",
                _ => b"+OK\r\n",
            };
            socket.write_all(reply).await.unwrap();
        }
    });

    let mut config = test_mux_config(port, 1000);
    config.shared_pubsub_socket = false;
    config.client_tracking_enabled = true;
    let engine = RespEngine::new(Arc::new(config));
    engine
        .set_bytes(b"user:1".to_vec(), b"v1".to_vec(), None, None, false, false)
        .await
        .unwrap();
    engine
        .set_bytes(b"user:3".to_vec(), b"v3".to_vec(), None, None, false, false)
        .await
        .unwrap();

    engine
        .execute_raw_command(vec![b"PING".to_vec()])
        .await
        .unwrap();
    assert_eq!(engine.cached_keys(), vec!["user:3"]);
    assert_eq!(engine.drain_invalidations(), vec!["user:1"]);

    let to_cmd =
        |parts: &[&str]| -> Vec<Vec<u8>> { parts.iter().map(|p| p.as_bytes().to_vec()).collect() };
    for parts in [
        &["ECHO", "hi"][..],
        &["INFO"],
        &["DBSIZE"],
        &["SCAN", "0"],
        &["TIME"],
        &["PUBLISH", "ch", "msg"],
        &["SPUBLISH", "sch", "msg"],
        &["CLIENT", "ID"],
    ] {
        engine.execute_raw_command(to_cmd(parts)).await.unwrap();
        assert_eq!(engine.cached_keys(), vec!["user:3"], "after {parts:?}");
    }

    engine
        .execute_raw_pipeline(
            vec![
                to_cmd(&["PING"]),
                to_cmd(&["PUBLISH", "ch", "msg"]),
                to_cmd(&["SPUBLISH", "sch", "msg"]),
                to_cmd(&["CLIENT", "GETNAME"]),
            ],
            false,
        )
        .await
        .unwrap();
    assert_eq!(engine.cached_keys(), vec!["user:3"]);
    assert!(engine.drain_invalidations().is_empty());

    for parts in [
        &["SELECT", "1"][..],
        &["SWAPDB", "0", "1"],
        &["FLUSHALL"],
        &["FLUSHDB"],
    ] {
        engine
            .tracking_cache
            .as_ref()
            .unwrap()
            .insert(Bytes::from_static(b"user:3"), Bytes::from_static(b"v3"));
        engine.execute_raw_command(to_cmd(parts)).await.unwrap();
        assert!(engine.cached_keys().is_empty(), "after {parts:?}");
        assert!(engine.drain_invalidations().is_empty());
    }

    assert!(!is_read_only_command(b"PUBLISH"));
    assert!(!is_read_only_command(b"SPUBLISH"));

    engine.close().await;
    server.abort();
}

#[tokio::test]
async fn writes_evict_l1_silently_on_error_and_partial_cluster_failure() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut buf = BytesMut::new();
        while let Some(parts) = read_next_cmd(&mut socket, &mut buf).await {
            let reply: &[u8] = match parts[0].as_str() {
                "HELLO" => b"%1\r\n$5\r\nproto\r\n:3\r\n",
                "CLIENT" | "PING" => b"+OK\r\n",
                "EVALSHA" => b"-NOSCRIPT No matching script.\r\n",
                _ => b"-ERR simulated failure\r\n",
            };
            socket.write_all(reply).await.unwrap();
        }
    });

    let mut config = test_mux_config(port, 1000);
    config.shared_pubsub_socket = false;
    config.client_tracking_enabled = true;
    let engine = RespEngine::new(Arc::new(config));
    assert!(engine.ping().await.unwrap());
    let cache = engine.tracking_cache.as_ref().unwrap();
    let seed = || {
        cache.insert(Bytes::from_static(b"k"), Bytes::from_static(b"1"));
        cache.insert(Bytes::from_static(b"other"), Bytes::from_static(b"2"));
    };

    seed();
    assert!(
        engine
            .evalsha_with_optional_fallback("deadbeef".into(), vec![b"k".to_vec()], vec![], None)
            .await
            .is_err()
    );
    assert_eq!(cache.len(), 2, "NOSCRIPT without fallback must not evict");

    assert!(
        engine
            .eval_with_fallback(b"return 1".to_vec(), vec![b"k".to_vec()], vec![])
            .await
            .is_err()
    );
    assert!(cache.is_empty());

    seed();
    assert!(
        engine
            .execute_raw_command(vec![b"SET".to_vec(), b"k".to_vec(), b"9".to_vec()])
            .await
            .is_err()
    );
    assert_eq!(engine.cached_keys(), vec!["other"]);

    seed();
    assert!(
        engine
            .execute_raw_command(vec![b"MSET".to_vec(), b"k".to_vec(), b"9".to_vec()])
            .await
            .is_err()
    );
    assert!(cache.is_empty());

    seed();
    assert!(engine.flushdb(false).await.is_err());
    assert!(cache.is_empty());
    assert!(engine.drain_invalidations().is_empty());
    engine.close().await;
    server.abort();

    let shard1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let shard2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port1 = shard1.local_addr().unwrap().port();
    let port2 = shard2.local_addr().unwrap().port();
    let s1_task = tokio::spawn(async move {
        while let Ok((mut socket, _)) = shard1.accept().await {
            let mut buf = BytesMut::new();
            while let Some(parts) = read_next_cmd(&mut socket, &mut buf).await {
                let reply: &[u8] = match parts[0].as_str() {
                    "HELLO" => b"%1\r\n$5\r\nproto\r\n:3\r\n",
                    _ => b"+OK\r\n",
                };
                let _ = socket.write_all(reply).await;
            }
        }
    });
    let s2_task = tokio::spawn(async move {
        while let Ok((mut socket, _)) = shard2.accept().await {
            let mut buf = BytesMut::new();
            while let Some(parts) = read_next_cmd(&mut socket, &mut buf).await {
                let reply: &[u8] = match parts[0].as_str() {
                    "HELLO" => b"%1\r\n$5\r\nproto\r\n:3\r\n",
                    "CLIENT" => b"+OK\r\n",
                    "FLUSHDB" => b"-ERR flush failed\r\n",
                    "SET" => b"-MOVED 100 127.0.0.1:1\r\n",
                    _ => b"+OK\r\n",
                };
                let _ = socket.write_all(reply).await;
            }
        }
    });

    let k1 = b"k1".to_vec();
    let k2 = (0..64)
        .map(|i| format!("s{i}").into_bytes())
        .find(|candidate| hash_slot(candidate) != hash_slot(&k1))
        .unwrap();
    let mut c_cfg = test_mux_config(port1, 1000);
    c_cfg.shared_pubsub_socket = false;
    c_cfg.client_tracking_enabled = true;
    c_cfg.cluster_enabled = true;
    c_cfg.max_redirections = 0;
    let cluster = RespEngine::new(Arc::new(c_cfg));
    let mut topo = ClusterTopology::initial_seed_fallback("127.0.0.1".into(), port1);
    topo.update_moved_slot(hash_slot(&k1), "127.0.0.1", port1);
    topo.update_moved_slot(hash_slot(&k2), "127.0.0.1", port2);
    *cluster.topology.write() = Arc::new(topo);
    let c_cache = cluster.tracking_cache.as_ref().unwrap();

    c_cache.insert(Bytes::copy_from_slice(&k1), Bytes::from_static(b"old"));
    assert!(cluster.flushdb(false).await.is_err());
    assert!(c_cache.is_empty());

    c_cache.insert(Bytes::copy_from_slice(&k1), Bytes::from_static(b"old"));
    c_cache.insert(Bytes::copy_from_slice(&k2), Bytes::from_static(b"old"));
    assert!(
        cluster
            .execute_raw_pipeline(
                vec![
                    vec![b"SET".to_vec(), k1, b"new".to_vec()],
                    vec![b"SET".to_vec(), k2, b"new".to_vec()],
                ],
                false,
            )
            .await
            .is_err()
    );
    assert!(c_cache.is_empty());
    assert!(cluster.drain_invalidations().is_empty());

    cluster.close().await;
    s1_task.abort();
    s2_task.abort();
}

#[tokio::test]
async fn standalone_reply_requires_tracking_on_the_serving_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut buf = BytesMut::new();
        while let Some(parts) = read_next_cmd(&mut socket, &mut buf).await {
            let reply: &[u8] = match parts[0].as_str() {
                "HELLO" => b"%1\r\n$5\r\nproto\r\n:3\r\n",
                "CLIENT" if parts.get(1).map(String::as_str) == Some("TRACKING") => {
                    b"-ERR unknown command 'CLIENT'\r\n"
                }
                "GET" => b"$1\r\nx\r\n",
                _ => b"+OK\r\n",
            };
            socket.write_all(reply).await.unwrap();
        }
    });

    let mut config = test_mux_config(port, 1000);
    config.shared_pubsub_socket = false;
    config.client_tracking_enabled = true;
    let engine = RespEngine::new(Arc::new(config));
    let _other_session = engine.tracking_cache.as_ref().unwrap().session();
    engine.tracking_active.store(true, Ordering::Release);

    assert_eq!(
        engine.get_bytes(b"k".to_vec()).await.unwrap().as_deref(),
        Some(b"x".as_slice())
    );
    assert!(
        engine
            .set_bytes(b"k".to_vec(), b"y".to_vec(), None, None, false, false)
            .await
            .unwrap()
    );
    assert!(engine.cached_keys().is_empty());

    engine.close().await;
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mux_coalesced_push_prevents_immediate_stale_cache_hit() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut buf = BytesMut::new();
        let mut reads = 0usize;
        while let Some(parts) = read_next_cmd(&mut socket, &mut buf).await {
            let reply: &[u8] = match parts[0].as_str() {
                "HELLO" => b"%1\r\n$5\r\nproto\r\n:3\r\n",
                "GET" => {
                    reads += 1;
                    if reads == 1 {
                        b"$3\r\nold\r\n>2\r\n$10\r\ninvalidate\r\n*1\r\n$1\r\nk\r\n"
                    } else {
                        b"$3\r\nnew\r\n"
                    }
                }
                _ => b"+OK\r\n",
            };
            socket.write_all(reply).await.unwrap();
        }
    });

    let mut config = test_mux_config(port, 1000);
    config.shared_pubsub_socket = true;
    config.client_tracking_enabled = true;
    let engine = RespEngine::new(Arc::new(config));
    assert_eq!(
        engine.get_bytes(b"k".to_vec()).await.unwrap().as_deref(),
        Some(b"old".as_slice())
    );
    assert_eq!(
        engine.get_bytes(b"k".to_vec()).await.unwrap().as_deref(),
        Some(b"new".as_slice())
    );
    assert_eq!(engine.cached_keys(), vec!["k"]);

    engine.close().await;
    server.abort();
}

#[tokio::test]
async fn persistent_idle_watcher_reuses_task_and_drops_session_synchronously() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let send_push = Arc::new(Notify::new());
    let send_push_srv = Arc::clone(&send_push);
    let server = tokio::spawn(async move {
        let mut conn_idx = 0usize;
        while let Ok((mut socket, _)) = listener.accept().await {
            let _ = socket.set_nodelay(true);
            let idx = conn_idx;
            conn_idx += 1;
            let push_notify = Arc::clone(&send_push_srv);
            tokio::spawn(async move {
                let mut buf = BytesMut::new();
                let mut pings = 0usize;
                while let Some(parts) = read_next_cmd(&mut socket, &mut buf).await {
                    match parts[0].as_str() {
                        "HELLO" => {
                            let _ = socket.write_all(b"%1\r\n$5\r\nproto\r\n:3\r\n").await;
                        }
                        "GET" => {
                            let _ = socket.write_all(b"$1\r\nv\r\n").await;
                        }
                        "PING" => {
                            pings += 1;
                            let _ = socket.write_all(b"+PONG\r\n").await;
                            if idx == 0 && pings == 3 {
                                push_notify.notified().await;
                                let _ = socket
                                    .write_all(b">2\r\n$10\r\ninvalidate\r\n*1\r\n$1\r\nk\r\n")
                                    .await;
                            }
                        }
                        _ => {
                            let _ = socket.write_all(b"+OK\r\n").await;
                        }
                    }
                }
            });
        }
    });

    let mut config = test_mux_config(port, 1000);
    config.shared_pubsub_socket = false;
    config.client_tracking_enabled = true;
    config.pool_max_size = 1;
    let engine = RespEngine::new(Arc::new(config));

    assert_eq!(
        engine.get_bytes(b"k".to_vec()).await.unwrap().as_deref(),
        Some(b"v".as_slice())
    );
    let first_handle = engine.idle_watcher.abort_handle().expect("watcher spawned");
    tokio::time::timeout(Duration::from_secs(1), async {
        while !engine.idle_watcher.has_registered_waker() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    for _ in 0..3 {
        assert!(engine.ping().await.unwrap());
    }
    assert_eq!(engine.idle_watcher.spawn_count(), 1);
    assert_eq!(
        engine.idle_watcher.abort_handle().unwrap().id(),
        first_handle.id()
    );

    // Verify direct waker registration during park delivers pushes after reuse.
    send_push.notify_one();
    tokio::time::timeout(Duration::from_secs(2), async {
        while !engine.cached_keys().is_empty() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("persistent watcher must apply push after repeated checkins");

    assert_eq!(
        engine.get_bytes(b"k".to_vec()).await.unwrap().as_deref(),
        Some(b"v".as_slice())
    );
    assert!(engine.is_caching_active());
    engine.pools.remove(&PoolRoute::Standalone);
    // No yield: IdleWatcher::drop must release TrackingSession synchronously.
    assert!(!engine.is_caching_active());
    assert!(engine.cached_keys().is_empty());
    assert!(!first_handle.is_finished());

    assert_eq!(
        engine.get_bytes(b"k".to_vec()).await.unwrap().as_deref(),
        Some(b"v".as_slice())
    );
    assert_eq!(engine.idle_watcher.spawn_count(), 1);

    engine.close().await;
    tokio::time::timeout(Duration::from_secs(1), async {
        while !first_handle.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!engine.is_caching_active());
    server.abort();
}

#[tokio::test]
async fn mux_cancelled_write_evicts_l1_without_closing_session() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (saw_tx, mut saw_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    let (release_tx, mut release_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
    let server = tokio::spawn(async move {
        // Accept a single connection so any unexpected mux reset fails subsequent commands.
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut buf = BytesMut::new();
        while let Some(parts) = read_next_cmd(&mut socket, &mut buf).await {
            let reply: &[u8] = match parts[0].as_str() {
                "HELLO" => b"%1\r\n$5\r\nproto\r\n:3\r\n",
                "CLIENT" => b"+OK\r\n",
                "EVALSHA" => b"-NOSCRIPT No matching script.\r\n",
                "PING" => {
                    if parts.get(1).map(String::as_str) == Some("HOLD") {
                        let _ = saw_tx.send("PING".to_string());
                        if release_rx.recv().await.is_none() {
                            return;
                        }
                    }
                    b"+PONG\r\n"
                }
                "SET" => {
                    if parts.get(2).map(String::as_str) == Some("HOLD") {
                        let _ = saw_tx.send("SET".to_string());
                        if release_rx.recv().await.is_none() {
                            return;
                        }
                    }
                    b"+OK\r\n"
                }
                _ => b"+OK\r\n",
            };
            if socket.write_all(reply).await.is_err() {
                return;
            }
        }
    });

    let mut config = test_mux_config(port, 5000);
    config.shared_pubsub_socket = true;
    config.client_tracking_enabled = true;
    let engine = RespEngine::new(Arc::new(config));
    assert!(engine.ping().await.unwrap());
    assert!(engine.is_caching_active());
    let cache = engine.tracking_cache.as_ref().unwrap();
    let seed = || {
        cache.insert(Bytes::from_static(b"k"), Bytes::from_static(b"old"));
        cache.insert(Bytes::from_static(b"other"), Bytes::from_static(b"keep"));
    };

    // Cancelled single write evicts L1 silently while leaving the mux session open.
    seed();
    {
        let mut fut = Box::pin(engine.execute_raw_command(vec![
            b"SET".to_vec(),
            b"k".to_vec(),
            b"HOLD".to_vec(),
        ]));
        tokio::select! {
            res = &mut fut => panic!("expected held SET, got {res:?}"),
            cmd = saw_rx.recv() => assert_eq!(cmd.as_deref(), Some("SET")),
        }
        drop(fut);
    }
    assert!(cache.is_empty());
    assert!(engine.drain_invalidations().is_empty());
    assert!(engine.is_caching_active());
    release_tx.send(()).unwrap();
    assert!(engine.ping().await.unwrap());

    // Cancelled batch containing a write evicts L1 silently.
    seed();
    {
        let mut fut = Box::pin(engine.execute_raw_pipeline(
            vec![vec![b"SET".to_vec(), b"k".to_vec(), b"HOLD".to_vec()]],
            false,
        ));
        tokio::select! {
            res = &mut fut => panic!("expected held batch, got {res:?}"),
            cmd = saw_rx.recv() => assert_eq!(cmd.as_deref(), Some("SET")),
        }
        drop(fut);
    }
    assert!(cache.is_empty());
    assert!(engine.drain_invalidations().is_empty());
    assert!(engine.is_caching_active());
    release_tx.send(()).unwrap();
    assert!(engine.ping().await.unwrap());

    // Cancelled non-mutating single command and batch preserve L1.
    seed();
    {
        let mut fut =
            Box::pin(engine.execute_raw_command(vec![b"PING".to_vec(), b"HOLD".to_vec()]));
        tokio::select! {
            res = &mut fut => panic!("expected held PING, got {res:?}"),
            cmd = saw_rx.recv() => assert_eq!(cmd.as_deref(), Some("PING")),
        }
        drop(fut);
    }
    assert_eq!(cache.len(), 2);
    release_tx.send(()).unwrap();
    assert!(engine.ping().await.unwrap());

    {
        let mut fut = Box::pin(
            engine.execute_raw_pipeline(vec![vec![b"PING".to_vec(), b"HOLD".to_vec()]], false),
        );
        tokio::select! {
            res = &mut fut => panic!("expected held PING batch, got {res:?}"),
            cmd = saw_rx.recv() => assert_eq!(cmd.as_deref(), Some("PING")),
        }
        drop(fut);
    }
    assert_eq!(cache.len(), 2);
    release_tx.send(()).unwrap();
    assert!(engine.ping().await.unwrap());

    // Normal replies (including NOSCRIPT) disarm the guard so callers keep narrow eviction.
    engine
        .execute_raw_command(vec![b"SET".to_vec(), b"k".to_vec(), b"ok".to_vec()])
        .await
        .unwrap();
    assert_eq!(engine.cached_keys(), vec!["other"]);

    seed();
    assert!(
        engine
            .evalsha_with_optional_fallback("deadbeef".into(), vec![b"k".to_vec()], vec![], None,)
            .await
            .is_err()
    );
    assert_eq!(cache.len(), 2);

    engine.close().await;
    server.abort();
}

#[tokio::test]
async fn cluster_cancelled_flushdb_and_pipeline_evict_l1_after_first_shard() {
    #[derive(Clone, Copy)]
    enum Case {
        FlushDb,
        WritePipeline,
        ReadPipeline,
    }

    for case in [Case::FlushDb, Case::WritePipeline, Case::ReadPipeline] {
        let shard1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let shard2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port1 = shard1.local_addr().unwrap().port();
        let port2 = shard2.local_addr().unwrap().port();

        let hello_count = Arc::new(AtomicUsize::new(0));
        let first_op_done = Arc::new(AtomicBool::new(false));
        let second_blocked = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());

        let spawn_shard = |listener: TcpListener| {
            let hello_count = Arc::clone(&hello_count);
            let first_op_done = Arc::clone(&first_op_done);
            let second_blocked = Arc::clone(&second_blocked);
            let release = Arc::clone(&release);
            tokio::spawn(async move {
                while let Ok((mut socket, _)) = listener.accept().await {
                    let mut buf = BytesMut::new();
                    while let Some(parts) = read_next_cmd(&mut socket, &mut buf).await {
                        let reply: &[u8] = match parts[0].as_str() {
                            "HELLO" => {
                                // Hold the second shard before CLIENT TRACKING so cancelling
                                // it does not drop a second TrackingSession and mask leaks.
                                if hello_count.fetch_add(1, Ordering::AcqRel) == 1 {
                                    second_blocked.notify_one();
                                    release.notified().await;
                                    return;
                                }
                                b"%1\r\n$5\r\nproto\r\n:3\r\n"
                            }
                            "FLUSHDB" | "SET" => {
                                first_op_done.store(true, Ordering::Release);
                                b"+OK\r\n"
                            }
                            "GET" => {
                                first_op_done.store(true, Ordering::Release);
                                b"$1\r\nv\r\n"
                            }
                            _ => b"+OK\r\n",
                        };
                        if socket.write_all(reply).await.is_err() {
                            break;
                        }
                    }
                }
            })
        };

        let s1 = spawn_shard(shard1);
        let s2 = spawn_shard(shard2);

        let k1 = b"k1".to_vec();
        let k2 = (0..64)
            .map(|i| format!("s{i}").into_bytes())
            .find(|candidate| hash_slot(candidate) != hash_slot(&k1))
            .unwrap();
        let mut cfg = test_mux_config(port1, 5000);
        cfg.shared_pubsub_socket = false;
        cfg.client_tracking_enabled = true;
        cfg.cluster_enabled = true;
        let cluster = RespEngine::new(Arc::new(cfg));
        let mut topo = ClusterTopology::initial_seed_fallback("127.0.0.1".into(), port1);
        topo.update_moved_slot(hash_slot(&k1), "127.0.0.1", port1);
        topo.update_moved_slot(hash_slot(&k2), "127.0.0.1", port2);
        *cluster.topology.write() = Arc::new(topo);

        let cache = cluster.tracking_cache.as_ref().unwrap();
        cache.insert(Bytes::copy_from_slice(&k1), Bytes::from_static(b"old"));
        cache.insert(Bytes::from_static(b"other"), Bytes::from_static(b"keep"));

        match case {
            Case::FlushDb => {
                let mut fut = Box::pin(cluster.flushdb(false));
                tokio::select! {
                    res = &mut fut => panic!("expected held flushdb, got {res:?}"),
                    () = second_blocked.notified() => {}
                }
                drop(fut);
            }
            Case::WritePipeline => {
                let mut fut = Box::pin(cluster.execute_raw_pipeline(
                    vec![
                        vec![b"SET".to_vec(), k1.clone(), b"new".to_vec()],
                        vec![b"SET".to_vec(), k2.clone(), b"new".to_vec()],
                    ],
                    false,
                ));
                tokio::select! {
                    res = &mut fut => panic!("expected held write pipeline, got {res:?}"),
                    () = second_blocked.notified() => {}
                }
                drop(fut);
            }
            Case::ReadPipeline => {
                let mut fut = Box::pin(cluster.execute_raw_pipeline(
                    vec![
                        vec![b"GET".to_vec(), k1.clone()],
                        vec![b"GET".to_vec(), k2.clone()],
                    ],
                    false,
                ));
                tokio::select! {
                    res = &mut fut => panic!("expected held read pipeline, got {res:?}"),
                    () = second_blocked.notified() => {}
                }
                drop(fut);
            }
        }

        assert!(first_op_done.load(Ordering::Acquire));
        assert!(cluster.is_caching_active());
        assert!(cluster.drain_invalidations().is_empty());
        match case {
            Case::FlushDb | Case::WritePipeline => assert!(cache.is_empty()),
            Case::ReadPipeline => assert_eq!(cache.len(), 2),
        }

        release.notify_waiters();
        cluster.close().await;
        s1.abort();
        s2.abort();
    }
}

#[test]
fn test_build_set_and_scan_cmd() {
    assert_eq!(
        build_set_cmd(b"k1", b"v1", None, Some(60), true, false).unwrap(),
        vec![
            b"SET".to_vec(),
            b"k1".to_vec(),
            b"v1".to_vec(),
            b"EX".to_vec(),
            b"60".to_vec(),
            b"NX".to_vec(),
        ]
    );
    assert_eq!(
        build_scan_cmd(0, Some("user:*"), Some(50)),
        vec![
            b"SCAN".to_vec(),
            b"0".to_vec(),
            b"MATCH".to_vec(),
            b"user:*".to_vec(),
            b"COUNT".to_vec(),
            b"50".to_vec(),
        ]
    );
}
