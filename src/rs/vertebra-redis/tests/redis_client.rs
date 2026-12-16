//! Integration tests for `vertebra-redis` configuration, error mapping, caching, and topologies.

extern crate _redis as vertebra_redis;

use std::sync::Arc;

use bytes::Bytes;
use vertebra_redis::TlsProfile;
use vertebra_redis::client::RespEngine;
use vertebra_redis::cluster::ClusterTopology;
use vertebra_redis::codec::RespValue;
use vertebra_redis::config::{
    RedisBuildOptions, RedisTopologyMode, RespConfig, normalize_redis_url,
};
use vertebra_redis::error::{RespError, RespErrorKind, classify_server_error};
use vertebra_redis::sentinel::parse_get_master_addr_reply;
use vertebra_redis::tracking::TrackingCache;
use vertebra_resp::pubsub::{CommandDrivenListener, RespListenerCore};

fn build_cfg(
    url: &str,
    topology: RedisTopologyMode,
) -> Result<RespConfig, vertebra_redis::error::RespError> {
    RespConfig::build_redis(
        url,
        None,
        None,
        "vertebra".to_string(),
        3,
        topology,
        None,
        Vec::new(),
        Vec::new(),
        5,
        false,
        Vec::new(),
        4096,
        None,
        false,
        None,
        32,
        TlsProfile::Compatible,
    )
}

#[test]
fn test_url_normalization() {
    assert_eq!(
        normalize_redis_url("redis://127.0.0.1:6379/0").unwrap(),
        "redis://127.0.0.1:6379/0"
    );
    assert_eq!(
        normalize_redis_url("rediss://secure.redis.cache.windows.net:6380/1").unwrap(),
        "rediss://secure.redis.cache.windows.net:6380/1"
    );
    assert!(
        normalize_redis_url("unix:///var/run/redis.sock")
            .unwrap()
            .starts_with("redis+unix:")
    );

    let err_valkey = normalize_redis_url("valkey://127.0.0.1:6379").unwrap_err();
    assert!(err_valkey.message.contains("vertebra._valkey"));

    let err_valkeys = normalize_redis_url("valkeys://127.0.0.1:6379").unwrap_err();
    assert!(err_valkeys.message.contains("vertebra._valkey"));

    let err_mem = normalize_redis_url("memory://").unwrap_err();
    assert!(err_mem.message.contains("In-memory scheme"));

    let err_http = normalize_redis_url("http://127.0.0.1:6379").unwrap_err();
    assert!(err_http.message.contains("Unsupported Redis URL scheme"));
}

#[test]
fn test_topology_validation() {
    assert!(build_cfg("unix:///var/run/redis.sock", RedisTopologyMode::Standalone).is_ok());

    let err = build_cfg("unix:///var/run/redis.sock", RedisTopologyMode::Cluster).unwrap_err();
    assert!(
        err.message
            .contains("Unix domain socket URLs cannot be used with cluster")
    );

    let err2 = build_cfg("unix:///var/run/redis.sock", RedisTopologyMode::Sentinel).unwrap_err();
    assert!(
        err2.message
            .contains("Unix domain socket URLs cannot be used with cluster or sentinel")
    );
}

#[test]
fn test_tls_profile_requires_rediss_scheme() {
    let build = |url: &str, profile: TlsProfile| {
        RespConfig::build_redis(
            url,
            None,
            None,
            "vertebra".to_string(),
            3,
            RedisTopologyMode::Standalone,
            None,
            Vec::new(),
            Vec::new(),
            5,
            false,
            Vec::new(),
            4096,
            None,
            false,
            None,
            32,
            profile,
        )
    };

    let default_cfg =
        build_cfg("rediss://127.0.0.1:6380/0", RedisTopologyMode::Standalone).unwrap();
    assert_eq!(default_cfg.tls_profile, TlsProfile::Compatible);

    let strict_cfg = build("rediss://127.0.0.1:6380/0", TlsProfile::Strict).unwrap();
    assert_eq!(strict_cfg.tls_profile, TlsProfile::Strict);
    assert!(strict_cfg.tls_config.is_some());

    let err = build("redis://127.0.0.1:6379/0", TlsProfile::Strict).unwrap_err();
    assert_eq!(err.kind, RespErrorKind::ImproperConfiguration);
    assert!(err.message.contains("rediss://"), "{}", err.message);
}

#[test]
fn test_error_classification() {
    let cases = [
        ("NOAUTH Authentication required.", true, false),
        ("WRONGPASS invalid username-password pair", true, false),
        (
            "CROSSSLOT Keys in request don't hash to the same slot",
            false,
            false,
        ),
        ("LOADING Redis is loading the dataset in memory", true, true),
        ("CLUSTERDOWN The cluster is down", true, true),
        (
            "NOSCRIPT No matching script. Please use EVAL.",
            false,
            false,
        ),
    ];
    for (msg, expect_operational, expect_transient) in cases {
        let kind = classify_server_error(msg);
        assert_eq!(kind.is_transient(), expect_transient, "msg={msg}");
        if expect_operational {
            assert!(
                matches!(kind, RespErrorKind::Operational { .. }),
                "msg={msg} got {kind:?}"
            );
        } else {
            assert!(
                matches!(kind, RespErrorKind::Programming),
                "msg={msg} got {kind:?}"
            );
        }
    }
}

#[test]
fn test_client_lru_caching() {
    let cache = TrackingCache::new(2, None);
    cache.insert(Bytes::from_static(b"k1"), Bytes::from_static(b"val1"));
    cache.insert(Bytes::from_static(b"k2"), Bytes::from_static(b"val2"));

    assert_eq!(cache.get(b"k1"), Some(Bytes::from_static(b"val1")));
    assert_eq!(cache.get(b"k2"), Some(Bytes::from_static(b"val2")));

    cache.insert(Bytes::from_static(b"k3"), Bytes::from_static(b"val3"));
    assert_eq!(cache.get(b"k3"), Some(Bytes::from_static(b"val3")));

    cache.invalidate_key(Some(b"k2"));
    assert_eq!(cache.get(b"k2"), None);
    assert_eq!(cache.drain_invalidations(), vec!["k2".to_string()]);

    cache.insert(Bytes::from_static(b"k4"), Bytes::from_static(b"val4"));
    cache.invalidate_key(None);
    assert_eq!(cache.get(b"k4"), None);
    assert!(!cache.drain_invalidations().is_empty());
}

#[test]
fn test_cluster_redirect_parsing() {
    let moved = vertebra_resp::parse_cluster_redirect("MOVED 1234 10.0.0.1:6379");
    assert_eq!(
        moved,
        Some(("MOVED".to_string(), 1234, "10.0.0.1".to_string(), 6379))
    );

    let ask = vertebra_resp::parse_cluster_redirect("ASK 5678 10.0.0.2:6379");
    assert_eq!(
        ask,
        Some(("ASK".to_string(), 5678, "10.0.0.2".to_string(), 6379))
    );

    let mut topo = ClusterTopology::empty();
    topo.update_moved_slot(1234, "10.0.0.1", 6379);
    let slot_map = topo.slot_map();
    assert_eq!(slot_map.get(&1234), Some(&("10.0.0.1".to_string(), 6379)));
    assert_eq!(slot_map.get(&9999), None);
}

#[test]
fn test_sentinel_parsing() {
    let response = RespValue::Array(vec![
        RespValue::BulkString(Bytes::from_static(b"192.168.1.100")),
        RespValue::Integer(6379),
    ]);
    let (host, port) = parse_get_master_addr_reply(&response).unwrap();
    assert_eq!(host, "192.168.1.100");
    assert_eq!(port, 6379);
}

#[test]
fn test_lazy_client_creation_and_close() {
    let cfg = build_cfg("redis://127.0.0.1:6379/0", RedisTopologyMode::Standalone).unwrap();
    let engine = RespEngine::new(Arc::new(cfg));
    assert!(!engine.is_closed());
    engine.close_sync();
    assert!(engine.is_closed());
}

#[test]
fn test_client_lru_invalidations_capped_at_4096() {
    let cache = TrackingCache::new(16, None);
    let keys: Vec<Vec<u8>> = (0..5000).map(|i| format!("inv:{i}").into_bytes()).collect();
    cache.invalidate_keys(Some(&keys));
    let drained = cache.drain_invalidations();
    assert_eq!(drained.len(), 4096);
    assert_eq!(drained.first().map(String::as_str), Some("inv:904"));
    assert_eq!(drained.last().map(String::as_str), Some("inv:4999"));
}

#[tokio::test]
async fn test_client_tracking_handshake_sentinel_blocking_xreadgroup_and_close() {
    use std::sync::Mutex;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let commands_seen: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));

    fn pop_resp_cmd(buf: &mut Vec<u8>) -> Option<Vec<String>> {
        if buf.is_empty() || buf[0] != b'*' {
            return None;
        }
        let line_end = buf.windows(2).position(|w| w == b"\r\n")?;
        let argc: usize = std::str::from_utf8(&buf[1..line_end]).ok()?.parse().ok()?;
        let mut pos = line_end + 2;
        let mut parts = Vec::with_capacity(argc);
        for _ in 0..argc {
            if pos >= buf.len() || buf[pos] != b'$' {
                return None;
            }
            let rel_end = buf[pos..].windows(2).position(|w| w == b"\r\n")?;
            let blen: usize = std::str::from_utf8(&buf[pos + 1..pos + rel_end])
                .ok()?
                .parse()
                .ok()?;
            let data_start = pos + rel_end + 2;
            let data_end = data_start + blen;
            if data_end + 2 > buf.len() {
                return None;
            }
            parts.push(String::from_utf8_lossy(&buf[data_start..data_end]).into_owned());
            pos = data_end + 2;
        }
        buf.drain(..pos);
        Some(parts)
    }

    let master_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let master_port = master_listener.local_addr().unwrap().port();
    let seen_clone = Arc::clone(&commands_seen);
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = master_listener.accept().await {
            let seen = Arc::clone(&seen_clone);
            tokio::spawn(async move {
                let mut acc = Vec::new();
                let mut tmp = [0u8; 4096];
                while let Ok(n) = sock.read(&mut tmp).await {
                    if n == 0 {
                        break;
                    }
                    acc.extend_from_slice(&tmp[..n]);
                    while let Some(parts) = pop_resp_cmd(&mut acc) {
                        seen.lock().unwrap().push(parts.join(" "));
                        let op = parts
                            .first()
                            .map(|s| s.to_ascii_uppercase())
                            .unwrap_or_default();
                        if op == "HELLO" {
                            let _ = sock
                                .write_all(b"%2\r\n+server\r\n+redis\r\n+proto\r\n:3\r\n")
                                .await;
                        } else if op == "ROLE" {
                            let _ = sock.write_all(b"*3\r\n$6\r\nmaster\r\n:0\r\n*0\r\n").await;
                        } else if op == "XREADGROUP" {
                            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                            let _ = sock.write_all(b"_\r\n").await;
                        } else if op == "GET" {
                            let _ = sock.write_all(b"$5\r\nhello\r\n").await;
                        } else {
                            let _ = sock.write_all(b"+OK\r\n").await;
                        }
                    }
                }
            });
        }
    });

    let sentinel_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sentinel_port = sentinel_listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = sentinel_listener.accept().await {
            tokio::spawn(async move {
                let mut acc = Vec::new();
                let mut tmp = [0u8; 4096];
                while let Ok(n) = sock.read(&mut tmp).await {
                    if n == 0 {
                        break;
                    }
                    acc.extend_from_slice(&tmp[..n]);
                    while let Some(parts) = pop_resp_cmd(&mut acc) {
                        let op = parts
                            .first()
                            .map(|s| s.to_ascii_uppercase())
                            .unwrap_or_default();
                        if op == "HELLO" {
                            let _ = sock
                                .write_all(b"%2\r\n+server\r\n+redis\r\n+proto\r\n:3\r\n")
                                .await;
                        } else if op == "CLIENT" {
                            let _ = sock.write_all(b"+OK\r\n").await;
                        } else if op == "SENTINEL" {
                            let p = master_port.to_string();
                            let reply = format!("*2\r\n$9\r\n127.0.0.1\r\n${}\r\n{p}\r\n", p.len());
                            let _ = sock.write_all(reply.as_bytes()).await;
                        } else {
                            let _ = sock
                                .write_all(b"-ERR unsupported in mock sentinel\r\n")
                                .await;
                        }
                    }
                }
            });
        }
    });

    let cfg = RespConfig::build_redis(
        &format!("redis://127.0.0.1:{sentinel_port}/0"),
        None,
        None,
        "vertebra".to_string(),
        3,
        RedisTopologyMode::Sentinel,
        Some("mymaster".to_string()),
        vec![("127.0.0.1".to_string(), sentinel_port)],
        Vec::new(),
        5,
        true,
        vec!["user:".to_string()],
        4096,
        None,
        false,
        None,
        32,
        TlsProfile::Compatible,
    )
    .unwrap();

    let engine = RespEngine::new(Arc::new(cfg));
    let val = engine.get_bytes(b"user:1".to_vec()).await.unwrap();
    assert_eq!(val.as_deref(), Some(&b"hello"[..]));
    assert!(engine.is_caching_active());
    assert!(engine.has_active_connection());

    {
        let recorded = commands_seen
            .lock()
            .unwrap()
            .join("\n")
            .to_ascii_uppercase();
        assert!(
            recorded.contains("TRACKING"),
            "expected CLIENT TRACKING ON: {recorded}"
        );
        assert!(recorded.contains("BCAST"), "expected BCAST: {recorded}");
    }

    let xres = engine
        .xreadgroup(
            "grp",
            "c1",
            &[(b"mystream".to_vec(), ">".to_string())],
            Some(1),
            Some(1700),
            false,
        )
        .await
        .unwrap();
    assert_eq!(xres, RespValue::Null);

    engine.close().await;
    assert!(engine.is_closed());
    assert!(!engine.has_active_connection());
}

fn pop_resp_cmd_bytes(buf: &mut Vec<u8>) -> Option<Vec<String>> {
    let line_end = buf.windows(2).position(|w| w == b"\r\n")?;
    let header = std::str::from_utf8(&buf[..line_end]).ok()?;
    if !header.starts_with('*') {
        return None;
    }
    let argc: usize = header[1..].parse().ok()?;
    let mut pos = line_end + 2;
    let mut parts = Vec::with_capacity(argc);
    for _ in 0..argc {
        if pos >= buf.len() || buf[pos] != b'$' {
            return None;
        }
        let rel_end = buf[pos..].windows(2).position(|w| w == b"\r\n")?;
        let blen: usize = std::str::from_utf8(&buf[pos + 1..pos + rel_end])
            .ok()?
            .parse()
            .ok()?;
        let data_start = pos + rel_end + 2;
        let data_end = data_start + blen;
        if data_end + 2 > buf.len() {
            return None;
        }
        parts.push(String::from_utf8_lossy(&buf[data_start..data_end]).into_owned());
        pos = data_end + 2;
    }
    buf.drain(..pos);
    Some(parts)
}

#[tokio::test]
async fn test_active_pool_limit_and_checkout_timeout() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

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
            total_srv.fetch_add(1, Ordering::SeqCst);
            let cur = active_srv.fetch_add(1, Ordering::SeqCst) + 1;
            max_srv.fetch_max(cur, Ordering::SeqCst);
            let active_conn = Arc::clone(&active_srv);
            tokio::spawn(async move {
                let mut acc = Vec::new();
                let mut tmp = [0u8; 4096];
                while let Ok(n) = sock.read(&mut tmp).await {
                    if n == 0 {
                        break;
                    }
                    acc.extend_from_slice(&tmp[..n]);
                    while let Some(parts) = pop_resp_cmd_bytes(&mut acc) {
                        let op = parts
                            .first()
                            .map(|s| s.to_ascii_uppercase())
                            .unwrap_or_default();
                        if op == "HELLO" {
                            let _ = sock.write_all(b"%1\r\n$5\r\nproto\r\n:3\r\n").await;
                        } else if op == "GET" {
                            let key = parts.get(1).map(String::as_str).unwrap_or("");
                            if key.starts_with("slow:") {
                                tokio::time::sleep(Duration::from_millis(180)).await;
                                let _ = sock.write_all(b"$4\r\nslow\r\n").await;
                            } else {
                                tokio::time::sleep(Duration::from_millis(30)).await;
                                let _ = sock.write_all(b"$2\r\nok\r\n").await;
                            }
                        } else {
                            let _ = sock.write_all(b"+OK\r\n").await;
                        }
                    }
                }
                active_conn.fetch_sub(1, Ordering::SeqCst);
            });
        }
    });

    let cfg = RespConfig::build_redis_with_options(
        &format!("redis://127.0.0.1:{}/0", addr.port()),
        None,
        None,
        "vertebra-pool-test".to_string(),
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
        2,
        TlsProfile::Compatible,
        RedisBuildOptions {
            connect_timeout_ms: Some(2000),
            command_timeout_ms: Some(2000),
            ..RedisBuildOptions::default()
        },
    )
    .unwrap();
    let engine = RespEngine::new(Arc::new(cfg));

    let mut handles = Vec::new();
    for i in 0..8 {
        let eng = Arc::clone(&engine);
        handles.push(tokio::spawn(async move {
            eng.get_bytes(format!("k:{i}").into_bytes()).await
        }));
    }
    for h in handles {
        let val = h.await.unwrap().unwrap();
        assert_eq!(val.as_deref(), Some(&b"ok"[..]));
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

    let timeout_cfg = RespConfig::build_redis_with_options(
        &format!("redis://127.0.0.1:{}/0", addr.port()),
        None,
        None,
        "vertebra-timeout-test".to_string(),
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
        1,
        TlsProfile::Compatible,
        RedisBuildOptions {
            connect_timeout_ms: Some(50),
            command_timeout_ms: Some(2000),
            ..RedisBuildOptions::default()
        },
    )
    .unwrap();
    let single_engine = RespEngine::new(Arc::new(timeout_cfg));
    let holder_eng = Arc::clone(&single_engine);
    let holder = tokio::spawn(async move { holder_eng.get_bytes(b"slow:1".to_vec()).await });
    tokio::time::sleep(Duration::from_millis(20)).await;

    let err = single_engine
        .get_bytes(b"fast:2".to_vec())
        .await
        .unwrap_err();
    assert_eq!(err.kind, RespErrorKind::Operational { is_transient: true });

    let held_res = holder.await.unwrap().unwrap();
    assert_eq!(held_res.as_deref(), Some(&b"slow"[..]));

    let after_res = single_engine.get_bytes(b"fast:3".to_vec()).await.unwrap();
    assert_eq!(after_res.as_deref(), Some(&b"ok"[..]));

    single_engine.close().await;
    srv.abort();
}

#[tokio::test]
async fn test_build_redis_with_options_forwards_sentinel_auth_and_role_check() {
    use std::sync::Mutex;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let sentinel_cmds: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let master_cmds: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));

    let master_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let master_port = master_listener.local_addr().unwrap().port();
    let master_seen = Arc::clone(&master_cmds);
    let master_srv = tokio::spawn(async move {
        while let Ok((mut sock, _)) = master_listener.accept().await {
            let seen = Arc::clone(&master_seen);
            tokio::spawn(async move {
                let mut acc = Vec::new();
                let mut tmp = [0u8; 4096];
                while let Ok(n) = sock.read(&mut tmp).await {
                    if n == 0 {
                        break;
                    }
                    acc.extend_from_slice(&tmp[..n]);
                    while let Some(parts) = pop_resp_cmd_bytes(&mut acc) {
                        seen.lock().unwrap().push(parts.join(" "));
                        let op = parts
                            .first()
                            .map(|s| s.to_ascii_uppercase())
                            .unwrap_or_default();
                        if op == "HELLO" {
                            let _ = sock.write_all(b"%1\r\n$5\r\nproto\r\n:3\r\n").await;
                        } else if op == "ROLE" {
                            let _ = sock.write_all(b"*3\r\n$6\r\nmaster\r\n:0\r\n*0\r\n").await;
                        } else if op == "PING" {
                            let _ = sock.write_all(b"+PONG\r\n").await;
                        } else {
                            let _ = sock.write_all(b"+OK\r\n").await;
                        }
                    }
                }
            });
        }
    });

    let sentinel_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sentinel_port = sentinel_listener.local_addr().unwrap().port();
    let sentinel_seen = Arc::clone(&sentinel_cmds);
    let sentinel_srv = tokio::spawn(async move {
        while let Ok((mut sock, _)) = sentinel_listener.accept().await {
            let seen = Arc::clone(&sentinel_seen);
            tokio::spawn(async move {
                let mut acc = Vec::new();
                let mut tmp = [0u8; 4096];
                while let Ok(n) = sock.read(&mut tmp).await {
                    if n == 0 {
                        break;
                    }
                    acc.extend_from_slice(&tmp[..n]);
                    while let Some(parts) = pop_resp_cmd_bytes(&mut acc) {
                        seen.lock().unwrap().push(parts.join(" "));
                        let op = parts
                            .first()
                            .map(|s| s.to_ascii_uppercase())
                            .unwrap_or_default();
                        if op == "HELLO" {
                            let _ = sock.write_all(b"%1\r\n$5\r\nproto\r\n:3\r\n").await;
                        } else if op == "SENTINEL" {
                            let p = master_port.to_string();
                            let reply = format!("*2\r\n$9\r\n127.0.0.1\r\n${}\r\n{p}\r\n", p.len());
                            let _ = sock.write_all(reply.as_bytes()).await;
                        } else {
                            let _ = sock.write_all(b"+OK\r\n").await;
                        }
                    }
                }
            });
        }
    });

    let cfg = RespConfig::build_redis_with_options(
        &format!("redis://127.0.0.1:{sentinel_port}/0"),
        None,
        None,
        "vertebra".to_string(),
        3,
        RedisTopologyMode::Sentinel,
        Some("mymaster".to_string()),
        vec![("127.0.0.1".to_string(), sentinel_port)],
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
            connect_timeout_ms: Some(321),
            command_timeout_ms: Some(654),
            sentinel_username: Some("sentinel-user".to_string()),
            sentinel_password: Some("sentinel-pass".to_string()),
            verify_sentinel_role: true,
            ..RedisBuildOptions::default()
        },
    )
    .unwrap();
    assert_eq!(cfg.connect_timeout, std::time::Duration::from_millis(321));
    assert_eq!(cfg.command_timeout, std::time::Duration::from_millis(654));

    let engine = RespEngine::new(Arc::new(cfg));
    assert!(engine.ping().await.unwrap());
    engine.close().await;
    master_srv.abort();
    sentinel_srv.abort();

    let s_log = sentinel_cmds.lock().unwrap().join("\n");
    assert!(
        s_log.contains("sentinel-user") && s_log.contains("sentinel-pass"),
        "expected sentinel credentials in handshake: {s_log}"
    );
    let m_log = master_cmds.lock().unwrap().join("\n").to_ascii_uppercase();
    assert!(
        m_log.contains("ROLE"),
        "expected ROLE verification on master: {m_log}"
    );
}

#[test]
fn test_resp_error_forwards_sqlstate_and_vendor_code_to_py_err() {
    use pyo3::prelude::*;

    Python::initialize();
    Python::attach(|py| {
        let err = RespError::operational("ERR pool exhausted", true)
            .with_db_metadata(Some("HY001".to_string()), Some(540));
        let py_err = err.to_py_err(py);
        let exc = py_err.value(py);
        let sqlstate: Option<String> = exc.getattr("sqlstate").unwrap().extract().unwrap();
        let vendor_code: Option<i64> = exc.getattr("vendor_code").unwrap().extract().unwrap();
        let is_transient: bool = exc.getattr("is_transient").unwrap().extract().unwrap();
        assert_eq!(sqlstate.as_deref(), Some("HY001"));
        assert_eq!(vendor_code, Some(540));
        assert!(is_transient);
    });
}

#[tokio::test]
async fn client_tracking_resp2_redirect_evicts_l1_cache_and_closes_cleanly() {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::mpsc;

    fn encode_bulk_bytes(s: &[u8]) -> Vec<u8> {
        let mut out = format!("${}\r\n", s.len()).into_bytes();
        out.extend_from_slice(s);
        out.extend_from_slice(b"\r\n");
        out
    }

    fn encode_resp_array(items: &[Vec<u8>]) -> Vec<u8> {
        let mut out = format!("*{}\r\n", items.len()).into_bytes();
        for item in items {
            out.extend_from_slice(item);
        }
        out
    }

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
                let mut acc = Vec::new();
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
                            acc.extend_from_slice(&tmp[..n]);
                            while let Some(parts) = pop_resp_cmd_bytes(&mut acc) {
                                commands.lock().unwrap().push(parts.clone());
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
                                        let ack = encode_resp_array(&[
                                            encode_bulk_bytes(b"subscribe"),
                                            encode_bulk_bytes(ch),
                                            b":1\r\n".to_vec(),
                                        ]);
                                        let _ = sock.write_all(&ack).await;
                                        let _ = sock.flush().await;
                                        let (tx, rx) = mpsc::unbounded_channel();
                                        *redirect_slot.lock().unwrap() = Some((conn_id, tx));
                                        sub_rx = Some(rx);
                                        if !is_subscriber {
                                            is_subscriber = true;
                                            active_subs.fetch_add(1, Ordering::SeqCst);
                                        }
                                    }
                                    "GET" => {
                                        let n = gets_conn.fetch_add(1, Ordering::SeqCst);
                                        let body = if n == 0 {
                                            encode_bulk_bytes(b"old")
                                        } else {
                                            encode_bulk_bytes(b"new")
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

    let cfg = RespConfig::build_redis(
        &format!("redis://127.0.0.1:{}/0", addr.port()),
        None,
        None,
        "vertebra".to_string(),
        3,
        RedisTopologyMode::Standalone,
        None,
        Vec::new(),
        Vec::new(),
        5,
        true,
        vec!["app:".to_string()],
        4096,
        None,
        false,
        None,
        4,
        TlsProfile::Compatible,
    )
    .unwrap();

    let engine = RespEngine::new(Arc::new(cfg));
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
        let guard = redirect_tx.lock().unwrap();
        let (id, tx) = guard.as_ref().expect("redirect subscriber connected");
        (*id, tx.clone())
    };
    let redirect_id_str = redirect_id.to_string();

    {
        let recorded = commands_seen.lock().unwrap();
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
            ]
        }));
    }

    let inv_msg = encode_resp_array(&[
        encode_bulk_bytes(b"message"),
        encode_bulk_bytes(b"__redis__:invalidate"),
        encode_resp_array(&[encode_bulk_bytes(b"app:x")]),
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

    engine.reconnect(None).await.unwrap();
    let (reconnected_id, _) = {
        let guard = redirect_tx.lock().unwrap();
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

    engine.close().await;
    for _ in 0..100 {
        if active_subscribers.load(Ordering::SeqCst) == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(active_subscribers.load(Ordering::SeqCst), 0);
    srv.abort();
}

#[test]
fn test_shared_pubsub_socket_requires_resp3_config_error() {
    let err = RespConfig::build_redis_with_options(
        "redis://127.0.0.1:6379/0",
        None,
        None,
        "vertebra".to_string(),
        2,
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
            shared_pubsub_socket: true,
            ..RedisBuildOptions::default()
        },
    )
    .unwrap_err();
    assert_eq!(err.kind, RespErrorKind::ImproperConfiguration);

    let mut cfg = build_cfg("redis://127.0.0.1:6379/0", RedisTopologyMode::Standalone).unwrap();
    cfg.protocol_resp3 = false;
    let err2 = cfg.with_shared_pubsub_socket(true).unwrap_err();
    assert_eq!(err2.kind, RespErrorKind::ImproperConfiguration);
}

#[tokio::test]
async fn test_shared_pubsub_socket_rejects_resp2_server_hello_3() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let srv = tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut acc = Vec::new();
                let mut tmp = [0u8; 1024];
                while let Ok(n) = sock.read(&mut tmp).await {
                    if n == 0 {
                        break;
                    }
                    acc.extend_from_slice(&tmp[..n]);
                    while let Some(parts) = pop_resp_cmd_bytes(&mut acc) {
                        if parts[0].eq_ignore_ascii_case("HELLO") {
                            let _ = sock.write_all(b"-ERR unknown subcommand '3'\r\n").await;
                        } else {
                            let _ = sock.write_all(b"+OK\r\n").await;
                        }
                    }
                }
            });
        }
    });

    let cfg = RespConfig::build_redis_with_options(
        &format!("redis://127.0.0.1:{}/0", addr.port()),
        None,
        None,
        "vertebra".to_string(),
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
            shared_pubsub_socket: true,
            ..RedisBuildOptions::default()
        },
    )
    .unwrap();

    let engine = RespEngine::new(Arc::new(cfg));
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

#[tokio::test]
async fn test_shared_pubsub_socket_interleaved_commands_and_multiple_listeners() {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    fn encode_bulk(s: &[u8]) -> Vec<u8> {
        let mut out = format!("${}\r\n", s.len()).into_bytes();
        out.extend_from_slice(s);
        out.extend_from_slice(b"\r\n");
        out
    }

    fn encode_push(items: &[Vec<u8>]) -> Vec<u8> {
        let mut out = format!(">{}\r\n", items.len()).into_bytes();
        for item in items {
            out.extend_from_slice(item);
        }
        out
    }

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
                let mut acc = Vec::new();
                let mut tmp = [0u8; 4096];
                let mut store: std::collections::HashMap<String, String> =
                    std::collections::HashMap::new();

                while let Ok(n) = sock.read(&mut tmp).await {
                    if n == 0 {
                        break;
                    }
                    acc.extend_from_slice(&tmp[..n]);
                    while let Some(parts) = pop_resp_cmd_bytes(&mut acc) {
                        cmds_conn.lock().unwrap().push(parts.clone());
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
                                if ch.starts_with("jobs.") {
                                    let pmsg = encode_push(&[
                                        encode_bulk(b"pmessage"),
                                        encode_bulk(b"jobs.*"),
                                        encode_bulk(ch.as_bytes()),
                                        encode_bulk(payload),
                                    ]);
                                    let _ = sock.write_all(&pmsg).await;
                                } else {
                                    let msg = encode_push(&[
                                        encode_bulk(b"message"),
                                        encode_bulk(ch.as_bytes()),
                                        encode_bulk(payload),
                                    ]);
                                    let _ = sock.write_all(&msg).await;
                                }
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
                }
            });
        }
    });

    let cfg = RespConfig::build_redis_with_options(
        &format!("redis://127.0.0.1:{}/0", addr.port()),
        None,
        None,
        "vertebra".to_string(),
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
            shared_pubsub_socket: true,
            ..RedisBuildOptions::default()
        },
    )
    .unwrap();

    let engine = RespEngine::new(Arc::new(cfg));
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

    assert!(
        engine
            .set_bytes(
                b"k:shared".to_vec(),
                b"v1".to_vec(),
                None,
                None,
                false,
                false
            )
            .await
            .unwrap()
    );
    assert_eq!(
        engine
            .get_bytes(b"k:shared".to_vec())
            .await
            .unwrap()
            .as_deref(),
        Some(b"v1".as_slice())
    );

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
    assert_eq!(cmd_msg.2, b"cmd-1");

    // Unsubscribing l1 from "shared" must not unsubscribe l2 on the server.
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
        let recorded = commands_seen.lock().unwrap();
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

    // Dedicated mode (shared_pubsub_socket = false) still opens per-listener sockets.
    let ded_cfg = build_cfg(
        &format!("redis://127.0.0.1:{}/0", addr.port()),
        RedisTopologyMode::Standalone,
    )
    .unwrap();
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
