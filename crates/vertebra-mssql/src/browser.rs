//! SQL Server Resolution Protocol (`[MC-SQLR]`) UDP `1434` client and dynamic TCP port cache.
//!
//! Resolves named SQL Server instances (such as `host\SQLEXPRESS`) to their dynamic TCP ports
//! using `CLNT_UCAST_INST` (`0x04`) UDP requests and hardened `SVR_RESP` (`0x05`) response
//! parsing, with a bounded process-local cache (`256` entries, `300s` TTL).

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{OnceLock, PoisonError, RwLock};
use std::time::{Duration, Instant};

use crate::errors::{MssqlError, MssqlErrorKind};

/// Default UDP port used by the Microsoft SQL Server Browser service (`[MC-SQLR]`).
pub const SQL_BROWSER_UDP_PORT: u16 = 1434;

/// `[MC-SQLR]` §2.2.3 unicast instance request opcode (`CLNT_UCAST_INST`).
pub const CLNT_UCAST_INST: u8 = 0x04;

/// `[MC-SQLR]` §2.2.5 server response opcode (`SVR_RESP`).
pub const SVR_RESP: u8 = 0x05;

/// Maximum permitted byte length for a SQL Server instance name (`[MC-SQLR]`).
pub const MAX_INSTANCE_NAME_BYTES: usize = 32;

/// Maximum number of `(host, instance)` entries retained in the process-local port cache.
pub const BROWSER_CACHE_MAX_ENTRIES: usize = 256;

/// Time-to-live for cached SQL Server Browser dynamic TCP port entries.
pub const BROWSER_CACHE_TTL: Duration = Duration::from_secs(300);

const BROWSER_MAX_ATTEMPTS: usize = 3;
const BROWSER_ATTEMPT_TIMEOUT: Duration = Duration::from_millis(1500);
const BROWSER_REPLY_BUF_LEN: usize = 4096;

#[derive(Clone, Copy, Debug)]
struct CachedBrowserPort {
    port: u16,
    expires_at: Instant,
}

static BROWSER_PORT_CACHE: OnceLock<RwLock<HashMap<(String, String), CachedBrowserPort>>> =
    OnceLock::new();

fn cache_lock() -> &'static RwLock<HashMap<(String, String), CachedBrowserPort>> {
    BROWSER_PORT_CACHE.get_or_init(|| RwLock::new(HashMap::new()))
}

fn normalize_cache_key(host: &str, instance_name: &str) -> (String, String) {
    (
        host.trim().to_ascii_lowercase(),
        instance_name.trim().to_ascii_lowercase(),
    )
}

fn browser_connection_error(message: impl Into<String>) -> MssqlError {
    MssqlError::new(
        MssqlErrorKind::ConnectionFailure,
        message,
        Some("08001"),
        None,
        true,
    )
}

/// Validate and trim a SQL Server instance name per `[MC-SQLR]` framing constraints.
pub fn validate_instance_name(raw: &str) -> Result<String, MssqlError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(MssqlError::config("MSSQL instance name cannot be empty"));
    }
    if trimmed.len() > MAX_INSTANCE_NAME_BYTES {
        return Err(MssqlError::config(format!(
            "MSSQL instance name exceeds {MAX_INSTANCE_NAME_BYTES} bytes"
        )));
    }
    if let Some(bad) = trimmed
        .chars()
        .find(|&ch| ch == '\0' || ch == ';' || ch == '\\' || ch.is_ascii_control())
    {
        return Err(MssqlError::config(format!(
            "MSSQL instance name contains forbidden character `{}`",
            bad.escape_default()
        )));
    }
    Ok(trimmed.to_string())
}

/// Encode a `[MC-SQLR]` `CLNT_UCAST_INST` (`0x04`) unicast instance resolution datagram.
pub fn encode_unicast_instance_request(instance_name: &str) -> Result<Vec<u8>, MssqlError> {
    let validated = validate_instance_name(instance_name)?;
    let mut packet = Vec::with_capacity(validated.len() + 2);
    packet.push(CLNT_UCAST_INST);
    packet.extend_from_slice(validated.as_bytes());
    packet.push(0x00);
    Ok(packet)
}

/// Parse a `[MC-SQLR]` `SVR_RESP` (`0x05`) UDP datagram and extract the TCP port for `expected_instance`.
pub fn parse_svr_resp_tcp_port(packet: &[u8], expected_instance: &str) -> Result<u16, MssqlError> {
    if packet.len() < 3 {
        return Err(browser_connection_error(format!(
            "truncated SQL Server Browser SVR_RESP packet ({} bytes)",
            packet.len()
        )));
    }
    if packet[0] != SVR_RESP {
        return Err(browser_connection_error(format!(
            "unexpected SQL Server Browser response opcode 0x{:02X} (expected 0x{SVR_RESP:02X})",
            packet[0]
        )));
    }
    let resp_size = usize::from(u16::from_le_bytes([packet[1], packet[2]]));
    let end = 3_usize
        .checked_add(resp_size)
        .ok_or_else(|| browser_connection_error("SQL Server Browser SVR_RESP length overflow"))?;
    if end > packet.len() {
        return Err(browser_connection_error(format!(
            "truncated SQL Server Browser SVR_RESP payload: declared {resp_size} bytes, packet has {} bytes",
            packet.len()
        )));
    }

    let payload = std::str::from_utf8(&packet[3..end]).map_err(|err| {
        browser_connection_error(format!(
            "invalid UTF-8 in SQL Server Browser SVR_RESP payload: {err}"
        ))
    })?;

    let expected = expected_instance.trim();
    let mut matched_without_tcp = false;

    for record in payload.split(";;") {
        if record.is_empty() {
            continue;
        }
        let mut record_instance: Option<&str> = None;
        let mut tcp_value: Option<&str> = None;
        let mut parts = record.split(';');
        while let Some(key) = parts.next() {
            if key.is_empty() {
                continue;
            }
            let Some(val) = parts.next() else {
                break;
            };
            if key.eq_ignore_ascii_case("InstanceName") {
                record_instance = Some(val);
            } else if key.eq_ignore_ascii_case("tcp") {
                tcp_value = Some(val);
            }
        }

        let instance_matches =
            record_instance.is_none_or(|inst| inst.eq_ignore_ascii_case(expected));
        if !instance_matches {
            continue;
        }

        let Some(raw_port) = tcp_value else {
            matched_without_tcp = true;
            continue;
        };
        if raw_port.is_empty() || !raw_port.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(browser_connection_error(format!(
                "invalid TCP port `{raw_port}` in SQL Server Browser response for instance `{expected}`"
            )));
        }
        let port = raw_port.parse::<u16>().map_err(|_| {
            browser_connection_error(format!(
                "out-of-range TCP port `{raw_port}` in SQL Server Browser response for instance `{expected}`"
            ))
        })?;
        if port == 0 {
            return Err(browser_connection_error(format!(
                "SQL Server Browser returned invalid TCP port 0 for instance `{expected}`"
            )));
        }
        return Ok(port);
    }

    if matched_without_tcp {
        return Err(browser_connection_error(format!(
            "SQL Server Browser response for instance `{expected}` does not expose a TCP port"
        )));
    }
    Err(browser_connection_error(format!(
        "SQL Server Browser response did not match instance `{expected}`"
    )))
}

/// Query a SQL Server Browser listener over UDP on `browser_port` for `instance_name`'s TCP port.
pub async fn query_sql_browser_on_port(
    host: &str,
    instance_name: &str,
    browser_port: u16,
    timeout: Duration,
) -> Result<u16, MssqlError> {
    let validated_instance = validate_instance_name(instance_name)?;
    let request = encode_unicast_instance_request(&validated_instance)?;
    if timeout.is_zero() {
        return Err(browser_connection_error(format!(
            "SQL Server Browser query to `{host}:{browser_port}` for instance `{validated_instance}` timed out"
        )));
    }

    let deadline = tokio::time::Instant::now() + timeout;
    let lookup_res = tokio::time::timeout(timeout, tokio::net::lookup_host((host, browser_port)))
        .await
        .map_err(|_| {
            browser_connection_error(format!(
                "DNS lookup for SQL Server Browser `{host}:{browser_port}` timed out"
            ))
        })?
        .map_err(|err| {
            browser_connection_error(format!(
                "failed to resolve SQL Server Browser `{host}:{browser_port}`: {err}"
            ))
        })?;
    let target_addr = lookup_res.into_iter().next().ok_or_else(|| {
        browser_connection_error(format!(
            "DNS lookup for SQL Server Browser `{host}:{browser_port}` returned no addresses"
        ))
    })?;

    let bind_addr: SocketAddr = if target_addr.is_ipv4() {
        SocketAddr::from(([0, 0, 0, 0], 0))
    } else {
        SocketAddr::from(([0_u16; 8], 0))
    };
    let socket = tokio::net::UdpSocket::bind(bind_addr)
        .await
        .map_err(|err| {
            browser_connection_error(format!(
                "failed to bind UDP socket for SQL Server Browser query: {err}"
            ))
        })?;

    let mut reply_buf = vec![0_u8; BROWSER_REPLY_BUF_LEN];
    let mut last_error: Option<String> = None;

    for attempt in 0..BROWSER_MAX_ATTEMPTS {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            break;
        }
        let send_timeout = remaining.min(BROWSER_ATTEMPT_TIMEOUT);
        match tokio::time::timeout(send_timeout, socket.send_to(&request, target_addr)).await {
            Ok(Ok(_)) => {}
            Ok(Err(err)) => {
                last_error = Some(format!(
                    "UDP send to SQL Server Browser `{target_addr}` failed on attempt {}: {err}",
                    attempt + 1
                ));
                continue;
            }
            Err(_) => {
                last_error = Some(format!(
                    "UDP send to SQL Server Browser `{target_addr}` timed out on attempt {}",
                    attempt + 1
                ));
                break;
            }
        }

        let remaining_after_send = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining_after_send.is_zero() {
            last_error = Some(format!(
                "SQL Server Browser query to `{target_addr}` for instance `{validated_instance}` timed out"
            ));
            break;
        }
        let recv_timeout = remaining_after_send.min(BROWSER_ATTEMPT_TIMEOUT);
        match tokio::time::timeout(recv_timeout, socket.recv_from(&mut reply_buf)).await {
            Ok(Ok((len, _peer))) => {
                return parse_svr_resp_tcp_port(&reply_buf[..len], &validated_instance);
            }
            Ok(Err(err)) => {
                last_error = Some(format!(
                    "UDP recv from SQL Server Browser `{target_addr}` failed on attempt {}: {err}",
                    attempt + 1
                ));
            }
            Err(_) => {
                last_error = Some(format!(
                    "SQL Server Browser query to `{target_addr}` for instance `{validated_instance}` timed out on attempt {}",
                    attempt + 1
                ));
            }
        }
    }

    Err(browser_connection_error(last_error.unwrap_or_else(|| {
        format!(
            "SQL Server Browser query to `{host}:{browser_port}` for instance `{validated_instance}` timed out"
        )
    })))
}

/// Resolve the dynamic TCP port for `(host, instance_name)`, returning `(port, from_cache)`.
pub async fn resolve_instance_port(
    host: &str,
    instance_name: &str,
    browser_port: u16,
    timeout: Duration,
) -> Result<(u16, bool), MssqlError> {
    let validated_instance = validate_instance_name(instance_name)?;
    let key = normalize_cache_key(host, &validated_instance);
    let now = Instant::now();
    {
        let cache = cache_lock().read().unwrap_or_else(PoisonError::into_inner);
        if let Some(entry) = cache.get(&key)
            && entry.expires_at > now
        {
            return Ok((entry.port, true));
        }
    }

    let port = query_sql_browser_on_port(host, &validated_instance, browser_port, timeout).await?;
    cache_instance_port(host, &validated_instance, port);
    Ok((port, false))
}

/// Store a resolved TCP port for `(host, instance_name)` in the bounded process-local cache.
pub fn cache_instance_port(host: &str, instance_name: &str, port: u16) {
    if port == 0 {
        return;
    }
    let key = normalize_cache_key(host, instance_name);
    let now = Instant::now();
    let mut cache = cache_lock().write().unwrap_or_else(PoisonError::into_inner);
    if cache.len() >= BROWSER_CACHE_MAX_ENTRIES && !cache.contains_key(&key) {
        cache.retain(|_, entry| entry.expires_at > now);
        if cache.len() >= BROWSER_CACHE_MAX_ENTRIES {
            cache.clear();
        }
    }
    cache.insert(
        key,
        CachedBrowserPort {
            port,
            expires_at: now + BROWSER_CACHE_TTL,
        },
    );
}

/// Remove any cached dynamic TCP port for `(host, instance_name)`.
pub fn invalidate_cached_port(host: &str, instance_name: &str) {
    let key = normalize_cache_key(host, instance_name);
    let mut cache = cache_lock().write().unwrap_or_else(PoisonError::into_inner);
    cache.remove(&key);
}

/// Clear all entries from the process-local SQL Server Browser port cache.
pub fn clear_browser_cache() {
    let mut cache = cache_lock().write().unwrap_or_else(PoisonError::into_inner);
    cache.clear();
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU16, AtomicUsize, Ordering};

    use tokio::net::UdpSocket;
    use tokio::sync::RwLock as AsyncRwLock;

    use super::*;

    static CACHE_TEST_GATE: AsyncRwLock<()> = AsyncRwLock::const_new(());

    fn build_svr_resp(payload: &str) -> Vec<u8> {
        let bytes = payload.as_bytes();
        let len = u16::try_from(bytes.len()).expect("test payload fits in u16");
        let mut out = Vec::with_capacity(3 + bytes.len());
        out.push(SVR_RESP);
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(bytes);
        out
    }

    #[test]
    fn encode_unicast_instance_request_frames_valid_and_rejects_invalid() {
        let encoded = encode_unicast_instance_request("SQLEXPRESS").expect("encode SQLEXPRESS");
        assert_eq!(encoded, b"\x04SQLEXPRESS\x00");

        let trimmed =
            encode_unicast_instance_request("  SQLEXPRESS  ").expect("encode trimmed instance");
        assert_eq!(trimmed, b"\x04SQLEXPRESS\x00");

        let max_len = "A".repeat(MAX_INSTANCE_NAME_BYTES);
        assert!(encode_unicast_instance_request(&max_len).is_ok());

        let too_long = "A".repeat(MAX_INSTANCE_NAME_BYTES + 1);
        for invalid in [
            "", "   ", "SQL\0EXP", "SQL;EXP", "SQL\\EXP", "SQL\nEXP", &too_long,
        ] {
            let err = encode_unicast_instance_request(invalid)
                .expect_err("invalid instance name must fail");
            assert_eq!(err.kind, MssqlErrorKind::Interface);
        }
    }

    #[test]
    fn parse_svr_resp_tcp_port_validates_framing_instance_and_tcp_key() {
        let single = build_svr_resp(
            "ServerName;SQL01;InstanceName;SQLEXPRESS;IsClustered;No;Version;16.0.1000.6;tcp;51234;;",
        );
        assert_eq!(
            parse_svr_resp_tcp_port(&single, "sqlexpress").expect("extract dynamic port"),
            51234
        );

        let multi = build_svr_resp(
            "ServerName;SQL01;InstanceName;MSSQLSERVER;IsClustered;No;Version;16.0.1000.6;tcp;1433;;\
             ServerName;SQL01;InstanceName;Analytics;IsClustered;No;Version;16.0.1000.6;TCP;54321;;",
        );
        assert_eq!(
            parse_svr_resp_tcp_port(&multi, "ANALYTICS").expect("select matching multi-record"),
            54321
        );

        let minimal = build_svr_resp("tcp;61000;;");
        assert_eq!(
            parse_svr_resp_tcp_port(&minimal, "ANYINST").expect("parse minimal record"),
            61000
        );

        let truncated_hdr_0: &[u8] = &[];
        let truncated_hdr_1: &[u8] = &[SVR_RESP];
        let truncated_hdr_2: &[u8] = &[SVR_RESP, 0x05];
        let oversized_len = [SVR_RESP, 0x64, 0x00, b't', b'c', b'p', b';', b'1'];
        let bad_opcode = [CLNT_UCAST_INST, 0x03, 0x00, b'a', b'b', b'c'];
        let invalid_utf8 = [SVR_RESP, 0x02, 0x00, 0xFF, 0xFE];
        let spoofed_key = build_svr_resp("InstanceName;SQLEXPRESS;not_tcp;12345;;");
        let value_spoof = build_svr_resp("InstanceName;SQLEXPRESS;foo;tcp;12345;;");
        let named_pipes_only = build_svr_resp(
            "ServerName;SQL01;InstanceName;SQLEXPRESS;np;\\\\SQL01\\pipe\\sql\\query;;",
        );
        let wrong_instance = build_svr_resp("InstanceName;OTHER;tcp;1433;;");
        let zero_port = build_svr_resp("InstanceName;SQLEXPRESS;tcp;0;;");
        let signed_port = build_svr_resp("InstanceName;SQLEXPRESS;tcp;+51234;;");
        let non_numeric_port = build_svr_resp("InstanceName;SQLEXPRESS;tcp;abc;;");

        for malformed in [
            truncated_hdr_0,
            truncated_hdr_1,
            truncated_hdr_2,
            &oversized_len,
            &bad_opcode,
            &invalid_utf8,
            &spoofed_key,
            &value_spoof,
            &named_pipes_only,
            &wrong_instance,
            &zero_port,
            &signed_port,
            &non_numeric_port,
        ] {
            let err = parse_svr_resp_tcp_port(malformed, "SQLEXPRESS")
                .expect_err("malformed SVR_RESP must fail");
            assert_eq!(err.kind, MssqlErrorKind::ConnectionFailure);
            assert_eq!(err.sqlstate.as_deref(), Some("08001"));
            assert!(err.is_transient);
        }
    }

    #[tokio::test]
    async fn resolve_instance_port_caches_and_invalidates_over_loopback_udp() {
        let _guard = CACHE_TEST_GATE.read().await;
        let instance = "LOOPBACK_CACHE_TEST";
        invalidate_cached_port("127.0.0.1", instance);

        let server = UdpSocket::bind("127.0.0.1:0")
            .await
            .expect("bind loopback udp");
        let browser_port = server.local_addr().expect("local addr").port();
        let packet_count = Arc::new(AtomicUsize::new(0));
        let active_port = Arc::new(AtomicU16::new(51234));

        let srv_count = Arc::clone(&packet_count);
        let srv_port = Arc::clone(&active_port);
        let task = tokio::spawn(async move {
            let mut buf = [0_u8; 256];
            for _ in 0..2 {
                let (len, peer) = server.recv_from(&mut buf).await.expect("recv udp");
                assert_eq!(&buf[..len], b"\x04LOOPBACK_CACHE_TEST\x00");
                srv_count.fetch_add(1, Ordering::SeqCst);
                let current_port = srv_port.load(Ordering::SeqCst);
                let resp = build_svr_resp(&format!(
                    "ServerName;LOCALHOST;InstanceName;LOOPBACK_CACHE_TEST;IsClustered;No;Version;16.0.1000.6;tcp;{current_port};;"
                ));
                server.send_to(&resp, peer).await.expect("send svr_resp");
            }
        });

        let (port1, hit1) =
            resolve_instance_port("127.0.0.1", instance, browser_port, Duration::from_secs(2))
                .await
                .expect("first resolve");
        assert_eq!((port1, hit1), (51234, false));
        assert_eq!(packet_count.load(Ordering::SeqCst), 1);

        let (port2, hit2) = resolve_instance_port(
            "127.0.0.1",
            "loopback_cache_test",
            browser_port,
            Duration::from_secs(2),
        )
        .await
        .expect("cached resolve");
        assert_eq!((port2, hit2), (51234, true));
        assert_eq!(packet_count.load(Ordering::SeqCst), 1);

        active_port.store(52345, Ordering::SeqCst);
        invalidate_cached_port("127.0.0.1", instance);

        let (port3, hit3) =
            resolve_instance_port("127.0.0.1", instance, browser_port, Duration::from_secs(2))
                .await
                .expect("re-resolve after invalidation");
        assert_eq!((port3, hit3), (52345, false));
        assert_eq!(packet_count.load(Ordering::SeqCst), 2);

        task.await.expect("udp mock task completed");
        invalidate_cached_port("127.0.0.1", instance);
    }

    #[tokio::test]
    async fn query_sql_browser_times_out_cleanly_against_silent_udp_socket() {
        let _guard = CACHE_TEST_GATE.read().await;
        let silent = UdpSocket::bind("127.0.0.1:0")
            .await
            .expect("bind silent udp");
        let browser_port = silent.local_addr().expect("silent local addr").port();

        let started = Instant::now();
        let err = query_sql_browser_on_port(
            "127.0.0.1",
            "SILENT_INSTANCE",
            browser_port,
            Duration::from_millis(150),
        )
        .await
        .expect_err("silent socket must time out");
        let elapsed = started.elapsed();

        assert_eq!(err.kind, MssqlErrorKind::ConnectionFailure);
        assert_eq!(err.sqlstate.as_deref(), Some("08001"));
        assert!(err.is_transient);
        assert!(elapsed >= Duration::from_millis(120));
        assert!(elapsed < Duration::from_secs(1));
    }

    #[tokio::test]
    async fn browser_cache_bounds_capacity_and_clears_entries() {
        let _guard = CACHE_TEST_GATE.write().await;
        clear_browser_cache();

        for idx in 0..(BROWSER_CACHE_MAX_ENTRIES + 16) {
            cache_instance_port(
                "127.0.0.1",
                &format!("INST_{idx}"),
                14330 + (idx as u16 % 1000),
            );
        }

        let len_after_overflow = {
            let cache = cache_lock().read().unwrap_or_else(PoisonError::into_inner);
            cache.len()
        };
        assert!(len_after_overflow <= BROWSER_CACHE_MAX_ENTRIES);
        assert!(len_after_overflow > 0);

        clear_browser_cache();
        let len_after_clear = {
            let cache = cache_lock().read().unwrap_or_else(PoisonError::into_inner);
            cache.len()
        };
        assert_eq!(len_after_clear, 0);
    }
}
