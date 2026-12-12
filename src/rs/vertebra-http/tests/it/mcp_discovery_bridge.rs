use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http::{Method, StatusCode};
use tokio_util::sync::CancellationToken;
use vertebra_core::bridge::{
    DiscoveryUpdate, SHM_DISCOVERY_CHANNEL, encode_shm_discovery_publish,
    encode_shm_discovery_withdraw,
};
#[cfg(unix)]
use vertebra_core::bridge::{
    encode_shm_discovery_publish_overflow, encode_shm_discovery_publish_payload,
};
use vertebra_core::broker::ShmLeaseTable;
use vertebra_core::shm::ShmRegion;
#[cfg(unix)]
use vertebra_core::transport::ring_pair::MAX_OVERFLOW_RESPONSE_SIZE;
use vertebra_core::util::sha256_hex;
use vertebra_http::discovery::{
    DiscoveryDocument, DiscoveryOutcome, DiscoveryResponse, WellKnownDiscoveryCache,
    is_excluded_from_spa_fallback, is_excluded_from_spa_fallback_custom,
};
use vertebra_http::mcp_bridge::extract_mcp_observability_headers;

fn document(path: &str, body: &'static [u8], headers: &[(&str, &str)]) -> DiscoveryDocument {
    DiscoveryDocument {
        path: path.to_owned(),
        body: Bytes::from_static(body),
        headers: headers
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect(),
        ..DiscoveryDocument::default()
    }
}

fn expect_served(outcome: DiscoveryOutcome) -> DiscoveryResponse {
    match outcome {
        DiscoveryOutcome::Served(resp) => resp,
        other => panic!("expected DiscoveryOutcome::Served, got {other:?}"),
    }
}

#[test]
fn test_well_known_discovery_cache_etag_and_304() {
    let cache = WellKnownDiscoveryCache::new();
    let agent_body = br#"{"name":"vertebra-agent","version":"1.0"}"#;
    for (path, body, headers) in [
        (
            "/.well-known/agent-card.json",
            &agent_body[..],
            vec![("a2a-version", "1.0")],
        ),
        (
            "/.well-known/mcp.json",
            &br#"{"protocolVersion":"2026-07-28"}"#[..],
            vec![("mcp-protocol-version", "2026-07-28")],
        ),
        (
            "/.well-known/oauth-protected-resource",
            &br#"{"resource":"https://api.example.com/mcp"}"#[..],
            Vec::new(),
        ),
    ] {
        cache
            .register_document(document(path, body, &headers))
            .expect("valid discovery document");
    }

    let resp_200 =
        expect_served(cache.resolve_outcome(&Method::GET, "/.well-known/agent-card.json", None));
    assert_eq!(resp_200.status, StatusCode::OK);
    assert_eq!(resp_200.headers.get("a2a-version").unwrap(), "1.0");
    let etag = resp_200
        .headers
        .get("etag")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let expected_etag = format!("\"{}\"", sha256_hex(agent_body));
    assert_eq!(etag.len(), 66);
    assert_eq!(etag, expected_etag);

    let list_match = format!("\"other\", {etag}");
    for inm in [etag.as_str(), "*", list_match.as_str()] {
        let resp_304 = expect_served(cache.resolve_outcome(
            &Method::GET,
            "//.well-known//agent-card.json/",
            Some(inm),
        ));
        assert_eq!(resp_304.status, StatusCode::NOT_MODIFIED);
        assert!(resp_304.body.is_empty());
        assert_eq!(
            resp_304.headers.get("etag").unwrap(),
            expected_etag.as_str()
        );
    }

    let mcp_200 = expect_served(cache.resolve_outcome(&Method::GET, "/.well-known/mcp.json", None));
    assert_eq!(
        mcp_200.headers.get("mcp-protocol-version").unwrap(),
        "2026-07-28"
    );
}

#[test]
fn test_well_known_discovery_cache_custom_version() {
    let cache = WellKnownDiscoveryCache::new();
    cache
        .register_document(document(
            "/.well-known/mcp.json",
            br#"{"v":"next"}"#,
            &[("mcp-protocol-version", "2026-10-01")],
        ))
        .expect("valid discovery document");
    let resp = expect_served(cache.resolve_outcome(&Method::GET, "/.well-known/mcp.json", None));
    assert_eq!(resp.status, StatusCode::OK);
    assert_eq!(
        resp.headers.get("mcp-protocol-version").unwrap(),
        "2026-10-01"
    );
}

#[test]
fn test_spa_fallback_exclusions_for_agent_routes() {
    assert!(is_excluded_from_spa_fallback(
        "/.well-known/agent-card.json"
    ));
    assert!(is_excluded_from_spa_fallback("/.well-known/mcp.json"));
    assert!(is_excluded_from_spa_fallback("/mcp"));
    assert!(is_excluded_from_spa_fallback("/mcp/messages"));
    assert!(is_excluded_from_spa_fallback("/a2a"));
    assert!(is_excluded_from_spa_fallback("/a2a/tasks"));
    assert!(!is_excluded_from_spa_fallback("/dashboard/settings"));

    let custom = ["/custom-api", "/internal"];
    assert!(is_excluded_from_spa_fallback_custom(
        "/custom-api/v1",
        &custom
    ));
    assert!(is_excluded_from_spa_fallback_custom("/internal", &custom));
    assert!(!is_excluded_from_spa_fallback_custom("/public", &custom));
}

#[test]
fn test_extract_mcp_observability_headers() {
    let payload = br#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"query_schema","arguments":{"table":"orders"}}}"#;
    let obs = extract_mcp_observability_headers(payload).expect("valid jsonrpc");
    assert_eq!(obs.mcp_method.as_deref(), Some("tools/call"));
    assert_eq!(obs.mcp_name.as_deref(), Some("query_schema"));

    let notification = br#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#;
    let obs_notif = extract_mcp_observability_headers(notification).expect("valid json");
    assert_eq!(
        obs_notif.mcp_method.as_deref(),
        Some("notifications/initialized")
    );
    assert_eq!(obs_notif.mcp_name, None);

    assert_eq!(extract_mcp_observability_headers(b"{invalid"), None);
}

fn lease_table() -> Arc<ShmLeaseTable> {
    let size = ShmLeaseTable::required_size_with_statements(4, 2, 16);
    let region = ShmRegion::create(size).expect("shm region");
    Arc::new(ShmLeaseTable::init_in_region_with_statements(region, 4, 2, 16).unwrap())
}

async fn await_fallback(cache: &WellKnownDiscoveryCache, path: &str) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while !matches!(
            cache.resolve_outcome(&Method::GET, path, None),
            DiscoveryOutcome::FallbackToWorker
        ) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("document moved to FallbackToWorker within 2 s");
}

async fn await_served_body(
    cache: &WellKnownDiscoveryCache,
    path: &str,
    expected_body: &[u8],
) -> DiscoveryResponse {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let DiscoveryOutcome::Served(resp) = cache.resolve_outcome(&Method::GET, path, None)
                && resp.body.as_ref() == expected_body
            {
                return resp;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("published document served within 2 s")
}

#[tokio::test]
async fn shm_discovery_forwarder_handles_withdraw_and_inline_publish() {
    const CARD: &str = "/mcp/server-card";
    const MARKER: &str = "/.well-known/mcp.json";
    let cache = Arc::new(WellKnownDiscoveryCache::new());
    for (path, etag) in [(CARD, "\"card-new\""), (MARKER, "\"marker-1\"")] {
        cache
            .register_document(DiscoveryDocument {
                etag: etag.to_owned(),
                ..document(path, b"{}", &[])
            })
            .unwrap();
    }
    let table = lease_table();
    let shutdown = CancellationToken::new();
    let forwarder = cache.spawn_shm_withdraw_forwarder(Arc::clone(&table), shutdown.clone());

    let stale = encode_shm_discovery_withdraw(CARD, "\"card-old\"").unwrap();
    assert!(table.publish_channel(SHM_DISCOVERY_CHANNEL, &stale, 1, None));
    assert!(table.publish_channel(SHM_DISCOVERY_CHANNEL, b"\xff", 2, None));
    let marker = encode_shm_discovery_withdraw(MARKER, "\"marker-1\"").unwrap();
    assert!(table.publish_channel(SHM_DISCOVERY_CHANNEL, &marker, 3, None));
    await_fallback(&cache, MARKER).await;
    assert!(cache.may_serve(MARKER));
    assert!(matches!(
        cache.resolve_outcome(&Method::GET, CARD, None),
        DiscoveryOutcome::Served(_)
    ));

    let matching = encode_shm_discovery_withdraw(CARD, "\"card-new\"").unwrap();
    assert!(table.publish_channel(SHM_DISCOVERY_CHANNEL, &matching, 4, None));
    await_fallback(&cache, CARD).await;
    assert!(cache.may_serve(CARD));

    let updated_body = br#"{"name":"vertebra","rev":2}"#;
    let inline = encode_shm_discovery_publish(&DiscoveryUpdate {
        path: CARD.to_owned(),
        body: Bytes::from_static(updated_body),
        content_type: "application/json".to_owned(),
        etag: String::new(),
        headers: vec![("x-source".to_owned(), "shm-inline".to_owned())],
        preflight_headers: Vec::new(),
    })
    .unwrap();
    assert!(table.publish_channel(SHM_DISCOVERY_CHANNEL, &inline, 5, None));
    let served = await_served_body(&cache, CARD, updated_body).await;
    let expected_etag = format!("\"{}\"", sha256_hex(updated_body));
    assert_eq!(served.headers.get("etag").unwrap(), expected_etag.as_str());
    assert_eq!(served.headers.get("x-source").unwrap(), "shm-inline");

    shutdown.cancel();
    forwarder.await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn shm_discovery_forwarder_handles_overflow_publish_and_errors() {
    const LARGE_PATH: &str = "/.well-known/agent-card.json";
    const MARKER: &str = "/.well-known/marker.json";
    let cache = Arc::new(WellKnownDiscoveryCache::new());
    cache
        .register_document(DiscoveryDocument {
            etag: "\"m1\"".to_owned(),
            ..document(MARKER, b"{}", &[])
        })
        .unwrap();

    let table = lease_table();
    let shutdown = CancellationToken::new();
    let forwarder = cache.spawn_shm_withdraw_forwarder(Arc::clone(&table), shutdown.clone());

    let large_body = Bytes::from(format!(r#"{{"capabilities":"{}"}}"#, "x".repeat(1024)));
    let expected_etag = format!("\"{}\"", sha256_hex(&large_body));
    let update = DiscoveryUpdate {
        path: LARGE_PATH.to_owned(),
        body: large_body.clone(),
        content_type: "application/json".to_owned(),
        etag: String::new(),
        headers: vec![("a2a-version".to_owned(), "1.0".to_owned())],
        preflight_headers: Vec::new(),
    };
    let payload = encode_shm_discovery_publish_payload(&update).unwrap();
    assert!(payload.len() > 512);

    let (shm_name, mut region) = ShmRegion::create_overflow_region("ds", payload.len()).unwrap();
    // SAFETY: exclusive write into a newly allocated overflow region of at least `payload.len()` bytes.
    unsafe {
        region.as_mut_slice()[..payload.len()].copy_from_slice(&payload);
    }
    drop(region);

    let overflow_frame = encode_shm_discovery_publish_overflow(&shm_name, payload.len()).unwrap();
    assert!(table.publish_channel(SHM_DISCOVERY_CHANNEL, &overflow_frame, 1, None));

    let served = await_served_body(&cache, LARGE_PATH, &large_body).await;
    assert_eq!(served.headers.get("etag").unwrap(), expected_etag.as_str());
    assert_eq!(served.headers.get("a2a-version").unwrap(), "1.0");
    assert!(
        ShmRegion::open_named(&shm_name, payload.len()).is_err(),
        "overflow SHM region must be unlinked after consumption"
    );

    let (oversized_name, oversized_region) = ShmRegion::create_overflow_region("ds", 64).unwrap();
    drop(oversized_region);
    let oversized_frame =
        encode_shm_discovery_publish_overflow(&oversized_name, MAX_OVERFLOW_RESPONSE_SIZE + 1)
            .unwrap();
    assert!(table.publish_channel(SHM_DISCOVERY_CHANNEL, &oversized_frame, 2, None));

    let (corrupt_name, mut corrupt_region) = ShmRegion::create_overflow_region("ds", 64).unwrap();
    // SAFETY: exclusive write into a newly allocated overflow region of at least 64 bytes.
    unsafe {
        corrupt_region.as_mut_slice()[..16].fill(0xff);
    }
    drop(corrupt_region);
    let corrupt_frame = encode_shm_discovery_publish_overflow(&corrupt_name, 16).unwrap();
    assert!(table.publish_channel(SHM_DISCOVERY_CHANNEL, &corrupt_frame, 3, None));

    let marker_withdraw = encode_shm_discovery_withdraw(MARKER, "\"m1\"").unwrap();
    assert!(table.publish_channel(SHM_DISCOVERY_CHANNEL, &marker_withdraw, 4, None));
    await_fallback(&cache, MARKER).await;

    assert!(
        ShmRegion::open_named(&oversized_name, 64).is_err(),
        "oversized overflow SHM region must be unlinked"
    );
    assert!(
        ShmRegion::open_named(&corrupt_name, 16).is_err(),
        "corrupt overflow SHM region must be unlinked"
    );
    let still_served = expect_served(cache.resolve_outcome(&Method::GET, LARGE_PATH, None));
    assert_eq!(still_served.body, large_body);

    shutdown.cancel();
    forwarder.await.unwrap();
}

#[tokio::test]
async fn shm_withdraw_forwarder_stops_on_shutdown() {
    let cache = Arc::new(WellKnownDiscoveryCache::new());
    let shutdown = CancellationToken::new();
    let forwarder = cache.spawn_shm_withdraw_forwarder(lease_table(), shutdown.clone());
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(1), forwarder)
        .await
        .expect("forwarder exits after cancel")
        .unwrap();
}
