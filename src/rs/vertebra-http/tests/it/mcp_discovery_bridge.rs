use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http::{Method, StatusCode};
use tokio_util::sync::CancellationToken;
use vertebra_core::bridge::{SHM_DISCOVERY_CHANNEL, encode_shm_discovery_frame};
use vertebra_core::broker::ShmLeaseTable;
use vertebra_core::shm::ShmRegion;
use vertebra_http::discovery::{
    DiscoveryDocument, WellKnownDiscoveryCache, is_excluded_from_spa_fallback,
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

#[test]
fn test_well_known_discovery_cache_etag_and_304() {
    let cache = WellKnownDiscoveryCache::new();
    for (path, body, headers) in [
        (
            "/.well-known/agent-card.json",
            &br#"{"name":"vertebra-agent","version":"1.0"}"#[..],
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

    let resp_200 = cache
        .serve(&Method::GET, "/.well-known/agent-card.json", None)
        .expect("agent card should be cached");
    assert_eq!(resp_200.status, StatusCode::OK);
    assert_eq!(resp_200.headers.get("a2a-version").unwrap(), "1.0");
    let etag = resp_200
        .headers
        .get("etag")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();

    let resp_304 = cache
        .serve(&Method::GET, "/.well-known/agent-card.json", Some(&etag))
        .expect("agent card 304");
    assert_eq!(resp_304.status, StatusCode::NOT_MODIFIED);
    assert!(resp_304.body.is_empty());

    let mcp_200 = cache
        .serve(&Method::GET, "/.well-known/mcp.json", None)
        .expect("mcp manifest should be cached");
    assert_eq!(
        mcp_200.headers.get("mcp-protocol-version").unwrap(),
        "2026-07-28"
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

#[tokio::test]
async fn shm_withdraw_forwarder_removes_changed_document() {
    const CARD: &str = "/mcp/server-card";
    let cache = Arc::new(WellKnownDiscoveryCache::new());
    cache
        .register_document(DiscoveryDocument {
            etag: "\"card-1\"".to_owned(),
            ..document(CARD, b"{}", &[])
        })
        .unwrap();
    let table = lease_table();
    let shutdown = CancellationToken::new();
    let forwarder = cache.spawn_shm_withdraw_forwarder(Arc::clone(&table), shutdown.clone());

    let same = encode_shm_discovery_frame(CARD, "\"card-1\"").unwrap();
    assert!(table.publish_channel(SHM_DISCOVERY_CHANNEL, &same, 1, None));
    assert!(table.publish_channel(SHM_DISCOVERY_CHANNEL, b"\xff", 2, None));
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(cache.serve(&Method::GET, CARD, None).is_some());

    let changed = encode_shm_discovery_frame(CARD, "\"card-2\"").unwrap();
    assert!(table.publish_channel(SHM_DISCOVERY_CHANNEL, &changed, 3, None));
    tokio::time::timeout(Duration::from_secs(1), async {
        while cache.may_serve(CARD) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("changed document withdrawn within 1 s");
    assert!(cache.serve(&Method::GET, CARD, None).is_none());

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
