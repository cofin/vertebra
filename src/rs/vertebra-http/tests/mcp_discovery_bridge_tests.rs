use bytes::Bytes;
use http::{Method, StatusCode};
use vertebra_http::discovery::{
    DiscoveryDocument, WellKnownDiscoveryCache, is_excluded_from_spa_fallback,
    is_excluded_from_spa_fallback_custom,
};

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
fn test_well_known_discovery_cache_custom_version() {
    let cache = WellKnownDiscoveryCache::new();
    cache
        .register_document(document(
            "/.well-known/mcp.json",
            br#"{"v":"next"}"#,
            &[("mcp-protocol-version", "2026-10-01")],
        ))
        .expect("valid discovery document");
    let resp = cache
        .serve(&Method::GET, "/.well-known/mcp.json", None)
        .expect("mcp manifest with custom version");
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
