mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use _databricks::codec::{DatabricksParameter, DatabricksQueryOptions, ResultDisposition};
use _databricks::errors::DatabricksError;
use _databricks::rest_client::{RestClientConfig, RestStatementClient};
use _databricks::rest_models::{DEFAULT_WAIT_TIMEOUT_SECS, StatementState};
use _databricks::token::TokenSource;
use serde_json::{Value, json};
use url::Url;

use common::{MockResponse, spawn_loopback, spawn_loopback_async};

fn make_config(addr: std::net::SocketAddr) -> RestClientConfig {
    RestClientConfig {
        base_url: Url::parse(&format!("http://{addr}")).expect("base url"),
        warehouse_id: "wh-test-1".to_string(),
        default_catalog: Some("main".to_string()),
        default_schema: Some("default".to_string()),
        default_wait_timeout_secs: DEFAULT_WAIT_TIMEOUT_SECS,
        default_query_timeout_ms: None,
        default_disposition: ResultDisposition::ExternalLinks,
        ca_pem: None,
        user_agent: "vertebra-databricks-test/0.1".to_string(),
    }
}

#[tokio::test]
async fn polls_pending_running_succeeded_and_tracks_active_id() {
    let poll_calls = Arc::new(AtomicUsize::new(0));
    let active_id: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let observed_during_poll: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));

    let poll_calls_bg = Arc::clone(&poll_calls);
    let active_bg = Arc::clone(&active_id);
    let observed_bg = Arc::clone(&observed_during_poll);

    let (addr, log) = spawn_loopback(move |method, path, _headers, _body| {
        if method == "POST" && path == "/api/2.0/sql/statements" {
            return MockResponse::json(
                200,
                json!({
                    "statement_id": "stmt-poll-1",
                    "status": { "state": "PENDING" }
                }),
            );
        }
        if method == "GET" && path == "/api/2.0/sql/statements/stmt-poll-1" {
            let current = active_bg
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            *observed_bg.lock().unwrap_or_else(PoisonError::into_inner) = current;

            let n = poll_calls_bg.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                return MockResponse::json(
                    200,
                    json!({
                        "statement_id": "stmt-poll-1",
                        "status": { "state": "RUNNING" }
                    }),
                );
            }
            return MockResponse::json(
                200,
                json!({
                    "statement_id": "stmt-poll-1",
                    "status": { "state": "SUCCEEDED" },
                    "manifest": {
                        "format": "ARROW_STREAM",
                        "schema": { "column_count": 1, "columns": [{ "name": "v", "type_name": "INT", "position": 0 }] },
                        "total_row_count": 0
                    }
                }),
            );
        }
        MockResponse::json(404, json!({ "message": "not found" }))
    })
    .await;

    let client = RestStatementClient::new(
        make_config(addr),
        TokenSource::from_static("test-token-placeholder".into()).unwrap(),
    )
    .expect("client");

    let opts = DatabricksQueryOptions {
        parameters: vec![DatabricksParameter {
            name: None,
            value: Some("42".into()),
            param_type: Some("INT".into()),
        }],
        ..Default::default()
    };

    let resp = client
        .submit_and_wait("SELECT ?", &opts, &active_id)
        .await
        .expect("submit_and_wait");
    assert_eq!(resp.statement_id, "stmt-poll-1");
    assert_eq!(resp.status.state, StatementState::Succeeded);
    assert_eq!(
        observed_during_poll
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_deref(),
        Some("stmt-poll-1")
    );
    assert!(
        active_id
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_none()
    );

    let reqs = log.snapshot();
    assert_eq!(reqs.len(), 3);
    let submit_json: Value = serde_json::from_slice(&reqs[0].body).expect("submit body");
    assert_eq!(submit_json["statement"], "SELECT :vtb_p0");
    assert_eq!(submit_json["on_wait_timeout"], "CONTINUE");
    assert_eq!(submit_json["wait_timeout"], "30s");
    assert_eq!(submit_json["disposition"], "EXTERNAL_LINKS");
    assert_eq!(submit_json["format"], "ARROW_STREAM");
    assert_eq!(submit_json["result_compression"], "LZ4_FRAME");
}

#[tokio::test]
async fn result_compression_400_retries_once_and_persists_flag() {
    let (addr, log) = spawn_loopback(move |method, path, _headers, body| {
        if method == "POST" && path == "/api/2.0/sql/statements" {
            let payload: Value = serde_json::from_slice(&body).unwrap_or_default();
            if payload.get("result_compression").is_some() {
                return MockResponse::json(
                    400,
                    json!({
                        "error_code": "INVALID_PARAMETER_VALUE",
                        "message": "Unknown field result_compression"
                    }),
                );
            }
            return MockResponse::json(
                200,
                json!({
                    "statement_id": "stmt-nocomp",
                    "status": { "state": "SUCCEEDED" }
                }),
            );
        }
        MockResponse::json(404, json!({}))
    })
    .await;

    let client = RestStatementClient::new(
        make_config(addr),
        TokenSource::from_static("test-token-placeholder".into()).unwrap(),
    )
    .expect("client");
    let active = Arc::new(Mutex::new(None));

    client
        .submit_and_wait("SELECT 1", &DatabricksQueryOptions::default(), &active)
        .await
        .expect("first query retries without result_compression");
    client
        .submit_and_wait("SELECT 2", &DatabricksQueryOptions::default(), &active)
        .await
        .expect("second query omits result_compression immediately");

    let reqs = log.snapshot();
    assert_eq!(reqs.len(), 3);
    let first: Value = serde_json::from_slice(&reqs[0].body).unwrap();
    let second: Value = serde_json::from_slice(&reqs[1].body).unwrap();
    let third: Value = serde_json::from_slice(&reqs[2].body).unwrap();
    assert_eq!(first["result_compression"], "LZ4_FRAME");
    assert!(second.get("result_compression").is_none());
    assert!(third.get("result_compression").is_none());
}

#[tokio::test]
async fn disposition_400_retries_once_with_inline_json_array() {
    let (addr, log) = spawn_loopback(move |method, path, _headers, body| {
        if method == "POST" && path == "/api/2.0/sql/statements" {
            let payload: Value = serde_json::from_slice(&body).unwrap_or_default();
            if payload["disposition"] == "EXTERNAL_LINKS" {
                return MockResponse::json(
                    400,
                    json!({
                        "error_code": "BAD_REQUEST",
                        "message": "Unsupported disposition EXTERNAL_LINKS"
                    }),
                );
            }
            return MockResponse::json(
                200,
                json!({
                    "statement_id": "stmt-inline-fb",
                    "status": { "state": "SUCCEEDED" }
                }),
            );
        }
        MockResponse::json(404, json!({}))
    })
    .await;

    let client = RestStatementClient::new(
        make_config(addr),
        TokenSource::from_static("test-token-placeholder".into()).unwrap(),
    )
    .expect("client");
    let active = Arc::new(Mutex::new(None));

    let resp = client
        .submit_and_wait("SELECT 1", &DatabricksQueryOptions::default(), &active)
        .await
        .expect("inline fallback");
    assert_eq!(resp.statement_id, "stmt-inline-fb");

    let reqs = log.snapshot();
    assert_eq!(reqs.len(), 2);
    let second: Value = serde_json::from_slice(&reqs[1].body).unwrap();
    assert_eq!(second["disposition"], "INLINE");
    assert_eq!(second["format"], "JSON_ARRAY");
    assert!(second.get("result_compression").is_none());
}

#[tokio::test]
async fn failed_oversized_inline_result_surfaces_api_error() {
    let (addr, _log) = spawn_loopback(move |_method, _path, _headers, _body| {
        MockResponse::json(
            200,
            json!({
                "statement_id": "stmt-too-big",
                "status": {
                    "state": "FAILED",
                    "error": {
                        "error_code": "BAD_REQUEST",
                        "message": "INLINE result exceeds 25 MiB limit",
                        "sql_state": "22000"
                    }
                }
            }),
        )
    })
    .await;

    let client = RestStatementClient::new(
        make_config(addr),
        TokenSource::from_static("test-token-placeholder".into()).unwrap(),
    )
    .expect("client");
    let active = Arc::new(Mutex::new(None));
    let opts = DatabricksQueryOptions {
        disposition: Some(ResultDisposition::Inline),
        ..Default::default()
    };

    let err = client
        .submit_and_wait("SELECT * FROM big", &opts, &active)
        .await
        .expect_err("oversized inline must fail");
    match err {
        DatabricksError::Api {
            error_code,
            message,
            sqlstate,
            statement_id,
            ..
        } => {
            assert_eq!(error_code.as_deref(), Some("BAD_REQUEST"));
            assert!(message.contains("25 MiB"));
            assert_eq!(sqlstate.as_deref(), Some("22000"));
            assert_eq!(statement_id.as_deref(), Some("stmt-too-big"));
        }
        other => panic!("expected Api error, got {other:?}"),
    }
}

#[tokio::test]
async fn cancel_and_query_timeout_post_cancel_endpoint() {
    let (addr, log) = spawn_loopback_async(move |method, path, _headers, _body| async move {
        if method == "POST" && path == "/api/2.0/sql/statements" {
            return MockResponse::json(
                200,
                json!({
                    "statement_id": "stmt-slow",
                    "status": { "state": "PENDING" }
                }),
            );
        }
        if method == "GET" && path == "/api/2.0/sql/statements/stmt-slow" {
            tokio::time::sleep(Duration::from_millis(60)).await;
            return MockResponse::json(
                200,
                json!({
                    "statement_id": "stmt-slow",
                    "status": { "state": "RUNNING" }
                }),
            );
        }
        if method == "POST" && path.ends_with("/cancel") {
            return MockResponse::json(200, json!({}));
        }
        MockResponse::json(404, json!({}))
    })
    .await;

    let client = RestStatementClient::new(
        make_config(addr),
        TokenSource::from_static("test-token-placeholder".into()).unwrap(),
    )
    .expect("client");

    client
        .cancel("stmt-explicit")
        .await
        .expect("explicit cancel");

    let active = Arc::new(Mutex::new(None));
    let opts = DatabricksQueryOptions {
        query_timeout_ms: Some(120),
        ..Default::default()
    };
    let err = client
        .submit_and_wait("SELECT SLEEP(10)", &opts, &active)
        .await
        .expect_err("must time out");
    assert!(matches!(err, DatabricksError::Timeout(_)));

    let reqs = log.snapshot();
    assert!(
        reqs.iter()
            .any(|r| r.method == "POST" && r.path == "/api/2.0/sql/statements/stmt-explicit/cancel")
    );
    assert!(
        reqs.iter()
            .any(|r| r.method == "POST" && r.path == "/api/2.0/sql/statements/stmt-slow/cancel")
    );
}

#[tokio::test]
async fn unauthorized_401_refreshes_token_once_and_succeeds() {
    let refresh_calls = Arc::new(AtomicUsize::new(0));
    let refresh_calls_cb = Arc::clone(&refresh_calls);

    let token_source = TokenSource::Custom(Arc::new(move |force_refresh: bool| {
        if force_refresh {
            refresh_calls_cb.fetch_add(1, Ordering::SeqCst);
            Ok("fresh-token-placeholder".to_string())
        } else {
            Ok("stale-token-placeholder".to_string())
        }
    }));

    let (addr, log) = spawn_loopback(move |_method, _path, headers, _body| {
        if headers.get("authorization").map(String::as_str)
            == Some("Bearer fresh-token-placeholder")
        {
            return MockResponse::json(
                200,
                json!({
                    "statement_id": "stmt-authed",
                    "status": { "state": "SUCCEEDED" }
                }),
            );
        }
        MockResponse::json(
            401,
            json!({
                "error_code": "UNAUTHENTICATED",
                "message": "expired token"
            }),
        )
    })
    .await;

    let client = RestStatementClient::new(make_config(addr), token_source).expect("client");
    let active = Arc::new(Mutex::new(None));

    let resp = client
        .submit_and_wait("SELECT 1", &DatabricksQueryOptions::default(), &active)
        .await
        .expect("should succeed after 401 refresh");
    assert_eq!(resp.statement_id, "stmt-authed");
    assert_eq!(refresh_calls.load(Ordering::SeqCst), 1);
    assert_eq!(log.len(), 2);
}
