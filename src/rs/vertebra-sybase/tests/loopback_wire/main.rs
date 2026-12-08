//! Offline loopback TDS 5.0 wire integration test suite for `vertebra-sybase`.

mod auth_tls;
mod query_cancel;
mod server;

use _sybase::client::SybaseClient;
use _sybase::config::{SybaseClientConfig, SybasePasswordEncryption};
use _sybase::session::SESSION_BOOTSTRAP_SQL;

use crate::server::{LoopbackConfig, LoopbackServer, MockAuthMode};

#[tokio::test]
async fn smoke_plain_login_runs_bootstrap_and_select_one() {
    let srv = LoopbackServer::start(LoopbackConfig {
        auth_mode: MockAuthMode::Plain,
        ..LoopbackConfig::default()
    })
    .await;

    let cfg = SybaseClientConfig {
        host: "127.0.0.1".to_string(),
        port: srv.port(),
        database: "master".to_string(),
        password_encryption: SybasePasswordEncryption::Disabled,
        ..SybaseClientConfig::default()
    };
    let client = SybaseClient::new(cfg).expect("client");
    client.connect().await.expect("connect");
    assert!(client.ping().await.expect("ping"));

    let recorded = srv.recorded_batches();
    assert!(!recorded.is_empty());
    assert_eq!(recorded[0], format!("LANG:{SESSION_BOOTSTRAP_SQL}"));
    assert!(recorded.iter().any(|s| s == "LANG:SELECT 1"));

    client.close().await.expect("close");
    drop(srv);
}
