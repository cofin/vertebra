//! Offline loopback authentication, ENCRYPT4 RSA-OAEP-SHA1, and strict TLS 1.3 scenarios.

use _sybase::client::SybaseClient;
use _sybase::config::{SybaseClientConfig, SybasePasswordEncryption, SybaseTlsMode};
use _sybase::errors::SybaseErrorKind;
use _sybase::session::SESSION_BOOTSTRAP_SQL;
use vertebra_core::tls::TlsProfile;

use crate::server::{LoopbackConfig, LoopbackServer, MockAuthMode};

#[tokio::test]
async fn plain_login_executes_session_bootstrap_sql_first() {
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

    let recorded = srv.recorded_batches();
    assert_eq!(
        recorded.first().map(String::as_str),
        Some(format!("LANG:{SESSION_BOOTSTRAP_SQL}").as_str())
    );
    client.close().await.expect("close");
}

#[tokio::test]
async fn encrypt4_login_decrypts_nonce_password_and_32_byte_symkey_without_plaintext_login() {
    let srv = LoopbackServer::start(LoopbackConfig {
        auth_mode: MockAuthMode::Encrypt4,
        expected_password: "TopSecretSybase!99".to_string(),
        ..LoopbackConfig::default()
    })
    .await;

    let cfg = SybaseClientConfig {
        host: "127.0.0.1".to_string(),
        port: srv.port(),
        password: "TopSecretSybase!99".to_string(),
        password_encryption: SybasePasswordEncryption::Required,
        ..SybaseClientConfig::default()
    };
    let client = SybaseClient::new(cfg).expect("client");
    client.connect().await.expect("encrypt4 connect succeeds");

    let snap = srv.snapshot();
    assert_eq!(snap.raw_login_packets.len(), 1);
    assert!(
        !snap.raw_login_packets[0]
            .windows(b"TopSecretSybase!99".len())
            .any(|w| w == b"TopSecretSybase!99"),
        "TDS_LOGIN must not carry plaintext password under ENCRYPT4"
    );

    let nonce = snap.challenge_nonce.expect("nonce");
    let mut expected_pwd = nonce.clone();
    expected_pwd.extend_from_slice(b"TopSecretSybase!99");
    assert_eq!(
        snap.decrypted_logpwd.as_deref(),
        Some(expected_pwd.as_slice())
    );
    assert_eq!(
        snap.decrypted_rempwd.as_deref(),
        Some(expected_pwd.as_slice())
    );

    let symkey = snap.decrypted_symkey.expect("symkey");
    assert_eq!(symkey.len(), nonce.len() + 32);
    assert_eq!(&symkey[..nonce.len()], nonce.as_slice());

    client.close().await.expect("close");
}

#[tokio::test]
async fn encrypt3_login_decrypts_nonce_password_without_symkey() {
    let srv = LoopbackServer::start(LoopbackConfig {
        auth_mode: MockAuthMode::Encrypt3,
        expected_password: "TopSecretSybase!99".to_string(),
        ..LoopbackConfig::default()
    })
    .await;

    let cfg = SybaseClientConfig {
        host: "127.0.0.1".to_string(),
        port: srv.port(),
        password: "TopSecretSybase!99".to_string(),
        password_encryption: SybasePasswordEncryption::Required,
        ..SybaseClientConfig::default()
    };
    let client = SybaseClient::new(cfg).expect("client");
    client.connect().await.expect("encrypt3 connect succeeds");

    let snap = srv.snapshot();
    assert_eq!(snap.raw_login_packets.len(), 1);
    assert!(snap.decrypted_symkey.is_none());
    let nonce = snap.challenge_nonce.expect("nonce");
    let mut expected_pwd = nonce;
    expected_pwd.extend_from_slice(b"TopSecretSybase!99");
    assert_eq!(
        snap.decrypted_logpwd.as_deref(),
        Some(expected_pwd.as_slice())
    );
    client.close().await.expect("close");
}

#[tokio::test]
async fn offer_encrypt2_returns_operational_error() {
    let srv = LoopbackServer::start(LoopbackConfig {
        auth_mode: MockAuthMode::OfferEncrypt2,
        ..LoopbackConfig::default()
    })
    .await;

    let cfg = SybaseClientConfig {
        host: "127.0.0.1".to_string(),
        port: srv.port(),
        password_encryption: SybasePasswordEncryption::Required,
        ..SybaseClientConfig::default()
    };
    let client = SybaseClient::new(cfg).expect("client");
    let err = client.connect().await.unwrap_err();
    assert_eq!(err.kind, SybaseErrorKind::Operational);
}

#[tokio::test]
async fn required_password_encryption_fails_closed_against_plain_server() {
    let srv = LoopbackServer::start(LoopbackConfig {
        auth_mode: MockAuthMode::Plain,
        ..LoopbackConfig::default()
    })
    .await;

    let cfg = SybaseClientConfig {
        host: "127.0.0.1".to_string(),
        port: srv.port(),
        password_encryption: SybasePasswordEncryption::Required,
        ..SybaseClientConfig::default()
    };
    let client = SybaseClient::new(cfg).expect("client");
    let err = client.connect().await.unwrap_err();
    assert_eq!(err.kind, SybaseErrorKind::Operational);
    assert!(
        err.message
            .contains("did not negotiate password encryption")
    );
}

#[tokio::test]
async fn wrong_password_under_encrypt4_returns_eed_4002_operational_error() {
    let srv = LoopbackServer::start(LoopbackConfig {
        auth_mode: MockAuthMode::Encrypt4,
        expected_password: "correct-password".to_string(),
        ..LoopbackConfig::default()
    })
    .await;

    let cfg = SybaseClientConfig {
        host: "127.0.0.1".to_string(),
        port: srv.port(),
        password: "wrong-password".to_string(),
        password_encryption: SybasePasswordEncryption::Required,
        ..SybaseClientConfig::default()
    };
    let client = SybaseClient::new(cfg).expect("client");
    let err = client.connect().await.unwrap_err();
    assert_eq!(err.kind, SybaseErrorKind::Operational);
    assert_eq!(err.vendor_code, Some(4002));
}

#[tokio::test]
async fn strict_tls13_connects_with_rcgen_ca_and_fails_without_ca() {
    let srv = LoopbackServer::start(LoopbackConfig {
        auth_mode: MockAuthMode::Plain,
        tls: true,
        ..LoopbackConfig::default()
    })
    .await;
    let ca_pem = srv.ca_pem().expect("ca pem").to_vec();

    let mut ok_cfg = SybaseClientConfig::from_dsn(&format!(
        "sybases://sa@127.0.0.1:{}/master?tls_profile=strict&password_encryption=disabled",
        srv.port()
    ))
    .expect("strict dsn");
    ok_cfg.tls_mode = SybaseTlsMode::VerifyFull;
    ok_cfg.tls_profile = TlsProfile::Strict;
    ok_cfg.server_name = Some("localhost".to_string());
    ok_cfg.ca_pem = Some(ca_pem);

    let ok_client = SybaseClient::new(ok_cfg).expect("client");
    ok_client
        .connect()
        .await
        .expect("strict TLS 1.3 connects with CA");
    assert!(ok_client.ping().await.expect("ping over TLS"));
    ok_client.close().await.expect("close");

    let mut no_ca_cfg = SybaseClientConfig::from_dsn(&format!(
        "sybases://sa@127.0.0.1:{}/master?tls_profile=strict&password_encryption=disabled",
        srv.port()
    ))
    .expect("no-ca dsn");
    no_ca_cfg.server_name = Some("localhost".to_string());
    let fail_client = SybaseClient::new(no_ca_cfg).expect("fail client");
    let err = fail_client.connect().await.unwrap_err();
    assert_eq!(err.kind, SybaseErrorKind::ConnectionFailure);
}

#[tokio::test]
async fn reject_plain_mode_returns_eed_4002_operational_error() {
    let srv = LoopbackServer::start(LoopbackConfig {
        auth_mode: MockAuthMode::RejectPlain,
        ..LoopbackConfig::default()
    })
    .await;

    let cfg = SybaseClientConfig {
        host: "127.0.0.1".to_string(),
        port: srv.port(),
        password_encryption: SybasePasswordEncryption::Disabled,
        ..SybaseClientConfig::default()
    };
    let client = SybaseClient::new(cfg).expect("client");
    let err = client.connect().await.unwrap_err();
    assert_eq!(err.kind, SybaseErrorKind::Operational);
    assert_eq!(err.vendor_code, Some(4002));
}
