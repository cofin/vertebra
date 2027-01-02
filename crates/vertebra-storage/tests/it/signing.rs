use crate::TEST_OCI_RSA_PEM;
use _storage::signing::{
    AzureSasConfig, GcsSignConfig, HmacSigner, S3SignConfig, sign_gcs_v4_iam_url,
};
use _storage::store::ObjectStoreEngine;
use std::collections::HashMap;
use tempfile::TempDir;

#[test]
fn test_hmac_and_s3_v4_signing_and_verification() {
    let signer = HmacSigner::new(b"super-secret-signing-key-32bytes");
    let signed = signer
        .sign_url(
            "https://cdn.example.com/assets/logo.png",
            "GET",
            3600,
            1_700_000_000,
        )
        .expect("sign hmac");
    assert!(
        signer
            .verify_url(&signed, "GET", 1_700_000_100)
            .expect("verify valid hmac")
    );
    assert!(
        !signer
            .verify_url(&signed, "GET", 1_700_004_000)
            .expect("verify expired hmac")
    );
    let swapped_host = signed.replace("cdn.example.com", "evil.example.com");
    assert!(
        !signer
            .verify_url(&swapped_host, "GET", 1_700_000_100)
            .expect("reject tampered host")
    );
    let appended_query = format!("{signed}&extra=1");
    assert!(
        !signer
            .verify_url(&appended_query, "GET", 1_700_000_100)
            .expect("reject tampered query")
    );

    let downgraded_scheme = signed.replacen("https://", "http://", 1);
    assert!(
        !signer
            .verify_url(&downgraded_scheme, "GET", 1_700_000_100)
            .expect("reject https to http downgrade")
    );

    let with_userinfo = signed.replacen("https://", "https://evil:pw@", 1);
    assert!(
        !signer
            .verify_url(&with_userinfo, "GET", 1_700_000_100)
            .expect("reject injected userinfo")
    );
    assert!(
        signer
            .sign_url(
                "https://evil:pw@cdn.example.com/assets/logo.png",
                "GET",
                3600,
                1_700_000_000,
            )
            .is_err()
    );
    assert!(
        signer
            .sign_url(
                "https://evil@cdn.example.com/assets/logo.png",
                "GET",
                3600,
                1_700_000_000,
            )
            .is_err()
    );

    let with_fragment = format!("{signed}#frag");
    assert!(
        !signer
            .verify_url(&with_fragment, "GET", 1_700_000_100)
            .expect("reject fragment")
    );
    assert!(
        signer
            .sign_url(
                "https://cdn.example.com/assets/logo.png#frag",
                "GET",
                3600,
                1_700_000_000,
            )
            .is_err()
    );

    for bad_method in ["", "GET\n", "GET\r\nX-Inject: 1", "GET\0", " GET", "G ET"] {
        assert!(
            signer
                .sign_url(
                    "https://cdn.example.com/assets/logo.png",
                    bad_method,
                    3600,
                    1_700_000_000,
                )
                .is_err(),
            "sign_url must reject invalid method {bad_method:?}"
        );
        assert!(
            !signer
                .verify_url(&signed, bad_method, 1_700_000_100)
                .expect("verify_url rejects invalid method"),
            "verify_url must return false for invalid method {bad_method:?}"
        );
    }

    assert!(
        signer
            .sign_url(
                "ftp://cdn.example.com/assets/logo.png",
                "GET",
                3600,
                1_700_000_000,
            )
            .is_err()
    );
    let ftp_signed = signed.replacen("https://", "ftp://", 1);
    assert!(
        !signer
            .verify_url(&ftp_signed, "GET", 1_700_000_100)
            .expect("reject non-http scheme")
    );

    let s3_cfg = S3SignConfig {
        bucket: "artifacts".to_string(),
        region: "us-east-1".to_string(),
        access_key_id: "AKIAIOSFODNN7EXAMPLE".to_string(),
        secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_string(),
        session_token: None,
        endpoint: Some("https://s3.us-east-1.amazonaws.com".to_string()),
        virtual_hosted_style: false,
    };
    let presigned = s3_cfg
        .sign_v4_url("GET", "models/v1/weights.safetensors", 900, 1_700_000_000)
        .expect("s3 v4 presign");
    assert!(presigned.contains("X-Amz-Algorithm=AWS4-HMAC-SHA256"));
    assert!(
        s3_cfg
            .verify_v4_url("GET", &presigned, 1_700_000_100)
            .expect("s3 v4 verify")
    );
}

#[tokio::test]
async fn test_gcs_v4_keyless_iam_signblob_fallback() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock iam");
    let addr = listener.local_addr().expect("local addr");

    let server = tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        if let Ok((mut socket, _)) = listener.accept().await {
            let mut buf = vec![0u8; 4096];
            let _ = socket.read(&mut buf).await;
            let body = r#"{"keyId":"key-1","signedBlob":"ZGVhZGJlZWZjYWZl"}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = socket.write_all(resp.as_bytes()).await;
        }
    });

    let gcs_cfg = GcsSignConfig {
        bucket: "ml-bundles".to_string(),
        service_account_email: "runner@project.iam.gserviceaccount.com".to_string(),
        private_key_pem: None,
        access_token: Some("mock-oauth-token".to_string()),
        endpoint: None,
        kms_key_name: None,
    };
    let iam_base = format!("http://{addr}");
    let url = sign_gcs_v4_iam_url(
        &gcs_cfg,
        None,
        None,
        "GET",
        "checkpoints/step-100.pt",
        600,
        1_700_000_000,
        &iam_base,
    )
    .await
    .expect("gcs keyless signBlob");
    assert!(url.contains("X-Goog-Algorithm=GOOG4-RSA-SHA256"));
    assert!(url.contains("X-Goog-Signature=646561646265656663616665"));
    server.await.expect("mock server task");
}

#[tokio::test]
async fn gcs_v4_presign_auto_local_rsa_from_adc_service_account_zero_rtt() {
    use aws_lc_rs::rsa::KeyPair as RsaKeyPair;
    use aws_lc_rs::signature::{KeyPair as _, ParsedPublicKey, RSA_PKCS1_2048_8192_SHA256};
    use rustls::pki_types::PrivateKeyDer;
    use vertebra_core::util::sha256_hex;

    let pem = concat!(
        "-----BEGIN PRIVATE KEY-----\n",
        "MIIEvgIBADANBgkqhkiG9w0BAQEFAASCBKgwggSkAgEAAoIBAQDJTl8KiBfisWRw\n",
        "nP4tfbLiOa0io1rTfTen2IIYQgek3ET1isNNTWqeWSaD8mzOrVlLZlAaDZopzq4Z\n",
        "jzLNq9uwIDWPuCzZIVMIAGDpcI+cAuofDs9FGRh3x5fO78Z0ch4tfwAh3SZpcu4P\n",
        "LqPpU1FwvhfHftK5UdM0LHW57xhPPzu+lfVuBH8fRULmrqQJvDpcwb0QZtHCTs/z\n",
        "VWbLGhl1XCLUEI/95CnOVctJHeckgJL5chUXxDoXpZGyFfv8qz832BgO3LN7Hnn1\n",
        "w9gLsidb94Bmq/kA49esiXDECgcBSRgZmpYSOZOwibU9RI3nFtNGb6IpGiXhiqI9\n",
        "ci5V3jtFAgMBAAECggEAAN/7ltGaSqh3xdB5tUlUQiEjhMQTGTHm+N2tuCA4FH8k\n",
        "zL4XILBbjhAAgB2uQNvrY290Frm94gA2s5s2CpRGiTdT4pWABoGRTz1HE5r6sJls\n",
        "v7SLgn96ekW+i2DCW9gMZOXOhDw3F/9/q3yXWwzjjKyhyFpLSQNVnBXqb5m1lwXy\n",
        "M9Eej90qFDr3Or+Y+Met0LEvt3E+tYuPjVlLTmQFjZOTCB/Kqudq3mkUG8G9cV6Y\n",
        "YNN+RXjsHj7xsL3Rp+V6vua3B3hWjSnsqpl1u0CD0fBDOrbie2yCmK4n7C/0Hi7H\n",
        "wwZoSGXR+y0hdMEXuZXX0iXjv3pFBvr7+RQwxWggAQKBgQDo8f2xFAUIUVH7t6Rm\n",
        "nSN2XbVqOl2vdR47yoYS5HOxjgQtmgMqHQ4eusVIVirSStyGMs49ZtVGiL4cYqxs\n",
        "vECXDHyiL3dPCcSS8MkzYcGv5QjXsuQLHvp4my2REWNB9RVCADslTIetMEFoFm0T\n",
        "GvQz+RMvyJoGZl26mchwFGldRQKBgQDdOsGlqtjSc+TQ5q5YtZ0+phIzPZ1usbN4\n",
        "qdjEYp5SCGNU2/AFayqKSPgD/ulMtdiXzA2qK4I9h5xmRE/A/FJVhW66S29+6CAP\n",
        "/EGtfAYdFozsaZpjxCpYszagGVBnvViv9Y4KWUeyhN1lwfkbTLZ0jIiICt4Vp3Ci\n",
        "5k6Vp2RGAQKBgA/6IQtXMy0p3rSkGNuM5ZTFwp6hmDFjmApDzsRW9PR1qCW0jYkC\n",
        "6ygCaWuXtWItDkkKDQk7F1+6G0f5IJhopQl3Ksk49jbulZP6feJPTyiQTfX1aBy3\n",
        "KDjDc/GiPquUcrvPJj9dq2Seja3k8+A+lgdGiyFY4e+Ub9NPnubJD5z9AoGBALeA\n",
        "2kmpykne2eixv+JTWwgxRp18OU8tVTn8YJKdXsear5IfERvdhZ7I4fimhCweFnfr\n",
        "SVZi2phhGUj21tS0NzM7B9q9YdF5h8barjvRyVxtbR1YhzjD6YBDv0bTWI+ETsE9\n",
        "xMEuxzr73I1gdVnAqwNH4qQ9p3N8vQBSWtLl01YBAoGBAND7MuyVNdG+9pGItdFt\n",
        "k9pz3Vc9t+8Fn31K9HldC9ejmnBapfkgwLdJemLQaqAs6tkbG2ajlCqv7Y4ZAARc\n",
        "qkcDJbfy9jP/h7kvb/UNP21SxDscrKTAczxEm7PiTk3HPNOwx3/N6tPc+5HhR8LR\n",
        "8OwWavCVE6HreFLFfrEAgSgF\n",
        "-----END PRIVATE KEY-----\n"
    );

    let tmp = TempDir::new().expect("tempdir");
    let sa_path = tmp.path().join("sa_adc.json");
    let sa_json = serde_json::json!({
        "type": "service_account",
        "project_id": "analytics-proj",
        "private_key": pem,
        "client_email": "sa-local@analytics.iam.gserviceaccount.com"
    });
    std::fs::write(&sa_path, sa_json.to_string()).expect("write sa json");

    let mut creds_opts = HashMap::new();
    creds_opts.insert(
        "application_credentials".to_string(),
        sa_path.to_string_lossy().into_owned(),
    );

    let gcs_cfg = GcsSignConfig {
        bucket: "analytics-bucket".to_string(),
        service_account_email: "sa-local@analytics.iam.gserviceaccount.com".to_string(),
        private_key_pem: None,
        access_token: None,
        endpoint: None,
        kms_key_name: None,
    };

    let signed_url = sign_gcs_v4_iam_url(
        &gcs_cfg,
        Some(&creds_opts),
        None,
        "GET",
        "exports/part-000.parquet",
        600,
        1_700_000_000,
        "http://127.0.0.1:9",
    )
    .await
    .expect("zero-RTT local RSA signing should succeed without hitting unreachable IAM");

    let (before_sig, sig_hex) = signed_url
        .split_once("&X-Goog-Signature=")
        .expect("signature query parameter");
    let (_, canonical_qs) = before_sig.split_once('?').expect("query string");
    let canonical_req = format!(
        "GET\n/analytics-bucket/exports/part-000.parquet\n{canonical_qs}\nhost:storage.googleapis.com\n\nhost\nUNSIGNED-PAYLOAD"
    );
    let string_to_sign = format!(
        "GOOG4-RSA-SHA256\n20231114T221320Z\n20231114/auto/storage/goog4_request\n{}",
        sha256_hex(canonical_req.as_bytes())
    );
    let sig_bytes = hex::decode(sig_hex).expect("hex signature");
    let PrivateKeyDer::Pkcs8(der) = vertebra_core::tls::parse_pem_private_key(pem.as_bytes())
        .expect("parse pem")
        .expect("private key")
    else {
        panic!("expected pkcs8 key");
    };
    let priv_key = RsaKeyPair::from_pkcs8(der.secret_pkcs8_der()).expect("parse rsa key");
    let verifying_key =
        ParsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, priv_key.public_key().as_ref())
            .expect("verifying key");
    verifying_key
        .verify_sig(string_to_sign.as_bytes(), &sig_bytes)
        .expect("RSA signature must verify against public key");
}

#[tokio::test]
async fn gcs_v4_presign_iam_sign_blob_reuses_cached_token_and_retries_on_401() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback server");
    let addr = listener.local_addr().expect("local addr");
    let base_url = format!("http://{addr}");

    let oauth_calls = Arc::new(AtomicUsize::new(0));
    let iam_calls = Arc::new(AtomicUsize::new(0));
    let oauth_calls_srv = Arc::clone(&oauth_calls);
    let iam_calls_srv = Arc::clone(&iam_calls);

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let oauth_c = Arc::clone(&oauth_calls_srv);
            let iam_c = Arc::clone(&iam_calls_srv);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req_str = String::from_utf8_lossy(&buf[..n]);
                if req_str.starts_with("POST /token ") {
                    let seq = oauth_c.fetch_add(1, Ordering::SeqCst) + 1;
                    let body = format!(
                        r#"{{"access_token":"test-access-token-{seq}","expires_in":3600,"token_type":"Bearer"}}"#
                    );
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                } else if req_str.contains(":signBlob") {
                    let call_no = iam_c.fetch_add(1, Ordering::SeqCst) + 1;
                    if call_no == 2 {
                        let body = r#"{"error":{"code":401,"message":"token expired"}}"#;
                        let resp = format!(
                            "HTTP/1.1 401 Unauthorized\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = stream.write_all(resp.as_bytes()).await;
                    } else {
                        let expected_tok = if call_no == 1 {
                            "Bearer test-access-token-1"
                        } else {
                            "Bearer test-access-token-2"
                        };
                        assert!(
                            req_str
                                .to_ascii_lowercase()
                                .contains(&expected_tok.to_ascii_lowercase())
                        );
                        let body = r#"{"keyId":"key-1","signedBlob":"ZGVhZGJlZWZjYWZl"}"#;
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = stream.write_all(resp.as_bytes()).await;
                    }
                }
            });
        }
    });

    let tmp = TempDir::new().expect("tempdir");
    let adc_path = tmp.path().join("authorized_user.json");
    let adc_json = serde_json::json!({
        "type": "authorized_user",
        "client_id": "cid-1",
        "client_secret": "csec-1",
        "refresh_token": "rtok-1",
        "token_uri": format!("{base_url}/token")
    });
    std::fs::write(&adc_path, adc_json.to_string()).expect("write authorized_user json");

    let mut creds_opts = HashMap::new();
    creds_opts.insert(
        "application_credentials".to_string(),
        adc_path.to_string_lossy().into_owned(),
    );

    let gcs_cfg = GcsSignConfig {
        bucket: "ml-bundles".to_string(),
        service_account_email: "runner@project.iam.gserviceaccount.com".to_string(),
        private_key_pem: None,
        access_token: None,
        endpoint: None,
        kms_key_name: None,
    };

    for _ in 0..3 {
        let url = sign_gcs_v4_iam_url(
            &gcs_cfg,
            Some(&creds_opts),
            None,
            "GET",
            "checkpoints/step-100.pt",
            600,
            1_700_000_000,
            &base_url,
        )
        .await
        .expect("gcs signBlob with cached token and 401 retry");
        assert!(url.contains("X-Goog-Signature=646561646265656663616665"));
    }

    assert_eq!(oauth_calls.load(Ordering::SeqCst), 2);
    assert_eq!(iam_calls.load(Ordering::SeqCst), 4);
}

#[test]
fn test_multicloud_presigning_parity_rfc3986_oci_par_and_expiry_bounds() {
    use _storage::oci::{
        OciCavageCredentials, OciParConfig, build_oci_par_url, sign_oci_request_headers,
    };
    use _storage::signing::{
        SigningError, assemble_gcs_iam_v4_url, build_gcs_v4_canonical_request, sign_gcs_v4_url,
    };
    use aws_lc_rs::rand::SystemRandom;
    use aws_lc_rs::rsa::KeyPair as RsaKeyPair;
    use aws_lc_rs::signature::{
        KeyPair as _, ParsedPublicKey, RSA_PKCS1_2048_8192_SHA256, RSA_PKCS1_SHA256,
    };
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
    use hmac::{Hmac, KeyInit, Mac};
    use rustls::pki_types::PrivateKeyDer;
    use sha2::Sha256;

    let pem = concat!(
        "-----BEGIN PRIVATE KEY-----\n",
        "MIIEvgIBADANBgkqhkiG9w0BAQEFAASCBKgwggSkAgEAAoIBAQDJTl8KiBfisWRw\n",
        "nP4tfbLiOa0io1rTfTen2IIYQgek3ET1isNNTWqeWSaD8mzOrVlLZlAaDZopzq4Z\n",
        "jzLNq9uwIDWPuCzZIVMIAGDpcI+cAuofDs9FGRh3x5fO78Z0ch4tfwAh3SZpcu4P\n",
        "LqPpU1FwvhfHftK5UdM0LHW57xhPPzu+lfVuBH8fRULmrqQJvDpcwb0QZtHCTs/z\n",
        "VWbLGhl1XCLUEI/95CnOVctJHeckgJL5chUXxDoXpZGyFfv8qz832BgO3LN7Hnn1\n",
        "w9gLsidb94Bmq/kA49esiXDECgcBSRgZmpYSOZOwibU9RI3nFtNGb6IpGiXhiqI9\n",
        "ci5V3jtFAgMBAAECggEAAN/7ltGaSqh3xdB5tUlUQiEjhMQTGTHm+N2tuCA4FH8k\n",
        "zL4XILBbjhAAgB2uQNvrY290Frm94gA2s5s2CpRGiTdT4pWABoGRTz1HE5r6sJls\n",
        "v7SLgn96ekW+i2DCW9gMZOXOhDw3F/9/q3yXWwzjjKyhyFpLSQNVnBXqb5m1lwXy\n",
        "M9Eej90qFDr3Or+Y+Met0LEvt3E+tYuPjVlLTmQFjZOTCB/Kqudq3mkUG8G9cV6Y\n",
        "YNN+RXjsHj7xsL3Rp+V6vua3B3hWjSnsqpl1u0CD0fBDOrbie2yCmK4n7C/0Hi7H\n",
        "wwZoSGXR+y0hdMEXuZXX0iXjv3pFBvr7+RQwxWggAQKBgQDo8f2xFAUIUVH7t6Rm\n",
        "nSN2XbVqOl2vdR47yoYS5HOxjgQtmgMqHQ4eusVIVirSStyGMs49ZtVGiL4cYqxs\n",
        "vECXDHyiL3dPCcSS8MkzYcGv5QjXsuQLHvp4my2REWNB9RVCADslTIetMEFoFm0T\n",
        "GvQz+RMvyJoGZl26mchwFGldRQKBgQDdOsGlqtjSc+TQ5q5YtZ0+phIzPZ1usbN4\n",
        "qdjEYp5SCGNU2/AFayqKSPgD/ulMtdiXzA2qK4I9h5xmRE/A/FJVhW66S29+6CAP\n",
        "/EGtfAYdFozsaZpjxCpYszagGVBnvViv9Y4KWUeyhN1lwfkbTLZ0jIiICt4Vp3Ci\n",
        "5k6Vp2RGAQKBgA/6IQtXMy0p3rSkGNuM5ZTFwp6hmDFjmApDzsRW9PR1qCW0jYkC\n",
        "6ygCaWuXtWItDkkKDQk7F1+6G0f5IJhopQl3Ksk49jbulZP6feJPTyiQTfX1aBy3\n",
        "KDjDc/GiPquUcrvPJj9dq2Seja3k8+A+lgdGiyFY4e+Ub9NPnubJD5z9AoGBALeA\n",
        "2kmpykne2eixv+JTWwgxRp18OU8tVTn8YJKdXsear5IfERvdhZ7I4fimhCweFnfr\n",
        "SVZi2phhGUj21tS0NzM7B9q9YdF5h8barjvRyVxtbR1YhzjD6YBDv0bTWI+ETsE9\n",
        "xMEuxzr73I1gdVnAqwNH4qQ9p3N8vQBSWtLl01YBAoGBAND7MuyVNdG+9pGItdFt\n",
        "k9pz3Vc9t+8Fn31K9HldC9ejmnBapfkgwLdJemLQaqAs6tkbG2ajlCqv7Y4ZAARc\n",
        "qkcDJbfy9jP/h7kvb/UNP21SxDscrKTAczxEm7PiTk3HPNOwx3/N6tPc+5HhR8LR\n",
        "8OwWavCVE6HreFLFfrEAgSgF\n",
        "-----END PRIVATE KEY-----\n"
    );

    let fixed_ts = chrono::NaiveDate::from_ymd_opt(2026, 11, 7)
        .expect("valid date")
        .and_hms_opt(0, 0, 0)
        .expect("valid time")
        .and_utc()
        .timestamp();

    let gcs_cfg = GcsSignConfig {
        bucket: "analytics-bkt".to_string(),
        service_account_email: "signer@proj.iam.gserviceaccount.com".to_string(),
        private_key_pem: Some(pem.to_string()),
        access_token: None,
        endpoint: None,
        kms_key_name: None,
    };
    let local_gcs_url = sign_gcs_v4_url(&gcs_cfg, "GET", "dir/a b+c.txt", 900, fixed_ts)
        .expect("local GCS V4 RSA sign");
    assert!(
        local_gcs_url
            .starts_with("https://storage.googleapis.com/analytics-bkt/dir/a%20b%2Bc.txt?")
    );
    assert!(local_gcs_url.contains("X-Goog-Date=20261107T000000Z"));

    let canonical = build_gcs_v4_canonical_request(
        "analytics-bkt",
        "signer@proj.iam.gserviceaccount.com",
        "GET",
        "dir/a b+c.txt",
        900,
        fixed_ts,
        None,
    )
    .expect("build canonical request");
    let PrivateKeyDer::Pkcs8(der) = vertebra_core::tls::parse_pem_private_key(pem.as_bytes())
        .expect("parse test pem")
        .expect("test key")
    else {
        panic!("expected pkcs8 key");
    };
    let rsa_priv = RsaKeyPair::from_pkcs8(der.secret_pkcs8_der()).expect("parse test rsa");
    let mut sig_bytes = vec![0u8; rsa_priv.public_modulus_len()];
    rsa_priv
        .sign(
            &RSA_PKCS1_SHA256,
            &SystemRandom::new(),
            canonical.string_to_sign.as_bytes(),
            &mut sig_bytes,
        )
        .expect("sign test rsa");
    let iam_assembled_url = assemble_gcs_iam_v4_url(&canonical, &hex::encode_upper(&sig_bytes))
        .expect("assemble IAM URL");
    assert_eq!(local_gcs_url, iam_assembled_url);

    let utf8_gcs_url = sign_gcs_v4_url(
        &gcs_cfg,
        "PUT",
        "reports/2026 Q4/summary+final.parquet",
        900,
        fixed_ts,
    )
    .expect("GCS V4 complex path");
    assert!(utf8_gcs_url.starts_with(
        "https://storage.googleapis.com/analytics-bkt/reports/2026%20Q4/summary%2Bfinal.parquet?"
    ));

    let bad_gcs_cfg = GcsSignConfig {
        private_key_pem: Some("not-a-valid-pem".to_string()),
        ..gcs_cfg.clone()
    };
    assert!(matches!(
        sign_gcs_v4_url(&bad_gcs_cfg, "GET", "dir/a.txt", 900, fixed_ts),
        Err(SigningError::InvalidKey(_))
    ));
    assert!(matches!(
        assemble_gcs_iam_v4_url(&canonical, "zz-not-hex"),
        Err(SigningError::InvalidKey(_))
    ));

    let r2_cfg = S3SignConfig {
        bucket: "assets".to_string(),
        region: "auto".to_string(),
        access_key_id: "r2-access-key".to_string(),
        secret_access_key: "r2-secret-key".to_string(),
        session_token: None,
        endpoint: Some("https://acct.r2.cloudflarestorage.com".to_string()),
        virtual_hosted_style: false,
    };
    let r2_url = r2_cfg
        .sign_v4_url("GET", "img/logo.png", 3600, fixed_ts)
        .expect("R2 SigV4 sign");
    assert!(r2_url.starts_with("https://acct.r2.cloudflarestorage.com/assets/img/logo.png?"));
    assert!(r2_url.contains("X-Amz-Algorithm=AWS4-HMAC-SHA256"));
    assert!(
        r2_url.contains("X-Amz-Credential=r2-access-key%2F20261107%2Fauto%2Fs3%2Faws4_request")
    );
    let (_, r2_sig) = r2_url
        .split_once("&X-Amz-Signature=")
        .expect("X-Amz-Signature");
    assert_eq!(r2_sig.len(), 64);
    assert!(r2_sig.chars().all(|c| c.is_ascii_hexdigit()));
    let r2_url_repeat = r2_cfg
        .sign_v4_url("GET", "img/logo.png", 3600, fixed_ts)
        .expect("R2 SigV4 repeat");
    assert_eq!(r2_url, r2_url_repeat);
    assert!(
        r2_cfg
            .verify_v4_url("GET", &r2_url, fixed_ts + 60)
            .expect("verify R2 URL")
    );

    let r2_encoded = r2_cfg
        .sign_v4_url(
            "PUT",
            "reports/2026 Q4/summary+final.parquet",
            3600,
            fixed_ts,
        )
        .expect("R2 special key");
    assert!(r2_encoded.starts_with(
        "https://acct.r2.cloudflarestorage.com/assets/reports/2026%20Q4/summary%2Bfinal.parquet?"
    ));
    assert!(
        r2_cfg
            .verify_v4_url("PUT", &r2_encoded, fixed_ts + 60)
            .expect("verify R2 special key")
    );

    let raw_az_key = b"0123456789abcdef0123456789abcdef";
    let az_cfg = AzureSasConfig {
        account: "acct1".to_string(),
        container: "container".to_string(),
        access_key_b64: BASE64_STANDARD.encode(raw_az_key),
        endpoint: None,
    };
    let az_url = az_cfg
        .sign_sas_url("PUT", "blob/file.csv", 3600, fixed_ts)
        .expect("Azure SAS PUT");
    assert!(az_url.starts_with("https://acct1.blob.core.windows.net/container/blob/file.csv?"));
    assert!(az_url.contains("sv=2020-12-06"));
    assert!(az_url.contains("sr=b"));
    assert!(az_url.contains("sp=cw"));
    assert!(az_url.contains("se=2026-11-07T01%3A00%3A00Z"));
    let parsed_az = url::Url::parse(&az_url).expect("parse Azure SAS URL");
    let az_sig = parsed_az
        .query_pairs()
        .find(|(k, _)| k == "sig")
        .map(|(_, v)| v.into_owned())
        .expect("sig param");
    let expected_sts = "cw\n2026-11-07T00:00:00Z\n2026-11-07T01:00:00Z\n/blob/acct1/container/blob/file.csv\n\n\nhttps\n2020-12-06\nb\n\n\n\n\n\n";
    let mut mac = Hmac::<Sha256>::new_from_slice(raw_az_key).expect("hmac key");
    mac.update(expected_sts.as_bytes());
    let expected_az_sig = BASE64_STANDARD.encode(mac.finalize().into_bytes());
    assert_eq!(az_sig, expected_az_sig);

    let bad_az_cfg = AzureSasConfig {
        access_key_b64: "%%%not-valid-base64%%%".to_string(),
        ..az_cfg.clone()
    };
    assert!(matches!(
        bad_az_cfg.sign_sas_url("PUT", "blob/file.csv", 3600, fixed_ts),
        Err(SigningError::InvalidKey(_))
    ));

    let oci_par_cfg = OciParConfig {
        region: "us-ashburn-1".to_string(),
        namespace: "ns1".to_string(),
        bucket: "bkt".to_string(),
        par_token: "p/tok/".to_string(),
        endpoint: None,
    };
    let oci_url = build_oci_par_url(&oci_par_cfg, "k/1.bin", 3600).expect("OCI PAR URL");
    assert_eq!(
        oci_url,
        "https://objectstorage.us-ashburn-1.oraclecloud.com/p/tok/n/ns1/b/bkt/o/k%2F1.bin"
    );

    let oci_creds = OciCavageCredentials {
        tenancy_ocid: "ocid1.tenancy.oc1..aaaa".to_string(),
        user_ocid: "ocid1.user.oc1..bbbb".to_string(),
        fingerprint: "aa:bb:cc".to_string(),
        private_key_pem: pem.to_string(),
    };
    let oci_hdrs = sign_oci_request_headers(
        &oci_creds,
        "GET",
        "https://objectstorage.us-ashburn-1.oraclecloud.com/n/ns1/b/bkt/o/k%2F1.bin",
        None,
        None,
        fixed_ts,
    )
    .expect("sign OCI request headers");
    let sig_part = oci_hdrs
        .authorization
        .split("signature=\"")
        .nth(1)
        .and_then(|s| s.strip_suffix('"'))
        .expect("OCI signature field");
    let oci_sig_bytes = BASE64_STANDARD.decode(sig_part).expect("decode OCI sig");
    let expected_oci_signing_str = format!(
        "(request-target): get /n/ns1/b/bkt/o/k%2F1.bin\ndate: {}\nhost: objectstorage.us-ashburn-1.oraclecloud.com",
        oci_hdrs.date
    );
    ParsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, rsa_priv.public_key().as_ref())
        .expect("verifying key")
        .verify_sig(expected_oci_signing_str.as_bytes(), &oci_sig_bytes)
        .expect("OCI RSA signature must verify");

    let bad_oci_creds = OciCavageCredentials {
        private_key_pem: "invalid-pem".to_string(),
        ..oci_creds
    };
    assert!(matches!(
        sign_oci_request_headers(
            &bad_oci_creds,
            "GET",
            "https://objectstorage.us-ashburn-1.oraclecloud.com/n/ns1/b/bkt/o/k%2F1.bin",
            None,
            None,
            fixed_ts,
        ),
        Err(SigningError::InvalidKey(_))
    ));

    for bad_exp in [0_u64, 604_801_u64] {
        assert!(matches!(
            sign_gcs_v4_url(&gcs_cfg, "GET", "dir/a.txt", bad_exp, fixed_ts),
            Err(SigningError::InvalidExpiry(_))
        ));
        assert!(matches!(
            build_gcs_v4_canonical_request(
                "analytics-bkt",
                "signer@proj.iam.gserviceaccount.com",
                "GET",
                "dir/a.txt",
                bad_exp,
                fixed_ts,
                None,
            ),
            Err(SigningError::InvalidExpiry(_))
        ));
        assert!(matches!(
            r2_cfg.sign_v4_url("GET", "img/logo.png", bad_exp, fixed_ts),
            Err(SigningError::InvalidExpiry(_))
        ));
        assert!(matches!(
            az_cfg.sign_sas_url("PUT", "blob/file.csv", bad_exp, fixed_ts),
            Err(SigningError::InvalidExpiry(_))
        ));
        assert!(matches!(
            build_oci_par_url(&oci_par_cfg, "k/1.bin", bad_exp),
            Err(SigningError::InvalidExpiry(_))
        ));
    }

    assert!(sign_gcs_v4_url(&gcs_cfg, "GET", "dir/a.txt", 1, fixed_ts).is_ok());
    assert!(sign_gcs_v4_url(&gcs_cfg, "GET", "dir/a.txt", 604_800, fixed_ts).is_ok());
    assert!(
        r2_cfg
            .sign_v4_url("GET", "img/logo.png", 604_800, fixed_ts)
            .is_ok()
    );
    assert!(
        az_cfg
            .sign_sas_url("PUT", "blob/file.csv", 604_800, fixed_ts)
            .is_ok()
    );
    assert!(build_oci_par_url(&oci_par_cfg, "k/1.bin", 604_800).is_ok());
}

#[tokio::test]
async fn test_gcs_v4_custom_endpoint_and_iam_signblob_quota_project() {
    use _storage::signing::{
        GcsSignConfig, build_gcs_v4_canonical_request, sign_gcs_v4_iam_url, sign_gcs_v4_url,
    };
    use aws_lc_rs::rsa::KeyPair as RsaKeyPair;
    use aws_lc_rs::signature::{KeyPair as _, ParsedPublicKey, RSA_PKCS1_2048_8192_SHA256};
    use rustls::pki_types::PrivateKeyDer;
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use vertebra_core::gcp_auth::{
        DEFAULT_REFRESH_SKEW_MS, GcpAuthSource, GcpTokenCache, ProxyPolicy,
        SharedGcpTokenCacheHandle,
    };

    let pem = concat!(
        "-----BEGIN PRIVATE KEY-----\n",
        "MIIEvgIBADANBgkqhkiG9w0BAQEFAASCBKgwggSkAgEAAoIBAQDJTl8KiBfisWRw\n",
        "nP4tfbLiOa0io1rTfTen2IIYQgek3ET1isNNTWqeWSaD8mzOrVlLZlAaDZopzq4Z\n",
        "jzLNq9uwIDWPuCzZIVMIAGDpcI+cAuofDs9FGRh3x5fO78Z0ch4tfwAh3SZpcu4P\n",
        "LqPpU1FwvhfHftK5UdM0LHW57xhPPzu+lfVuBH8fRULmrqQJvDpcwb0QZtHCTs/z\n",
        "VWbLGhl1XCLUEI/95CnOVctJHeckgJL5chUXxDoXpZGyFfv8qz832BgO3LN7Hnn1\n",
        "w9gLsidb94Bmq/kA49esiXDECgcBSRgZmpYSOZOwibU9RI3nFtNGb6IpGiXhiqI9\n",
        "ci5V3jtFAgMBAAECggEAAN/7ltGaSqh3xdB5tUlUQiEjhMQTGTHm+N2tuCA4FH8k\n",
        "zL4XILBbjhAAgB2uQNvrY290Frm94gA2s5s2CpRGiTdT4pWABoGRTz1HE5r6sJls\n",
        "v7SLgn96ekW+i2DCW9gMZOXOhDw3F/9/q3yXWwzjjKyhyFpLSQNVnBXqb5m1lwXy\n",
        "M9Eej90qFDr3Or+Y+Met0LEvt3E+tYuPjVlLTmQFjZOTCB/Kqudq3mkUG8G9cV6Y\n",
        "YNN+RXjsHj7xsL3Rp+V6vua3B3hWjSnsqpl1u0CD0fBDOrbie2yCmK4n7C/0Hi7H\n",
        "wwZoSGXR+y0hdMEXuZXX0iXjv3pFBvr7+RQwxWggAQKBgQDo8f2xFAUIUVH7t6Rm\n",
        "nSN2XbVqOl2vdR47yoYS5HOxjgQtmgMqHQ4eusVIVirSStyGMs49ZtVGiL4cYqxs\n",
        "vECXDHyiL3dPCcSS8MkzYcGv5QjXsuQLHvp4my2REWNB9RVCADslTIetMEFoFm0T\n",
        "GvQz+RMvyJoGZl26mchwFGldRQKBgQDdOsGlqtjSc+TQ5q5YtZ0+phIzPZ1usbN4\n",
        "qdjEYp5SCGNU2/AFayqKSPgD/ulMtdiXzA2qK4I9h5xmRE/A/FJVhW66S29+6CAP\n",
        "/EGtfAYdFozsaZpjxCpYszagGVBnvViv9Y4KWUeyhN1lwfkbTLZ0jIiICt4Vp3Ci\n",
        "5k6Vp2RGAQKBgA/6IQtXMy0p3rSkGNuM5ZTFwp6hmDFjmApDzsRW9PR1qCW0jYkC\n",
        "6ygCaWuXtWItDkkKDQk7F1+6G0f5IJhopQl3Ksk49jbulZP6feJPTyiQTfX1aBy3\n",
        "KDjDc/GiPquUcrvPJj9dq2Seja3k8+A+lgdGiyFY4e+Ub9NPnubJD5z9AoGBALeA\n",
        "2kmpykne2eixv+JTWwgxRp18OU8tVTn8YJKdXsear5IfERvdhZ7I4fimhCweFnfr\n",
        "SVZi2phhGUj21tS0NzM7B9q9YdF5h8barjvRyVxtbR1YhzjD6YBDv0bTWI+ETsE9\n",
        "xMEuxzr73I1gdVnAqwNH4qQ9p3N8vQBSWtLl01YBAoGBAND7MuyVNdG+9pGItdFt\n",
        "k9pz3Vc9t+8Fn31K9HldC9ejmnBapfkgwLdJemLQaqAs6tkbG2ajlCqv7Y4ZAARc\n",
        "qkcDJbfy9jP/h7kvb/UNP21SxDscrKTAczxEm7PiTk3HPNOwx3/N6tPc+5HhR8LR\n",
        "8OwWavCVE6HreFLFfrEAgSgF\n",
        "-----END PRIVATE KEY-----\n"
    );

    let ep = "http://127.0.0.1:4443/storage/v1";
    let cfg = GcsSignConfig {
        bucket: "my-bkt".to_string(),
        service_account_email: "signer@proj.iam.gserviceaccount.com".to_string(),
        private_key_pem: Some(pem.to_string()),
        access_token: None,
        endpoint: Some(ep.to_string()),
        kms_key_name: None,
    };
    let signed = sign_gcs_v4_url(&cfg, "GET", "dir/file.txt", 900, 1_700_000_000)
        .expect("custom endpoint sign");
    assert!(signed.starts_with("http://127.0.0.1:4443/storage/v1/my-bkt/dir/file.txt?"));
    let canonical = build_gcs_v4_canonical_request(
        "my-bkt",
        "signer@proj.iam.gserviceaccount.com",
        "GET",
        "dir/file.txt",
        900,
        1_700_000_000,
        Some(ep),
    )
    .expect("canonical custom ep");
    assert_eq!(canonical.canonical_uri, "/storage/v1/my-bkt/dir/file.txt");
    assert!(
        canonical
            .canonical_request
            .contains("\nhost:127.0.0.1:4443\n")
    );
    let (_, sig_hex) = signed.split_once("&X-Goog-Signature=").expect("sig");
    let sig_bytes = hex::decode(sig_hex).expect("hex");
    let PrivateKeyDer::Pkcs8(der) = vertebra_core::tls::parse_pem_private_key(pem.as_bytes())
        .expect("parse pem")
        .expect("rsa key")
    else {
        panic!("expected pkcs8 key");
    };
    let priv_key = RsaKeyPair::from_pkcs8(der.secret_pkcs8_der()).expect("rsa key");
    ParsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, priv_key.public_key().as_ref())
        .expect("verifying key")
        .verify_sig(canonical.string_to_sign.as_bytes(), &sig_bytes)
        .expect("custom endpoint RSA signature must verify");

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind iam");
    let addr = listener.local_addr().expect("iam addr");
    let seen_iam_reqs: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_iam_srv = Arc::clone(&seen_iam_reqs);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let log = Arc::clone(&seen_iam_srv);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).into_owned();
                let body = if req.starts_with("POST /token ") {
                    r#"{"access_token":"iam-qp-tok","expires_in":3600,"token_type":"Bearer"}"#
                } else {
                    log.lock().expect("lock").push(req);
                    r#"{"keyId":"k1","signedBlob":"ZGVhZGJlZWZjYWZl"}"#
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            });
        }
    });

    let cache = Arc::new(GcpTokenCache::with_proxy_policy(
        GcpAuthSource::AuthorizedUser {
            client_id: "cid".to_string(),
            client_secret: "csec".to_string(),
            refresh_token: "rtok".to_string(),
            quota_project_id: Some("qp-sign".to_string()),
            token_uri: format!("http://127.0.0.1:{}/token", addr.port()),
        },
        DEFAULT_REFRESH_SKEW_MS,
        ProxyPolicy::Direct,
    ));
    let handle = SharedGcpTokenCacheHandle::from_arc(cache);
    let iam_cfg = GcsSignConfig {
        bucket: "my-bkt".to_string(),
        service_account_email: "signer@proj.iam.gserviceaccount.com".to_string(),
        private_key_pem: None,
        access_token: None,
        endpoint: Some(ep.to_string()),
        kms_key_name: None,
    };
    let iam_signed = sign_gcs_v4_iam_url(
        &iam_cfg,
        None,
        Some(&handle),
        "GET",
        "dir/file.txt",
        900,
        1_700_000_000,
        &format!("http://127.0.0.1:{}", addr.port()),
    )
    .await
    .expect("iam sign with handle");
    assert!(iam_signed.starts_with("http://127.0.0.1:4443/storage/v1/my-bkt/dir/file.txt?"));
    let captured = seen_iam_reqs.lock().expect("lock");
    assert!(
        captured
            .last()
            .expect("iam request")
            .to_ascii_lowercase()
            .contains("x-goog-user-project: qp-sign")
    );
}

#[test]
fn test_s3_virtual_hosted_style_rejects_ip_literal_endpoints() {
    use _storage::signing::SigningError;
    use _storage::store::StorageError;

    for endpoint in ["http://127.0.0.1:9000", "http://[::1]:9000"] {
        let vhost_ip = S3SignConfig {
            bucket: "assets".to_string(),
            region: "us-east-1".to_string(),
            access_key_id: "AKIAIOSFODNN7EXAMPLE".to_string(),
            secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_string(),
            session_token: None,
            endpoint: Some(endpoint.to_string()),
            virtual_hosted_style: true,
        };
        let sign_err = vhost_ip
            .sign_v4_url("GET", "k/obj.bin", 900, 1_700_000_000)
            .expect_err("virtual-hosted signing must reject IP-literal endpoints");
        assert!(
            matches!(sign_err, SigningError::InvalidInput(ref msg) if msg.contains("IP-literal")),
            "unexpected sign error for {endpoint}: {sign_err:?}"
        );

        let path_style = S3SignConfig {
            virtual_hosted_style: false,
            ..vhost_ip.clone()
        };
        let signed_path = path_style
            .sign_v4_url("GET", "k/obj.bin", 900, 1_700_000_000)
            .expect("path-style signing accepts IP-literal endpoints");
        let verify_err = vhost_ip
            .verify_v4_url("GET", &signed_path, 1_700_000_100)
            .expect_err("virtual-hosted verification must reject IP-literal endpoints");
        assert!(
            matches!(verify_err, SigningError::InvalidInput(ref msg) if msg.contains("IP-literal")),
            "unexpected verify error for {endpoint}: {verify_err:?}"
        );
        assert!(
            path_style
                .verify_v4_url("GET", &signed_path, 1_700_000_100)
                .expect("path-style verify")
        );

        let opts = HashMap::from([
            ("region".to_string(), "us-east-1".to_string()),
            ("access_key_id".to_string(), "ak".to_string()),
            ("secret_access_key".to_string(), "sk".to_string()),
            ("virtual_hosted_style".to_string(), "true".to_string()),
            ("endpoint".to_string(), endpoint.to_string()),
            ("allow_http".to_string(), "true".to_string()),
        ]);
        match ObjectStoreEngine::from_url("s3://bkt", Some(&opts)) {
            Err(StorageError::InvalidInput(msg)) => assert!(msg.contains("IP-literal")),
            Err(other) => panic!("unexpected engine error for {endpoint}: {other:?}"),
            Ok(_) => panic!("virtual-hosted engine must reject IP-literal endpoint {endpoint}"),
        }

        let path_opts = HashMap::from([
            ("region".to_string(), "us-east-1".to_string()),
            ("access_key_id".to_string(), "ak".to_string()),
            ("secret_access_key".to_string(), "sk".to_string()),
            ("endpoint".to_string(), endpoint.to_string()),
            ("allow_http".to_string(), "true".to_string()),
        ]);
        assert!(ObjectStoreEngine::from_url("s3://bkt", Some(&path_opts)).is_ok());
    }
}

#[test]
fn test_verify_gcs_azure_and_oci_presigned_urls() {
    use _storage::oci::{OciParConfig, build_oci_par_url, verify_oci_par_url};
    use _storage::signing::{
        GcsVerifyConfig, SigningError, build_gcs_v4_canonical_request, sign_gcs_v4_url,
        verify_azure_sas_url, verify_gcs_v4_url,
    };
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::Sha256;

    let now = 1_700_000_000_i64;
    let rsa_sign_cfg = GcsSignConfig {
        bucket: "ml-artifacts".to_string(),
        service_account_email: "signer@project.iam.gserviceaccount.com".to_string(),
        private_key_pem: Some(TEST_OCI_RSA_PEM.to_string()),
        access_token: None,
        endpoint: None,
        kms_key_name: None,
    };
    let gcs_rsa_url = sign_gcs_v4_url(&rsa_sign_cfg, "GET", "models/weights.bin", 600, now)
        .expect("sign gcs rsa");
    let gcs_rsa_verify_cfg = GcsVerifyConfig {
        bucket: "ml-artifacts".to_string(),
        service_account_email: "signer@project.iam.gserviceaccount.com".to_string(),
        verify_key_pem: Some(TEST_OCI_RSA_PEM.to_string()),
        access_key_id: None,
        secret_access_key: None,
        endpoint: None,
        kms_key_name: None,
    };
    assert!(
        verify_gcs_v4_url(&gcs_rsa_verify_cfg, "GET", &gcs_rsa_url, now + 60).expect("valid rsa")
    );
    assert!(
        !verify_gcs_v4_url(&gcs_rsa_verify_cfg, "PUT", &gcs_rsa_url, now + 60)
            .expect("wrong method")
    );
    assert!(
        !verify_gcs_v4_url(&gcs_rsa_verify_cfg, "GET", &gcs_rsa_url, now + 700).expect("expired")
    );
    assert!(
        !verify_gcs_v4_url(
            &gcs_rsa_verify_cfg,
            "GET",
            &gcs_rsa_url.replace(
                "X-Goog-SignedHeaders=host",
                "X-Goog-SignedHeaders=host%3Bx-evil"
            ),
            now + 60
        )
        .expect("tampered signed headers")
    );
    assert!(
        !verify_gcs_v4_url(
            &gcs_rsa_verify_cfg,
            "GET",
            &gcs_rsa_url.replace("storage.googleapis.com", "evil.example.com"),
            now + 60
        )
        .expect("altered host")
    );
    assert!(
        !verify_gcs_v4_url(&gcs_rsa_verify_cfg, "GET", "not a url", now + 60).expect("malformed")
    );

    let hmac_canonical = build_gcs_v4_canonical_request(
        "ml-artifacts",
        "GOOG1EHMACKEY",
        "PUT",
        "datasets/part 0.parquet",
        600,
        now,
        None,
    )
    .expect("canonical gcs hmac");
    let hmac_qs = hmac_canonical
        .canonical_querystring
        .replace("GOOG4-RSA-SHA256", "GOOG4-HMAC-SHA256");
    let hmac_canon_req = format!(
        "PUT\n{}\n{hmac_qs}\nhost:storage.googleapis.com\n\nhost\nUNSIGNED-PAYLOAD",
        hmac_canonical.canonical_uri
    );
    let ts_utc = chrono::DateTime::from_timestamp(now, 0).expect("valid ts");
    let datestamp = ts_utc.format("%Y%m%d").to_string();
    let goog_date = ts_utc.format("%Y%m%dT%H%M%SZ").to_string();
    let hmac_sts = format!(
        "GOOG4-HMAC-SHA256\n{goog_date}\n{datestamp}/auto/storage/goog4_request\n{}",
        vertebra_core::util::sha256_hex(hmac_canon_req.as_bytes())
    );
    let hmac_sha256 = |key: &[u8], msg: &[u8]| -> Vec<u8> {
        let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("hmac key");
        mac.update(msg);
        mac.finalize().into_bytes().to_vec()
    };
    let k_date = hmac_sha256(b"GOOG4super-secret-gcs-hmac-key", datestamp.as_bytes());
    let k_region = hmac_sha256(&k_date, b"auto");
    let k_service = hmac_sha256(&k_region, b"storage");
    let k_signing = hmac_sha256(&k_service, b"goog4_request");
    let sig_hex = hex::encode(hmac_sha256(&k_signing, hmac_sts.as_bytes()));
    let gcs_hmac_url = format!(
        "https://storage.googleapis.com{}?{hmac_qs}&X-Goog-Signature={sig_hex}",
        hmac_canonical.canonical_uri
    );
    let gcs_hmac_verify_cfg = GcsVerifyConfig {
        bucket: "ml-artifacts".to_string(),
        service_account_email: String::new(),
        verify_key_pem: None,
        access_key_id: Some("GOOG1EHMACKEY".to_string()),
        secret_access_key: Some("super-secret-gcs-hmac-key".to_string()),
        endpoint: None,
        kms_key_name: None,
    };
    assert!(
        verify_gcs_v4_url(&gcs_hmac_verify_cfg, "PUT", &gcs_hmac_url, now + 10)
            .expect("valid hmac")
    );
    assert!(
        !verify_gcs_v4_url(&gcs_hmac_verify_cfg, "GET", &gcs_hmac_url, now + 10)
            .expect("wrong method hmac")
    );
    assert!(
        !verify_gcs_v4_url(&gcs_hmac_verify_cfg, "PUT", &gcs_hmac_url, now + 700)
            .expect("expired hmac")
    );

    let missing_gcs_secret = GcsVerifyConfig {
        bucket: "ml-artifacts".to_string(),
        service_account_email: "signer@project.iam.gserviceaccount.com".to_string(),
        verify_key_pem: None,
        access_key_id: None,
        secret_access_key: None,
        endpoint: None,
        kms_key_name: None,
    };
    assert!(matches!(
        verify_gcs_v4_url(&missing_gcs_secret, "GET", &gcs_rsa_url, now),
        Err(SigningError::InvalidKey(_))
    ));

    let sas_cfg = AzureSasConfig {
        account: "acct1".to_string(),
        container: "lake".to_string(),
        access_key_b64:
            "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
                .to_string(),
        endpoint: None,
    };
    let sas_get = sas_cfg
        .sign_sas_url("GET", "dir/file.parquet", 600, now)
        .expect("sas get");
    assert!(verify_azure_sas_url(&sas_cfg, "GET", &sas_get, now + 30).expect("valid sas get"));
    assert!(!verify_azure_sas_url(&sas_cfg, "PUT", &sas_get, now + 30).expect("wrong sas perm"));
    assert!(!verify_azure_sas_url(&sas_cfg, "GET", &sas_get, now - 10).expect("before st"));
    assert!(!verify_azure_sas_url(&sas_cfg, "GET", &sas_get, now + 700).expect("after se"));
    assert!(
        !verify_azure_sas_url(&sas_cfg, "GET", &sas_get.replace("sp=r", "sp=rw"), now + 30)
            .expect("tampered sp")
    );
    let sas_put = sas_cfg
        .sign_sas_url("PUT", "dir/file.parquet", 600, now)
        .expect("sas put");
    assert!(verify_azure_sas_url(&sas_cfg, "PUT", &sas_put, now + 30).expect("valid sas put"));
    let sas_del = sas_cfg
        .sign_sas_url("DELETE", "dir/file.parquet", 600, now)
        .expect("sas del");
    assert!(verify_azure_sas_url(&sas_cfg, "DELETE", &sas_del, now + 30).expect("valid sas del"));

    let oci_cfg = OciParConfig {
        region: "us-ashburn-1".to_string(),
        namespace: "mytenancy".to_string(),
        bucket: "oci-warehouse".to_string(),
        par_token: "par-tok-xyz".to_string(),
        endpoint: None,
    };
    let oci_url = build_oci_par_url(&oci_cfg, "reports/q4.parquet", 600).expect("oci par url");
    assert!(
        verify_oci_par_url(
            &oci_url,
            &oci_cfg,
            "reports/q4.parquet",
            Some(now + 600),
            now + 10
        )
        .expect("valid oci")
    );
    assert!(
        !verify_oci_par_url(
            &oci_url,
            &oci_cfg,
            "reports/other.parquet",
            Some(now + 600),
            now + 10
        )
        .expect("wrong key")
    );
    assert!(
        !verify_oci_par_url(
            &oci_url,
            &oci_cfg,
            "reports/q4.parquet",
            Some(now + 600),
            now + 700
        )
        .expect("expired oci")
    );
    assert!(
        !verify_oci_par_url(
            &oci_url.replace("par-tok-xyz", "par-tok-bad"),
            &oci_cfg,
            "reports/q4.parquet",
            None,
            now
        )
        .expect("tampered token")
    );
    assert!(
        !verify_oci_par_url("not-a-url", &oci_cfg, "reports/q4.parquet", None, now)
            .expect("malformed oci")
    );
}

#[tokio::test]
async fn test_azure_sas_and_entra_credential_wiring_and_validation() {
    use _storage::store::StorageError;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock azure");
    let addr = listener.local_addr().expect("mock azure addr");
    let server = tokio::spawn(async move {
        let mut seen = Vec::new();
        for _ in 0..2 {
            let (mut socket, _) = listener.accept().await.expect("accept");
            let mut buf = vec![0u8; 4096];
            let n = socket.read(&mut buf).await.expect("read");
            let req = String::from_utf8_lossy(&buf[..n]);
            let first_line = req.lines().next().unwrap_or_default().to_string();
            seen.push(first_line);
            let body = b"azure-sas-payload";
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nx-ms-blob-type: BlockBlob\r\nETag: \"0x1\"\r\nLast-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\n\r\n",
                body.len()
            );
            socket.write_all(resp.as_bytes()).await.expect("write head");
            socket.write_all(body).await.expect("write body");
        }
        seen
    });

    for sas_input in [
        "?sv=2020-12-06&sp=r&sig=test%2Btoken%3D",
        "sv=2020-12-06&sp=r&sig=test%2Btoken%3D",
    ] {
        let mut opts = HashMap::new();
        opts.insert("account".to_string(), "devstoreaccount1".to_string());
        opts.insert(
            "endpoint".to_string(),
            format!("http://{addr}/devstoreaccount1"),
        );
        opts.insert("sas_token".to_string(), sas_input.to_string());
        let engine = ObjectStoreEngine::from_url("az://datasets", Some(&opts))
            .expect("valid azure sas store");
        let payload = engine.get("part.bin").await.expect("get via sas");
        assert_eq!(&payload[..], b"azure-sas-payload");
    }

    let request_lines = server.await.expect("mock azure server");
    for line in request_lines {
        assert!(line.contains("sv=2020-12-06"), "missing sv in {line}");
        assert!(line.contains("sp=r"), "missing sp in {line}");
        assert!(
            line.contains("sig=test%2Btoken%3D"),
            "missing encoded sig in {line}"
        );
    }

    for invalid_sas in [
        "",
        "?",
        "   ",
        "not-a-query-pair",
        "sv=",
        "=2020-12-06",
        "sv=2020-12-06&&sig=abc",
        "sv=2020-12-06&sig=has space",
    ] {
        let mut opts = HashMap::new();
        opts.insert("account".to_string(), "devstoreaccount1".to_string());
        opts.insert("sas_token".to_string(), invalid_sas.to_string());
        let err = match ObjectStoreEngine::from_url("az://datasets", Some(&opts)) {
            Ok(_) => panic!("invalid SAS '{invalid_sas}' must fail closed"),
            Err(err) => err,
        };
        assert!(
            matches!(err, StorageError::InvalidInput(_)),
            "expected InvalidInput for '{invalid_sas}', got {err:?}"
        );
    }

    let mut valid_entra = HashMap::new();
    valid_entra.insert("account".to_string(), "devstoreaccount1".to_string());
    valid_entra.insert("tenant_id".to_string(), "tenant-123".to_string());
    valid_entra.insert("client_id".to_string(), "client-456".to_string());
    valid_entra.insert(
        "client_secret".to_string(),
        "test-token-placeholder".to_string(),
    );
    ObjectStoreEngine::from_url("az://datasets", Some(&valid_entra))
        .expect("complete Azure Entra triple should construct store");

    let incomplete_entra_cases: Vec<Vec<(&str, &str)>> = vec![
        vec![("tenant_id", "tenant-123")],
        vec![("client_id", "client-456")],
        vec![("client_secret", "test-token-placeholder")],
        vec![("tenant_id", "tenant-123"), ("client_id", "client-456")],
        vec![
            ("tenant_id", "tenant-123"),
            ("client_secret", "test-token-placeholder"),
        ],
        vec![
            ("client_id", "client-456"),
            ("client_secret", "test-token-placeholder"),
        ],
        vec![
            ("tenant_id", "tenant-123"),
            ("client_id", "client-456"),
            ("client_secret", "   "),
        ],
    ];
    for pairs in incomplete_entra_cases {
        let mut opts = HashMap::new();
        opts.insert("account".to_string(), "devstoreaccount1".to_string());
        for (k, v) in &pairs {
            opts.insert((*k).to_string(), (*v).to_string());
        }
        let err = match ObjectStoreEngine::from_url("az://datasets", Some(&opts)) {
            Ok(_) => panic!("incomplete Entra options {pairs:?} must fail closed"),
            Err(err) => err,
        };
        assert!(
            matches!(err, StorageError::InvalidInput(_)),
            "expected InvalidInput for {pairs:?}, got {err:?}"
        );
    }
}

#[tokio::test]
async fn test_gcs_v4_presigned_put_cmek_header_and_verification() {
    use _storage::signing::{
        GcsVerifyConfig, SigningError, build_gcs_v4_canonical_request_with_headers,
        sign_gcs_v4_url, verify_gcs_v4_url,
    };
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let now = 1_700_000_000_i64;
    let kms_key = "projects/my-proj/locations/us-central1/keyRings/ring-1/cryptoKeys/key-1";
    let other_kms_key =
        "projects/my-proj/locations/us-central1/keyRings/ring-1/cryptoKeys/key-other";
    let kms_key_version = "projects/my-proj/locations/us-central1/keyRings/ring-1/cryptoKeys/key-1/cryptoKeyVersions/2";

    let put_canonical = build_gcs_v4_canonical_request_with_headers(
        "cmek-bucket",
        "signer@my-proj.iam.gserviceaccount.com",
        "PUT",
        "uploads/data.parquet",
        900,
        now,
        None,
        Some(kms_key),
    )
    .expect("put canonical with kms");
    assert!(
        put_canonical
            .canonical_querystring
            .contains("X-Goog-SignedHeaders=host%3Bx-goog-encryption-kms-key-name")
    );
    assert!(put_canonical.canonical_request.contains(&format!(
        "\nhost:storage.googleapis.com\nx-goog-encryption-kms-key-name:{kms_key}\n\nhost;x-goog-encryption-kms-key-name\nUNSIGNED-PAYLOAD"
    )));

    for non_put in ["GET", "DELETE", "HEAD"] {
        let non_put_canonical = build_gcs_v4_canonical_request_with_headers(
            "cmek-bucket",
            "signer@my-proj.iam.gserviceaccount.com",
            non_put,
            "uploads/data.parquet",
            900,
            now,
            None,
            Some(kms_key),
        )
        .expect("non-put canonical");
        assert!(
            non_put_canonical
                .canonical_querystring
                .contains("X-Goog-SignedHeaders=host")
        );
        assert!(
            !non_put_canonical
                .canonical_querystring
                .contains("x-goog-encryption-kms-key-name")
        );
        assert!(
            !non_put_canonical
                .canonical_request
                .contains("x-goog-encryption-kms-key-name")
        );
    }

    let sign_cfg = GcsSignConfig {
        bucket: "cmek-bucket".to_string(),
        service_account_email: "signer@my-proj.iam.gserviceaccount.com".to_string(),
        private_key_pem: Some(TEST_OCI_RSA_PEM.to_string()),
        access_token: None,
        endpoint: None,
        kms_key_name: Some(kms_key_version.to_string()),
    };
    let signed_put = sign_gcs_v4_url(&sign_cfg, "PUT", "uploads/data.parquet", 900, now)
        .expect("sign put with cmek");
    assert!(signed_put.contains("X-Goog-SignedHeaders=host%3Bx-goog-encryption-kms-key-name"));

    let signed_get = sign_gcs_v4_url(&sign_cfg, "GET", "uploads/data.parquet", 900, now)
        .expect("sign get with cmek configured");
    assert!(signed_get.contains("X-Goog-SignedHeaders=host&"));
    assert!(!signed_get.contains("x-goog-encryption-kms-key-name"));

    let verify_matching = GcsVerifyConfig {
        bucket: "cmek-bucket".to_string(),
        service_account_email: "signer@my-proj.iam.gserviceaccount.com".to_string(),
        verify_key_pem: Some(TEST_OCI_RSA_PEM.to_string()),
        access_key_id: None,
        secret_access_key: None,
        endpoint: None,
        kms_key_name: Some(kms_key_version.to_string()),
    };
    assert!(
        verify_gcs_v4_url(&verify_matching, "PUT", &signed_put, now + 30)
            .expect("verify matching cmek put")
    );
    assert!(
        verify_gcs_v4_url(&verify_matching, "GET", &signed_get, now + 30)
            .expect("verify get with cmek configured")
    );

    let verify_missing_kms = GcsVerifyConfig {
        kms_key_name: None,
        ..verify_matching.clone()
    };
    assert!(
        !verify_gcs_v4_url(&verify_missing_kms, "PUT", &signed_put, now + 30)
            .expect("reject cmek put when kms_key_name missing")
    );
    assert!(
        verify_gcs_v4_url(&verify_missing_kms, "GET", &signed_get, now + 30)
            .expect("verify get without kms_key_name")
    );

    let verify_wrong_kms = GcsVerifyConfig {
        kms_key_name: Some(other_kms_key.to_string()),
        ..verify_matching.clone()
    };
    assert!(
        !verify_gcs_v4_url(&verify_wrong_kms, "PUT", &signed_put, now + 30)
            .expect("reject cmek put with wrong kms_key_name")
    );
    assert!(
        !verify_gcs_v4_url(
            &verify_matching,
            "PUT",
            &signed_put.replace(
                "X-Goog-SignedHeaders=host%3Bx-goog-encryption-kms-key-name",
                "X-Goog-SignedHeaders=host"
            ),
            now + 30
        )
        .expect("reject tampered signed headers")
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock iam");
    let addr = listener.local_addr().expect("local addr");
    let captured_payload = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
    let captured_srv = std::sync::Arc::clone(&captured_payload);
    let server = tokio::spawn(async move {
        if let Ok((mut socket, _)) = listener.accept().await {
            let mut buf = vec![0u8; 8192];
            let n = socket.read(&mut buf).await.unwrap_or(0);
            let req = String::from_utf8_lossy(&buf[..n]);
            if let Some((_, body_str)) = req.split_once("\r\n\r\n") {
                *captured_srv.lock().expect("lock") = body_str.to_string();
            }
            let body = r#"{"keyId":"k1","signedBlob":"ZGVhZGJlZWZjYWZl"}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = socket.write_all(resp.as_bytes()).await;
        }
    });

    let iam_cfg = GcsSignConfig {
        bucket: "cmek-bucket".to_string(),
        service_account_email: "signer@my-proj.iam.gserviceaccount.com".to_string(),
        private_key_pem: None,
        access_token: Some("test-token-placeholder".to_string()),
        endpoint: None,
        kms_key_name: Some(kms_key.to_string()),
    };
    let iam_url = sign_gcs_v4_iam_url(
        &iam_cfg,
        None,
        None,
        "PUT",
        "uploads/data.parquet",
        900,
        now,
        &format!("http://{addr}"),
    )
    .await
    .expect("iam signBlob put with cmek");
    server.await.expect("iam server task");
    assert!(iam_url.contains("X-Goog-SignedHeaders=host%3Bx-goog-encryption-kms-key-name"));
    let body_json: serde_json::Value =
        serde_json::from_str(&captured_payload.lock().expect("lock")).expect("signBlob json");
    let sts_bytes = BASE64_STANDARD
        .decode(body_json["payload"].as_str().expect("payload b64"))
        .expect("decode b64");
    let sts_text = String::from_utf8(sts_bytes).expect("utf8 sts");
    let expected_iam_canonical = build_gcs_v4_canonical_request_with_headers(
        "cmek-bucket",
        "signer@my-proj.iam.gserviceaccount.com",
        "PUT",
        "uploads/data.parquet",
        900,
        now,
        None,
        Some(kms_key),
    )
    .expect("expected iam canonical");
    assert_eq!(sts_text, expected_iam_canonical.string_to_sign);

    for bad_kms in [
        "",
        "not-a-kms-key",
        "projects/p/locations/l/keyRings/r/cryptoKeys/k?extra=1",
        "projects/p/locations/l/keyRings/r/cryptoKeys/k#frag",
        "projects/p/locations/l/keyRings/r/cryptoKeys/k with space",
    ] {
        assert!(matches!(
            build_gcs_v4_canonical_request_with_headers(
                "cmek-bucket",
                "signer@my-proj.iam.gserviceaccount.com",
                "PUT",
                "uploads/data.parquet",
                900,
                now,
                None,
                Some(bad_kms),
            ),
            Err(SigningError::InvalidInput(_))
        ));
        let bad_sign_cfg = GcsSignConfig {
            kms_key_name: Some(bad_kms.to_string()),
            ..sign_cfg.clone()
        };
        assert!(matches!(
            sign_gcs_v4_url(&bad_sign_cfg, "PUT", "uploads/data.parquet", 900, now),
            Err(SigningError::InvalidInput(_))
        ));
        assert!(matches!(
            sign_gcs_v4_iam_url(
                &bad_sign_cfg,
                None,
                None,
                "GET",
                "uploads/data.parquet",
                900,
                now,
                "http://127.0.0.1:9",
            )
            .await,
            Err(SigningError::InvalidInput(_))
        ));
        let bad_verify_cfg = GcsVerifyConfig {
            kms_key_name: Some(bad_kms.to_string()),
            ..verify_matching.clone()
        };
        assert!(matches!(
            verify_gcs_v4_url(&bad_verify_cfg, "PUT", &signed_put, now + 30),
            Err(SigningError::InvalidInput(_))
        ));
    }
}

#[test]
fn test_rsa_key_cache_repeated_gcs_and_invalid_pem_rejection() {
    use _storage::signing::{
        GcsSignConfig, GcsVerifyConfig, SigningError, sign_gcs_v4_url, verify_gcs_v4_url,
    };

    let now = 1_700_000_000;
    let sign_cfg = GcsSignConfig {
        bucket: "cache-bucket".to_string(),
        service_account_email: "signer@project.iam.gserviceaccount.com".to_string(),
        private_key_pem: Some(TEST_OCI_RSA_PEM.to_string()),
        access_token: None,
        endpoint: None,
        kms_key_name: None,
    };
    let verify_cfg = GcsVerifyConfig {
        bucket: "cache-bucket".to_string(),
        service_account_email: "signer@project.iam.gserviceaccount.com".to_string(),
        verify_key_pem: Some(TEST_OCI_RSA_PEM.to_string()),
        access_key_id: None,
        secret_access_key: None,
        endpoint: None,
        kms_key_name: None,
    };

    let first = sign_gcs_v4_url(&sign_cfg, "GET", "objects/a.bin", 600, now).expect("first sign");
    let second = sign_gcs_v4_url(&sign_cfg, "GET", "objects/a.bin", 600, now).expect("second sign");
    assert_eq!(first, second, "cached RSA signing must be deterministic");
    assert!(verify_gcs_v4_url(&verify_cfg, "GET", &first, now + 10).expect("first verify"));
    assert!(verify_gcs_v4_url(&verify_cfg, "GET", &second, now + 10).expect("second verify"));

    for bad_pem in [
        "",
        "   ",
        "-----BEGIN PRIVATE KEY-----\nnot-valid\n-----END PRIVATE KEY-----",
    ] {
        let bad_sign = GcsSignConfig {
            private_key_pem: Some(bad_pem.to_string()),
            ..sign_cfg.clone()
        };
        assert!(matches!(
            sign_gcs_v4_url(&bad_sign, "GET", "objects/a.bin", 600, now),
            Err(SigningError::InvalidKey(_))
        ));
        let bad_verify = GcsVerifyConfig {
            verify_key_pem: Some(bad_pem.to_string()),
            ..verify_cfg.clone()
        };
        assert!(matches!(
            verify_gcs_v4_url(&bad_verify, "GET", &first, now + 10),
            Err(SigningError::InvalidKey(_))
        ));
    }
}

#[test]
fn test_s3_sts_session_token_sigv4_presigning_and_verification() {
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::{Digest, Sha256};

    let token = "IQoJb3JpZ2luX2VjE+abc/def==";
    let now = 1_700_000_000_i64;
    let cfg = S3SignConfig {
        bucket: "sts-artifacts".to_string(),
        region: "us-east-1".to_string(),
        access_key_id: "ASIAIOSFODNN7EXAMPLE".to_string(),
        secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_string(),
        session_token: Some(token.to_string()),
        endpoint: None,
        virtual_hosted_style: false,
    };
    let debug_repr = format!("{cfg:?}");
    assert!(!debug_repr.contains(token));
    assert!(debug_repr.contains("<redacted>"));

    let signed = cfg
        .sign_v4_url("GET", "datasets/part 1.parquet", 900, now)
        .expect("sign s3 sts url");
    let expected_qs = concat!(
        "X-Amz-Algorithm=AWS4-HMAC-SHA256",
        "&X-Amz-Credential=ASIAIOSFODNN7EXAMPLE%2F20231114%2Fus-east-1%2Fs3%2Faws4_request",
        "&X-Amz-Date=20231114T221320Z",
        "&X-Amz-Expires=900",
        "&X-Amz-Security-Token=IQoJb3JpZ2luX2VjE%2Babc%2Fdef%3D%3D",
        "&X-Amz-SignedHeaders=host"
    );
    let (before_sig, sig_hex) = signed
        .split_once("&X-Amz-Signature=")
        .expect("X-Amz-Signature");
    let (base_part, actual_qs) = before_sig.split_once('?').expect("query string");
    assert_eq!(
        base_part,
        "https://s3.us-east-1.amazonaws.com/sts-artifacts/datasets/part%201.parquet"
    );
    assert_eq!(actual_qs, expected_qs);

    let canonical_req = format!(
        "GET\n/sts-artifacts/datasets/part%201.parquet\n{expected_qs}\nhost:s3.us-east-1.amazonaws.com\n\nhost\nUNSIGNED-PAYLOAD"
    );
    let req_hash = hex::encode(Sha256::digest(canonical_req.as_bytes()));
    let sts = format!(
        "AWS4-HMAC-SHA256\n20231114T221320Z\n20231114/us-east-1/s3/aws4_request\n{req_hash}"
    );
    let hmac_step = |key: &[u8], data: &[u8]| -> Vec<u8> {
        let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("hmac");
        mac.update(data);
        mac.finalize().into_bytes().to_vec()
    };
    let k_date = hmac_step(b"AWS4wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", b"20231114");
    let k_region = hmac_step(&k_date, b"us-east-1");
    let k_service = hmac_step(&k_region, b"s3");
    let k_signing = hmac_step(&k_service, b"aws4_request");
    let expected_sig = hex::encode(hmac_step(&k_signing, sts.as_bytes()));
    assert_eq!(sig_hex, expected_sig);

    assert!(
        cfg.verify_v4_url("GET", &signed, now + 30)
            .expect("verify matching sts url")
    );
    assert!(
        !cfg.verify_v4_url("PUT", &signed, now + 30)
            .expect("reject wrong method")
    );
    assert!(
        !cfg.verify_v4_url("GET", &signed, now + 901)
            .expect("reject expired sts url")
    );

    let wrong_token_cfg = S3SignConfig {
        session_token: Some("different-token".to_string()),
        ..cfg.clone()
    };
    assert!(
        !wrong_token_cfg
            .verify_v4_url("GET", &signed, now + 30)
            .expect("reject mismatched token")
    );

    let no_token_cfg = S3SignConfig {
        session_token: None,
        ..cfg.clone()
    };
    assert!(
        !no_token_cfg
            .verify_v4_url("GET", &signed, now + 30)
            .expect("reject unexpected token when config has None")
    );

    let stripped = signed.replace(
        "&X-Amz-Security-Token=IQoJb3JpZ2luX2VjE%2Babc%2Fdef%3D%3D",
        "",
    );
    assert!(
        !cfg.verify_v4_url("GET", &stripped, now + 30)
            .expect("reject stripped token")
    );

    let duplicate = format!("{signed}&X-Amz-Security-Token=IQoJb3JpZ2luX2VjE%2Babc%2Fdef%3D%3D");
    assert!(
        !cfg.verify_v4_url("GET", &duplicate, now + 30)
            .expect("reject duplicate X-Amz-Security-Token")
    );

    let blank_token_cfg = S3SignConfig {
        session_token: Some("   ".to_string()),
        ..cfg.clone()
    };
    let blank_signed = blank_token_cfg
        .sign_v4_url("GET", "datasets/part 1.parquet", 900, now)
        .expect("blank token treated as None");
    assert!(!blank_signed.contains("X-Amz-Security-Token"));
    assert!(
        no_token_cfg
            .verify_v4_url("GET", &blank_signed, now + 30)
            .expect("blank token matches None")
    );

    let vhost_cfg = S3SignConfig {
        virtual_hosted_style: true,
        endpoint: Some("https://s3.example.com/prefix".to_string()),
        ..cfg
    };
    let vhost_signed = vhost_cfg
        .sign_v4_url("PUT", "models/v1.bin", 600, now)
        .expect("vhost sts sign");
    assert!(vhost_signed.starts_with("https://sts-artifacts.s3.example.com/prefix/models/v1.bin?"));
    assert!(vhost_signed.contains("X-Amz-Security-Token=IQoJb3JpZ2luX2VjE%2Babc%2Fdef%3D%3D"));
    assert!(
        vhost_cfg
            .verify_v4_url("PUT", &vhost_signed, now + 30)
            .expect("vhost sts verify")
    );
}

#[tokio::test]
async fn test_azure_user_delegation_sas_cache_refresh_retry_and_verify() {
    use _storage::signing::{
        AZURE_USER_DELEGATION_VERSION, AzureEntraUdkConfig, AzureUserDelegationCache,
        AzureUserDelegationKey, SigningError, verify_azure_user_delegation_sas_url,
    };
    use _storage::store::{BackendConfig, StorageError};
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
    use chrono::{TimeZone, Utc};
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::Sha256;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let udk_raw_key = b"azure-udk-secret-key-32-bytes-ok";
    let udk_value_b64 = BASE64_STANDARD.encode(udk_raw_key);

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock entra + blob server");
    let addr = listener.local_addr().expect("addr");
    let base_url = format!("http://{addr}");

    let token_calls = Arc::new(AtomicUsize::new(0));
    let udk_calls = Arc::new(AtomicUsize::new(0));
    let fail_next_udk_401 = Arc::new(AtomicUsize::new(0));
    let captured_token_bodies: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let captured_udk_reqs: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));

    let token_calls_srv = Arc::clone(&token_calls);
    let udk_calls_srv = Arc::clone(&udk_calls);
    let fail_401_srv = Arc::clone(&fail_next_udk_401);
    let token_bodies_srv = Arc::clone(&captured_token_bodies);
    let udk_reqs_srv = Arc::clone(&captured_udk_reqs);
    let udk_val_srv = udk_value_b64.clone();

    let server = tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let t_calls = Arc::clone(&token_calls_srv);
            let u_calls = Arc::clone(&udk_calls_srv);
            let f_401 = Arc::clone(&fail_401_srv);
            let t_bodies = Arc::clone(&token_bodies_srv);
            let u_reqs = Arc::clone(&udk_reqs_srv);
            let val_b64 = udk_val_srv.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                let mut total = 0usize;
                loop {
                    let n = socket.read(&mut buf[total..]).await.unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    total += n;
                    if let Some(hdr_end) = buf[..total].windows(4).position(|w| w == b"\r\n\r\n") {
                        let hdr_str = String::from_utf8_lossy(&buf[..hdr_end]);
                        let cl = hdr_str
                            .lines()
                            .find_map(|l| {
                                let (k, v) = l.split_once(':')?;
                                k.trim()
                                    .eq_ignore_ascii_case("content-length")
                                    .then(|| v.trim().parse::<usize>().ok())?
                            })
                            .unwrap_or(0);
                        if total >= hdr_end + 4 + cl {
                            break;
                        }
                    }
                }
                let req = String::from_utf8_lossy(&buf[..total]).into_owned();
                let first_line = req.lines().next().unwrap_or("");
                let body_part = req.split_once("\r\n\r\n").map(|(_, b)| b).unwrap_or("");

                if first_line.starts_with("POST /oauth2/v2.0/token ") {
                    let seq = t_calls.fetch_add(1, Ordering::SeqCst) + 1;
                    t_bodies.lock().expect("lock").push(body_part.to_string());
                    let resp_body = format!(
                        r#"{{"token_type":"Bearer","expires_in":3600,"access_token":"entra-token-{seq}"}}"#
                    );
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                        resp_body.len()
                    );
                    let _ = socket.write_all(resp.as_bytes()).await;
                    return;
                }

                if first_line.starts_with("POST /?restype=service&comp=userdelegationkey ") {
                    u_reqs.lock().expect("lock").push(req.clone());
                    let mut should_fail = false;
                    loop {
                        let cur = f_401.load(Ordering::SeqCst);
                        if cur == 0 {
                            break;
                        }
                        if f_401
                            .compare_exchange(cur, cur - 1, Ordering::SeqCst, Ordering::SeqCst)
                            .is_ok()
                        {
                            should_fail = true;
                            break;
                        }
                    }
                    if should_fail {
                        let _ = socket
                            .write_all(
                                b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                            )
                            .await;
                        return;
                    }
                    let seq = u_calls.fetch_add(1, Ordering::SeqCst) + 1;
                    let start = body_part
                        .split_once("<Start>")
                        .and_then(|(_, rest)| rest.split_once("</Start>"))
                        .map(|(v, _)| v.to_string())
                        .unwrap_or_else(|| "2023-11-14T22:13:20Z".to_string());
                    let expiry = body_part
                        .split_once("<Expiry>")
                        .and_then(|(_, rest)| rest.split_once("</Expiry>"))
                        .map(|(v, _)| v.to_string())
                        .unwrap_or_else(|| "2023-11-15T00:13:20Z".to_string());
                    let xml = format!(
                        "<?xml version=\"1.0\" encoding=\"utf-8\"?><UserDelegationKey><SignedOid>oid-{seq}</SignedOid><SignedTid>tid-001</SignedTid><SignedStart>{start}</SignedStart><SignedExpiry>{expiry}</SignedExpiry><SignedService>b</SignedService><SignedVersion>{AZURE_USER_DELEGATION_VERSION}</SignedVersion><Value>{val_b64}</Value></UserDelegationKey>"
                    );
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{xml}",
                        xml.len()
                    );
                    let _ = socket.write_all(resp.as_bytes()).await;
                    return;
                }

                let _ = socket
                    .write_all(
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .await;
            });
        }
    });

    let now = 1_700_000_000_i64;
    let opts = HashMap::from([
        ("account".to_string(), "lakeacct".to_string()),
        ("tenant_id".to_string(), "tenant-abc".to_string()),
        ("client_id".to_string(), "client-xyz".to_string()),
        (
            "client_secret".to_string(),
            "super-secret-value".to_string(),
        ),
        ("endpoint".to_string(), base_url.clone()),
        (
            "azure_token_endpoint".to_string(),
            format!("{base_url}/oauth2/v2.0/token"),
        ),
    ]);
    let engine = ObjectStoreEngine::from_url("az://datasets", Some(&opts)).expect("azure engine");

    let sas1 = engine
        .sign_azure_user_delegation_sas("GET", "exports/part 1.parquet", 3600, now)
        .await
        .expect("first udk sas");
    assert_eq!(token_calls.load(Ordering::SeqCst), 1);
    assert_eq!(udk_calls.load(Ordering::SeqCst), 1);

    // Second call within cached UDK lifetime reuses cached token and key.
    let sas2 = engine
        .sign_azure_user_delegation_sas("PUT", "exports/part 2.parquet", 1800, now + 60)
        .await
        .expect("second cached udk sas");
    assert_eq!(token_calls.load(Ordering::SeqCst), 1);
    assert_eq!(udk_calls.load(Ordering::SeqCst), 1);

    assert!(sas1.contains("sv=2022-11-02"));
    assert!(sas1.contains("skoid=oid-1"));
    assert!(sas1.contains("sktid=tid-001"));
    assert!(sas1.contains("sks=b"));
    assert!(sas1.contains("skv=2022-11-02"));
    assert!(sas2.contains("sp=cw"));

    let udk1 = engine
        .get_azure_user_delegation_key(3600, now)
        .await
        .expect("cached udk1");
    assert_eq!(udk_calls.load(Ordering::SeqCst), 1);

    // Independently verify the 24-line Azure 2022-11-02 string-to-sign HMAC-SHA256.
    let parsed_sas1 = url::Url::parse(&sas1).expect("parse sas1");
    let sas1_sig = parsed_sas1
        .query_pairs()
        .find(|(k, _)| k == "sig")
        .map(|(_, v)| v.into_owned())
        .expect("sig param");
    let st_iso = Utc
        .timestamp_opt(now, 0)
        .single()
        .unwrap()
        .format("%Y-%m-%dT%H:%M:%SZ")
        .to_string();
    let se_iso = Utc
        .timestamp_opt(now + 3600, 0)
        .single()
        .unwrap()
        .format("%Y-%m-%dT%H:%M:%SZ")
        .to_string();
    let expected_24_lines = [
        "r",
        st_iso.as_str(),
        se_iso.as_str(),
        "/blob/lakeacct/datasets/exports/part 1.parquet",
        udk1.signed_oid.as_str(),
        udk1.signed_tid.as_str(),
        udk1.signed_start.as_str(),
        udk1.signed_expiry.as_str(),
        udk1.signed_service.as_str(),
        udk1.signed_version.as_str(),
        "",
        "",
        "",
        "",
        "https",
        "2022-11-02",
        "b",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
    ];
    assert_eq!(expected_24_lines.len(), 24);
    let expected_sts = expected_24_lines.join("\n");
    let mut mac = Hmac::<Sha256>::new_from_slice(udk_raw_key).expect("hmac");
    mac.update(expected_sts.as_bytes());
    let expected_sig_b64 = BASE64_STANDARD.encode(mac.finalize().into_bytes());
    assert_eq!(sas1_sig, expected_sig_b64);

    assert!(
        verify_azure_user_delegation_sas_url(
            "lakeacct",
            "datasets",
            &udk1,
            "GET",
            &sas1,
            now + 60,
            Some(&base_url),
        )
        .expect("verify sas1")
    );
    assert!(
        !verify_azure_user_delegation_sas_url(
            "lakeacct",
            "datasets",
            &udk1,
            "PUT",
            &sas1,
            now + 60,
            Some(&base_url),
        )
        .expect("reject wrong method")
    );
    assert!(
        !verify_azure_user_delegation_sas_url(
            "lakeacct",
            "datasets",
            &udk1,
            "GET",
            &sas1.replace("skoid=oid-1", "skoid=oid-evil"),
            now + 60,
            Some(&base_url),
        )
        .expect("reject tampered skoid")
    );
    assert!(
        !verify_azure_user_delegation_sas_url(
            "lakeacct",
            "datasets",
            &udk1,
            "GET",
            &format!("{sas1}&sp=r"),
            now + 60,
            Some(&base_url),
        )
        .expect("reject duplicate query param")
    );
    assert!(
        !verify_azure_user_delegation_sas_url(
            "lakeacct",
            "datasets",
            &udk1,
            "GET",
            &format!("{sas1}&extra=1"),
            now + 60,
            Some(&base_url),
        )
        .expect("reject unknown query param")
    );
    assert!(
        !verify_azure_user_delegation_sas_url(
            "lakeacct",
            "datasets",
            &udk1,
            "GET",
            &sas1,
            now + 4000,
            Some(&base_url),
        )
        .expect("reject expired se")
    );

    // Reject now_unix > ske independently of se (even when now_unix <= se and signature is valid).
    let se_past_ske = Utc
        .timestamp_opt(now + 7200, 0)
        .single()
        .unwrap()
        .format("%Y-%m-%dT%H:%M:%SZ")
        .to_string();
    let past_ske_lines = [
        "r",
        st_iso.as_str(),
        se_past_ske.as_str(),
        "/blob/lakeacct/datasets/exports/part 1.parquet",
        udk1.signed_oid.as_str(),
        udk1.signed_tid.as_str(),
        udk1.signed_start.as_str(),
        udk1.signed_expiry.as_str(),
        udk1.signed_service.as_str(),
        udk1.signed_version.as_str(),
        "",
        "",
        "",
        "",
        "https",
        "2022-11-02",
        "b",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
    ];
    let mut mac_past_ske = Hmac::<Sha256>::new_from_slice(udk_raw_key).expect("hmac");
    mac_past_ske.update(past_ske_lines.join("\n").as_bytes());
    let past_ske_sig = BASE64_STANDARD.encode(mac_past_ske.finalize().into_bytes());
    let mut past_ske_url =
        url::Url::parse(&format!("{base_url}/datasets/exports/part%201.parquet"))
            .expect("base url");
    past_ske_url
        .query_pairs_mut()
        .append_pair("sv", "2022-11-02")
        .append_pair("st", &st_iso)
        .append_pair("se", &se_past_ske)
        .append_pair("sr", "b")
        .append_pair("sp", "r")
        .append_pair("spr", "https")
        .append_pair("skoid", &udk1.signed_oid)
        .append_pair("sktid", &udk1.signed_tid)
        .append_pair("skt", &udk1.signed_start)
        .append_pair("ske", &udk1.signed_expiry)
        .append_pair("sks", &udk1.signed_service)
        .append_pair("skv", &udk1.signed_version)
        .append_pair("sig", &past_ske_sig);
    assert!(
        !verify_azure_user_delegation_sas_url(
            "lakeacct",
            "datasets",
            &udk1,
            "GET",
            past_ske_url.as_str(),
            now + 5000,
            Some(&base_url),
        )
        .expect("reject now_unix > ske independently of se")
    );

    // Longer expiry exceeds cached UDK signed_expiry -> triggers refresh; simulate 401 once.
    fail_next_udk_401.store(1, Ordering::SeqCst);
    let sas3 = engine
        .sign_azure_user_delegation_sas("GET", "exports/long.parquet", 14_400, now)
        .await
        .expect("refresh udk with 401 retry");
    assert_eq!(token_calls.load(Ordering::SeqCst), 2);
    assert_eq!(udk_calls.load(Ordering::SeqCst), 2);
    assert!(sas3.contains("skoid=oid-2"));

    // Consecutive double-401 fails closed without infinite retry.
    fail_next_udk_401.store(2, Ordering::SeqCst);
    let double_401_err = engine
        .sign_azure_user_delegation_sas("GET", "exports/double401.parquet", 28_800, now)
        .await
        .expect_err("consecutive double 401 must fail closed");
    assert!(matches!(double_401_err, StorageError::Signing(ref m) if m.contains("401")));
    assert_eq!(token_calls.load(Ordering::SeqCst), 3);
    assert_eq!(udk_calls.load(Ordering::SeqCst), 2);

    // Assert OAuth2 form payload and Blob UDK request headers.
    let bodies = captured_token_bodies.lock().expect("lock").clone();
    assert_eq!(bodies.len(), 3);
    assert!(bodies[0].contains("grant_type=client_credentials"));
    assert!(bodies[0].contains("client_id=client-xyz"));
    assert!(bodies[0].contains("client_secret=super-secret-value"));
    assert!(bodies[0].contains("scope=https%3A%2F%2Fstorage.azure.com%2F.default"));

    let udk_reqs = captured_udk_reqs.lock().expect("lock").clone();
    assert_eq!(udk_reqs.len(), 5);
    assert!(
        udk_reqs[0]
            .to_ascii_lowercase()
            .contains("authorization: bearer entra-token-1")
    );
    assert!(
        udk_reqs[0]
            .to_ascii_lowercase()
            .contains("x-ms-version: 2022-11-02")
    );
    assert!(udk_reqs[0].contains("<KeyInfo><Start>"));
    assert!(
        udk_reqs[2]
            .to_ascii_lowercase()
            .contains("authorization: bearer entra-token-2")
    );

    // Unconditional token_endpoint validation in BackendConfig::Azure even without Entra credentials.
    for bad_te in ["", "   ", "ftp://bad.example.com/token", "http://"] {
        assert!(
            matches!(
                ObjectStoreEngine::new(BackendConfig::Azure {
                    container: "datasets".to_string(),
                    account: Some("lakeacct".to_string()),
                    access_key: None,
                    sas_token: None,
                    tenant_id: None,
                    client_id: None,
                    client_secret: None,
                    endpoint: Some(base_url.clone()),
                    token_endpoint: Some(bad_te.to_string()),
                    allow_http: false,
                    tls_profile: vertebra_core::TlsProfile::Compatible,
                    timeouts: Default::default(),
                }),
                Err(StorageError::InvalidInput(_))
            ),
            "expected InvalidInput for bad token_endpoint {bad_te:?}"
        );
    }

    // Debug redaction check for AzureUserDelegationKey and AzureEntraUdkConfig.
    let key_dbg = format!("{udk1:?}");
    assert!(!key_dbg.contains(&udk_value_b64));
    assert!(key_dbg.contains("<redacted>"));
    let cfg_dbg = format!(
        "{:?}",
        AzureEntraUdkConfig {
            account: "lakeacct".to_string(),
            container: "datasets".to_string(),
            tenant_id: Some("tenant-abc".to_string()),
            client_id: Some("client-xyz".to_string()),
            client_secret: Some("super-secret-value".to_string()),
            access_token: Some("bearer-secret-tok".to_string()),
            endpoint: Some(base_url.clone()),
            token_endpoint: Some(format!("{base_url}/oauth2/v2.0/token")),
            allow_http: false,
            tls_profile: vertebra_core::TlsProfile::Compatible,
            timeouts: Default::default(),
        }
    );
    assert!(!cfg_dbg.contains("super-secret-value"));
    assert!(!cfg_dbg.contains("bearer-secret-tok"));

    // Non-Entra store fails closed.
    let mem = ObjectStoreEngine::new(BackendConfig::Memory).expect("memory");
    assert!(matches!(
        mem.sign_azure_user_delegation_sas("GET", "a.txt", 600, now)
            .await,
        Err(StorageError::InvalidInput(_))
    ));

    // Reject non-loopback http:// token_endpoint and strict TLS http:// token_endpoint.
    assert!(matches!(
        AzureUserDelegationCache::new(AzureEntraUdkConfig {
            account: "lakeacct".to_string(),
            container: "datasets".to_string(),
            tenant_id: Some("t".to_string()),
            client_id: Some("c".to_string()),
            client_secret: Some("s".to_string()),
            access_token: None,
            endpoint: Some("https://lakeacct.blob.core.windows.net".to_string()),
            token_endpoint: Some("http://remote.example.com/token".to_string()),
            allow_http: false,
            tls_profile: vertebra_core::TlsProfile::Compatible,
            timeouts: Default::default(),
        }),
        Err(SigningError::InvalidInput(_))
    ));
    assert!(matches!(
        AzureUserDelegationCache::new(AzureEntraUdkConfig {
            account: "lakeacct".to_string(),
            container: "datasets".to_string(),
            tenant_id: Some("t".to_string()),
            client_id: Some("c".to_string()),
            client_secret: Some("s".to_string()),
            access_token: None,
            endpoint: Some("https://lakeacct.blob.core.windows.net".to_string()),
            token_endpoint: Some("http://127.0.0.1:9999/token".to_string()),
            allow_http: false,
            tls_profile: vertebra_core::TlsProfile::Strict,
            timeouts: Default::default(),
        }),
        Err(SigningError::InvalidInput(_))
    ));

    // Out-of-bounds expiry fails closed before network I/O.
    for bad_exp in [0_u64, 604_801_u64] {
        assert!(matches!(
            engine
                .sign_azure_user_delegation_sas("GET", "a.txt", bad_exp, now)
                .await,
            Err(StorageError::InvalidInput(_))
        ));
    }
    let expired_key = AzureUserDelegationKey {
        signed_expiry: "2023-11-14T22:13:20Z".to_string(),
        ..udk1
    };
    assert!(matches!(
        expired_key.sign_sas_url(
            "lakeacct",
            "datasets",
            Some(&base_url),
            "GET",
            "a.txt",
            600,
            now
        ),
        Err(SigningError::InvalidExpiry(_))
    ));

    server.abort();
}
