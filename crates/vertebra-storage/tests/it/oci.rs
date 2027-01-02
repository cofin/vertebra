use crate::TEST_OCI_RSA_PEM;
use _storage::oci::{
    EMPTY_BODY_SHA256_BASE64, OciCavageCredentials, sha256_base64, sign_oci_cavage_request,
};
use _storage::store::ObjectStoreEngine;
use bytes::Bytes;
use std::collections::HashMap;

#[tokio::test]
async fn test_oci_cavage_signing_and_native_rest_v2_crud() {
    let pem = TEST_OCI_RSA_PEM.to_string();

    let creds = OciCavageCredentials {
        tenancy_ocid: "ocid1.tenancy.oc1..aaaa".to_string(),
        user_ocid: "ocid1.user.oc1..bbbb".to_string(),
        fingerprint: "12:34:56:78:90:ab:cd:ef".to_string(),
        private_key_pem: pem.clone(),
    };

    assert_eq!(sha256_base64(&[]), EMPTY_BODY_SHA256_BASE64);
    let get_headers = sign_oci_cavage_request(
        &creds,
        "GET",
        "https://objectstorage.us-ashburn-1.oraclecloud.com/n/myns/b/mybucket/o/file.parquet",
        None,
        None,
        1_700_000_000,
    )
    .expect("sign OCI GET");
    assert!(
        get_headers
            .authorization
            .contains("headers=\"(request-target) date host\"")
    );
    assert!(get_headers.x_content_sha256.is_none());

    let empty_post_headers = sign_oci_cavage_request(
        &creds,
        "POST",
        "https://objectstorage.us-ashburn-1.oraclecloud.com/n/myns/b/mybucket/u",
        Some(&[]),
        Some("application/json"),
        1_700_000_000,
    )
    .expect("sign OCI 0-byte POST");
    assert_eq!(
        empty_post_headers.x_content_sha256.as_deref(),
        Some(EMPTY_BODY_SHA256_BASE64)
    );
    assert!(empty_post_headers.authorization.contains(
        "headers=\"(request-target) date host x-content-sha256 content-type content-length\""
    ));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock oci server");
    let addr = listener.local_addr().expect("local addr");

    let server = tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        for step in 0..3 {
            if let Ok((mut socket, _)) = listener.accept().await {
                let mut buf = vec![0u8; 8192];
                let n = socket.read(&mut buf).await.unwrap_or(0);
                let req_str = String::from_utf8_lossy(&buf[..n]);
                assert!(
                    req_str.contains("authorization: Signature version=\"1\"")
                        || req_str.contains("Authorization: Signature version=\"1\"")
                );
                let resp = match step {
                    0 => {
                        assert!(req_str.starts_with("PUT /n/myns/b/mybucket/o/"));
                        "HTTP/1.1 200 OK\r\netag: \"oci-etag-1\"\r\nopc-version-id: v1\r\nContent-Length: 0\r\n\r\n".to_string()
                    }
                    1 => {
                        assert!(req_str.starts_with("GET /n/myns/b/mybucket/o/"));
                        let body = "oci-native-rest-v2-payload";
                        format!(
                            "HTTP/1.1 200 OK\r\netag: \"oci-etag-1\"\r\nContent-Length: {}\r\n\r\n{}",
                            body.len(),
                            body
                        )
                    }
                    _ => {
                        assert!(req_str.starts_with("GET /n/myns/b/mybucket/o?"));
                        let body = r#"{"objects":[{"name":"datasets/test.bin","size":26,"etag":"oci-etag-1"}]}"#;
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                            body.len(),
                            body
                        )
                    }
                };
                let _ = socket.write_all(resp.as_bytes()).await;
            }
        }
    });

    let mut opts = HashMap::new();
    opts.insert("endpoint".to_string(), format!("http://{addr}"));
    opts.insert("tenancy_ocid".to_string(), creds.tenancy_ocid);
    opts.insert("user_ocid".to_string(), creds.user_ocid);
    opts.insert("fingerprint".to_string(), creds.fingerprint);
    opts.insert("private_key_pem".to_string(), pem);

    let engine =
        ObjectStoreEngine::from_url("oci://mybucket@myns", Some(&opts)).expect("build OCI engine");
    let put_meta = engine
        .put(
            "datasets/test.bin",
            Bytes::from_static(b"oci-native-rest-v2-payload"),
        )
        .await
        .expect("OCI put");
    assert_eq!(put_meta.etag.as_deref(), Some("\"oci-etag-1\""));

    let fetched = engine.get("datasets/test.bin").await.expect("OCI get");
    assert_eq!(&fetched[..], b"oci-native-rest-v2-payload");

    let listed = engine.list(Some("datasets")).await.expect("OCI list");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].path, "datasets/test.bin");

    server.await.expect("join mock oci server");
}

#[tokio::test]
async fn test_oci_streaming_get_opts_conditional_put_copy_and_paginated_list() {
    use _storage::oci::OciObjectStore;
    use futures_util::TryStreamExt;
    use object_store::path::Path as StorePath;
    use object_store::{
        Attribute, AttributeValue, Attributes, CopyMode, CopyOptions, GetOptions, GetRange,
        ObjectStore, PutMode, PutOptions, PutPayload, RenameOptions, RenameTargetMode,
        UpdateVersion,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback oci");
    let addr = listener.local_addr().expect("oci addr");
    let captured_reqs: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let captured_srv = Arc::clone(&captured_reqs);
    let wr_ok_polls = Arc::new(AtomicUsize::new(0));
    let wr_ok_polls_srv = Arc::clone(&wr_ok_polls);

    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let log = Arc::clone(&captured_srv);
            let wr_polls = Arc::clone(&wr_ok_polls_srv);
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
                        let expected_cl = hdr_str
                            .lines()
                            .find_map(|l| {
                                let (k, v) = l.split_once(':')?;
                                k.trim()
                                    .eq_ignore_ascii_case("content-length")
                                    .then(|| v.trim().parse::<usize>().ok())?
                            })
                            .unwrap_or(0);
                        if total >= hdr_end + 4 + expected_cl {
                            break;
                        }
                    }
                }
                let req = String::from_utf8_lossy(&buf[..total]).into_owned();
                let req_lower = req.to_ascii_lowercase();
                let first_line = req.lines().next().unwrap_or("");
                log.lock().expect("lock").push(req.clone());

                if first_line.starts_with("PUT /n/ns1/b/bkt1/o/") {
                    if req_lower.contains("if-none-match: *") && first_line.contains("existing") {
                        let _ = socket
                            .write_all(
                                b"HTTP/1.1 412 Precondition Failed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                            )
                            .await;
                        return;
                    }
                    if req_lower.contains("if-match: stale-etag") {
                        let _ = socket
                            .write_all(
                                b"HTTP/1.1 412 Precondition Failed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                            )
                            .await;
                        return;
                    }
                    let _ = socket
                        .write_all(
                            b"HTTP/1.1 200 OK\r\netag: \"oci-etag-1\"\r\nopc-version-id: v-101\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                    return;
                }

                if first_line.starts_with("POST /n/ns1/b/bkt1/actions/copyObject ") {
                    let wr_id = if req.contains("\"destinationObjectIfNoneMatchETag\":\"*\"")
                        && req.contains("\"destinationObjectName\":\"dup.bin\"")
                    {
                        "wr-dup"
                    } else {
                        "wr-ok"
                    };
                    let resp = format!(
                        "HTTP/1.1 202 Accepted\r\nopc-work-request-id: {wr_id}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    );
                    let _ = socket.write_all(resp.as_bytes()).await;
                    return;
                }

                if first_line.starts_with("GET /workRequests/") {
                    let body = if first_line.starts_with("GET /workRequests/wr-dup/errors ") {
                        r#"[{"code":"PreconditionFailed","message":"The destination object already exists","timestamp":"2026-11-06T12:00:00Z"}]"#.to_string()
                    } else if first_line.starts_with("GET /workRequests/wr-dup ") {
                        r#"{"id":"wr-dup","operationType":"COPY_OBJECT","status":"FAILED"}"#
                            .to_string()
                    } else {
                        let status = if wr_polls.fetch_add(1, Ordering::SeqCst) == 0 {
                            "IN_PROGRESS"
                        } else {
                            "COMPLETED"
                        };
                        format!(
                            r#"{{"id":"wr-ok","operationType":"COPY_OBJECT","status":"{status}"}}"#
                        )
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = socket.write_all(resp.as_bytes()).await;
                    return;
                }

                if first_line.starts_with("POST /n/ns1/b/bkt1/actions/renameObject ") {
                    let resp: &[u8] = if req.contains("\"sourceName\":\"missing.bin\"") {
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    } else if req.contains("\"newObjIfNoneMatchETag\":\"*\"")
                        && req.contains("\"newName\":\"taken.bin\"")
                    {
                        b"HTTP/1.1 409 Conflict\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    } else {
                        b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    };
                    let _ = socket.write_all(resp).await;
                    return;
                }

                if first_line.starts_with("HEAD /n/ns1/b/bkt1/o/") {
                    let _ = socket
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\nContent-Type: application/json\r\nopc-meta-owner: team-a\r\netag: \"oci-etag-1\"\r\nopc-version-id: v-101\r\nLast-Modified: Wed, 06 Nov 2026 12:00:00 GMT\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                    return;
                }

                if first_line.starts_with("GET /n/ns1/b/bkt1/o/stream.bin ") {
                    if req_lower.contains("if-none-match: \"oci-etag-1\"") {
                        let _ = socket
                            .write_all(
                                b"HTTP/1.1 304 Not Modified\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                            )
                            .await;
                        return;
                    }
                    if req_lower.contains("if-match: \"wrong\"") {
                        let _ = socket
                            .write_all(
                                b"HTTP/1.1 412 Precondition Failed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                            )
                            .await;
                        return;
                    }
                    if req_lower.contains("range: bytes=2-5") {
                        let _ = socket
                            .write_all(
                                b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 2-5/10\r\nContent-Length: 4\r\netag: \"oci-etag-1\"\r\nConnection: close\r\n\r\n2345",
                            )
                            .await;
                        return;
                    }
                    if req_lower.contains("range: bytes=4-") {
                        let _ = socket
                            .write_all(
                                b"HTTP/1.1 206 Partial Content\r\nContent-Length: 6\r\netag: \"oci-etag-1\"\r\nConnection: close\r\n\r\n456789",
                            )
                            .await;
                        return;
                    }
                    let _ = socket
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Type: application/octet-stream\r\nopc-meta-stage: raw\r\netag: \"oci-etag-1\"\r\nConnection: close\r\n\r\n5\r\n01234\r\n5\r\n56789\r\n0\r\n\r\n",
                        )
                        .await;
                    return;
                }

                if first_line.starts_with("GET /n/ns1/b/bkt1/o?") {
                    let body = if first_line.contains("delimiter=%2F")
                        || first_line.contains("delimiter=/")
                    {
                        if first_line.contains("start=dir%2Fk2") {
                            r#"{"objects":[{"name":"dir/k2~raw%25.parquet","size":12,"etag":"e2","timeCreated":"2026-11-06T12:00:00Z"}],"prefixes":["dir/sub2/","dir/sub1/"]}"#
                        } else {
                            r#"{"objects":[{"name":"dir/k1~raw%25.parquet","size":8,"etag":"e1","timeCreated":"2026-11-06T12:00:00Z"}],"prefixes":["dir/sub1/"],"nextStartWith":"dir/k2"}"#
                        }
                    } else if first_line.contains("start=p2") {
                        r#"{"objects":[{"name":"p2/item~2%25.bin","size":20,"etag":"e2"}]}"#
                    } else {
                        r#"{"objects":[{"name":"p1/item~1%25.bin","size":10,"etag":"e1"}],"nextStartWith":"p2"}"#
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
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

    let oci = OciObjectStore::new(
        "ns1".to_string(),
        "bkt1".to_string(),
        "us-ashburn-1".to_string(),
        Some(format!("http://127.0.0.1:{}", addr.port())),
        None,
        vertebra_core::TlsProfile::Compatible,
        _storage::store::HttpTimeoutConfig::default(),
    )
    .expect("build oci store");

    let mut put_attrs = Attributes::new();
    put_attrs.insert(
        Attribute::ContentType,
        AttributeValue::from("application/json"),
    );
    put_attrs.insert(
        Attribute::Metadata("owner".into()),
        AttributeValue::from("team-a"),
    );
    let create_res = oci
        .put_opts(
            &StorePath::parse("new~1%25.json").expect("parse"),
            PutPayload::from_static(b"{}"),
            PutOptions {
                mode: PutMode::Create,
                attributes: put_attrs,
                ..Default::default()
            },
        )
        .await
        .expect("oci PutMode::Create");
    assert_eq!(create_res.e_tag.as_deref(), Some("\"oci-etag-1\""));
    assert_eq!(create_res.version.as_deref(), Some("v-101"));

    let dup_err = oci
        .put_opts(
            &StorePath::parse("existing.json").expect("parse"),
            PutPayload::from_static(b"{}"),
            PutOptions {
                mode: PutMode::Create,
                ..Default::default()
            },
        )
        .await
        .expect_err("PutMode::Create 412 must map to AlreadyExists");
    assert!(matches!(dup_err, object_store::Error::AlreadyExists { .. }));

    let stale_err = oci
        .put_opts(
            &StorePath::parse("existing.json").expect("parse"),
            PutPayload::from_static(b"{}"),
            PutOptions {
                mode: PutMode::Update(UpdateVersion {
                    e_tag: Some("stale-etag".to_string()),
                    version: None,
                }),
                ..Default::default()
            },
        )
        .await
        .expect_err("PutMode::Update 412 must map to Precondition");
    assert!(matches!(
        stale_err,
        object_store::Error::Precondition { .. }
    ));

    let empty_uv_err = oci
        .put_opts(
            &StorePath::parse("existing.json").expect("parse"),
            PutPayload::from_static(b"{}"),
            PutOptions {
                mode: PutMode::Update(UpdateVersion {
                    e_tag: None,
                    version: None,
                }),
                ..Default::default()
            },
        )
        .await
        .expect_err("empty UpdateVersion must fail");
    assert!(matches!(
        empty_uv_err,
        object_store::Error::Precondition { .. }
    ));

    let version_only_err = oci
        .put_opts(
            &StorePath::parse("existing.json").expect("parse"),
            PutPayload::from_static(b"{}"),
            PutOptions {
                mode: PutMode::Update(UpdateVersion {
                    e_tag: None,
                    version: Some("v-101".to_string()),
                }),
                ..Default::default()
            },
        )
        .await
        .expect_err("PutMode::Update without e_tag must not fall back to version");
    assert!(matches!(
        version_only_err,
        object_store::Error::Precondition { .. }
    ));

    let stream_loc = StorePath::parse("stream.bin").expect("parse");
    let streamed = oci
        .get_opts(&stream_loc, GetOptions::default())
        .await
        .expect("streamed get_opts");
    assert_eq!(
        streamed
            .attributes
            .get(&Attribute::Metadata("stage".into())),
        Some(&AttributeValue::from("raw"))
    );
    let chunks: Vec<Bytes> = streamed
        .into_stream()
        .try_collect()
        .await
        .expect("collect chunks");
    let combined: Vec<u8> = chunks.iter().flat_map(|c| c.iter().copied()).collect();
    assert_eq!(combined, b"0123456789");

    let ranged = oci
        .get_opts(
            &stream_loc,
            GetOptions {
                range: Some(GetRange::Bounded(2..6)),
                ..Default::default()
            },
        )
        .await
        .expect("ranged get_opts");
    assert_eq!(ranged.range, 2..6);
    assert_eq!(ranged.meta.size, 10);
    assert_eq!(&ranged.bytes().await.expect("ranged bytes")[..], b"2345");

    let ignored_range = oci
        .get_opts(
            &stream_loc,
            GetOptions {
                range: Some(GetRange::Bounded(0..4)),
                ..Default::default()
            },
        )
        .await
        .expect_err("200 response to a Range request must be rejected");
    assert!(
        matches!(&ignored_range, object_store::Error::Generic { source, .. } if source.to_string().contains("expected 206")),
        "unexpected ignored range error: {ignored_range:?}"
    );

    let offset_no_cr = oci
        .get_opts(
            &stream_loc,
            GetOptions {
                range: Some(GetRange::Offset(4)),
                ..Default::default()
            },
        )
        .await
        .expect_err("206 offset response without Content-Range must be rejected");
    assert!(
        matches!(&offset_no_cr, object_store::Error::Generic { source, .. } if source.to_string().contains("Content-Range")),
        "unexpected offset error: {offset_no_cr:?}"
    );

    let (rev_start, rev_end) = (5u64, 2u64);
    let reversed = oci
        .get_opts(
            &stream_loc,
            GetOptions {
                range: Some(GetRange::Bounded(rev_start..rev_end)),
                ..Default::default()
            },
        )
        .await
        .expect_err("reversed bounded range must be rejected");
    assert!(matches!(reversed, object_store::Error::Generic { .. }));

    let empty_range = oci
        .get_opts(
            &stream_loc,
            GetOptions {
                range: Some(GetRange::Bounded(3..3)),
                ..Default::default()
            },
        )
        .await
        .expect("empty bounded range verifies existence via HEAD");
    assert_eq!(empty_range.range, 3..3);
    assert_eq!(empty_range.meta.size, 10);
    assert_eq!(empty_range.meta.e_tag.as_deref(), Some("\"oci-etag-1\""));
    assert!(empty_range.bytes().await.expect("empty bytes").is_empty());

    let past_end = oci
        .get_opts(
            &stream_loc,
            GetOptions {
                range: Some(GetRange::Bounded(11..11)),
                ..Default::default()
            },
        )
        .await
        .expect_err("empty bounded range past object size must be rejected");
    assert!(matches!(past_end, object_store::Error::Generic { .. }));

    let not_mod = oci
        .get_opts(
            &stream_loc,
            GetOptions {
                if_none_match: Some("\"oci-etag-1\"".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect_err("304 must map to NotModified");
    assert!(matches!(not_mod, object_store::Error::NotModified { .. }));

    let precond_get = oci
        .get_opts(
            &stream_loc,
            GetOptions {
                if_match: Some("\"wrong\"".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect_err("412 on GET must map to Precondition");
    assert!(matches!(
        precond_get,
        object_store::Error::Precondition { .. }
    ));

    let head_res = oci
        .get_opts(
            &stream_loc,
            GetOptions {
                head: true,
                ..Default::default()
            },
        )
        .await
        .expect("head get_opts");
    assert_eq!(head_res.meta.size, 10);
    assert_eq!(
        head_res.attributes.get(&Attribute::ContentType),
        Some(&AttributeValue::from("application/json"))
    );
    assert_eq!(
        head_res
            .attributes
            .get(&Attribute::Metadata("owner".into())),
        Some(&AttributeValue::from("team-a"))
    );

    oci.copy_opts(
        &stream_loc,
        &StorePath::parse("copied.bin").expect("parse"),
        CopyOptions {
            mode: CopyMode::Create,
            ..Default::default()
        },
    )
    .await
    .expect("copy_if_not_exists ok");

    let copy_dup = oci
        .copy_opts(
            &stream_loc,
            &StorePath::parse("dup.bin").expect("parse"),
            CopyOptions {
                mode: CopyMode::Create,
                ..Default::default()
            },
        )
        .await
        .expect_err("copy Create work request FAILED must map to AlreadyExists");
    assert!(matches!(
        copy_dup,
        object_store::Error::AlreadyExists { .. }
    ));
    assert!(
        wr_ok_polls.load(Ordering::SeqCst) >= 2,
        "copyObject must poll the work request until COMPLETED"
    );

    oci.rename_opts(
        &stream_loc,
        &StorePath::parse("renamed.bin").expect("parse"),
        RenameOptions::new().with_target_mode(RenameTargetMode::Overwrite),
    )
    .await
    .expect("plain rename ok");

    let rename_taken = oci
        .rename_opts(
            &stream_loc,
            &StorePath::parse("taken.bin").expect("parse"),
            RenameOptions::new().with_target_mode(RenameTargetMode::Create),
        )
        .await
        .expect_err("rename Create conflict must map to AlreadyExists");
    assert!(matches!(
        rename_taken,
        object_store::Error::AlreadyExists { .. }
    ));

    let rename_missing = oci
        .rename_opts(
            &StorePath::parse("missing.bin").expect("parse"),
            &StorePath::parse("anywhere.bin").expect("parse"),
            RenameOptions::new(),
        )
        .await
        .expect_err("rename of missing source must map to NotFound");
    assert!(matches!(
        rename_missing,
        object_store::Error::NotFound { .. }
    ));

    let all_items: Vec<_> = oci.list(None).try_collect().await.expect("paginated list");
    let all_paths: Vec<String> = all_items.iter().map(|m| m.location.to_string()).collect();
    assert_eq!(all_paths, vec!["p1/item~1%25.bin", "p2/item~2%25.bin"]);

    let delim_res = oci
        .list_with_delimiter(Some(&StorePath::parse("dir").expect("parse")))
        .await
        .expect("paginated list_with_delimiter");
    let delim_paths: Vec<String> = delim_res
        .objects
        .iter()
        .map(|m| m.location.to_string())
        .collect();
    let delim_prefixes: Vec<String> = delim_res
        .common_prefixes
        .iter()
        .map(ToString::to_string)
        .collect();
    assert_eq!(
        delim_paths,
        vec!["dir/k1~raw%25.parquet", "dir/k2~raw%25.parquet"]
    );
    assert_eq!(delim_prefixes, vec!["dir/sub1", "dir/sub2"]);

    let reqs = captured_reqs.lock().expect("lock");
    let put_req = reqs[0].to_ascii_lowercase();
    assert!(put_req.contains("if-none-match: *"));
    assert!(put_req.contains("content-type: application/json"));
    assert!(put_req.contains("opc-meta-owner: team-a"));
    let rename_bodies: Vec<&String> = reqs
        .iter()
        .filter(|r| r.starts_with("POST /n/ns1/b/bkt1/actions/renameObject "))
        .collect();
    assert_eq!(rename_bodies.len(), 3);
    assert!(rename_bodies[0].contains(r#"{"sourceName":"stream.bin","newName":"renamed.bin"}"#));
    assert!(rename_bodies[1].contains(r#""newObjIfNoneMatchETag":"*""#));
    assert!(
        reqs.iter()
            .any(|r| r.starts_with("GET /workRequests/wr-dup/errors "))
    );
}

#[tokio::test]
async fn test_oci_cavage_conditional_put_signs_only_canonical_headers() {
    use _storage::oci::OciObjectStore;
    use object_store::path::Path as StorePath;
    use object_store::{
        Attribute, AttributeValue, Attributes, ObjectStore, PutMode, PutOptions, PutPayload,
    };
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback oci");
    let addr = listener.local_addr().expect("oci addr");
    let captured: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let captured_srv = Arc::clone(&captured);
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let log = Arc::clone(&captured_srv);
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
                        let expected_cl = hdr_str
                            .lines()
                            .find_map(|l| {
                                let (k, v) = l.split_once(':')?;
                                k.trim()
                                    .eq_ignore_ascii_case("content-length")
                                    .then(|| v.trim().parse::<usize>().ok())?
                            })
                            .unwrap_or(0);
                        if total >= hdr_end + 4 + expected_cl {
                            break;
                        }
                    }
                }
                log.lock()
                    .expect("lock")
                    .push(String::from_utf8_lossy(&buf[..total]).into_owned());
                let _ = socket
                    .write_all(
                        b"HTTP/1.1 200 OK\r\netag: \"signed-etag\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .await;
            });
        }
    });

    let creds = OciCavageCredentials {
        tenancy_ocid: "ocid1.tenancy.oc1..aaaa".to_string(),
        user_ocid: "ocid1.user.oc1..bbbb".to_string(),
        fingerprint: "12:34:56:78:90:ab:cd:ef".to_string(),
        private_key_pem: TEST_OCI_RSA_PEM.to_string(),
    };
    let oci = OciObjectStore::new(
        "ns1".to_string(),
        "bkt1".to_string(),
        "us-ashburn-1".to_string(),
        Some(format!("http://127.0.0.1:{}", addr.port())),
        Some(creds),
        vertebra_core::TlsProfile::Compatible,
        _storage::store::HttpTimeoutConfig::default(),
    )
    .expect("build signed oci store");

    let mut attrs = Attributes::new();
    attrs.insert(
        Attribute::ContentType,
        AttributeValue::from("application/json"),
    );
    attrs.insert(
        Attribute::Metadata("owner".into()),
        AttributeValue::from("team-a"),
    );
    let res = oci
        .put_opts(
            &StorePath::parse("signed.json").expect("parse"),
            PutPayload::from_static(b"{\"a\":1}"),
            PutOptions {
                mode: PutMode::Create,
                attributes: attrs,
                ..Default::default()
            },
        )
        .await
        .expect("signed PutMode::Create");
    assert_eq!(res.e_tag.as_deref(), Some("\"signed-etag\""));

    let reqs = captured.lock().expect("lock");
    assert_eq!(reqs.len(), 1);
    let req = &reqs[0];
    let req_lower = req.to_ascii_lowercase();
    let auth_line = req
        .lines()
        .find(|l| l.to_ascii_lowercase().starts_with("authorization:"))
        .expect("Authorization header present");
    let signed_headers = auth_line
        .split_once("headers=\"")
        .and_then(|(_, rest)| rest.split_once('"'))
        .map(|(list, _)| list)
        .expect("headers=\"...\" parameter");
    assert_eq!(
        signed_headers,
        "(request-target) date host x-content-sha256 content-type content-length"
    );
    assert!(auth_line.contains("algorithm=\"rsa-sha256\""));
    assert!(req_lower.contains("if-none-match: *"));
    assert!(req_lower.contains("opc-meta-owner: team-a"));
    assert!(req_lower.contains("content-type: application/json"));
    assert!(req_lower.contains("content-length: 7"));
    assert!(req_lower.contains(&format!(
        "x-content-sha256: {}",
        sha256_base64(b"{\"a\":1}").to_ascii_lowercase()
    )));
}

#[test]
fn test_oci_cavage_partial_credentials_fail_closed() {
    use _storage::store::StorageError;

    ObjectStoreEngine::from_url("oci://warehouse@mytenancy", None)
        .expect("unauthenticated OCI store with zero Cavage fields");

    let mut full_opts = HashMap::new();
    full_opts.insert(
        "tenancy_ocid".to_string(),
        "ocid1.tenancy.oc1..aaaa".to_string(),
    );
    full_opts.insert("user_ocid".to_string(), "ocid1.user.oc1..bbbb".to_string());
    full_opts.insert(
        "fingerprint".to_string(),
        "12:34:56:78:90:ab:cd:ef".to_string(),
    );
    full_opts.insert("private_key_pem".to_string(), TEST_OCI_RSA_PEM.to_string());
    ObjectStoreEngine::from_url("oci://warehouse@mytenancy", Some(&full_opts))
        .expect("complete 4-field OCI Cavage store");

    let partial_cases: Vec<Vec<(&str, &str)>> = vec![
        vec![("tenancy_ocid", "ocid1.tenancy.oc1..aaaa")],
        vec![
            ("tenancy_ocid", "ocid1.tenancy.oc1..aaaa"),
            ("user_ocid", "ocid1.user.oc1..bbbb"),
        ],
        vec![
            ("tenancy_ocid", "ocid1.tenancy.oc1..aaaa"),
            ("user_ocid", "ocid1.user.oc1..bbbb"),
            ("fingerprint", "12:34:56:78:90:ab:cd:ef"),
        ],
        vec![
            ("user_ocid", "ocid1.user.oc1..bbbb"),
            ("fingerprint", "12:34:56:78:90:ab:cd:ef"),
            ("private_key_pem", TEST_OCI_RSA_PEM),
        ],
        vec![
            ("tenancy_ocid", "ocid1.tenancy.oc1..aaaa"),
            ("user_ocid", "ocid1.user.oc1..bbbb"),
            ("fingerprint", "   "),
            ("private_key_pem", TEST_OCI_RSA_PEM),
        ],
    ];
    for pairs in partial_cases {
        let mut opts = HashMap::new();
        for (k, v) in &pairs {
            opts.insert((*k).to_string(), (*v).to_string());
        }
        let err = match ObjectStoreEngine::from_url("oci://warehouse@mytenancy", Some(&opts)) {
            Ok(_) => panic!("partial OCI Cavage options must fail closed"),
            Err(err) => err,
        };
        assert!(
            matches!(err, StorageError::InvalidInput(_)),
            "expected InvalidInput, got {err:?}"
        );
    }
}

#[tokio::test]
async fn test_oci_object_store_enforces_request_timeout_against_stalling_server() {
    use _storage::oci::OciObjectStore;
    use _storage::store::HttpTimeoutConfig;
    use object_store::ObjectStoreExt;
    use object_store::path::Path as StorePath;
    use std::time::{Duration, Instant};
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind stalling oci server");
    let addr = listener.local_addr().expect("local addr");
    let _accept_task = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((mut socket, _)) = listener.accept().await {
            let mut buf = [0u8; 512];
            let _ = socket.read(&mut buf).await;
            held.push(socket);
        }
    });

    let timeouts = HttpTimeoutConfig {
        request_timeout: Some(Duration::from_millis(100)),
        connect_timeout: Some(Duration::from_secs(1)),
    };
    let oci = OciObjectStore::new(
        "ns1".to_string(),
        "bkt1".to_string(),
        "us-ashburn-1".to_string(),
        Some(format!("http://127.0.0.1:{}", addr.port())),
        None,
        vertebra_core::TlsProfile::Compatible,
        timeouts,
    )
    .expect("build oci store with custom timeouts");

    let started = Instant::now();
    let err = oci
        .get(&StorePath::parse("slow.txt").expect("parse"))
        .await
        .expect_err("OCI request must time out quickly against stalling server");
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(2),
        "expected OCI timeout under 2s, elapsed: {elapsed:?}"
    );
    assert!(matches!(err, object_store::Error::Generic { .. }));

    let mut engine_opts = HashMap::new();
    engine_opts.insert("endpoint".to_string(), format!("http://{addr}"));
    engine_opts.insert("request_timeout_seconds".to_string(), "0.1".to_string());
    engine_opts.insert("connect_timeout_seconds".to_string(), "1.0".to_string());
    let engine = ObjectStoreEngine::from_url("oci://bkt1@ns1", Some(&engine_opts))
        .expect("build OCI engine with timeouts");
    let engine_started = Instant::now();
    let engine_err = engine
        .get("slow.txt")
        .await
        .expect_err("ObjectStoreEngine OCI request must time out quickly");
    assert!(
        engine_started.elapsed() < Duration::from_secs(2),
        "expected ObjectStoreEngine OCI timeout under 2s"
    );
    assert!(matches!(
        engine_err,
        _storage::store::StorageError::ObjectStore(_)
    ));
}

#[tokio::test]
async fn test_oci_parallel_get_ranges_preserves_order_and_cached_signing() {
    use _storage::oci::{OciCavageCredentials, OciObjectStore, sign_oci_request_headers};
    use _storage::signing::SigningError;
    use _storage::store::{HttpTimeoutConfig, StorageError};
    use object_store::ObjectStore;
    use object_store::path::Path as StorePath;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let creds = OciCavageCredentials {
        tenancy_ocid: "ocid1.tenancy.oc1..aaaa".to_string(),
        user_ocid: "ocid1.user.oc1..bbbb".to_string(),
        fingerprint: "12:34:56:78:90:ab:cd:ef".to_string(),
        private_key_pem: TEST_OCI_RSA_PEM.to_string(),
    };
    let h1 = sign_oci_request_headers(
        &creds,
        "GET",
        "https://objectstorage.us-ashburn-1.oraclecloud.com/n/ns1/b/bkt1/o/obj.bin",
        None,
        None,
        1_700_000_000,
    )
    .expect("first sign");
    let h2 = sign_oci_request_headers(
        &creds,
        "GET",
        "https://objectstorage.us-ashburn-1.oraclecloud.com/n/ns1/b/bkt1/o/obj.bin",
        None,
        None,
        1_700_000_000,
    )
    .expect("second sign");
    assert_eq!(h1, h2);

    let bad_creds = OciCavageCredentials {
        private_key_pem: "invalid-pem".to_string(),
        ..creds.clone()
    };
    assert!(matches!(
        sign_oci_request_headers(
            &bad_creds,
            "GET",
            "https://objectstorage.us-ashburn-1.oraclecloud.com/n/ns1/b/bkt1/o/obj.bin",
            None,
            None,
            1_700_000_000,
        ),
        Err(SigningError::InvalidKey(_))
    ));
    assert!(matches!(
        OciObjectStore::new(
            "ns1".to_string(),
            "bkt1".to_string(),
            "us-ashburn-1".to_string(),
            None,
            Some(bad_creds),
            vertebra_core::TlsProfile::Compatible,
            HttpTimeoutConfig::default(),
        ),
        Err(StorageError::InvalidInput(_))
    ));

    let payload = b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let active = Arc::new(AtomicUsize::new(0));
    let max_active = Arc::new(AtomicUsize::new(0));
    let active_srv = Arc::clone(&active);
    let max_srv = Arc::clone(&max_active);

    let server = tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let active = Arc::clone(&active_srv);
            let max_active = Arc::clone(&max_srv);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let n = socket.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let range_val = req
                    .lines()
                    .find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        k.trim().eq_ignore_ascii_case("range").then(|| v.trim())
                    })
                    .unwrap_or("bytes=0-0");
                let span = range_val.strip_prefix("bytes=").unwrap_or("0-0");
                let (s, e) = span.split_once('-').unwrap_or(("0", "0"));
                let start: usize = s.parse().unwrap_or(0);
                let end_inc: usize = e.parse().unwrap_or(0);
                let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
                max_active.fetch_max(cur, Ordering::SeqCst);
                let delay_ms = if start == 0 {
                    90
                } else if start == 10 {
                    45
                } else {
                    10
                };
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                active.fetch_sub(1, Ordering::SeqCst);
                let slice = &payload[start..=end_inc];
                let resp = format!(
                    "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end_inc}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    payload.len(),
                    slice.len()
                );
                let _ = socket.write_all(resp.as_bytes()).await;
                let _ = socket.write_all(slice).await;
            });
        }
    });

    let store = OciObjectStore::new(
        "ns1".to_string(),
        "bkt1".to_string(),
        "us-ashburn-1".to_string(),
        Some(format!("http://{addr}")),
        Some(creds),
        vertebra_core::TlsProfile::Compatible,
        HttpTimeoutConfig::default(),
    )
    .expect("oci store");

    let ranges = vec![0..10, 10..20, 20..30, 30..40];
    let got = store
        .get_ranges(&StorePath::parse("obj.bin").expect("path"), &ranges)
        .await
        .expect("parallel get_ranges");
    server.abort();

    assert_eq!(got.len(), 4);
    assert_eq!(&got[0][..], &payload[0..10]);
    assert_eq!(&got[1][..], &payload[10..20]);
    assert_eq!(&got[2][..], &payload[20..30]);
    assert_eq!(&got[3][..], &payload[30..40]);
    assert!(
        max_active.load(Ordering::SeqCst) >= 2,
        "expected concurrent range requests, peak active was {}",
        max_active.load(Ordering::SeqCst)
    );
}

#[tokio::test]
async fn test_oci_conditional_multipart_commit_headers_and_conflict_mapping() {
    use _storage::store::{PutConditionalOptions, StorageError};
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let commit_headers: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let commit_srv = Arc::clone(&commit_headers);

    let server = tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let commits = Arc::clone(&commit_srv);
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
                let first = req.lines().next().unwrap_or("");
                let req_lower = req.to_ascii_lowercase();
                let resp = if first.starts_with("POST /n/ns1/b/bkt1/u ") {
                    let body = r#"{"uploadId":"oci-up-1"}"#;
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                } else if first.starts_with("PUT /n/ns1/b/bkt1/u/") {
                    "HTTP/1.1 200 OK\r\netag: \"p1\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        .to_string()
                } else if first.starts_with("POST /n/ns1/b/bkt1/u/") {
                    commits.lock().expect("lock").push(req_lower.clone());
                    if req_lower.contains("if-none-match: *")
                        || req_lower.contains("if-match: stale-etag")
                    {
                        "HTTP/1.1 412 Precondition Failed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            .to_string()
                    } else {
                        "HTTP/1.1 200 OK\r\netag: \"committed\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            .to_string()
                    }
                } else {
                    "HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        .to_string()
                };
                let _ = socket.write_all(resp.as_bytes()).await;
            });
        }
    });

    let opts = HashMap::from([("endpoint".to_string(), format!("http://{addr}"))]);
    let engine = ObjectStoreEngine::from_url("oci://bkt1@ns1", Some(&opts)).expect("oci engine");

    let mut create_mp = engine
        .create_multipart(
            "race.bin",
            PutConditionalOptions {
                if_not_exists: true,
                ..Default::default()
            },
        )
        .await
        .expect("create_multipart if_not_exists");
    assert!(create_mp.is_conditional());
    create_mp
        .write_chunk(Bytes::from_static(b"hello"))
        .await
        .expect("write");
    let err = create_mp
        .complete_with_meta()
        .await
        .expect_err("412 on create_only commit must map to AlreadyExists");
    assert!(
        err.is_already_exists(),
        "expected AlreadyExists, got {err:?}"
    );
    let _ = create_mp.abort().await;

    let mut match_mp = engine
        .create_multipart(
            "race.bin",
            PutConditionalOptions {
                if_match: Some("stale-etag".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect("create_multipart if_match");
    match_mp
        .write_chunk(Bytes::from_static(b"hello"))
        .await
        .expect("write");
    let match_err = match_mp
        .complete_with_meta()
        .await
        .expect_err("412 on if_match commit must map to Precondition");
    assert!(
        matches!(match_err, StorageError::Precondition { .. }),
        "expected Precondition, got {match_err:?}"
    );
    let _ = match_mp.abort().await;

    server.abort();
    let seen = commit_headers.lock().expect("lock").clone();
    assert_eq!(seen.len(), 2);
    assert!(seen[0].contains("if-none-match: *"));
    assert!(seen[1].contains("if-match: stale-etag"));
}

#[tokio::test]
async fn test_oci_dynamic_par_creation_cavage_and_validation() {
    use _storage::oci::{OciParAccessType, create_oci_par};
    use _storage::store::{BackendConfig, StorageError};
    use aws_lc_rs::rsa::KeyPair as RsaKeyPair;
    use aws_lc_rs::signature::{KeyPair as _, ParsedPublicKey, RSA_PKCS1_2048_8192_SHA256};
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
    use rustls::pki_types::PrivateKeyDer;
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock oci par server");
    let addr = listener.local_addr().expect("addr");
    let endpoint = format!("http://{addr}");
    let captured: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let captured_srv = Arc::clone(&captured);

    let server = tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let log = Arc::clone(&captured_srv);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 16384];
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
                let (head, body) = req.split_once("\r\n\r\n").unwrap_or((req.as_str(), ""));
                log.lock()
                    .expect("lock")
                    .push((head.to_string(), body.to_string()));

                let parsed_body: serde_json::Value =
                    serde_json::from_str(body).unwrap_or(serde_json::Value::Null);
                let obj = parsed_body["objectName"].as_str().unwrap_or("");
                let resp = if obj == "forbidden.parquet" {
                    "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        .to_string()
                } else if obj == "evil-uri.parquet" {
                    let json = serde_json::json!({
                        "id": "par-evil",
                        "name": parsed_body["name"],
                        "accessUri": "https://evil.example/p/tok/n/ns1/b/bkt1/o/evil",
                        "objectName": obj,
                        "accessType": parsed_body["accessType"],
                        "timeExpires": parsed_body["timeExpires"],
                    })
                    .to_string();
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{json}",
                        json.len()
                    )
                } else {
                    let json = serde_json::json!({
                        "id": "par-id-001",
                        "name": parsed_body["name"],
                        "accessUri": format!("/p/dyn-tok-123/n/ns1/b/bkt1/o/{obj}"),
                        "objectName": obj,
                        "accessType": parsed_body["accessType"],
                        "timeCreated": "2023-11-14T22:13:20Z",
                        "timeExpires": parsed_body["timeExpires"],
                    })
                    .to_string();
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{json}",
                        json.len()
                    )
                };
                let _ = socket.write_all(resp.as_bytes()).await;
            });
        }
    });

    let creds = OciCavageCredentials {
        tenancy_ocid: "ocid1.tenancy.oc1..aaaa".to_string(),
        user_ocid: "ocid1.user.oc1..bbbb".to_string(),
        fingerprint: "12:34:56:78:90:ab:cd:ef".to_string(),
        private_key_pem: TEST_OCI_RSA_PEM.to_string(),
    };
    let now = 1_700_000_000_i64;

    // 1. Construct via ObjectStoreEngine::from_url("oci://...")
    let opts = HashMap::from([
        ("endpoint".to_string(), endpoint.clone()),
        ("region".to_string(), "us-ashburn-1".to_string()),
        ("tenancy_ocid".to_string(), creds.tenancy_ocid.clone()),
        ("user_ocid".to_string(), creds.user_ocid.clone()),
        ("fingerprint".to_string(), creds.fingerprint.clone()),
        ("private_key_pem".to_string(), creds.private_key_pem.clone()),
    ]);
    let from_url_engine =
        ObjectStoreEngine::from_url("oci://bkt1@ns1", Some(&opts)).expect("oci from_url");
    let res1 = from_url_engine
        .create_oci_par(
            "reports/q4.parquet",
            OciParAccessType::ObjectRead,
            900,
            now,
            Some("custom-par"),
        )
        .await
        .expect("from_url create_oci_par");
    assert_eq!(res1.id, "par-id-001");
    assert_eq!(res1.name, "custom-par");
    assert_eq!(
        res1.access_uri,
        "/p/dyn-tok-123/n/ns1/b/bkt1/o/reports/q4.parquet"
    );
    assert_eq!(
        res1.url,
        format!("{endpoint}/p/dyn-tok-123/n/ns1/b/bkt1/o/reports/q4.parquet")
    );
    assert_eq!(res1.object_name, "reports/q4.parquet");
    assert_eq!(res1.access_type, "ObjectRead");
    assert_eq!(res1.time_created.as_deref(), Some("2023-11-14T22:13:20Z"));
    assert_eq!(res1.time_expires, "2023-11-14T22:28:20Z");

    // Verify Cavage RSA-SHA256 signature on captured request.
    let (head1, body1) = captured.lock().expect("lock")[0].clone();
    assert!(head1.starts_with("POST /n/ns1/b/bkt1/p/ HTTP/1.1"));
    let find_hdr = |name: &str| -> String {
        head1
            .lines()
            .skip(1)
            .find_map(|l| {
                let (k, v) = l.split_once(':')?;
                k.trim()
                    .eq_ignore_ascii_case(name)
                    .then(|| v.trim().to_string())
            })
            .unwrap_or_else(|| panic!("missing header {name}"))
    };
    let auth = find_hdr("authorization");
    let date = find_hdr("date");
    let host = find_hdr("host");
    let x_sha = find_hdr("x-content-sha256");
    let ct = find_hdr("content-type");
    let cl = find_hdr("content-length");
    assert_eq!(ct, "application/json");
    assert_eq!(cl, body1.len().to_string());
    assert_eq!(x_sha, sha256_base64(body1.as_bytes()));
    let sig_b64 = auth
        .split("signature=\"")
        .nth(1)
        .and_then(|s| s.strip_suffix('"'))
        .expect("cavage signature");
    let sig_bytes = BASE64_STANDARD.decode(sig_b64).expect("decode sig");
    let signing_string = format!(
        "(request-target): post /n/ns1/b/bkt1/p/\ndate: {date}\nhost: {host}\nx-content-sha256: {x_sha}\ncontent-type: {ct}\ncontent-length: {cl}"
    );
    let PrivateKeyDer::Pkcs8(der) =
        vertebra_core::tls::parse_pem_private_key(TEST_OCI_RSA_PEM.as_bytes())
            .expect("parse pem")
            .expect("key")
    else {
        panic!("expected pkcs8");
    };
    let priv_key = RsaKeyPair::from_pkcs8(der.secret_pkcs8_der()).expect("rsa");
    ParsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, priv_key.public_key().as_ref())
        .expect("pubkey")
        .verify_sig(signing_string.as_bytes(), &sig_bytes)
        .expect("Cavage RSA signature on POST /p/ must verify");

    // 2. Construct via ObjectStoreEngine::new(BackendConfig::Oci { ... })
    let new_engine = ObjectStoreEngine::new(BackendConfig::Oci {
        bucket: "bkt1".to_string(),
        namespace: "ns1".to_string(),
        region: "us-ashburn-1".to_string(),
        endpoint: Some(endpoint.clone()),
        credentials: Some(creds.clone()),
        tls_profile: vertebra_core::TlsProfile::Compatible,
        timeouts: Default::default(),
    })
    .expect("oci new engine");
    let res2 = new_engine
        .create_oci_par(
            "uploads/new.bin",
            OciParAccessType::ObjectWrite,
            600,
            now,
            None,
        )
        .await
        .expect("BackendConfig::Oci create_oci_par");
    assert_eq!(res2.access_type, "ObjectWrite");
    assert!(res2.name.starts_with("vtb-par-1700000000-"));

    // 3. Standalone create_oci_par helper
    let res3 = create_oci_par(
        "ns1",
        "bkt1",
        "us-ashburn-1",
        Some(&endpoint),
        &creds,
        "standalone/item.bin",
        OciParAccessType::ObjectReadWrite,
        1200,
        now,
        None,
        false,
        vertebra_core::TlsProfile::Compatible,
        Default::default(),
    )
    .await
    .expect("standalone create_oci_par");
    assert_eq!(res3.access_type, "ObjectReadWrite");

    // 4. Negative paths: 403, malicious accessUri, unauthenticated OCI, non-OCI, bad expiry.
    let err_403 = from_url_engine
        .create_oci_par(
            "forbidden.parquet",
            OciParAccessType::ObjectRead,
            600,
            now,
            None,
        )
        .await
        .expect_err("403 must fail");
    assert!(
        matches!(err_403, StorageError::Signing(ref m) if m.contains("403") && !m.contains("BEGIN PRIVATE KEY"))
    );

    let err_evil = from_url_engine
        .create_oci_par(
            "evil-uri.parquet",
            OciParAccessType::ObjectRead,
            600,
            now,
            None,
        )
        .await
        .expect_err("off-origin accessUri must be rejected");
    assert!(matches!(err_evil, StorageError::Signing(ref m) if m.contains("accessUri")));

    let unauth_engine = ObjectStoreEngine::new(BackendConfig::Oci {
        bucket: "bkt1".to_string(),
        namespace: "ns1".to_string(),
        region: "us-ashburn-1".to_string(),
        endpoint: Some(endpoint),
        credentials: None,
        tls_profile: vertebra_core::TlsProfile::Compatible,
        timeouts: Default::default(),
    })
    .expect("unauth oci engine");
    assert!(matches!(
        unauth_engine
            .create_oci_par("a.bin", OciParAccessType::ObjectRead, 600, now, None)
            .await,
        Err(StorageError::InvalidInput(_))
    ));

    let mem_engine = ObjectStoreEngine::new(BackendConfig::Memory).expect("mem");
    assert!(matches!(
        mem_engine
            .create_oci_par("a.bin", OciParAccessType::ObjectRead, 600, now, None)
            .await,
        Err(StorageError::InvalidInput(_))
    ));

    for bad_exp in [0_u64, 604_801_u64] {
        assert!(matches!(
            from_url_engine
                .create_oci_par("a.bin", OciParAccessType::ObjectRead, bad_exp, now, None)
                .await,
            Err(StorageError::InvalidInput(_))
        ));
    }

    server.abort();
}
