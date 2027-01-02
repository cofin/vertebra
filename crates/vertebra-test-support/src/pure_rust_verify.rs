//! Pure-Rust symbol-linkage helpers for verifying `vertebra-storage` and all 14 database
//! driver crates compile and link together with `default-features = false` (no `pyo3`).

use std::str::FromStr;

use bytes::Bytes;

/// Exercise concrete pure-Rust entry points across `vertebra-storage` and all 14 database drivers.
pub fn exercise_all_fifteen_pure_rust_crates() {
    let shm_name = vertebra_db::arrow_shm::next_shm_name("pure", '_');
    assert!(!shm_name.is_empty());

    let storage = verify_storage::store::ObjectStoreEngine::from_url("memory://", None)
        .expect("vertebra-storage memory engine");
    assert_eq!(storage.scheme(), "memory");

    let bq_tls = verify_bigquery::client::parse_tls_profile("compatible")
        .expect("vertebra-bigquery tls_profile");
    assert_eq!(bq_tls.as_str(), "compatible");

    let sanitized = verify_databricks::errors::sanitize_secret_text("Bearer top-secret-token");
    assert!(!sanitized.contains("top-secret-token"));

    let db2_sec =
        verify_db2::config::parse_security_option(Some("SSL")).expect("vertebra-db2 security");
    assert_eq!(db2_sec, verify_db2::config::Db2SecurityMode::Ssl);

    verify_duckdb::validate_sql_identifier("events", "table").expect("vertebra-duckdb identifier");

    let mongo_standard = verify_mongodb::config::parse_uuid_representation("standard")
        .expect("vertebra-mongodb uuid representation");
    assert!(mongo_standard);

    let (mssql_host, mssql_inst) =
        verify_mssql::config::split_host_instance("db.internal\\SQLEXPRESS")
            .expect("vertebra-mssql host/instance");
    assert_eq!(mssql_host, "db.internal");
    assert_eq!(mssql_inst.as_deref(), Some("SQLEXPRESS"));

    let mysql_kind = verify_mysql::classify_mysql_error(1062, Some("23000"));
    assert_eq!(mysql_kind, verify_mysql::MySQLErrorKind::IntegrityError);

    let ora_code =
        verify_oracle::errors::extract_ora_code("ORA-00942: table or view does not exist");
    assert_eq!(ora_code, Some(942));

    let pg_ssl =
        verify_postgres::config::parse_strict_sslmode("require").expect("vertebra-postgres ssl");
    assert_eq!(pg_ssl.as_str(), "require");

    assert_eq!(verify_redis::crc16_xmodem_bytes(b"123456789"), 0x31C3);
    assert_eq!(
        verify_redis::redis_hash_slot_bytes(b"{user}:1"),
        verify_redis::redis_hash_slot_bytes(b"{user}:2")
    );
    assert_eq!(
        verify_redis::parse_cluster_redirect_str("MOVED 3999 127.0.0.1:6381"),
        Some(("MOVED".to_string(), 3999, "127.0.0.1".to_string(), 6381))
    );

    let spanner_tls =
        verify_spanner::client::parse_tls_profile("strict").expect("vertebra-spanner tls");
    assert_eq!(spanner_tls.as_str(), "strict");

    let sqlite_cfg = verify_sqlite::config::SqliteClientConfig::default();
    assert_eq!(sqlite_cfg.path, ":memory:");
    let sqlite_sync = verify_sqlite::config::SqliteSynchronous::from_str("FULL")
        .expect("vertebra-sqlite synchronous");
    assert_eq!(sqlite_sync.as_str(), "FULL");

    verify_sybase::config::validate_database_name("master").expect("vertebra-sybase db name");

    assert_eq!(verify_valkey::crc16_xmodem(b"123456789"), 0x31C3);
    assert_eq!(
        verify_valkey::valkey_hash_slot(b"{user}:1"),
        verify_valkey::valkey_hash_slot(b"{user}:2")
    );
}

/// Round-trip an in-memory object through `vertebra-storage` using `vertebra_db::runtime::block_on_db`.
pub fn roundtrip_memory_storage(key: &str, payload: &'static [u8]) -> Bytes {
    let engine = verify_storage::store::ObjectStoreEngine::from_url("memory://", None)
        .expect("construct in-memory ObjectStoreEngine without pyo3");
    let body = Bytes::from_static(payload);
    vertebra_db::runtime::block_on_db(async {
        engine.put(key, body.clone()).await.expect("put object");
        engine.get(key).await.expect("get object")
    })
}
