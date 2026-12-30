use super::*;
use crate::exec::parse_arrow_ipc_batches;
use arrow_schema::Field;
use vertebra_db::arrow_shm::ShmArrowFrameHeader;

fn make_pool(max_connections: usize) -> Arc<DuckDBInner> {
    DuckDBInner::open(
        ":memory:",
        false,
        max_connections,
        Some(256 * 1024 * 1024),
        Some(2),
        None,
        false,
        false,
        false,
        None,
        None,
        None,
    )
    .expect("in-memory pool should open")
}

#[test]
fn test_cacheable_single_statement_classification() {
    for (sql, expected) in [
        ("SELECT 1", Some("SELECT 1")),
        ("  SELECT ?  ", Some("SELECT ?")),
        ("SELECT 'a;b'", Some("SELECT 'a;b'")),
        ("SELECT 1; SELECT 2", None),
        ("", None),
        ("   ", None),
        ("-- note\nALTER TABLE t ADD COLUMN c INT", None),
        ("/* x */ DROP TABLE t", None),
        ("SET schema = 'alt'", None),
        ("create table t(a int)", None),
    ] {
        assert_eq!(cacheable_single_statement(sql), expected, "{sql:?}");
    }
}

#[test]
fn test_named_parameters_preserve_quoted_utf8_and_comments() {
    let sql = r#"SELECT 'café :v', "α:β", $tag$:v;$tag$, :v::INT /* 外 /* :v */ :v */ -- Å"#;
    assert_eq!(
        normalize_named_sql(sql),
        r#"SELECT 'café :v', "α:β", $tag$:v;$tag$, $v::INT /* 外 /* :v */ :v */ -- Å"#
    );
    assert_eq!(cacheable_single_statement(sql), Some(sql));
}

#[test]
fn escape_literals_only_consume_backslashes_after_an_e_prefix() {
    for literal in [
        r"E'it\'s ; :inside'",
        r"e'it\'s \\'",
        r"'plain\'",
        r"name'plain\'",
    ] {
        let sql = format!("SELECT {literal}, :v");
        assert_eq!(normalize_named_sql(&sql), format!("SELECT {literal}, $v"));
        assert_eq!(cacheable_single_statement(&sql), Some(sql.as_str()));
        assert_eq!(
            cacheable_single_statement(&format!("{sql}; DROP TABLE t")),
            None
        );
    }
}

#[test]
fn test_statement_facts_report_cacheable_and_schema_flags() {
    let pool = make_pool(1);
    assert!(pool.statement_facts("SELECT 1").cacheable);
    for sql in ["DROP TABLE t", "SELECT 1; DROP TABLE t"] {
        let facts = pool.statement_facts(sql);
        assert!(facts.invalidates_schema);
        assert!(!facts.cacheable);
    }
}

#[test]
fn test_cached_statements_survive_schema_changes_across_workers() {
    let pool = make_pool(2);
    let flag = CancelFlag::new(0);
    let execute = |sql: &str| {
        pool.execute_sql(sql.into(), BoundParams::Empty, &flag)
            .unwrap()
    };
    let read = || {
        // Hold the writer while routing the read through a lazily cloned reader.
        pool.writer
            .execute(&flag, &pool.schema_epoch, false, |_| {
                pool.query_sql("SELECT * FROM t".into(), BoundParams::Empty, &flag)
            })
            .unwrap()
    };
    execute("CREATE TABLE t(a INT)");
    execute("INSERT INTO t VALUES (1)");
    for _ in 0..3 {
        assert_eq!(read().rows[0], [DuckValue::Int(1)]);
    }
    execute("ALTER TABLE t ADD COLUMN extra INTEGER");
    assert_eq!(read().columns, ["a", "extra"]);
    execute("DROP TABLE t");
    execute("CREATE TABLE t(a VARCHAR)");
    execute("INSERT INTO t VALUES ('new')");
    assert_eq!(read().rows[0], [DuckValue::Text("new".into())]);
    let reader_epoch = pool
        .readers
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)[0]
        .observed_epoch
        .load(Ordering::Relaxed);
    assert_eq!(reader_epoch, pool.schema_epoch.load(Ordering::Acquire));
}

#[test]
fn test_cached_statement_rollback_and_savepoint_invalidation() {
    let pool = make_pool(2);
    let flag = CancelFlag::new(0);
    let read = || pool.query_sql("SELECT count(*) FROM r".into(), BoundParams::Empty, &flag);
    for savepoint in [false, true] {
        pool.begin_tx(&flag).unwrap();
        if savepoint {
            pool.savepoint_tx("sp").unwrap();
        }
        pool.execute_sql("CREATE TABLE r(a INT)".into(), BoundParams::Empty, &flag)
            .unwrap();
        assert_eq!(read().unwrap().rows[0], [DuckValue::BigInt(0)]);
        if savepoint {
            pool.rollback_to_savepoint_tx("sp", &flag).unwrap();
        } else {
            pool.rollback_tx(&flag).unwrap();
        }
        assert!(matches!(read(), Err(DuckDBClientError::Programming(_))));
    }
    pool.rollback_tx(&flag).unwrap();
}

#[test]
fn test_failed_cached_statement_is_discarded() {
    let pool = make_pool(1);
    let flag = CancelFlag::new(0);
    let cast = |s: &str| {
        pool.query_sql(
            "SELECT CAST(? AS INTEGER)".into(),
            BoundParams::Positional(vec![DuckValue::Text(s.into())]),
            &flag,
        )
    };
    assert!(matches!(cast("x"), Err(DuckDBClientError::Data(_))));
    assert_eq!(cast("7").unwrap().rows[0], [DuckValue::Int(7)]);
}

#[test]
fn test_statement_cache_disabled_with_zero_capacity() {
    let pool = DuckDBInner::open_with_statement_cache_size(
        ":memory:",
        false,
        1,
        None,
        Some(2),
        None,
        false,
        false,
        false,
        None,
        None,
        None,
        0,
    )
    .unwrap();
    assert_eq!(pool.statement_cache_size, 0);
    let flag = CancelFlag::new(0);
    pool.execute_sql(
        "CREATE TABLE t AS SELECT 1 AS a".into(),
        BoundParams::Empty,
        &flag,
    )
    .unwrap();
    let read = || {
        pool.query_sql(
            "SELECT * FROM t WHERE a = ?".into(),
            BoundParams::Positional(vec![DuckValue::Int(1)]),
            &flag,
        )
        .unwrap()
    };
    assert_eq!(read().columns, ["a"]);
    assert_eq!(read().rows[0], [DuckValue::Int(1)]);
    pool.execute_sql(
        "ALTER TABLE t RENAME COLUMN a TO b".into(),
        BoundParams::Empty,
        &flag,
    )
    .unwrap();
    assert_eq!(
        pool.query_sql("SELECT * FROM t".into(), BoundParams::Empty, &flag)
            .unwrap()
            .columns,
        ["b"]
    );
}

#[test]
fn test_pool_bootstrap_and_shared_catalog() {
    let pool = make_pool(4);
    assert!(pool.is_in_memory);
    assert_eq!(pool.max_connections, 4);
    assert!(
        pool.bootstrap_statements
            .iter()
            .any(|s| s.contains("memory_limit"))
    );

    let flag = pool.register_cancel_flag();
    pool.execute_sql(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, label VARCHAR, score DOUBLE)".to_string(),
        BoundParams::Empty,
        &flag,
    )
    .expect("DDL should succeed");

    let sets = vec![
        BoundParams::Positional(vec![
            DuckValue::Int(1),
            DuckValue::Text("alpha".to_string()),
            DuckValue::Double(1.5),
        ]),
        BoundParams::Positional(vec![
            DuckValue::Int(2),
            DuckValue::Text("beta".to_string()),
            DuckValue::Double(2.5),
        ]),
    ];
    let inserted = pool
        .execute_many_sql(
            "INSERT INTO items VALUES (?, ?, ?)".to_string(),
            sets,
            &flag,
        )
        .expect("execute_many should succeed");
    assert_eq!(inserted, 2);

    let mut named = HashMap::new();
    named.insert("min_score".to_string(), DuckValue::Double(2.0));
    let res = pool
        .query_sql(
            "SELECT id, label FROM items WHERE score >= :min_score".to_string(),
            BoundParams::Named(named),
            &flag,
        )
        .expect("named query should succeed");
    assert_eq!(res.columns, vec!["id", "label"]);
    assert_eq!(res.rows.len(), 1);
}

#[test]
fn test_transactions_and_error_classification() {
    let pool = make_pool(2);
    let flag = pool.register_cancel_flag();
    pool.execute_sql(
        "CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INTEGER)".to_string(),
        BoundParams::Empty,
        &flag,
    )
    .unwrap();

    pool.begin_tx(&flag).unwrap();
    assert!(pool.in_transaction.load(Ordering::Acquire));
    pool.execute_sql(
        "INSERT INTO accounts VALUES (1, 100)".to_string(),
        BoundParams::Empty,
        &flag,
    )
    .unwrap();
    pool.rollback_tx(&flag).unwrap();
    assert!(!pool.in_transaction.load(Ordering::Acquire));

    let res = pool
        .query_sql(
            "SELECT COUNT(*) AS cnt FROM accounts".to_string(),
            BoundParams::Empty,
            &flag,
        )
        .unwrap();
    assert_eq!(res.rows[0][0], DuckValue::BigInt(0));

    pool.begin_tx(&flag).unwrap();
    pool.execute_sql(
        "INSERT INTO accounts VALUES (1, 250)".to_string(),
        BoundParams::Empty,
        &flag,
    )
    .unwrap();
    pool.commit_tx(&flag).unwrap();

    let dup_err = pool
        .execute_sql(
            "INSERT INTO accounts VALUES (1, 500)".to_string(),
            BoundParams::Empty,
            &flag,
        )
        .unwrap_err();
    assert!(matches!(dup_err, DuckDBClientError::Integrity(_)));

    let syntax_err = pool
        .execute_sql("SELEC BROKEN".to_string(), BoundParams::Empty, &flag)
        .unwrap_err();
    assert!(matches!(syntax_err, DuckDBClientError::Programming(_)));
}

#[test]
fn test_arrow_shm_and_appender_roundtrip() {
    let pool = make_pool(2);
    let flag = pool.register_cancel_flag();
    pool.execute_sql(
        "CREATE TABLE metrics (id INTEGER, name VARCHAR, val DOUBLE)".to_string(),
        BoundParams::Empty,
        &flag,
    )
    .unwrap();
    pool.execute_sql(
        "INSERT INTO metrics VALUES (1, 'cpu', 0.75), (2, 'mem', 0.50), (3, 'io', 0.25)"
            .to_string(),
        BoundParams::Empty,
        &flag,
    )
    .unwrap();

    let (shm_name, byte_len, row_count, region) = match pool
        .query_arrow_payload(
            "SELECT id, name, val FROM metrics ORDER BY id".to_string(),
            BoundParams::Empty,
            2,
            0,
            &flag,
        )
        .expect("query_arrow_payload should succeed")
    {
        ArrowResultPayload::Shm {
            shm_name,
            byte_len,
            row_count,
            region,
        } => (shm_name, byte_len, row_count, region),
        ArrowResultPayload::Inline { .. } => {
            panic!("expected shared-memory VTBARROW payload for threshold_rows = 0")
        }
    };
    assert_eq!(row_count, 3);
    assert!(byte_len > 0);

    assert!(shm_name.len() <= 31);
    let full_region_len = region.len();
    assert!(full_region_len >= ShmArrowFrameHeader::SIZE + byte_len);
    // SAFETY: `region` maps `full_region_len` readable bytes immobilized by `Arc`.
    let full_slice = unsafe { std::slice::from_raw_parts(region.as_ptr(), full_region_len) };
    assert_eq!(&full_slice[..8], b"VTBARROW");

    let loaded = pool
        .load_arrow_bulk(
            "metrics_copy".to_string(),
            BulkLoadSource::ArrowIpc(full_slice.to_vec()),
            None,
            true,
            &flag,
        )
        .expect("load_arrow_bulk should succeed on page-padded VTBARROW slice");
    assert_eq!(loaded, 3);

    let verify = pool
        .query_sql(
            "SELECT COUNT(*) FROM metrics_copy".to_string(),
            BoundParams::Empty,
            &flag,
        )
        .unwrap();
    assert_eq!(verify.rows[0][0], DuckValue::BigInt(3));
}

#[test]
fn test_mutating_cte_journal_and_arrow_ipc_file_padding() {
    let pool = make_pool(2);
    let flag = pool.register_cancel_flag();
    pool.execute_sql(
        "CREATE TABLE cte_tbl (id INTEGER PRIMARY KEY, label VARCHAR)".to_string(),
        BoundParams::Empty,
        &flag,
    )
    .unwrap();

    pool.begin_tx(&flag).unwrap();
    pool.savepoint_tx("sp_before_cte").unwrap();
    let cte_res = pool
        .query_sql(
            "/* lead comment */ WITH src AS (SELECT 10 AS id, 'cte_row' AS label) INSERT INTO cte_tbl SELECT * FROM src RETURNING id".to_string(),
            BoundParams::Empty,
            &flag,
        )
        .unwrap();
    assert_eq!(cte_res.rows.len(), 1);
    pool.savepoint_tx("sp_after_cte").unwrap();
    pool.execute_sql(
        "INSERT INTO cte_tbl VALUES (20, 'discarded')".to_string(),
        BoundParams::Empty,
        &flag,
    )
    .unwrap();
    pool.rollback_to_savepoint_tx("sp_after_cte", &flag)
        .unwrap();
    pool.commit_tx(&flag).unwrap();

    let kept = pool
        .query_sql(
            "SELECT id, label FROM cte_tbl ORDER BY id".to_string(),
            BoundParams::Empty,
            &flag,
        )
        .unwrap();
    assert_eq!(kept.rows.len(), 1);
    assert_eq!(kept.rows[0][0], DuckValue::Int(10));

    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(arrow_array::Int32Array::from(vec![7, 8]))],
    )
    .unwrap();
    let mut file_bytes = Vec::new();
    {
        let mut fw = arrow_ipc::writer::FileWriter::try_new(&mut file_bytes, &schema).unwrap();
        fw.write(&batch).unwrap();
        fw.finish().unwrap();
    }
    let header = ShmArrowFrameHeader {
        magic: *b"VTBARROW",
        byte_len: file_bytes.len() as u64,
    };
    let mut padded_frame = Vec::with_capacity(4096);
    padded_frame.extend_from_slice(&header.to_bytes());
    padded_frame.extend_from_slice(&file_bytes);
    padded_frame.resize(4096, 0);
    let (parsed_schema, parsed_batches) = parse_arrow_ipc_batches(&padded_frame)
        .expect("page-padded VTBARROW wrapping Arrow IPC File should parse");
    assert_eq!(parsed_schema.fields().len(), 1);
    assert_eq!(parsed_batches[0].num_rows(), 2);
}

#[test]
fn test_shared_secret_catalog_across_pooled_workers() {
    let pool = make_pool(3);
    let flag = pool.register_cancel_flag();
    pool.execute_sql(
        "CREATE OR REPLACE SECRET test_http_secret (TYPE http, BEARER_TOKEN 'tok_v1')".to_string(),
        BoundParams::Empty,
        &flag,
    )
    .expect("CREATE OR REPLACE SECRET TYPE http should succeed");

    for _ in 0..4 {
        let res = pool
            .query_sql(
                "SELECT name, type FROM duckdb_secrets() WHERE name = 'test_http_secret'"
                    .to_string(),
                BoundParams::Empty,
                &flag,
            )
            .expect("reader worker should see shared SecretManager catalog");
        assert_eq!(res.rows.len(), 1);
        assert_eq!(
            res.rows[0][0],
            DuckValue::Text("test_http_secret".to_string())
        );
        assert_eq!(res.rows[0][1], DuckValue::Text("http".to_string()));
    }
}

fn run(pool: &DuckDBInner, sql: &str, params: BoundParams) -> StatementOutcome {
    let flag = pool.register_cancel_flag();
    pool.run_statement(sql.to_string(), params, &flag)
        .unwrap_or_else(|err| panic!("{sql} should succeed: {err}"))
}

#[test]
fn test_run_statement_outcomes() {
    let pool = make_pool(2);

    let query = run(&pool, "SELECT 1 AS a", BoundParams::Empty);
    assert_eq!(query.columns, Some(vec!["a".to_string()]));
    assert_eq!(query.rows.len(), 1);
    assert_eq!(query.rowcount, -1);

    let ddl = run(
        &pool,
        "CREATE TABLE outcome_tbl (id INTEGER PRIMARY KEY, label VARCHAR)",
        BoundParams::Empty,
    );
    assert_eq!(ddl.columns, None);
    assert!(ddl.rows.is_empty());
    assert_eq!(ddl.rowcount, 0);

    let empty = run(
        &pool,
        "SELECT id, label FROM outcome_tbl WHERE 1 = 0",
        BoundParams::Empty,
    );
    assert_eq!(
        empty.columns,
        Some(vec!["id".to_string(), "label".to_string()])
    );
    assert!(empty.rows.is_empty());
    assert_eq!(empty.rowcount, -1);

    let insert = run(
        &pool,
        "INSERT INTO outcome_tbl VALUES (1, 'a'), (2, 'b')",
        BoundParams::Empty,
    );
    assert_eq!(insert.columns, None);
    assert!(insert.rows.is_empty());
    assert_eq!(insert.rowcount, 2);

    let returning = run(
        &pool,
        "INSERT INTO outcome_tbl VALUES (3, 'c'), (4, 'd') RETURNING id",
        BoundParams::Empty,
    );
    assert_eq!(returning.columns, Some(vec!["id".to_string()]));
    assert_eq!(returning.rows.len(), 2);
    assert_eq!(returning.rowcount, 2);

    let mut named = HashMap::new();
    named.insert("v".to_string(), DuckValue::Int(7));
    let named_res = run(&pool, "SELECT $v AS v", BoundParams::Named(named));
    assert_eq!(named_res.columns, Some(vec!["v".to_string()]));
    assert_eq!(named_res.rows, vec![vec![DuckValue::Int(7)]]);

    let mut colon_named = HashMap::new();
    colon_named.insert("min_id".to_string(), DuckValue::Int(3));
    let colon_res = run(
        &pool,
        "SELECT id FROM outcome_tbl WHERE id >= :min_id ORDER BY id",
        BoundParams::Named(colon_named),
    );
    assert_eq!(colon_res.rows.len(), 2);
}

#[test]
fn test_run_statement_transaction_control_and_many() {
    let pool = make_pool(2);
    run(
        &pool,
        "CREATE TABLE tx_tbl (id INTEGER PRIMARY KEY)",
        BoundParams::Empty,
    );

    let begin = run(&pool, "BEGIN", BoundParams::Empty);
    assert_eq!(begin.columns, None);
    assert_eq!(begin.rowcount, 0);
    assert!(pool.in_transaction.load(Ordering::Acquire));
    let inserted = run(&pool, "INSERT INTO tx_tbl VALUES (1)", BoundParams::Empty);
    assert_eq!(inserted.rowcount, 1);
    let rollback = run(&pool, "ROLLBACK;", BoundParams::Empty);
    assert_eq!(rollback.columns, None);
    assert_eq!(rollback.rowcount, 0);
    assert!(!pool.in_transaction.load(Ordering::Acquire));
    let count = run(&pool, "SELECT COUNT(*) FROM tx_tbl", BoundParams::Empty);
    assert_eq!(count.rows[0][0], DuckValue::BigInt(0));

    let flag = pool.register_cancel_flag();
    let sets = (1..=3)
        .map(|id| BoundParams::Positional(vec![DuckValue::Int(id)]))
        .collect();
    let many = pool
        .run_statement_many("INSERT INTO tx_tbl VALUES (?)".to_string(), sets, &flag)
        .expect("run_statement_many should succeed");
    assert_eq!(many.columns, None);
    assert!(many.rows.is_empty());
    assert_eq!(many.rowcount, 3);

    let none = pool
        .run_statement_many(
            "INSERT INTO tx_tbl VALUES (?)".to_string(),
            Vec::new(),
            &flag,
        )
        .expect("empty run_statement_many should succeed");
    assert_eq!(none.rowcount, 0);
    let count = run(&pool, "SELECT COUNT(*) FROM tx_tbl", BoundParams::Empty);
    assert_eq!(count.rows[0][0], DuckValue::BigInt(3));
}

#[test]
fn test_run_statement_rejects_mutation_on_read_only_database() {
    let dir = tempfile::tempdir().expect("tempdir should be created");
    let path = dir.path().join("ro.duckdb");
    let path_str = path.to_str().expect("tempdir path should be UTF-8");
    let open = |read_only: bool| {
        DuckDBInner::open(
            path_str, read_only, 1, None, None, None, false, false, false, None, None, None,
        )
        .expect("file-backed pool should open")
    };
    let writer = open(false);
    run(
        &writer,
        "CREATE TABLE ro_tbl (id INTEGER)",
        BoundParams::Empty,
    );
    writer.close_all();
    drop(writer);

    let reader = open(true);
    let flag = reader.register_cancel_flag();
    for sql in [
        "INSERT INTO ro_tbl VALUES (1)",
        "INSERT INTO ro_tbl VALUES (1) RETURNING id",
    ] {
        let err = reader
            .run_statement(sql.to_string(), BoundParams::Empty, &flag)
            .unwrap_err();
        assert!(
            matches!(err, DuckDBClientError::Programming(_)),
            "{sql}: {err}"
        );
    }
    let many_err = reader
        .run_statement_many(
            "INSERT INTO ro_tbl VALUES (?)".to_string(),
            vec![BoundParams::Positional(vec![DuckValue::Int(1)])],
            &flag,
        )
        .unwrap_err();
    assert!(matches!(many_err, DuckDBClientError::Programming(_)));
    let rows = run(&reader, "SELECT COUNT(*) FROM ro_tbl", BoundParams::Empty);
    assert_eq!(rows.rows[0][0], DuckValue::BigInt(0));
}

#[test]
fn test_temporary_secret_ddl_allowed_on_read_only_database() {
    assert!(!is_mutating_sql(
        "CREATE TEMPORARY SECRET s1 (TYPE http, BEARER_TOKEN 'tok')"
    ));
    assert!(!is_mutating_sql(
        "CREATE OR REPLACE TEMPORARY SECRET s1 (TYPE http, BEARER_TOKEN 'tok');"
    ));
    assert!(!is_mutating_sql(
        "CREATE OR REPLACE TEMP SECRET s1 (TYPE http, BEARER_TOKEN 'tok')"
    ));
    assert!(!is_mutating_sql("DROP TEMPORARY SECRET IF EXISTS s1"));
    assert!(!is_mutating_sql("DROP TEMP SECRET IF EXISTS s1"));
    assert!(is_mutating_sql(
        "CREATE SECRET s1 (TYPE http, BEARER_TOKEN 'tok')"
    ));
    assert!(is_mutating_sql(
        "CREATE PERSISTENT SECRET s1 (TYPE http, BEARER_TOKEN 'tok')"
    ));
    assert!(is_mutating_sql("DROP SECRET s1"));
    assert!(is_mutating_sql("CREATE TEMPORARY TABLE tmp_t (id INTEGER)"));
    assert!(is_mutating_sql(
        "CREATE TEMPORARY SECRET s1 (TYPE http); INSERT INTO t VALUES (1)"
    ));

    let dir = tempfile::tempdir().expect("tempdir should be created");
    let path = dir.path().join("ro_secret.duckdb");
    let path_str = path.to_str().expect("tempdir path should be UTF-8");
    let writer = DuckDBInner::open(
        path_str, false, 1, None, None, None, false, false, false, None, None, None,
    )
    .expect("writer pool should open");
    run(
        &writer,
        "CREATE TABLE ro_sec_tbl (id INTEGER)",
        BoundParams::Empty,
    );
    writer.close_all();
    drop(writer);

    let reader = DuckDBInner::open(
        path_str, true, 1, None, None, None, false, false, false, None, None, None,
    )
    .expect("read-only pool should open");
    let flag = reader.register_cancel_flag();
    reader
        .execute_sql(
            "CREATE OR REPLACE TEMPORARY SECRET ro_http (TYPE http, BEARER_TOKEN 'tok1')"
                .to_string(),
            BoundParams::Empty,
            &flag,
        )
        .expect("temporary secret creation should succeed on read-only connection");
    let visible = reader
        .query_sql(
            "SELECT name FROM duckdb_secrets() WHERE name = 'ro_http'".to_string(),
            BoundParams::Empty,
            &flag,
        )
        .expect("duckdb_secrets query should succeed");
    assert_eq!(visible.rows.len(), 1);
    reader
        .execute_sql(
            "DROP TEMPORARY SECRET ro_http".to_string(),
            BoundParams::Empty,
            &flag,
        )
        .expect("temporary secret drop should succeed on read-only connection");
}

#[test]
fn test_statement_facts_cache() {
    let pool = make_pool(1);
    assert_eq!(pool.statement_facts_len(), 0);
    run(&pool, "SELECT 1 AS a", BoundParams::Empty);
    run(&pool, "SELECT 1 AS a", BoundParams::Empty);
    assert_eq!(pool.statement_facts_len(), 1);

    let select = pool.statement_facts("SELECT :v AS v");
    assert!(select.read_only && select.returns_rows);
    assert!(!select.mutating && !select.maybe_tx_control);
    assert_eq!(&*select.named_sql, "SELECT $v AS v");
    let insert = pool.statement_facts("INSERT INTO t VALUES (1)");
    assert!(insert.mutating && !insert.read_only && !insert.returns_rows);
    for sql in [
        "BEGIN",
        "START TRANSACTION",
        "COMMIT",
        "END TRANSACTION",
        "ROLLBACK TO sp",
        "ABORT",
        "SAVEPOINT sp",
        "RELEASE sp",
    ] {
        assert!(pool.statement_facts(sql).maybe_tx_control, "{sql}");
    }

    let fresh = make_pool(1);
    for idx in 0..=STATEMENT_FACTS_CAPACITY {
        fresh.statement_facts(&format!("SELECT {idx}"));
    }
    assert_eq!(fresh.statement_facts_len(), STATEMENT_FACTS_CAPACITY);
}

#[test]
fn test_load_arrow_ffi_stream_and_savepoint_replay() {
    use arrow_array::ffi_stream::{FFI_ArrowArrayStream, RecordBatchStreamReader};
    use arrow_array::{Int64Array, RecordBatchIterator, RecordBatchReader, StringArray};

    let inner = DuckDBInner::open(
        ":memory:",
        false,
        1,
        None,
        Some(1),
        None,
        false,
        false,
        false,
        None,
        None,
        None,
    )
    .expect("open duckdb");
    let cancel = CancelFlag::new(0);
    inner
        .execute_sql(
            "CREATE TABLE ffi_items (id BIGINT, label VARCHAR)".to_string(),
            BoundParams::Empty,
            &cancel,
        )
        .expect("create table");

    let make_stream = |ids: Vec<i64>, labels: Vec<&str>| -> ArrowFfiInput {
        let schema = Arc::new(Schema::new(vec![
            Field::new("label", DataType::Utf8, false),
            Field::new("id", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(labels)),
                Arc::new(Int64Array::from(ids)),
            ],
        )
        .expect("batch");
        let reader: Box<dyn RecordBatchReader + Send> =
            Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema));
        let mut ffi_stream = FFI_ArrowArrayStream::new(reader);
        // SAFETY: freshly constructed FFI_ArrowArrayStream.
        let stream_reader = unsafe { RecordBatchStreamReader::from_raw(&raw mut ffi_stream) }
            .expect("stream reader");
        ArrowFfiInput::from_stream(stream_reader)
    };

    inner.begin_tx(&cancel).expect("begin");
    let n1 = inner
        .load_arrow_bulk(
            "ffi_items".to_string(),
            BulkLoadSource::ArrowStream(make_stream(vec![1, 2], vec!["a", "b"])),
            Some(vec!["id".to_string(), "label".to_string()]),
            false,
            &cancel,
        )
        .expect("first ffi load");
    assert_eq!(n1, 2);

    inner.savepoint_tx("sp1").expect("savepoint");
    let n2 = inner
        .load_arrow_bulk(
            "ffi_items".to_string(),
            BulkLoadSource::ArrowStream(make_stream(vec![3], vec!["c"])),
            Some(vec!["id".to_string(), "label".to_string()]),
            false,
            &cancel,
        )
        .expect("second ffi load");
    assert_eq!(n2, 1);

    inner
        .rollback_to_savepoint_tx("sp1", &cancel)
        .expect("rollback savepoint");
    inner.commit_tx(&cancel).expect("commit");

    let res = inner
        .query_sql(
            "SELECT id, label FROM ffi_items ORDER BY id".to_string(),
            BoundParams::Empty,
            &cancel,
        )
        .expect("query");
    assert_eq!(
        res.rows,
        vec![
            vec![DuckValue::BigInt(1), DuckValue::Text("a".to_string())],
            vec![DuckValue::BigInt(2), DuckValue::Text("b".to_string())],
        ]
    );
}

#[test]
fn test_lazy_pool_startup_opens_single_writer_and_validates_options() {
    let pool = DuckDBInner::open_with_pool_options(
        ":memory:",
        false,
        6,
        Some(256 * 1024 * 1024),
        Some(2),
        None,
        false,
        false,
        false,
        None,
        None,
        None,
        DEFAULT_STATEMENT_CACHE_SIZE,
        3,
        None,
    )
    .expect("lazy pool should open");
    assert_eq!(pool.open_connections(), 1);
    assert_eq!(pool.min_connections, 3);
    assert_eq!(pool.pool_recycle_seconds, None);
    pool.close_all();
    assert_eq!(pool.open_connections(), 0);

    for (max_c, min_c, recycle) in [(0, 1, None), (4, 0, None), (4, 5, None), (4, 1, Some(0))] {
        let err = DuckDBInner::open_with_pool_options(
            ":memory:",
            false,
            max_c,
            None,
            None,
            None,
            false,
            false,
            false,
            None,
            None,
            None,
            DEFAULT_STATEMENT_CACHE_SIZE,
            min_c,
            recycle,
        )
        .unwrap_err();
        assert!(
            matches!(err, DuckDBClientError::InvalidInput(_)),
            "max={max_c}, min={min_c}, recycle={recycle:?}: {err}"
        );
    }
}

#[test]
fn test_lazy_pool_contention_scales_readers_with_bootstrap() {
    let pool = DuckDBInner::open_with_pool_options(
        ":memory:",
        false,
        4,
        Some(256 * 1024 * 1024),
        Some(2),
        None,
        false,
        false,
        false,
        None,
        None,
        Some(vec!["SET default_null_order = 'nulls_first'".to_string()]),
        DEFAULT_STATEMENT_CACHE_SIZE,
        2,
        None,
    )
    .expect("pool with init_statements should open");
    assert_eq!(pool.open_connections(), 1);
    let flag = CancelFlag::new(0);
    let barrier = Arc::new(std::sync::Barrier::new(3));
    pool.writer
        .execute(&flag, &pool.schema_epoch, false, |_| {
            std::thread::scope(|scope| {
                let mut handles = Vec::new();
                for _ in 0..2 {
                    let pool = Arc::clone(&pool);
                    let flag = Arc::clone(&flag);
                    let barrier = Arc::clone(&barrier);
                    handles.push(scope.spawn(move || {
                        barrier.wait();
                        pool.query_sql(
                            "SELECT current_setting('default_null_order')".to_string(),
                            BoundParams::Empty,
                            &flag,
                        )
                        .expect("concurrent reader query should succeed")
                    }));
                }
                barrier.wait();
                for handle in handles {
                    let res = handle.join().expect("thread should join");
                    assert_eq!(res.rows[0], [DuckValue::Text("NULLS_FIRST".to_string())]);
                }
            });
            Ok(())
        })
        .expect("writer execute should succeed");
    let open = pool.open_connections();
    assert!(
        (2..=4).contains(&open),
        "expected reader scale-up between 2 and 4, got {open}"
    );
}

#[test]
fn test_opportunistic_idle_shrink_with_synthetic_instant() {
    let pool = DuckDBInner::open_with_pool_options(
        ":memory:",
        false,
        4,
        Some(256 * 1024 * 1024),
        Some(2),
        None,
        false,
        false,
        false,
        None,
        None,
        None,
        DEFAULT_STATEMENT_CACHE_SIZE,
        2,
        None,
    )
    .expect("pool should open");
    let flag = CancelFlag::new(0);
    let barrier = Arc::new(std::sync::Barrier::new(4));
    pool.writer
        .execute(&flag, &pool.schema_epoch, false, |_| {
            std::thread::scope(|scope| {
                let mut handles = Vec::new();
                for _ in 0..3 {
                    let pool = Arc::clone(&pool);
                    let flag = Arc::clone(&flag);
                    let barrier = Arc::clone(&barrier);
                    handles.push(scope.spawn(move || {
                        let checkout = pool.select_worker(true).expect("reader checkout");
                        checkout
                            .slot
                            .execute(&flag, &pool.schema_epoch, false, |_| {
                                barrier.wait();
                                Ok(())
                            })
                            .expect("reader execute");
                    }));
                }
                barrier.wait();
                for handle in handles {
                    handle.join().expect("thread should join");
                }
            });
            Ok(())
        })
        .expect("writer execute should succeed");
    assert_eq!(pool.open_connections(), 4);

    let pinned_reader = {
        let readers = pool
            .readers
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Arc::clone(&readers[0])
    };
    pinned_reader.busy.store(true, Ordering::Release);
    let expired_now = Instant::now() + Duration::from_secs(DEFAULT_IDLE_SHRINK_SECONDS + 1);
    pool.evict_idle_readers_at(expired_now);
    assert_eq!(pool.open_connections(), 2);
    {
        let readers = pool
            .readers
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        assert_eq!(readers.len(), 1);
        assert!(Arc::ptr_eq(&readers[0], &pinned_reader));
    }

    pinned_reader.busy.store(false, Ordering::Release);
    pool.evict_idle_readers_at(expired_now);
    assert_eq!(pool.open_connections(), 2);
}

#[test]
fn test_opportunistic_age_recycle_and_writer_tx_guard() {
    let pool = DuckDBInner::open_with_pool_options(
        ":memory:",
        false,
        4,
        Some(256 * 1024 * 1024),
        Some(2),
        None,
        false,
        false,
        false,
        None,
        None,
        None,
        DEFAULT_STATEMENT_CACHE_SIZE,
        2,
        Some(5),
    )
    .expect("pool with recycle should open");
    let flag = CancelFlag::new(0);
    run(
        &pool,
        "CREATE TABLE mem_keep (id INTEGER)",
        BoundParams::Empty,
    );
    run(
        &pool,
        "INSERT INTO mem_keep VALUES (42)",
        BoundParams::Empty,
    );

    pool.writer
        .execute(&flag, &pool.schema_epoch, false, |_| {
            pool.query_sql(
                "SELECT count(*) FROM mem_keep".to_string(),
                BoundParams::Empty,
                &flag,
            )
        })
        .expect("reader query should succeed");
    assert_eq!(pool.open_connections(), 2);

    let after_recycle = Instant::now() + Duration::from_secs(6);
    pool.evict_idle_readers_at(after_recycle);
    assert_eq!(pool.open_connections(), 1);

    let initial_handle = Arc::clone(
        &pool
            .writer
            .interrupt_handle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
    );
    pool.begin_tx(&flag).expect("begin_tx should succeed");
    run(
        &pool,
        "INSERT INTO mem_keep VALUES (99)",
        BoundParams::Empty,
    );
    pool.maybe_recycle_writer_at(after_recycle)
        .expect("writer recycle check inside tx should succeed as no-op");
    let mid_tx_handle = Arc::clone(
        &pool
            .writer
            .interrupt_handle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
    );
    assert!(
        Arc::ptr_eq(&initial_handle, &mid_tx_handle),
        "writer must never recycle mid-transaction"
    );
    pool.commit_tx(&flag).expect("commit_tx should succeed");

    pool.maybe_recycle_writer_at(after_recycle)
        .expect("writer recycle after commit should succeed");
    let recycled_handle = Arc::clone(
        &pool
            .writer
            .interrupt_handle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
    );
    assert!(
        !Arc::ptr_eq(&initial_handle, &recycled_handle),
        "writer interrupt handle should refresh on recycle"
    );

    let res = run(
        &pool,
        "SELECT id FROM mem_keep ORDER BY id",
        BoundParams::Empty,
    );
    assert_eq!(
        res.rows,
        vec![vec![DuckValue::Int(42)], vec![DuckValue::Int(99)]]
    );
}

#[test]
fn interrupt_matching_retries_until_worker_stops_across_startup_races() {
    let pool = make_pool(1);
    for iter in 0..200_u64 {
        let cancel_flag = pool.register_cancel_flag();
        let pool_q = Arc::clone(&pool);
        let flag_q = Arc::clone(&cancel_flag);
        let (tx, rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let res = pool_q.query_sql(
                "SELECT max(random() * i) FROM range(100000000000) t(i)".to_string(),
                BoundParams::Empty,
                &flag_q,
            );
            let _ = tx.send(res);
        });
        let delay_us = (iter % 20) * 50;
        if delay_us > 0 {
            std::thread::sleep(Duration::from_micros(delay_us));
        }
        pool.interrupt_matching(&cancel_flag);
        let res = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("cancelled DuckDB query must finish within 5s");
        worker.join().expect("worker thread should exit cleanly");
        assert!(
            matches!(res, Err(DuckDBClientError::QueryTimeout(_))),
            "iteration {iter} (delay {delay_us}us) returned {res:?}"
        );
        let follow_flag = pool.register_cancel_flag();
        let follow = pool
            .query_sql("SELECT 1".to_string(), BoundParams::Empty, &follow_flag)
            .expect("SELECT 1 after interrupt must succeed");
        assert_eq!(follow.rows, vec![vec![DuckValue::Int(1)]]);
    }
}

#[test]
fn interrupt_all_cancels_queued_operations_waiting_on_slot() {
    let pool = make_pool(1);
    let queued_flag = pool.register_cancel_flag();
    pool.interrupt_all();
    let res = pool.query_sql("SELECT 1".to_string(), BoundParams::Empty, &queued_flag);
    assert!(
        matches!(res, Err(DuckDBClientError::QueryTimeout(_))),
        "queued op registered before interrupt_all must abort: {res:?}"
    );
    let fresh_flag = pool.register_cancel_flag();
    let fresh = pool
        .query_sql("SELECT 7".to_string(), BoundParams::Empty, &fresh_flag)
        .expect("operation registered after interrupt_all must succeed");
    assert_eq!(fresh.rows, vec![vec![DuckValue::Int(7)]]);
}

#[test]
fn test_query_point_sql_hit_miss_params_and_read_only() {
    let pool = make_pool(2);
    let flag = CancelFlag::new(0);
    run(
        &pool,
        "CREATE TABLE pt_users (id INTEGER PRIMARY KEY, name VARCHAR, note VARCHAR)",
        BoundParams::Empty,
    );
    run(
        &pool,
        "INSERT INTO pt_users VALUES (1, 'alice', NULL), (2, 'bob', 'vip')",
        BoundParams::Empty,
    );

    let sql_pos = "SELECT id, name, note FROM pt_users WHERE id = ?".to_string();
    let hit = pool
        .query_point_sql(
            sql_pos.clone(),
            BoundParams::Positional(vec![DuckValue::Int(1)]),
            &flag,
        )
        .expect("positional point select should succeed")
        .expect("row id=1 should exist");
    assert_eq!(hit.0, vec!["id", "name", "note"]);
    assert_eq!(
        hit.1,
        vec![
            DuckValue::Int(1),
            DuckValue::Text("alice".to_string()),
            DuckValue::Null,
        ]
    );

    let miss = pool
        .query_point_sql(
            sql_pos,
            BoundParams::Positional(vec![DuckValue::Int(999)]),
            &flag,
        )
        .expect("0-row miss should succeed");
    assert!(miss.is_none());

    let mut named = HashMap::new();
    named.insert("id".to_string(), DuckValue::Int(2));
    let named_hit = pool
        .query_point_sql(
            "SELECT id, name FROM pt_users WHERE id = :id".to_string(),
            BoundParams::Named(named),
            &flag,
        )
        .expect("named point select should succeed")
        .expect("row id=2 should exist");
    assert_eq!(named_hit.0, vec!["id", "name"]);
    assert_eq!(
        named_hit.1,
        vec![DuckValue::Int(2), DuckValue::Text("bob".to_string())]
    );

    for expected in [0_i64, 0_i64] {
        let first = pool
            .query_point_sql(
                "SELECT i FROM range(10) t(i) ORDER BY i".to_string(),
                BoundParams::Empty,
                &flag,
            )
            .expect("multi-row point select should stop cleanly after first row")
            .expect("range(10) should yield a first row");
        assert_eq!(first.1, vec![DuckValue::BigInt(expected)]);
    }

    let nul_err = pool
        .query_point_sql("SELECT 1\0".to_string(), BoundParams::Empty, &flag)
        .expect_err("NUL byte must be rejected");
    assert!(matches!(nul_err, DuckDBClientError::InvalidInput(_)));

    let tmp = tempfile::NamedTempFile::new().expect("temp file path");
    let path = tmp.path().to_str().expect("utf8 path").to_string();
    drop(tmp);
    {
        let rw = DuckDBInner::open(
            &path, false, 1, None, None, None, false, false, false, None, None, None,
        )
        .expect("rw file db should open");
        run(&rw, "CREATE TABLE ro_pt (id INT)", BoundParams::Empty);
    }
    let ro = DuckDBInner::open(
        &path, true, 1, None, None, None, false, false, false, None, None, None,
    )
    .expect("ro file db should open");
    let ro_err = ro
        .query_point_sql(
            "INSERT INTO ro_pt VALUES (1) RETURNING id".to_string(),
            BoundParams::Empty,
            &flag,
        )
        .expect_err("mutating statement in read-only mode must fail");
    assert!(matches!(ro_err, DuckDBClientError::Programming(_)));
}

#[test]
fn test_named_memory_sharing_isolation_conflicts_and_last_close_reset() {
    let open_named = |db: &str, read_only: bool, cfg: Option<HashMap<String, String>>| {
        DuckDBInner::open(
            db, read_only, 2, None, None, None, false, false, false, cfg, None, None,
        )
    };

    let p1 = open_named(":memory:t07_shared", false, None).expect("first open");
    let p2 = open_named(":memory:t07_shared", false, None).expect("second open");
    let other = open_named(":memory:t07_other", false, None).expect("other named db");
    let anon1 = open_named(":memory:", false, None).expect("anon 1");
    let anon2 = open_named("", false, None).expect("anon 2");

    run(&p1, "CREATE TABLE items (id INT)", BoundParams::Empty);
    run(&p1, "INSERT INTO items VALUES (42)", BoundParams::Empty);

    let flag = CancelFlag::new(0);
    let shared_res = p2
        .query_sql(
            "SELECT id FROM items".to_string(),
            BoundParams::Empty,
            &flag,
        )
        .expect("second handle sees committed rows");
    assert_eq!(shared_res.rows, vec![vec![DuckValue::Int(42)]]);

    assert!(
        other
            .query_sql(
                "SELECT id FROM items".to_string(),
                BoundParams::Empty,
                &flag
            )
            .is_err(),
        "different named memory DB must be isolated"
    );
    run(&anon1, "CREATE TABLE priv (id INT)", BoundParams::Empty);
    assert!(
        anon2
            .query_sql("SELECT id FROM priv".to_string(), BoundParams::Empty, &flag)
            .is_err(),
        "anonymous :memory: DBs must remain private"
    );

    let ro_conflict = open_named(":memory:t07_shared", true, None)
        .expect_err("conflicting read_only flag must fail");
    assert!(matches!(ro_conflict, DuckDBClientError::InvalidInput(_)));

    let mut custom = HashMap::new();
    custom.insert("max_expression_depth".to_string(), "500".to_string());
    let cfg_conflict = open_named(":memory:t07_shared", false, Some(custom))
        .expect_err("conflicting custom_config must fail");
    assert!(matches!(cfg_conflict, DuckDBClientError::InvalidInput(_)));

    let mut bad_cfg = HashMap::new();
    bad_cfg.insert(
        "nonexistent_duckdb_setting_xyz".to_string(),
        "1".to_string(),
    );
    assert!(open_named(":memory:t07_failed_open", false, Some(bad_cfg)).is_err());
    let after_fail =
        open_named(":memory:t07_failed_open", false, None).expect("failed open not cached");
    after_fail.close_all();

    let barrier = Arc::new(std::sync::Barrier::new(4));
    let mut threads = Vec::new();
    for idx in 0..4 {
        let b = Arc::clone(&barrier);
        threads.push(std::thread::spawn(move || {
            b.wait();
            let h = DuckDBInner::open(
                ":memory:t07_concurrent",
                false,
                2,
                None,
                None,
                None,
                false,
                false,
                false,
                None,
                None,
                None,
            )
            .expect("concurrent named open");
            let _ = run(
                &h,
                &format!("CREATE TABLE IF NOT EXISTS c_{idx} (v INT)"),
                BoundParams::Empty,
            );
            h
        }));
    }
    let handles: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    for h in handles {
        h.close_all();
    }

    p1.close_all();
    let still_alive = p2
        .query_sql(
            "SELECT id FROM items".to_string(),
            BoundParams::Empty,
            &flag,
        )
        .expect("closing one handle keeps shared memory alive");
    assert_eq!(still_alive.rows, vec![vec![DuckValue::Int(42)]]);

    p2.close_all();
    drop(p1);
    drop(p2);

    let reopened = open_named(":memory:t07_shared", false, None).expect("reopen after reset");
    assert!(
        reopened
            .query_sql(
                "SELECT id FROM items".to_string(),
                BoundParams::Empty,
                &flag
            )
            .is_err(),
        "closing last handle must reset named memory DB"
    );
    reopened.close_all();
    other.close_all();
    anon1.close_all();
    anon2.close_all();
}
