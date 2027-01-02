//! Integration tests for DuckLake ACID SQL catalog, data inlining & flush, delete files,
//! 5-dialect DDL, DuckDB 2.0 schema parity, and zero-data-copy Iceberg <-> DuckLake projection.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use _lake::catalog::{LakeCatalog, LakeTable, TableIdentifier};
use _lake::ducklake::{
    DuckLakeCatalog, DuckLakeCatalogConfig, DuckLakeSqlDialect, SqliteDuckLakeBackend,
    init_catalog_ddl,
};
#[cfg(feature = "iceberg")]
use _lake::ducklake::{project_ducklake_to_iceberg, project_iceberg_to_ducklake};
use _lake::error::LakeError;
#[cfg(feature = "iceberg")]
use _lake::iceberg::{DataFileContent, IcebergDataFile, IcebergStorageCatalog};
use _lake::parquet_io::{ParquetWriteOptions, write_parquet_to_storage};
use _lake::scan::{ScalarValue, ScanFilter, ScanRequest, TableScanBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use vertebra_db::ArrowStreamSourceExt;
use vertebra_storage::store::{BackendConfig, ObjectStoreEngine};

fn metrics_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8, true),
    ]))
}

fn metrics_batch(schema: &SchemaRef, ids: &[i64], labels: &[&str]) -> RecordBatch {
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(labels.to_vec())),
        ],
    )
    .unwrap()
}

async fn scan_ids(
    table: Arc<dyn LakeTable>,
    filter: Option<ScanFilter>,
    snapshot_id: Option<i64>,
) -> Vec<i64> {
    let mut b = TableScanBuilder::new(table).select_columns(vec!["id".to_string()]);
    if let Some(f) = filter {
        b = b.filter(f);
    }
    if let Some(sid) = snapshot_id {
        b = b.snapshot_id(sid);
    }
    let mut stream = b.to_arrow_stream().await.unwrap();
    let mut out = Vec::new();
    while let Some(res) = stream.next_batch().await {
        let batch = res.unwrap();
        let col = batch.column(0).as_primitive::<Int64Type>();
        for i in 0..col.len() {
            out.push(col.value(i));
        }
    }
    out.sort_unstable();
    out
}

#[tokio::test]
async fn ducklake_acid_inlining_flush_deletes_pruning_and_conflict() {
    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("catalog.sqlite");
    let data_dir = tmp.path().join("data");
    let store = Arc::new(
        ObjectStoreEngine::new(BackendConfig::Local {
            root: data_dir.to_string_lossy().into_owned(),
        })
        .unwrap(),
    );
    let backend = Arc::new(SqliteDuckLakeBackend::open(db_path.to_string_lossy()).unwrap());
    let catalog = DuckLakeCatalog::new(
        backend,
        Arc::clone(&store),
        DuckLakeCatalogConfig {
            data_path: "dl".to_string(),
            data_inlining_row_limit: 5,
        },
    )
    .await
    .unwrap();

    catalog
        .create_namespace(&["analytics".to_string()], HashMap::new())
        .await
        .unwrap();
    let namespaces = catalog.list_namespaces(None).await.unwrap();
    assert!(namespaces.contains(&vec!["analytics".to_string()]));

    let schema = metrics_schema();
    let table_id = TableIdentifier::parse("analytics.events").unwrap();
    let table = catalog
        .create_ducklake_table(&table_id, Arc::clone(&schema))
        .await
        .unwrap();

    // 1. Small append (3 rows <= limit 5) goes strictly to SQL inlined table, 0 Parquet objects!
    let snap_inline = table
        .append_batches(vec![metrics_batch(&schema, &[1, 2, 3], &["a", "b", "c"])])
        .await
        .unwrap();
    let objs_after_inline = store.list(None).await.unwrap();
    assert!(
        objs_after_inline.is_empty(),
        "inlined append must write zero Parquet objects, found {}",
        objs_after_inline.len()
    );
    assert_eq!(
        scan_ids(Arc::clone(&table) as Arc<dyn LakeTable>, None, None).await,
        vec![1, 2, 3]
    );

    // 2. Flush inlined rows to one Parquet file + ducklake_file_column_stats.
    let snap_flushed = table
        .flush_inlined_data()
        .await
        .unwrap()
        .expect("flush must commit a snapshot");
    assert!(snap_flushed.snapshot_id > snap_inline.snapshot_id);
    let objs_after_flush = store.list(None).await.unwrap();
    assert_eq!(objs_after_flush.len(), 1);
    assert!(table.flush_inlined_data().await.unwrap().is_none());

    // 3. Large append (6 rows > limit 5) writes directly to a second Parquet file.
    let snap_large = table
        .append_batches(vec![metrics_batch(
            &schema,
            &[100, 101, 102, 103, 104, 105],
            &["x", "x", "x", "x", "x", "x"],
        )])
        .await
        .unwrap();
    assert_eq!(
        scan_ids(Arc::clone(&table) as Arc<dyn LakeTable>, None, None).await,
        vec![1, 2, 3, 100, 101, 102, 103, 104, 105]
    );

    // 4. Time travel across all 3 snapshots.
    assert_eq!(
        scan_ids(
            Arc::clone(&table) as Arc<dyn LakeTable>,
            None,
            Some(snap_inline.snapshot_id)
        )
        .await,
        vec![1, 2, 3]
    );
    assert_eq!(
        scan_ids(
            Arc::clone(&table) as Arc<dyn LakeTable>,
            None,
            Some(snap_flushed.snapshot_id)
        )
        .await,
        vec![1, 2, 3]
    );
    assert_eq!(
        scan_ids(
            Arc::clone(&table) as Arc<dyn LakeTable>,
            None,
            Some(snap_large.snapshot_id)
        )
        .await,
        vec![1, 2, 3, 100, 101, 102, 103, 104, 105]
    );

    // 5. File-level pruning via ducklake_file_column_stats keeps only the second Parquet file.
    let pred = ScanFilter::Ge {
        column: "id".to_string(),
        value: ScalarValue::Int64(100),
    };
    let plan = table
        .plan_scan(&ScanRequest {
            filter: Some(pred.clone()),
            batch_size: 16,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(plan.files.len(), 1);
    assert_eq!(
        scan_ids(Arc::clone(&table) as Arc<dyn LakeTable>, Some(pred), None).await,
        vec![100, 101, 102, 103, 104, 105]
    );

    // 6. Position-delete file hides rows at new snapshot while prior snapshot still shows them.
    let (_, data_files, _, _) = table.list_active_snapshot_files(None).await.unwrap();
    assert_eq!(data_files.len(), 2);
    let first_df = &data_files[0];
    let first_key = table
        .resolve_object_key(&first_df.path, first_df.path_is_relative)
        .unwrap();

    let del_schema = Arc::new(Schema::new(vec![
        Field::new("file_path", DataType::Utf8, false),
        Field::new("pos", DataType::Int64, false),
    ]));
    let del_batch = RecordBatch::try_new(
        Arc::clone(&del_schema),
        vec![
            Arc::new(StringArray::from(vec![first_key.as_str()])),
            Arc::new(Int64Array::from(vec![1_i64])), // deletes id=2
        ],
    )
    .unwrap();
    let del_rel = "analytics/events/del-1.parquet";
    let del_storage_key = table.resolve_object_key(del_rel, true).unwrap();
    let del_written = write_parquet_to_storage(
        &store,
        &del_storage_key,
        &del_schema,
        &[del_batch],
        &ParquetWriteOptions::default(),
    )
    .await
    .unwrap();
    let _snap_del = table
        .register_position_delete_file(
            first_df.data_file_id,
            del_rel.to_string(),
            true,
            1,
            del_written.file_size_bytes,
        )
        .await
        .unwrap();

    assert_eq!(
        scan_ids(Arc::clone(&table) as Arc<dyn LakeTable>, None, None).await,
        vec![1, 3, 100, 101, 102, 103, 104, 105]
    );
    assert_eq!(
        scan_ids(
            Arc::clone(&table) as Arc<dyn LakeTable>,
            None,
            Some(snap_large.snapshot_id)
        )
        .await,
        vec![1, 2, 3, 100, 101, 102, 103, 104, 105]
    );

    // 7. Concurrent stale snapshot-ID collision rolls back with LakeError::Conflict and cleans up orphan file.
    let objs_before_conflict = store.list(None).await.unwrap().len();
    let conflict = table
        .append_batches_at_base_snapshot(
            Some(snap_inline.snapshot_id),
            vec![metrics_batch(
                &schema,
                &[500, 501, 502, 503, 504, 505],
                &["z"; 6],
            )],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(conflict, LakeError::Conflict(_)),
        "expected Conflict on stale snapshot_id PK collision, got {conflict:?}"
    );
    assert_eq!(
        store.list(None).await.unwrap().len(),
        objs_before_conflict,
        "orphan Parquet file must be deleted on conflict rollback"
    );

    // 8. Verify DuckDB 2.0 ducklake SQLite metadata catalog schema layout parity.
    let mut tx = catalog.backend().begin().await.unwrap();
    let meta_rows = tx
        .query(
            "SELECT \"key\", \"value\" FROM ducklake_metadata ORDER BY \"key\"",
            &[],
        )
        .await
        .unwrap();
    let meta_map: HashMap<String, String> = meta_rows
        .into_iter()
        .map(|r| {
            (
                r.get(0).unwrap().as_str().unwrap().to_string(),
                r.get(1).unwrap().as_str().unwrap().to_string(),
            )
        })
        .collect();
    assert_eq!(meta_map.get("version").map(String::as_str), Some("0.2"));
    assert_eq!(meta_map.get("data_path").map(String::as_str), Some("dl"));
    let table_names = tx
        .query(
            "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'ducklake_%' ORDER BY name",
            &[],
        )
        .await
        .unwrap();
    let names: Vec<String> = table_names
        .into_iter()
        .map(|r| r.get(0).unwrap().as_str().unwrap().to_string())
        .collect();
    for required in [
        "ducklake_column",
        "ducklake_data_file",
        "ducklake_delete_file",
        "ducklake_file_column_stats",
        "ducklake_inlined_data_tables",
        "ducklake_metadata",
        "ducklake_schema",
        "ducklake_snapshot",
        "ducklake_snapshot_changes",
        "ducklake_table",
    ] {
        assert!(
            names.iter().any(|n| n == required),
            "missing DuckDB 2.0 standard DuckLake catalog table '{required}'"
        );
    }
    tx.commit().await.unwrap();
}

#[test]
fn five_dialect_ddl_and_placeholder_matrix() {
    for (dialect, expected_ph) in [
        (DuckLakeSqlDialect::Sqlite, "?"),
        (DuckLakeSqlDialect::DuckDb, "?"),
        (DuckLakeSqlDialect::Mysql, "?"),
        (DuckLakeSqlDialect::Postgres, "$1"),
        (DuckLakeSqlDialect::Oracle, ":1"),
    ] {
        assert_eq!(dialect.placeholder(1), expected_ph);
        let ddls = init_catalog_ddl(dialect);
        assert_eq!(ddls.len(), 10);
        let rendered = dialect.render_sql("SELECT * FROM ducklake_snapshot WHERE snapshot_id = ?");
        assert!(rendered.ends_with(expected_ph));
    }
}

#[cfg(feature = "iceberg")]
#[tokio::test]
async fn bidirectional_zero_copy_iceberg_ducklake_projection() {
    // Shared ObjectStoreEngine tracks Parquet objects before and after projection to prove zero copies.
    let store = Arc::new(ObjectStoreEngine::new(BackendConfig::Memory).unwrap());
    let ib_cat = IcebergStorageCatalog::from_store("memory://wh", Arc::clone(&store));
    let dl_backend = Arc::new(SqliteDuckLakeBackend::open(":memory:").unwrap());
    let dl_cat = DuckLakeCatalog::new(
        dl_backend,
        Arc::clone(&store),
        DuckLakeCatalogConfig {
            data_path: "dl_data".to_string(),
            data_inlining_row_limit: 2,
        },
    )
    .await
    .unwrap();

    let schema = metrics_schema();
    let src_id = TableIdentifier::parse("src.items").unwrap();
    let ib_src = ib_cat
        .create_iceberg_table(&src_id, Arc::clone(&schema), None, HashMap::new())
        .await
        .unwrap();

    // Two Iceberg snapshots + one position delete (deleting row 1 -> id=20).
    let _ = ib_src
        .append_batches(vec![metrics_batch(
            &schema,
            &[10, 20, 30],
            &["a", "b", "c"],
        )])
        .await
        .unwrap();
    let _ = ib_src
        .append_batches(vec![metrics_batch(&schema, &[40, 50], &["d", "e"])])
        .await
        .unwrap();

    let (_, _, dfs, _) = ib_src.read_snapshot_files(None).await.unwrap();
    let first_fp = dfs[0].1.file_path.clone();
    let del_schema = Arc::new(Schema::new(vec![
        Field::new("file_path", DataType::Utf8, false),
        Field::new("pos", DataType::Int64, false),
    ]));
    let del_batch = RecordBatch::try_new(
        Arc::clone(&del_schema),
        vec![
            Arc::new(StringArray::from(vec![first_fp.as_str()])),
            Arc::new(Int64Array::from(vec![1_i64])),
        ],
    )
    .unwrap();
    let del_written = write_parquet_to_storage(
        &store,
        "src/items/data/del-0.parquet",
        &del_schema,
        &[del_batch],
        &ParquetWriteOptions::default(),
    )
    .await
    .unwrap();
    let _ = ib_src
        .commit_existing_files(
            Vec::new(),
            vec![IcebergDataFile {
                content: DataFileContent::PositionDeletes,
                file_path: format!("memory://wh/{}", del_written.path),
                file_format: "PARQUET".to_string(),
                partition: HashMap::new(),
                record_count: 1,
                file_size_in_bytes: del_written.file_size_bytes as i64,
                column_sizes: HashMap::new(),
                value_counts: HashMap::new(),
                null_value_counts: HashMap::new(),
                nan_value_counts: HashMap::new(),
                lower_bounds: HashMap::new(),
                upper_bounds: HashMap::new(),
                equality_ids: Vec::new(),
                sort_order_id: None,
            }],
            "delete",
        )
        .await
        .unwrap();

    let expected_ids = scan_ids(Arc::clone(&ib_src) as Arc<dyn LakeTable>, None, None).await;
    assert_eq!(expected_ids, vec![10, 30, 40, 50]);

    let parquet_count_before = store
        .list(None)
        .await
        .unwrap()
        .into_iter()
        .filter(|m| m.path.ends_with(".parquet"))
        .count();

    // Project Iceberg -> DuckLake with ZERO Parquet copies.
    let dl_target_id = TableIdentifier::parse("main.projected_items").unwrap();
    let p1 = project_iceberg_to_ducklake(&ib_src, &dl_cat, &dl_target_id, None)
        .await
        .unwrap();
    assert_eq!(p1.bytes_copied, 0);
    assert_eq!(p1.referenced_data_files, 2);
    assert_eq!(p1.referenced_delete_files, 1);

    let parquet_count_mid = store
        .list(None)
        .await
        .unwrap()
        .into_iter()
        .filter(|m| m.path.ends_with(".parquet"))
        .count();
    assert_eq!(
        parquet_count_mid, parquet_count_before,
        "Iceberg -> DuckLake projection must not copy or create any Parquet files"
    );

    let dl_tbl = dl_cat.load_ducklake_table(&dl_target_id).await.unwrap();
    assert_eq!(
        scan_ids(Arc::clone(&dl_tbl) as Arc<dyn LakeTable>, None, None).await,
        expected_ids
    );

    // Project DuckLake -> Iceberg (no inlined rows) with ZERO Parquet copies.
    let ib_roundtrip_id = TableIdentifier::parse("dst.roundtripped_items").unwrap();
    let p2 = project_ducklake_to_iceberg(&dl_tbl, &ib_cat, &ib_roundtrip_id, None, false)
        .await
        .unwrap();
    assert_eq!(p2.bytes_copied, 0);
    assert_eq!(p2.referenced_data_files, 2);
    assert_eq!(p2.referenced_delete_files, 1);

    let parquet_count_after = store
        .list(None)
        .await
        .unwrap()
        .into_iter()
        .filter(|m| m.path.ends_with(".parquet"))
        .count();
    assert_eq!(
        parquet_count_after, parquet_count_before,
        "DuckLake -> Iceberg projection must not copy or create any Parquet files"
    );

    let ib_dst = ib_cat.load_table(&ib_roundtrip_id).await.unwrap();
    assert_eq!(scan_ids(ib_dst, None, None).await, expected_ids);

    // Now append 1 inlined row into DuckLake and verify fail-closed when flush_inlined=false,
    // and clean flush+project when flush_inlined=true!
    let _ = dl_tbl
        .append_batches(vec![metrics_batch(&schema, &[60], &["f"])])
        .await
        .unwrap();
    let ib_inlined_id = TableIdentifier::parse("dst.with_inlined").unwrap();
    let refused = project_ducklake_to_iceberg(&dl_tbl, &ib_cat, &ib_inlined_id, None, false)
        .await
        .unwrap_err();
    assert!(
        matches!(refused, LakeError::Unsupported(_)),
        "un-flushed inlined DuckLake rows must fail closed with Unsupported, got {refused:?}"
    );

    let p3 = project_ducklake_to_iceberg(&dl_tbl, &ib_cat, &ib_inlined_id, None, true)
        .await
        .unwrap();
    assert_eq!(p3.bytes_copied, 0);
    let ib_with_inlined = ib_cat.load_table(&ib_inlined_id).await.unwrap();
    assert_eq!(
        scan_ids(ib_with_inlined, None, None).await,
        vec![10, 30, 40, 50, 60]
    );

    // Re-projecting into an existing target table MUST overwrite atomically (zero row duplication).
    let _p1_again = project_iceberg_to_ducklake(&ib_src, &dl_cat, &dl_target_id, None)
        .await
        .unwrap();
    let dl_reprojected = dl_cat.load_ducklake_table(&dl_target_id).await.unwrap();
    assert_eq!(
        scan_ids(
            Arc::clone(&dl_reprojected) as Arc<dyn LakeTable>,
            None,
            None
        )
        .await,
        expected_ids
    );

    let _p2_again =
        project_ducklake_to_iceberg(&dl_reprojected, &ib_cat, &ib_roundtrip_id, None, false)
            .await
            .unwrap();
    let ib_reprojected = ib_cat.load_table(&ib_roundtrip_id).await.unwrap();
    assert_eq!(scan_ids(ib_reprojected, None, None).await, expected_ids);

    // Reject non-Iceberg target catalog BEFORE creating any orphan table.
    let bad_target = TableIdentifier::parse("main.should_not_exist").unwrap();
    let wrong_cat_err =
        project_ducklake_to_iceberg(&dl_reprojected, &dl_cat, &bad_target, None, false)
            .await
            .unwrap_err();
    assert!(matches!(wrong_cat_err, LakeError::InvalidInput(_)));
    assert!(matches!(
        dl_cat.load_table(&bad_target).await,
        Err(LakeError::NotFound(_))
    ));

    let _ = AtomicU64::new(0).load(Ordering::Relaxed);
}

#[tokio::test]
async fn ducklake_path_confinement_schema_validation_and_exact_row_filtering() {
    let tmp = tempfile::tempdir().unwrap();
    let data_root = format!("file://{}", tmp.path().display());
    let store = Arc::new(ObjectStoreEngine::from_url(&data_root, None).unwrap());
    let backend = Arc::new(SqliteDuckLakeBackend::open(":memory:").unwrap());
    let catalog = DuckLakeCatalog::new(
        backend,
        Arc::clone(&store),
        DuckLakeCatalogConfig {
            data_path: data_root.clone(),
            data_inlining_row_limit: 5,
        },
    )
    .await
    .unwrap();

    let schema = metrics_schema();
    let tbl = catalog
        .create_ducklake_table(
            &TableIdentifier::parse("main.guarded").unwrap(),
            Arc::clone(&schema),
        )
        .await
        .unwrap();

    // Path confinement and file:// absolute-path resolution relative to data_path.
    assert_eq!(
        tbl.resolve_object_key(&format!("{data_root}/main/guarded/part.parquet"), false)
            .unwrap(),
        "main/guarded/part.parquet"
    );
    for bad in [
        "../secret.parquet",
        "main/%2e%2e/secret.parquet",
        "main\\evil.parquet",
        "file:///etc/passwd",
    ] {
        assert!(
            matches!(
                tbl.resolve_object_key(bad, !bad.contains("://")),
                Err(LakeError::InvalidInput(_))
            ),
            "expected InvalidInput for '{bad}'"
        );
    }

    // Schema mismatch on inlined append returns InvalidSchema without panicking.
    let bad_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("label", DataType::Int64, true),
    ]));
    let bad_batch = RecordBatch::try_new(
        bad_schema,
        vec![
            Arc::new(StringArray::from(vec!["not-int"])),
            Arc::new(Int64Array::from(vec![1])),
        ],
    )
    .unwrap();
    let schema_err = tbl.append_batches(vec![bad_batch]).await.unwrap_err();
    assert!(matches!(schema_err, LakeError::InvalidSchema(_)));

    // Exact row-level filtering works on BOTH inlined rows and Parquet rows, even when the filter
    // column ("label") is excluded from projected columns ("id")!
    let _ = tbl
        .append_batches(vec![metrics_batch(
            &schema,
            &[1, 2, 3],
            &["keep", "drop", "keep"],
        )])
        .await
        .unwrap();
    let _ = tbl
        .append_batches(vec![metrics_batch(
            &schema,
            &[10, 11, 12, 13, 14, 15],
            &["drop", "keep", "drop", "keep", "drop", "drop"],
        )])
        .await
        .unwrap();
    let filtered = scan_ids(
        Arc::clone(&tbl) as Arc<dyn LakeTable>,
        Some(ScanFilter::Eq {
            column: "label".to_string(),
            value: ScalarValue::String("keep".to_string()),
        }),
        None,
    )
    .await;
    assert_eq!(filtered, vec![1, 3, 11, 13]);
}

#[tokio::test]
async fn ducklake_large_utf8_and_large_binary_inlined_and_parquet_roundtrip() {
    use arrow_array::{Array, LargeBinaryArray, LargeStringArray};

    let store = Arc::new(ObjectStoreEngine::new(BackendConfig::Memory).unwrap());
    let backend = Arc::new(SqliteDuckLakeBackend::open(":memory:").unwrap());
    let catalog = DuckLakeCatalog::new(
        backend,
        Arc::clone(&store),
        DuckLakeCatalogConfig {
            data_path: "memory://large_types".to_string(),
            data_inlining_row_limit: 2,
        },
    )
    .await
    .unwrap();

    let table_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("text_col", DataType::Utf8, true),
        Field::new("blob_col", DataType::Binary, true),
    ]));
    let tbl = catalog
        .create_ducklake_table(
            &TableIdentifier::parse("main.large_types").unwrap(),
            Arc::clone(&table_schema),
        )
        .await
        .unwrap();

    let large_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("text_col", DataType::LargeUtf8, true),
        Field::new("blob_col", DataType::LargeBinary, true),
    ]));

    // 2 rows -> hits inlined SQL path with LargeUtf8 + LargeBinary arrays (must not downcast-panic).
    let inlined_batch = RecordBatch::try_new(
        Arc::clone(&large_schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(LargeStringArray::from(vec![Some("alpha"), None])),
            Arc::new(LargeBinaryArray::from(vec![
                Some(b"b1".as_slice()),
                Some(b"b2".as_slice()),
            ])),
        ],
    )
    .unwrap();
    let _ = tbl.append_batches(vec![inlined_batch]).await.unwrap();

    // 3 rows (> limit 2) -> hits Parquet write path with LargeUtf8 + LargeBinary arrays.
    let parquet_batch = RecordBatch::try_new(
        Arc::clone(&large_schema),
        vec![
            Arc::new(Int64Array::from(vec![3, 4, 5])),
            Arc::new(LargeStringArray::from(vec![
                Some("gamma"),
                Some("delta"),
                None,
            ])),
            Arc::new(LargeBinaryArray::from(vec![
                Some(b"b3".as_slice()),
                None,
                Some(b"b5".as_slice()),
            ])),
        ],
    )
    .unwrap();
    let _ = tbl.append_batches(vec![parquet_batch]).await.unwrap();

    let mut stream = TableScanBuilder::new(Arc::clone(&tbl) as Arc<dyn LakeTable>)
        .to_arrow_stream()
        .await
        .unwrap();
    let mut rows: Vec<(i64, Option<String>, Option<Vec<u8>>)> = Vec::new();
    while let Some(res) = stream.next_batch().await {
        let batch = res.unwrap();
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let texts = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let blobs = batch
            .column(2)
            .as_any()
            .downcast_ref::<arrow_array::BinaryArray>()
            .unwrap();
        for i in 0..batch.num_rows() {
            rows.push((
                ids.value(i),
                (!texts.is_null(i)).then(|| texts.value(i).to_string()),
                (!blobs.is_null(i)).then(|| blobs.value(i).to_vec()),
            ));
        }
    }
    rows.sort_by_key(|r| r.0);
    assert_eq!(
        rows,
        vec![
            (1, Some("alpha".to_string()), Some(b"b1".to_vec())),
            (2, None, Some(b"b2".to_vec())),
            (3, Some("gamma".to_string()), Some(b"b3".to_vec())),
            (4, Some("delta".to_string()), None),
            (5, None, Some(b"b5".to_vec())),
        ]
    );
}

#[cfg(feature = "iceberg")]
#[tokio::test]
async fn project_ducklake_to_iceberg_prefixed_cloud_store_confinement() {
    use _lake::ducklake::project_ducklake_to_iceberg;
    use _lake::iceberg::IcebergStorageCatalog;

    let shared_store = Arc::new(ObjectStoreEngine::new(BackendConfig::Memory).unwrap());
    let schema = metrics_schema();

    // 1. Same prefixed cloud warehouse (`memory://bucket/wh`) succeeds and scans cleanly.
    let dl_same = DuckLakeCatalog::new(
        Arc::new(SqliteDuckLakeBackend::open(":memory:").unwrap()),
        Arc::clone(&shared_store),
        DuckLakeCatalogConfig {
            data_path: "memory://bucket/wh".to_string(),
            data_inlining_row_limit: 0,
        },
    )
    .await
    .unwrap();
    let dl_same_tbl = dl_same
        .create_ducklake_table(
            &TableIdentifier::parse("main.in_prefix").unwrap(),
            Arc::clone(&schema),
        )
        .await
        .unwrap();
    let _ = dl_same_tbl
        .append_batches(vec![metrics_batch(&schema, &[10, 20], &["x", "y"])])
        .await
        .unwrap();

    let ib_cat = IcebergStorageCatalog::from_store("memory://bucket/wh", Arc::clone(&shared_store));
    ib_cat
        .create_namespace(&["analytics".to_string()], HashMap::new())
        .await
        .unwrap();

    let same_target = TableIdentifier::parse("analytics.same_prefix").unwrap();
    let proj = project_ducklake_to_iceberg(&dl_same_tbl, &ib_cat, &same_target, None, false)
        .await
        .unwrap();
    assert_eq!(proj.bytes_copied, 0);
    let ib_tbl = ib_cat.load_table(&same_target).await.unwrap();
    assert_eq!(scan_ids(ib_tbl, None, None).await, vec![10, 20]);

    // 2. Out-of-root DuckLake prefix (`memory://bucket/other_wh`) fails closed BEFORE commit
    // and leaves no orphan target table behind.
    let dl_outside = DuckLakeCatalog::new(
        Arc::new(SqliteDuckLakeBackend::open(":memory:").unwrap()),
        Arc::clone(&shared_store),
        DuckLakeCatalogConfig {
            data_path: "memory://bucket/other_wh".to_string(),
            data_inlining_row_limit: 0,
        },
    )
    .await
    .unwrap();
    let dl_outside_tbl = dl_outside
        .create_ducklake_table(
            &TableIdentifier::parse("main.outside_prefix").unwrap(),
            Arc::clone(&schema),
        )
        .await
        .unwrap();
    let _ = dl_outside_tbl
        .append_batches(vec![metrics_batch(&schema, &[99], &["escape"])])
        .await
        .unwrap();

    let escaped_target = TableIdentifier::parse("analytics.escaped").unwrap();
    let err = project_ducklake_to_iceberg(&dl_outside_tbl, &ib_cat, &escaped_target, None, false)
        .await
        .unwrap_err();
    assert!(
        matches!(err, LakeError::InvalidInput(_)),
        "expected InvalidInput for out-of-root projection, got {err:?}"
    );
    assert!(matches!(
        ib_cat.load_table(&escaped_target).await,
        Err(LakeError::NotFound(_))
    ));
}
