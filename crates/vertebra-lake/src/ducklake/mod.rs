//! DuckLake SQL catalog backend, data inlining, and Iceberg <-> DuckLake metadata projection.

pub mod catalog;
#[cfg(feature = "iceberg")]
pub mod projection;
pub mod schema;
pub mod sql_backend;
pub mod table;

pub use catalog::{DuckLakeCatalog, DuckLakeCatalogConfig};
#[cfg(feature = "iceberg")]
pub use projection::{ProjectionResult, project_ducklake_to_iceberg, project_iceberg_to_ducklake};
pub use schema::{
    DUCKLAKE_SPEC_VERSION, arrow_type_to_ducklake, create_inlined_table_ddl,
    ducklake_columns_to_arrow_schema, ducklake_inlined_table_name, ducklake_type_to_arrow,
    init_catalog_ddl, scalar_to_stat_string, stat_string_to_scalar, validate_sql_identifier,
};
#[cfg(feature = "catalog-duckdb")]
pub use sql_backend::DuckDbDuckLakeBackend;
#[cfg(feature = "catalog-mysql")]
pub use sql_backend::MysqlDuckLakeBackend;
#[cfg(feature = "catalog-oracle")]
pub use sql_backend::OracleDuckLakeBackend;
#[cfg(feature = "catalog-postgres")]
pub use sql_backend::PostgresDuckLakeBackend;
#[cfg(feature = "catalog-sqlite")]
pub use sql_backend::SqliteDuckLakeBackend;
pub use sql_backend::{
    DuckLakeSqlBackend, DuckLakeSqlDialect, DuckLakeSqlTransaction, SqlParam, SqlRow,
    is_oracle_already_exists, is_sql_unique_violation, map_sql_error, snapshot_time_param,
};
pub use table::{DuckLakeDataFileRecord, DuckLakeDeleteFileRecord, DuckLakeTable};
