//! DuckLake SQL dialect abstraction, parameter/row types, and opt-in pure-Rust driver adapters.

#[cfg(any(
    feature = "catalog-sqlite",
    feature = "catalog-duckdb",
    feature = "catalog-postgres",
    feature = "catalog-mysql",
    feature = "catalog-oracle"
))]
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::error::LakeError;

/// SQL dialect supported by DuckLake catalog metadata stores.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DuckLakeSqlDialect {
    Sqlite,
    Postgres,
    DuckDb,
    Mysql,
    Oracle,
}

impl DuckLakeSqlDialect {
    /// Render the positional bind placeholder for `one_based_index` (`1..=N`).
    #[must_use]
    pub fn placeholder(self, one_based_index: usize) -> String {
        match self {
            Self::Sqlite | Self::DuckDb | Self::Mysql => "?".to_string(),
            Self::Postgres => format!("${one_based_index}"),
            Self::Oracle => format!(":{one_based_index}"),
        }
    }

    /// Quote a pre-validated SQL identifier using this dialect's delimiter, escaping embedded quotes.
    #[must_use]
    pub fn quote_ident(self, ident: &str) -> String {
        match self {
            Self::Mysql => format!("`{}`", ident.replace('`', "``")),
            Self::Sqlite | Self::Postgres | Self::DuckDb | Self::Oracle => {
                format!("\"{}\"", ident.replace('"', "\"\""))
            }
        }
    }

    /// Render a SQL template containing `?` positional markers into dialect-specific placeholders,
    /// leaving `?` inside single-quoted literals and double-quoted or backtick identifiers untouched.
    #[must_use]
    pub fn render_sql(self, template: &str) -> String {
        if matches!(self, Self::Sqlite | Self::DuckDb | Self::Mysql) {
            return template.to_string();
        }
        let mut out = String::with_capacity(template.len() + 16);
        let mut in_single_quote = false;
        let mut in_double_quote = false;
        let mut in_backtick = false;
        let mut chars = template.chars().peekable();
        let mut index = 0usize;
        while let Some(ch) = chars.next() {
            if ch == '\'' && !in_double_quote && !in_backtick {
                out.push(ch);
                if in_single_quote && chars.peek() == Some(&'\'') {
                    out.push(chars.next().unwrap_or('\''));
                } else {
                    in_single_quote = !in_single_quote;
                }
            } else if ch == '"' && !in_single_quote && !in_backtick {
                out.push(ch);
                if in_double_quote && chars.peek() == Some(&'"') {
                    out.push(chars.next().unwrap_or('"'));
                } else {
                    in_double_quote = !in_double_quote;
                }
            } else if ch == '`' && !in_single_quote && !in_double_quote {
                out.push(ch);
                if in_backtick && chars.peek() == Some(&'`') {
                    out.push(chars.next().unwrap_or('`'));
                } else {
                    in_backtick = !in_backtick;
                }
            } else if ch == '?' && !in_single_quote && !in_double_quote && !in_backtick {
                index += 1;
                out.push_str(&self.placeholder(index));
            } else {
                out.push(ch);
            }
        }
        out
    }

    /// 64-bit signed integer DDL type name for this dialect.
    #[must_use]
    pub const fn bigint_type(self) -> &'static str {
        match self {
            Self::Oracle => "NUMBER(19)",
            Self::Sqlite => "INTEGER",
            Self::Postgres | Self::DuckDb | Self::Mysql => "BIGINT",
        }
    }

    /// Variable-length short string DDL type name for this dialect.
    #[must_use]
    pub const fn varchar_type(self) -> &'static str {
        match self {
            Self::Oracle => "VARCHAR2(4000)",
            Self::Mysql => "VARCHAR(1024)",
            Self::Sqlite | Self::Postgres | Self::DuckDb => "VARCHAR",
        }
    }

    /// Large text DDL type name for this dialect.
    #[must_use]
    pub const fn text_type(self) -> &'static str {
        match self {
            Self::Oracle => "CLOB",
            Self::Sqlite | Self::Postgres | Self::DuckDb | Self::Mysql => "TEXT",
        }
    }

    /// Boolean DDL type name for this dialect.
    #[must_use]
    pub const fn boolean_type(self) -> &'static str {
        match self {
            Self::Oracle => "NUMBER(1)",
            Self::Sqlite => "INTEGER",
            Self::Postgres | Self::DuckDb | Self::Mysql => "BOOLEAN",
        }
    }

    /// Binary blob DDL type name for this dialect.
    #[must_use]
    pub const fn blob_type(self) -> &'static str {
        match self {
            Self::Postgres => "BYTEA",
            Self::Oracle | Self::Sqlite | Self::DuckDb | Self::Mysql => "BLOB",
        }
    }

    /// Timestamp DDL type name for this dialect.
    #[must_use]
    pub const fn timestamp_type(self) -> &'static str {
        match self {
            Self::Sqlite => "TEXT",
            Self::Postgres => "TIMESTAMPTZ",
            Self::DuckDb | Self::Mysql | Self::Oracle => "TIMESTAMP",
        }
    }

    /// Floating-point DDL type name for this dialect.
    #[must_use]
    pub const fn double_type(self) -> &'static str {
        match self {
            Self::Oracle => "BINARY_DOUBLE",
            Self::Sqlite => "REAL",
            Self::Postgres | Self::DuckDb | Self::Mysql => "DOUBLE PRECISION",
        }
    }
}

/// Typed SQL bind parameter and cell value for DuckLake metadata queries.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum SqlParam {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(f64),
    Text(String),
    Bytes(Vec<u8>),
    /// UTC timestamp in microseconds since the Unix epoch (`1970-01-01T00:00:00Z`).
    TimestampMicros(i64),
}

/// Format a UTC timestamp as a dialect-compatible [`SqlParam`] for `ducklake_snapshot.snapshot_time`.
#[must_use]
pub fn snapshot_time_param(dialect: DuckLakeSqlDialect, now: DateTime<Utc>) -> SqlParam {
    match dialect {
        DuckLakeSqlDialect::Sqlite => SqlParam::Text(now.to_rfc3339()),
        DuckLakeSqlDialect::Postgres
        | DuckLakeSqlDialect::DuckDb
        | DuckLakeSqlDialect::Mysql
        | DuckLakeSqlDialect::Oracle => SqlParam::TimestampMicros(now.timestamp_micros()),
    }
}

/// Return `true` when `err` represents Oracle's `ORA-00955` ("name is already used by an existing object").
#[must_use]
pub fn is_oracle_already_exists(err: &LakeError) -> bool {
    let lower = err.to_string().to_ascii_lowercase();
    lower.contains("ora-00955") || lower.contains("already used by an existing object")
}

impl SqlParam {
    #[must_use]
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Int64(v) => Some(*v),
            Self::TimestampMicros(us) => Some(*us),
            Self::Bool(b) => Some(i64::from(*b)),
            Self::Text(s) => s.parse::<i64>().ok(),
            _ => None,
        }
    }

    #[must_use]
    pub fn as_timestamp_millis(&self) -> Option<i64> {
        match self {
            Self::TimestampMicros(us) => Some(us.div_euclid(1_000)),
            Self::Int64(v) => Some(*v),
            Self::Text(s) => {
                if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
                    Some(dt.timestamp_millis())
                } else {
                    s.parse::<i64>().ok()
                }
            }
            _ => None,
        }
    }

    #[must_use]
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Float64(v) => Some(*v),
            Self::Int64(v) => Some(*v as f64),
            Self::Text(s) => s.parse::<f64>().ok(),
            _ => None,
        }
    }

    #[must_use]
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(b) => Some(*b),
            Self::Int64(v) => Some(*v != 0),
            Self::Text(s) => match s.to_ascii_lowercase().as_str() {
                "true" | "1" | "t" => Some(true),
                "false" | "0" | "f" => Some(false),
                _ => None,
            },
            _ => None,
        }
    }

    #[must_use]
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Text(s) => Some(s.as_str()),
            _ => None,
        }
    }

    #[must_use]
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Bytes(b) => Some(b.as_slice()),
            Self::Text(s) => Some(s.as_bytes()),
            _ => None,
        }
    }
}

/// Single row returned from a DuckLake metadata SQL query.
#[derive(Clone, Debug, PartialEq)]
pub struct SqlRow {
    pub columns: Vec<String>,
    pub values: Vec<SqlParam>,
}

impl SqlRow {
    /// Get the column value at positional index `idx`.
    #[must_use]
    pub fn get(&self, idx: usize) -> Option<&SqlParam> {
        self.values.get(idx)
    }

    /// Look up a column value by case-insensitive column name.
    #[must_use]
    pub fn get_by_name(&self, name: &str) -> Option<&SqlParam> {
        self.columns
            .iter()
            .position(|c| c.eq_ignore_ascii_case(name))
            .and_then(|idx| self.values.get(idx))
    }
}

/// Active SQL transaction handle used by DuckLake catalog operations.
#[async_trait]
pub trait DuckLakeSqlTransaction: Send {
    async fn query(&mut self, sql: &str, params: &[SqlParam]) -> Result<Vec<SqlRow>, LakeError>;
    async fn execute(&mut self, sql: &str, params: &[SqlParam]) -> Result<u64, LakeError>;
    async fn commit(self: Box<Self>) -> Result<(), LakeError>;
    async fn rollback(self: Box<Self>) -> Result<(), LakeError>;
}

/// Pure-Rust SQL catalog backend trait implemented over Vertebra SQL drivers or Python bridges.
#[async_trait]
pub trait DuckLakeSqlBackend: Send + Sync {
    fn dialect(&self) -> DuckLakeSqlDialect;
    async fn begin(&self) -> Result<Box<dyn DuckLakeSqlTransaction>, LakeError>;
}

/// Classify whether a SQL engine error message represents a unique/primary-key conflict.
#[must_use]
pub fn is_sql_unique_violation(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    lower.contains("unique constraint")
        || lower.contains("primary key")
        || lower.contains("duplicate key")
        || lower.contains("duplicate entry")
        || lower.contains("23505")
        || lower.contains("ora-00001")
        || lower.contains("constraint failed")
        || lower.contains("constraint error")
}

/// Map a SQL error string into [`LakeError::Conflict`] on constraint collisions or
/// [`LakeError::Catalog`] otherwise.
#[must_use]
pub fn map_sql_error(err: impl std::fmt::Display) -> LakeError {
    let msg = err.to_string();
    if is_sql_unique_violation(&msg) {
        LakeError::Conflict(msg)
    } else {
        LakeError::Catalog(msg)
    }
}

#[cfg(feature = "catalog-sqlite")]
mod sqlite_adapter {
    use super::*;
    use tokio::sync::{Mutex, OwnedMutexGuard};
    use vertebra_sqlite::config::SqliteClientConfig;
    use vertebra_sqlite::value::{BoundParams, SqliteValue};
    use vertebra_sqlite::worker::SqlitePool;

    /// Pure-Rust SQLite DuckLake catalog backend wrapping `vertebra-sqlite::SqlitePool`.
    pub struct SqliteDuckLakeBackend {
        pool: Arc<SqlitePool>,
        tx_lock: Arc<Mutex<()>>,
    }

    impl SqliteDuckLakeBackend {
        /// Open a SQLite catalog database at `path` (for example, `":memory:"` or a filesystem path).
        pub fn open(path: impl Into<String>) -> Result<Self, LakeError> {
            let cfg = SqliteClientConfig {
                path: path.into(),
                wal_mode: true,
                max_readers: 2,
                foreign_keys: false,
                ..Default::default()
            };
            let pool = SqlitePool::open(cfg).map_err(map_sql_error)?;
            Ok(Self::from_pool(pool))
        }

        /// Wrap an existing `Arc<SqlitePool>`.
        #[must_use]
        pub fn from_pool(pool: Arc<SqlitePool>) -> Self {
            Self {
                pool,
                tx_lock: Arc::new(Mutex::new(())),
            }
        }

        /// Return the underlying [`SqlitePool`].
        #[must_use]
        pub fn pool(&self) -> &Arc<SqlitePool> {
            &self.pool
        }
    }

    struct SqliteDuckLakeTx {
        pool: Arc<SqlitePool>,
        _guard: OwnedMutexGuard<()>,
        finished: bool,
    }

    impl Drop for SqliteDuckLakeTx {
        fn drop(&mut self) {
            if !self.finished {
                let _ = self.pool.rollback();
            }
        }
    }

    fn params_to_sqlite(params: &[SqlParam]) -> BoundParams {
        if params.is_empty() {
            return BoundParams::Empty;
        }
        BoundParams::Positional(
            params
                .iter()
                .map(|p| match p {
                    SqlParam::Null => SqliteValue::Null,
                    SqlParam::Bool(b) => SqliteValue::Integer(i64::from(*b)),
                    SqlParam::Int64(v) => SqliteValue::Integer(*v),
                    SqlParam::Float64(v) => SqliteValue::Real(*v),
                    SqlParam::Text(s) => SqliteValue::Text(s.clone()),
                    SqlParam::Bytes(b) => SqliteValue::Blob(b.clone()),
                    SqlParam::TimestampMicros(us) => SqliteValue::Text(
                        DateTime::from_timestamp_micros(*us)
                            .map_or_else(|| us.to_string(), |dt| dt.to_rfc3339()),
                    ),
                })
                .collect(),
        )
    }

    fn sqlite_to_param(v: SqliteValue) -> SqlParam {
        match v {
            SqliteValue::Null => SqlParam::Null,
            SqliteValue::Integer(i) => SqlParam::Int64(i),
            SqliteValue::Real(r) => SqlParam::Float64(r),
            SqliteValue::Text(s) => SqlParam::Text(s),
            SqliteValue::Blob(b) => SqlParam::Bytes(b),
        }
    }

    #[async_trait]
    impl DuckLakeSqlTransaction for SqliteDuckLakeTx {
        async fn query(
            &mut self,
            sql: &str,
            params: &[SqlParam],
        ) -> Result<Vec<SqlRow>, LakeError> {
            let pool = Arc::clone(&self.pool);
            let sql_owned = sql.to_string();
            let bound = params_to_sqlite(params);
            let result = tokio::task::spawn_blocking(move || pool.fetch_all(sql_owned, bound))
                .await
                .map_err(|e| LakeError::Catalog(format!("SQLite task join error: {e}")))?
                .map_err(map_sql_error)?;
            let columns = result.columns.to_vec();
            let rows = result
                .rows
                .into_iter()
                .map(|row| SqlRow {
                    columns: columns.clone(),
                    values: row.into_iter().map(sqlite_to_param).collect(),
                })
                .collect();
            Ok(rows)
        }

        async fn execute(&mut self, sql: &str, params: &[SqlParam]) -> Result<u64, LakeError> {
            let pool = Arc::clone(&self.pool);
            let sql_owned = sql.to_string();
            let bound = params_to_sqlite(params);
            let affected = tokio::task::spawn_blocking(move || pool.execute(sql_owned, bound))
                .await
                .map_err(|e| LakeError::Catalog(format!("SQLite task join error: {e}")))?
                .map_err(map_sql_error)?;
            Ok(affected as u64)
        }

        async fn commit(mut self: Box<Self>) -> Result<(), LakeError> {
            let pool = Arc::clone(&self.pool);
            self.finished = true;
            tokio::task::spawn_blocking(move || pool.commit())
                .await
                .map_err(|e| LakeError::Catalog(format!("SQLite commit join error: {e}")))?
                .map_err(map_sql_error)
        }

        async fn rollback(mut self: Box<Self>) -> Result<(), LakeError> {
            let pool = Arc::clone(&self.pool);
            self.finished = true;
            tokio::task::spawn_blocking(move || pool.rollback())
                .await
                .map_err(|e| LakeError::Catalog(format!("SQLite rollback join error: {e}")))?
                .map_err(map_sql_error)
        }
    }

    #[async_trait]
    impl DuckLakeSqlBackend for SqliteDuckLakeBackend {
        fn dialect(&self) -> DuckLakeSqlDialect {
            DuckLakeSqlDialect::Sqlite
        }

        async fn begin(&self) -> Result<Box<dyn DuckLakeSqlTransaction>, LakeError> {
            let guard = Arc::clone(&self.tx_lock).lock_owned().await;
            let pool = Arc::clone(&self.pool);
            tokio::task::spawn_blocking(move || pool.begin("IMMEDIATE".to_string()))
                .await
                .map_err(|e| LakeError::Catalog(format!("SQLite begin join error: {e}")))?
                .map_err(map_sql_error)?;
            Ok(Box::new(SqliteDuckLakeTx {
                pool: Arc::clone(&self.pool),
                _guard: guard,
                finished: false,
            }))
        }
    }
}

#[cfg(feature = "catalog-sqlite")]
pub use sqlite_adapter::SqliteDuckLakeBackend;

#[cfg(feature = "catalog-duckdb")]
mod duckdb_adapter {
    use super::*;
    use std::sync::Mutex as StdMutex;
    use tokio::sync::{Mutex, OwnedMutexGuard};

    /// Pure-Rust DuckDB 2.0 DuckLake catalog backend wrapping `duckdb::Connection`.
    pub struct DuckDbDuckLakeBackend {
        conn: Arc<StdMutex<duckdb::Connection>>,
        tx_lock: Arc<Mutex<()>>,
    }

    impl DuckDbDuckLakeBackend {
        /// Open a DuckDB catalog database at `path` (`":memory:"` or a filesystem path).
        pub fn open(path: &str) -> Result<Self, LakeError> {
            let conn = if path == ":memory:" {
                duckdb::Connection::open_in_memory().map_err(map_sql_error)?
            } else {
                duckdb::Connection::open(path).map_err(map_sql_error)?
            };
            Ok(Self::from_connection(conn))
        }

        /// Wrap an existing `duckdb::Connection`.
        #[must_use]
        pub fn from_connection(conn: duckdb::Connection) -> Self {
            Self {
                conn: Arc::new(StdMutex::new(conn)),
                tx_lock: Arc::new(Mutex::new(())),
            }
        }
    }

    struct DuckDbDuckLakeTx {
        conn: Arc<StdMutex<duckdb::Connection>>,
        _guard: OwnedMutexGuard<()>,
        finished: bool,
    }

    impl Drop for DuckDbDuckLakeTx {
        fn drop(&mut self) {
            if !self.finished
                && let Ok(conn) = self.conn.lock()
            {
                let _ = conn.execute_batch("ROLLBACK");
            }
        }
    }

    fn params_to_duckdb(params: &[SqlParam]) -> Vec<duckdb::types::Value> {
        params
            .iter()
            .map(|p| match p {
                SqlParam::Null => duckdb::types::Value::Null,
                SqlParam::Bool(b) => duckdb::types::Value::Boolean(*b),
                SqlParam::Int64(v) => duckdb::types::Value::BigInt(*v),
                SqlParam::Float64(v) => duckdb::types::Value::Double(*v),
                SqlParam::Text(s) => duckdb::types::Value::Text(s.clone()),
                SqlParam::Bytes(b) => duckdb::types::Value::Blob(b.clone()),
                SqlParam::TimestampMicros(us) => {
                    duckdb::types::Value::Timestamp(duckdb::types::TimeUnit::Microsecond, *us)
                }
            })
            .collect()
    }

    fn duck_value_to_param(v: duckdb::types::Value) -> SqlParam {
        match v {
            duckdb::types::Value::Null => SqlParam::Null,
            duckdb::types::Value::Boolean(b) => SqlParam::Bool(b),
            duckdb::types::Value::TinyInt(i) => SqlParam::Int64(i64::from(i)),
            duckdb::types::Value::SmallInt(i) => SqlParam::Int64(i64::from(i)),
            duckdb::types::Value::Int(i) => SqlParam::Int64(i64::from(i)),
            duckdb::types::Value::BigInt(i) => SqlParam::Int64(i),
            duckdb::types::Value::UTinyInt(i) => SqlParam::Int64(i64::from(i)),
            duckdb::types::Value::USmallInt(i) => SqlParam::Int64(i64::from(i)),
            duckdb::types::Value::UInt(i) => SqlParam::Int64(i64::from(i)),
            duckdb::types::Value::Float(f) => SqlParam::Float64(f64::from(f)),
            duckdb::types::Value::Double(f) => SqlParam::Float64(f),
            duckdb::types::Value::Text(s) => SqlParam::Text(s),
            duckdb::types::Value::Blob(b) => SqlParam::Bytes(b),
            duckdb::types::Value::Timestamp(unit, raw) => {
                let micros = match unit {
                    duckdb::types::TimeUnit::Second => raw.saturating_mul(1_000_000),
                    duckdb::types::TimeUnit::Millisecond => raw.saturating_mul(1_000),
                    duckdb::types::TimeUnit::Microsecond => raw,
                    duckdb::types::TimeUnit::Nanosecond => raw.div_euclid(1_000),
                };
                SqlParam::TimestampMicros(micros)
            }
            other => SqlParam::Text(format!("{other:?}")),
        }
    }

    #[async_trait]
    impl DuckLakeSqlTransaction for DuckDbDuckLakeTx {
        async fn query(
            &mut self,
            sql: &str,
            params: &[SqlParam],
        ) -> Result<Vec<SqlRow>, LakeError> {
            let conn = Arc::clone(&self.conn);
            let sql_owned = sql.to_string();
            let vals = params_to_duckdb(params);
            tokio::task::spawn_blocking(move || {
                let guard = conn
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let mut stmt = guard.prepare(&sql_owned).map_err(map_sql_error)?;
                stmt.execute(duckdb::params_from_iter(vals))
                    .map_err(map_sql_error)?;
                let col_count = stmt.column_count();
                let mut columns = Vec::with_capacity(col_count);
                for idx in 0..col_count {
                    columns.push(
                        stmt.column_name(idx)
                            .map_or_else(|_| format!("col_{idx}"), Clone::clone),
                    );
                }
                let mut rows_iter = stmt.raw_query();
                let mut out_rows = Vec::new();
                while let Some(row) = rows_iter.next().map_err(map_sql_error)? {
                    let mut values = Vec::with_capacity(col_count);
                    for idx in 0..col_count {
                        let val: duckdb::types::Value = row.get(idx).map_err(map_sql_error)?;
                        values.push(duck_value_to_param(val));
                    }
                    out_rows.push(SqlRow {
                        columns: columns.clone(),
                        values,
                    });
                }
                Ok(out_rows)
            })
            .await
            .map_err(|e| LakeError::Catalog(format!("DuckDB query join error: {e}")))?
        }

        async fn execute(&mut self, sql: &str, params: &[SqlParam]) -> Result<u64, LakeError> {
            let conn = Arc::clone(&self.conn);
            let sql_owned = sql.to_string();
            let vals = params_to_duckdb(params);
            tokio::task::spawn_blocking(move || {
                let guard = conn
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let mut stmt = guard.prepare(&sql_owned).map_err(map_sql_error)?;
                let affected = stmt
                    .execute(duckdb::params_from_iter(vals))
                    .map_err(map_sql_error)?;
                Ok(affected as u64)
            })
            .await
            .map_err(|e| LakeError::Catalog(format!("DuckDB execute join error: {e}")))?
        }

        async fn commit(mut self: Box<Self>) -> Result<(), LakeError> {
            let conn = Arc::clone(&self.conn);
            self.finished = true;
            tokio::task::spawn_blocking(move || {
                let guard = conn
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                guard.execute_batch("COMMIT").map_err(map_sql_error)
            })
            .await
            .map_err(|e| LakeError::Catalog(format!("DuckDB commit join error: {e}")))?
        }

        async fn rollback(mut self: Box<Self>) -> Result<(), LakeError> {
            let conn = Arc::clone(&self.conn);
            self.finished = true;
            tokio::task::spawn_blocking(move || {
                let guard = conn
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                guard.execute_batch("ROLLBACK").map_err(map_sql_error)
            })
            .await
            .map_err(|e| LakeError::Catalog(format!("DuckDB rollback join error: {e}")))?
        }
    }

    #[async_trait]
    impl DuckLakeSqlBackend for DuckDbDuckLakeBackend {
        fn dialect(&self) -> DuckLakeSqlDialect {
            DuckLakeSqlDialect::DuckDb
        }

        async fn begin(&self) -> Result<Box<dyn DuckLakeSqlTransaction>, LakeError> {
            let guard = Arc::clone(&self.tx_lock).lock_owned().await;
            let conn = Arc::clone(&self.conn);
            tokio::task::spawn_blocking(move || {
                let c = conn
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                c.execute_batch("BEGIN TRANSACTION").map_err(map_sql_error)
            })
            .await
            .map_err(|e| LakeError::Catalog(format!("DuckDB begin join error: {e}")))??;
            Ok(Box::new(DuckDbDuckLakeTx {
                conn: Arc::clone(&self.conn),
                _guard: guard,
                finished: false,
            }))
        }
    }
}

#[cfg(feature = "catalog-duckdb")]
pub use duckdb_adapter::DuckDbDuckLakeBackend;

#[cfg(feature = "catalog-postgres")]
mod postgres_adapter {
    use super::*;
    use vertebra_postgres::config::PostgresConfig;
    use vertebra_postgres::extended::Parameter;
    use vertebra_postgres::pool::{PooledConnection, PostgresPool, PostgresPoolOptions};
    use vertebra_postgres::result::PgValue;

    /// Microseconds between Unix epoch (`1970-01-01`) and PostgreSQL epoch (`2000-01-01`).
    const PG_EPOCH_OFFSET_MICROS: i64 = 946_684_800_000_000;

    /// Pure-Rust PostgreSQL DuckLake catalog backend wrapping `vertebra-postgres::PostgresPool`.
    pub struct PostgresDuckLakeBackend {
        pool: Arc<PostgresPool>,
    }

    impl PostgresDuckLakeBackend {
        /// Create a new PostgreSQL DuckLake backend from `config` and `options`.
        pub fn open(
            config: PostgresConfig,
            options: PostgresPoolOptions,
        ) -> Result<Self, LakeError> {
            let pool = PostgresPool::new(config, options).map_err(map_sql_error)?;
            Ok(Self { pool })
        }

        /// Wrap an existing `Arc<PostgresPool>`.
        #[must_use]
        pub fn from_pool(pool: Arc<PostgresPool>) -> Self {
            Self { pool }
        }

        /// Return the underlying [`PostgresPool`].
        #[must_use]
        pub fn pool(&self) -> &Arc<PostgresPool> {
            &self.pool
        }
    }

    struct PostgresDuckLakeTx {
        conn: Option<PooledConnection>,
    }

    fn params_to_pg(params: &[SqlParam]) -> Vec<Parameter> {
        params
            .iter()
            .map(|p| {
                let val = match p {
                    SqlParam::Null => PgValue::Null,
                    SqlParam::Bool(b) => PgValue::Bool(*b),
                    SqlParam::Int64(v) => PgValue::Int8(*v),
                    SqlParam::Float64(v) => PgValue::Float8(*v),
                    SqlParam::Text(s) => PgValue::Text(s.clone()),
                    SqlParam::Bytes(b) => PgValue::Bytes(b.clone()),
                    SqlParam::TimestampMicros(us) => {
                        PgValue::TimestampTz(us.saturating_sub(PG_EPOCH_OFFSET_MICROS))
                    }
                };
                Parameter::new(val)
            })
            .collect()
    }

    fn pg_value_to_param(v: PgValue) -> SqlParam {
        match v {
            PgValue::Null => SqlParam::Null,
            PgValue::Bool(b) => SqlParam::Bool(b),
            PgValue::Int2(i) => SqlParam::Int64(i64::from(i)),
            PgValue::Int4(i) => SqlParam::Int64(i64::from(i)),
            PgValue::Int8(i) => SqlParam::Int64(i),
            PgValue::Float4(f) => SqlParam::Float64(f64::from(f)),
            PgValue::Float8(f) => SqlParam::Float64(f),
            PgValue::Text(s) => SqlParam::Text(s),
            PgValue::Bytes(b) => SqlParam::Bytes(b),
            PgValue::Numeric(n) => SqlParam::Text(n.to_canonical_string()),
            PgValue::Timestamp(us) | PgValue::TimestampTz(us) => {
                SqlParam::TimestampMicros(us.saturating_add(PG_EPOCH_OFFSET_MICROS))
            }
            other => SqlParam::Text(format!("{other:?}")),
        }
    }

    #[async_trait]
    impl DuckLakeSqlTransaction for PostgresDuckLakeTx {
        async fn query(
            &mut self,
            sql: &str,
            params: &[SqlParam],
        ) -> Result<Vec<SqlRow>, LakeError> {
            let conn = self.conn.as_mut().ok_or_else(|| {
                LakeError::Catalog("PostgreSQL transaction already closed".into())
            })?;
            let pg_params = params_to_pg(params);
            let res = conn
                .query(sql, &pg_params, None)
                .await
                .map_err(map_sql_error)?;
            let columns: Vec<String> = res.columns.into_iter().map(|c| c.name).collect();
            let rows = res
                .rows
                .into_iter()
                .map(|r| SqlRow {
                    columns: columns.clone(),
                    values: r.into_iter().map(pg_value_to_param).collect(),
                })
                .collect();
            Ok(rows)
        }

        async fn execute(&mut self, sql: &str, params: &[SqlParam]) -> Result<u64, LakeError> {
            let conn = self.conn.as_mut().ok_or_else(|| {
                LakeError::Catalog("PostgreSQL transaction already closed".into())
            })?;
            let pg_params = params_to_pg(params);
            let res = conn
                .query(sql, &pg_params, None)
                .await
                .map_err(map_sql_error)?;
            Ok(res.affected_rows)
        }

        async fn commit(mut self: Box<Self>) -> Result<(), LakeError> {
            let mut conn = self.conn.take().ok_or_else(|| {
                LakeError::Catalog("PostgreSQL transaction already closed".into())
            })?;
            conn.commit().await.map_err(map_sql_error)?;
            Ok(())
        }

        async fn rollback(mut self: Box<Self>) -> Result<(), LakeError> {
            if let Some(mut conn) = self.conn.take() {
                conn.rollback().await.map_err(map_sql_error)?;
            }
            Ok(())
        }
    }

    #[async_trait]
    impl DuckLakeSqlBackend for PostgresDuckLakeBackend {
        fn dialect(&self) -> DuckLakeSqlDialect {
            DuckLakeSqlDialect::Postgres
        }

        async fn begin(&self) -> Result<Box<dyn DuckLakeSqlTransaction>, LakeError> {
            let mut conn = self.pool.acquire().await.map_err(map_sql_error)?;
            conn.begin().await.map_err(map_sql_error)?;
            Ok(Box::new(PostgresDuckLakeTx { conn: Some(conn) }))
        }
    }
}

#[cfg(feature = "catalog-postgres")]
pub use postgres_adapter::PostgresDuckLakeBackend;

#[cfg(feature = "catalog-mysql")]
mod mysql_adapter {
    use super::*;
    use chrono::{Datelike, Timelike};
    use mysql_async::{Params, Value as MysqlValue};
    use tokio::sync::{Mutex, OwnedMutexGuard};
    use vertebra_mysql::client::{DecodedCell, MySQLClientCore};
    use vertebra_mysql::config::MySQLConnectConfig;

    /// Pure-Rust MySQL/MariaDB DuckLake catalog backend wrapping `vertebra-mysql::MySQLClientCore`.
    pub struct MysqlDuckLakeBackend {
        core: Arc<MySQLClientCore>,
        tx_lock: Arc<Mutex<()>>,
    }

    impl MysqlDuckLakeBackend {
        /// Create a new MySQL DuckLake backend from `config`.
        #[must_use]
        pub fn open(config: MySQLConnectConfig) -> Self {
            Self {
                core: MySQLClientCore::new(config),
                tx_lock: Arc::new(Mutex::new(())),
            }
        }

        /// Wrap an existing `Arc<MySQLClientCore>`.
        #[must_use]
        pub fn from_core(core: Arc<MySQLClientCore>) -> Self {
            Self {
                core,
                tx_lock: Arc::new(Mutex::new(())),
            }
        }
    }

    struct MysqlDuckLakeTx {
        core: Arc<MySQLClientCore>,
        guard: Option<OwnedMutexGuard<()>>,
        finished: bool,
    }

    impl Drop for MysqlDuckLakeTx {
        fn drop(&mut self) {
            if !self.finished {
                let core = Arc::clone(&self.core);
                let guard = self.guard.take();
                vertebra_db::runtime::runtime_handle().spawn(async move {
                    let _ = core.rollback().await;
                    drop(guard);
                });
            }
        }
    }

    fn params_to_mysql(params: &[SqlParam]) -> Params {
        if params.is_empty() {
            return Params::Empty;
        }
        Params::Positional(
            params
                .iter()
                .map(|p| match p {
                    SqlParam::Null => MysqlValue::NULL,
                    SqlParam::Bool(b) => MysqlValue::Int(i64::from(*b)),
                    SqlParam::Int64(v) => MysqlValue::Int(*v),
                    SqlParam::Float64(v) => MysqlValue::Double(*v),
                    SqlParam::Text(s) => MysqlValue::Bytes(s.as_bytes().to_vec()),
                    SqlParam::Bytes(b) => MysqlValue::Bytes(b.clone()),
                    SqlParam::TimestampMicros(us) => {
                        if let Some(dt) = DateTime::from_timestamp_micros(*us) {
                            MysqlValue::Date(
                                dt.year().clamp(0, u16::MAX as i32) as u16,
                                dt.month() as u8,
                                dt.day() as u8,
                                dt.hour() as u8,
                                dt.minute() as u8,
                                dt.second() as u8,
                                dt.timestamp_subsec_micros(),
                            )
                        } else {
                            MysqlValue::Int(*us)
                        }
                    }
                })
                .collect(),
        )
    }

    fn mysql_cell_to_param(cell: DecodedCell) -> SqlParam {
        match cell {
            DecodedCell::Null => SqlParam::Null,
            DecodedCell::Bool(b) => SqlParam::Bool(b),
            DecodedCell::Int(i) => SqlParam::Int64(i),
            DecodedCell::UInt(u) => i64::try_from(u)
                .map(SqlParam::Int64)
                .unwrap_or_else(|_| SqlParam::Text(u.to_string())),
            DecodedCell::Float(f) => SqlParam::Float64(f),
            DecodedCell::Text(s) | DecodedCell::Decimal(s) | DecodedCell::Json(s) => {
                SqlParam::Text(s)
            }
            DecodedCell::Bytes(b) => SqlParam::Bytes(b),
            DecodedCell::DateTime(y, mo, d, h, mi, s, us) => {
                let dt = chrono::NaiveDate::from_ymd_opt(y, mo, d)
                    .and_then(|date| date.and_hms_micro_opt(h, mi, s, us));
                match dt {
                    Some(naive) => SqlParam::TimestampMicros(naive.and_utc().timestamp_micros()),
                    None => SqlParam::Text(format!("{y:04}-{mo:02}-{d:02}T{h:02}:{mi:02}:{s:02}Z")),
                }
            }
            other => SqlParam::Text(format!("{other:?}")),
        }
    }

    #[async_trait]
    impl DuckLakeSqlTransaction for MysqlDuckLakeTx {
        async fn query(
            &mut self,
            sql: &str,
            params: &[SqlParam],
        ) -> Result<Vec<SqlRow>, LakeError> {
            let rs = self
                .core
                .execute_result_set(sql.to_string(), params_to_mysql(params))
                .await
                .map_err(map_sql_error)?;
            let columns: Vec<String> = rs.columns.into_iter().map(|(name, _)| name).collect();
            let rows = rs
                .rows
                .into_iter()
                .map(|row| SqlRow {
                    columns: columns.clone(),
                    values: row.into_iter().map(mysql_cell_to_param).collect(),
                })
                .collect();
            Ok(rows)
        }

        async fn execute(&mut self, sql: &str, params: &[SqlParam]) -> Result<u64, LakeError> {
            let rs = self
                .core
                .execute_result_set(sql.to_string(), params_to_mysql(params))
                .await
                .map_err(map_sql_error)?;
            Ok(rs.affected_rows)
        }

        async fn commit(mut self: Box<Self>) -> Result<(), LakeError> {
            self.finished = true;
            let res = self.core.commit().await.map_err(map_sql_error);
            self.guard.take();
            res
        }

        async fn rollback(mut self: Box<Self>) -> Result<(), LakeError> {
            self.finished = true;
            let res = self.core.rollback().await.map_err(map_sql_error);
            self.guard.take();
            res
        }
    }

    #[async_trait]
    impl DuckLakeSqlBackend for MysqlDuckLakeBackend {
        fn dialect(&self) -> DuckLakeSqlDialect {
            DuckLakeSqlDialect::Mysql
        }

        async fn begin(&self) -> Result<Box<dyn DuckLakeSqlTransaction>, LakeError> {
            let guard = Arc::clone(&self.tx_lock).lock_owned().await;
            self.core.begin(None, false).await.map_err(map_sql_error)?;
            Ok(Box::new(MysqlDuckLakeTx {
                core: Arc::clone(&self.core),
                guard: Some(guard),
                finished: false,
            }))
        }
    }
}

#[cfg(feature = "catalog-mysql")]
pub use mysql_adapter::MysqlDuckLakeBackend;

#[cfg(feature = "catalog-oracle")]
mod oracle_adapter {
    use super::*;
    use chrono::{Datelike, Timelike};
    use tokio::sync::{Mutex, OwnedMutexGuard};
    use vertebra_oracle::client::{
        BindArgs, OracleWorkerHandle, OutBindSpec, WorkerCommand, WorkerReply,
    };
    use vertebra_oracle::config::OracleClientConfig;
    use vertebra_oracle::types::OracleCellValue;

    /// Pure-Rust Oracle Thin 26ai DuckLake catalog backend wrapping `vertebra-oracle::OracleWorkerHandle`.
    pub struct OracleDuckLakeBackend {
        worker: Arc<OracleWorkerHandle>,
        tx_lock: Arc<Mutex<()>>,
    }

    impl OracleDuckLakeBackend {
        /// Create a new Oracle DuckLake backend from `config`.
        pub fn open(config: OracleClientConfig) -> Result<Self, LakeError> {
            let worker = OracleWorkerHandle::spawn(config).map_err(map_sql_error)?;
            Ok(Self {
                worker: Arc::new(worker),
                tx_lock: Arc::new(Mutex::new(())),
            })
        }

        /// Wrap an existing `Arc<OracleWorkerHandle>`.
        #[must_use]
        pub fn from_worker(worker: Arc<OracleWorkerHandle>) -> Self {
            Self {
                worker,
                tx_lock: Arc::new(Mutex::new(())),
            }
        }
    }

    struct OracleDuckLakeTx {
        worker: Arc<OracleWorkerHandle>,
        guard: Option<OwnedMutexGuard<()>>,
        finished: bool,
    }

    impl Drop for OracleDuckLakeTx {
        fn drop(&mut self) {
            if !self.finished {
                let worker = Arc::clone(&self.worker);
                let guard = self.guard.take();
                vertebra_db::runtime::runtime_handle().spawn(async move {
                    let _ = worker.dispatch_async_raw(WorkerCommand::Rollback).await;
                    drop(guard);
                });
            }
        }
    }

    fn params_to_oracle(params: &[SqlParam]) -> BindArgs {
        BindArgs::Positional(
            params
                .iter()
                .map(|p| match p {
                    SqlParam::Null => OracleCellValue::Null,
                    SqlParam::Bool(b) => OracleCellValue::Int(i64::from(*b)),
                    SqlParam::Int64(v) => OracleCellValue::Int(*v),
                    SqlParam::Float64(v) => OracleCellValue::Float(*v),
                    SqlParam::Text(s) => OracleCellValue::Str(s.clone()),
                    SqlParam::Bytes(b) => OracleCellValue::Bytes(b.clone()),
                    SqlParam::TimestampMicros(us) => {
                        if let Some(dt) = DateTime::from_timestamp_micros(*us) {
                            OracleCellValue::Timestamp {
                                year: dt.year(),
                                month: dt.month() as u8,
                                day: dt.day() as u8,
                                hour: dt.hour() as u8,
                                minute: dt.minute() as u8,
                                second: dt.second() as u8,
                                nanosecond: dt.timestamp_subsec_nanos(),
                                tz_offset_seconds: Some(0),
                            }
                        } else {
                            OracleCellValue::Int(*us)
                        }
                    }
                })
                .collect(),
        )
    }

    fn oracle_cell_to_param(cell: OracleCellValue) -> SqlParam {
        match cell {
            OracleCellValue::Null => SqlParam::Null,
            OracleCellValue::Bool(b) => SqlParam::Bool(b),
            OracleCellValue::Int(i) => SqlParam::Int64(i),
            OracleCellValue::Float(f) => SqlParam::Float64(f),
            OracleCellValue::DecimalStr(s) | OracleCellValue::Str(s) => SqlParam::Text(s),
            OracleCellValue::Bytes(b) | OracleCellValue::Oson(b) => SqlParam::Bytes(b),
            OracleCellValue::Timestamp {
                year,
                month,
                day,
                hour,
                minute,
                second,
                nanosecond,
                tz_offset_seconds,
            } => {
                let dt = chrono::NaiveDate::from_ymd_opt(year, u32::from(month), u32::from(day))
                    .and_then(|d| {
                        d.and_hms_nano_opt(
                            u32::from(hour),
                            u32::from(minute),
                            u32::from(second),
                            nanosecond,
                        )
                    });
                match dt {
                    Some(naive) => {
                        let offset_us = i64::from(tz_offset_seconds.unwrap_or(0)) * 1_000_000;
                        SqlParam::TimestampMicros(naive.and_utc().timestamp_micros() - offset_us)
                    }
                    None => SqlParam::Text(format!(
                        "{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z"
                    )),
                }
            }
            other => SqlParam::Text(format!("{other:?}")),
        }
    }

    #[async_trait]
    impl DuckLakeSqlTransaction for OracleDuckLakeTx {
        async fn query(
            &mut self,
            sql: &str,
            params: &[SqlParam],
        ) -> Result<Vec<SqlRow>, LakeError> {
            let reply = self
                .worker
                .dispatch_async_raw(WorkerCommand::Query {
                    sql: sql.to_string(),
                    params: params_to_oracle(params),
                    out_binds: OutBindSpec::None,
                    fetch_decimals: false,
                    lowercase_column_names: false,
                    max_rows: None,
                })
                .await
                .map_err(map_sql_error)?;
            match reply {
                WorkerReply::QueryOutcome(outcome) => {
                    let columns: Vec<String> =
                        outcome.columns.into_iter().map(|c| c.name).collect();
                    let rows = outcome
                        .rows
                        .into_iter()
                        .map(|row| SqlRow {
                            columns: columns.clone(),
                            values: row.into_iter().map(oracle_cell_to_param).collect(),
                        })
                        .collect();
                    Ok(rows)
                }
                _ => Ok(Vec::new()),
            }
        }

        async fn execute(&mut self, sql: &str, params: &[SqlParam]) -> Result<u64, LakeError> {
            let reply = self
                .worker
                .dispatch_async_raw(WorkerCommand::Execute {
                    sql: sql.to_string(),
                    params: params_to_oracle(params),
                    out_binds: OutBindSpec::None,
                    fetch_decimals: false,
                    lowercase_column_names: false,
                    suspend_on_success: false,
                })
                .await
                .map_err(map_sql_error)?;
            match reply {
                WorkerReply::RowCount(n) => Ok(n as u64),
                WorkerReply::QueryOutcome(o) => Ok(o.rowcount as u64),
                _ => Ok(0),
            }
        }

        async fn commit(mut self: Box<Self>) -> Result<(), LakeError> {
            self.finished = true;
            let res = self
                .worker
                .dispatch_async_raw(WorkerCommand::Commit)
                .await
                .map(|_| ())
                .map_err(map_sql_error);
            self.guard.take();
            res
        }

        async fn rollback(mut self: Box<Self>) -> Result<(), LakeError> {
            self.finished = true;
            let res = self
                .worker
                .dispatch_async_raw(WorkerCommand::Rollback)
                .await
                .map(|_| ())
                .map_err(map_sql_error);
            self.guard.take();
            res
        }
    }

    #[async_trait]
    impl DuckLakeSqlBackend for OracleDuckLakeBackend {
        fn dialect(&self) -> DuckLakeSqlDialect {
            DuckLakeSqlDialect::Oracle
        }

        async fn begin(&self) -> Result<Box<dyn DuckLakeSqlTransaction>, LakeError> {
            let guard = Arc::clone(&self.tx_lock).lock_owned().await;
            self.worker
                .dispatch_async_raw(WorkerCommand::Connect)
                .await
                .map_err(map_sql_error)?;
            self.worker
                .dispatch_async_raw(WorkerCommand::Begin)
                .await
                .map_err(map_sql_error)?;
            Ok(Box::new(OracleDuckLakeTx {
                worker: Arc::clone(&self.worker),
                guard: Some(guard),
                finished: false,
            }))
        }
    }
}

#[cfg(feature = "catalog-oracle")]
pub use oracle_adapter::OracleDuckLakeBackend;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn five_dialect_placeholders_and_quoting() {
        assert_eq!(DuckLakeSqlDialect::Sqlite.placeholder(1), "?");
        assert_eq!(DuckLakeSqlDialect::DuckDb.placeholder(2), "?");
        assert_eq!(DuckLakeSqlDialect::Mysql.placeholder(3), "?");
        assert_eq!(DuckLakeSqlDialect::Postgres.placeholder(1), "$1");
        assert_eq!(DuckLakeSqlDialect::Postgres.placeholder(4), "$4");
        assert_eq!(DuckLakeSqlDialect::Oracle.placeholder(1), ":1");
        assert_eq!(DuckLakeSqlDialect::Oracle.placeholder(4), ":4");

        let tpl = "SELECT \"col?\" FROM t WHERE a = ? AND note = 'what?' AND b = ?";
        assert_eq!(
            DuckLakeSqlDialect::Postgres.render_sql(tpl),
            "SELECT \"col?\" FROM t WHERE a = $1 AND note = 'what?' AND b = $2"
        );
        assert_eq!(
            DuckLakeSqlDialect::Oracle.render_sql(tpl),
            "SELECT \"col?\" FROM t WHERE a = :1 AND note = 'what?' AND b = :2"
        );
        assert_eq!(DuckLakeSqlDialect::Sqlite.render_sql(tpl), tpl);
        assert_eq!(DuckLakeSqlDialect::Mysql.quote_ident("col`a"), "`col``a`");
        assert_eq!(
            DuckLakeSqlDialect::Postgres.quote_ident("col\"a"),
            "\"col\"\"a\""
        );
    }

    #[cfg(feature = "catalog-duckdb")]
    #[tokio::test]
    async fn duckdb_catalog_backend_roundtrip() {
        use arrow_array::{Int64Array, RecordBatch, StringArray};
        use arrow_schema::{DataType, Field, Schema};
        use vertebra_db::ArrowStreamSourceExt;
        use vertebra_storage::store::{BackendConfig, ObjectStoreEngine};

        use crate::catalog::{LakeTable, TableIdentifier};
        use crate::ducklake::catalog::{DuckLakeCatalog, DuckLakeCatalogConfig};
        use crate::scan::TableScanBuilder;

        let backend = Arc::new(DuckDbDuckLakeBackend::open(":memory:").unwrap());
        let store = Arc::new(ObjectStoreEngine::new(BackendConfig::Memory).unwrap());
        let catalog = DuckLakeCatalog::new(
            backend,
            store,
            DuckLakeCatalogConfig {
                data_path: "dl".to_string(),
                data_inlining_row_limit: 2,
            },
        )
        .await
        .unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let tbl = catalog
            .create_ducklake_table(
                &TableIdentifier::parse("main.duck_tbl").unwrap(),
                Arc::clone(&schema),
            )
            .await
            .unwrap();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![10, 20])),
                Arc::new(StringArray::from(vec!["x", "y"])),
            ],
        )
        .unwrap();
        let _s1 = tbl.append_batches(vec![batch]).await.unwrap();
        let flushed = tbl.flush_inlined_data().await.unwrap();
        assert!(flushed.is_some());

        let mut stream = TableScanBuilder::new(tbl as Arc<dyn LakeTable>)
            .to_arrow_stream()
            .await
            .unwrap();
        let mut rows = 0usize;
        while let Some(res) = stream.next_batch().await {
            rows += res.unwrap().num_rows();
        }
        assert_eq!(rows, 2);
    }
}
