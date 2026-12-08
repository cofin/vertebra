//! Live IBM Db2 connection wrapper (`Db2Connection`), bounded SQL plan LRU cache, auto-commit
//! transaction management, savepoints, and identifier/isolation validation.

use std::sync::Arc;

use vertebra_db::py_cursor::PlanLruCache;
use vertebra_db::temp_secret::TempSecretFile;

use crate::config::Db2ClientConfig;
use crate::errors::{Db2Error, Db2ErrorKind};
use crate::secrets::Db2StagedSecrets;
use crate::transport::{Db2CancelHandle, open_drda_connection};

/// Cached SQL statement plan entry stored in [`Db2Connection::plan_cache`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreparedPlanEntry {
    pub sql: Box<str>,
    pub param_count: usize,
}

/// Validate a Db2 unquoted SQL identifier (`^[A-Za-z_][A-Za-z0-9_]{0,127}$`).
pub fn validate_identifier(name: &str) -> Result<(), Db2Error> {
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.len() > 128 {
        return Err(Db2Error::programming(format!(
            "invalid Db2 identifier `{name}`: length must be 1..=128 ASCII characters"
        )));
    }
    let first = bytes[0];
    if !(first.is_ascii_alphabetic() || first == b'_') {
        return Err(Db2Error::programming(format!(
            "invalid Db2 identifier `{name}`: must begin with an ASCII letter or underscore"
        )));
    }
    if !bytes[1..]
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || *b == b'_')
    {
        return Err(Db2Error::programming(format!(
            "invalid Db2 identifier `{name}`: must contain only ASCII letters, digits, or underscores"
        )));
    }
    Ok(())
}

/// Parse a Db2 transaction isolation level string into [`justybase_db2::Db2IsolationLevel`].
///
/// Maps standard SQL and Db2 abbreviations:
/// - `UR` / `READ UNCOMMITTED` / `UNCOMMITTED READ` -> `UncommittedRead`
/// - `CS` / `READ COMMITTED` / `CURSOR STABILITY` -> `CursorStability`
/// - `RS` / `REPEATABLE READ` / `READ STABILITY` -> `ReadStability`
/// - `RR` / `SERIALIZABLE` -> `RepeatableRead`
pub fn parse_isolation_level(raw: &str) -> Result<justybase_db2::Db2IsolationLevel, Db2Error> {
    let normalized = raw
        .trim()
        .to_ascii_uppercase()
        .replace(['_', '-'], " ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    match normalized.as_str() {
        "UR" | "READ UNCOMMITTED" | "UNCOMMITTED READ" => {
            Ok(justybase_db2::Db2IsolationLevel::UncommittedRead)
        }
        "CS" | "READ COMMITTED" | "CURSOR STABILITY" => {
            Ok(justybase_db2::Db2IsolationLevel::CursorStability)
        }
        "RS" | "REPEATABLE READ" | "READ STABILITY" => {
            Ok(justybase_db2::Db2IsolationLevel::ReadStability)
        }
        "RR" | "SERIALIZABLE" => Ok(justybase_db2::Db2IsolationLevel::RepeatableRead),
        other => Err(Db2Error::config(format!(
            "unsupported Db2 isolation level `{other}`; expected UR/READ UNCOMMITTED, CS/READ COMMITTED, RS/REPEATABLE READ, or RR/SERIALIZABLE"
        ))),
    }
}

/// Return `true` when `err` indicates that the underlying DRDA session is broken and must be
/// discarded rather than returned to a connection pool.
pub fn marks_broken(err: &Db2Error) -> bool {
    matches!(
        err.kind,
        Db2ErrorKind::ConnectionFailure | Db2ErrorKind::Internal
    )
}

/// Single physical IBM Db2 connection wrapping an upstream [`justybase_db2::Db2Session`].
pub struct Db2Connection {
    pub config: Arc<Db2ClientConfig>,
    pub cancel: Db2CancelHandle,
    pub in_transaction: bool,
    pub broken: bool,
    pub plan_cache: PlanLruCache<PreparedPlanEntry>,
    upstream: justybase_db2::Db2Session,
    _secrets: Arc<Db2StagedSecrets>,
    _token_file: Option<TempSecretFile>,
}

impl Db2Connection {
    /// Open a new DRDA connection and apply `current_schema` if configured.
    pub async fn open(
        config: Arc<Db2ClientConfig>,
        secrets: Arc<Db2StagedSecrets>,
    ) -> Result<Self, Db2Error> {
        if let Some(ref schema) = config.current_schema {
            validate_identifier(schema)?;
        }

        let opened = open_drda_connection(&config, &secrets).await?;
        let plan_cache = PlanLruCache::new(config.statement_cache_capacity);
        let mut conn = Self {
            config,
            cancel: opened.cancel,
            in_transaction: false,
            broken: false,
            plan_cache,
            upstream: opened.session,
            _secrets: secrets,
            _token_file: opened.token_file,
        };

        if let Some(schema) = conn.config.current_schema.clone()
            && let Err(err) = conn.upstream.set_current_schema(&schema).await
        {
            let mapped = conn.record_upstream_error(err);
            let _ = conn.close().await;
            return Err(mapped);
        }

        Ok(conn)
    }

    #[cfg(test)]
    pub(crate) fn from_upstream_for_test(
        config: Arc<Db2ClientConfig>,
        secrets: Arc<Db2StagedSecrets>,
        upstream: justybase_db2::Db2Session,
    ) -> Self {
        let cancel = Db2CancelHandle::new(
            upstream.interrupt_handle().ok(),
            std::time::Duration::from_millis(config.query_timeout_ms),
            Arc::clone(&secrets),
        );
        let plan_cache = PlanLruCache::new(config.statement_cache_capacity);
        Self {
            config,
            cancel,
            in_transaction: false,
            broken: false,
            plan_cache,
            upstream,
            _secrets: secrets,
            _token_file: None,
        }
    }

    /// Borrow the underlying upstream session mutably for statement execution.
    pub fn upstream_mut(&mut self) -> &mut justybase_db2::Db2Session {
        &mut self.upstream
    }

    /// Return `true` if the upstream DRDA session reports itself closed.
    pub fn is_upstream_closed(&self) -> bool {
        self.upstream.is_closed()
    }

    /// Record an upstream error, setting [`Self::broken`] when the transport or protocol state
    /// can no longer be trusted.
    pub(crate) fn record_upstream_error(&mut self, err: justybase_db2::Db2Error) -> Db2Error {
        let upstream_fatal = matches!(
            err.kind,
            justybase_db2::Db2ErrorKind::Transport
                | justybase_db2::Db2ErrorKind::ConnectionClosed
                | justybase_db2::Db2ErrorKind::Protocol
        );
        let mapped = Db2Error::from(err);
        if upstream_fatal || self.upstream.is_closed() || marks_broken(&mapped) {
            self.broken = true;
        }
        mapped
    }

    /// Sync [`Self::broken`] after any upstream call.
    pub(crate) fn sync_broken_from_upstream(&mut self) {
        if self.upstream.is_closed() {
            self.broken = true;
        }
    }

    /// Begin an explicit transaction via `set_auto_commit(false)` and optional isolation level,
    /// keeping streaming `Db2Session::query_stream*` available inside the transaction.
    pub async fn begin(&mut self, isolation_level: Option<&str>) -> Result<(), Db2Error> {
        if let Some(raw_iso) = isolation_level {
            let level = parse_isolation_level(raw_iso)?;
            if let Err(err) = self.upstream.set_current_isolation(level).await {
                return Err(self.record_upstream_error(err));
            }
            self.sync_broken_from_upstream();
        }
        self.upstream.set_auto_commit(false);
        self.in_transaction = true;
        Ok(())
    }

    /// Commit the active transaction and restore auto-commit mode.
    pub async fn commit(&mut self) -> Result<(), Db2Error> {
        let res = self.upstream.commit().await;
        self.upstream.set_auto_commit(true);
        self.in_transaction = false;
        match res {
            Ok(()) => {
                self.sync_broken_from_upstream();
                Ok(())
            }
            Err(err) => Err(self.record_upstream_error(err)),
        }
    }

    /// Roll back the active transaction and restore auto-commit mode.
    pub async fn rollback(&mut self) -> Result<(), Db2Error> {
        let res = self.upstream.rollback().await;
        self.upstream.set_auto_commit(true);
        self.in_transaction = false;
        match res {
            Ok(()) => {
                self.sync_broken_from_upstream();
                Ok(())
            }
            Err(err) => Err(self.record_upstream_error(err)),
        }
    }

    /// Create a named savepoint (`SAVEPOINT <name> ON ROLLBACK RETAIN CURSORS`).
    pub async fn savepoint(&mut self, name: &str) -> Result<(), Db2Error> {
        validate_identifier(name)?;
        let sql = format!("SAVEPOINT {name} ON ROLLBACK RETAIN CURSORS");
        match self.upstream.execute(&sql).await {
            Ok(_) => {
                self.sync_broken_from_upstream();
                Ok(())
            }
            Err(err) => Err(self.record_upstream_error(err)),
        }
    }

    /// Roll back to a named savepoint (`ROLLBACK TO SAVEPOINT <name>`).
    pub async fn rollback_to_savepoint(&mut self, name: &str) -> Result<(), Db2Error> {
        validate_identifier(name)?;
        let sql = format!("ROLLBACK TO SAVEPOINT {name}");
        match self.upstream.execute(&sql).await {
            Ok(_) => {
                self.sync_broken_from_upstream();
                Ok(())
            }
            Err(err) => Err(self.record_upstream_error(err)),
        }
    }

    /// Release a named savepoint (`RELEASE SAVEPOINT <name>`).
    pub async fn release_savepoint(&mut self, name: &str) -> Result<(), Db2Error> {
        validate_identifier(name)?;
        let sql = format!("RELEASE SAVEPOINT {name}");
        match self.upstream.execute(&sql).await {
            Ok(_) => {
                self.sync_broken_from_upstream();
                Ok(())
            }
            Err(err) => Err(self.record_upstream_error(err)),
        }
    }

    /// Ping the Db2 server on this session.
    pub async fn ping(&mut self) -> Result<(), Db2Error> {
        match self.upstream.ping().await {
            Ok(()) => {
                self.sync_broken_from_upstream();
                Ok(())
            }
            Err(err) => Err(self.record_upstream_error(err)),
        }
    }

    /// Close the connection idempotently and mark its cancel handle closed.
    pub async fn close(&mut self) -> Result<(), Db2Error> {
        self.cancel.mark_closed();
        self.in_transaction = false;
        if self.upstream.is_closed() {
            self.broken = true;
            return Ok(());
        }
        let res = self.upstream.close().await;
        self.broken = true;
        res.map_err(Db2Error::from)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_validate_identifier_accepts_db2_names_and_rejects_injection() {
        for valid in ["sp1", "SP_ALPHA_01", "_private", "A", &"x".repeat(128)] {
            assert!(
                validate_identifier(valid).is_ok(),
                "should accept `{valid}`"
            );
        }
        for invalid in [
            "",
            "1leading_digit",
            "has space",
            "sp; DROP TABLE t",
            "\"quoted\"",
            "sp'1",
            "a-b",
            "a.b",
            &"x".repeat(129),
        ] {
            let err =
                validate_identifier(invalid).expect_err(&format!("should reject `{invalid}`"));
            assert_eq!(err.kind, Db2ErrorKind::Programming);
        }
    }

    #[test]
    fn test_parse_isolation_level_aliases_and_unknown() {
        assert_eq!(
            parse_isolation_level("UR").expect("ur"),
            justybase_db2::Db2IsolationLevel::UncommittedRead
        );
        assert_eq!(
            parse_isolation_level("read_uncommitted").expect("ru"),
            justybase_db2::Db2IsolationLevel::UncommittedRead
        );
        assert_eq!(
            parse_isolation_level("CS").expect("cs"),
            justybase_db2::Db2IsolationLevel::CursorStability
        );
        assert_eq!(
            parse_isolation_level("Read Committed").expect("rc"),
            justybase_db2::Db2IsolationLevel::CursorStability
        );
        assert_eq!(
            parse_isolation_level("RS").expect("rs"),
            justybase_db2::Db2IsolationLevel::ReadStability
        );
        assert_eq!(
            parse_isolation_level("repeatable-read").expect("rr"),
            justybase_db2::Db2IsolationLevel::ReadStability
        );
        assert_eq!(
            parse_isolation_level("RR").expect("rr"),
            justybase_db2::Db2IsolationLevel::RepeatableRead
        );
        assert_eq!(
            parse_isolation_level("SERIALIZABLE").expect("ser"),
            justybase_db2::Db2IsolationLevel::RepeatableRead
        );

        let err = parse_isolation_level("SNAPSHOT").expect_err("unknown isolation");
        assert_eq!(err.kind, Db2ErrorKind::Interface);
    }

    #[test]
    fn test_plan_cache_lru_eviction_and_reuse() {
        let mut cache = PlanLruCache::<PreparedPlanEntry>::new(2);
        let p1 = PreparedPlanEntry {
            sql: "SELECT ?".into(),
            param_count: 1,
        };
        let p2 = PreparedPlanEntry {
            sql: "SELECT ?, ?".into(),
            param_count: 2,
        };
        let p3 = PreparedPlanEntry {
            sql: "SELECT 1".into(),
            param_count: 0,
        };
        cache.insert(p1.sql.clone(), p1.clone());
        cache.insert(p2.sql.clone(), p2);
        assert_eq!(cache.get("SELECT ?"), Some(p1.clone()));
        cache.insert(p3.sql.clone(), p3.clone());
        assert_eq!(cache.get("SELECT ?, ?"), None);
        assert_eq!(cache.get("SELECT ?"), Some(p1));
        assert_eq!(cache.get("SELECT 1"), Some(p3));
    }

    #[test]
    fn test_broken_flag_set_for_transport_errors() {
        assert!(marks_broken(&Db2Error::connection_failure("socket reset")));
        assert!(marks_broken(&Db2Error::internal("protocol desync")));
        assert!(!marks_broken(&Db2Error::programming("syntax error")));
        assert!(!marks_broken(&Db2Error::data("overflow")));
        assert!(!marks_broken(&Db2Error::not_found("empty")));
    }
}
