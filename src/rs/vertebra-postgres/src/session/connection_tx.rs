use std::sync::Arc;

use postgres_protocol::message::backend::Message;
use postgres_protocol::message::frontend;
use tokio::io::AsyncWriteExt;
use tokio::time::Instant;

use crate::errors::PostgresError;
use crate::protocol::read_message;
use crate::transaction::TransactionDisposition;

use super::connect::format_set_guc_sql;
use super::statements::PoolerMode;
use super::{ExchangeState, PostgresConnection, TransactionStatus};

impl PostgresConnection {
    /// Start an explicit transaction (`BEGIN`), verifying server transition to `'T'`.
    pub async fn begin(&mut self) -> Result<TransactionDisposition, PostgresError> {
        if !self.pooler_capabilities.supports_scoped_state() {
            return Err(PostgresError::Interface(
                "cannot start explicit transaction in PoolerMode::Statement".to_string(),
            ));
        }
        let sql = self.transaction_state.validate_begin()?;
        let results = self.simple_query(sql).await?;
        let tag = results
            .last()
            .map(|r| r.command_tag.as_str())
            .unwrap_or_default();
        if self.transaction_status != TransactionStatus::InTransaction || tag != "BEGIN" {
            return Err(PostgresError::Protocol(format!(
                "expected BEGIN -> InTransaction ('T'), got tag={tag:?} status={:?}",
                self.transaction_status
            )));
        }
        Ok(TransactionDisposition::Begun)
    }

    /// Commit the current transaction (`COMMIT`), rejecting silent `ROLLBACK` completion in aborted state `'E'`.
    pub async fn commit(&mut self) -> Result<TransactionDisposition, PostgresError> {
        let prior_status = self.transaction_status;
        let sql = self.transaction_state.validate_commit()?;
        let results = self.simple_query(sql).await?;
        let tag = results
            .last()
            .map(|r| r.command_tag.as_str())
            .unwrap_or_default();
        if prior_status == TransactionStatus::Failed || tag.eq_ignore_ascii_case("ROLLBACK") {
            return Err(PostgresError::Operational(
                "COMMIT on aborted transaction ('E') resulted in server ROLLBACK".to_string(),
            ));
        }
        if self.transaction_status != TransactionStatus::Idle || tag != "COMMIT" {
            return Err(PostgresError::Protocol(format!(
                "expected COMMIT -> Idle ('I'), got tag={tag:?} status={:?}",
                self.transaction_status
            )));
        }
        Ok(TransactionDisposition::Committed)
    }

    /// Roll back the current transaction (`ROLLBACK`), verifying restoration to `'I'`.
    pub async fn rollback(&mut self) -> Result<TransactionDisposition, PostgresError> {
        let sql = self.transaction_state.validate_rollback()?;
        let results = self.simple_query(sql).await?;
        let tag = results
            .last()
            .map(|r| r.command_tag.as_str())
            .unwrap_or_default();
        if self.transaction_status != TransactionStatus::Idle || tag != "ROLLBACK" {
            return Err(PostgresError::Protocol(format!(
                "expected ROLLBACK -> Idle ('I'), got tag={tag:?} status={:?}",
                self.transaction_status
            )));
        }
        Ok(TransactionDisposition::RolledBack)
    }

    /// Create a numeric savepoint (`SAVEPOINT vtb_sp_<token>`) inside an active `'T'` transaction.
    pub async fn savepoint(&mut self, token: u64) -> Result<TransactionDisposition, PostgresError> {
        let sql = self.transaction_state.validate_savepoint(token)?;
        let results = self.simple_query(&sql).await?;
        let tag = results
            .last()
            .map(|r| r.command_tag.as_str())
            .unwrap_or_default();
        if self.transaction_status != TransactionStatus::InTransaction || tag != "SAVEPOINT" {
            return Err(PostgresError::Protocol(format!(
                "expected SAVEPOINT -> InTransaction ('T'), got tag={tag:?} status={:?}",
                self.transaction_status
            )));
        }
        self.transaction_state
            .record_savepoint(token, self.transaction_status);
        Ok(TransactionDisposition::SavepointCreated(token))
    }

    /// Release an active numeric savepoint (`RELEASE SAVEPOINT vtb_sp_<token>`).
    pub async fn release_savepoint(
        &mut self,
        token: u64,
    ) -> Result<TransactionDisposition, PostgresError> {
        let (idx, sql) = self.transaction_state.validate_release_savepoint(token)?;
        let results = self.simple_query(&sql).await?;
        let tag = results
            .last()
            .map(|r| r.command_tag.as_str())
            .unwrap_or_default();
        if self.transaction_status != TransactionStatus::InTransaction || tag != "RELEASE" {
            return Err(PostgresError::Protocol(format!(
                "expected RELEASE -> InTransaction ('T'), got tag={tag:?} status={:?}",
                self.transaction_status
            )));
        }
        self.transaction_state
            .apply_release_savepoint(idx, self.transaction_status);
        Ok(TransactionDisposition::SavepointReleased(token))
    }

    /// Roll back to an active numeric savepoint (`ROLLBACK TO SAVEPOINT vtb_sp_<token>`), restoring `'T'`.
    pub async fn rollback_to_savepoint(
        &mut self,
        token: u64,
    ) -> Result<TransactionDisposition, PostgresError> {
        let (idx, sql) = self
            .transaction_state
            .validate_rollback_to_savepoint(token)?;
        let results = self.simple_query(&sql).await?;
        let tag = results
            .last()
            .map(|r| r.command_tag.as_str())
            .unwrap_or_default();
        if self.transaction_status != TransactionStatus::InTransaction || tag != "ROLLBACK" {
            return Err(PostgresError::Protocol(format!(
                "expected ROLLBACK TO SAVEPOINT -> InTransaction ('T'), got tag={tag:?} status={:?}",
                self.transaction_status
            )));
        }
        self.transaction_state
            .apply_rollback_to_savepoint(idx, self.transaction_status);
        Ok(TransactionDisposition::RolledBackToSavepoint(token))
    }

    /// Create the CockroachDB retry savepoint (`SAVEPOINT cockroach_restart`) inside an active `'T'` transaction.
    pub async fn savepoint_cockroach_restart(&mut self) -> Result<(), PostgresError> {
        match self.transaction_status {
            TransactionStatus::InTransaction => {}
            TransactionStatus::Idle => {
                return Err(PostgresError::Interface(
                    "cannot create SAVEPOINT cockroach_restart outside an active transaction ('I')"
                        .to_string(),
                ));
            }
            TransactionStatus::Failed => {
                return Err(PostgresError::Interface(
                    "cannot create SAVEPOINT cockroach_restart while transaction is aborted ('E')"
                        .to_string(),
                ));
            }
        }
        let results = self.simple_query("SAVEPOINT cockroach_restart").await?;
        let tag = results
            .last()
            .map(|r| r.command_tag.as_str())
            .unwrap_or_default();
        if self.transaction_status != TransactionStatus::InTransaction || tag != "SAVEPOINT" {
            return Err(PostgresError::Protocol(format!(
                "expected SAVEPOINT -> InTransaction ('T'), got tag={tag:?} status={:?}",
                self.transaction_status
            )));
        }
        self.cockroach_restart_active = true;
        Ok(())
    }

    /// Release the CockroachDB retry savepoint (`RELEASE SAVEPOINT cockroach_restart`) in `'T'`.
    pub async fn release_cockroach_restart(&mut self) -> Result<(), PostgresError> {
        match self.transaction_status {
            TransactionStatus::Idle => {
                return Err(PostgresError::Interface(
                    "cannot RELEASE SAVEPOINT cockroach_restart outside an active transaction ('I')"
                        .to_string(),
                ));
            }
            TransactionStatus::Failed => {
                return Err(PostgresError::Interface(
                    "cannot RELEASE SAVEPOINT cockroach_restart while transaction is aborted ('E')"
                        .to_string(),
                ));
            }
            TransactionStatus::InTransaction => {}
        }
        if !self.cockroach_restart_active {
            return Err(PostgresError::Interface(
                "savepoint cockroach_restart is not active on this transaction".to_string(),
            ));
        }
        let results = self
            .simple_query("RELEASE SAVEPOINT cockroach_restart")
            .await?;
        let tag = results
            .last()
            .map(|r| r.command_tag.as_str())
            .unwrap_or_default();
        if self.transaction_status != TransactionStatus::InTransaction || tag != "RELEASE" {
            return Err(PostgresError::Protocol(format!(
                "expected RELEASE -> InTransaction ('T'), got tag={tag:?} status={:?}",
                self.transaction_status
            )));
        }
        self.cockroach_restart_active = false;
        Ok(())
    }

    /// Roll back to the CockroachDB retry savepoint (`ROLLBACK TO SAVEPOINT cockroach_restart`), restoring `'T'`.
    pub async fn rollback_to_cockroach_restart(&mut self) -> Result<(), PostgresError> {
        if self.transaction_status == TransactionStatus::Idle {
            return Err(PostgresError::Interface(
                "cannot ROLLBACK TO SAVEPOINT cockroach_restart outside an active transaction ('I')"
                    .to_string(),
            ));
        }
        if !self.cockroach_restart_active {
            return Err(PostgresError::Interface(
                "savepoint cockroach_restart is not active on this transaction".to_string(),
            ));
        }
        let results = self
            .simple_query("ROLLBACK TO SAVEPOINT cockroach_restart")
            .await?;
        let tag = results
            .last()
            .map(|r| r.command_tag.as_str())
            .unwrap_or_default();
        if self.transaction_status != TransactionStatus::InTransaction || tag != "ROLLBACK" {
            return Err(PostgresError::Protocol(format!(
                "expected ROLLBACK TO SAVEPOINT -> InTransaction ('T'), got tag={tag:?} status={:?}",
                self.transaction_status
            )));
        }
        Ok(())
    }

    /// Execute the conservative pool-return reset sequence (`ROLLBACK` + portal close + `DISCARD ALL` / CockroachDB `RESET ALL` + baseline GUC restore + cache invalidation).
    pub async fn reset_for_pool_return(&mut self) -> Result<(), PostgresError> {
        if self.closed {
            return Err(PostgresError::Transport(
                "cannot reset a closed PostgresConnection".to_string(),
            ));
        }
        if self.exchange_state == ExchangeState::CopyActive {
            self.mark_closed();
            return Err(PostgresError::Interface(
                "cannot reset connection with active COPY stream".to_string(),
            ));
        }
        if self.exchange_state != ExchangeState::Idle {
            self.drain_to_ready_for_query().await?;
        }

        let remaining_portals = std::mem::take(&mut self.open_portals);
        if !remaining_portals.is_empty()
            && self.transaction_status == TransactionStatus::InTransaction
        {
            for portal_name in &remaining_portals {
                self.write_buf.clear();
                frontend::close(b'P', portal_name, &mut self.write_buf).map_err(|e| {
                    PostgresError::Protocol(format!("failed to encode Close(P): {e}"))
                })?;
                frontend::sync(&mut self.write_buf);
                self.set_exchange_state(ExchangeState::InExtendedExchange);
                if let Err(err) = self.stream.write_all(&self.write_buf).await {
                    self.write_buf.clear();
                    self.mark_closed();
                    return Err(PostgresError::Transport(format!(
                        "portal reset Close(P) write failed: {err}"
                    )));
                }
                self.write_buf.clear();
                let flush_res = self.stream.flush().await.map_err(|err| {
                    PostgresError::Transport(format!("portal reset Close(P) flush failed: {err}"))
                });
                self.close_on_err(flush_res)?;
                self.drain_to_ready_for_query().await?;
            }
        }

        if self.transaction_status != TransactionStatus::Idle {
            self.simple_query("ROLLBACK").await?;
            if self.transaction_status != TransactionStatus::Idle {
                self.mark_closed();
                return Err(PostgresError::Protocol(format!(
                    "pool reset ROLLBACK did not restore Idle ('I'), got {:?}",
                    self.transaction_status
                )));
            }
        }

        self.statement_cache.clear_for_reset();
        self.statement_descriptions.clear();
        self.type_catalog.invalidate_all();
        self.unnamed_statement_valid = false;
        self.copy_in_owned_tx = false;
        self.cockroach_restart_active = false;
        self.notifications.clear();

        if matches!(
            self.pooler_capabilities.effective_mode,
            PoolerMode::Direct | PoolerMode::Session
        ) {
            for (k, v) in &self.startup_parameters {
                self.parameters.insert(k.clone(), v.clone());
            }
            self.codec_ctx = Arc::new(crate::codecs::CodecContext::from_parameters(
                &self.parameters,
            ));
            let reset_sql = if self.is_cockroachdb() {
                "RESET ALL"
            } else {
                "DISCARD ALL"
            };
            self.simple_query(reset_sql).await?;
            if self.transaction_status != TransactionStatus::Idle {
                self.mark_closed();
                return Err(PostgresError::Protocol(format!(
                    "pool reset {reset_sql} did not finish in Idle ('I'), got {:?}",
                    self.transaction_status
                )));
            }

            let mut restore_stmts = Vec::new();
            if self
                .parameters
                .get("application_name")
                .is_some_and(|cur| cur != &self.baseline_application_name)
            {
                restore_stmts.push(format_set_guc_sql(
                    "application_name",
                    &self.baseline_application_name,
                ));
            }
            for (k, v) in &self.configured_session_gucs {
                if k.eq_ignore_ascii_case("client_encoding") || k.eq_ignore_ascii_case("options") {
                    continue;
                }
                restore_stmts.push(format_set_guc_sql(k, v));
            }
            if !restore_stmts.is_empty() {
                let batch_sql = restore_stmts.join("; ");
                self.simple_query(&batch_sql).await?;
                for (k, v) in &self.configured_session_gucs {
                    if !k.eq_ignore_ascii_case("client_encoding")
                        && !k.eq_ignore_ascii_case("options")
                    {
                        self.parameters.insert(k.clone(), v.clone());
                    }
                }
                self.codec_ctx = Arc::new(crate::codecs::CodecContext::from_parameters(
                    &self.parameters,
                ));
            }
        }

        Ok(())
    }

    pub(crate) async fn drain_to_ready_for_query(&mut self) -> Result<(), PostgresError> {
        self.drain_to_ready_for_query_until(None).await
    }

    pub(crate) async fn drain_to_ready_for_query_until(
        &mut self,
        deadline: Option<Instant>,
    ) -> Result<(), PostgresError> {
        loop {
            let msg = read_message(&mut self.stream, &mut self.read_buf, deadline).await;
            let msg = self.close_on_err(msg)?;
            match msg {
                Message::DataRow(_)
                | Message::CopyData(_)
                | Message::CopyDone
                | Message::CopyOutResponse(_)
                | Message::CopyInResponse(_)
                | Message::PortalSuspended
                | Message::CommandComplete(_)
                | Message::EmptyQueryResponse
                | Message::CloseComplete
                | Message::ParseComplete
                | Message::BindComplete
                | Message::NoData
                | Message::ParameterDescription(_)
                | Message::RowDescription(_)
                | Message::ErrorResponse(_)
                | Message::NoticeResponse(_) => {}
                Message::ParameterStatus(body) => {
                    self.handle_parameter_status_frame(&body)?;
                }
                Message::NotificationResponse(body) => {
                    self.handle_notification_frame(&body)?;
                }
                Message::ReadyForQuery(body) => {
                    self.set_exchange_state(ExchangeState::Idle);
                    let status =
                        self.close_on_err(TransactionStatus::from_wire_tag(body.status()))?;
                    self.set_transaction_status_from_wire(status);
                    return Ok(());
                }
                _ => {
                    self.mark_closed();
                    return Err(PostgresError::Protocol(
                        "unexpected backend frame while draining connection to ReadyForQuery"
                            .to_string(),
                    ));
                }
            }
        }
    }
}
