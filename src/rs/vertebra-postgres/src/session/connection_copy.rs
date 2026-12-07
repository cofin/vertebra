use fallible_iterator::FallibleIterator;
use postgres_protocol::message::backend::Message;
use postgres_protocol::message::frontend;
use tokio::time::Instant;

use crate::errors::PostgresError;

use super::{ExchangeState, PostgresConnection, TransactionStatus, validate_single_copy_sql};

impl PostgresConnection {
    /// Initiate `COPY ... TO STDOUT (FORMAT binary)`, validating single-statement SQL, active
    /// exchange/pipeline guards, and binary `CopyOutResponse` overall + per-column format codes.
    pub async fn start_copy_out(&mut self, sql: &str) -> Result<usize, PostgresError> {
        if self.closed {
            return Err(PostgresError::Interface(
                "cannot execute COPY TO on a closed PostgresConnection".to_string(),
            ));
        }
        if self.exchange_state == ExchangeState::PipelineActive {
            return Err(PostgresError::UnsupportedFeature(
                "COPY TO is not supported while a PostgreSQL pipeline scope is active".to_string(),
            ));
        }
        if self.exchange_state != ExchangeState::Idle {
            return Err(PostgresError::Interface(format!(
                "cannot execute COPY TO while exchange_state is {:?}",
                self.exchange_state
            )));
        }
        validate_single_copy_sql(sql)?;

        self.unnamed_statement_valid = false;
        self.write_buf.clear();
        frontend::query(sql, &mut self.write_buf).map_err(|e| {
            PostgresError::Protocol(format!("failed to encode COPY TO Query frame: {e}"))
        })?;
        self.set_exchange_state(ExchangeState::CopyActive);
        self.write_command_buf("start_copy_out", false).await?;

        let mut pre_err: Option<PostgresError> = None;
        let mut unexpected_non_copy = false;
        loop {
            let msg = self.read_command_frame().await?;
            match msg {
                Message::CopyOutResponse(body) => {
                    let overall = body.format();
                    let mut col_formats = Vec::new();
                    let mut iter = body.column_formats();
                    while let Some(fmt) = self.close_on_err(iter.next().map_err(|e| {
                        PostgresError::Protocol(format!(
                            "malformed CopyOutResponse column_formats: {e}"
                        ))
                    }))? {
                        col_formats.push(fmt);
                    }
                    if overall != 1 || col_formats.iter().any(|&f| f != 1) {
                        let cancel = self.postgres_cancel_handle();
                        let deadline =
                            Instant::now() + self.standalone_cancel.config.connect_timeout;
                        let _ = cancel.cancel_until(deadline).await;
                        let _ = self.drain_to_ready_for_query_until(Some(deadline)).await;
                        self.mark_closed();
                        return Err(PostgresError::Data(
                            "COPY TO requires FORMAT binary (received text CopyOutResponse)"
                                .to_string(),
                        ));
                    }
                    return Ok(col_formats.len());
                }
                Message::CopyInResponse(_) => {
                    let deadline = Instant::now() + self.standalone_cancel.config.connect_timeout;
                    let _ = crate::copy::abort_copy_in_on_connection(
                        self,
                        "copy_to expected COPY TO STDOUT, got COPY FROM STDIN",
                        deadline,
                    )
                    .await;
                    return Err(PostgresError::Interface(
                        "copy_to statement entered COPY FROM STDIN mode; use copy_from instead"
                            .to_string(),
                    ));
                }
                Message::ErrorResponse(body) => {
                    let srv = self.close_on_err(crate::query::parse_error_response(&body))?;
                    if pre_err.is_none() {
                        pre_err = Some(PostgresError::Server(srv));
                    }
                }
                Message::RowDescription(_)
                | Message::DataRow(_)
                | Message::CommandComplete(_)
                | Message::EmptyQueryResponse => {
                    unexpected_non_copy = true;
                }
                Message::NoticeResponse(_) => {}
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
                    if let Some(err) = pre_err {
                        return Err(err);
                    }
                    if unexpected_non_copy {
                        return Err(PostgresError::Interface(
                            "statement passed to copy_to did not enter COPY TO STDOUT mode"
                                .to_string(),
                        ));
                    }
                    return Err(PostgresError::Protocol(
                        "received ReadyForQuery without CopyOutResponse or ErrorResponse"
                            .to_string(),
                    ));
                }
                _ => {
                    self.mark_closed();
                    return Err(PostgresError::Protocol(
                        "unexpected backend message frame during start_copy_out".to_string(),
                    ));
                }
            }
        }
    }

    /// Initiate `COPY ... FROM STDIN (FORMAT binary)`, opening a COPY-owned `BEGIN` when idle (`'I'`),
    /// preserving caller ownership when already in `'T'`, and validating binary `CopyInResponse` formats.
    pub async fn start_copy_in(&mut self, sql: &str) -> Result<usize, PostgresError> {
        if self.closed {
            return Err(PostgresError::Interface(
                "cannot execute COPY FROM on a closed PostgresConnection".to_string(),
            ));
        }
        if self.exchange_state == ExchangeState::PipelineActive {
            return Err(PostgresError::UnsupportedFeature(
                "COPY FROM is not supported while a PostgreSQL pipeline scope is active"
                    .to_string(),
            ));
        }
        if self.exchange_state != ExchangeState::Idle {
            return Err(PostgresError::Interface(format!(
                "cannot execute COPY FROM while exchange_state is {:?}",
                self.exchange_state
            )));
        }
        validate_single_copy_sql(sql)?;
        if self.transaction_status == TransactionStatus::Failed {
            return Err(PostgresError::Interface(
                "cannot start COPY FROM while transaction is aborted ('E')".to_string(),
            ));
        }

        let started_owned_tx = if self.transaction_status == TransactionStatus::Idle {
            self.begin().await?;
            true
        } else {
            false
        };

        self.unnamed_statement_valid = false;
        self.copy_in_owned_tx = false;
        self.write_buf.clear();
        frontend::query(sql, &mut self.write_buf).map_err(|e| {
            PostgresError::Protocol(format!("failed to encode COPY FROM Query frame: {e}"))
        })?;
        self.set_exchange_state(ExchangeState::CopyActive);
        if let Err(err) = self.write_command_buf("start_copy_in", false).await {
            if started_owned_tx
                && !self.closed
                && self.transaction_status != TransactionStatus::Idle
            {
                let _ = self.rollback().await;
            }
            return Err(err);
        }

        let mut pre_err: Option<PostgresError> = None;
        let mut unexpected_non_copy = false;
        loop {
            let msg = self.read_command_frame().await;
            let msg = self.close_on_err(msg)?;
            match msg {
                Message::CopyInResponse(body) => {
                    let overall = body.format();
                    let mut col_formats = Vec::new();
                    let mut iter = body.column_formats();
                    while let Some(fmt) = self.close_on_err(iter.next().map_err(|e| {
                        PostgresError::Protocol(format!(
                            "malformed CopyInResponse column_formats: {e}"
                        ))
                    }))? {
                        col_formats.push(fmt);
                    }
                    if overall != 1 || col_formats.iter().any(|&f| f != 1) {
                        let deadline =
                            Instant::now() + self.standalone_cancel.config.connect_timeout;
                        let _ = crate::copy::abort_copy_in_on_connection(
                            self,
                            "COPY FROM requires FORMAT binary",
                            deadline,
                        )
                        .await;
                        if started_owned_tx
                            && !self.closed
                            && self.transaction_status != TransactionStatus::Idle
                        {
                            let _ = self.rollback().await;
                        }
                        return Err(PostgresError::Data(
                            "COPY FROM requires FORMAT binary (received text CopyInResponse)"
                                .to_string(),
                        ));
                    }
                    self.copy_in_owned_tx = started_owned_tx;
                    return Ok(col_formats.len());
                }
                Message::CopyOutResponse(_) => {
                    let cancel = self.postgres_cancel_handle();
                    let deadline = Instant::now() + self.standalone_cancel.config.connect_timeout;
                    let _ = cancel.cancel_until(deadline).await;
                    let _ = self.drain_to_ready_for_query_until(Some(deadline)).await;
                    self.mark_closed();
                    return Err(PostgresError::Interface(
                        "copy_from statement entered COPY TO STDOUT mode; use copy_to instead"
                            .to_string(),
                    ));
                }
                Message::ErrorResponse(body) => {
                    let srv = self.close_on_err(crate::query::parse_error_response(&body))?;
                    if pre_err.is_none() {
                        pre_err = Some(PostgresError::Server(srv));
                    }
                }
                Message::RowDescription(_)
                | Message::DataRow(_)
                | Message::CommandComplete(_)
                | Message::EmptyQueryResponse => {
                    unexpected_non_copy = true;
                }
                Message::NoticeResponse(_) => {}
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
                    if started_owned_tx && status != TransactionStatus::Idle {
                        let _ = self.rollback().await;
                    }
                    if let Some(err) = pre_err {
                        return Err(err);
                    }
                    if unexpected_non_copy {
                        return Err(PostgresError::Interface(
                            "statement passed to copy_from did not enter COPY FROM STDIN mode"
                                .to_string(),
                        ));
                    }
                    return Err(PostgresError::Protocol(
                        "received ReadyForQuery without CopyInResponse or ErrorResponse"
                            .to_string(),
                    ));
                }
                _ => {
                    self.mark_closed();
                    return Err(PostgresError::Protocol(
                        "unexpected backend message frame during start_copy_in".to_string(),
                    ));
                }
            }
        }
    }
}
