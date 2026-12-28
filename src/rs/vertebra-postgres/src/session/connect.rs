use std::collections::BTreeMap;
use std::sync::Arc;
#[cfg(unix)]
use std::time::Duration;

use bytes::BytesMut;
use postgres_protocol::message::backend::Message;
use postgres_protocol::message::frontend;
use tokio::io::AsyncWriteExt;
use tokio::time::Instant;
#[cfg(unix)]
use vertebra_db::connection::ConnectOptions;
use vertebra_db::connection::TransportStream;

use crate::auth::Authentication;
use crate::cloud;
use crate::cloud::material::{Clock, CloudConnector, SystemClock};
use crate::config::PostgresConfig;
use crate::credentials::{ScopedLoginSnapshot, ScopedTokenProvider};
use crate::errors::{PostgresError, ServerError};
use crate::protocol::{encode_startup_frame, parse_error_fields, read_message};
use crate::tls;
use crate::transaction::TransactionState;

use super::cancel::{CancelKeyData, StandaloneCancelState};
use super::state::SessionState;
use super::statements::{PoolerCapabilities, StatementCache};
use super::{
    BackendKey, ConnectionStream, ExchangeState, PostgresConnection, SessionBacking, SessionHandle,
    TransactionStatus,
};

/// Outcome of reserving a physical connection start on [`SessionHandle`].
pub enum ClientBeginConnect {
    Attempt(ClientConnectAttempt),
    AlreadyReady,
}

/// Drop guard ensuring a cancelled or failed startup attempt transitions [`SessionHandle`] to `Closed`.
pub struct PendingSession<'a> {
    pub(super) handle: Option<&'a mut SessionHandle>,
    pub(super) generation: u64,
}

impl<'a> PendingSession<'a> {
    fn config(&self) -> &PostgresConfig {
        &self
            .handle
            .as_ref()
            .expect("PendingSession armed")
            .shared
            .config
    }

    fn cloud_connector(&self) -> Arc<CloudConnector> {
        Arc::clone(
            &self
                .handle
                .as_ref()
                .expect("PendingSession armed")
                .shared
                .cloud_connector,
        )
    }

    fn token_provider(&self) -> ScopedTokenProvider {
        self.handle
            .as_ref()
            .expect("PendingSession armed")
            .token_provider
            .clone()
    }

    fn clock(&self) -> Arc<dyn Clock> {
        Arc::clone(&self.handle.as_ref().expect("PendingSession armed").clock)
    }

    fn commit(mut self, conn: PostgresConnection) -> &'a mut PostgresConnection {
        let handle = self.handle.take().expect("PendingSession armed");
        let shared = Arc::get_mut(&mut handle.shared)
            .expect("SessionHandle::connect requires unique ownership before commit");
        let inner = shared.inner_mut();
        inner.parameters = conn.parameters.clone();
        inner.last_transaction_status = conn.transaction_status();
        inner.retire_pending = false;
        inner.ambient_cancel_failed = false;
        inner.active_pipeline = None;
        inner.state = SessionState::Ready(SessionBacking::Direct(conn));
        match &mut inner.state {
            SessionState::Ready(backing) => backing,
            _ => unreachable!("SessionState::Ready was just assigned"),
        }
    }
}

impl Drop for PendingSession<'_> {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            let mut guard = handle.lock_inner();
            guard.state = SessionState::Closed {
                generation: self.generation,
            };
        }
    }
}

/// Single-deadline startup driver created by [`SessionHandle::begin_connect`].
pub struct ConnectAttempt<'a> {
    pub(super) pending: PendingSession<'a>,
    pub(super) deadline: Instant,
}

impl<'a> ConnectAttempt<'a> {
    /// Execute TCP/TLS/Unix/Cloud dial, TCP keepalive setup, `StartupMessage`, authentication, and `ReadyForQuery(Idle)` verification.
    pub async fn run(self) -> Result<&'a mut PostgresConnection, PostgresError> {
        let Self { pending, deadline } = self;
        let config = pending.config().clone();
        let connector = pending.cloud_connector();
        let token_provider = pending.token_provider();
        let clock = pending.clock();
        let generation = pending.generation;

        let conn = establish_postgres_connection(
            &config,
            &connector,
            &token_provider,
            clock.as_ref(),
            generation,
            deadline,
        )
        .await?;
        Ok(pending.commit(conn))
    }
}

/// Dial and authenticate an unpooled standalone [`PostgresConnection`] reusing the full Cloud SQL,
/// AlloyDB, direct-IAM token refresh, TLS, SCRAM-SHA-256-PLUS, Unix socket, and `connect_timeout`
/// startup path.
///
/// When `replication_database` is `true`, the `StartupMessage` includes `"replication" => "database"`
/// and omits arbitrary session GUC parameters and post-authentication `SET` GUC commands that are
/// incompatible with PostgreSQL walsender startup.
pub async fn establish_standalone_connection(
    config: &PostgresConfig,
    replication_database: bool,
) -> Result<PostgresConnection, PostgresError> {
    let clock: Arc<dyn Clock> = Arc::new(SystemClock);
    let connector = Arc::new(CloudConnector::with_clock(Arc::clone(&clock)));
    let token_provider = ScopedTokenProvider::new(
        Some(config.cloud_auth_options.clone()),
        (!config.iam_auth_options.is_empty()).then(|| config.iam_auth_options.clone()),
        Arc::clone(&clock),
    );
    let deadline = Instant::now() + config.connect_timeout;
    establish_postgres_connection_with_mode(
        config,
        &connector,
        &token_provider,
        clock.as_ref(),
        1,
        deadline,
        replication_database,
    )
    .await
}

fn encode_replication_startup_frame(
    config: &PostgresConfig,
    out: &mut BytesMut,
) -> Result<(), PostgresError> {
    let app_name = config
        .session_gucs
        .iter()
        .find_map(|(k, v)| {
            k.eq_ignore_ascii_case("application_name")
                .then_some(v.as_str())
        })
        .unwrap_or(config.application_name.as_str());
    let mut params: Vec<(&str, &str)> = Vec::with_capacity(5);
    params.push(("user", config.user.as_str()));
    params.push(("database", config.database.as_str()));
    params.push(("client_encoding", "UTF8"));
    params.push(("replication", "database"));
    if !app_name.is_empty() {
        params.push(("application_name", app_name));
    }
    frontend::startup_message(params, out).map_err(|e| {
        PostgresError::Protocol(format!("failed to encode replication StartupMessage: {e}"))
    })
}

pub(crate) async fn establish_postgres_connection(
    config: &PostgresConfig,
    connector: &Arc<CloudConnector>,
    token_provider: &ScopedTokenProvider,
    clock: &dyn Clock,
    generation: u64,
    deadline: Instant,
) -> Result<PostgresConnection, PostgresError> {
    establish_postgres_connection_with_mode(
        config,
        connector,
        token_provider,
        clock,
        generation,
        deadline,
        false,
    )
    .await
}

async fn establish_postgres_connection_with_mode(
    config: &PostgresConfig,
    connector: &Arc<CloudConnector>,
    token_provider: &ScopedTokenProvider,
    clock: &dyn Clock,
    generation: u64,
    deadline: Instant,
    replication_database: bool,
) -> Result<PostgresConnection, PostgresError> {
    let (mut stream, tls_negotiated, tls_server_end_point, login_snapshot) =
        if config.cloud_sql_instance.is_some() {
            let dialed = cloud::dial_cloudsql(config, connector, deadline).await?;
            (
                dialed.stream,
                true,
                dialed.tls_server_end_point,
                dialed.login_snapshot,
            )
        } else if config.alloydb_instance_uri.is_some() {
            let dialed = cloud::dial_alloydb(config, connector, deadline).await?;
            (
                dialed.stream,
                true,
                dialed.tls_server_end_point,
                dialed.login_snapshot,
            )
        } else if let Some(ref unix_path) = config.unix_socket {
            let direct_login = if config.enable_iam_auth {
                let scopes = config.direct_iam_default_scopes();
                Some(
                    token_provider
                        .resolve_direct_login(&scopes, deadline)
                        .await?,
                )
            } else {
                None
            };
            let stream = dial_unix_socket(unix_path, deadline).await?;
            (stream, false, None, direct_login)
        } else {
            let direct_login = if config.enable_iam_auth {
                let scopes = config.direct_iam_default_scopes();
                Some(
                    token_provider
                        .resolve_direct_login(&scopes, deadline)
                        .await?,
                )
            } else {
                None
            };
            let dialed = tls::connect(config, deadline).await?;
            (
                dialed.stream,
                dialed.tls_negotiated,
                dialed.tls_server_end_point,
                direct_login,
            )
        };

    if !stream.is_unix() {
        stream
            .set_tcp_keepalive(config.tcp_keepalive())
            .map_err(|e| PostgresError::Transport(e.to_string()))?;
    }

    let mut read_buf = BytesMut::with_capacity(8192);
    let mut write_buf = BytesMut::with_capacity(1024);
    if replication_database {
        encode_replication_startup_frame(config, &mut write_buf)?;
    } else {
        encode_startup_frame(config, &mut write_buf)?;
    }

    tokio::time::timeout_at(deadline, async {
        stream.write_all(&write_buf).await?;
        stream.flush().await
    })
    .await
    .map_err(|_| PostgresError::Transport("StartupMessage write timed out".to_string()))?
    .map_err(|e| PostgresError::Transport(format!("StartupMessage write failed: {e}")))?;
    write_buf.clear();

    let mut auth = Authentication::new();
    let mut parameters = BTreeMap::new();
    let mut backend_key = None;

    loop {
        let msg = read_message(&mut stream, &mut read_buf, Some(deadline)).await?;
        match msg {
            Message::ErrorResponse(body) => {
                let err = parse_error_fields(body.fields())?;
                if let PostgresError::Server(ref srv) = err
                    && srv.sqlstate.starts_with("28")
                    && let Some(ref snap) = login_snapshot
                {
                    snap.invalidate_generation();
                }
                return Err(redact_session_error(
                    err,
                    config.password.as_deref(),
                    login_snapshot.as_ref(),
                ));
            }
            Message::NoticeResponse(_) => {}
            Message::ParameterStatus(body) => {
                if !auth.is_complete() {
                    return Err(PostgresError::Protocol(
                        "received ParameterStatus before AuthenticationOk".to_string(),
                    ));
                }
                let name = body
                    .name()
                    .map_err(|e| {
                        PostgresError::Protocol(format!("invalid ParameterStatus name: {e}"))
                    })?
                    .to_string();
                let val = body
                    .value()
                    .map_err(|e| {
                        PostgresError::Protocol(format!("invalid ParameterStatus value: {e}"))
                    })?
                    .to_string();
                parameters.insert(name, val);
            }
            Message::BackendKeyData(body) => {
                if !auth.is_complete() {
                    return Err(PostgresError::Protocol(
                        "received BackendKeyData before AuthenticationOk".to_string(),
                    ));
                }
                backend_key = Some(BackendKey {
                    process_id: body.process_id(),
                    secret_key: body.secret_key(),
                });
            }
            Message::ReadyForQuery(body) => {
                if !auth.is_complete() {
                    return Err(PostgresError::Protocol(
                        "received ReadyForQuery before AuthenticationOk".to_string(),
                    ));
                }
                let status = TransactionStatus::from_wire_tag(body.status())?;
                if status != TransactionStatus::Idle {
                    return Err(PostgresError::Protocol(format!(
                        "startup ReadyForQuery reported non-Idle status {status:?}"
                    )));
                }
                let pooler_capabilities = PoolerCapabilities::resolve(
                    config.pooler_mode,
                    config.statement_cache_size,
                    config.protocol_level_pooler_cache,
                    &parameters,
                );
                let statement_cache = StatementCache::new(pooler_capabilities.effective_capacity);
                let codec_ctx = Arc::new(crate::codecs::CodecContext::from_parameters(&parameters));
                let startup_parameters = parameters.clone();
                let configured_session_gucs: BTreeMap<String, String> = if replication_database {
                    BTreeMap::new()
                } else {
                    config
                        .session_gucs
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect()
                };
                let cancel_key = backend_key.map(CancelKeyData::from);
                let standalone_cancel = Arc::new(StandaloneCancelState {
                    config: config.clone(),
                    cloud_connector: Arc::clone(connector),
                    key: cancel_key.clone(),
                    in_exchange: std::sync::atomic::AtomicBool::new(false),
                    cancel_sent: std::sync::atomic::AtomicBool::new(false),
                });
                return Ok(PostgresConnection {
                    stream: ConnectionStream::Transport(stream),
                    read_buf,
                    write_buf,
                    parameters,
                    codec_ctx,
                    startup_parameters,
                    configured_session_gucs,
                    baseline_application_name: config.application_name.clone(),
                    backend_key,
                    cancel_key,
                    standalone_cancel,
                    transaction_status: status,
                    transaction_state: TransactionState::new(),
                    generation,
                    tls_negotiated,
                    tls_server_end_point,
                    unnamed_statement_valid: false,
                    type_catalog: crate::types::TypeCatalog::new_with_builtins(),
                    exchange_state: ExchangeState::Idle,
                    statement_descriptions: std::collections::HashMap::new(),
                    pooler_capabilities,
                    statement_cache,
                    configured_pooler_mode: config.pooler_mode,
                    configured_statement_cache_size: config.statement_cache_size,
                    configured_protocol_level_pooler_cache: config.protocol_level_pooler_cache,
                    next_savepoint_token: 0,
                    next_portal_id: 0,
                    open_portals: Vec::new(),
                    notifications: Vec::new(),
                    active_deadline: None,
                    deadline_wire_started: false,
                    deadline_timed_out: false,
                    deadline_write_uncertain: false,
                    defer_deadline_read_close: false,
                    copy_in_owned_tx: false,
                    cockroach_restart_active: false,
                    last_query_clean_oneshot_sql: None,
                    closed: false,
                });
            }
            other => {
                let completed = auth
                    .handle_message_with_login(
                        &other,
                        config,
                        tls_server_end_point.as_deref(),
                        login_snapshot.as_ref(),
                        clock,
                        &mut write_buf,
                    )
                    .map_err(|e| {
                        redact_session_error(e, config.password.as_deref(), login_snapshot.as_ref())
                    })?;
                if !write_buf.is_empty() {
                    if Instant::now() >= deadline {
                        return Err(PostgresError::Transport(
                            "authentication deadline exceeded before response flush".to_string(),
                        ));
                    }
                    tokio::time::timeout_at(deadline, async {
                        stream.write_all(&write_buf).await?;
                        stream.flush().await
                    })
                    .await
                    .map_err(|_| {
                        PostgresError::Transport(
                            "authentication response write timed out".to_string(),
                        )
                    })?
                    .map_err(|e| {
                        PostgresError::Transport(format!(
                            "authentication response write failed: {e}"
                        ))
                    })?;
                    write_buf.clear();
                }
                let _ = completed;
            }
        }
    }
}

/// Owned, `'static`-compatible startup attempt that rolls back [`SessionHandle`] to `Closed` on drop.
pub struct ClientConnectAttempt {
    pub(super) session: Option<Arc<SessionHandle>>,
    pub(super) generation: u64,
    pub(super) deadline: Instant,
}

impl Drop for ClientConnectAttempt {
    fn drop(&mut self) {
        if let Some(session) = self.session.take() {
            session.rollback_connecting(self.generation);
        }
    }
}

impl ClientConnectAttempt {
    /// Execute startup and return an uncommitted [`ClientPendingSession`] guard.
    pub async fn run(mut self) -> Result<ClientPendingSession, PostgresError> {
        let session = self.session.take().expect("ClientConnectAttempt armed");
        let generation = self.generation;
        let deadline = self.deadline;
        let mut guard = ClientConnectAttempt {
            session: Some(Arc::clone(&session)),
            generation,
            deadline,
        };
        let conn = establish_postgres_connection(
            &session.shared.config,
            &session.shared.cloud_connector,
            &session.token_provider,
            session.clock.as_ref(),
            generation,
            deadline,
        )
        .await?;
        let session = guard.session.take().expect("guard armed");
        Ok(ClientPendingSession {
            session: Some(session),
            conn: Some(conn),
            generation,
        })
    }
}

/// Cancellation-safe publication guard holding an authenticated [`PostgresConnection`] until [`ClientPendingSession::commit`] runs on the caller thread.
pub struct ClientPendingSession {
    session: Option<Arc<SessionHandle>>,
    conn: Option<PostgresConnection>,
    generation: u64,
}

impl ClientPendingSession {
    /// Publish the authenticated [`PostgresConnection`] into [`SessionHandle`] (`Connecting -> Ready`).
    pub fn commit(mut self) -> Result<(), PostgresError> {
        let session = self.session.take().expect("ClientPendingSession armed");
        let conn = self.conn.take().expect("ClientPendingSession connection");
        let mut guard = session.lock_inner();
        match guard.state {
            SessionState::Connecting { generation } if generation == self.generation => {
                guard.parameters = conn.parameters.clone();
                guard.last_transaction_status = conn.transaction_status();
                guard.retire_pending = false;
                guard.ambient_cancel_failed = false;
                guard.active_pipeline = None;
                guard.state = SessionState::Ready(SessionBacking::Direct(conn));
                Ok(())
            }
            _ => Err(PostgresError::Interface(
                "client was closed before connection completed".to_string(),
            )),
        }
    }
}

impl Drop for ClientPendingSession {
    fn drop(&mut self) {
        let _ = self.conn.take();
        if let Some(session) = self.session.take() {
            session.rollback_connecting(self.generation);
        }
    }
}

pub(super) fn format_set_guc_sql(key: &str, value: &str) -> String {
    let escaped_ident = key.replace('"', "\"\"");
    let escaped_val = value.replace('\'', "''");
    format!("SET \"{escaped_ident}\" = '{escaped_val}'")
}

#[cfg(unix)]
pub(crate) async fn dial_unix_socket(
    path: &str,
    deadline: Instant,
) -> Result<TransportStream, PostgresError> {
    let now = Instant::now();
    if now >= deadline {
        return Err(PostgresError::Transport(
            "Unix domain socket connection deadline exceeded".to_string(),
        ));
    }
    let remaining = deadline
        .saturating_duration_since(now)
        .max(Duration::from_millis(1));
    let opts = ConnectOptions::unix(path).with_connect_timeout(remaining);
    tokio::time::timeout_at(deadline, TransportStream::connect(&opts))
        .await
        .map_err(|_| {
            PostgresError::Transport("Unix domain socket connection timed out".to_string())
        })?
        .map_err(|e| PostgresError::Transport(e.to_string()))
}

#[cfg(not(unix))]
pub(crate) async fn dial_unix_socket(
    _path: &str,
    _deadline: Instant,
) -> Result<TransportStream, PostgresError> {
    Err(PostgresError::UnsupportedFeature(
        "Unix domain sockets are not supported on this platform".to_string(),
    ))
}

fn redact_session_error(
    err: PostgresError,
    password: Option<&str>,
    login_snapshot: Option<&ScopedLoginSnapshot>,
) -> PostgresError {
    let sanitize = |mut s: String| -> String {
        if let Some(pw) = password.filter(|p| !p.is_empty()) {
            s = s.replace(pw, "<redacted>");
        }
        if let Some(snap) = login_snapshot {
            let tok = snap.access_token();
            if !tok.is_empty() {
                s = s.replace(tok, "<redacted>");
            }
        }
        s
    };
    match err {
        PostgresError::Config(m) => PostgresError::Config(sanitize(m)),
        PostgresError::Interface(m) => PostgresError::Interface(sanitize(m)),
        PostgresError::Data(m) => PostgresError::Data(sanitize(m)),
        PostgresError::StreamProducer(m) => PostgresError::StreamProducer(sanitize(m)),
        PostgresError::Operational(m) => PostgresError::Operational(sanitize(m)),
        PostgresError::PoolExhausted(m) => PostgresError::PoolExhausted(sanitize(m)),
        PostgresError::Auth(m) => PostgresError::Auth(sanitize(m)),
        PostgresError::UnsupportedAuth(m) => PostgresError::UnsupportedAuth(sanitize(m)),
        PostgresError::UnsupportedFeature(m) => PostgresError::UnsupportedFeature(sanitize(m)),
        PostgresError::Transport(m) => PostgresError::Transport(sanitize(m)),
        PostgresError::Protocol(m) => PostgresError::Protocol(sanitize(m)),
        PostgresError::Server(srv) => PostgresError::Server(ServerError {
            severity: srv.severity,
            sqlstate: srv.sqlstate,
            message: sanitize(srv.message),
            diagnostics: srv
                .diagnostics
                .into_iter()
                .map(|(k, v)| (k, sanitize(v)))
                .collect(),
        }),
        PostgresError::AfterCompletion {
            source,
            completed_result,
        } => PostgresError::AfterCompletion {
            source: Box::new(redact_session_error(*source, password, login_snapshot)),
            completed_result,
        },
        PostgresError::PipelineValidation {
            source,
            failing_index,
        } => PostgresError::PipelineValidation {
            source: Box::new(redact_session_error(*source, password, login_snapshot)),
            failing_index,
        },
        PostgresError::PipelineAborted(mut failure) => {
            failure.first_error =
                redact_session_error(failure.first_error, password, login_snapshot);
            PostgresError::PipelineAborted(failure)
        }
    }
}
