//! Async TCP / STARTTLS PostgreSQL Wire Protocol v3.0 server, startup authentication driver,
//! and out-of-band `CancelRequest` registry.

use std::fmt;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::Duration;

use bytes::BytesMut;
use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use subtle::ConstantTimeEq;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;
use vertebra_http::tls::TlsAcceptor;

use super::auth::{AuthMethod, AuthProvider, ScramSha256Server, mock_scram_credentials};
use super::error::PgWireError;
use super::protocol::{
    DEFAULT_MAX_MESSAGE_BYTES, DEFAULT_MAX_STARTUP_BYTES, FrontendMessage, MAX_AUTH_MESSAGE_BYTES,
    StartupPacket, parse_password_cstring, parse_sasl_initial_response, read_frontend_message,
    read_startup_packet, write_auth_cleartext, write_auth_ok, write_auth_sasl,
    write_auth_sasl_continue, write_auth_sasl_final, write_backend_key_data, write_error_response,
    write_parameter_status, write_ready_for_query,
};
use super::session::{
    ActiveCancelSlot, DEFAULT_MAX_PORTALS, DEFAULT_MAX_PREPARED_STATEMENTS, PgWireSession,
};
use super::traits::{CatalogProvider, QueryExecutor, SessionInfo};

/// Default timeout covering startup packet negotiation, STARTTLS handshake, and authentication (`30s`).
pub const DEFAULT_STARTUP_TIMEOUT_SECS: u64 = 30;

const MAX_CONCURRENT_OVERFLOW_CANCELS: usize = 64;
const OVERFLOW_CANCEL_TIMEOUT: Duration = Duration::from_secs(2);
const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_millis(500);

/// Runtime configuration for [`PgWireServer`].
#[derive(Clone)]
pub struct PgWireConfig {
    /// Socket address to bind (`host:port`, port `0` selects an ephemeral OS port).
    pub bind: SocketAddr,
    /// Optional STARTTLS acceptor (configured with empty ALPN via `TlsAcceptor::from_config_with_alpn`).
    pub tls: Option<TlsAcceptor>,
    /// When `true`, reject plaintext startups with SQLSTATE `28000` if TLS was not negotiated.
    pub require_tls: bool,
    /// Maximum concurrent client TCP connections.
    pub max_connections: usize,
    /// Maximum allowed frontend message frame size in bytes (default `16 MiB`).
    pub max_message_bytes: usize,
    /// Advisory default batch size for query streaming backends.
    pub default_batch_rows: usize,
    /// Timeout covering startup negotiation, STARTTLS handshake, and authentication (default `30s`).
    pub startup_timeout: Duration,
    /// Maximum concurrently prepared named statements per session (default `1_024`).
    pub max_prepared_statements: usize,
    /// Maximum concurrently open named portals per session (default `256`).
    pub max_portals: usize,
}

impl fmt::Debug for PgWireConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PgWireConfig")
            .field("bind", &self.bind)
            .field("tls_enabled", &self.tls.is_some())
            .field("require_tls", &self.require_tls)
            .field("max_connections", &self.max_connections)
            .field("max_message_bytes", &self.max_message_bytes)
            .field("default_batch_rows", &self.default_batch_rows)
            .field("startup_timeout", &self.startup_timeout)
            .field("max_prepared_statements", &self.max_prepared_statements)
            .field("max_portals", &self.max_portals)
            .finish()
    }
}

impl Default for PgWireConfig {
    fn default() -> Self {
        Self {
            bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 5432),
            tls: None,
            require_tls: false,
            max_connections: 1024,
            max_message_bytes: DEFAULT_MAX_MESSAGE_BYTES,
            default_batch_rows: 1024,
            startup_timeout: Duration::from_secs(DEFAULT_STARTUP_TIMEOUT_SECS),
            max_prepared_statements: DEFAULT_MAX_PREPARED_STATEMENTS,
            max_portals: DEFAULT_MAX_PORTALS,
        }
    }
}

struct ServerShared {
    config: PgWireConfig,
    auth: Arc<dyn AuthProvider>,
    catalog: Arc<dyn CatalogProvider>,
    executor: Arc<dyn QueryExecutor>,
    cancel_registry: DashMap<i32, (i32, Arc<ActiveCancelSlot>)>,
    next_pid: AtomicI32,
    conn_semaphore: Arc<Semaphore>,
    cancel_semaphore: Arc<Semaphore>,
}

struct CancelRegistryGuard {
    registry: Arc<ServerShared>,
    backend_pid: i32,
}

impl Drop for CancelRegistryGuard {
    fn drop(&mut self) {
        self.registry.cancel_registry.remove(&self.backend_pid);
    }
}

fn build_shared(
    config: PgWireConfig,
    auth: Arc<dyn AuthProvider>,
    catalog: Arc<dyn CatalogProvider>,
    executor: Arc<dyn QueryExecutor>,
) -> Result<Arc<ServerShared>, PgWireError> {
    if config.max_connections == 0 {
        return Err(PgWireError::Config(
            "max_connections must be >= 1".to_string(),
        ));
    }
    if config.max_message_bytes < 64 {
        return Err(PgWireError::Config(
            "max_message_bytes must be >= 64".to_string(),
        ));
    }
    if config.startup_timeout.is_zero() {
        return Err(PgWireError::Config(
            "startup_timeout must be > 0".to_string(),
        ));
    }
    if config.max_prepared_statements == 0 {
        return Err(PgWireError::Config(
            "max_prepared_statements must be >= 1".to_string(),
        ));
    }
    if config.max_portals == 0 {
        return Err(PgWireError::Config("max_portals must be >= 1".to_string()));
    }
    let max_connections = config.max_connections;
    Ok(Arc::new(ServerShared {
        config,
        auth,
        catalog,
        executor,
        cancel_registry: DashMap::new(),
        next_pid: AtomicI32::new(1),
        conn_semaphore: Arc::new(Semaphore::new(max_connections)),
        cancel_semaphore: Arc::new(Semaphore::new(MAX_CONCURRENT_OVERFLOW_CANCELS)),
    }))
}

/// In-process PGWire connection handler for hermetic non-socket (`tokio::io::duplex`) tests.
#[derive(Clone)]
pub struct PgWireService {
    shared: Arc<ServerShared>,
}

impl PgWireService {
    /// Drive one plaintext PGWire connection (startup negotiation, auth, cancel, session) over `stream`.
    pub async fn handle_stream<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        stream: S,
    ) -> Result<(), PgWireError> {
        handle_generic_connection(stream, None, Arc::clone(&self.shared)).await
    }

    /// Drive one post-TLS PGWire connection (after `SSLRequest` -> `'S'` and TLS handshake) over `tls_stream`.
    pub async fn handle_tls_stream<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        tls_stream: S,
    ) -> Result<(), PgWireError> {
        handle_post_tls_connection(tls_stream, None, Arc::clone(&self.shared)).await
    }
}

/// PostgreSQL Wire Protocol v3.0 TCP / STARTTLS server.
pub struct PgWireServer {
    listener: std::net::TcpListener,
    local_addr: SocketAddr,
    shared: Arc<ServerShared>,
}

impl fmt::Debug for PgWireServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PgWireServer")
            .field("local_addr", &self.local_addr)
            .field("config", &self.shared.config)
            .finish()
    }
}

impl PgWireServer {
    /// Validate `config` and construct an in-process [`PgWireService`] without binding a TCP port.
    pub fn build_service(
        config: PgWireConfig,
        auth: Arc<dyn AuthProvider>,
        catalog: Arc<dyn CatalogProvider>,
        executor: Arc<dyn QueryExecutor>,
    ) -> Result<PgWireService, PgWireError> {
        let shared = build_shared(config, auth, catalog, executor)?;
        Ok(PgWireService { shared })
    }

    /// Bind a new [`PgWireServer`] to `config.bind` without yet starting the accept loop.
    pub fn bind(
        config: PgWireConfig,
        auth: Arc<dyn AuthProvider>,
        catalog: Arc<dyn CatalogProvider>,
        executor: Arc<dyn QueryExecutor>,
    ) -> Result<Self, PgWireError> {
        let bind_addr = config.bind;
        let shared = build_shared(config, auth, catalog, executor)?;
        let listener = std::net::TcpListener::bind(bind_addr)?;
        listener.set_nonblocking(true)?;
        let local_addr = listener.local_addr()?;
        Ok(Self {
            listener,
            local_addr,
            shared,
        })
    }

    /// Return the bound local socket address (useful when binding to port `0`).
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        Ok(self.local_addr)
    }

    /// Run the async accept loop until `shutdown` transitions to `true` or is dropped.
    pub async fn serve(self, mut shutdown: watch::Receiver<bool>) -> Result<(), PgWireError> {
        let listener = TcpListener::from_std(self.listener)?;
        let mut conn_tasks: JoinSet<()> = JoinSet::new();
        loop {
            while conn_tasks.try_join_next().is_some() {}
            if *shutdown.borrow() {
                break;
            }
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
                accept_res = listener.accept() => {
                    let (stream, peer_addr) = match accept_res {
                        Ok(pair) => pair,
                        Err(err) => {
                            tracing::warn!(error = %err, "pgwire accept failed");
                            continue;
                        }
                    };
                    let _ = stream.set_nodelay(true);
                    let shared = Arc::clone(&self.shared);
                    if let Ok(permit) = Arc::clone(&self.shared.conn_semaphore).try_acquire_owned() {
                        conn_tasks.spawn(async move {
                            let _permit = permit;
                            if let Err(err) = handle_tcp_connection(stream, peer_addr, shared).await {
                                tracing::debug!(%peer_addr, error = %err, "pgwire connection closed with error");
                            }
                        });
                    } else if let Ok(cancel_permit) = Arc::clone(&self.shared.cancel_semaphore).try_acquire_owned() {
                        conn_tasks.spawn(async move {
                            let _permit = cancel_permit;
                            handle_saturated_cancel_only(stream, peer_addr, shared).await;
                        });
                    } else {
                        tracing::warn!(%peer_addr, "pgwire connection rejected: max_connections and cancel slots saturated");
                        drop(stream);
                    }
                }
            }
        }

        let active_slots: Vec<Arc<ActiveCancelSlot>> = self
            .shared
            .cancel_registry
            .iter()
            .map(|entry| Arc::clone(&entry.value().1))
            .collect();
        for slot in active_slots {
            slot.trigger_cancel().await;
        }
        let _ = tokio::time::timeout(SHUTDOWN_DRAIN_TIMEOUT, async {
            while conn_tasks.join_next().await.is_some() {}
        })
        .await;
        conn_tasks.abort_all();
        while conn_tasks.join_next().await.is_some() {}
        Ok(())
    }
}

async fn handle_saturated_cancel_only(
    mut tcp: TcpStream,
    peer_addr: SocketAddr,
    shared: Arc<ServerShared>,
) {
    let _ = tokio::time::timeout(OVERFLOW_CANCEL_TIMEOUT, async {
        match read_startup_packet(&mut tcp, DEFAULT_MAX_STARTUP_BYTES).await {
            Ok(Some(StartupPacket::CancelRequest {
                backend_pid,
                secret_key,
            })) => {
                dispatch_cancel_request(&shared, backend_pid, secret_key).await;
            }
            Ok(Some(_)) => {
                let err = PgWireError::auth("53300", "sorry, too many clients already");
                send_fatal_error(&mut tcp, &err).await;
            }
            Ok(None) | Err(_) => {}
        }
    })
    .await;
    tracing::debug!(%peer_addr, "pgwire overflow cancel-only connection finished");
}

async fn dispatch_cancel_request(shared: &ServerShared, backend_pid: i32, secret_key: i32) {
    let matched_slot = shared.cancel_registry.get(&backend_pid).and_then(|entry| {
        let (stored_secret, slot) = entry.value();
        let eq = stored_secret.to_be_bytes().ct_eq(&secret_key.to_be_bytes());
        if bool::from(eq) {
            Some(Arc::clone(slot))
        } else {
            None
        }
    });
    if let Some(slot) = matched_slot {
        slot.trigger_cancel().await;
    }
}

async fn read_startup_or_send_error<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
) -> Result<Option<StartupPacket>, PgWireError> {
    match read_startup_packet(stream, DEFAULT_MAX_STARTUP_BYTES).await {
        Ok(pkt) => Ok(pkt),
        Err(err) => {
            if !matches!(err, PgWireError::Io(_)) {
                send_fatal_error(stream, &err).await;
            }
            Err(err)
        }
    }
}

struct AuthenticatedSetup {
    session: PgWireSession,
    _registry_guard: CancelRegistryGuard,
}

async fn negotiate_post_tls_startup<S: AsyncRead + AsyncWrite + Unpin>(
    tls_stream: &mut S,
    peer_addr: Option<SocketAddr>,
    shared: Arc<ServerShared>,
) -> Result<Option<AuthenticatedSetup>, PgWireError> {
    let Some(next_packet) = read_startup_or_send_error(tls_stream).await? else {
        return Ok(None);
    };
    match next_packet {
        StartupPacket::SslRequest => {
            let err = PgWireError::protocol(
                "08P01",
                "repeated SSLRequest after TLS upgrade is not permitted",
            );
            send_fatal_error(tls_stream, &err).await;
            Err(err)
        }
        StartupPacket::CancelRequest {
            backend_pid,
            secret_key,
        } => {
            dispatch_cancel_request(&shared, backend_pid, secret_key).await;
            Ok(None)
        }
        StartupPacket::GssEncRequest => {
            let err =
                PgWireError::protocol("08P01", "GSSENCRequest is not supported after TLS upgrade");
            send_fatal_error(tls_stream, &err).await;
            Err(err)
        }
        StartupPacket::Startup {
            user,
            database,
            params,
        } => {
            let setup = authenticate_and_prepare_session(
                tls_stream, user, database, params, true, peer_addr, shared,
            )
            .await?;
            Ok(Some(setup))
        }
    }
}

async fn handle_tcp_connection(
    mut tcp: TcpStream,
    peer_addr: SocketAddr,
    shared: Arc<ServerShared>,
) -> Result<(), PgWireError> {
    let deadline = tokio::time::Instant::now() + shared.config.startup_timeout;
    let mut seen_gss = false;
    let mut seen_ssl = false;

    for _ in 0..3 {
        let Some(packet) = tokio::time::timeout_at(deadline, read_startup_or_send_error(&mut tcp))
            .await
            .map_err(|_| {
                PgWireError::protocol("08006", "startup and authentication timed out")
            })??
        else {
            return Ok(());
        };
        match packet {
            StartupPacket::CancelRequest {
                backend_pid,
                secret_key,
            } => {
                dispatch_cancel_request(&shared, backend_pid, secret_key).await;
                return Ok(());
            }
            StartupPacket::GssEncRequest => {
                if seen_gss {
                    let err = PgWireError::protocol(
                        "08P01",
                        "repeated GSSENCRequest during startup negotiation",
                    );
                    send_fatal_error(&mut tcp, &err).await;
                    return Err(err);
                }
                seen_gss = true;
                tokio::time::timeout_at(deadline, async {
                    tcp.write_all(b"N").await?;
                    tcp.flush().await
                })
                .await
                .map_err(|_| {
                    PgWireError::protocol("08006", "startup and authentication timed out")
                })??;
            }
            StartupPacket::SslRequest => {
                if seen_ssl {
                    let err = PgWireError::protocol(
                        "08P01",
                        "repeated SSLRequest during startup negotiation",
                    );
                    send_fatal_error(&mut tcp, &err).await;
                    return Err(err);
                }
                seen_ssl = true;
                if let Some(acceptor) = shared.config.tls.clone() {
                    tokio::time::timeout_at(deadline, async {
                        tcp.write_all(b"S").await?;
                        tcp.flush().await
                    })
                    .await
                    .map_err(|_| {
                        PgWireError::protocol("08006", "startup and authentication timed out")
                    })??;
                    let mut tls_stream = tokio::time::timeout_at(deadline, acceptor.accept(tcp))
                        .await
                        .map_err(|_| {
                            PgWireError::protocol("08006", "startup and authentication timed out")
                        })?
                        .map_err(|err| PgWireError::Tls(format!("TLS handshake failed: {err}")))?;
                    let maybe_setup = tokio::time::timeout_at(
                        deadline,
                        negotiate_post_tls_startup(&mut tls_stream, Some(peer_addr), shared),
                    )
                    .await
                    .map_err(|_| {
                        PgWireError::protocol("08006", "startup and authentication timed out")
                    })??;
                    if let Some(mut setup) = maybe_setup {
                        return setup.session.run(&mut tls_stream).await;
                    }
                    return Ok(());
                }
                tokio::time::timeout_at(deadline, async {
                    tcp.write_all(b"N").await?;
                    tcp.flush().await
                })
                .await
                .map_err(|_| {
                    PgWireError::protocol("08006", "startup and authentication timed out")
                })??;
            }
            StartupPacket::Startup {
                user,
                database,
                params,
            } => {
                if shared.config.require_tls {
                    let err = PgWireError::auth(
                        "28000",
                        "TLS encryption is required for this PostgreSQL server",
                    );
                    send_fatal_error(&mut tcp, &err).await;
                    return Err(err);
                }
                let mut setup = tokio::time::timeout_at(
                    deadline,
                    authenticate_and_prepare_session(
                        &mut tcp,
                        user,
                        database,
                        params,
                        false,
                        Some(peer_addr),
                        shared,
                    ),
                )
                .await
                .map_err(|_| {
                    PgWireError::protocol("08006", "startup and authentication timed out")
                })??;
                return setup.session.run(&mut tcp).await;
            }
        }
    }

    let err = PgWireError::protocol(
        "08P01",
        "startup negotiation exceeded maximum allowed protocol rounds",
    );
    send_fatal_error(&mut tcp, &err).await;
    Err(err)
}

async fn handle_generic_connection<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    peer_addr: Option<SocketAddr>,
    shared: Arc<ServerShared>,
) -> Result<(), PgWireError> {
    let timeout = shared.config.startup_timeout;
    let maybe_setup = tokio::time::timeout(timeout, async {
        let mut seen_gss = false;
        let mut seen_ssl = false;
        for _ in 0..3 {
            let Some(packet) = read_startup_or_send_error(&mut stream).await? else {
                return Ok(None);
            };
            match packet {
                StartupPacket::CancelRequest {
                    backend_pid,
                    secret_key,
                } => {
                    dispatch_cancel_request(&shared, backend_pid, secret_key).await;
                    return Ok(None);
                }
                StartupPacket::GssEncRequest => {
                    if seen_gss {
                        let err = PgWireError::protocol(
                            "08P01",
                            "repeated GSSENCRequest during startup negotiation",
                        );
                        send_fatal_error(&mut stream, &err).await;
                        return Err(err);
                    }
                    seen_gss = true;
                    stream.write_all(b"N").await?;
                    stream.flush().await?;
                }
                StartupPacket::SslRequest => {
                    if seen_ssl {
                        let err = PgWireError::protocol(
                            "08P01",
                            "repeated SSLRequest during startup negotiation",
                        );
                        send_fatal_error(&mut stream, &err).await;
                        return Err(err);
                    }
                    seen_ssl = true;
                    stream.write_all(b"N").await?;
                    stream.flush().await?;
                }
                StartupPacket::Startup {
                    user,
                    database,
                    params,
                } => {
                    if shared.config.require_tls {
                        let err = PgWireError::auth(
                            "28000",
                            "TLS encryption is required for this PostgreSQL server",
                        );
                        send_fatal_error(&mut stream, &err).await;
                        return Err(err);
                    }
                    let setup = authenticate_and_prepare_session(
                        &mut stream,
                        user,
                        database,
                        params,
                        false,
                        peer_addr,
                        Arc::clone(&shared),
                    )
                    .await?;
                    return Ok(Some(setup));
                }
            }
        }
        let err = PgWireError::protocol(
            "08P01",
            "startup negotiation exceeded maximum allowed protocol rounds",
        );
        send_fatal_error(&mut stream, &err).await;
        Err(err)
    })
    .await
    .map_err(|_| PgWireError::protocol("08006", "startup and authentication timed out"))??;

    if let Some(mut setup) = maybe_setup {
        setup.session.run(&mut stream).await
    } else {
        Ok(())
    }
}

async fn handle_post_tls_connection<S: AsyncRead + AsyncWrite + Unpin>(
    mut tls_stream: S,
    peer_addr: Option<SocketAddr>,
    shared: Arc<ServerShared>,
) -> Result<(), PgWireError> {
    let timeout = shared.config.startup_timeout;
    let maybe_setup = tokio::time::timeout(
        timeout,
        negotiate_post_tls_startup(&mut tls_stream, peer_addr, shared),
    )
    .await
    .map_err(|_| PgWireError::protocol("08006", "startup and authentication timed out"))??;

    if let Some(mut setup) = maybe_setup {
        setup.session.run(&mut tls_stream).await
    } else {
        Ok(())
    }
}

async fn send_fatal_error<S: AsyncWrite + Unpin>(stream: &mut S, err: &PgWireError) {
    let mut buf = BytesMut::with_capacity(128);
    if write_error_response(&mut buf, err).is_ok() {
        let _ = stream.write_all(&buf).await;
        let _ = stream.flush().await;
    }
}

fn next_candidate_pid(counter: &AtomicI32) -> i32 {
    let raw = counter.fetch_add(1, Ordering::Relaxed);
    let masked = raw & 0x7FFF_FFFF;
    if masked == 0 { 1 } else { masked }
}

fn register_backend_pid(
    shared: &ServerShared,
    secret_key: i32,
    active_cancel: Arc<ActiveCancelSlot>,
) -> Result<i32, PgWireError> {
    let max_attempts = shared.config.max_connections.saturating_add(32);
    for _ in 0..max_attempts {
        let candidate = next_candidate_pid(&shared.next_pid);
        if let Entry::Vacant(slot) = shared.cancel_registry.entry(candidate) {
            slot.insert((secret_key, active_cancel));
            return Ok(candidate);
        }
    }
    Err(PgWireError::auth(
        "53300",
        "unable to allocate unique backend process identifier",
    ))
}

fn generate_secret_key() -> Result<i32, PgWireError> {
    let mut bytes = [0u8; 4];
    getrandom::fill(&mut bytes).map_err(|err| {
        PgWireError::auth(
            "XX000",
            format!("failed to generate CSPRNG cancel secret key: {err}"),
        )
    })?;
    Ok(i32::from_be_bytes(bytes))
}

async fn authenticate_and_prepare_session<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    user: String,
    database: String,
    params: Vec<(String, String)>,
    is_tls: bool,
    peer_addr: Option<SocketAddr>,
    shared: Arc<ServerShared>,
) -> Result<AuthenticatedSetup, PgWireError> {
    if let Err(err) = authenticate_client(stream, &user, &database, &shared).await {
        if !matches!(err, PgWireError::Io(_)) {
            send_fatal_error(stream, &err).await;
        }
        return Err(err);
    }

    let secret_key = generate_secret_key()?;
    let active_cancel = Arc::new(ActiveCancelSlot::new());
    let backend_pid = register_backend_pid(&shared, secret_key, Arc::clone(&active_cancel))?;
    let registry_guard = CancelRegistryGuard {
        registry: Arc::clone(&shared),
        backend_pid,
    };

    let session_info = SessionInfo {
        user,
        database,
        params,
        backend_pid,
        is_tls,
        peer_addr,
    };

    let mut startup_out = BytesMut::with_capacity(512);
    write_auth_ok(&mut startup_out);
    for (k, v) in shared.catalog.server_parameters(&session_info) {
        write_parameter_status(&mut startup_out, &k, &v)?;
    }
    write_backend_key_data(&mut startup_out, backend_pid, secret_key);
    write_ready_for_query(&mut startup_out, b'I');
    stream.write_all(&startup_out).await?;
    stream.flush().await?;

    let session = PgWireSession::new(
        session_info,
        Arc::clone(&shared.catalog),
        Arc::clone(&shared.executor),
        shared.config.max_message_bytes,
        active_cancel,
    )
    .with_limits(
        shared.config.max_prepared_statements,
        shared.config.max_portals,
    );
    Ok(AuthenticatedSetup {
        session,
        _registry_guard: registry_guard,
    })
}

async fn authenticate_client<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    user: &str,
    database: &str,
    shared: &ServerShared,
) -> Result<(), PgWireError> {
    let auth_max_msg = shared.config.max_message_bytes.min(MAX_AUTH_MESSAGE_BYTES);
    match shared.auth.auth_method(user, database) {
        AuthMethod::Trust => Ok(()),
        AuthMethod::CleartextPassword => {
            let mut out = BytesMut::with_capacity(16);
            write_auth_cleartext(&mut out);
            stream.write_all(&out).await?;
            stream.flush().await?;

            let Some(FrontendMessage::PasswordMessage(payload)) =
                read_frontend_message(stream, auth_max_msg).await?
            else {
                return Err(PgWireError::protocol(
                    "08P01",
                    "expected PasswordMessage for cleartext authentication",
                ));
            };
            let password = parse_password_cstring(&payload)?;
            if !shared.auth.verify_cleartext(user, database, password)? {
                return Err(PgWireError::auth("28P01", "password authentication failed"));
            }
            Ok(())
        }
        AuthMethod::ScramSha256 => {
            let mut out = BytesMut::with_capacity(64);
            write_auth_sasl(&mut out, &["SCRAM-SHA-256"])?;
            stream.write_all(&out).await?;
            stream.flush().await?;

            let Some(FrontendMessage::PasswordMessage(initial_payload)) =
                read_frontend_message(stream, auth_max_msg).await?
            else {
                return Err(PgWireError::protocol(
                    "08P01",
                    "expected SASLInitialResponse for SCRAM-SHA-256 authentication",
                ));
            };
            let (mechanism, maybe_client_first) = parse_sasl_initial_response(&initial_payload)?;
            if mechanism != "SCRAM-SHA-256" {
                return Err(PgWireError::auth(
                    "28P01",
                    format!("unsupported SASL mechanism `{mechanism}`"),
                ));
            }
            let client_first = maybe_client_first.ok_or_else(|| {
                PgWireError::auth("28P01", "missing SCRAM-SHA-256 client-first-message")
            })?;
            let (creds, user_exists) = match shared.auth.scram_credentials(user)? {
                Some(c) => (c, true),
                None => (mock_scram_credentials(user), false),
            };
            let mut scram = ScramSha256Server::new(creds)?;
            let server_first = scram.process_client_first(client_first)?;

            out.clear();
            write_auth_sasl_continue(&mut out, server_first.as_bytes())?;
            stream.write_all(&out).await?;
            stream.flush().await?;

            let Some(FrontendMessage::PasswordMessage(final_payload)) =
                read_frontend_message(stream, auth_max_msg).await?
            else {
                return Err(PgWireError::protocol(
                    "08P01",
                    "expected SASLResponse for SCRAM-SHA-256 authentication",
                ));
            };
            let server_final = scram.process_client_final(&final_payload)?;
            if !user_exists {
                return Err(PgWireError::auth("28P01", "password authentication failed"));
            }

            out.clear();
            write_auth_sasl_final(&mut out, server_final.as_bytes())?;
            stream.write_all(&out).await?;
            stream.flush().await?;
            Ok(())
        }
    }
}
