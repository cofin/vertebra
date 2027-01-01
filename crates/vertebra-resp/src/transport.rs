//! Asynchronous TCP, Rustls TLS/mTLS, and Unix socket RESP2/RESP3 transport.

use std::future::poll_fn;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::{BufMut, BytesMut};
use rustls::pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;
#[cfg(unix)]
use tokio::net::UnixStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;

use crate::codec::{
    RespValue, build_auth, build_client_capa_redirect, build_hello_3, encode_owned_command,
    try_decode_frame,
};
use crate::config::{RespConfig, RespTarget};
use crate::error::RespError;
use crate::tracking::{
    TrackingCache, TrackingSession, build_client_tracking_cmd, build_client_tracking_redirect_cmd,
};

/// Unified async stream supporting plain TCP, Rustls TLS/mTLS TCP, and Unix domain sockets.
pub enum RespStream {
    Tcp(TcpStream),
    TlsTcp(Box<TlsStream<TcpStream>>),
    #[cfg(unix)]
    Unix(UnixStream),
}

impl AsyncRead for RespStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(s) => Pin::new(s).poll_read(cx, buf),
            Self::TlsTcp(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
            #[cfg(unix)]
            Self::Unix(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for RespStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Tcp(s) => Pin::new(s).poll_write(cx, data),
            Self::TlsTcp(s) => Pin::new(s.as_mut()).poll_write(cx, data),
            #[cfg(unix)]
            Self::Unix(s) => Pin::new(s).poll_write(cx, data),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(s) => Pin::new(s).poll_flush(cx),
            Self::TlsTcp(s) => Pin::new(s.as_mut()).poll_flush(cx),
            #[cfg(unix)]
            Self::Unix(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(s) => Pin::new(s).poll_shutdown(cx),
            Self::TlsTcp(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
            #[cfg(unix)]
            Self::Unix(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

/// Connect a [`RespStream`] to `target` respecting TLS/mTLS and connect timeout.
pub async fn connect_target(
    target: &RespTarget,
    config: &RespConfig,
) -> Result<RespStream, RespError> {
    let dial_fut = async move {
        match target {
            RespTarget::Unix { path } => {
                #[cfg(unix)]
                {
                    let stream = UnixStream::connect(path).await.map_err(|e| {
                        RespError::connection(format!(
                            "Failed to connect Unix socket {}: {e}",
                            path.display()
                        ))
                    })?;
                    Ok(RespStream::Unix(stream))
                }
                #[cfg(not(unix))]
                {
                    let _ = path;
                    Err(RespError::not_supported(
                        "unix:// sockets are not supported on this platform",
                    ))
                }
            }
            RespTarget::Tcp { host, port } => {
                let tcp = TcpStream::connect((host.as_str(), *port))
                    .await
                    .map_err(|e| {
                        RespError::connection(format!(
                            "Failed to connect to RESP server {host}:{port}: {e}"
                        ))
                    })?;
                let _ = tcp.set_nodelay(true);
                if let Some(ref tls_cfg) = config.tls_config {
                    let sni_host = config.tls_server_name.as_deref().unwrap_or(host.as_str());
                    let server_name = ServerName::try_from(sni_host.to_string()).map_err(|e| {
                        RespError::config(format!("Invalid TLS SNI hostname '{sni_host}': {e}"))
                    })?;
                    let connector = TlsConnector::from(Arc::clone(tls_cfg));
                    let tls_stream = connector.connect(server_name, tcp).await.map_err(|e| {
                        RespError::connection(format!(
                            "RESP TLS handshake failed for {host}:{port}: {e}"
                        ))
                    })?;
                    Ok(RespStream::TlsTcp(Box::new(tls_stream)))
                } else {
                    Ok(RespStream::Tcp(tcp))
                }
            }
        }
    };

    tokio::time::timeout(config.connect_timeout, dial_fut)
        .await
        .map_err(|_| {
            RespError::connection(format!(
                "Timed out connecting to RESP server after {} ms",
                config.connect_timeout.as_millis()
            ))
        })?
}

/// Active framed RESP2/RESP3 connection owning buffers and handshake state.
pub struct RespConnection {
    pub stream: RespStream,
    read_buf: BytesMut,
    write_buf: BytesMut,
    pub resp3_negotiated: bool,
    pub capa_redirect_supported: bool,
    pub tracking_negotiated: bool,
    pub(crate) tracking_session: Option<TrackingSession>,
    pub is_readonly_replica: bool,
    command_timeout: Duration,
    tracking_cache: Option<Arc<TrackingCache>>,
    in_handshake: bool,
    pub(crate) resp2_redirect_alive: Option<Arc<AtomicBool>>,
}

const MAX_RETAINED_WRITE_BUF_CAPACITY: usize = 64 * 1024;

impl RespConnection {
    /// Wrap a freshly connected stream and perform `HELLO 3` / `CLIENT CAPA redirect` handshake.
    pub async fn establish(
        target: &RespTarget,
        config: &RespConfig,
        is_replica: bool,
        use_auth: bool,
        tracking_cache: Option<Arc<TrackingCache>>,
    ) -> Result<Self, RespError> {
        let stream = connect_target(target, config).await?;
        let mut conn = Self {
            stream,
            read_buf: BytesMut::with_capacity(8192),
            write_buf: BytesMut::with_capacity(4096),
            resp3_negotiated: false,
            capa_redirect_supported: false,
            tracking_negotiated: false,
            tracking_session: None,
            is_readonly_replica: false,
            command_timeout: config.command_timeout,
            tracking_cache,
            in_handshake: false,
            resp2_redirect_alive: None,
        };
        if use_auth {
            conn.in_handshake = true;
            let res = conn.handshake(config, is_replica).await;
            conn.in_handshake = false;
            res?;
        }
        Ok(conn)
    }

    async fn handshake(&mut self, config: &RespConfig, is_replica: bool) -> Result<(), RespError> {
        let (user, mut pass, token_gen) = config.resolve_auth(None).await?;

        if config.protocol_resp3 {
            let hello = build_hello_3(
                user.as_deref(),
                pass.as_deref(),
                config.client_name.as_deref(),
            );
            match self.execute_single(&hello).await {
                Ok(_) => {
                    self.resp3_negotiated = true;
                }
                Err(err) if err.is_auth_error() => {
                    if config.enable_gcp_memorystore_iam && token_gen.is_some() {
                        let (retry_user, retry_pass, _retry_gen) =
                            config.resolve_auth(token_gen).await?;
                        pass = retry_pass;
                        let hello_retry = build_hello_3(
                            retry_user.as_deref(),
                            pass.as_deref(),
                            config.client_name.as_deref(),
                        );
                        self.execute_single(&hello_retry).await?;
                        self.resp3_negotiated = true;
                    } else {
                        return Err(err);
                    }
                }
                Err(err) if is_hello_unsupported(&err) => {
                    self.resp3_negotiated = false;
                    self.fallback_resp2_auth(config, user.as_deref(), pass.as_deref(), token_gen)
                        .await?;
                }
                Err(err) => return Err(err),
            }
        } else {
            self.fallback_resp2_auth(config, user.as_deref(), pass.as_deref(), token_gen)
                .await?;
        }

        if config.db > 0 && !config.cluster_enabled {
            let select_cmd = vec![b"SELECT".to_vec(), config.db.to_string().into_bytes()];
            self.execute_single(&select_cmd).await?;
        }

        if config.enable_capa_redirect {
            let capa_cmd = build_client_capa_redirect();
            match self.execute_single(&capa_cmd).await {
                Ok(_) => {
                    self.capa_redirect_supported = true;
                }
                Err(err) if is_capa_unsupported(&err) => {
                    self.capa_redirect_supported = false;
                }
                Err(err) => return Err(err),
            }
        }

        if is_replica {
            let ro = vec![b"READONLY".to_vec()];
            self.execute_single(&ro).await?;
            self.is_readonly_replica = true;
        }

        if config.client_tracking_enabled
            && !is_replica
            && self.resp3_negotiated
            && self.tracking_cache.is_some()
        {
            let track_cmd = build_client_tracking_cmd(&config.client_tracking_prefixes, true);
            match self.execute_single(&track_cmd).await {
                Ok(_) => {
                    self.tracking_negotiated = true;
                    self.tracking_session =
                        self.tracking_cache.as_ref().map(TrackingCache::session);
                }
                Err(err) if is_capa_unsupported(&err) => {
                    self.tracking_negotiated = false;
                }
                Err(err) => return Err(err),
            }
        }

        Ok(())
    }

    /// Enable RESP2 `CLIENT TRACKING ON REDIRECT <client_id>` on this connection.
    ///
    /// Returns `Ok(true)` when tracking is enabled or `Ok(false)` when unsupported by the server.
    pub async fn enable_resp2_tracking_redirect(
        &mut self,
        client_id: u64,
        config: &RespConfig,
    ) -> Result<bool, RespError> {
        struct HandshakeGuard<'a>(&'a mut RespConnection);
        impl Drop for HandshakeGuard<'_> {
            fn drop(&mut self) {
                self.0.in_handshake = false;
            }
        }
        let track_cmd =
            build_client_tracking_redirect_cmd(client_id, &config.client_tracking_prefixes, true);
        self.in_handshake = true;
        let res = {
            let guard = HandshakeGuard(self);
            guard.0.execute_single(&track_cmd).await
        };
        match res {
            Ok(_) => {
                self.tracking_negotiated = true;
                self.tracking_session = self.tracking_cache.as_ref().map(TrackingCache::session);
                Ok(true)
            }
            Err(err) if is_capa_unsupported(&err) => {
                self.tracking_negotiated = false;
                Ok(false)
            }
            Err(err) => Err(err),
        }
    }

    async fn fallback_resp2_auth(
        &mut self,
        config: &RespConfig,
        user: Option<&str>,
        pass: Option<&str>,
        token_gen: Option<u64>,
    ) -> Result<(), RespError> {
        if let Some(p) = pass {
            let auth_cmd = build_auth(user, p);
            match self.execute_single(&auth_cmd).await {
                Ok(_) => {}
                Err(err)
                    if err.is_auth_error()
                        && config.enable_gcp_memorystore_iam
                        && token_gen.is_some() =>
                {
                    let (u2, p2, _) = config.resolve_auth(token_gen).await?;
                    if let Some(ref p2_str) = p2 {
                        let retry_cmd = build_auth(u2.as_deref(), p2_str);
                        self.execute_single(&retry_cmd).await?;
                    }
                }
                Err(err) => return Err(err),
            }
        }
        if let Some(ref name) = config.client_name
            && !name.is_empty()
        {
            let cmd = vec![
                b"CLIENT".to_vec(),
                b"SETNAME".to_vec(),
                name.as_bytes().to_vec(),
            ];
            let _ = self.execute_single(&cmd).await;
        }
        Ok(())
    }

    fn reset_write_buf(&mut self) {
        self.write_buf.clear();
        if self.write_buf.capacity() > MAX_RETAINED_WRITE_BUF_CAPACITY {
            self.write_buf = BytesMut::with_capacity(4096);
        }
    }

    async fn flush_write_buf(&mut self, timeout_label: &str) -> Result<(), RespError> {
        let write_timeout = self.command_timeout;
        let write_res = tokio::time::timeout(write_timeout, async {
            self.stream.write_all(&self.write_buf).await?;
            self.stream.flush().await
        })
        .await;
        self.reset_write_buf();
        match write_res {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(RespError::from(e)),
            Err(_) => Err(RespError::connection(format!(
                "{timeout_label} timed out after {} ms",
                write_timeout.as_millis()
            ))),
        }
    }

    /// Execute one command and return the validated [`RespValue`] reply.
    pub async fn execute_single(&mut self, args: &[Vec<u8>]) -> Result<RespValue, RespError> {
        self.write_buf.clear();
        encode_owned_command(&mut self.write_buf, args);
        self.flush_write_buf("RESP write").await?;

        let read_timeout = self.effective_read_timeout(args);
        let reply = self.read_reply_with_timeout(read_timeout).await?;
        reply.into_result()
    }

    /// Execute a pipeline batch in one network write and read `cmds.len()` replies.
    pub async fn execute_batch<S: AsRef<[Vec<u8>]> + Sync>(
        &mut self,
        cmds: &[S],
    ) -> Result<Vec<RespValue>, RespError> {
        if cmds.is_empty() {
            return Ok(Vec::new());
        }
        self.write_buf.clear();
        for cmd in cmds {
            encode_owned_command(&mut self.write_buf, cmd.as_ref());
        }
        self.flush_write_buf("RESP batch write").await?;

        let mut replies = Vec::with_capacity(cmds.len());
        for cmd in cmds {
            let read_timeout = self.effective_read_timeout(cmd.as_ref());
            replies.push(self.read_reply_with_timeout(read_timeout).await?);
        }
        Ok(replies)
    }

    fn effective_read_timeout(&self, args: &[Vec<u8>]) -> Option<Duration> {
        let Some(first) = args.first() else {
            return Some(self.command_timeout);
        };
        if first.eq_ignore_ascii_case(b"XREADGROUP") || first.eq_ignore_ascii_case(b"XREAD") {
            let mut idx = if first.eq_ignore_ascii_case(b"XREADGROUP")
                && args
                    .get(1)
                    .is_some_and(|v| v.eq_ignore_ascii_case(b"GROUP"))
            {
                4
            } else {
                1
            };
            while idx < args.len() {
                let tok = &args[idx];
                if tok.eq_ignore_ascii_case(b"STREAMS") {
                    break;
                }
                if tok.eq_ignore_ascii_case(b"COUNT") {
                    idx += 2;
                    continue;
                }
                if tok.eq_ignore_ascii_case(b"BLOCK") {
                    if let Some(raw_ms) = args.get(idx + 1)
                        && let Ok(s) = std::str::from_utf8(raw_ms)
                        && let Ok(ms) = s.parse::<u64>()
                    {
                        return if ms == 0 {
                            None
                        } else {
                            Some(
                                self.command_timeout
                                    .saturating_add(Duration::from_millis(ms)),
                            )
                        };
                    }
                    break;
                }
                idx += 1;
            }
        } else if (first.eq_ignore_ascii_case(b"BLPOP")
            || first.eq_ignore_ascii_case(b"BRPOP")
            || first.eq_ignore_ascii_case(b"BRPOPLPUSH")
            || first.eq_ignore_ascii_case(b"BLMOVE")
            || first.eq_ignore_ascii_case(b"BZPOPMIN")
            || first.eq_ignore_ascii_case(b"BZPOPMAX"))
            && args.len() >= 3
            && let Some(raw_secs) = args.last()
            && let Ok(s) = std::str::from_utf8(raw_secs)
            && let Ok(secs) = s.parse::<f64>()
            && secs.is_finite()
            && secs >= 0.0
        {
            return if secs == 0.0 {
                None
            } else {
                Some(
                    self.command_timeout
                        .saturating_add(Duration::from_secs_f64(secs)),
                )
            };
        }
        Some(self.command_timeout)
    }

    /// Non-blocking drain of any already-arrived RESP3 push frames (such as `>invalidate`).
    pub async fn try_drain_pushes_nonblocking(&mut self) -> Result<(), RespError> {
        loop {
            while let Some(frame) = try_decode_frame(&mut self.read_buf)? {
                if let Some(ref cache) = self.tracking_cache {
                    let _ = cache.handle_push_frame(&frame);
                }
            }
            ensure_read_spare(&mut self.read_buf);
            let maybe_n = match &mut self.stream {
                RespStream::Tcp(s) => match s.try_read_buf(&mut self.read_buf) {
                    Ok(n) => Some(Ok(n)),
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => None,
                    Err(e) => Some(Err(e)),
                },
                #[cfg(unix)]
                RespStream::Unix(s) => match s.try_read_buf(&mut self.read_buf) {
                    Ok(n) => Some(Ok(n)),
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => None,
                    Err(e) => Some(Err(e)),
                },
                RespStream::TlsTcp(s) => {
                    poll_fn(
                        |cx| match poll_read_buf(s.as_mut(), cx, &mut self.read_buf) {
                            Poll::Ready(res) => Poll::Ready(Some(res)),
                            Poll::Pending => Poll::Ready(None),
                        },
                    )
                    .await
                }
            };
            match maybe_n {
                Some(Ok(0)) => {
                    return Err(RespError::connection(
                        "RESP connection closed by peer while draining push frames",
                    ));
                }
                Some(Ok(_)) => {}
                Some(Err(e)) => return Err(RespError::from(e)),
                None => break,
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn buffered_bytes(&self) -> usize {
        self.read_buf.len()
    }

    /// Apply pushes coalesced with the final reply before publishing its cache entry.
    pub(crate) fn drain_buffered_pushes(&mut self, cache: &TrackingCache) -> Result<(), RespError> {
        while let Some(frame) = try_decode_frame(&mut self.read_buf)? {
            let _ = cache.handle_push_frame(&frame);
        }
        Ok(())
    }

    /// Poll incoming bytes on an idle RESP3 tracking connection into the reusable read buffer
    /// until the socket returns `Poll::Pending` (registering `cx`'s waker) or fails/closes.
    pub(crate) fn poll_tracking_pushes(
        &mut self,
        cx: &mut Context<'_>,
        cache: &TrackingCache,
    ) -> Poll<RespError> {
        const MAX_READS_PER_POLL: usize = 32;
        if let Err(err) = self.drain_buffered_pushes(cache) {
            return Poll::Ready(err);
        }
        for _ in 0..MAX_READS_PER_POLL {
            match poll_read_buf(&mut self.stream, cx, &mut self.read_buf) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(RespError::connection(
                        "RESP tracked connection closed by peer",
                    ));
                }
                Poll::Ready(Ok(_)) => {
                    if let Err(err) = self.drain_buffered_pushes(cache) {
                        return Poll::Ready(err);
                    }
                }
                Poll::Ready(Err(err)) => return Poll::Ready(RespError::from(err)),
            }
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    }

    /// Read the next non-invalidation RESP3 reply frame with an optional deadline (`None` = un-timed).
    pub async fn read_reply_with_timeout(
        &mut self,
        timeout: Option<Duration>,
    ) -> Result<RespValue, RespError> {
        match timeout {
            Some(dur) => tokio::time::timeout(dur, self.read_reply_inner())
                .await
                .map_err(|_| {
                    RespError::connection(format!(
                        "Timed out waiting for RESP response after {} ms",
                        dur.as_millis()
                    ))
                })?,
            None => self.read_reply_inner().await,
        }
    }

    async fn read_reply_inner(&mut self) -> Result<RespValue, RespError> {
        let mut scratch = [0u8; 8192];
        loop {
            while let Some(frame) = try_decode_frame(&mut self.read_buf)? {
                if let Some(ref cache) = self.tracking_cache {
                    let handled = if self.in_handshake {
                        cache.handle_push_frame_silent(&frame)
                    } else {
                        cache.handle_push_frame(&frame)
                    };
                    if handled {
                        continue;
                    }
                }
                return Ok(frame);
            }
            let n = self.stream.read(&mut scratch).await?;
            if n == 0 {
                return Err(RespError::connection(
                    "Unexpected EOF reading response from RESP server",
                ));
            }
            self.read_buf.put_slice(&scratch[..n]);
        }
    }

    /// Split the underlying transport preserving any already-buffered incoming bytes.
    pub fn into_split(
        self,
    ) -> (
        tokio::io::ReadHalf<RespStream>,
        tokio::io::WriteHalf<RespStream>,
        BytesMut,
    ) {
        let (reader, writer) = tokio::io::split(self.stream);
        (reader, writer, self.read_buf)
    }
}

fn ensure_read_spare(buf: &mut BytesMut) {
    if buf.capacity() - buf.len() < 1024 {
        buf.reserve(4096);
    }
}

fn poll_read_buf<R: AsyncRead + Unpin>(
    reader: &mut R,
    cx: &mut Context<'_>,
    buf: &mut BytesMut,
) -> Poll<std::io::Result<usize>> {
    ensure_read_spare(buf);
    std::pin::pin!(reader.read_buf(buf)).poll(cx)
}

fn is_hello_unsupported(err: &RespError) -> bool {
    let lower = err.message.to_ascii_lowercase();
    lower.contains("unknown command")
        || lower.contains("unknown subcommand")
        || lower.contains("noproto")
}

pub(crate) fn is_capa_unsupported(err: &RespError) -> bool {
    let lower = err.message.to_ascii_lowercase();
    lower.contains("unknown subcommand")
        || lower.contains("unknown command")
        || lower.contains("syntax")
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;
    use tokio::sync::Notify;

    #[tokio::test]
    async fn enable_resp2_tracking_redirect_resets_in_handshake_on_cancel() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let saw_cmd = Arc::new(Notify::new());
        let saw_cmd_srv = Arc::clone(&saw_cmd);
        let release = Arc::new(Notify::new());
        let release_srv = Arc::clone(&release);
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 256];
            let n = socket.read(&mut buf).await.unwrap();
            assert!(n > 0);
            saw_cmd_srv.notify_one();
            release_srv.notified().await;
        });

        let config = RespConfig::from_url_str(&format!("valkey://127.0.0.1:{port}/0")).unwrap();
        let target = RespTarget::Tcp {
            host: "127.0.0.1".to_string(),
            port,
        };
        let mut conn = RespConnection::establish(&target, &config, false, false, None)
            .await
            .unwrap();
        {
            let mut fut = Box::pin(conn.enable_resp2_tracking_redirect(7, &config));
            tokio::select! {
                res = &mut fut => panic!("unexpected completion: {res:?}"),
                () = saw_cmd.notified() => {}
            }
            drop(fut);
        }
        assert!(!conn.in_handshake);
        release.notify_one();
        let _ = server.await;
    }
}
