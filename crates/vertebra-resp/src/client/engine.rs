use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock};

static MULTI_CMD: LazyLock<[Vec<u8>; 1]> = LazyLock::new(|| [b"MULTI".to_vec()]);
static EXEC_CMD: LazyLock<[Vec<u8>; 1]> = LazyLock::new(|| [b"EXEC".to_vec()]);
static ASKING_CMD: LazyLock<[Vec<u8>; 1]> = LazyLock::new(|| [b"ASKING".to_vec()]);
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use bytes::{BufMut, Bytes};
use dashmap::DashMap;
use parking_lot::{Mutex as SyncMutex, RwLock as SyncRwLock};
use tokio::io::AsyncReadExt;
use tokio::sync::{Mutex, RwLock, Semaphore};

use super::commands::{
    build_scan_cmd, build_script_exec_cmd, build_set_cmd, classify_generic_command,
    extract_pipeline_results, parse_scan_reply,
};
use super::idle_watcher::{IdleTrackingWatcher, PooledConn};
use super::mux::{CacheEvictOnDrop, SharedResp3PubSubMux};
use super::{CheckedOutConnection, PipelineDecoder, PoolRoute, QueuedCommand, Resp2RedirectHandle};
use crate::cluster::{
    ClusterNodeEndpoint, ClusterTopology, command_may_invalidate_cache,
    validate_cluster_keys_same_slot,
};
use crate::codec::{RespValue, sha1_hex, try_decode_frame};
use crate::config::{RespConfig, RespTarget};
use crate::error::{RespError, RespErrorKind};
use crate::sentinel::{
    build_get_master_addr_cmd, parse_get_master_addr_reply, parse_sentinel_addr,
    verify_role_is_primary,
};
use crate::streams::{
    build_xack, build_xadd, build_xautoclaim, build_xdel, build_xgroup_create, build_xrange,
    build_xreadgroup, build_zadd, build_zrangebyscore, build_zrem,
};
use crate::tracking::TrackingCache;
use crate::transport::{RespConnection, is_capa_unsupported};
use crate::{hash_slot, parse_cluster_redirect};

pub(super) fn command_read_timeout(
    command_timeout: Duration,
    args: &[Vec<u8>],
) -> Option<Duration> {
    let Some(first) = args.first() else {
        return Some(command_timeout);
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
                        Some(command_timeout.saturating_add(Duration::from_millis(ms)))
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
            Some(command_timeout.saturating_add(Duration::from_secs_f64(secs)))
        };
    }
    Some(command_timeout)
}

pub(super) fn batch_read_timeout<S: AsRef<[Vec<u8>]>>(
    command_timeout: Duration,
    cmds: &[S],
) -> Option<Duration> {
    let mut total = Duration::ZERO;
    for cmd in cmds {
        let single = command_read_timeout(command_timeout, cmd.as_ref())?;
        total = total.saturating_add(single);
    }
    Some(total)
}

/// Core thread-safe async RESP engine shared across Valkey and Redis Sync/Async clients and pipelines.
pub struct RespEngine {
    pub config: Arc<RespConfig>,
    effective_cfg: SyncRwLock<Arc<RespConfig>>,
    pub(super) tracking_cache: Option<Arc<TrackingCache>>,
    pub(super) tracking_active: AtomicBool,
    resp2_redirects: Arc<SyncMutex<HashMap<String, Resp2RedirectHandle>>>,
    resp2_redirect_lock: Mutex<()>,
    resp2_redirect_gen: AtomicU64,
    pub(super) idle_watcher: IdleTrackingWatcher,
    pub(super) pools: DashMap<PoolRoute, Vec<PooledConn>>,
    pool_permits: Arc<Semaphore>,
    pubsub_mux: Arc<SharedResp3PubSubMux>,
    pub(super) topology: SyncRwLock<Arc<ClusterTopology>>,
    sentinel_primary: RwLock<Option<(String, u16)>>,
    closed: AtomicBool,
}

impl Drop for RespEngine {
    fn drop(&mut self) {
        self.abort_resp2_redirects();
        self.idle_watcher.shutdown();
        self.pubsub_mux.close_sync();
    }
}

impl RespEngine {
    /// Construct a new [`RespEngine`] from immutable validated configuration.
    #[must_use]
    pub fn new(config: Arc<RespConfig>) -> Arc<Self> {
        let tracking_cache = if config.client_tracking_enabled {
            Some(Arc::new(TrackingCache::new(
                config.client_tracking_capacity,
                config.client_tracking_ttl,
            )))
        } else {
            None
        };
        let pool_permits = Arc::new(Semaphore::new(config.pool_max_size.max(1)));
        let pubsub_mux = SharedResp3PubSubMux::new(tracking_cache.clone());
        let effective_cfg = SyncRwLock::new(Arc::clone(&config));
        Arc::new(Self {
            config,
            effective_cfg,
            tracking_cache,
            tracking_active: AtomicBool::new(false),
            resp2_redirects: Arc::new(SyncMutex::new(HashMap::new())),
            resp2_redirect_lock: Mutex::new(()),
            resp2_redirect_gen: AtomicU64::new(0),
            idle_watcher: IdleTrackingWatcher::new(),
            pools: DashMap::new(),
            pool_permits,
            pubsub_mux,
            topology: SyncRwLock::new(Arc::new(ClusterTopology::empty())),
            sentinel_primary: RwLock::new(None),
            closed: AtomicBool::new(false),
        })
    }

    /// Return the shared RESP3 Pub/Sub multiplexer owned by this engine.
    #[must_use]
    pub fn pubsub_mux(&self) -> &Arc<SharedResp3PubSubMux> {
        &self.pubsub_mux
    }

    /// Return the cached active configuration incorporating any runtime `reconnect(password=...)` override.
    #[must_use]
    pub fn effective_config(&self) -> Arc<RespConfig> {
        Arc::clone(&*self.effective_cfg.read())
    }

    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Return whether at least one idle pooled connection or shared mux socket is currently held open.
    #[must_use]
    pub fn has_active_connection(&self) -> bool {
        self.pubsub_mux.is_connected()
            || self
                .pools
                .iter()
                .any(|entry| entry.value().iter().any(PooledConn::is_alive))
    }

    /// Return whether RESP3 `CLIENT TRACKING` was enabled and negotiated on an active connection.
    #[must_use]
    pub fn is_caching_active(&self) -> bool {
        self.tracking_active.load(Ordering::Acquire)
            && self
                .tracking_cache
                .as_ref()
                .is_some_and(|cache| cache.active())
    }

    /// Close all pooled connections and the shared Pub/Sub mux asynchronously.
    pub async fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.pool_permits.close();
        self.tracking_active.store(false, Ordering::Release);
        self.abort_resp2_redirects();
        self.idle_watcher.shutdown();
        self.pubsub_mux.close().await;
        if let Some(ref cache) = self.tracking_cache {
            cache.invalidate_key(None);
        }
        self.pools.clear();
    }

    /// Close all pooled connections synchronously without blocking on Tokio locks.
    pub fn close_sync(&self) {
        self.closed.store(true, Ordering::Release);
        self.pool_permits.close();
        self.tracking_active.store(false, Ordering::Release);
        self.abort_resp2_redirects();
        self.idle_watcher.shutdown();
        self.pubsub_mux.close_sync();
        if let Some(ref cache) = self.tracking_cache {
            cache.invalidate_key(None);
        }
        self.pools.clear();
    }

    /// Eagerly establish at least one connection (or cluster topology) and return it to the pool.
    pub async fn connect(&self) -> Result<(), RespError> {
        self.ensure_open()?;
        if self.config.cluster_enabled {
            let _ = self.refresh_cluster_topology().await?;
            return Ok(());
        }
        if self.config.shared_pubsub_socket {
            return self.pubsub_mux.ensure_connected(self).await;
        }
        let conn = self.checkout_connection(&PoolRoute::Standalone).await?;
        self.return_connection(PoolRoute::Standalone, conn).await;
        Ok(())
    }

    /// Update dynamic credentials (e.g. rotated bearer/IAM token), drop pooled connections, and reconnect.
    pub async fn reconnect(&self, new_password: Option<String>) -> Result<(), RespError> {
        self.ensure_open()?;
        if let Some(pw) = new_password {
            let mut cfg = (*self.config).clone();
            cfg.password = Some(pw);
            *self.effective_cfg.write() = Arc::new(cfg);
        }
        self.tracking_active.store(false, Ordering::Release);
        self.abort_resp2_redirects();
        self.pubsub_mux.reset_connection().await;
        if let Some(ref cache) = self.tracking_cache {
            cache.invalidate_key(None);
        }
        self.pools.clear();
        {
            let mut primary = self.sentinel_primary.write().await;
            *primary = None;
        }
        self.connect().await
    }

    #[must_use]
    pub fn tracking_stats(&self) -> (u64, u64, u64, usize) {
        match &self.tracking_cache {
            Some(cache) => (
                cache.hits(),
                cache.misses(),
                cache.invalidations(),
                cache.len(),
            ),
            None => (0, 0, 0, 0),
        }
    }

    #[must_use]
    pub fn cached_keys(&self) -> Vec<String> {
        match &self.tracking_cache {
            Some(cache) => cache.cached_keys(),
            None => Vec::new(),
        }
    }

    #[must_use]
    pub fn drain_invalidations(&self) -> Vec<String> {
        match &self.tracking_cache {
            Some(cache) => cache.drain_invalidations(),
            None => Vec::new(),
        }
    }

    pub fn invalidate_keys(&self, keys: Option<&[Vec<u8>]>) -> usize {
        match &self.tracking_cache {
            Some(cache) => cache.invalidate_keys(keys),
            None => 0,
        }
    }

    #[must_use]
    pub fn slot_map(&self) -> HashMap<u16, (String, u16)> {
        self.topology.read().slot_map()
    }

    pub(super) fn ensure_open(&self) -> Result<(), RespError> {
        if self.is_closed() {
            Err(RespError::interface("RESP client is closed"))
        } else {
            Ok(())
        }
    }

    pub(super) async fn resolve_standalone_target(&self) -> Result<RespTarget, RespError> {
        if self.config.sentinel_service_name.is_some() {
            if let Some((host, port)) = self.sentinel_primary.read().await.clone() {
                return Ok(RespTarget::Tcp { host, port });
            }
            let (host, port) = self.discover_sentinel_primary().await?;
            return Ok(RespTarget::Tcp { host, port });
        }
        Ok(self.config.target.clone())
    }

    async fn discover_sentinel_primary(&self) -> Result<(String, u16), RespError> {
        let Some(ref master_name) = self.config.sentinel_service_name else {
            return Err(RespError::config("Sentinel service name is not configured"));
        };
        let mut last_err = RespError::operational(
            format!("No healthy Sentinel node returned primary for '{master_name}'"),
            true,
        );
        let sentinel_cfg = Arc::new(self.sentinel_handshake_config());
        let effective_cfg = self.effective_config();
        let sentinel_specs: Vec<String> = if !self.config.sentinel_nodes.is_empty() {
            self.config.sentinel_nodes.clone()
        } else {
            vec![format!("{}:{}", self.config.host, self.config.port)]
        };

        for spec in &sentinel_specs {
            let (shost, sport) = match parse_sentinel_addr(spec, 26379) {
                Ok(addr) => addr,
                Err(e) => {
                    last_err = e;
                    continue;
                }
            };
            let starget = RespTarget::Tcp {
                host: shost,
                port: sport,
            };
            let use_auth = sentinel_cfg.username.is_some() || sentinel_cfg.password.is_some();
            let mut sconn =
                match RespConnection::establish(&starget, &sentinel_cfg, false, use_auth, None)
                    .await
                {
                    Ok(c) => c,
                    Err(e) => {
                        last_err = e;
                        continue;
                    }
                };
            let query = build_get_master_addr_cmd(master_name);
            let reply = match sconn.execute_single(&query).await {
                Ok(r) => r,
                Err(e) => {
                    last_err = e;
                    continue;
                }
            };
            let (mhost, mport) = match parse_get_master_addr_reply(&reply) {
                Ok(pair) => pair,
                Err(e) => {
                    last_err = e;
                    continue;
                }
            };

            let candidate = RespTarget::Tcp {
                host: mhost.clone(),
                port: mport,
            };
            let mut pconn = match RespConnection::establish(
                &candidate,
                &effective_cfg,
                false,
                true,
                self.tracking_cache.clone(),
            )
            .await
            {
                Ok(c) => c,
                Err(e) => {
                    last_err = e;
                    continue;
                }
            };
            if self.config.verify_sentinel_role {
                let role_cmd = vec![b"ROLE".to_vec()];
                match pconn.execute_single(&role_cmd).await {
                    Ok(role_resp) => {
                        if let Err(e) = verify_role_is_primary(&role_resp) {
                            last_err = e;
                            continue;
                        }
                    }
                    Err(e) => {
                        last_err = e;
                        continue;
                    }
                }
            }

            if let Err(e) = self
                .maybe_enable_resp2_tracking(&candidate, &mut pconn, false, &effective_cfg)
                .await
            {
                last_err = e;
                continue;
            }
            if self.config.shared_pubsub_socket && !pconn.resp3_negotiated {
                last_err = RespError::operational(
                    "Server rejected HELLO 3; shared_pubsub_socket requires RESP3",
                    false,
                );
                continue;
            }
            if pconn.tracking_negotiated {
                self.tracking_active.store(true, Ordering::Release);
            }
            {
                let mut guard = self.sentinel_primary.write().await;
                *guard = Some((mhost.clone(), mport));
            }
            self.push_pooled_connection(PoolRoute::Standalone, pconn)
                .await;
            return Ok((mhost, mport));
        }

        Err(last_err)
    }

    fn sentinel_handshake_config(&self) -> RespConfig {
        let mut cfg = (*self.config).clone();
        cfg.db = 0;
        cfg.username = self.config.sentinel_username.clone();
        cfg.password = self.config.sentinel_password.clone();
        cfg.cluster_enabled = false;
        cfg.client_tracking_enabled = false;
        cfg.enable_gcp_memorystore_iam = false;
        cfg.gcp_auth = None;
        cfg.enable_capa_redirect = false;
        cfg.shared_pubsub_socket = false;
        cfg
    }

    pub(super) async fn pop_pooled_connection(&self, route: &PoolRoute) -> Option<RespConnection> {
        loop {
            let entry = self.pools.get_mut(route).and_then(|mut v| v.pop())?;
            if let Some(conn) = entry.reclaim() {
                return Some(conn);
            }
        }
    }

    async fn checkout_connection(
        &self,
        route: &PoolRoute,
    ) -> Result<CheckedOutConnection, RespError> {
        self.ensure_open()?;
        let permit = match tokio::time::timeout(
            self.config.connect_timeout,
            Arc::clone(&self.pool_permits).acquire_owned(),
        )
        .await
        {
            Ok(Ok(permit)) => permit,
            Ok(Err(_)) => return Err(RespError::interface("RESP client is closed")),
            Err(_) => {
                return Err(RespError::operational(
                    format!(
                        "Timed out waiting for RESP connection pool permit after {}ms (pool_max_size={})",
                        self.config.connect_timeout.as_millis(),
                        self.config.pool_max_size.max(1)
                    ),
                    true,
                ));
            }
        };
        self.ensure_open()?;
        if let Some(mut conn) = self.pop_pooled_connection(route).await
            && conn
                .resp2_redirect_alive
                .as_ref()
                .is_none_or(|a| a.load(Ordering::Acquire))
            && conn.try_drain_pushes_nonblocking().await.is_ok()
        {
            return Ok(CheckedOutConnection { conn, permit });
        }

        let effective_cfg = self.effective_config();
        let conn = match route {
            PoolRoute::Standalone => {
                let target = self.resolve_standalone_target().await?;
                if let Some(mut prewarmed) = self.pop_pooled_connection(route).await
                    && prewarmed
                        .resp2_redirect_alive
                        .as_ref()
                        .is_none_or(|a| a.load(Ordering::Acquire))
                    && prewarmed.try_drain_pushes_nonblocking().await.is_ok()
                {
                    return Ok(CheckedOutConnection {
                        conn: prewarmed,
                        permit,
                    });
                }
                let mut conn = RespConnection::establish(
                    &target,
                    &effective_cfg,
                    false,
                    true,
                    self.tracking_cache.clone(),
                )
                .await?;
                self.maybe_enable_resp2_tracking(&target, &mut conn, false, &effective_cfg)
                    .await?;
                conn
            }
            PoolRoute::Endpoint {
                host,
                port,
                is_replica,
            } => {
                let target = RespTarget::Tcp {
                    host: host.clone(),
                    port: *port,
                };
                let mut conn = RespConnection::establish(
                    &target,
                    &effective_cfg,
                    *is_replica,
                    true,
                    self.tracking_cache.clone(),
                )
                .await?;
                self.maybe_enable_resp2_tracking(&target, &mut conn, *is_replica, &effective_cfg)
                    .await?;
                conn
            }
        };
        if conn.tracking_negotiated {
            self.tracking_active.store(true, Ordering::Release);
        }
        Ok(CheckedOutConnection { conn, permit })
    }

    async fn return_connection(&self, route: PoolRoute, checked_out: CheckedOutConnection) {
        let CheckedOutConnection { conn, permit } = checked_out;
        self.push_pooled_connection(route, conn).await;
        drop(permit);
    }

    async fn push_pooled_connection(&self, route: PoolRoute, mut conn: RespConnection) {
        let is_resp3_tracked = conn.tracking_negotiated && conn.resp3_negotiated;
        if is_resp3_tracked
            && let Some(cache) = &self.tracking_cache
            && conn.drain_buffered_pushes(cache).is_err()
        {
            return;
        }
        if self.is_closed() {
            return;
        }
        let pooled = if is_resp3_tracked
            && let Some(cache) = &self.tracking_cache
            && let Ok(handle) = tokio::runtime::Handle::try_current()
        {
            let Some(watcher) = self.idle_watcher.park(conn, cache, &handle) else {
                return;
            };
            PooledConn::TrackingWatched(watcher)
        } else {
            PooledConn::Idle(conn)
        };
        let max_size = self.config.pool_max_size.max(1);
        let overflow = if self.is_closed() {
            Some(pooled)
        } else {
            let mut bucket = self.pools.entry(route).or_default();
            bucket.retain(PooledConn::is_alive);
            if bucket.len() < max_size {
                bucket.push(pooled);
                None
            } else {
                Some(pooled)
            }
        };
        drop(overflow);
    }

    fn abort_resp2_redirects(&self) {
        let handles: Vec<Resp2RedirectHandle> = {
            let mut guard = self.resp2_redirects.lock();
            guard.drain().map(|(_, v)| v).collect()
        };
        for entry in handles {
            entry.alive.store(false, Ordering::Release);
            entry.task.abort();
        }
    }

    pub(super) async fn maybe_enable_resp2_tracking(
        &self,
        target: &RespTarget,
        conn: &mut RespConnection,
        is_replica: bool,
        effective_cfg: &RespConfig,
    ) -> Result<(), RespError> {
        if !effective_cfg.client_tracking_enabled
            || is_replica
            || conn.resp3_negotiated
            || self.tracking_cache.is_none()
        {
            return Ok(());
        }
        let Some((redirect_client_id, alive)) = self
            .ensure_resp2_redirect_client_id(target, effective_cfg)
            .await?
        else {
            return Ok(());
        };
        if conn
            .enable_resp2_tracking_redirect(redirect_client_id, effective_cfg)
            .await?
        {
            conn.resp2_redirect_alive = Some(alive);
        }
        Ok(())
    }

    async fn ensure_resp2_redirect_client_id(
        &self,
        target: &RespTarget,
        effective_cfg: &RespConfig,
    ) -> Result<Option<(u64, Arc<AtomicBool>)>, RespError> {
        let Some(ref tracking_cache) = self.tracking_cache else {
            return Ok(None);
        };
        let target_key = resp_target_key(target);
        {
            let guard = self.resp2_redirects.lock();
            if let Some(existing) = guard.get(&target_key)
                && existing.alive.load(Ordering::Acquire)
            {
                return Ok(Some((existing.client_id, Arc::clone(&existing.alive))));
            }
        }

        let _init_guard = self.resp2_redirect_lock.lock().await;
        self.ensure_open()?;
        {
            let guard = self.resp2_redirects.lock();
            if let Some(existing) = guard.get(&target_key)
                && existing.alive.load(Ordering::Acquire)
            {
                return Ok(Some((existing.client_id, Arc::clone(&existing.alive))));
            }
        }

        let mut redirect_cfg = effective_cfg.clone();
        redirect_cfg.client_tracking_enabled = false;
        redirect_cfg.protocol_resp3 = false;
        redirect_cfg.enable_capa_redirect = false;
        redirect_cfg.shared_pubsub_socket = false;
        let mut redirect_conn =
            RespConnection::establish(target, &redirect_cfg, false, true, None).await?;

        let id_cmd = vec![b"CLIENT".to_vec(), b"ID".to_vec()];
        let id_reply = match redirect_conn.execute_single(&id_cmd).await {
            Ok(v) => v,
            Err(err) if is_capa_unsupported(&err) => return Ok(None),
            Err(err) => return Err(err),
        };
        let client_id = parse_client_id(&id_reply)?;

        let sub_cmd = vec![b"SUBSCRIBE".to_vec(), b"__redis__:invalidate".to_vec()];
        redirect_conn.execute_single(&sub_cmd).await?;

        let (mut reader, writer, mut read_buf) = redirect_conn.into_split();
        let cache = Arc::clone(tracking_cache);
        let redirects_map = Arc::clone(&self.resp2_redirects);
        let key_clone = target_key.clone();
        let alive = Arc::new(AtomicBool::new(true));
        let alive_task = Arc::clone(&alive);
        let generation = self.resp2_redirect_gen.fetch_add(1, Ordering::Relaxed) + 1;

        let task = tokio::spawn(async move {
            let _keep_writer = writer;
            let mut scratch = [0u8; 8192];
            'reader: loop {
                loop {
                    match try_decode_frame(&mut read_buf) {
                        Ok(Some(frame)) => {
                            if !cache.handle_resp2_invalidation_frame(&frame) {
                                let _ = cache.handle_push_frame(&frame);
                            }
                        }
                        Ok(None) => break,
                        Err(_) => break 'reader,
                    }
                }
                match reader.read(&mut scratch).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => read_buf.put_slice(&scratch[..n]),
                }
            }
            alive_task.store(false, Ordering::Release);
            cache.invalidate_key(None);
            let mut guard = redirects_map.lock();
            if guard
                .get(&key_clone)
                .is_some_and(|e| e.generation == generation)
            {
                guard.remove(&key_clone);
            }
        });

        let previous = {
            let mut guard = self.resp2_redirects.lock();
            if self.is_closed() {
                drop(guard);
                alive.store(false, Ordering::Release);
                task.abort();
                return Err(RespError::interface("RESP client is closed"));
            }
            guard.insert(
                target_key,
                Resp2RedirectHandle {
                    client_id,
                    generation,
                    alive: Arc::clone(&alive),
                    task,
                },
            )
        };
        if let Some(old) = previous {
            old.alive.store(false, Ordering::Release);
            old.task.abort();
        }
        Ok(Some((client_id, alive)))
    }

    /// Refresh and store cluster topology (`CLUSTER SHARDS` with `CLUSTER SLOTS` fallback).
    pub async fn refresh_cluster_topology(&self) -> Result<Arc<ClusterTopology>, RespError> {
        let mut candidates: Vec<ClusterNodeEndpoint> = Vec::new();
        {
            let existing = self.topology.read();
            candidates.extend(existing.primary_nodes());
        }
        for seed in &self.config.cluster_nodes {
            if let Ok((host, port)) = parse_sentinel_addr(seed, 6379) {
                candidates.push(ClusterNodeEndpoint { host, port });
            }
        }
        if candidates.is_empty() {
            candidates.push(ClusterNodeEndpoint {
                host: self.config.host.clone(),
                port: self.config.port,
            });
        }

        let mut seen = HashSet::new();
        let mut last_err = RespError::connection("Failed to discover Cluster topology");
        for ep in candidates {
            if !seen.insert(ep.addr_key()) {
                continue;
            }
            let route = PoolRoute::Endpoint {
                host: ep.host.clone(),
                port: ep.port,
                is_replica: false,
            };
            let mut conn = match self.checkout_connection(&route).await {
                Ok(c) => c,
                Err(e) => {
                    last_err = e;
                    continue;
                }
            };

            let shards_cmd = vec![b"CLUSTER".to_vec(), b"SHARDS".to_vec()];
            if let Ok(resp) = conn.execute_single(&shards_cmd).await
                && let Ok(topo) = ClusterTopology::from_cluster_shards(&resp, self.config.tls)
            {
                self.return_connection(route, conn).await;
                let shared = Arc::new(topo);
                let mut guard = self.topology.write();
                *guard = Arc::clone(&shared);
                return Ok(shared);
            }

            let slots_cmd = vec![b"CLUSTER".to_vec(), b"SLOTS".to_vec()];
            match conn.execute_single(&slots_cmd).await {
                Ok(resp) => match ClusterTopology::from_cluster_slots_with_fallback(
                    &resp,
                    Some(ep.host.as_str()),
                ) {
                    Ok(topo) => {
                        self.return_connection(route, conn).await;
                        let shared = Arc::new(topo);
                        let mut guard = self.topology.write();
                        *guard = Arc::clone(&shared);
                        return Ok(shared);
                    }
                    Err(e) => {
                        last_err = e;
                    }
                },
                Err(e) => {
                    last_err = e;
                }
            }
        }
        Err(last_err)
    }

    pub(super) async fn ensure_cluster_topology(&self) -> Result<Arc<ClusterTopology>, RespError> {
        {
            let topo = Arc::clone(&self.topology.read());
            if topo.shard_count() > 0 {
                return Ok(topo);
            }
        }
        match self.refresh_cluster_topology().await {
            Ok(t) => Ok(t),
            Err(e) => {
                let seed_opt = self.config.cluster_nodes.first().cloned().or_else(|| {
                    if !self.config.host.is_empty() {
                        Some(format!("{}:{}", self.config.host, self.config.port))
                    } else {
                        None
                    }
                });
                if let Some(seed) = seed_opt
                    && let Ok((host, port)) = parse_sentinel_addr(&seed, 6379)
                {
                    let fallback = Arc::new(ClusterTopology::initial_seed_fallback(host, port));
                    let mut guard = self.topology.write();
                    *guard = Arc::clone(&fallback);
                    return Ok(fallback);
                }
                Err(e)
            }
        }
    }

    /// Execute a single command handling standalone, Sentinel failover, and Cluster routing/retries.
    pub async fn execute_command_routed(
        &self,
        args: Vec<Vec<u8>>,
        keys: &[&[u8]],
        read_only: bool,
    ) -> Result<RespValue, RespError> {
        self.execute_command_routed_ref(&args, keys, read_only)
            .await
    }

    async fn execute_command_routed_ref(
        &self,
        args: &[Vec<u8>],
        keys: &[&[u8]],
        read_only: bool,
    ) -> Result<RespValue, RespError> {
        self.ensure_open()?;
        if !self.config.cluster_enabled {
            return self
                .execute_standalone_or_sentinel(args)
                .await
                .map(|(reply, _)| reply);
        }
        self.execute_cluster_single(args, keys, read_only)
            .await
            .map(|(reply, _)| reply)
    }

    async fn execute_cache_command(
        &self,
        args: &[Vec<u8>],
        key: &[u8],
        read_only: bool,
    ) -> Result<(RespValue, bool), RespError> {
        self.ensure_open()?;
        if self.config.cluster_enabled {
            return self.execute_cluster_single(args, &[key], read_only).await;
        }
        self.execute_standalone_or_sentinel(args).await
    }

    async fn execute_standalone_or_sentinel(
        &self,
        args: &[Vec<u8>],
    ) -> Result<(RespValue, bool), RespError> {
        if self.config.shared_pubsub_socket {
            return match self.pubsub_mux.execute_single(self, args).await {
                Ok(pair) => Ok(pair),
                Err(err)
                    if self.config.sentinel_service_name.is_some() && should_failover(&err) =>
                {
                    self.pubsub_mux.reset_connection().await;
                    self.abort_resp2_redirects();
                    {
                        let mut guard = self.sentinel_primary.write().await;
                        *guard = None;
                    }
                    self.pools.remove(&PoolRoute::Standalone);
                    self.discover_sentinel_primary().await?;
                    self.pubsub_mux.execute_single(self, args).await
                }
                Err(err) => Err(err),
            };
        }
        let mut conn = self.checkout_connection(&PoolRoute::Standalone).await?;
        match conn.execute_single(args).await {
            Ok(val) => {
                let tracked = conn.tracking_negotiated;
                self.return_connection(PoolRoute::Standalone, conn).await;
                Ok((val, tracked))
            }
            Err(err) if self.config.sentinel_service_name.is_some() && should_failover(&err) => {
                drop(conn);
                self.abort_resp2_redirects();
                {
                    let mut guard = self.sentinel_primary.write().await;
                    *guard = None;
                }
                self.pools.remove(&PoolRoute::Standalone);
                self.discover_sentinel_primary().await?;
                let mut retry_conn = self.checkout_connection(&PoolRoute::Standalone).await?;
                match retry_conn.execute_single(args).await {
                    Ok(val) => {
                        let tracked = retry_conn.tracking_negotiated;
                        self.return_connection(PoolRoute::Standalone, retry_conn)
                            .await;
                        Ok((val, tracked))
                    }
                    Err(retry_err) => {
                        if !is_connection_broken(&retry_err) {
                            self.return_connection(PoolRoute::Standalone, retry_conn)
                                .await;
                        }
                        Err(retry_err)
                    }
                }
            }
            Err(err) => {
                if !is_connection_broken(&err) {
                    self.return_connection(PoolRoute::Standalone, conn).await;
                } else if conn.tracking_negotiated
                    && conn.tracking_session.is_none()
                    && let Some(ref cache) = self.tracking_cache
                {
                    cache.invalidate_key(None);
                }
                Err(err)
            }
        }
    }

    async fn execute_cluster_single(
        &self,
        args: &[Vec<u8>],
        keys: &[&[u8]],
        read_only: bool,
    ) -> Result<(RespValue, bool), RespError> {
        let slot = validate_cluster_keys_same_slot(keys)?;
        let _ = self.ensure_cluster_topology().await?;

        let mut override_route: Option<(ClusterNodeEndpoint, bool, bool)> = None;
        let max_redirs = self.config.max_redirections;

        for attempt in 0..=max_redirs {
            let (ep, is_ask, is_replica) = if let Some((ov_ep, ask, ro)) = override_route.take() {
                (ov_ep, ask, ro)
            } else {
                let picked = {
                    let topo = self.topology.read();
                    match slot {
                        Some(s) => topo
                            .route_for_slot(s, read_only, self.config.read_from_replicas)
                            .or_else(|| topo.any_primary().map(|p| (p, false))),
                        None => topo.any_primary().map(|p| (p, false)),
                    }
                };
                match picked {
                    Some((node, ro)) => (node, false, ro),
                    None => {
                        let refreshed = self.refresh_cluster_topology().await?;
                        match slot
                            .and_then(|s| {
                                refreshed.route_for_slot(
                                    s,
                                    read_only,
                                    self.config.read_from_replicas,
                                )
                            })
                            .or_else(|| refreshed.any_primary().map(|p| (p, false)))
                        {
                            Some((node, ro)) => (node, false, ro),
                            None => {
                                return Err(RespError::operational(
                                    "Cluster topology has no available shard nodes",
                                    true,
                                ));
                            }
                        }
                    }
                }
            };

            let route = PoolRoute::Endpoint {
                host: ep.host.clone(),
                port: ep.port,
                is_replica,
            };
            let mut conn = match self.checkout_connection(&route).await {
                Ok(c) => c,
                Err(_) if attempt < max_redirs => {
                    let _ = self.refresh_cluster_topology().await;
                    continue;
                }
                Err(e) => return Err(e),
            };

            let exec_res = if is_ask {
                let batch: [&[Vec<u8>]; 2] = [ASKING_CMD.as_slice(), args];
                match conn.execute_batch(&batch).await {
                    Ok(replies) => {
                        let mut iter = replies.into_iter();
                        match (iter.next(), iter.next(), iter.next()) {
                            (Some(first), Some(second), None) => {
                                first.into_result()?;
                                second.into_result()
                            }
                            _ => Err(RespError::data("Unexpected ASK batch reply count")),
                        }
                    }
                    Err(e) => Err(e),
                }
            } else {
                conn.execute_single(args).await
            };

            match exec_res {
                Ok(val) => {
                    let tracked = conn.tracking_negotiated && !is_replica;
                    self.return_connection(route, conn).await;
                    return Ok((val, tracked));
                }
                Err(err) => {
                    if !is_connection_broken(&err) {
                        self.return_connection(route, conn).await;
                    } else {
                        if conn.tracking_negotiated
                            && conn.tracking_session.is_none()
                            && let Some(ref cache) = self.tracking_cache
                        {
                            cache.invalidate_key(None);
                        }
                        drop(conn);
                    }
                    if let Some((kind, redir_slot, redir_host, redir_port)) =
                        parse_cluster_redirect(&err.message)
                    {
                        if attempt >= max_redirs {
                            return Err(RespError::operational(
                                format!(
                                    "Cluster redirection limit ({max_redirs}) exceeded: {}",
                                    err.message
                                ),
                                true,
                            ));
                        }
                        if kind == "MOVED" {
                            {
                                let mut guard = self.topology.write();
                                Arc::make_mut(&mut *guard).update_moved_slot(
                                    redir_slot,
                                    &redir_host,
                                    redir_port,
                                );
                            }
                            override_route = Some((
                                ClusterNodeEndpoint {
                                    host: redir_host,
                                    port: redir_port,
                                },
                                false,
                                false,
                            ));
                            continue;
                        }
                        override_route = Some((
                            ClusterNodeEndpoint {
                                host: redir_host,
                                port: redir_port,
                            },
                            true,
                            false,
                        ));
                        continue;
                    }

                    if (matches!(
                        err.code.as_deref(),
                        Some("TRYAGAIN" | "CLUSTERDOWN" | "LOADING")
                    ) || is_connection_broken(&err))
                        && attempt < max_redirs
                    {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                        let _ = self.refresh_cluster_topology().await;
                        continue;
                    }
                    return Err(err);
                }
            }
        }

        Err(RespError::operational(
            "Cluster command exceeded maximum redirections",
            true,
        ))
    }

    async fn execute_on_specific_endpoint(
        &self,
        ep: &ClusterNodeEndpoint,
        args: Vec<Vec<u8>>,
    ) -> Result<RespValue, RespError> {
        let route = PoolRoute::Endpoint {
            host: ep.host.clone(),
            port: ep.port,
            is_replica: false,
        };
        let mut conn = self.checkout_connection(&route).await?;
        let res = conn.execute_single(&args).await;
        if res.is_ok() || !res.as_ref().is_err_and(is_connection_broken) {
            self.return_connection(route, conn).await;
        }
        res
    }

    #[cfg(feature = "pyo3")]
    pub(crate) fn evict_local_cache_key(&self, key: &[u8]) {
        if let Some(ref cache) = self.tracking_cache {
            cache.evict_local(key);
        }
    }

    fn invalidate_local_cache_keys(&self, keys: &[Vec<u8>]) {
        if let Some(ref cache) = self.tracking_cache {
            for k in keys {
                cache.evict_local(k.as_slice());
            }
        }
    }

    fn invalidate_pipeline_writes(&self, commands: &[QueuedCommand]) {
        let Some(cache) = &self.tracking_cache else {
            return;
        };
        for command in commands {
            if command.read_only || !command_may_invalidate_cache(&command.args) {
                continue;
            }
            if command.keys.is_empty()
                || (matches!(command.decoder, PipelineDecoder::GenericPy)
                    && !command
                        .args
                        .first()
                        .is_some_and(|op| op.eq_ignore_ascii_case(b"SET")))
            {
                cache.evict_local_all();
                return;
            }
            self.invalidate_local_cache_keys(&command.keys);
        }
    }

    pub(super) fn cache_for_key(&self, key: &[u8]) -> Option<&TrackingCache> {
        let cache = self.tracking_cache.as_deref()?;
        if self.config.cluster_enabled && self.config.read_from_replicas {
            return None;
        }
        let prefixes = &self.config.client_tracking_prefixes;
        if prefixes.iter().any(|prefix| !prefix.is_empty())
            && !prefixes
                .iter()
                .any(|prefix| !prefix.is_empty() && key.starts_with(prefix.as_bytes()))
        {
            return None;
        }
        Some(cache)
    }

    /// Fetch key honoring L1 client tracking cache if enabled.
    pub async fn get_bytes(&self, key: Vec<u8>) -> Result<Option<Bytes>, RespError> {
        self.ensure_open()?;
        let tracking = self
            .cache_for_key(&key)
            .map(|cache| (cache, cache.revision_for(&key)));
        if let Some((cache, _)) = tracking
            && let Some(hit) = cache.get(&key)
        {
            return Ok(Some(hit));
        }

        let cmd = [b"GET".to_vec(), key];
        let (resp, tracked) = self.execute_cache_command(&cmd, &cmd[1], true).await?;
        let out = match resp.into_result()? {
            RespValue::Null => None,
            val => val.into_bytes(),
        };
        if tracked && let (Some((cache, revision)), Some(val_bytes)) = (tracking, &out) {
            let [_, key] = cmd;
            let cached = if self.config.shared_pubsub_socket {
                Bytes::copy_from_slice(val_bytes)
            } else {
                val_bytes.clone()
            };
            cache.insert_if_current(revision, Bytes::from(key), cached, None);
        }
        Ok(out)
    }

    pub async fn mget_bytes(&self, keys: Vec<Vec<u8>>) -> Result<Vec<Option<Bytes>>, RespError> {
        self.ensure_open()?;
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut cmd = Vec::with_capacity(1 + keys.len());
        cmd.push(b"MGET".to_vec());
        cmd.extend(keys);
        let key_refs: Vec<&[u8]> = cmd[1..].iter().map(Vec::as_slice).collect();
        let resp = self
            .execute_command_routed_ref(&cmd, &key_refs, true)
            .await?;
        let items = match resp.into_result()? {
            RespValue::Array(arr) => arr,
            RespValue::Null => return Ok(vec![None; cmd.len() - 1]),
            other => {
                return Err(RespError::data(format!(
                    "Unexpected MGET response type: {other:?}"
                )));
            }
        };
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            let checked = item.into_result()?;
            if matches!(checked, RespValue::Null) {
                out.push(None);
            } else {
                out.push(checked.into_bytes());
            }
        }
        Ok(out)
    }

    pub async fn set_bytes(
        &self,
        key: Vec<u8>,
        value: Vec<u8>,
        px: Option<i64>,
        ex: Option<i64>,
        nx: bool,
        xx: bool,
    ) -> Result<bool, RespError> {
        let cmd = build_set_cmd(&key, &value, px, ex, nx, xx)?;
        let tracking = self
            .cache_for_key(&key)
            .map(|cache| (cache, cache.revision_for(&key)));
        let (resp, tracked) = match self.execute_cache_command(&cmd, &key, false).await {
            Ok(pair) => pair,
            Err(err) => {
                if let Some((cache, _)) = tracking {
                    cache.evict_local(&key);
                }
                return Err(err);
            }
        };
        let success = resp.as_bool_ok().unwrap_or(false);
        if let Some((cache, revision)) = tracking {
            if success && tracked {
                let ttl_override = px
                    .and_then(|ms| u64::try_from(ms).ok())
                    .map(Duration::from_millis)
                    .or_else(|| {
                        ex.and_then(|s| u64::try_from(s).ok())
                            .map(Duration::from_secs)
                    });
                cache.write_through(revision, Bytes::from(key), Bytes::from(value), ttl_override);
            } else {
                cache.evict_local(&key);
            }
        }
        Ok(success)
    }

    pub async fn multi_key_int_cmd(
        &self,
        op: &str,
        keys: Vec<Vec<u8>>,
        invalidate_cache: bool,
    ) -> Result<i64, RespError> {
        if keys.is_empty() {
            return Ok(0);
        }
        let mut cmd = Vec::with_capacity(1 + keys.len());
        cmd.push(op.as_bytes().to_vec());
        cmd.extend(keys.iter().cloned());
        let key_refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
        let read_only = op.eq_ignore_ascii_case("EXISTS");
        let res = self.execute_command_routed(cmd, &key_refs, read_only).await;
        if invalidate_cache {
            self.invalidate_local_cache_keys(&keys);
        }
        res?.as_i64()
            .ok_or_else(|| RespError::data(format!("Expected integer reply from {op}")))
    }

    pub async fn single_key_int_arg_cmd(
        &self,
        op: &str,
        key: Vec<u8>,
        arg: Option<i64>,
        read_only: bool,
    ) -> Result<i64, RespError> {
        let mut cmd = vec![op.as_bytes().to_vec(), key.clone()];
        if let Some(n) = arg {
            cmd.push(n.to_string().into_bytes());
        }
        let key_refs = [key.as_slice()];
        let res = self.execute_command_routed(cmd, &key_refs, read_only).await;
        if !read_only && let Some(cache) = &self.tracking_cache {
            cache.evict_local(&key);
        }
        res?.as_i64()
            .ok_or_else(|| RespError::data(format!("Expected integer reply from {op}")))
    }

    pub async fn ping(&self) -> Result<bool, RespError> {
        let cmd = vec![b"PING".to_vec()];
        let resp = self.execute_command_routed(cmd, &[], true).await?;
        match resp.unattributed() {
            RespValue::SimpleString(b) | RespValue::BulkString(b) => {
                Ok(b.eq_ignore_ascii_case(b"PONG") || b.eq_ignore_ascii_case(b"OK"))
            }
            _ => Ok(true),
        }
    }

    pub async fn flushdb(&self, asynchronous: bool) -> Result<bool, RespError> {
        self.ensure_open()?;
        let mut cmd = vec![b"FLUSHDB".to_vec()];
        if asynchronous {
            cmd.push(b"ASYNC".to_vec());
        }
        let res = if self.config.cluster_enabled {
            let topo = self.ensure_cluster_topology().await?;
            let mut evict_guard = CacheEvictOnDrop::new(self.tracking_cache.as_deref());
            let mut out = Ok(());
            for ep in topo.primary_nodes() {
                if let Err(err) = self.execute_on_specific_endpoint(&ep, cmd.clone()).await {
                    out = Err(err);
                    break;
                }
            }
            evict_guard.disarm();
            out
        } else {
            self.execute_command_routed(cmd, &[], false)
                .await
                .map(|_| ())
        };
        if let Some(ref cache) = self.tracking_cache {
            cache.evict_local_all();
        }
        res.map(|()| true)
    }

    pub async fn publish(&self, channel: &str, message: Vec<u8>) -> Result<i64, RespError> {
        let cmd = vec![b"PUBLISH".to_vec(), channel.as_bytes().to_vec(), message];
        let resp = self.execute_command_routed(cmd, &[], false).await?;
        resp.as_i64()
            .ok_or_else(|| RespError::data("Expected integer from PUBLISH"))
    }

    pub async fn spublish(&self, shard_channel: &str, message: Vec<u8>) -> Result<i64, RespError> {
        let ch_bytes = shard_channel.as_bytes().to_vec();
        let cmd = vec![b"SPUBLISH".to_vec(), ch_bytes.clone(), message];
        let key_refs = [ch_bytes.as_slice()];
        let resp = self.execute_command_routed(cmd, &key_refs, false).await?;
        resp.as_i64()
            .ok_or_else(|| RespError::data("Expected integer from SPUBLISH"))
    }

    pub async fn scan(
        &self,
        cursor: u64,
        match_pattern: Option<String>,
        count: Option<u64>,
    ) -> Result<(u64, Vec<Bytes>), RespError> {
        let cmd = build_scan_cmd(cursor, match_pattern.as_deref(), count);
        let resp = self.execute_command_routed(cmd, &[], false).await?;
        parse_scan_reply(resp)
    }

    pub async fn scan_unlink_prefix(&self, prefix: Vec<u8>, count: u64) -> Result<i64, RespError> {
        self.ensure_open()?;
        let mut pattern = prefix;
        pattern.push(b'*');
        let pattern_str = String::from_utf8_lossy(&pattern).into_owned();
        let mut collected: Vec<Vec<u8>> = Vec::new();

        if self.config.cluster_enabled {
            let topo = self.ensure_cluster_topology().await?;
            for ep in topo.primary_nodes() {
                let mut cursor = 0u64;
                loop {
                    let cmd = build_scan_cmd(cursor, Some(&pattern_str), Some(count));
                    let resp = self.execute_on_specific_endpoint(&ep, cmd).await?;
                    let (next_cursor, batch) = parse_scan_reply(resp)?;
                    collected.extend(batch.into_iter().map(|b| b.to_vec()));
                    cursor = next_cursor;
                    if cursor == 0 {
                        break;
                    }
                }
            }
        } else {
            let mut cursor = 0u64;
            loop {
                let (next_cursor, batch) = self
                    .scan(cursor, Some(pattern_str.clone()), Some(count))
                    .await?;
                collected.extend(batch.into_iter().map(|b| b.to_vec()));
                cursor = next_cursor;
                if cursor == 0 {
                    break;
                }
            }
        }

        if collected.is_empty() {
            return Ok(0);
        }

        let mut deleted = 0i64;
        if self.config.cluster_enabled {
            let mut by_slot: HashMap<u16, Vec<Vec<u8>>> = HashMap::new();
            for key in collected {
                let slot = hash_slot(&key);
                by_slot.entry(slot).or_default().push(key);
            }
            for (_slot, slot_keys) in by_slot {
                for chunk in slot_keys.chunks(128) {
                    deleted += self
                        .multi_key_int_cmd("UNLINK", chunk.to_vec(), true)
                        .await?;
                }
            }
        } else {
            for chunk in collected.chunks(128) {
                deleted += self
                    .multi_key_int_cmd("UNLINK", chunk.to_vec(), true)
                    .await?;
            }
        }
        Ok(deleted)
    }

    pub async fn script_load(&self, script: Vec<u8>) -> Result<String, RespError> {
        let cmd = vec![b"SCRIPT".to_vec(), b"LOAD".to_vec(), script];
        if self.config.cluster_enabled {
            let topo = self.ensure_cluster_topology().await?;
            let mut last_sha = String::new();
            for ep in topo.primary_nodes() {
                let resp = self.execute_on_specific_endpoint(&ep, cmd.clone()).await?;
                last_sha = resp
                    .as_str()
                    .map(std::borrow::Cow::into_owned)
                    .ok_or_else(|| RespError::data("SCRIPT LOAD returned non-string SHA1"))?;
            }
            if last_sha.is_empty() {
                let resp = self.execute_command_routed(cmd, &[], false).await?;
                last_sha = resp
                    .as_str()
                    .map(std::borrow::Cow::into_owned)
                    .ok_or_else(|| RespError::data("SCRIPT LOAD returned non-string SHA1"))?;
            }
            Ok(last_sha)
        } else {
            let resp = self.execute_command_routed(cmd, &[], false).await?;
            resp.as_str()
                .map(std::borrow::Cow::into_owned)
                .ok_or_else(|| RespError::data("SCRIPT LOAD returned non-string SHA1"))
        }
    }

    pub async fn eval_with_fallback(
        &self,
        script: Vec<u8>,
        keys: Vec<Vec<u8>>,
        args: Vec<Vec<u8>>,
    ) -> Result<RespValue, RespError> {
        let sha1 = sha1_hex(&script);
        self.evalsha_with_optional_fallback(sha1, keys, args, Some(script))
            .await
    }

    pub async fn evalsha_with_optional_fallback(
        &self,
        sha1: String,
        keys: Vec<Vec<u8>>,
        args: Vec<Vec<u8>>,
        fallback_script: Option<Vec<u8>>,
    ) -> Result<RespValue, RespError> {
        self.ensure_open()?;
        let key_refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
        if self.config.cluster_enabled {
            validate_cluster_keys_same_slot(&key_refs)?;
        }
        let sha_cmd = build_script_exec_cmd("EVALSHA", sha1.as_bytes(), &keys, &args);
        let reply = match self.execute_command_routed(sha_cmd, &key_refs, false).await {
            Ok(val) => Ok(val),
            Err(err) if err.is_noscript() => {
                if let Some(script_bytes) = fallback_script {
                    let eval_cmd = build_script_exec_cmd("EVAL", &script_bytes, &keys, &args);
                    self.execute_command_routed(eval_cmd, &key_refs, false)
                        .await
                } else {
                    return Err(err);
                }
            }
            Err(err) => Err(err),
        };
        // Lua scripts do not roll back writes on runtime error and can mutate undeclared keys.
        if let Some(cache) = &self.tracking_cache {
            cache.evict_local_all();
        }
        reply
    }

    /// Execute an arbitrary raw RESP command, classifying cluster key routing automatically.
    pub async fn execute_raw_command(&self, cmd: Vec<Vec<u8>>) -> Result<RespValue, RespError> {
        if cmd.is_empty() {
            return Err(RespError::programming(
                "execute_command requires a command name",
            ));
        }
        self.ensure_open()?;
        let (keys, read_only) = classify_generic_command(&cmd[0], &cmd);
        let key_refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
        let may_invalidate = !read_only && command_may_invalidate_cache(&cmd);
        let single_set = cmd[0].eq_ignore_ascii_case(b"SET");
        let reply = self.execute_command_routed(cmd, &key_refs, read_only).await;
        if may_invalidate && let Some(cache) = &self.tracking_cache {
            // Generic routing only identifies the first key. Unknown commands
            // can change additional keys, including through scripts.
            if single_set {
                self.invalidate_local_cache_keys(&keys);
            } else {
                cache.evict_local_all();
            }
        }
        reply
    }

    /// Execute a list of raw commands as a pipeline (`atomic = true` wraps in `MULTI`/`EXEC`).
    pub async fn execute_raw_pipeline(
        &self,
        commands: Vec<Vec<Vec<u8>>>,
        atomic: bool,
    ) -> Result<Vec<RespValue>, RespError> {
        let queued: Vec<QueuedCommand> = commands
            .into_iter()
            .filter(|c| !c.is_empty())
            .map(|args| {
                let (keys, read_only) = classify_generic_command(&args[0], &args);
                QueuedCommand {
                    args,
                    keys,
                    read_only,
                    decoder: PipelineDecoder::GenericPy,
                }
            })
            .collect();
        let paired = self.execute_pipeline_commands(queued, atomic).await?;
        Ok(paired.into_iter().map(|(_, v)| v).collect())
    }

    // --- Stream & Sorted Set High-Level Helpers ---

    pub async fn xgroup_create(
        &self,
        key: Vec<u8>,
        group: &str,
        id: &str,
        mkstream: bool,
        ignore_busy: bool,
    ) -> Result<bool, RespError> {
        let cmd = build_xgroup_create(&key, group, id, mkstream);
        let key_refs = [key.as_slice()];
        match self.execute_command_routed(cmd, &key_refs, false).await {
            Ok(resp) => Ok(resp.as_bool_ok().unwrap_or(true)),
            Err(err) if ignore_busy && err.message.contains("BUSYGROUP") => Ok(false),
            Err(err) => Err(err),
        }
    }

    pub async fn xadd(
        &self,
        key: Vec<u8>,
        fields: &[(Vec<u8>, Vec<u8>)],
        id: &str,
        maxlen: Option<u64>,
        approximate: bool,
        nomkstream: bool,
    ) -> Result<Bytes, RespError> {
        let cmd = build_xadd(&key, fields, id, maxlen, approximate, nomkstream)?;
        let key_refs = [key.as_slice()];
        let resp = self.execute_command_routed(cmd, &key_refs, false).await?;
        resp.into_bytes()
            .ok_or_else(|| RespError::data("XADD returned non-string entry id"))
    }

    pub async fn xreadgroup(
        &self,
        group: &str,
        consumer: &str,
        streams: &[(Vec<u8>, String)],
        count: Option<u64>,
        block_ms: Option<u64>,
        noack: bool,
    ) -> Result<RespValue, RespError> {
        let cmd = build_xreadgroup(group, consumer, streams, count, block_ms, noack)?;
        let key_refs: Vec<&[u8]> = streams.iter().map(|(k, _)| k.as_slice()).collect();
        self.execute_command_routed(cmd, &key_refs, false).await
    }

    pub async fn xack(&self, key: Vec<u8>, group: &str, ids: &[String]) -> Result<i64, RespError> {
        let cmd = build_xack(&key, group, ids)?;
        let key_refs = [key.as_slice()];
        let resp = self.execute_command_routed(cmd, &key_refs, false).await?;
        resp.as_i64()
            .ok_or_else(|| RespError::data("Expected integer from XACK"))
    }

    pub async fn xautoclaim(
        &self,
        key: Vec<u8>,
        group: &str,
        consumer: &str,
        min_idle_ms: u64,
        start_id: &str,
        count: Option<u64>,
        justid: bool,
    ) -> Result<RespValue, RespError> {
        let cmd = build_xautoclaim(&key, group, consumer, min_idle_ms, start_id, count, justid);
        let key_refs = [key.as_slice()];
        self.execute_command_routed(cmd, &key_refs, false).await
    }

    pub async fn xrange(
        &self,
        key: Vec<u8>,
        min: &str,
        max: &str,
        count: Option<u64>,
    ) -> Result<RespValue, RespError> {
        let cmd = build_xrange(&key, min, max, count);
        let key_refs = [key.as_slice()];
        self.execute_command_routed(cmd, &key_refs, true).await
    }

    pub async fn xdel(&self, key: Vec<u8>, ids: &[String]) -> Result<i64, RespError> {
        let cmd = build_xdel(&key, ids)?;
        let key_refs = [key.as_slice()];
        let resp = self.execute_command_routed(cmd, &key_refs, false).await?;
        resp.as_i64()
            .ok_or_else(|| RespError::data("Expected integer from XDEL"))
    }

    pub async fn zadd(
        &self,
        key: Vec<u8>,
        members: &[(Vec<u8>, f64)],
        nx: bool,
        xx: bool,
        gt: bool,
        lt: bool,
        ch: bool,
    ) -> Result<i64, RespError> {
        let cmd = build_zadd(&key, members, nx, xx, gt, lt, ch)?;
        let key_refs = [key.as_slice()];
        let resp = self.execute_command_routed(cmd, &key_refs, false).await?;
        resp.as_i64()
            .ok_or_else(|| RespError::data("Expected integer from ZADD"))
    }

    pub async fn zrangebyscore(
        &self,
        key: Vec<u8>,
        min: &str,
        max: &str,
        withscores: bool,
        offset: Option<u64>,
        count: Option<u64>,
    ) -> Result<RespValue, RespError> {
        let cmd = build_zrangebyscore(&key, min, max, withscores, offset, count);
        let key_refs = [key.as_slice()];
        self.execute_command_routed(cmd, &key_refs, true).await
    }

    pub async fn zrem(&self, key: Vec<u8>, members: &[Vec<u8>]) -> Result<i64, RespError> {
        if members.is_empty() {
            return Ok(0);
        }
        let cmd = build_zrem(&key, members);
        let key_refs = [key.as_slice()];
        let resp = self.execute_command_routed(cmd, &key_refs, false).await?;
        resp.as_i64()
            .ok_or_else(|| RespError::data("Expected integer from ZREM"))
    }

    /// Execute a pipeline batch honoring transactions (`MULTI`/`EXEC`) or Cluster per-node batching.
    pub async fn execute_pipeline_commands(
        &self,
        commands: Vec<QueuedCommand>,
        transaction: bool,
    ) -> Result<Vec<(PipelineDecoder, RespValue)>, RespError> {
        self.ensure_open()?;
        if commands.is_empty() {
            return Ok(Vec::new());
        }

        if self.config.cluster_enabled {
            let all_keys: Vec<&[u8]> = commands
                .iter()
                .flat_map(|c| c.keys.iter().map(Vec::as_slice))
                .collect();
            if transaction {
                validate_cluster_keys_same_slot(&all_keys)?;
                return self.execute_cluster_transactional_pipeline(commands).await;
            }
            return self.execute_cluster_pipeline(commands).await;
        }

        self.execute_standalone_pipeline(commands, transaction)
            .await
    }

    async fn execute_standalone_pipeline(
        &self,
        commands: Vec<QueuedCommand>,
        transaction: bool,
    ) -> Result<Vec<(PipelineDecoder, RespValue)>, RespError> {
        let mut wire_cmds: Vec<&[Vec<u8>]> =
            Vec::with_capacity(commands.len() + if transaction { 2 } else { 0 });
        if transaction {
            wire_cmds.push(MULTI_CMD.as_slice());
        }
        for c in &commands {
            wire_cmds.push(c.args.as_slice());
        }
        if transaction {
            wire_cmds.push(EXEC_CMD.as_slice());
        }

        let batch_res = match self.send_standalone_batch(&wire_cmds).await {
            Ok(r) => Ok(r),
            Err(err) if self.config.sentinel_service_name.is_some() && should_failover(&err) => {
                if self.config.shared_pubsub_socket {
                    self.pubsub_mux.reset_connection().await;
                }
                self.abort_resp2_redirects();
                {
                    let mut guard = self.sentinel_primary.write().await;
                    *guard = None;
                }
                self.pools.remove(&PoolRoute::Standalone);
                match self.discover_sentinel_primary().await {
                    Ok(_) => self.send_standalone_batch(&wire_cmds).await,
                    Err(discover_err) => Err(discover_err),
                }
            }
            Err(err) => Err(err),
        };

        self.invalidate_pipeline_writes(&commands);

        extract_pipeline_results(commands, batch_res?, transaction)
    }

    async fn send_standalone_batch(
        &self,
        wire_cmds: &[&[Vec<u8>]],
    ) -> Result<Vec<RespValue>, RespError> {
        if self.config.shared_pubsub_socket {
            return self.pubsub_mux.execute_batch(self, wire_cmds).await;
        }
        let mut conn = self.checkout_connection(&PoolRoute::Standalone).await?;
        let res = conn.execute_batch(wire_cmds).await;
        if res.is_ok() || !res.as_ref().is_err_and(is_connection_broken) {
            self.return_connection(PoolRoute::Standalone, conn).await;
        }
        res
    }

    async fn execute_cluster_transactional_pipeline(
        &self,
        commands: Vec<QueuedCommand>,
    ) -> Result<Vec<(PipelineDecoder, RespValue)>, RespError> {
        let topo = self.ensure_cluster_topology().await?;
        let first_slot = commands
            .iter()
            .find_map(|c| c.keys.first().map(|k| hash_slot(k)));
        let ep = first_slot
            .and_then(|s| topo.route_for_slot(s, false, false).map(|(e, _)| e))
            .or_else(|| topo.any_primary())
            .ok_or_else(|| RespError::operational("No cluster node available", true))?;

        let mut wire_cmds: Vec<&[Vec<u8>]> = Vec::with_capacity(commands.len() + 2);
        wire_cmds.push(MULTI_CMD.as_slice());
        for c in &commands {
            wire_cmds.push(c.args.as_slice());
        }
        wire_cmds.push(EXEC_CMD.as_slice());

        let route = PoolRoute::Endpoint {
            host: ep.host,
            port: ep.port,
            is_replica: false,
        };
        let mut conn = self.checkout_connection(&route).await?;
        let replies = conn.execute_batch(&wire_cmds).await;
        if replies.is_ok() || !replies.as_ref().is_err_and(is_connection_broken) {
            self.return_connection(route, conn).await;
        }
        self.invalidate_pipeline_writes(&commands);
        let raw_replies = replies?;
        extract_pipeline_results(commands, raw_replies, true)
    }

    async fn execute_cluster_pipeline(
        &self,
        commands: Vec<QueuedCommand>,
    ) -> Result<Vec<(PipelineDecoder, RespValue)>, RespError> {
        let topo = self.ensure_cluster_topology().await?;
        let mut slot_checks = Vec::with_capacity(commands.len());
        for c in &commands {
            let key_refs: Vec<&[u8]> = c.keys.iter().map(Vec::as_slice).collect();
            let slot = validate_cluster_keys_same_slot(&key_refs)?;
            slot_checks.push(slot);
        }

        let mut groups: HashMap<PoolRoute, Vec<usize>> = HashMap::new();
        for (idx, (cmd, slot)) in commands.iter().zip(slot_checks.iter()).enumerate() {
            let (ep, is_replica) = slot
                .and_then(|s| topo.route_for_slot(s, cmd.read_only, self.config.read_from_replicas))
                .or_else(|| topo.any_primary().map(|p| (p, false)))
                .ok_or_else(|| RespError::operational("No cluster shard found", true))?;
            let route = PoolRoute::Endpoint {
                host: ep.host,
                port: ep.port,
                is_replica,
            };
            groups.entry(route).or_default().push(idx);
        }

        let may_invalidate = commands
            .iter()
            .any(|cmd| !cmd.read_only && command_may_invalidate_cache(&cmd.args));
        let mut evict_guard = CacheEvictOnDrop::new(if may_invalidate {
            self.tracking_cache.as_deref()
        } else {
            None
        });
        let mut results: Vec<Option<(PipelineDecoder, RespValue)>> = vec![None; commands.len()];
        let run_res: Result<(), RespError> = async {
            for (route, indices) in groups {
                let wire_cmds: Vec<&[Vec<u8>]> = indices
                    .iter()
                    .map(|&i| commands[i].args.as_slice())
                    .collect();
                let batch_res = {
                    let mut conn = self.checkout_connection(&route).await?;
                    let r = conn.execute_batch(&wire_cmds).await;
                    if r.is_ok() || !r.as_ref().is_err_and(is_connection_broken) {
                        self.return_connection(route, conn).await;
                    }
                    r
                };

                match batch_res {
                    Ok(replies) if replies.len() == indices.len() => {
                        for (&cmd_idx, reply) in indices.iter().zip(replies) {
                            if matches!(
                                reply.unattributed(),
                                RespValue::SimpleError(m) | RespValue::BulkError(m)
                                    if parse_cluster_redirect(m).is_some()
                            ) {
                                let cmd = &commands[cmd_idx];
                                let key_refs: Vec<&[u8]> =
                                    cmd.keys.iter().map(Vec::as_slice).collect();
                                let (redirected, _) = self
                                    .execute_cluster_single(&cmd.args, &key_refs, cmd.read_only)
                                    .await?;
                                results[cmd_idx] = Some((cmd.decoder.clone(), redirected));
                            } else {
                                results[cmd_idx] = Some((commands[cmd_idx].decoder.clone(), reply));
                            }
                        }
                    }
                    Ok(_) => {
                        return Err(RespError::data("Cluster pipeline reply count mismatch"));
                    }
                    Err(_) => {
                        for &cmd_idx in &indices {
                            let cmd = &commands[cmd_idx];
                            let key_refs: Vec<&[u8]> = cmd.keys.iter().map(Vec::as_slice).collect();
                            let (reply, _) = self
                                .execute_cluster_single(&cmd.args, &key_refs, cmd.read_only)
                                .await?;
                            results[cmd_idx] = Some((cmd.decoder.clone(), reply));
                        }
                    }
                }
            }
            Ok(())
        }
        .await;

        evict_guard.disarm();
        self.invalidate_pipeline_writes(&commands);
        run_res?;

        let mut out = Vec::with_capacity(commands.len());
        for slot_res in results {
            out.push(slot_res.ok_or_else(|| RespError::data("Missing cluster pipeline reply"))?);
        }
        Ok(out)
    }
}

fn should_failover(err: &RespError) -> bool {
    is_connection_broken(err)
        || matches!(
            err.code.as_deref(),
            Some("READONLY" | "MASTERDOWN" | "CLUSTERDOWN" | "LOADING")
        )
}

fn is_connection_broken(err: &RespError) -> bool {
    err.kind == RespErrorKind::ConnectionFailure
}

fn resp_target_key(target: &RespTarget) -> String {
    match target {
        RespTarget::Tcp { host, port } => format!("tcp:{host}:{port}"),
        RespTarget::Unix { path } => format!("unix:{}", path.display()),
    }
}

fn parse_client_id(val: &RespValue) -> Result<u64, RespError> {
    match val.unattributed() {
        RespValue::Integer(id) if *id >= 0 => Ok(*id as u64),
        other => {
            if let Some(bytes) = other.as_bytes()
                && let Ok(s) = std::str::from_utf8(bytes)
                && let Ok(id) = s.trim().parse::<u64>()
            {
                return Ok(id);
            }
            Err(RespError::data(format!(
                "Unexpected CLIENT ID reply: {other:?}"
            )))
        }
    }
}
