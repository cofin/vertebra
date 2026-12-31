//! Ring factory for multi-process workers with shared-memory ring pairs.
//!
//! Creates SPSC ring pairs before spawning Python worker processes.
//! Each worker inherits the ring FDs and reconstructs its transport from environment variables.

use std::process::Child;
#[cfg(any(unix, windows, test))]
use std::process::Command;
use std::sync::Arc;

#[cfg(any(unix, windows))]
use tracing::error;
use tracing::info;

use vertebra_core::broker::ShmLeaseTable;
#[cfg(any(unix, windows))]
use vertebra_core::process;
#[cfg(any(unix, windows))]
use vertebra_core::realtime::REALTIME_GRANTS_ENV;
use vertebra_core::shm::ShmRegion;
use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig, RingPairError};

/// State of a managed worker process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerHealth {
    Running,
    Dead,
    Respawning,
}

/// Shared process handle, health state, and crash-window backoff tracking for supervised workers.
pub struct WorkerProcessState {
    pub child: Option<Child>,
    pub state: WorkerHealth,
    pub crash_count: u32,
    pub first_crash: Option<std::time::Instant>,
    pub last_crash: Option<std::time::Instant>,
    pub last_spawn: Option<std::time::Instant>,
    pub last_pid: u32,
    pub last_exit_code: Option<i32>,
}

impl WorkerProcessState {
    fn new(child: Child) -> Self {
        let last_pid = child.id();
        Self {
            child: Some(child),
            state: WorkerHealth::Running,
            crash_count: 0,
            first_crash: None,
            last_crash: None,
            last_spawn: Some(std::time::Instant::now()),
            last_pid,
            last_exit_code: None,
        }
    }

    fn record_spawn(&mut self, child: Child) {
        self.last_pid = child.id();
        self.last_exit_code = None;
        self.child = Some(child);
        self.state = WorkerHealth::Running;
        self.last_spawn = Some(std::time::Instant::now());
    }

    /// Check if the worker process has exited (non-blocking).
    pub fn check_alive(&mut self) -> bool {
        if let Some(ref mut child) = self.child {
            match child.try_wait() {
                Ok(Some(status)) => {
                    self.last_exit_code = status.code();
                    self.state = WorkerHealth::Dead;
                    false
                }
                Ok(None) => true,
                Err(_) => {
                    self.last_exit_code = None;
                    self.state = WorkerHealth::Dead;
                    false
                }
            }
        } else {
            false
        }
    }

    /// Record a crash and update backoff state.
    pub fn record_crash(&mut self) {
        let now = std::time::Instant::now();
        let window = std::time::Duration::from_secs(300);

        // Reset crash count if the worker ran > 60s or the 5-minute crash window elapsed.
        let ran_healthy = self.last_spawn.is_some_and(|spawn_time| {
            now.duration_since(spawn_time) > std::time::Duration::from_secs(60)
        });
        let window_expired = self
            .first_crash
            .is_some_and(|first| now.duration_since(first) >= window);
        if ran_healthy || window_expired {
            self.crash_count = 0;
            self.first_crash = None;
        }

        if self.first_crash.is_none() {
            self.first_crash = Some(now);
        }
        self.crash_count += 1;
        self.last_crash = Some(now);
        self.state = WorkerHealth::Dead;
    }

    /// Compute the respawn delay based on crash count (exponential backoff).
    ///
    /// 1s, 2s, 4s, 8s, 16s, 32s max. Resets if worker ran > 60s.
    pub fn respawn_delay(&self) -> std::time::Duration {
        let exponent = self.crash_count.saturating_sub(1).min(5);
        std::time::Duration::from_secs(1u64 << exponent)
    }

    /// Check if the circuit breaker has tripped (> 10 crashes in 5 minutes).
    pub fn circuit_breaker_tripped(&self) -> bool {
        if self.crash_count <= 10 {
            return false;
        }
        self.first_crash
            .is_some_and(|first_crash| first_crash.elapsed() < std::time::Duration::from_secs(300))
    }
}

#[cfg(any(unix, windows))]
fn format_broker_handle(
    #[cfg(unix)] fd: std::os::fd::RawFd,
    #[cfg(windows)] handle: usize,
) -> Option<String> {
    #[cfg(unix)]
    {
        (fd >= 0).then(|| fd.to_string())
    }
    #[cfg(windows)]
    {
        (handle != 0).then(|| handle.to_string())
    }
}

/// Tracks a single worker's lifecycle for crash detection and respawn.
pub struct WorkerLifecycle {
    process: WorkerProcessState,
    #[cfg(target_os = "linux")]
    pub pidfd: Option<std::os::fd::OwnedFd>,
    pub ring_pair: Arc<RingPair>,
    pub worker_id: usize,
    pub app_path: String,
    pub python_bin: String,
    #[cfg(unix)]
    pub broker_shm_fd: std::os::fd::RawFd,
    #[cfg(windows)]
    pub broker_shm_handle: usize,
    pub broker_shm_size: usize,
    pub broker_pool_size: u32,
    pub broker_max_overflow: u32,
    pub broker_stmt_capacity: u32,
    pub lease_table: Option<Arc<ShmLeaseTable>>,
    /// `VERTEBRA_REALTIME_GRANTS` value handed to the worker when realtime mounts exist.
    pub realtime_grants_env: Option<String>,
}

impl std::ops::Deref for WorkerLifecycle {
    type Target = WorkerProcessState;

    fn deref(&self) -> &Self::Target {
        &self.process
    }
}

impl std::ops::DerefMut for WorkerLifecycle {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.process
    }
}

impl WorkerLifecycle {
    /// Create a new lifecycle tracker for a just-spawned worker.
    pub fn new(
        child: Child,
        ring_pair: Arc<RingPair>,
        worker_id: usize,
        app_path: String,
        python_bin: String,
    ) -> Self {
        #[cfg(target_os = "linux")]
        let pidfd = {
            use vertebra_core::platform::linux::pidfd_open;
            pidfd_open(child.id() as i32).ok()
        };

        Self {
            process: WorkerProcessState::new(child),
            #[cfg(target_os = "linux")]
            pidfd,
            ring_pair,
            worker_id,
            app_path,
            python_bin,
            #[cfg(unix)]
            broker_shm_fd: -1,
            #[cfg(windows)]
            broker_shm_handle: 0,
            broker_shm_size: 0,
            broker_pool_size: 20,
            broker_max_overflow: 10,
            broker_stmt_capacity: 512,
            lease_table: None,
            realtime_grants_env: None,
        }
    }

    /// Attach a shared-memory lease table to this worker lifecycle.
    pub fn with_lease_table(mut self, lease_table: Arc<ShmLeaseTable>) -> Self {
        self.lease_table = Some(lease_table);
        self
    }

    /// Set the shared-memory lease table for this worker lifecycle.
    pub fn set_lease_table(&mut self, lease_table: Arc<ShmLeaseTable>) {
        self.lease_table = Some(lease_table);
    }

    /// Reclaim any active connection leases held by this worker's last PID.
    pub fn reclaim_worker_leases(&self) -> u32 {
        if let Some(ref table) = self.lease_table {
            table.reclaim_worker(self.last_pid)
        } else {
            0
        }
    }

    /// Check if the worker process has exited (non-blocking).
    pub fn check_alive(&mut self) -> bool {
        self.process.check_alive()
    }

    /// Return the OS exit code observed for the last exited child process, if any.
    pub fn last_exit_code(&self) -> Option<i32> {
        self.last_exit_code
    }

    /// Check if the worker is alive, and if it exited, reclaim its broker leases.
    pub fn check_alive_and_reclaim(&mut self, broker_table: &ShmLeaseTable) -> (bool, u32) {
        if self.check_alive() {
            (true, 0)
        } else {
            let reclaimed = broker_table.reclaim_worker(self.last_pid);
            if reclaimed > 0 {
                tracing::warn!(
                    worker_id = self.worker_id,
                    pid = self.last_pid,
                    reclaimed,
                    "reclaimed broker leases from exited worker"
                );
            }
            (false, reclaimed)
        }
    }

    /// Record a crash and update backoff state.
    pub fn record_crash(&mut self) {
        self.process.record_crash();
    }

    /// Compute the respawn delay based on crash count (exponential backoff).
    ///
    /// 1s, 2s, 4s, 8s, 16s, 32s max. Resets if worker ran > 60s.
    pub fn respawn_delay(&self) -> std::time::Duration {
        self.process.respawn_delay()
    }

    /// Check if the circuit breaker has tripped (> 10 crashes in 5 minutes).
    pub fn circuit_breaker_tripped(&self) -> bool {
        self.process.circuit_breaker_tripped()
    }

    #[cfg(any(unix, windows))]
    fn broker_handle_string(&self) -> Option<String> {
        #[cfg(unix)]
        let handle = self.broker_shm_fd;
        #[cfg(windows)]
        let handle = self.broker_shm_handle;
        format_broker_handle(handle)
    }

    /// Build the worker respawn command without holding external factory locks across `spawn()`.
    #[cfg(any(unix, windows))]
    pub(crate) fn prepare_respawn(&self) -> Command {
        build_worker_command(WorkerSpawnSpec {
            worker_id: self.worker_id,
            ring_pair: &self.ring_pair,
            app_path: &self.app_path,
            python_bin: &self.python_bin,
            realtime_grants_env: self.realtime_grants_env.as_deref(),
            broker_handle: self.broker_handle_string(),
            broker_shm_size: self.broker_shm_size,
            broker_pool_size: self.broker_pool_size,
            broker_max_overflow: self.broker_max_overflow,
            broker_stmt_capacity: self.broker_stmt_capacity,
        })
    }

    /// Record a freshly spawned worker child process and its platform handles.
    #[cfg(any(unix, windows))]
    pub(crate) fn finish_respawn(&mut self, child: std::process::Child) {
        info!(
            worker_id = self.worker_id,
            pid = child.id(),
            "respawned worker process"
        );

        #[cfg(target_os = "linux")]
        {
            use vertebra_core::platform::linux::pidfd_open;
            self.pidfd = pidfd_open(child.id() as i32).ok();
        }

        self.process.record_spawn(child);
    }

    /// Respawn the worker process.
    #[cfg(any(unix, windows))]
    pub fn respawn(&mut self) -> Result<(), RingFactoryError> {
        let mut cmd = self.prepare_respawn();
        let child = cmd.spawn().map_err(RingFactoryError::Spawn)?;
        self.finish_respawn(child);
        Ok(())
    }
}

#[cfg(any(unix, windows))]
struct WorkerSpawnSpec<'a> {
    worker_id: usize,
    ring_pair: &'a RingPair,
    app_path: &'a str,
    python_bin: &'a str,
    realtime_grants_env: Option<&'a str>,
    broker_handle: Option<String>,
    broker_shm_size: usize,
    broker_pool_size: u32,
    broker_max_overflow: u32,
    broker_stmt_capacity: u32,
}

#[cfg(any(unix, windows))]
fn build_worker_command(spec: WorkerSpawnSpec<'_>) -> Command {
    let fds = spec.ring_pair.fd_set();
    let env_vars = fds.to_env_vars(spec.worker_id);

    let mut cmd = Command::new(spec.python_bin);
    cmd.args(["-m", "vertebra.supervisor._worker"]);

    for (key, value) in &env_vars {
        cmd.env(key, value);
    }

    cmd.env("VERTEBRA_APP", spec.app_path);

    if let Some(grants) = spec.realtime_grants_env {
        cmd.env(REALTIME_GRANTS_ENV, grants);
    }

    if let Ok(threads) = std::env::var("VERTEBRA_THREADS") {
        cmd.env("VERTEBRA_THREADS", threads);
    }

    if let Some(handle) = spec.broker_handle
        && spec.broker_shm_size > 0
    {
        cmd.env("VERTEBRA_BROKER_SHM_FD", handle);
        cmd.env("VERTEBRA_BROKER_SHM_SIZE", spec.broker_shm_size.to_string());
        cmd.env(
            "VERTEBRA_BROKER_POOL_SIZE",
            spec.broker_pool_size.to_string(),
        );
        cmd.env(
            "VERTEBRA_BROKER_MAX_OVERFLOW",
            spec.broker_max_overflow.to_string(),
        );
        cmd.env(
            "VERTEBRA_BROKER_STMT_CAPACITY",
            spec.broker_stmt_capacity.to_string(),
        );
    }

    #[cfg(target_os = "linux")]
    process::set_parent_death_signal(&mut cmd);

    cmd
}

/// Creates and manages SPSC ring pairs for multi-process workers.
pub struct RingFactory {
    pairs: Vec<Arc<RingPair>>,
    lifecycles: Vec<WorkerLifecycle>,
    broker_table: Arc<ShmLeaseTable>,
    #[cfg(unix)]
    broker_shm_fd: std::os::fd::RawFd,
    #[cfg(windows)]
    broker_shm_handle: usize,
    broker_shm_size: usize,
    broker_stmt_capacity: u32,
    realtime_grants_env: Option<String>,
}

impl RingFactory {
    /// Create ring pairs for `worker_count` workers.
    pub fn new(worker_count: usize, config: RingPairConfig) -> Result<Self, RingPairError> {
        Self::with_broker_config(worker_count, config, 20, 10, 512)
    }

    /// Create ring pairs and an atomic shared-memory connection broker lease table.
    pub fn with_broker_config(
        worker_count: usize,
        config: RingPairConfig,
        pool_size: u32,
        max_overflow: u32,
        stmt_capacity: u32,
    ) -> Result<Self, RingPairError> {
        let mut pairs = Vec::with_capacity(worker_count);
        for i in 0..worker_count {
            let pair = RingPair::create(config.clone())?;

            #[cfg(any(unix, windows))]
            {
                let fds = pair.all_fds();
                process::make_inheritable(&fds);
            }

            info!(worker_id = i, "created ring pair for worker");
            pairs.push(Arc::new(pair));
        }

        let stmt_cap = stmt_capacity.max(1);
        let broker_shm_size =
            ShmLeaseTable::required_size_with_statements(pool_size, max_overflow, stmt_cap);
        let region = ShmRegion::create(broker_shm_size).map_err(RingPairError::Shm)?;

        #[cfg(unix)]
        let broker_shm_fd = {
            let fd = region.handle().unwrap_or(-1);
            if fd >= 0 {
                process::make_inheritable(&[fd]);
            }
            fd
        };
        #[cfg(windows)]
        let broker_shm_handle = {
            if let Some(handle) = region.handle() {
                process::make_inheritable(&[handle]);
                handle as usize
            } else {
                0
            }
        };

        let broker_table = Arc::new(
            ShmLeaseTable::init_in_region_with_statements(
                region,
                pool_size,
                max_overflow,
                stmt_cap,
            )
            .map_err(|e| RingPairError::Io(std::io::Error::other(e.to_string())))?,
        );

        Ok(Self {
            pairs,
            lifecycles: Vec::with_capacity(worker_count),
            broker_table,
            #[cfg(unix)]
            broker_shm_fd,
            #[cfg(windows)]
            broker_shm_handle,
            broker_shm_size,
            broker_stmt_capacity: stmt_cap,
            realtime_grants_env: None,
        })
    }

    /// Hand `VERTEBRA_REALTIME_GRANTS` to every worker spawned or respawned after this call.
    pub fn set_realtime_grants_env(&mut self, value: Option<String>) {
        self.realtime_grants_env = value;
    }

    /// Return a reference to the shared-memory connection broker lease table.
    pub fn broker_table(&self) -> &Arc<ShmLeaseTable> {
        &self.broker_table
    }

    /// Reclaim all connection leases held by an exited worker PID.
    pub fn reclaim_worker_leases(&self, worker_pid: u32) -> u32 {
        self.broker_table.reclaim_worker(worker_pid)
    }

    /// Get the ring pair for a specific worker.
    pub fn ring_pair(&self, worker_id: usize) -> Arc<RingPair> {
        Arc::clone(&self.pairs[worker_id])
    }

    /// Number of workers this factory was created for.
    pub fn worker_count(&self) -> usize {
        self.pairs.len()
    }

    /// All ring pairs (for dispatcher registration).
    pub fn all_ring_pairs(&self) -> &[Arc<RingPair>] {
        &self.pairs
    }

    /// Get mutable reference to lifecycles.
    pub fn lifecycles_mut(&mut self) -> &mut [WorkerLifecycle] {
        &mut self.lifecycles
    }

    /// Get mutable reference to a specific worker's lifecycle.
    pub fn lifecycle_mut(&mut self, worker_id: usize) -> Option<&mut WorkerLifecycle> {
        self.lifecycles
            .iter_mut()
            .find(|l| l.worker_id == worker_id)
    }

    #[cfg(any(unix, windows))]
    fn broker_handle_string(&self) -> Option<String> {
        #[cfg(unix)]
        let handle = self.broker_shm_fd;
        #[cfg(windows)]
        let handle = self.broker_shm_handle;
        format_broker_handle(handle)
    }

    /// Spawn a single Python worker process.
    #[cfg(any(unix, windows))]
    pub fn spawn_worker(
        &self,
        worker_id: usize,
        app_path: &str,
        python_bin: &str,
    ) -> Result<Child, RingFactoryError> {
        let mut cmd = build_worker_command(WorkerSpawnSpec {
            worker_id,
            ring_pair: &self.pairs[worker_id],
            app_path,
            python_bin,
            realtime_grants_env: self.realtime_grants_env.as_deref(),
            broker_handle: self.broker_handle_string(),
            broker_shm_size: self.broker_shm_size,
            broker_pool_size: self.broker_table.pool_size(),
            broker_max_overflow: self.broker_table.max_overflow(),
            broker_stmt_capacity: self.broker_stmt_capacity,
        });

        let child = cmd.spawn().map_err(RingFactoryError::Spawn)?;
        info!(worker_id, pid = child.id(), "spawned worker process");

        Ok(child)
    }

    /// Spawn all worker processes and initialize lifecycles.
    #[cfg(any(unix, windows))]
    pub fn spawn_all(
        &mut self,
        app_path: &str,
        python_bin: &str,
    ) -> Result<Vec<Child>, RingFactoryError> {
        let mut children = Vec::with_capacity(self.pairs.len());
        self.lifecycles.clear();

        for i in 0..self.pairs.len() {
            match self.spawn_worker(i, app_path, python_bin) {
                Ok(child) => {
                    children.push(child);
                }
                Err(e) => {
                    error!(worker_id = i, error = %e, "failed to spawn worker");
                    for mut c in children {
                        let _ = c.kill();
                    }
                    return Err(e);
                }
            }
        }

        // We can't duplicate Child, so lifecycles take ownership of children if needed,
        // or we return the children for main.rs and store Option<Child> in lifecycles.
        // For supervisor monitoring, we keep child handles in lifecycles.
        // Let's store children in lifecycles and return them or keep them in factory.
        info!(count = self.pairs.len(), "all workers spawned");
        Ok(children)
    }

    /// Attach spawned children to lifecycles.
    pub fn attach_children(&mut self, children: Vec<Child>, app_path: &str, python_bin: &str) {
        let pool_size = self.broker_table.pool_size();
        let max_overflow = self.broker_table.max_overflow();
        self.lifecycles = children
            .into_iter()
            .enumerate()
            .map(|(i, child)| {
                let mut lc = WorkerLifecycle::new(
                    child,
                    Arc::clone(&self.pairs[i]),
                    i,
                    app_path.to_owned(),
                    python_bin.to_owned(),
                );
                #[cfg(unix)]
                {
                    lc.broker_shm_fd = self.broker_shm_fd;
                }
                #[cfg(windows)]
                {
                    lc.broker_shm_handle = self.broker_shm_handle;
                }
                lc.broker_shm_size = self.broker_shm_size;
                lc.broker_pool_size = pool_size;
                lc.broker_max_overflow = max_overflow;
                lc.broker_stmt_capacity = self.broker_stmt_capacity;
                lc.lease_table = Some(Arc::clone(&self.broker_table));
                lc.realtime_grants_env = self.realtime_grants_env.clone();
                lc
            })
            .collect();
    }

    /// Add a lifecycle directly (e.g. for testing).
    pub fn add_lifecycle(&mut self, mut lifecycle: WorkerLifecycle) {
        #[cfg(unix)]
        if lifecycle.broker_shm_fd < 0 {
            lifecycle.broker_shm_fd = self.broker_shm_fd;
        }
        #[cfg(windows)]
        if lifecycle.broker_shm_handle == 0 {
            lifecycle.broker_shm_handle = self.broker_shm_handle;
        }
        if lifecycle.broker_shm_size == 0 {
            lifecycle.broker_shm_size = self.broker_shm_size;
        }
        lifecycle.broker_pool_size = self.broker_table.pool_size();
        lifecycle.broker_max_overflow = self.broker_table.max_overflow();
        lifecycle.broker_stmt_capacity = self.broker_stmt_capacity;
        if lifecycle.lease_table.is_none() {
            lifecycle.lease_table = Some(Arc::clone(&self.broker_table));
        }
        if lifecycle.realtime_grants_env.is_none() {
            lifecycle.realtime_grants_env = self.realtime_grants_env.clone();
        }
        self.lifecycles.push(lifecycle);
    }

    /// Wake worker notifiers so workers blocked in SHM poll loops can observe shutdown promptly.
    #[cfg(any(unix, windows))]
    pub fn signal_shutdown(&self) {
        for pair in &self.pairs {
            let _ = pair.request_notifier.notify();
            let _ = pair.control_notifier.notify();
        }
    }

    /// Wake all workers via their SHM notifiers and wait up to `timeout` before force-killing.
    #[cfg(any(unix, windows))]
    pub fn shutdown(&self, children: &mut [Child], timeout: std::time::Duration) {
        self.signal_shutdown();
        Self::shutdown_workers(children, timeout);
    }

    /// Gracefully shut down all workers.
    #[cfg(any(unix, windows))]
    pub fn shutdown_workers(children: &mut [Child], timeout: std::time::Duration) {
        use std::time::{Duration, Instant};

        #[cfg(unix)]
        for child in children.iter_mut() {
            if matches!(child.try_wait(), Ok(Some(_))) {
                continue;
            }
            let pid = child.id();
            // SAFETY: `child` is an unreaped `Child` owned by `children`, so its OS PID has not
            // been recycled and `pid as i32` is a valid target for `SIGTERM`.
            unsafe {
                libc::kill(pid as i32, libc::SIGTERM);
            }
        }

        let deadline = Instant::now() + timeout;

        loop {
            let mut any_alive = false;
            for child in children.iter_mut() {
                if matches!(child.try_wait(), Ok(None)) {
                    any_alive = true;
                }
            }
            if !any_alive {
                return;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            std::thread::sleep(remaining.min(Duration::from_millis(25)));
        }

        for child in children.iter_mut() {
            match child.try_wait() {
                Ok(Some(_)) => {}
                _ => {
                    let _ = child.kill();
                    let _ = child.wait();
                }
            }
        }
    }
}

/// Compute `(tokio_threads, py_threads)` per `SO_REUSEPORT` embedded worker process
/// given `available_cpus`, `worker_count`, and optional requested `threads_hint`.
pub fn compute_embedded_worker_budgets(
    available_cpus: usize,
    worker_count: usize,
    threads_hint: Option<usize>,
) -> (usize, usize) {
    let cpus = available_cpus.max(1);
    let workers = worker_count.max(1);
    let tokio_threads = (cpus / (2 * workers)).max(1);
    let max_py_per_worker = (cpus / workers).max(1);
    let py_threads = threads_hint
        .filter(|&n| n > 0)
        .map_or(max_py_per_worker, |n| n.min(max_py_per_worker).max(1));
    (tokio_threads, py_threads)
}

#[cfg(unix)]
struct EmbeddedWorkerEntry {
    worker_id: usize,
    process: WorkerProcessState,
}

#[cfg(unix)]
impl std::ops::Deref for EmbeddedWorkerEntry {
    type Target = WorkerProcessState;

    fn deref(&self) -> &Self::Target {
        &self.process
    }
}

#[cfg(unix)]
impl std::ops::DerefMut for EmbeddedWorkerEntry {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.process
    }
}

/// Multi-process `SO_REUSEPORT` supervisor for `Topology::Embedded` (`workers > 1`).
///
/// Pre-initializes a shared-memory `ShmLeaseTable` region for cross-worker connection
/// pooling and spawns `W` independent `vertebra-server` processes binding with `SO_REUSEPORT`.
#[cfg(unix)]
pub struct EmbeddedSupervisor {
    worker_count: usize,
    exe_path: std::path::PathBuf,
    broker_table: Arc<ShmLeaseTable>,
    broker_shm_fd: std::os::fd::RawFd,
    broker_shm_size: usize,
    drain_timeout: std::time::Duration,
    entries: Vec<EmbeddedWorkerEntry>,
}

#[cfg(unix)]
impl EmbeddedSupervisor {
    /// Initialize shared broker SHM region and prepare `worker_count` embedded worker slots.
    pub fn new(
        worker_count: usize,
        pool_size: u32,
        max_overflow: u32,
        stmt_capacity: u32,
    ) -> Result<Self, RingFactoryError> {
        let exe_path = std::env::current_exe().map_err(RingFactoryError::Spawn)?;
        let stmt_cap = stmt_capacity.max(1);
        let broker_shm_size =
            ShmLeaseTable::required_size_with_statements(pool_size, max_overflow, stmt_cap);
        let region = ShmRegion::create(broker_shm_size).map_err(RingPairError::Shm)?;
        let broker_shm_fd = {
            let fd = region.handle().unwrap_or(-1);
            if fd >= 0 {
                process::make_inheritable(&[fd]);
            }
            fd
        };
        let broker_table = Arc::new(
            ShmLeaseTable::init_in_region_with_statements(
                region,
                pool_size,
                max_overflow,
                stmt_cap,
            )
            .map_err(|e| RingPairError::Io(std::io::Error::other(e.to_string())))?,
        );

        Ok(Self {
            worker_count,
            exe_path,
            broker_table,
            broker_shm_fd,
            broker_shm_size,
            drain_timeout: std::time::Duration::from_secs(15),
            entries: Vec::with_capacity(worker_count),
        })
    }

    /// Override the graceful shutdown timeout before force-killing child workers.
    pub fn with_drain_timeout(mut self, drain_timeout: std::time::Duration) -> Self {
        self.drain_timeout = drain_timeout;
        self
    }

    /// Return a reference to the shared-memory connection broker lease table.
    pub fn broker_table(&self) -> &Arc<ShmLeaseTable> {
        &self.broker_table
    }

    fn spawn_one(&self, worker_id: usize) -> Result<Child, RingFactoryError> {
        let available_cpus = crate::config::num_cpus();
        let threads_hint = std::env::var("VERTEBRA_THREADS")
            .ok()
            .and_then(|v| v.parse::<usize>().ok());
        let (tokio_threads, py_threads) =
            compute_embedded_worker_budgets(available_cpus, self.worker_count, threads_hint);

        let mut cmd = Command::new(&self.exe_path);
        cmd.env("VERTEBRA_EMBEDDED_WORKER", "1")
            .env("VERTEBRA_REUSE_PORT", "1")
            .env("VERTEBRA_TOPOLOGY", "embedded")
            .env("VERTEBRA_WORKERS", "1")
            .env("VERTEBRA_WORKER_ID", worker_id.to_string())
            .env("VERTEBRA_THREADS", py_threads.to_string());

        if std::env::var_os("VERTEBRA_TOKIO_THREADS").is_none() {
            cmd.env("VERTEBRA_TOKIO_THREADS", tokio_threads.to_string());
        }

        if self.broker_shm_fd >= 0 && self.broker_shm_size > 0 {
            cmd.env("VERTEBRA_BROKER_SHM_FD", self.broker_shm_fd.to_string())
                .env("VERTEBRA_BROKER_SHM_SIZE", self.broker_shm_size.to_string())
                .env(
                    "VERTEBRA_BROKER_POOL_SIZE",
                    self.broker_table.pool_size().to_string(),
                )
                .env(
                    "VERTEBRA_BROKER_MAX_OVERFLOW",
                    self.broker_table.max_overflow().to_string(),
                )
                .env(
                    "VERTEBRA_BROKER_STMT_CAPACITY",
                    self.broker_table.stmt_capacity().to_string(),
                );
        }

        #[cfg(target_os = "linux")]
        process::set_parent_death_signal(&mut cmd);

        let child = cmd.spawn().map_err(RingFactoryError::Spawn)?;
        info!(
            worker_id,
            pid = child.id(),
            tokio_threads,
            py_threads,
            "spawned SO_REUSEPORT embedded worker process"
        );
        Ok(child)
    }

    /// Spawn all `W` `SO_REUSEPORT` embedded worker processes.
    pub fn spawn_all(&mut self) -> Result<(), RingFactoryError> {
        self.entries.clear();
        for worker_id in 0..self.worker_count {
            match self.spawn_one(worker_id) {
                Ok(child) => {
                    self.entries.push(EmbeddedWorkerEntry {
                        worker_id,
                        process: WorkerProcessState::new(child),
                    });
                }
                Err(e) => {
                    error!(worker_id, error = %e, "failed to spawn embedded worker");
                    let mut spawned: Vec<Child> = self
                        .entries
                        .iter_mut()
                        .filter_map(|x| x.child.take())
                        .collect();
                    RingFactory::shutdown_workers(&mut spawned, std::time::Duration::from_secs(2));
                    return Err(e);
                }
            }
        }
        Ok(())
    }

    fn poll_entries(&mut self) {
        let mut to_respawn = Vec::new();
        for (idx, entry) in self.entries.iter_mut().enumerate() {
            if entry.state == WorkerHealth::Running && !entry.check_alive() {
                let reclaimed = self.broker_table.reclaim_worker(entry.last_pid);
                tracing::warn!(
                    worker_id = entry.worker_id,
                    pid = entry.last_pid,
                    reclaimed,
                    "embedded worker exited unexpectedly"
                );
                entry.record_crash();
                if !entry.circuit_breaker_tripped() {
                    entry.state = WorkerHealth::Respawning;
                }
            } else if entry.state == WorkerHealth::Respawning
                && let Some(last_crash) = entry.last_crash
                && last_crash.elapsed() >= entry.respawn_delay()
            {
                if !entry.circuit_breaker_tripped() {
                    to_respawn.push(idx);
                } else {
                    error!(
                        worker_id = entry.worker_id,
                        "circuit breaker tripped for embedded worker"
                    );
                    entry.state = WorkerHealth::Dead;
                }
            }
        }

        for idx in to_respawn {
            let worker_id = self.entries[idx].worker_id;
            match self.spawn_one(worker_id) {
                Ok(child) => {
                    self.entries[idx].process.record_spawn(child);
                }
                Err(e) => {
                    error!(worker_id, error = %e, "failed to respawn embedded worker");
                }
            }
        }
    }

    /// Supervise child workers until `shutdown` resolves, then gracefully terminate all children.
    pub async fn run(&mut self, shutdown: impl std::future::Future<Output = ()>) {
        tokio::pin!(shutdown);
        let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
        loop {
            tokio::select! {
                biased;
                _ = &mut shutdown => {
                    info!("shutting down SO_REUSEPORT embedded workers");
                    break;
                }
                _ = interval.tick() => {
                    self.poll_entries();
                }
            }
        }
        let mut children: Vec<Child> = self
            .entries
            .iter_mut()
            .filter_map(|e| e.child.take())
            .collect();
        RingFactory::shutdown_workers(&mut children, self.drain_timeout);
    }
}

/// Clean up stale shared memory regions whose owning process is dead.
pub fn cleanup_stale_shm() {
    let reaped =
        vertebra_core::cleanup::reap_dead_owner_segments(&["/vertebra-", "/vertebra_", "/vtb-"]);
    if reaped > 0 {
        info!(reaped, "reaped dead-owner shared memory segments");
    }
}

/// Install panic and termination signal hooks for SHM cleanup.
pub fn install_panic_cleanup_hook() {
    if let Err(err) = vertebra_core::cleanup::install_signal_cleanup() {
        tracing::debug!(error = %err, "failed to install SHM signal cleanup handler");
    }
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        vertebra_core::cleanup::cleanup_all();
        vertebra_core::cleanup::cleanup_overflow();
        default_hook(info);
    }));
}

/// Errors from ring factory operations.
#[derive(Debug, thiserror::Error)]
pub enum RingFactoryError {
    #[error("failed to create ring pair: {0}")]
    RingPair(#[from] RingPairError),
    #[error("failed to spawn worker: {0}")]
    Spawn(std::io::Error),
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spawn_dummy_child() -> Child {
        #[cfg(windows)]
        {
            Command::new("cmd")
                .args(["/C", "exit", "0"])
                .spawn()
                .expect("spawn dummy child")
        }
        #[cfg(unix)]
        {
            Command::new("true").spawn().expect("spawn true")
        }
    }

    #[test]
    fn factory_creates_ring_pairs() {
        let factory = RingFactory::new(4, RingPairConfig::default()).expect("create factory");
        assert_eq!(factory.worker_count(), 4);

        for i in 0..4 {
            let pair = factory.ring_pair(i);
            let data = format!("hello worker {i}");
            pair.request_ring
                .try_send(data.as_bytes(), 0)
                .expect("send");
            let mut buf = vec![0u8; 1024];
            let len = pair.request_ring.try_recv(&mut buf).expect("recv");
            assert_eq!(&buf[..len], data.as_bytes());
        }
    }

    #[test]
    fn factory_ring_pairs_are_independent() {
        let factory = RingFactory::new(2, RingPairConfig::default()).expect("create factory");

        factory
            .ring_pair(0)
            .request_ring
            .try_send(b"for-worker-0", 0)
            .expect("send");

        let mut buf = vec![0u8; 1024];
        assert!(
            factory
                .ring_pair(1)
                .request_ring
                .try_recv(&mut buf)
                .is_err()
        );

        let len = factory
            .ring_pair(0)
            .request_ring
            .try_recv(&mut buf)
            .expect("recv");
        assert_eq!(&buf[..len], b"for-worker-0");
    }

    #[test]
    fn worker_lifecycle_respawn_delay() {
        let pair = Arc::new(RingPair::create(RingPairConfig::default()).unwrap());
        let child = spawn_dummy_child();
        let mut lifecycle = WorkerLifecycle::new(child, pair, 0, "app:app".into(), "python".into());

        lifecycle.record_crash();
        assert_eq!(lifecycle.respawn_delay(), std::time::Duration::from_secs(1));

        lifecycle.record_crash();
        assert_eq!(lifecycle.respawn_delay(), std::time::Duration::from_secs(2));

        lifecycle.record_crash();
        assert_eq!(lifecycle.respawn_delay(), std::time::Duration::from_secs(4));

        for _ in 0..10 {
            lifecycle.record_crash();
        }
        assert_eq!(
            lifecycle.respawn_delay(),
            std::time::Duration::from_secs(32)
        );
    }

    #[test]
    fn circuit_breaker_trips_after_10_crashes() {
        let pair = Arc::new(RingPair::create(RingPairConfig::default()).unwrap());
        let child = spawn_dummy_child();
        let mut lifecycle = WorkerLifecycle::new(child, pair, 0, "app:app".into(), "python".into());

        for _ in 0..10 {
            lifecycle.record_crash();
        }
        assert!(
            !lifecycle.circuit_breaker_tripped(),
            "10 crashes should not trip"
        );

        lifecycle.record_crash();
        assert!(
            lifecycle.circuit_breaker_tripped(),
            "11 crashes should trip"
        );
    }

    #[test]
    fn circuit_breaker_window_measures_from_first_crash() {
        let pair = Arc::new(RingPair::create(RingPairConfig::default()).unwrap());
        let child = spawn_dummy_child();
        let mut lifecycle = WorkerLifecycle::new(child, pair, 0, "app:app".into(), "python".into());

        for _ in 0..11 {
            lifecycle.record_crash();
        }
        assert!(lifecycle.circuit_breaker_tripped());

        let Some(expired) =
            std::time::Instant::now().checked_sub(std::time::Duration::from_secs(301))
        else {
            return;
        };
        lifecycle.first_crash = Some(expired);
        assert!(
            !lifecycle.circuit_breaker_tripped(),
            "window past 5 minutes from first crash must not stay tripped"
        );

        lifecycle.record_crash();
        assert_eq!(lifecycle.crash_count, 1);
        assert!(!lifecycle.circuit_breaker_tripped());
    }

    #[test]
    fn ring_pair_reclaim_resets_state() {
        let pair = RingPair::create(RingPairConfig::default()).unwrap();

        pair.request_ring.try_send(b"test data", 0).expect("send");

        // SAFETY: `pair` is exclusively owned by this test with no spawned worker or reader
        // task accessing its shared-memory rings.
        unsafe {
            pair.reclaim();
        }

        let mut buf = vec![0u8; 1024];
        assert!(
            pair.request_ring.try_recv(&mut buf).is_err(),
            "ring should be empty after reclaim"
        );

        pair.request_ring
            .try_send(b"new data", 0)
            .expect("send after reclaim");
        let len = pair
            .request_ring
            .try_recv(&mut buf)
            .expect("recv after reclaim");
        assert_eq!(&buf[..len], b"new data");
    }

    #[cfg(unix)]
    #[test]
    fn stale_shm_cleanup_is_safe() {
        cleanup_stale_shm();
    }

    #[cfg(unix)]
    #[test]
    fn factory_fds_are_inheritable() {
        let factory = RingFactory::new(1, RingPairConfig::default()).expect("create factory");
        let pair = factory.ring_pair(0);
        let fds = pair.all_fds();

        for fd in &fds {
            // SAFETY: `*fd` is an open file descriptor owned by `pair` for the life of this test.
            let flags = unsafe { libc::fcntl(*fd, libc::F_GETFD) };
            assert!(flags >= 0, "fcntl should succeed");
            assert!(
                (flags & libc::FD_CLOEXEC) == 0,
                "FD_CLOEXEC should be cleared for inheritance"
            );
        }

        assert!(factory.broker_shm_fd >= 0);
        // SAFETY: `factory.broker_shm_fd` is non-negative and remains open in `factory`.
        let broker_flags = unsafe { libc::fcntl(factory.broker_shm_fd, libc::F_GETFD) };
        assert!(broker_flags >= 0, "fcntl should succeed for broker SHM");
        assert!(
            (broker_flags & libc::FD_CLOEXEC) == 0,
            "FD_CLOEXEC should be cleared for broker SHM inheritance"
        );
    }

    #[cfg(windows)]
    #[test]
    fn factory_handles_are_inheritable() {
        let factory = RingFactory::new(1, RingPairConfig::default()).expect("create factory");
        let pair = factory.ring_pair(0);
        for handle in pair.all_fds() {
            // SAFETY: `handle` is an open Windows handle owned by `pair` for this test.
            let inheritable = unsafe { vertebra_core::notify::is_handle_inheritable(handle) }
                .expect("GetHandleInformation should succeed");
            assert!(
                inheritable,
                "HANDLE_FLAG_INHERIT should be set for inheritance"
            );
        }

        assert_ne!(factory.broker_shm_handle, 0);
        // SAFETY: `factory.broker_shm_handle` is an open file mapping handle owned by `factory`.
        let broker_inheritable = unsafe {
            vertebra_core::notify::is_handle_inheritable(
                factory.broker_shm_handle as *mut std::ffi::c_void,
            )
        }
        .expect("GetHandleInformation should succeed for broker SHM");
        assert!(
            broker_inheritable,
            "broker SHM HANDLE_FLAG_INHERIT should be set"
        );
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn worker_command_skips_null_broker_handle_and_exports_valid_env() {
        let mut factory = RingFactory::with_broker_config(1, RingPairConfig::default(), 4, 2, 1024)
            .expect("factory");
        factory.set_realtime_grants_env(Some("grant-region:4096".to_owned()));

        let valid_cmd = build_worker_command(WorkerSpawnSpec {
            worker_id: 0,
            ring_pair: &factory.ring_pair(0),
            app_path: "app:app",
            python_bin: "python",
            realtime_grants_env: factory.realtime_grants_env.as_deref(),
            broker_handle: factory.broker_handle_string(),
            broker_shm_size: factory.broker_shm_size,
            broker_pool_size: factory.broker_table().pool_size(),
            broker_max_overflow: factory.broker_table().max_overflow(),
            broker_stmt_capacity: factory.broker_stmt_capacity,
        });
        let valid_envs: std::collections::HashMap<_, _> = valid_cmd
            .get_envs()
            .filter_map(|(k, v)| {
                Some((
                    k.to_string_lossy().into_owned(),
                    v?.to_string_lossy().into_owned(),
                ))
            })
            .collect();
        assert!(valid_envs.contains_key("VERTEBRA_BROKER_SHM_FD"));
        assert_eq!(
            valid_envs
                .get("VERTEBRA_BROKER_POOL_SIZE")
                .map(String::as_str),
            Some("4")
        );
        assert_eq!(
            valid_envs
                .get("VERTEBRA_BROKER_MAX_OVERFLOW")
                .map(String::as_str),
            Some("2")
        );
        assert_eq!(
            valid_envs
                .get("VERTEBRA_BROKER_STMT_CAPACITY")
                .map(String::as_str),
            Some("1024")
        );
        assert_eq!(
            valid_envs.get(REALTIME_GRANTS_ENV).map(String::as_str),
            Some("grant-region:4096")
        );

        let child = spawn_dummy_child();
        let mut null_lc = WorkerLifecycle::new(
            child,
            factory.ring_pair(0),
            0,
            "app:app".into(),
            "python".into(),
        );
        null_lc.broker_shm_size = 4096;
        assert!(null_lc.broker_handle_string().is_none());

        let null_cmd = build_worker_command(WorkerSpawnSpec {
            worker_id: 0,
            ring_pair: &null_lc.ring_pair,
            app_path: &null_lc.app_path,
            python_bin: &null_lc.python_bin,
            realtime_grants_env: None,
            broker_handle: null_lc.broker_handle_string(),
            broker_shm_size: null_lc.broker_shm_size,
            broker_pool_size: null_lc.broker_pool_size,
            broker_max_overflow: null_lc.broker_max_overflow,
            broker_stmt_capacity: null_lc.broker_stmt_capacity,
        });
        let has_broker_fd = null_cmd
            .get_envs()
            .any(|(k, _)| k == "VERTEBRA_BROKER_SHM_FD");
        assert!(
            !has_broker_fd,
            "null/negative broker handle must not export VERTEBRA_BROKER_SHM_FD"
        );
    }

    #[test]
    fn factory_broker_colocates_statement_cache_and_reclaims_leases() {
        let mut factory = RingFactory::with_broker_config(1, RingPairConfig::default(), 4, 2, 1024)
            .expect("factory");
        assert_eq!(factory.broker_table().stmt_capacity(), 1024);
        let stmt_cache = factory
            .broker_table()
            .statement_cache()
            .expect("co-located statement cache");
        assert!(stmt_cache.insert(1, b"SELECT 1", 0, b"SELECT 1", b""));
        assert!(stmt_cache.lookup(1, b"SELECT 1").is_some());

        let child = spawn_dummy_child();
        let worker_pid = child.id();
        let lifecycle = WorkerLifecycle::new(
            child,
            factory.ring_pair(0),
            0,
            "app:app".into(),
            "python".into(),
        );
        factory.add_lifecycle(lifecycle);

        let _grant = factory
            .broker_table()
            .try_acquire(worker_pid, 60_000_000_000, 777)
            .expect("grant");
        assert_eq!(factory.broker_table().stats().active_leases, 1);
        assert_eq!(factory.lifecycles_mut()[0].reclaim_worker_leases(), 1);
        assert_eq!(factory.broker_table().stats().active_leases, 0);
    }

    #[test]
    fn embedded_worker_budgets_prevent_core_oversubscription() {
        assert_eq!(compute_embedded_worker_budgets(8, 4, Some(48)), (1, 2));
        assert_eq!(compute_embedded_worker_budgets(8, 8, Some(48)), (1, 1));
        assert_eq!(compute_embedded_worker_budgets(8, 4, Some(1)), (1, 1));
        assert_eq!(compute_embedded_worker_budgets(1, 1, Some(48)), (1, 1));
    }

    #[cfg(unix)]
    #[test]
    fn embedded_supervisor_initializes_inheritable_broker_table() {
        let sup = EmbeddedSupervisor::new(4, 8, 2, 128).expect("embedded supervisor");
        assert_eq!(sup.broker_table().pool_size(), 8);
        assert_eq!(sup.broker_table().max_overflow(), 2);
        assert_eq!(sup.broker_table().stmt_capacity(), 128);
        assert!(sup.broker_shm_fd >= 0);
        // SAFETY: `sup.broker_shm_fd` is non-negative and remains open in `sup` across this call.
        let flags = unsafe { libc::fcntl(sup.broker_shm_fd, libc::F_GETFD) };
        assert!(flags >= 0 && (flags & libc::FD_CLOEXEC) == 0);
    }

    #[cfg(unix)]
    #[test]
    fn shutdown_workers_waits_past_100ms_for_graceful_sigterm_exit() {
        use std::io::{BufRead, BufReader};
        use std::process::Stdio;
        use std::time::Duration;

        let marker = std::env::temp_dir().join(format!(
            "vtb-shutdown-graceful-{}-{}.txt",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        let _ = std::fs::remove_file(&marker);

        let script = format!(
            "trap 'sleep 0.25; printf done > \"{}\" ; exit 0' TERM; echo ready; while :; do sleep 0.05; done",
            marker.display()
        );
        let mut child = Command::new("/bin/sh")
            .arg("-c")
            .arg(&script)
            .stdout(Stdio::piped())
            .spawn()
            .expect("spawn graceful child");
        let stdout = child.stdout.take().expect("piped stdout");
        let mut line = String::new();
        BufReader::new(stdout)
            .read_line(&mut line)
            .expect("read ready line");
        assert_eq!(line.trim(), "ready");

        let mut children = vec![child];
        RingFactory::shutdown_workers(&mut children, Duration::from_secs(3));

        let written = std::fs::read_to_string(&marker).unwrap_or_default();
        let _ = std::fs::remove_file(&marker);
        assert_eq!(
            written, "done",
            "child should finish graceful SIGTERM handler beyond 100ms without SIGKILL"
        );
    }

    #[cfg(windows)]
    #[test]
    fn shutdown_workers_terminates_live_child() {
        use std::time::Duration;

        let child = Command::new("ping")
            .args(["-n", "10", "127.0.0.1"])
            .spawn()
            .expect("spawn live child");
        let mut children = vec![child];
        RingFactory::shutdown_workers(&mut children, Duration::from_millis(50));
        let status = children[0]
            .try_wait()
            .expect("try_wait after shutdown")
            .expect("child should be reaped");
        assert!(!status.success());
    }

    #[cfg(unix)]
    #[test]
    fn shutdown_workers_sigkills_unresponsive_child_after_timeout() {
        use std::io::{BufRead, BufReader};
        use std::process::Stdio;
        use std::time::Duration;

        let mut child = Command::new("/bin/sh")
            .arg("-c")
            .arg("trap '' TERM; echo ready; while :; do sleep 0.05; done")
            .stdout(Stdio::piped())
            .spawn()
            .expect("spawn unresponsive child");
        let stdout = child.stdout.take().expect("piped stdout");
        let mut line = String::new();
        BufReader::new(stdout)
            .read_line(&mut line)
            .expect("read ready line");
        assert_eq!(line.trim(), "ready");

        let mut children = vec![child];
        RingFactory::shutdown_workers(&mut children, Duration::from_millis(120));
        let status = children[0]
            .try_wait()
            .expect("try_wait after shutdown")
            .expect("child should be reaped");
        assert!(!status.success());
    }
}
