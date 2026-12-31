use std::net::{Shutdown, TcpStream};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use vertebra_db::py_cursor::lock_state;

use crate::config::OracleClientConfig;
use crate::dialer::connect_oracledb;
use crate::errors::OracleError;

const BIT_IN_FLIGHT: u8 = 0b01;
const BIT_CANCELLED: u8 = 0b10;

pub(crate) type BreakCallback = Arc<dyn Fn() + Send + Sync>;

/// Build an out-of-band break callback that cancels active SQL/PLSQL on `(sid, serial)` via a helper session.
pub(crate) fn spawn_cancel_sql_callback(
    cfg: Arc<OracleClientConfig>,
    sid: usize,
    serial: usize,
    fallback_socket: Option<Arc<TcpStream>>,
) -> BreakCallback {
    Arc::new(move || {
        let cfg = Arc::clone(&cfg);
        let fallback = fallback_socket.clone();
        let _ = thread::Builder::new()
            .name("vtb-ora-break".to_owned())
            .spawn(move || {
                let mut cancel_cfg = (*cfg).clone();
                cancel_cfg.cclass = None;
                cancel_cfg.connection_tag = None;
                cancel_cfg.call_timeout_ms = Some(3_000);
                let mut cancelled_server_side = false;
                if let Ok(mut helper) = connect_oracledb(&cancel_cfg) {
                    let cancel_sql = format!("ALTER SYSTEM CANCEL SQL '{sid}, {serial}'");
                    if helper.execute(&cancel_sql, &[]).is_ok() {
                        cancelled_server_side = true;
                    }
                    let _ = helper.close();
                }
                if !cancelled_server_side && let Some(ref sock) = fallback {
                    let _ = sock.shutdown(Shutdown::Both);
                }
            });
    })
}

/// Out-of-band cancellation handle shared between the caller and the worker thread.
pub struct OracleBreakHandle {
    state: AtomicU8,
    wait_lock: Mutex<()>,
    wait_cvar: Condvar,
    callback: Mutex<Option<BreakCallback>>,
}

impl Default for OracleBreakHandle {
    fn default() -> Self {
        Self::new()
    }
}

impl OracleBreakHandle {
    /// Construct a new idle [`OracleBreakHandle`].
    #[must_use]
    pub fn new() -> Self {
        Self {
            state: AtomicU8::new(0),
            wait_lock: Mutex::new(()),
            wait_cvar: Condvar::new(),
            callback: Mutex::new(None),
        }
    }

    /// Register an optional out-of-band break callback invoked when [`Self::break_execution`] fires.
    pub fn set_callback(&self, cb: Option<BreakCallback>) {
        let mut guard = lock_state(&self.callback);
        *guard = cb;
    }

    /// Arm the break handle before dispatching an operation to the worker thread.
    pub fn begin_operation(&self) {
        self.state.store(BIT_IN_FLIGHT, Ordering::SeqCst);
    }

    /// Disarm the break handle when an operation completes on the worker thread.
    pub fn end_operation(&self) {
        self.state.store(0, Ordering::SeqCst);
    }

    /// Trigger an out-of-band `break_execution()` if an operation is currently in flight.
    pub fn break_execution(&self) {
        loop {
            let cur = self.state.load(Ordering::Acquire);
            if (cur & BIT_IN_FLIGHT) == 0 {
                return;
            }
            if (cur & BIT_CANCELLED) != 0 {
                break;
            }
            if self
                .state
                .compare_exchange_weak(
                    cur,
                    cur | BIT_CANCELLED,
                    Ordering::SeqCst,
                    Ordering::Acquire,
                )
                .is_ok()
            {
                break;
            }
        }
        {
            let _guard = lock_state(&self.wait_lock);
            self.wait_cvar.notify_all();
        }
        let cb = lock_state(&self.callback).clone();
        if let Some(f) = cb {
            f();
        }
    }

    /// Return `true` if the active operation has been cancelled.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        (self.state.load(Ordering::Acquire) & BIT_CANCELLED) != 0
    }

    #[cfg(test)]
    pub(crate) fn is_in_flight(&self) -> bool {
        (self.state.load(Ordering::Acquire) & BIT_IN_FLIGHT) != 0
    }

    /// Consume any pending cancellation flag and return `Err(ORA-01013)` if set.
    pub fn check_cancelled(&self) -> Result<(), OracleError> {
        if (self.state.fetch_and(!BIT_CANCELLED, Ordering::AcqRel) & BIT_CANCELLED) != 0 {
            return Err(OracleError::Server {
                code: 1013,
                message: "ORA-01013: user requested cancel of current operation".to_owned(),
            });
        }
        Ok(())
    }

    /// Wait up to `duration` or abort immediately with `ORA-01013` if [`Self::break_execution`] is called.
    pub fn wait_or_cancelled(&self, duration: Duration) -> Result<(), OracleError> {
        let start = Instant::now();
        let mut guard = lock_state(&self.wait_lock);
        loop {
            if (self.state.fetch_and(!BIT_CANCELLED, Ordering::AcqRel) & BIT_CANCELLED) != 0 {
                return Err(OracleError::Server {
                    code: 1013,
                    message: "ORA-01013: user requested cancel of current operation".to_owned(),
                });
            }
            let elapsed = start.elapsed();
            if elapsed >= duration {
                return Ok(());
            }
            let remaining = duration.saturating_sub(elapsed);
            let (next_guard, _) = self
                .wait_cvar
                .wait_timeout(guard, remaining)
                .unwrap_or_else(|e| e.into_inner());
            guard = next_guard;
        }
    }
}
