use std::ops::{Deref, DerefMut};
use std::time::Duration;

use tokio::time::Instant;

use super::PostgresConnection;
use crate::errors::PostgresError;

/// Non-renewing single-`Instant` command I/O budget computed at native operation reservation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CommandBudget(Option<Instant>);

impl CommandBudget {
    /// Construct an untimed [`CommandBudget`] (`None`).
    pub const fn untimed() -> Self {
        Self(None)
    }

    /// Wrap an explicit optional absolute [`Instant`].
    pub const fn from_deadline(deadline: Option<Instant>) -> Self {
        Self(deadline)
    }

    /// Validate an optional timeout in seconds before reserving session state or emitting wire bytes.
    ///
    /// Rejects `<= 0.0`, `NaN`, `+-infinity`, sub-nanosecond values that round to zero, and values
    /// overflowing [`Duration`] or [`Instant::checked_add`] with [`PostgresError::Interface`].
    pub fn validate_optional_seconds(
        timeout: Option<f64>,
    ) -> Result<Option<Duration>, PostgresError> {
        let Some(secs) = timeout else {
            return Ok(None);
        };
        if !secs.is_finite() || secs <= 0.0 {
            return Err(PostgresError::Interface(format!(
                "timeout must be a finite positive float (> 0.0), got {secs}"
            )));
        }
        let duration = Duration::try_from_secs_f64(secs).map_err(|_| {
            PostgresError::Interface(format!("timeout {secs} overflowed Duration bounds"))
        })?;
        if duration.is_zero() {
            return Err(PostgresError::Interface(format!(
                "timeout {secs} rounded down to a zero Duration"
            )));
        }
        if Instant::now().checked_add(duration).is_none() {
            return Err(PostgresError::Interface(format!(
                "timeout {secs} overflowed Instant deadline bounds"
            )));
        }
        Ok(Some(duration))
    }

    /// Compute one absolute non-renewing [`Instant`] once native operation reservation succeeds.
    pub fn start_from_duration(duration: Option<Duration>) -> Result<Self, PostgresError> {
        match duration {
            None => Ok(Self(None)),
            Some(dur) => Instant::now()
                .checked_add(dur)
                .map(|dl| Self(Some(dl)))
                .ok_or_else(|| {
                    PostgresError::Interface("timeout overflowed Instant deadline bounds".into())
                }),
        }
    }

    /// Return the underlying optional absolute [`Instant`].
    pub const fn deadline(&self) -> Option<Instant> {
        self.0
    }

    /// Return `true` when an explicit deadline was set and `Instant::now() >= deadline`.
    pub fn is_expired(&self) -> bool {
        self.0.is_some_and(|dl| Instant::now() >= dl)
    }
}

/// RAII guard scoping `PostgresConnection::active_deadline` to a single timed command and clearing
/// it automatically on return, error, panic, or task drop so subsequent calls and cancel cleanup
/// never inherit a stale deadline.
pub struct CommandDeadlineGuard<'a> {
    pub(super) conn: &'a mut PostgresConnection,
    pub(super) prev_deadline: Option<Instant>,
    pub(super) prev_defer_read_close: bool,
}

impl CommandDeadlineGuard<'_> {
    pub(crate) const fn wire_started(&self) -> bool {
        self.conn.deadline_wire_started
    }

    pub(crate) const fn timed_out(&self) -> bool {
        self.conn.deadline_timed_out
    }

    pub(crate) const fn write_uncertain(&self) -> bool {
        self.conn.deadline_write_uncertain
    }
}

impl Deref for CommandDeadlineGuard<'_> {
    type Target = PostgresConnection;

    fn deref(&self) -> &Self::Target {
        self.conn
    }
}

impl DerefMut for CommandDeadlineGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.conn
    }
}

impl Drop for CommandDeadlineGuard<'_> {
    fn drop(&mut self) {
        self.conn.active_deadline = self.prev_deadline;
        self.conn.defer_deadline_read_close = self.prev_defer_read_close;
    }
}
