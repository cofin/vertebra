//! Native telemetry, logging, and guard boosters backed by Rust primitives.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use pyo3::exceptions::{PyIOError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::pyclass::{PyTraverseError, PyVisit};
use pyo3::types::{PyBytes, PyDict, PyString};

use vertebra_core::logger::{AsyncLogCore, OverflowPolicy};
use vertebra_core::telemetry::W3cTraceContext;

#[derive(Clone)]
struct MemoryLogSink(Arc<Mutex<Vec<Vec<u8>>>>);

impl std::io::Write for MemoryLogSink {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let mut guard = self
            .0
            .lock()
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        guard.push(buf.to_vec());
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Dedicated log sink draining byte records off-GIL.
#[pyclass(name = "LogSink", frozen, immutable_type)]
pub struct LogSink {
    core: Option<AsyncLogCore>,
    memory_buf: Option<Arc<Mutex<Vec<Vec<u8>>>>>,
    overflow_policy: String,
    flush_interval_ms: u64,
    blocking: bool,
}

#[pymethods]
impl LogSink {
    #[new]
    #[pyo3(signature = (target="stdout", capacity=65536, overflow_policy="block", flush_interval_ms=100))]
    pub fn py_new(
        target: &str,
        capacity: usize,
        overflow_policy: &str,
        flush_interval_ms: u64,
    ) -> PyResult<Self> {
        let policy = match overflow_policy {
            "drop_oldest" | "drop-oldest" => OverflowPolicy::DropOldest,
            "drop_newest" | "drop-newest" => OverflowPolicy::DropNewest,
            "block" | "block_timeout" => OverflowPolicy::BlockTimeoutMs(5000),
            _ => OverflowPolicy::BlockTimeoutMs(5000),
        };
        let blocking = matches!(policy, OverflowPolicy::BlockTimeoutMs(_));
        let interval = Duration::from_millis(flush_interval_ms.max(1));

        let (core, memory_buf) = match target {
            "stdout" => (
                AsyncLogCore::spawn(capacity, policy, interval, std::io::stdout()),
                None,
            ),
            "stderr" => (
                AsyncLogCore::spawn(capacity, policy, interval, std::io::stderr()),
                None,
            ),
            "memory" => {
                let mem = Arc::new(Mutex::new(Vec::new()));
                let writer = MemoryLogSink(Arc::clone(&mem));
                (
                    AsyncLogCore::spawn(capacity, policy, interval, writer),
                    Some(mem),
                )
            }
            path => {
                let file = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)
                    .map_err(|e| {
                        PyIOError::new_err(format!("failed to open log file {path:?}: {e}"))
                    })?;
                (AsyncLogCore::spawn(capacity, policy, interval, file), None)
            }
        };

        Ok(Self {
            core: Some(core),
            memory_buf,
            overflow_policy: overflow_policy.to_string(),
            flush_interval_ms,
            blocking,
        })
    }

    pub fn emit(&self, py: Python<'_>, record: &[u8]) -> PyResult<()> {
        let Some(ref core) = self.core else {
            return Err(PyRuntimeError::new_err("logger is shut down"));
        };
        let slice = record;
        let success = if self.blocking {
            py.detach(|| core.write_bytes(slice))
        } else {
            core.write_bytes(slice)
        };
        if !success && self.overflow_policy == "block" {
            return Err(PyRuntimeError::new_err(
                "log queue full and timeout expired",
            ));
        }
        Ok(())
    }

    pub fn flush(&self, py: Python<'_>) -> PyResult<()> {
        let Some(ref core) = self.core else {
            return Ok(());
        };
        let timeout = Duration::from_millis(self.flush_interval_ms.saturating_mul(10).max(5_000));
        py.detach(|| {
            let _ = core.flush(timeout);
        });
        Ok(())
    }

    pub fn metrics(&self) -> (u64, u64, u64) {
        if let Some(ref core) = self.core {
            let q = core.queue();
            (
                q.metrics.enqueued.load(Ordering::Acquire),
                q.metrics.flushed.load(Ordering::Acquire),
                q.metrics.dropped.load(Ordering::Acquire),
            )
        } else {
            (0, 0, 0)
        }
    }

    pub fn len(&self) -> usize {
        if let Some(ref core) = self.core {
            core.queue().pending_len()
        } else {
            0
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn dropped_count(&self) -> u64 {
        if let Some(ref core) = self.core {
            core.queue().metrics.dropped.load(Ordering::Acquire)
        } else {
            0
        }
    }

    pub fn drain<'py>(&self, py: Python<'py>) -> PyResult<Vec<Bound<'py, PyBytes>>> {
        let _ = self.flush(py);
        if let Some(ref mem) = self.memory_buf {
            let mut lock = mem
                .lock()
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
            let items: Vec<Bound<'py, PyBytes>> =
                lock.drain(..).map(|b| PyBytes::new(py, &b)).collect();
            Ok(items)
        } else {
            Ok(Vec::new())
        }
    }
}

/// Zero-overhead W3C traceparent parser.
#[pyfunction]
pub fn parse_traceparent(header: &str) -> Option<(String, String, u8)> {
    let ctx = W3cTraceContext::parse_traceparent(header)?;
    let mut trace_id = String::with_capacity(32);
    for b in ctx.trace_id {
        let _ = write!(trace_id, "{:02x}", b);
    }
    let mut span_id = String::with_capacity(16);
    for b in ctx.span_id {
        let _ = write!(span_id, "{:02x}", b);
    }
    Some((trace_id, span_id, ctx.trace_flags))
}

/// Zero-overhead W3C traceparent formatter.
#[pyfunction]
pub fn format_traceparent(trace_id: &str, span_id: &str, trace_flags: u8) -> String {
    format!("00-{trace_id}-{span_id}-{trace_flags:02x}")
}

/// High-performance UTF-8 safe SQL statement sanitizer.
///
/// Preserves UTF-8 multi-byte characters and collapses `IN (...)` and `VALUES (...)` lists.
#[pyfunction]
pub fn sanitize_sql(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let bytes = sql.as_bytes();
    let mut span_start = 0;
    let mut i = 0;

    while i < bytes.len() {
        let is_word_boundary =
            i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');

        if is_word_boundary {
            // Check for IN (
            if i + 2 <= bytes.len() && bytes[i..i + 2].eq_ignore_ascii_case(b"IN") {
                let mut j = i + 2;
                while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                    j += 1;
                }
                if j < bytes.len() && bytes[j] == b'(' {
                    let mut depth = 1usize;
                    let mut k = j + 1;
                    while k < bytes.len() && depth > 0 {
                        if bytes[k] == b'(' {
                            depth += 1;
                        } else if bytes[k] == b')' {
                            depth -= 1;
                        }
                        k += 1;
                    }
                    if depth == 0 {
                        out.push_str(&sql[span_start..i]);
                        out.push_str("IN (?)");
                        i = k;
                        span_start = i;
                        continue;
                    }
                }
            }

            // Check for VALUES (
            if i + 6 <= bytes.len() && bytes[i..i + 6].eq_ignore_ascii_case(b"VALUES") {
                let mut j = i + 6;
                while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                    j += 1;
                }
                if j < bytes.len() && bytes[j] == b'(' {
                    let mut depth = 1usize;
                    let mut k = j + 1;
                    while k < bytes.len() && depth > 0 {
                        if bytes[k] == b'(' {
                            depth += 1;
                        } else if bytes[k] == b')' {
                            depth -= 1;
                        }
                        k += 1;
                    }
                    if depth == 0 {
                        // Collapse consecutive value tuples if present: VALUES (1, 2), (3, 4)
                        loop {
                            let mut next_j = k;
                            while next_j < bytes.len() && bytes[next_j].is_ascii_whitespace() {
                                next_j += 1;
                            }
                            if next_j < bytes.len() && bytes[next_j] == b',' {
                                let mut tuple_j = next_j + 1;
                                while tuple_j < bytes.len() && bytes[tuple_j].is_ascii_whitespace()
                                {
                                    tuple_j += 1;
                                }
                                if tuple_j < bytes.len() && bytes[tuple_j] == b'(' {
                                    let mut next_depth = 1usize;
                                    let mut next_k = tuple_j + 1;
                                    while next_k < bytes.len() && next_depth > 0 {
                                        if bytes[next_k] == b'(' {
                                            next_depth += 1;
                                        } else if bytes[next_k] == b')' {
                                            next_depth -= 1;
                                        }
                                        next_k += 1;
                                    }
                                    if next_depth == 0 {
                                        k = next_k;
                                        continue;
                                    }
                                }
                            }
                            break;
                        }
                        out.push_str(&sql[span_start..i]);
                        out.push_str("VALUES (?)");
                        i = k;
                        span_start = i;
                        continue;
                    }
                }
            }
        }

        i += 1;
    }

    if span_start < sql.len() {
        out.push_str(&sql[span_start..]);
    }

    out
}

/// HS256 JWT validator executing in Rust.
#[pyclass(name = "JWTGuard", frozen, immutable_type)]
pub struct JWTGuard {
    secret: Vec<u8>,
    leeway_secs: u64,
}

#[pymethods]
impl JWTGuard {
    #[new]
    #[pyo3(signature = (secret, leeway_secs=60))]
    pub fn py_new(secret: &[u8], leeway_secs: u64) -> PyResult<Self> {
        if secret.is_empty() {
            return Err(PyValueError::new_err("JWT secret must not be empty"));
        }
        Ok(Self {
            secret: secret.to_vec(),
            leeway_secs,
        })
    }

    /// Verify the signature, `exp`, and `nbf` of `token` and return its claims as JSON.
    ///
    /// The `aud` and `iss` claims are returned unchecked; the caller compares them with the
    /// audience and issuer it expects.
    pub fn validate(&self, token: &str) -> PyResult<String> {
        let mut validation = jsonwebtoken::Validation::new(jsonwebtoken::Algorithm::HS256);
        validation.leeway = self.leeway_secs;
        validation.validate_exp = true;
        validation.validate_nbf = true;
        validation.validate_aud = false;
        let decoding_key = jsonwebtoken::DecodingKey::from_secret(&self.secret)
            .map_err(|e| PyValueError::new_err(format!("invalid JWT: {e}")))?;
        let token_data =
            jsonwebtoken::decode::<serde_json::Value>(token, &decoding_key, &validation)
                .map_err(|e| PyValueError::new_err(format!("invalid JWT: {e}")))?;
        serde_json::to_string(&token_data.claims)
            .map_err(|e| PyRuntimeError::new_err(format!("failed to serialize claims: {e}")))
    }
}

#[cfg(test)]
const DEFAULT_RATE_LIMITER_MAX_KEYS: usize = 65_536;

/// Token bucket rate limiter executing in Rust with bounded key storage.
#[pyclass(name = "RateLimiter", frozen, immutable_type)]
pub struct RateLimiter {
    capacity: f64,
    refill_rate_per_sec: f64,
    max_keys: usize,
    buckets: Mutex<HashMap<String, (f64, Instant)>>,
}

#[pymethods]
impl RateLimiter {
    #[new]
    #[pyo3(signature = (capacity, refill_rate_per_sec, max_keys=65536))]
    pub fn py_new(capacity: u64, refill_rate_per_sec: f64, max_keys: usize) -> PyResult<Self> {
        let cap_f = capacity as f64;
        if capacity == 0 || !cap_f.is_finite() || cap_f <= 0.0 {
            return Err(PyValueError::new_err("capacity must be finite and > 0"));
        }
        if !refill_rate_per_sec.is_finite() || refill_rate_per_sec < 0.0 {
            return Err(PyValueError::new_err(
                "refill_rate_per_sec must be finite and >= 0.0",
            ));
        }
        if max_keys == 0 {
            return Err(PyValueError::new_err("max_keys must be > 0"));
        }
        Ok(Self {
            capacity: cap_f,
            refill_rate_per_sec,
            max_keys,
            buckets: Mutex::new(HashMap::new()),
        })
    }

    #[pyo3(signature = (key, tokens=1))]
    pub fn acquire(&self, key: &str, tokens: u64) -> bool {
        let needed = tokens as f64;
        if self.capacity < needed {
            return false;
        }
        let now = Instant::now();
        let mut buckets = self
            .buckets
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some((current_tokens, last_refill)) = buckets.get_mut(key) {
            let elapsed = now.duration_since(*last_refill).as_secs_f64();
            if elapsed > 0.0 {
                let refilled = elapsed * self.refill_rate_per_sec;
                *current_tokens = (*current_tokens + refilled).min(self.capacity);
                *last_refill = now;
            }
            if *current_tokens >= needed {
                *current_tokens -= needed;
                return true;
            }
            return false;
        }
        if buckets.len() >= self.max_keys {
            if self.refill_rate_per_sec > 0.0 {
                let cap = self.capacity;
                let rate = self.refill_rate_per_sec;
                buckets.retain(|_, (toks, last)| {
                    let elapsed = now.duration_since(*last).as_secs_f64();
                    *toks + elapsed * rate < cap
                });
            }
            if buckets.len() >= self.max_keys
                && let Some(oldest_key) = buckets
                    .iter()
                    .min_by_key(|(_, (_, last))| *last)
                    .map(|(k, _)| k.clone())
            {
                buckets.remove(&oldest_key);
            }
        }
        buckets.insert(key.to_string(), (self.capacity - needed, now));
        true
    }

    /// Return the integer number of tokens currently available for `key` without consuming any.
    pub fn remaining(&self, key: &str) -> u64 {
        self.current_tokens(key).max(0.0).floor() as u64
    }

    /// Return seconds until `tokens` are available for `key`, or `inf` when refill is disabled.
    #[pyo3(signature = (key, tokens=1))]
    pub fn reset_after(&self, key: &str, tokens: u64) -> f64 {
        if tokens == 0 {
            return 0.0;
        }
        let needed = tokens as f64;
        let current = self.current_tokens(key);
        let deficit = needed - current;
        if deficit <= 0.0 {
            return 0.0;
        }
        if self.refill_rate_per_sec <= 0.0 {
            return f64::INFINITY;
        }
        deficit / self.refill_rate_per_sec
    }
}

impl RateLimiter {
    fn current_tokens(&self, key: &str) -> f64 {
        let buckets = self
            .buckets
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(&(stored_tokens, last_refill)) = buckets.get(key) else {
            return self.capacity;
        };
        let elapsed = Instant::now()
            .saturating_duration_since(last_refill)
            .as_secs_f64();
        (stored_tokens + elapsed * self.refill_rate_per_sec).min(self.capacity)
    }
}

const HEX: &[u8; 16] = b"0123456789abcdef";

/// Fill `N` bytes from the fork-safe core id generator, redrawing any all-zero id.
///
/// W3C trace context forbids all-zero trace and span ids, so each `id_len`-byte id in the
/// buffer is redrawn until it has a nonzero byte.
fn random_ids<const N: usize>(id_lens: &[usize]) -> [u8; N] {
    let mut bytes = [0u8; N];
    vertebra_core::id::fill_fast_random(&mut bytes);
    let mut start = 0;
    for len in id_lens {
        let id = &mut bytes[start..start + len];
        while id.iter().all(|byte| *byte == 0) {
            vertebra_core::id::fill_fast_random(id);
        }
        start += len;
    }
    bytes
}

fn hex_into(bytes: &[u8], out: &mut [u8]) {
    for (index, byte) in bytes.iter().enumerate() {
        out[index * 2] = HEX[(byte >> 4) as usize];
        out[index * 2 + 1] = HEX[(byte & 0x0f) as usize];
    }
}

fn hex_string<'py>(py: Python<'py>, bytes: &[u8]) -> Bound<'py, PyString> {
    let mut buffer = [0u8; 32];
    let out = &mut buffer[..bytes.len() * 2];
    hex_into(bytes, out);
    PyString::new(py, std::str::from_utf8(out).unwrap_or_default())
}

/// Report whether a header mapping may carry a W3C trace parent.
///
/// For a `dict` it is true only when a key equals `traceparent` or `x-traceparent` ignoring ASCII
/// case. Any other mapping returns true, so the caller runs its full parser.
#[pyfunction]
pub fn has_trace_header(headers: &Bound<'_, PyAny>) -> bool {
    let Ok(dict) = headers.cast::<PyDict>() else {
        return true;
    };
    for key in dict.keys() {
        let Ok(text) = key.cast::<PyString>() else {
            return true;
        };
        let Ok(name) = text.to_str() else {
            return true;
        };
        if (name.len() == 11 && name.eq_ignore_ascii_case("traceparent"))
            || (name.len() == 13 && name.eq_ignore_ascii_case("x-traceparent"))
        {
            return true;
        }
    }
    false
}

/// Return a new random W3C span id: 16 lowercase hex digits, never all zero.
#[pyfunction]
pub fn new_span_id(py: Python<'_>) -> Bound<'_, PyString> {
    hex_string(py, &random_ids::<8>(&[8]))
}

/// Return a new random W3C trace id (32 hex digits) and span id (16 hex digits), never all zero.
#[pyfunction]
pub fn new_trace_ids(py: Python<'_>) -> (Bound<'_, PyString>, Bound<'_, PyString>) {
    let bytes = random_ids::<24>(&[16, 8]);
    (hex_string(py, &bytes[..16]), hex_string(py, &bytes[16..]))
}

/// Bounded ring of completed span records shared across threads.
///
/// Records are stored as the Python objects passed to `push`; the oldest record is dropped when the
/// ring is full.
#[pyclass(name = "SpanBuffer", frozen)]
pub struct SpanBuffer {
    capacity: usize,
    records: Mutex<std::collections::VecDeque<Py<PyAny>>>,
}

#[pymethods]
impl SpanBuffer {
    #[new]
    #[pyo3(signature = (capacity=4096))]
    pub fn py_new(capacity: usize) -> Self {
        let capacity = capacity.max(1);
        Self {
            capacity,
            records: Mutex::new(std::collections::VecDeque::with_capacity(
                capacity.min(4096),
            )),
        }
    }

    /// Maximum number of records kept.
    #[getter]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Append one record, dropping the oldest when the ring is full.
    pub fn push(&self, record: Py<PyAny>) -> PyResult<()> {
        let evicted = {
            let mut records = self.lock()?;
            let evicted = if records.len() >= self.capacity {
                records.pop_front()
            } else {
                None
            };
            records.push_back(record);
            evicted
        };
        drop(evicted);
        Ok(())
    }

    /// Return every record, oldest first, without removing them.
    pub fn snapshot(&self, py: Python<'_>) -> PyResult<Vec<Py<PyAny>>> {
        Ok(self
            .lock()?
            .iter()
            .map(|record| record.clone_ref(py))
            .collect())
    }

    /// Remove and return every record, oldest first.
    pub fn drain(&self) -> PyResult<Vec<Py<PyAny>>> {
        Ok(self.lock()?.drain(..).collect())
    }

    pub fn __len__(&self) -> PyResult<usize> {
        Ok(self.lock()?.len())
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        if let Ok(records) = self.records.try_lock() {
            for record in records.iter() {
                visit.call(record)?;
            }
        }
        Ok(())
    }

    fn __clear__(&self) {
        let drained: Vec<Py<PyAny>> = {
            let mut records = self
                .records
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            records.drain(..).collect()
        };
        drop(drained);
    }
}

impl SpanBuffer {
    fn lock(&self) -> PyResult<std::sync::MutexGuard<'_, std::collections::VecDeque<Py<PyAny>>>> {
        self.records
            .lock()
            .map_err(|error| PyRuntimeError::new_err(error.to_string()))
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn test_random_ids_are_nonzero_and_distinct() {
        let first = random_ids::<24>(&[16, 8]);
        let second = random_ids::<24>(&[16, 8]);
        for ids in [&first, &second] {
            assert!(ids[..16].iter().any(|byte| *byte != 0));
            assert!(ids[16..].iter().any(|byte| *byte != 0));
        }
        assert_ne!(first, second);
        let mut out = [0u8; 16];
        hex_into(&[0x00, 0xff, 0x10, 0xab, 0x00, 0x00, 0x00, 0x01], &mut out);
        assert_eq!(&out, b"00ff10ab00000001");
    }

    use super::*;

    #[test]
    fn test_sanitize_sql_utf8_join_values() {
        let sql = "SELECT /* café */ * FROM t JOIN (SELECT 1) j ON t.id = j.id WHERE x IN (1, 2) AND y VALUES ('a', 42)";
        let sanitized = sanitize_sql(sql);
        assert_eq!(
            sanitized,
            "SELECT /* café */ * FROM t JOIN (SELECT 1) j ON t.id = j.id WHERE x IN (?) AND y VALUES (?)"
        );
    }

    #[test]
    fn test_sanitize_sql_multiple_values_tuples() {
        let sql = "INSERT INTO users (id, name) VALUES (1, 'alice'), (2, 'bob')";
        let sanitized = sanitize_sql(sql);
        assert_eq!(sanitized, "INSERT INTO users (id, name) VALUES (?)");
    }

    #[test]
    fn test_rate_limiter() {
        let limiter = RateLimiter::py_new(2, 0.0, DEFAULT_RATE_LIMITER_MAX_KEYS).unwrap();
        assert!(limiter.acquire("ip", 1));
        assert!(limiter.acquire("ip", 1));
        assert!(!limiter.acquire("ip", 1));
    }

    #[test]
    fn test_rate_limiter_validation_and_eviction() {
        Python::attach(|py| {
            let err = JWTGuard::py_new(b"", 60)
                .err()
                .expect("expected ValueError for empty secret");
            assert!(err.is_instance_of::<PyValueError>(py));
            assert!(
                RateLimiter::py_new(0, 1.0, 10)
                    .err()
                    .expect("expected ValueError")
                    .is_instance_of::<PyValueError>(py)
            );
            assert!(
                RateLimiter::py_new(1, -0.5, 10)
                    .err()
                    .expect("expected ValueError")
                    .is_instance_of::<PyValueError>(py)
            );
            assert!(
                RateLimiter::py_new(1, f64::NAN, 10)
                    .err()
                    .expect("expected ValueError")
                    .is_instance_of::<PyValueError>(py)
            );
            assert!(
                RateLimiter::py_new(1, f64::INFINITY, 10)
                    .err()
                    .expect("expected ValueError")
                    .is_instance_of::<PyValueError>(py)
            );
            assert!(
                RateLimiter::py_new(1, 1.0, 0)
                    .err()
                    .expect("expected ValueError")
                    .is_instance_of::<PyValueError>(py)
            );
        });

        let limiter = RateLimiter::py_new(1, 0.0, 2).unwrap();
        assert!(limiter.acquire("k1", 1));
        assert!(limiter.acquire("k2", 1));
        assert!(limiter.acquire("k3", 1));
        assert_eq!(limiter.buckets.lock().unwrap().len(), 2);
    }

    #[test]
    fn test_rate_limiter_remaining_and_reset_after() {
        let limiter = RateLimiter::py_new(5, 2.0, DEFAULT_RATE_LIMITER_MAX_KEYS).unwrap();

        // Unknown key reports full capacity and zero wait without creating a bucket entry.
        assert_eq!(limiter.remaining("new"), 5);
        assert_eq!(limiter.reset_after("new", 1), 0.0);
        assert_eq!(limiter.reset_after("new", 5), 0.0);
        assert_eq!(limiter.reset_after("new", 0), 0.0);
        assert!(limiter.buckets.lock().unwrap().is_empty());

        // Partially depleted bucket reflects remaining tokens and deficit wait.
        assert!(limiter.acquire("k1", 3));
        assert_eq!(limiter.remaining("k1"), 2);
        assert_eq!(limiter.reset_after("k1", 1), 0.0);
        assert_eq!(limiter.reset_after("k1", 2), 0.0);
        let partial_wait = limiter.reset_after("k1", 4);
        assert!(
            partial_wait > 0.5 && partial_wait <= 1.0,
            "expected wait in (0.5, 1.0], got {partial_wait}"
        );

        // Fully depleted bucket reports 0 remaining, ~0.5s for 1 token, and 0.0 for 0 tokens.
        assert!(limiter.acquire("k1", 2));
        assert_eq!(limiter.remaining("k1"), 0);
        assert_eq!(limiter.reset_after("k1", 0), 0.0);
        let depleted_wait = limiter.reset_after("k1", 1);
        assert!(
            depleted_wait > 0.25 && depleted_wait <= 0.5,
            "expected wait in (0.25, 0.5], got {depleted_wait}"
        );

        // Post-refill recovery after 1s at 2.0 tokens/sec restores 2 tokens without consuming.
        {
            let mut buckets = limiter.buckets.lock().unwrap();
            let entry = buckets.get_mut("k1").unwrap();
            entry.0 = 0.0;
            entry.1 = Instant::now() - Duration::from_secs(1);
        }
        assert_eq!(limiter.remaining("k1"), 2);
        assert_eq!(limiter.reset_after("k1", 1), 0.0);
        assert_eq!(limiter.reset_after("k1", 2), 0.0);
        let recovered_wait = limiter.reset_after("k1", 3);
        assert!(
            recovered_wait > 0.0 && recovered_wait <= 0.5,
            "expected wait in (0.0, 0.5], got {recovered_wait}"
        );

        // Refill is capped at capacity after extended idle time.
        {
            let mut buckets = limiter.buckets.lock().unwrap();
            let entry = buckets.get_mut("k1").unwrap();
            entry.0 = 0.0;
            entry.1 = Instant::now() - Duration::from_secs(10);
        }
        assert_eq!(limiter.remaining("k1"), 5);
        assert_eq!(limiter.reset_after("k1", 5), 0.0);
    }

    #[test]
    fn test_rate_limiter_zero_refill_rate_introspection() {
        let limiter = RateLimiter::py_new(2, 0.0, DEFAULT_RATE_LIMITER_MAX_KEYS).unwrap();

        assert_eq!(limiter.remaining("z"), 2);
        assert_eq!(limiter.reset_after("z", 1), 0.0);

        assert!(limiter.acquire("z", 1));
        assert_eq!(limiter.remaining("z"), 1);
        assert_eq!(limiter.reset_after("z", 1), 0.0);
        let over_wait = limiter.reset_after("z", 2);
        assert!(!over_wait.is_nan());
        assert_eq!(over_wait, f64::INFINITY);

        assert!(limiter.acquire("z", 1));
        assert_eq!(limiter.remaining("z"), 0);
        assert_eq!(limiter.reset_after("z", 0), 0.0);
        let depleted_wait = limiter.reset_after("z", 1);
        assert!(!depleted_wait.is_nan());
        assert_eq!(depleted_wait, f64::INFINITY);
    }

    #[test]
    fn test_rate_limiter_introspection_recovers_from_poisoned_mutex() {
        let limiter = Arc::new(RateLimiter::py_new(3, 1.0, DEFAULT_RATE_LIMITER_MAX_KEYS).unwrap());
        assert!(limiter.acquire("p", 1));

        let poisoned = Arc::clone(&limiter);
        let _ = std::thread::spawn(move || {
            let _guard = poisoned.buckets.lock().unwrap();
            panic!("intentional poison");
        })
        .join();

        assert!(limiter.buckets.is_poisoned());
        assert_eq!(limiter.remaining("p"), 2);
        assert_eq!(limiter.reset_after("p", 1), 0.0);
        assert_eq!(limiter.remaining("unknown"), 3);
    }
}
