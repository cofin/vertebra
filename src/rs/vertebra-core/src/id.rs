//! High-throughput RFC 9562 UUIDv4, monotonic UUIDv7, and URL-safe NanoID generation.

use std::cell::RefCell;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

const HEX_LOWER: &[u8; 16] = b"0123456789abcdef";
const NANOID_ALPHABET: &[u8; 64] =
    b"_-0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
const ENTROPY_POOL_BYTES: usize = 256;

static UUID7_STATE: AtomicU64 = AtomicU64::new(0);
static FORK_GENERATION: AtomicU64 = AtomicU64::new(0);

#[cfg(unix)]
static FORK_HOOK_REGISTERED: std::sync::Once = std::sync::Once::new();

#[cfg(unix)]
extern "C" fn on_child_fork() {
    FORK_GENERATION.fetch_add(1, Ordering::Relaxed);
}

#[cfg(unix)]
fn ensure_fork_hook_registered() {
    FORK_HOOK_REGISTERED.call_once(|| {
        // SAFETY: `on_child_fork` only calls `AtomicU64::fetch_add` (async-signal-safe), and
        // `pthread_atfork` registers the child reseed hook once via `std::sync::Once`.
        let _ = unsafe { libc::pthread_atfork(None, None, Some(on_child_fork)) };
    });
}

#[cfg(not(unix))]
fn ensure_fork_hook_registered() {}

struct EntropyPool {
    buf: [u8; ENTROPY_POOL_BYTES],
    pos: usize,
    generation: u64,
}

impl EntropyPool {
    fn new() -> Self {
        ensure_fork_hook_registered();
        let mut pool = Self {
            buf: [0u8; ENTROPY_POOL_BYTES],
            pos: ENTROPY_POOL_BYTES,
            generation: FORK_GENERATION.load(Ordering::Relaxed),
        };
        pool.refill();
        pool
    }

    fn refill(&mut self) {
        fill_os_random(&mut self.buf);
        self.pos = 0;
        self.generation = FORK_GENERATION.load(Ordering::Relaxed);
    }

    #[inline]
    fn fill_bytes(&mut self, dest: &mut [u8]) {
        if self.generation != FORK_GENERATION.load(Ordering::Relaxed) {
            self.refill();
        }
        let mut offset = 0;
        while offset < dest.len() {
            if self.pos >= ENTROPY_POOL_BYTES {
                self.refill();
            }
            let available = ENTROPY_POOL_BYTES - self.pos;
            let needed = dest.len() - offset;
            let copy_len = available.min(needed);
            dest[offset..offset + copy_len]
                .copy_from_slice(&self.buf[self.pos..self.pos + copy_len]);
            self.pos += copy_len;
            offset += copy_len;
        }
    }

    #[inline]
    fn next_u16(&mut self) -> u16 {
        let mut bytes = [0u8; 2];
        self.fill_bytes(&mut bytes);
        u16::from_le_bytes(bytes)
    }

    #[inline]
    fn next_u64(&mut self) -> u64 {
        let mut bytes = [0u8; 8];
        self.fill_bytes(&mut bytes);
        u64::from_le_bytes(bytes)
    }

    #[inline]
    fn next_u128(&mut self) -> u128 {
        let mut bytes = [0u8; 16];
        self.fill_bytes(&mut bytes);
        u128::from_be_bytes(bytes)
    }
}

/// Per-thread xoshiro256++ state seeded from [`EntropyPool`] and reseeded after `fork`.
struct FastRng {
    state: [u64; 4],
    generation: u64,
}

impl FastRng {
    fn seeded() -> Self {
        let generation = FORK_GENERATION.load(Ordering::Relaxed);
        let mut bytes = [0u8; 32];
        fill_random(&mut bytes);
        let (chunks, _) = bytes.as_chunks::<8>();
        let mut state = [0u64; 4];
        for (word, chunk) in state.iter_mut().zip(chunks) {
            *word = u64::from_le_bytes(*chunk);
        }
        if state.iter().all(|word| *word == 0) {
            state[0] = 0x9e37_79b9_7f4a_7c15;
        }
        Self { state, generation }
    }

    #[inline]
    fn next_u64(&mut self) -> u64 {
        let s = &mut self.state;
        let result = s[0].wrapping_add(s[3]).rotate_left(23).wrapping_add(s[0]);
        let t = s[1] << 17;
        s[2] ^= s[0];
        s[3] ^= s[1];
        s[1] ^= s[2];
        s[0] ^= s[3];
        s[2] ^= t;
        s[3] = s[3].rotate_left(45);
        result
    }
}

thread_local! {
    static THREAD_ENTROPY: RefCell<EntropyPool> = RefCell::new(EntropyPool::new());
    static THREAD_FAST_RNG: RefCell<Option<FastRng>> = const { RefCell::new(None) };
}

fn fill_os_random(dest: &mut [u8]) {
    getrandom::fill(dest)
        .unwrap_or_else(|e| panic!("vertebra-core: OS entropy source unavailable: {e}"));
}

/// Fill `dest` from the calling thread's OS-seeded entropy pool.
///
/// The pool reseeds after `fork`, so a child process never repeats its parent's bytes.
#[inline]
pub fn fill_random(dest: &mut [u8]) {
    THREAD_ENTROPY.with(|pool| pool.borrow_mut().fill_bytes(dest));
}

/// Fill `dest` from a per-thread non-cryptographic generator seeded by [`fill_random`].
///
/// Each OS entropy read costs about a microsecond, so ids minted on every request, such as W3C
/// trace and span ids, draw from this xoshiro256++ stream instead. The generator reseeds from the
/// entropy pool after `fork`, so a child process never repeats its parent's output. Use
/// [`fill_random`] for anything that must be unpredictable.
#[inline]
pub fn fill_fast_random(dest: &mut [u8]) {
    THREAD_FAST_RNG.with(|cell| {
        let mut slot = cell.borrow_mut();
        let generation = FORK_GENERATION.load(Ordering::Relaxed);
        let rng = match slot.as_mut() {
            Some(rng) if rng.generation == generation => rng,
            _ => slot.insert(FastRng::seeded()),
        };
        for chunk in dest.chunks_mut(8) {
            let word = rng.next_u64().to_le_bytes();
            chunk.copy_from_slice(&word[..chunk.len()]);
        }
    });
}

/// Generate an RFC 9562 Version 4 UUID as a 128-bit integer.
#[inline]
pub fn uuid4_u128() -> u128 {
    let raw = THREAD_ENTROPY.with(|pool| pool.borrow_mut().next_u128());
    (raw & !(0xF000_u128 << 64) & !(0xC000_u128 << 48)) | (0x4000_u128 << 64) | (0x8000_u128 << 48)
}

/// Generate an RFC 9562 Version 4 UUID formatted as a 36-character hyphenated lowercase string.
#[inline]
pub fn uuid4_str() -> String {
    format_uuid_hyphenated(uuid4_u128())
}

/// Generate an RFC 9562 Version 4 UUID formatted as a 32-character lowercase hexadecimal string.
#[inline]
pub fn uuid4_hex() -> String {
    format_uuid_hex(uuid4_u128())
}

/// Generate a monotonically ordered RFC 9562 Version 7 UUID as a 128-bit integer.
#[inline]
pub fn uuid7_u128() -> u128 {
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
        & 0x0000_FFFF_FFFF_FFFF;

    let (rand_seq, rand_b) = THREAD_ENTROPY.with(|pool| {
        let mut p = pool.borrow_mut();
        (p.next_u16() & 0x03FF, p.next_u64())
    });

    let mut prev = UUID7_STATE.load(Ordering::Relaxed);
    let (ts_ms, seq) = loop {
        let prev_ts = prev >> 12;
        let prev_seq = prev & 0x0FFF;
        let (next_ts, next_seq) = if now_ms > prev_ts {
            (now_ms, u64::from(rand_seq))
        } else if prev_seq < 0x0FFF {
            (prev_ts, prev_seq + 1)
        } else {
            (prev_ts + 1, 0)
        };
        let next_state = (next_ts << 12) | next_seq;
        match UUID7_STATE.compare_exchange_weak(
            prev,
            next_state,
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            Ok(_) => break (next_ts, next_seq),
            Err(actual) => prev = actual,
        }
    };

    let high = ((ts_ms & 0x0000_FFFF_FFFF_FFFF) << 16) | 0x7000 | (seq & 0x0FFF);
    let low = (rand_b & 0x3FFF_FFFF_FFFF_FFFF) | 0x8000_0000_0000_0000;
    ((high as u128) << 64) | (low as u128)
}

/// Generate a monotonically ordered RFC 9562 Version 7 UUID as a 36-character hyphenated string.
#[inline]
pub fn uuid7_str() -> String {
    format_uuid_hyphenated(uuid7_u128())
}

/// Generate a URL-safe NanoID string of length `size` (1..=1024, default 21).
pub fn nanoid(size: usize) -> Result<String, String> {
    if size == 0 || size > 1024 {
        return Err(format!(
            "nanoid size must be between 1 and 1024, got {size}"
        ));
    }
    let mut raw = vec![0u8; size];
    fill_random(&mut raw);
    let mut out = String::with_capacity(size);
    for byte in raw {
        out.push(NANOID_ALPHABET[(byte & 63) as usize] as char);
    }
    Ok(out)
}

#[inline]
fn format_uuid_hyphenated(value: u128) -> String {
    let bytes = value.to_be_bytes();
    let mut out = [0u8; 36];
    let mut out_idx = 0;
    for (idx, &b) in bytes.iter().enumerate() {
        if idx == 4 || idx == 6 || idx == 8 || idx == 10 {
            out[out_idx] = b'-';
            out_idx += 1;
        }
        out[out_idx] = HEX_LOWER[(b >> 4) as usize];
        out[out_idx + 1] = HEX_LOWER[(b & 0x0F) as usize];
        out_idx += 2;
    }
    String::from_utf8(out.to_vec()).unwrap_or_default()
}

#[inline]
fn format_uuid_hex(value: u128) -> String {
    let bytes = value.to_be_bytes();
    let mut out = [0u8; 32];
    for (idx, &b) in bytes.iter().enumerate() {
        out[idx * 2] = HEX_LOWER[(b >> 4) as usize];
        out[idx * 2 + 1] = HEX_LOWER[(b & 0x0F) as usize];
    }
    String::from_utf8(out.to_vec()).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uuid4_conforms_to_rfc9562_version_and_variant() {
        let val = uuid4_u128();
        let version = (val >> 76) & 0xF;
        let variant = (val >> 62) & 0x3;
        assert_eq!(version, 4);
        assert_eq!(variant, 0b10);

        let hyphenated = uuid4_str();
        assert_eq!(hyphenated.len(), 36);
        assert_eq!(&hyphenated[14..15], "4");

        let hex_str = uuid4_hex();
        assert_eq!(hex_str.len(), 32);
    }

    #[test]
    fn uuid7_is_strictly_monotonic_and_version_7() {
        let mut prev = 0_u128;
        for _ in 0..2_000 {
            let current = uuid7_u128();
            let version = (current >> 76) & 0xF;
            let variant = (current >> 62) & 0x3;
            assert_eq!(version, 7);
            assert_eq!(variant, 0b10);
            assert!(current > prev, "expected {current:#x} > {prev:#x}");
            prev = current;
        }

        let s = uuid7_str();
        assert_eq!(s.len(), 36);
        assert_eq!(&s[14..15], "7");
    }

    #[test]
    fn nanoid_generates_url_safe_strings_and_validates_bounds() {
        let id = nanoid(21).unwrap();
        assert_eq!(id.len(), 21);
        assert!(
            id.chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        );
        assert!(nanoid(0).is_err());
        assert!(nanoid(1025).is_err());
    }

    #[test]
    fn fill_fast_random_is_distinct_across_calls() {
        let mut first = [0u8; 24];
        let mut second = [0u8; 24];
        fill_fast_random(&mut first);
        fill_fast_random(&mut second);
        assert_ne!(first, second);
        let mut odd = [0u8; 5];
        fill_fast_random(&mut odd);
    }

    #[cfg(unix)]
    #[test]
    fn forked_child_reseeds_fast_random() {
        let mut warm = [0u8; 8];
        fill_fast_random(&mut warm);

        let mut pipe_fds = [0_i32; 2];
        // SAFETY: `pipe_fds` points to a valid two-element `c_int` array.
        assert_eq!(unsafe { libc::pipe(pipe_fds.as_mut_ptr()) }, 0);

        // SAFETY: POSIX fork followed by async-signal-safe `write` and `_exit` in the child.
        let pid = unsafe { libc::fork() };
        assert!(pid >= 0, "fork failed");
        if pid == 0 {
            let mut bytes = [0u8; 16];
            fill_fast_random(&mut bytes);
            // SAFETY: Child writes 16 bytes of stack memory, closes the pipe, and `_exit`s
            // without running Rust TLS or atexit destructors.
            unsafe {
                libc::close(pipe_fds[0]);
                let written = libc::write(
                    pipe_fds[1],
                    bytes.as_ptr().cast::<libc::c_void>(),
                    bytes.len(),
                );
                libc::close(pipe_fds[1]);
                libc::_exit(i32::from(written != bytes.len() as isize));
            }
        }

        // SAFETY: Parent closes the write end it does not use.
        unsafe { libc::close(pipe_fds[1]) };
        let mut parent = [0u8; 16];
        fill_fast_random(&mut parent);
        let mut child = [0u8; 16];
        let mut offset = 0;
        while offset < child.len() {
            // SAFETY: `child[offset..]` is valid writable stack storage.
            let n = unsafe {
                libc::read(
                    pipe_fds[0],
                    child[offset..].as_mut_ptr().cast::<libc::c_void>(),
                    child.len() - offset,
                )
            };
            assert!(n > 0, "unexpected EOF reading child bytes");
            offset += n as usize;
        }
        // SAFETY: Close the read end after draining the child's bytes.
        unsafe { libc::close(pipe_fds[0]) };
        let mut status = 0_i32;
        // SAFETY: `status` points to valid writable stack memory.
        assert_eq!(unsafe { libc::waitpid(pid, &mut status, 0) }, pid);
        assert!(libc::WIFEXITED(status) && libc::WEXITSTATUS(status) == 0);
        assert_ne!(child, parent);
    }

    #[cfg(unix)]
    #[test]
    fn forked_child_reseeds_partially_consumed_entropy_pool() {
        let _warm = uuid4_u128();

        let mut pipe_fds = [0_i32; 2];
        // SAFETY: `pipe_fds` points to a valid two-element `c_int` array.
        assert_eq!(unsafe { libc::pipe(pipe_fds.as_mut_ptr()) }, 0);

        // SAFETY: POSIX fork followed by async-signal-safe `write` and `_exit` in the child.
        let pid = unsafe { libc::fork() };
        assert!(pid >= 0, "fork failed");
        if pid == 0 {
            // SAFETY: Child closes read FD, generates two UUIDs, writes raw bytes, and `_exit`s.
            unsafe { libc::close(pipe_fds[0]) };
            let child_ids = [uuid4_u128(), uuid4_u128()];
            for id in child_ids {
                let bytes = id.to_le_bytes();
                // SAFETY: `bytes` points to valid stack memory for `bytes.len()` bytes.
                let written = unsafe {
                    libc::write(
                        pipe_fds[1],
                        bytes.as_ptr().cast::<libc::c_void>(),
                        bytes.len(),
                    )
                };
                if written != bytes.len() as isize {
                    // SAFETY: Terminate child process without running Rust TLS/atexit destructors.
                    unsafe { libc::_exit(1) };
                }
            }
            // SAFETY: Close pipe write FD and terminate child cleanly.
            unsafe {
                libc::close(pipe_fds[1]);
                libc::_exit(0);
            }
        }

        // SAFETY: Parent closes write end and reads child output from `pipe_fds[0]`.
        unsafe { libc::close(pipe_fds[1]) };
        let parent_ids = [uuid4_u128(), uuid4_u128()];
        let mut raw = [0u8; 32];
        let mut offset = 0;
        while offset < raw.len() {
            // SAFETY: `raw[offset..]` is valid writable stack storage.
            let n = unsafe {
                libc::read(
                    pipe_fds[0],
                    raw[offset..].as_mut_ptr().cast::<libc::c_void>(),
                    raw.len() - offset,
                )
            };
            assert!(n > 0, "unexpected EOF reading child UUIDs");
            offset += n as usize;
        }
        // SAFETY: Close read end after draining both child UUIDs.
        unsafe { libc::close(pipe_fds[0]) };

        let mut status = 0_i32;
        // SAFETY: `status` points to valid writable stack memory.
        assert_eq!(unsafe { libc::waitpid(pid, &mut status, 0) }, pid);
        assert!(libc::WIFEXITED(status) && libc::WEXITSTATUS(status) == 0);

        let child_first = u128::from_le_bytes(raw[0..16].try_into().unwrap());
        let child_second = u128::from_le_bytes(raw[16..32].try_into().unwrap());
        assert_ne!(child_first, parent_ids[0]);
        assert_ne!(child_second, parent_ids[1]);
        assert_ne!(child_first, child_second);
        assert_ne!(parent_ids[0], parent_ids[1]);
    }
}
