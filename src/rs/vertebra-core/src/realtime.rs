//! Realtime ticket grants shared between the ingress and worker processes.
//!
//! A worker inserts a [`GrantRecord`] when it mints a ticket. The ingress consumes it exactly
//! once during the WebSocket upgrade. [`SharedGrantTable`] carries grants across processes in a
//! named [`SharedCache`] region.

use crate::broker::{BrokerError, SHM_CACHE_MAX_VALUE_BYTES, SharedCache};

/// Length of the SHA-256 ticket digest that keys a grant.
pub const GRANT_DIGEST_BYTES: usize = 32;
/// Largest encoded session a grant carries.
pub const GRANT_MAX_SESSION_BYTES: usize = 4096;
/// Largest `mount`, `audience`, `origin`, or `topic` a grant carries.
pub const GRANT_MAX_FIELD_BYTES: usize = 128;
/// Environment variable that names the shared grant region for worker processes.
pub const REALTIME_GRANTS_ENV: &str = "VERTEBRA_REALTIME_GRANTS";

const HEAD_VERSION: u8 = 1;
const HEAD_FIXED_BYTES: usize = 24;
const MAX_CONTINUATIONS: u8 = (GRANT_MAX_SESSION_BYTES
    - (SHM_CACHE_MAX_VALUE_BYTES - HEAD_FIXED_BYTES - 4 * GRANT_MAX_FIELD_BYTES))
    .div_ceil(SHM_CACHE_MAX_VALUE_BYTES) as u8;

/// One pending ticket grant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrantRecord {
    pub digest: [u8; GRANT_DIGEST_BYTES],
    pub mount: String,
    pub audience: String,
    pub origin: String,
    pub topic: String,
    /// Opaque encoded session. Rust never decodes it.
    pub session: Vec<u8>,
    pub expires_at_ms: u64,
    pub session_expires_at_ms: u64,
}

/// Outcome of a grant insert.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GrantPut {
    Stored,
    Full,
    Duplicate,
}

/// A grant field that exceeds its limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum GrantError {
    #[error("grant field `{0}` exceeds {GRANT_MAX_FIELD_BYTES} bytes")]
    FieldTooLong(&'static str),
    #[error("grant session of {0} bytes exceeds {GRANT_MAX_SESSION_BYTES} bytes")]
    SessionTooLong(usize),
}

impl GrantRecord {
    /// Check every field against its limit.
    pub fn validate(&self) -> Result<(), GrantError> {
        for (name, value) in self.fields() {
            if value.len() > GRANT_MAX_FIELD_BYTES {
                return Err(GrantError::FieldTooLong(name));
            }
        }
        if self.session.len() > GRANT_MAX_SESSION_BYTES {
            return Err(GrantError::SessionTooLong(self.session.len()));
        }
        Ok(())
    }

    /// Number of continuation values the session needs beyond the head value.
    pub fn continuation_count(&self) -> u8 {
        (self.session.len() - self.head_session_len()).div_ceil(SHM_CACHE_MAX_VALUE_BYTES) as u8
    }

    /// Append the head value to `out`. The record must pass [`GrantRecord::validate`].
    ///
    /// Layout, little-endian: `[version u8][continuations u8][expires_at_ms u64]`
    /// `[session_expires_at_ms u64][mount_len u8][audience_len u8][origin_len u8][topic_len u8]`
    /// `[session_len u16][mount][audience][origin][topic][session prefix]`.
    pub fn encode_head(&self, continuation_count: u8, out: &mut Vec<u8>) {
        debug_assert!(self.validate().is_ok());
        out.push(HEAD_VERSION);
        out.push(continuation_count);
        out.extend_from_slice(&self.expires_at_ms.to_le_bytes());
        out.extend_from_slice(&self.session_expires_at_ms.to_le_bytes());
        for (_, value) in self.fields() {
            out.push(value.len() as u8);
        }
        out.extend_from_slice(&(self.session.len() as u16).to_le_bytes());
        for (_, value) in self.fields() {
            out.extend_from_slice(value.as_bytes());
        }
        out.extend_from_slice(&self.session[..self.head_session_len()]);
    }

    /// Decode a head value into a record and its continuation count.
    ///
    /// The returned `session` holds only the prefix stored in the head. Returns `None` for a
    /// wrong version, an over-limit field, or a length that disagrees with the layout.
    pub fn decode_head(digest: [u8; GRANT_DIGEST_BYTES], raw: &[u8]) -> Option<(Self, u8)> {
        Self::decode_head_parts(digest, raw)
            .map(|(record, continuations, _)| (record, continuations))
    }

    fn decode_head_parts(
        digest: [u8; GRANT_DIGEST_BYTES],
        raw: &[u8],
    ) -> Option<(Self, u8, usize)> {
        if raw.len() > SHM_CACHE_MAX_VALUE_BYTES {
            return None;
        }
        let (fixed, mut rest) = raw.split_first_chunk::<HEAD_FIXED_BYTES>()?;
        if fixed[0] != HEAD_VERSION {
            return None;
        }
        let continuations = fixed[1];
        let expires_at_ms = u64::from_le_bytes(*fixed[2..].first_chunk()?);
        let session_expires_at_ms = u64::from_le_bytes(*fixed[10..].first_chunk()?);
        let session_len = usize::from(u16::from_le_bytes([fixed[22], fixed[23]]));
        if session_len > GRANT_MAX_SESSION_BYTES {
            return None;
        }
        let mut fields: [String; 4] = Default::default();
        for (field, &len) in fields.iter_mut().zip(&fixed[18..22]) {
            let len = usize::from(len);
            if len > GRANT_MAX_FIELD_BYTES {
                return None;
            }
            let (bytes, tail) = rest.split_at_checked(len)?;
            *field = std::str::from_utf8(bytes).ok()?.to_owned();
            rest = tail;
        }
        let overflow = session_len.checked_sub(rest.len())?;
        if usize::from(continuations) != overflow.div_ceil(SHM_CACHE_MAX_VALUE_BYTES)
            || (overflow > 0 && raw.len() != SHM_CACHE_MAX_VALUE_BYTES)
        {
            return None;
        }
        let mut session = Vec::with_capacity(session_len);
        session.extend_from_slice(rest);
        let [mount, audience, origin, topic] = fields;
        let record = Self {
            digest,
            mount,
            audience,
            origin,
            topic,
            session,
            expires_at_ms,
            session_expires_at_ms,
        };
        Some((record, continuations, session_len))
    }

    fn fields(&self) -> [(&'static str, &str); 4] {
        [
            ("mount", &self.mount),
            ("audience", &self.audience),
            ("origin", &self.origin),
            ("topic", &self.topic),
        ]
    }

    fn head_session_len(&self) -> usize {
        let fields: usize = self.fields().iter().map(|(_, value)| value.len()).sum();
        SHM_CACHE_MAX_VALUE_BYTES
            .saturating_sub(HEAD_FIXED_BYTES + fields)
            .min(self.session.len())
    }
}

fn continuation_key(digest: &[u8; GRANT_DIGEST_BYTES], index: u8) -> [u8; GRANT_DIGEST_BYTES + 1] {
    let mut key = [0u8; GRANT_DIGEST_BYTES + 1];
    key[..GRANT_DIGEST_BYTES].copy_from_slice(digest);
    key[GRANT_DIGEST_BYTES] = index;
    key
}

/// Cross-process one-shot grant table over a named [`SharedCache`] region.
///
/// The head entry lives under the digest and session overflow under `digest || index`. Inserts
/// never evict a live grant, and [`SharedCache::delete`] picks the single winner of a consume.
pub struct SharedGrantTable {
    cache: SharedCache,
    name: String,
}

impl SharedGrantTable {
    /// Create the region `name` sized for `max_pending` grants. Fails when it already exists.
    #[cfg(any(unix, windows))]
    pub fn create(name: &str, max_pending: u32) -> Result<Self, BrokerError> {
        let slots = max_pending
            .max(1)
            .checked_mul(8)
            .and_then(u32::checked_next_power_of_two)
            .ok_or(BrokerError::InvalidCapacity)?;
        let (cache, created) =
            SharedCache::open_or_create_named(name, 0, slots, SHM_CACHE_MAX_VALUE_BYTES, 0)?;
        if !created {
            let posix_name = if name.starts_with('/') {
                name.to_owned()
            } else {
                format!("/{name}")
            };
            return Err(BrokerError::SegmentInUse {
                owner_pid: crate::shm::probe_owner_pid(&posix_name).unwrap_or(0),
            });
        }
        Ok(Self {
            cache,
            name: name.to_owned(),
        })
    }

    /// Shared grant regions need Unix or Windows shared memory.
    #[cfg(not(any(unix, windows)))]
    pub fn create(_name: &str, _max_pending: u32) -> Result<Self, BrokerError> {
        Err(BrokerError::NotFound)
    }

    /// Value for [`REALTIME_GRANTS_ENV`]: `"{name}:{slots}"`.
    pub fn env_value(&self) -> String {
        format!("{}:{}", self.name, self.cache.capacity())
    }

    /// Attach to the region an [`SharedGrantTable::env_value`] names. Fails when it is absent.
    #[cfg(any(unix, windows))]
    pub fn open(env_value: &str) -> Result<Self, BrokerError> {
        let (name, slots) = env_value
            .rsplit_once(':')
            .ok_or(BrokerError::InvalidCapacity)?;
        let slots: u32 = slots.parse().map_err(|_| BrokerError::InvalidCapacity)?;
        let (cache, created) =
            SharedCache::open_or_create_named(name, 0, slots, SHM_CACHE_MAX_VALUE_BYTES, 0)?;
        if created {
            cache.unlink();
            return Err(BrokerError::NotFound);
        }
        Ok(Self {
            cache,
            name: name.to_owned(),
        })
    }

    /// Shared grant regions need Unix or Windows shared memory.
    #[cfg(not(any(unix, windows)))]
    pub fn open(_env_value: &str) -> Result<Self, BrokerError> {
        Err(BrokerError::NotFound)
    }

    /// Insert a grant. An invalid or already expired record returns [`GrantPut::Full`].
    pub fn put(&self, record: &GrantRecord, now_ms: u64) -> GrantPut {
        if record.validate().is_err() || record.expires_at_ms <= now_ms {
            return GrantPut::Full;
        }
        if self.cache.has_key(&record.digest) {
            return GrantPut::Duplicate;
        }
        let ttl_ns = Some((record.expires_at_ms - now_ms).saturating_mul(1_000_000));
        let overflow = &record.session[record.head_session_len()..];
        let mut written = 0u8;
        for chunk in overflow.chunks(SHM_CACHE_MAX_VALUE_BYTES) {
            let key = continuation_key(&record.digest, written + 1);
            if !self.cache.add(&key, chunk, ttl_ns, false) {
                self.delete_continuations(&record.digest, written);
                return GrantPut::Full;
            }
            written += 1;
        }
        let mut head = Vec::with_capacity(SHM_CACHE_MAX_VALUE_BYTES);
        record.encode_head(written, &mut head);
        if self.cache.add(&record.digest, &head, ttl_ns, false) {
            return GrantPut::Stored;
        }
        self.delete_continuations(&record.digest, written);
        if self.cache.has_key(&record.digest) {
            GrantPut::Duplicate
        } else {
            GrantPut::Full
        }
    }

    /// Remove and return a grant. Exactly one caller across processes receives it.
    pub fn take(&self, digest: &[u8; GRANT_DIGEST_BYTES], now_ms: u64) -> Option<GrantRecord> {
        let raw = self.cache.get(digest)?;
        let decoded = GrantRecord::decode_head_parts(*digest, &raw);
        let won = self.cache.delete(digest);
        let Some((mut record, continuations, session_len)) = decoded else {
            self.delete_continuations(digest, MAX_CONTINUATIONS);
            return None;
        };
        if !won {
            return None;
        }
        let mut complete = true;
        for index in 1..=continuations {
            let key = continuation_key(digest, index);
            match self.cache.get(&key) {
                Some(chunk) if complete => record.session.extend_from_slice(&chunk),
                _ => complete = false,
            }
            self.cache.delete(&key);
        }
        (complete && record.session.len() == session_len && record.expires_at_ms > now_ms)
            .then_some(record)
    }

    /// Unlink the named region. Returns `true` for the handle that created it.
    pub fn unlink(&self) -> bool {
        self.cache.unlink()
    }

    fn delete_continuations(&self, digest: &[u8; GRANT_DIGEST_BYTES], count: u8) {
        for index in 1..=count {
            self.cache.delete(&continuation_key(digest, index));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn digest(seed: u64) -> [u8; GRANT_DIGEST_BYTES] {
        let mut out = [0u8; GRANT_DIGEST_BYTES];
        let mut state = seed;
        for word in out.as_chunks_mut::<8>().0 {
            state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut mixed = state;
            mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            *word = (mixed ^ (mixed >> 31)).to_le_bytes();
        }
        out
    }

    fn record(seed: u64, session_len: usize, expires_at_ms: u64) -> GrantRecord {
        GrantRecord {
            digest: digest(seed),
            mount: "/live".to_owned(),
            audience: "app".to_owned(),
            origin: "https://app.example".to_owned(),
            topic: format!("room-{seed}"),
            session: (0..session_len).map(|i| (i % 251) as u8).collect(),
            expires_at_ms,
            session_expires_at_ms: expires_at_ms + 3_600_000,
        }
    }

    #[test]
    fn codec_round_trips_every_field_at_limits() {
        let small = record(1, 64, 1_700_000_000_123);
        let mut raw = Vec::new();
        small.encode_head(small.continuation_count(), &mut raw);
        assert_eq!(
            GrantRecord::decode_head(small.digest, &raw),
            Some((small.clone(), 0))
        );

        let limit = GrantRecord {
            digest: digest(2),
            mount: "m".repeat(GRANT_MAX_FIELD_BYTES),
            audience: "a".repeat(GRANT_MAX_FIELD_BYTES),
            origin: "o".repeat(GRANT_MAX_FIELD_BYTES),
            topic: "t".repeat(GRANT_MAX_FIELD_BYTES),
            session: (0..GRANT_MAX_SESSION_BYTES)
                .map(|i| (i % 251) as u8)
                .collect(),
            expires_at_ms: u64::MAX - 1,
            session_expires_at_ms: u64::MAX,
        };
        assert_eq!(limit.validate(), Ok(()));
        assert_eq!(limit.continuation_count(), MAX_CONTINUATIONS);
        raw.clear();
        limit.encode_head(limit.continuation_count(), &mut raw);
        assert_eq!(raw.len(), SHM_CACHE_MAX_VALUE_BYTES);
        let (decoded, continuations) = GrantRecord::decode_head(limit.digest, &raw).unwrap();
        assert_eq!(continuations, MAX_CONTINUATIONS);
        let head_session = decoded.session.len();
        assert_eq!(decoded.session, limit.session[..head_session]);
        assert_eq!(
            GrantRecord {
                session: limit.session.clone(),
                ..decoded
            },
            limit
        );

        raw[0] = 2;
        assert_eq!(GrantRecord::decode_head(limit.digest, &raw), None);
        raw[0] = HEAD_VERSION;
        assert_eq!(
            GrantRecord::decode_head(limit.digest, &raw[..raw.len() - 1]),
            None
        );
        assert_eq!(GrantRecord::decode_head(limit.digest, &raw[..10]), None);
    }

    #[test]
    fn validate_names_the_field_over_its_limit() {
        let mut long_topic = record(3, 0, 1);
        long_topic.topic = "t".repeat(GRANT_MAX_FIELD_BYTES + 1);
        assert_eq!(
            long_topic.validate(),
            Err(GrantError::FieldTooLong("topic"))
        );
        let long_session = record(4, GRANT_MAX_SESSION_BYTES + 1, 1);
        assert_eq!(
            long_session.validate(),
            Err(GrantError::SessionTooLong(4097))
        );
    }

    #[cfg(any(unix, windows))]
    mod shared {
        use super::*;
        use crate::util::unix_now_ms;

        fn table(max_pending: u32) -> SharedGrantTable {
            let name = crate::shm::unique_test_shm_name("test-rtg");
            SharedGrantTable::create(&name, max_pending).unwrap()
        }

        #[test]
        fn put_then_take_is_one_shot() {
            let table = table(16);
            let now = unix_now_ms();
            let grant = record(10, 64, now + 60_000);
            assert_eq!(table.put(&grant, now), GrantPut::Stored);
            assert_eq!(table.put(&grant, now), GrantPut::Duplicate);
            assert_eq!(table.take(&grant.digest, now), Some(grant.clone()));
            assert_eq!(table.take(&grant.digest, now), None);
            assert_eq!(table.put(&grant, now), GrantPut::Stored);
            assert!(table.unlink());
        }

        #[test]
        fn take_from_second_handle_sees_grant() {
            let owner = table(16);
            let peer = SharedGrantTable::open(&owner.env_value()).unwrap();
            assert_eq!(peer.env_value(), owner.env_value());
            let now = unix_now_ms();
            let grant = record(20, 2000, now + 60_000);
            assert_eq!(peer.put(&grant, now), GrantPut::Stored);
            assert_eq!(owner.take(&grant.digest, now), Some(grant.clone()));
            assert_eq!(peer.take(&grant.digest, now), None);

            assert_eq!(
                SharedGrantTable::create(&owner.name, 16).err(),
                Some(BrokerError::SegmentInUse {
                    owner_pid: std::process::id()
                })
            );
            assert!(!peer.unlink());
            drop(peer);
            assert!(owner.unlink());
            assert_eq!(
                SharedGrantTable::open(&owner.env_value()).err(),
                Some(BrokerError::NotFound)
            );
            assert_eq!(
                SharedGrantTable::open("no-slots").err(),
                Some(BrokerError::InvalidCapacity)
            );
        }

        #[test]
        fn concurrent_take_has_one_winner() {
            const GRANTS: u64 = 1_000;
            const THREADS: usize = 8;
            let owner = table(GRANTS as u32);
            let now = unix_now_ms();
            for seed in 0..GRANTS {
                assert_eq!(
                    owner.put(&record(seed, 900, now + 60_000), now),
                    GrantPut::Stored
                );
            }
            let env_value = owner.env_value();
            let barrier = std::sync::Barrier::new(THREADS);
            let wins: Vec<Vec<u64>> = std::thread::scope(|scope| {
                let handles: Vec<_> = (0..THREADS)
                    .map(|_| {
                        scope.spawn(|| {
                            let handle = SharedGrantTable::open(&env_value).unwrap();
                            barrier.wait();
                            (0..GRANTS)
                                .filter(|&seed| {
                                    handle.take(&digest(seed), now).is_some_and(|grant| {
                                        grant == record(seed, 900, now + 60_000)
                                    })
                                })
                                .collect()
                        })
                    })
                    .collect();
                handles.into_iter().map(|h| h.join().unwrap()).collect()
            });
            let mut won: Vec<u64> = wins.into_iter().flatten().collect();
            won.sort_unstable();
            assert_eq!(won, (0..GRANTS).collect::<Vec<_>>());
            owner.unlink();
        }

        #[test]
        fn expired_grant_is_never_returned() {
            let table = table(16);
            let now = unix_now_ms();
            let grant = record(30, 2000, now + 60_000);
            assert_eq!(table.put(&record(31, 0, now), now), GrantPut::Full);
            assert_eq!(table.put(&grant, now), GrantPut::Stored);
            assert_eq!(table.take(&grant.digest, now + 60_000), None);
            assert_eq!(table.take(&grant.digest, now), None);
            assert!(!table.cache.has_key(&continuation_key(&grant.digest, 1)));

            let brief = record(32, 0, now + 1);
            assert_eq!(table.put(&brief, now), GrantPut::Stored);
            // The Windows broker clock can advance in increments larger than the TTL.
            let expires = crate::broker::monotonic_now_ns() + 1_000_000;
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            while crate::broker::monotonic_now_ns() <= expires {
                assert!(std::time::Instant::now() < deadline, "broker clock stalled");
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            assert_eq!(table.take(&brief.digest, now), None);
            table.unlink();
        }

        #[test]
        fn full_table_refuses_and_keeps_live_grants() {
            let table = table(1);
            let now = unix_now_ms();
            let mut stored = Vec::new();
            let mut seed = 0u64;
            loop {
                let grant = record(seed, 0, now + 60_000);
                seed += 1;
                match table.put(&grant, now) {
                    GrantPut::Stored => stored.push(grant),
                    GrantPut::Full => break,
                    GrantPut::Duplicate => panic!("unique digest reported as duplicate"),
                }
            }
            assert_eq!(stored.len(), table.cache.capacity() as usize);
            assert_eq!(
                table.put(&record(seed, 2000, now + 60_000), now),
                GrantPut::Full
            );
            assert_eq!(table.cache.stats().evictions, 0);
            for grant in &stored {
                assert_eq!(table.take(&grant.digest, now).as_ref(), Some(grant));
            }
            table.unlink();
        }

        #[test]
        fn large_session_spans_continuations() {
            let table = table(16);
            let now = unix_now_ms();
            let grant = record(40, GRANT_MAX_SESSION_BYTES, now + 60_000);
            assert!(grant.continuation_count() >= 4);
            assert_eq!(table.put(&grant, now), GrantPut::Stored);
            assert_eq!(table.take(&grant.digest, now), Some(grant.clone()));
            for index in 1..=MAX_CONTINUATIONS {
                assert!(!table.cache.has_key(&continuation_key(&grant.digest, index)));
            }

            let oversized = record(41, GRANT_MAX_SESSION_BYTES + 1, now + 60_000);
            assert_eq!(table.put(&oversized, now), GrantPut::Full);
            assert!(!table.cache.has_key(&oversized.digest));
            table.unlink();
        }

        #[test]
        fn broken_grant_is_removed_and_never_returned() {
            let table = table(16);
            let now = unix_now_ms();
            let grant = record(50, GRANT_MAX_SESSION_BYTES, now + 60_000);
            assert_eq!(table.put(&grant, now), GrantPut::Stored);
            assert!(table.cache.delete(&continuation_key(&grant.digest, 2)));
            assert_eq!(table.take(&grant.digest, now), None);
            for index in 1..=MAX_CONTINUATIONS {
                assert!(!table.cache.has_key(&continuation_key(&grant.digest, index)));
            }

            let corrupt = digest(51);
            assert!(table.cache.add(&corrupt, &[2u8; 40], None, false));
            assert_eq!(table.take(&corrupt, now), None);
            assert!(!table.cache.has_key(&corrupt));
            table.unlink();
        }

        #[test]
        #[ignore = "timing loop; run with --release -- --ignored --nocapture"]
        fn realtime_put_take_cost() {
            const PAIRS: u64 = 100_000;
            let table = table(64);
            let now = unix_now_ms();
            let grants: Vec<GrantRecord> = (0..64)
                .map(|seed| record(seed, 256, now + 600_000))
                .collect();
            let started = std::time::Instant::now();
            for pair in 0..PAIRS {
                let grant = &grants[(pair % 64) as usize];
                assert_eq!(table.put(grant, now), GrantPut::Stored);
                assert!(table.take(&grant.digest, now).is_some());
            }
            let per_pair_ns = started.elapsed().as_nanos() as f64 / PAIRS as f64;
            println!("realtime_put_take_cost: {per_pair_ns:.0} ns per put+take pair");
            assert!(per_pair_ns < 5_000.0, "{per_pair_ns:.0} ns per pair");
            table.unlink();
        }
    }
}
