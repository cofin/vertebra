//! Authorized realtime upgrades: the ingress grant store and the pure handshake checks.
//!
//! A worker inserts a [`GrantRecord`] when it mints a ticket. The upgrade path parses the
//! ticket from `Sec-WebSocket-Protocol` with [`parse_offer`], hashes it with [`ticket_digest`],
//! and spends the grant with [`GrantStore::consume`].

use std::collections::{BTreeSet, HashMap};
use std::sync::{Mutex, MutexGuard, PoisonError};

use http::HeaderMap;
use http::header::SEC_WEBSOCKET_PROTOCOL;
use sha2::{Digest, Sha256};
use vertebra_core::realtime::{GRANT_DIGEST_BYTES, GrantPut, GrantRecord, SharedGrantTable};

/// Prefix of the `Sec-WebSocket-Protocol` item that carries a ticket.
pub const TICKET_PREFIX: &str = "vertebra.ticket.";
/// Length of a ticket after [`TICKET_PREFIX`]: 32 random bytes as unpadded URL-safe base64.
pub const TICKET_CHARS: usize = 43;

const TOPIC_MAX_BYTES: usize = 128;

struct LocalGrants {
    by_digest: HashMap<[u8; GRANT_DIGEST_BYTES], GrantRecord>,
    by_expiry: BTreeSet<(u64, [u8; GRANT_DIGEST_BYTES])>,
    max_pending: usize,
}

impl LocalGrants {
    fn drop_expired(&mut self, now_ms: u64) {
        while let Some(&(expires_at_ms, digest)) = self.by_expiry.first() {
            if expires_at_ms > now_ms {
                break;
            }
            self.by_expiry.pop_first();
            self.by_digest.remove(&digest);
        }
    }
}

/// In-process one-shot grant table with an exact capacity bound.
///
/// Grants are indexed by digest and ordered by expiry, so an insert into a full table of live
/// grants costs one ordered-set lookup.
pub struct LocalGrantTable {
    inner: Mutex<LocalGrants>,
}

impl LocalGrantTable {
    /// Create a table that holds at most `max_pending` live grants.
    pub fn new(max_pending: u32) -> Self {
        Self {
            inner: Mutex::new(LocalGrants {
                by_digest: HashMap::new(),
                by_expiry: BTreeSet::new(),
                max_pending: max_pending as usize,
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, LocalGrants> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Insert a grant after dropping expired ones.
    ///
    /// An invalid or already expired record returns [`GrantPut::Full`], as
    /// [`SharedGrantTable::put`] does.
    pub fn put(&self, record: GrantRecord, now_ms: u64) -> GrantPut {
        let mut grants = self.lock();
        grants.drop_expired(now_ms);
        if record.expires_at_ms <= now_ms || record.validate().is_err() {
            return GrantPut::Full;
        }
        if grants.by_digest.contains_key(&record.digest) {
            return GrantPut::Duplicate;
        }
        if grants.by_digest.len() >= grants.max_pending {
            return GrantPut::Full;
        }
        grants
            .by_expiry
            .insert((record.expires_at_ms, record.digest));
        grants.by_digest.insert(record.digest, record);
        GrantPut::Stored
    }

    /// Remove and return a grant. An expired grant is removed and never returned.
    pub fn take(&self, digest: &[u8; GRANT_DIGEST_BYTES], now_ms: u64) -> Option<GrantRecord> {
        let mut grants = self.lock();
        let record = grants.by_digest.remove(digest)?;
        grants.by_expiry.remove(&(record.expires_at_ms, *digest));
        (record.expires_at_ms > now_ms).then_some(record)
    }

    /// Number of grants held, including expired grants not yet dropped.
    pub fn len(&self) -> usize {
        self.lock().by_digest.len()
    }

    /// Return `true` when the table holds no grant.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// The ingress grant store: in-process for one process, shared memory across worker processes.
pub enum GrantStore {
    Local(LocalGrantTable),
    Shared(SharedGrantTable),
}

impl GrantStore {
    /// Insert a grant.
    pub fn put(&self, record: GrantRecord, now_ms: u64) -> GrantPut {
        match self {
            Self::Local(table) => table.put(record, now_ms),
            Self::Shared(table) => table.put(&record, now_ms),
        }
    }

    /// Spend the grant for `digest` and return it when all four bindings match.
    ///
    /// The grant is removed before the comparison, so a mismatch spends the ticket.
    pub fn consume(
        &self,
        digest: &[u8; GRANT_DIGEST_BYTES],
        mount: &str,
        audience: &str,
        origin: &str,
        topic: &str,
        now_ms: u64,
    ) -> Option<GrantRecord> {
        let record = match self {
            Self::Local(table) => table.take(digest, now_ms),
            Self::Shared(table) => table.take(digest, now_ms),
        }?;
        (record.mount.as_bytes() == mount.as_bytes()
            && record.audience.as_bytes() == audience.as_bytes()
            && record.origin.as_bytes() == origin.as_bytes()
            && record.topic.as_bytes() == topic.as_bytes())
        .then_some(record)
    }
}

/// Return `true` when `topic` matches `[A-Za-z0-9_][A-Za-z0-9_.:-]{0,127}`.
pub fn valid_topic(topic: &str) -> bool {
    let Some((&first, rest)) = topic.as_bytes().split_first() else {
        return false;
    };
    topic.len() <= TOPIC_MAX_BYTES
        && (first.is_ascii_alphanumeric() || first == b'_')
        && rest
            .iter()
            .all(|&byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b':' | b'-'))
}

/// Return `true` when `origin` equals an entry of `origins` byte for byte.
///
/// An empty list allows nothing.
pub fn origin_allowed(origins: &[String], origin: &str) -> bool {
    origins
        .iter()
        .any(|allowed| allowed.as_bytes() == origin.as_bytes())
}

/// The ticket a client offered in `Sec-WebSocket-Protocol`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TicketOffer<'a> {
    /// No ticket item.
    None,
    /// Exactly one well-formed ticket, without [`TICKET_PREFIX`].
    One(&'a str),
    /// A malformed ticket, more than one ticket, or an unreadable header value.
    Invalid,
}

fn offered_items(headers: &HeaderMap) -> impl Iterator<Item = &str> {
    headers
        .get_all(SEC_WEBSOCKET_PROTOCOL)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .map(str::trim)
        .filter(|item| !item.is_empty())
}

fn well_formed_ticket(ticket: &str) -> bool {
    ticket.len() == TICKET_CHARS
        && ticket
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

/// Parse every `Sec-WebSocket-Protocol` value into a ticket offer and the selected protocol.
///
/// The selected protocol is the first entry of `protocols`, in server order, that the client
/// offered with an exact, case-sensitive match. A ticket item is never selected.
pub fn parse_offer<'a>(
    headers: &'a HeaderMap,
    protocols: &[String],
) -> (TicketOffer<'a>, Option<&'a str>) {
    let unreadable = headers
        .get_all(SEC_WEBSOCKET_PROTOCOL)
        .iter()
        .any(|value| value.to_str().is_err());
    let mut offer = if unreadable {
        TicketOffer::Invalid
    } else {
        TicketOffer::None
    };
    for ticket in offered_items(headers).filter_map(|item| item.strip_prefix(TICKET_PREFIX)) {
        offer = match offer {
            TicketOffer::None if well_formed_ticket(ticket) => TicketOffer::One(ticket),
            _ => TicketOffer::Invalid,
        };
    }
    let selected = protocols
        .iter()
        .filter(|protocol| !protocol.starts_with(TICKET_PREFIX))
        .find_map(|protocol| {
            offered_items(headers).find(|item| item.as_bytes() == protocol.as_bytes())
        });
    (offer, selected)
}

/// SHA-256 of the ASCII ticket, the key of its grant.
pub fn ticket_digest(ticket: &str) -> [u8; GRANT_DIGEST_BYTES] {
    Sha256::digest(ticket.as_bytes()).into()
}

#[cfg(test)]
mod tests {
    use http::HeaderValue;
    use http::header::HeaderName;

    use super::*;

    const TICKET: &str = "AbCdEfGhIjKlMnOpQrStUvWxYz0123456789_-abcde";
    const LIVE_STATE: &str = "vertebra.livestate.v1";

    fn grant(seed: u32, expires_at_ms: u64) -> GrantRecord {
        let mut digest = [0u8; GRANT_DIGEST_BYTES];
        digest[..4].copy_from_slice(&seed.to_le_bytes());
        GrantRecord {
            digest,
            mount: "/live".to_owned(),
            audience: "app".to_owned(),
            origin: "https://app.test".to_owned(),
            topic: "room-1".to_owned(),
            session: vec![seed as u8; 48],
            expires_at_ms,
            session_expires_at_ms: expires_at_ms + 3_600_000,
        }
    }

    fn consume(store: &GrantStore, record: &GrantRecord, topic: &str) -> Option<GrantRecord> {
        store.consume(
            &record.digest,
            &record.mount,
            &record.audience,
            &record.origin,
            topic,
            1_000,
        )
    }

    fn offer_headers(values: &[&str]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for value in values {
            headers.append(
                SEC_WEBSOCKET_PROTOCOL,
                HeaderValue::from_str(value).unwrap(),
            );
        }
        headers
    }

    fn protocols(names: &[&str]) -> Vec<String> {
        names.iter().map(|&name| name.to_owned()).collect()
    }

    #[test]
    fn local_table_is_one_shot_and_expires() {
        let table = LocalGrantTable::new(8);
        let record = grant(1, 2_000);
        assert!(table.is_empty());
        assert_eq!(table.put(record.clone(), 1_000), GrantPut::Stored);
        assert_eq!(table.put(record.clone(), 1_000), GrantPut::Duplicate);
        assert_eq!(table.len(), 1);
        assert_eq!(table.take(&record.digest, 1_000), Some(record.clone()));
        assert_eq!(table.take(&record.digest, 1_000), None);
        assert!(table.is_empty());

        assert_eq!(table.put(record.clone(), 1_000), GrantPut::Stored);
        assert_eq!(table.take(&record.digest, 2_000), None);
        assert_eq!(table.take(&record.digest, 1_000), None);
        assert!(table.is_empty());

        assert_eq!(table.put(grant(2, 1_000), 1_000), GrantPut::Full);
        let mut oversized = grant(3, 2_000);
        oversized.topic = "t".repeat(129);
        assert_eq!(table.put(oversized, 1_000), GrantPut::Full);
        assert!(table.is_empty());
    }

    #[test]
    fn local_table_refuses_at_capacity_and_reclaims_expired() {
        let table = LocalGrantTable::new(3);
        assert_eq!(table.put(grant(1, 1_500), 1_000), GrantPut::Stored);
        assert_eq!(table.put(grant(2, 2_000), 1_000), GrantPut::Stored);
        assert_eq!(table.put(grant(3, 3_000), 1_000), GrantPut::Stored);
        assert_eq!(table.put(grant(4, 3_000), 1_000), GrantPut::Full);
        assert_eq!(table.put(grant(3, 3_000), 1_000), GrantPut::Duplicate);
        assert_eq!(table.len(), 3);

        assert_eq!(table.put(grant(4, 3_000), 2_000), GrantPut::Stored);
        assert_eq!(table.len(), 2);
        assert_eq!(table.take(&grant(1, 0).digest, 2_000), None);
        assert_eq!(table.take(&grant(2, 0).digest, 2_000), None);
        assert_eq!(
            table.take(&grant(3, 0).digest, 2_000),
            Some(grant(3, 3_000))
        );
        assert_eq!(
            table.take(&grant(4, 0).digest, 2_000),
            Some(grant(4, 3_000))
        );

        let closed = LocalGrantTable::new(0);
        assert_eq!(closed.put(grant(5, 3_000), 1_000), GrantPut::Full);
    }

    #[test]
    fn consume_spends_grant_on_binding_mismatch() {
        type Rebind = fn(&mut GrantRecord);
        let rebinds: [Rebind; 4] = [
            |asked| asked.mount = "/other".to_owned(),
            |asked| asked.audience = "App".to_owned(),
            |asked| asked.origin = "https://APP.test".to_owned(),
            |asked| asked.topic = "room-2".to_owned(),
        ];
        let store = GrantStore::Local(LocalGrantTable::new(8));
        for (seed, rebind) in rebinds.into_iter().enumerate() {
            let record = grant(seed as u32, 2_000);
            let mut asked = record.clone();
            rebind(&mut asked);
            assert_eq!(store.put(record.clone(), 1_000), GrantPut::Stored);
            assert_eq!(
                store.consume(
                    &asked.digest,
                    &asked.mount,
                    &asked.audience,
                    &asked.origin,
                    &asked.topic,
                    1_000,
                ),
                None
            );
            assert_eq!(consume(&store, &record, &record.topic), None);
        }

        let record = grant(9, 2_000);
        assert_eq!(store.put(record.clone(), 1_000), GrantPut::Stored);
        assert_eq!(
            consume(&store, &record, &record.topic),
            Some(record.clone())
        );
        assert_eq!(consume(&store, &record, &record.topic), None);
    }

    #[cfg(unix)]
    #[test]
    fn shared_store_consumes_grant_put_by_second_handle() {
        use vertebra_core::realtime::unix_now_ms;

        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.subsec_nanos());
        let name = format!("test-rtg-h-{:x}-{nanos:x}", std::process::id());
        let owner = SharedGrantTable::create(&name, 16).unwrap();
        let worker = GrantStore::Shared(SharedGrantTable::open(&owner.env_value()).unwrap());
        let ingress = GrantStore::Shared(owner);

        let now = unix_now_ms();
        let mut record = grant(1, now + 60_000);
        record.session = (0..2_000).map(|i| (i % 251) as u8).collect();
        let mut wrong_topic = grant(2, now + 60_000);
        wrong_topic.digest[31] = 7;
        assert_eq!(worker.put(record.clone(), now), GrantPut::Stored);
        assert_eq!(worker.put(record.clone(), now), GrantPut::Duplicate);
        assert_eq!(worker.put(wrong_topic.clone(), now), GrantPut::Stored);

        let spend = |store: &GrantStore, asked: &GrantRecord, topic: &str| {
            store.consume(
                &asked.digest,
                &asked.mount,
                &asked.audience,
                &asked.origin,
                topic,
                now,
            )
        };
        assert_eq!(spend(&ingress, &record, "room-1"), Some(record.clone()));
        assert_eq!(spend(&ingress, &record, "room-1"), None);
        assert_eq!(spend(&worker, &record, "room-1"), None);
        assert_eq!(spend(&ingress, &wrong_topic, "room-2"), None);
        assert_eq!(spend(&ingress, &wrong_topic, "room-1"), None);

        let GrantStore::Shared(owner) = ingress else {
            unreachable!("ingress store is shared");
        };
        assert!(owner.unlink());
    }

    #[test]
    fn parse_offer_cases() {
        let ticket_item = format!("{TICKET_PREFIX}{TICKET}");
        let other_ticket = format!("{TICKET_PREFIX}{}", "z".repeat(TICKET_CHARS));
        let short_ticket = format!("{TICKET_PREFIX}{}", &TICKET[..TICKET_CHARS - 1]);
        let long_ticket = format!("{TICKET_PREFIX}{TICKET}A");
        let padded_ticket = format!("{TICKET_PREFIX}{}=", &TICKET[..TICKET_CHARS - 1]);
        let server = protocols(&["app.v2", LIVE_STATE]);

        let cases: Vec<(&str, Vec<String>, TicketOffer<'_>, Option<&str>)> = vec![
            (
                "protocol then ticket",
                vec![format!("{LIVE_STATE}, {ticket_item}")],
                TicketOffer::One(TICKET),
                Some(LIVE_STATE),
            ),
            (
                "ticket then protocol",
                vec![format!("{ticket_item},{LIVE_STATE}")],
                TicketOffer::One(TICKET),
                Some(LIVE_STATE),
            ),
            (
                "two tickets",
                vec![format!("{ticket_item}, {LIVE_STATE}, {other_ticket}")],
                TicketOffer::Invalid,
                Some(LIVE_STATE),
            ),
            (
                "the same ticket twice",
                vec![format!("{ticket_item}, {ticket_item}")],
                TicketOffer::Invalid,
                None,
            ),
            (
                "42 characters",
                vec![format!("{LIVE_STATE}, {short_ticket}")],
                TicketOffer::Invalid,
                Some(LIVE_STATE),
            ),
            (
                "44 characters",
                vec![long_ticket],
                TicketOffer::Invalid,
                None,
            ),
            (
                "padding character",
                vec![padded_ticket],
                TicketOffer::Invalid,
                None,
            ),
            (
                "bare prefix",
                vec![TICKET_PREFIX.to_owned()],
                TicketOffer::Invalid,
                None,
            ),
            (
                "malformed ticket before a well-formed one",
                vec![format!("{short_ticket}, {ticket_item}")],
                TicketOffer::Invalid,
                None,
            ),
            (
                "application protocols in server order",
                vec![format!("{LIVE_STATE}, app.v2, unknown")],
                TicketOffer::None,
                Some("app.v2"),
            ),
            (
                "split across two header lines",
                vec![LIVE_STATE.to_owned(), ticket_item.clone()],
                TicketOffer::One(TICKET),
                Some(LIVE_STATE),
            ),
            (
                "protocol on the second header line",
                vec!["unknown".to_owned(), format!(" app.v2 ,{LIVE_STATE}")],
                TicketOffer::None,
                Some("app.v2"),
            ),
            (
                "case differs",
                vec!["Vertebra.LiveState.v1".to_owned()],
                TicketOffer::None,
                None,
            ),
            (
                "ticket prefix case differs",
                vec![format!("Vertebra.Ticket.{TICKET}")],
                TicketOffer::None,
                None,
            ),
            (
                "empty items",
                vec![" , ,".to_owned()],
                TicketOffer::None,
                None,
            ),
            ("no header", Vec::new(), TicketOffer::None, None),
        ];
        for (name, values, offer, selected) in cases {
            let values: Vec<&str> = values.iter().map(String::as_str).collect();
            let headers = offer_headers(&values);
            assert_eq!(parse_offer(&headers, &server), (offer, selected), "{name}");
        }

        let headers = offer_headers(&[&format!("{LIVE_STATE}, {ticket_item}")]);
        assert_eq!(parse_offer(&headers, &[]), (TicketOffer::One(TICKET), None));
        assert_eq!(
            parse_offer(&headers, &[ticket_item.clone(), LIVE_STATE.to_owned()]),
            (TicketOffer::One(TICKET), Some(LIVE_STATE))
        );

        let mut unreadable = offer_headers(&[LIVE_STATE]);
        unreadable.append(
            HeaderName::from_static("sec-websocket-protocol"),
            HeaderValue::from_bytes(b"caf\xc3\xa9").unwrap(),
        );
        assert_eq!(
            parse_offer(&unreadable, &server),
            (TicketOffer::Invalid, Some(LIVE_STATE))
        );
    }

    #[test]
    fn topic_and_origin_validation() {
        let longest = "a".repeat(128);
        let too_long = "a".repeat(129);
        let topics: [(&str, bool); 14] = [
            ("room-1", true),
            ("_private", true),
            ("9", true),
            ("Org:team.room-1_x", true),
            (&longest, true),
            (&too_long, false),
            ("", false),
            ("a/b", false),
            (".hidden", false),
            (":room", false),
            ("-room", false),
            ("room 1", false),
            ("r\u{f6}om", false),
            ("\u{0}rt:room", false),
        ];
        for (topic, expected) in topics {
            assert_eq!(valid_topic(topic), expected, "{topic:?}");
        }

        let origins = protocols(&["https://app.test", "http://127.0.0.1:8000"]);
        let asked: [(&str, bool); 7] = [
            ("https://app.test", true),
            ("http://127.0.0.1:8000", true),
            ("https://APP.test", false),
            ("https://app.test/", false),
            (" https://app.test", false),
            ("https://app.test.evil.example", false),
            ("", false),
        ];
        for (origin, expected) in asked {
            assert_eq!(origin_allowed(&origins, origin), expected, "{origin:?}");
        }
        assert!(!origin_allowed(&[], "https://app.test"));
        assert!(!origin_allowed(&protocols(&["*"]), "https://app.test"));
    }

    #[test]
    fn digest_matches_python() {
        let hex: String = ticket_digest(TICKET)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        assert_eq!(TICKET.len(), TICKET_CHARS);
        assert_eq!(
            hex,
            "66d27e314791655cbe60778c7fed321adb0361c32020049d17bcfd25e5934922"
        );
    }

    #[test]
    #[ignore = "timing loop; run with --release -- --ignored --nocapture"]
    fn local_table_put_cost() {
        const CAPACITY: u32 = 4096;
        const REFUSALS: u32 = 200_000;
        let table = LocalGrantTable::new(CAPACITY);
        for seed in 0..CAPACITY {
            assert_eq!(
                table.put(grant(seed, 600_000 + u64::from(seed)), 1_000),
                GrantPut::Stored
            );
        }
        let refused: Vec<GrantRecord> = (CAPACITY..CAPACITY + REFUSALS)
            .map(|seed| grant(seed, 600_000))
            .collect();
        let started = std::time::Instant::now();
        for record in refused {
            assert_eq!(table.put(record, 1_000), GrantPut::Full);
        }
        let per_put_ns = started.elapsed().as_nanos() as f64 / f64::from(REFUSALS);
        println!("local_table_put_cost: {per_put_ns:.0} ns per refused put at {CAPACITY} entries");
        assert_eq!(table.len(), CAPACITY as usize);
        assert!(per_put_ns < 2_000.0, "{per_put_ns:.0} ns per refused put");
    }
}
