//! Cluster topology (`CLUSTER SHARDS` / `CLUSTER SLOTS`), slot routing, `MOVED`/`ASK`, and `READONLY` replicas.

use std::collections::HashSet;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::codec::RespValue;
use crate::error::RespError;
use crate::hash_slot;

pub const CLUSTER_SLOTS_COUNT: usize = 16_384;

/// A cluster shard node endpoint.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ClusterNodeEndpoint {
    pub host: String,
    pub port: u16,
}

impl ClusterNodeEndpoint {
    #[must_use]
    pub fn addr_key(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
}

/// Primary + healthy online replicas for a Cluster hash-slot shard.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardRoute {
    pub primary: ClusterNodeEndpoint,
    pub replicas: Vec<ClusterNodeEndpoint>,
}

/// Cached 16384-slot Cluster topology table.
#[derive(Debug)]
pub struct ClusterTopology {
    slots: Vec<Option<usize>>,
    shards: Vec<ShardRoute>,
    replica_rr: AtomicUsize,
}

impl Clone for ClusterTopology {
    fn clone(&self) -> Self {
        Self {
            slots: self.slots.clone(),
            shards: self.shards.clone(),
            replica_rr: AtomicUsize::new(self.replica_rr.load(Ordering::Relaxed)),
        }
    }
}

impl Default for ClusterTopology {
    fn default() -> Self {
        Self::empty()
    }
}

impl ClusterTopology {
    /// Construct an empty unpopulated 16384-slot table.
    #[must_use]
    pub fn empty() -> Self {
        Self {
            slots: vec![None; CLUSTER_SLOTS_COUNT],
            shards: Vec::new(),
            replica_rr: AtomicUsize::new(0),
        }
    }

    /// Construct a 1-shard initial fallback topology pointing to a single seed endpoint.
    #[must_use]
    pub fn initial_seed_fallback(host: String, port: u16) -> Self {
        let mut topo = Self::empty();
        topo.shards.push(ShardRoute {
            primary: ClusterNodeEndpoint { host, port },
            replicas: Vec::new(),
        });
        topo
    }

    /// Parse `CLUSTER SHARDS` response (RESP3 `Array[Map]` or RESP2 flat `Array`).
    pub fn from_cluster_shards(resp: &RespValue, use_tls: bool) -> Result<Self, RespError> {
        let val = resp.unattributed();
        if let RespValue::SimpleError(msg) | RespValue::BulkError(msg) = val {
            return Err(RespError::from_server_error(msg));
        }
        let Some(shard_entries) = val.as_slice() else {
            return Err(RespError::data("CLUSTER SHARDS response was not an array"));
        };
        let mut topo = Self::empty();
        for entry in shard_entries {
            let Some((slot_pairs, nodes)) = parse_shard_entry(entry, use_tls)? else {
                continue;
            };
            let mut primary: Option<ClusterNodeEndpoint> = None;
            let mut replicas = Vec::new();
            for node in nodes {
                match node.role.as_str() {
                    "master" | "primary" => {
                        if primary.is_none() || node.health == "online" {
                            primary = Some(node.endpoint);
                        }
                    }
                    "replica" | "slave" if node.health == "online" => {
                        replicas.push(node.endpoint);
                    }
                    _ => {}
                }
            }
            let Some(primary_ep) = primary else {
                continue;
            };
            let shard_idx = topo.shards.len();
            topo.shards.push(ShardRoute {
                primary: primary_ep,
                replicas,
            });
            for (start, end) in slot_pairs {
                topo.assign_slot_range(start, end, shard_idx);
            }
        }
        if topo.shards.is_empty() {
            return Err(RespError::operational(
                "CLUSTER SHARDS returned zero healthy primary shards",
                true,
            ));
        }
        Ok(topo)
    }

    /// Parse legacy `CLUSTER SLOTS` response, substituting `fallback_host` when a node reports an empty host.
    pub fn from_cluster_slots_with_fallback(
        resp: &RespValue,
        fallback_host: Option<&str>,
    ) -> Result<Self, RespError> {
        let val = resp.unattributed();
        if let RespValue::SimpleError(msg) | RespValue::BulkError(msg) = val {
            return Err(RespError::from_server_error(msg));
        }
        let Some(rows) = val.as_slice() else {
            return Err(RespError::data("CLUSTER SLOTS response was not an array"));
        };
        let mut topo = Self::empty();
        let mut primary_index: Vec<(ClusterNodeEndpoint, usize)> = Vec::new();

        for row in rows {
            let Some(cols) = row.as_slice() else {
                continue;
            };
            if cols.len() < 3 {
                continue;
            }
            let start = cols[0]
                .as_i64()
                .and_then(|v| u16::try_from(v).ok())
                .ok_or_else(|| RespError::data("Invalid CLUSTER SLOTS start slot"))?;
            let end = cols[1]
                .as_i64()
                .and_then(|v| u16::try_from(v).ok())
                .ok_or_else(|| RespError::data("Invalid CLUSTER SLOTS end slot"))?;
            let Some(primary_ep) = parse_slots_node(&cols[2], fallback_host) else {
                continue;
            };
            let mut replicas = Vec::new();
            for rep_node in &cols[3..] {
                if let Some(ep) = parse_slots_node(rep_node, fallback_host) {
                    replicas.push(ep);
                }
            }
            let shard_idx = if let Some((_, existing_idx)) =
                primary_index.iter().find(|(ep, _)| *ep == primary_ep)
            {
                let idx = *existing_idx;
                if topo.shards[idx].replicas.is_empty() && !replicas.is_empty() {
                    topo.shards[idx].replicas = replicas;
                }
                idx
            } else {
                let idx = topo.shards.len();
                primary_index.push((primary_ep.clone(), idx));
                topo.shards.push(ShardRoute {
                    primary: primary_ep,
                    replicas,
                });
                idx
            };
            topo.assign_slot_range(start, end, shard_idx);
        }

        if topo.shards.is_empty() {
            return Err(RespError::operational(
                "CLUSTER SLOTS returned zero shards",
                true,
            ));
        }
        Ok(topo)
    }

    fn assign_slot_range(&mut self, start: u16, end: u16, shard_idx: usize) {
        let s = usize::from(start).min(CLUSTER_SLOTS_COUNT.saturating_sub(1));
        let e = usize::from(end).min(CLUSTER_SLOTS_COUNT.saturating_sub(1));
        if s <= e {
            for slot in &mut self.slots[s..=e] {
                *slot = Some(shard_idx);
            }
        }
    }

    /// Update a single slot owner immediately upon receiving a `-MOVED` redirect.
    pub fn update_moved_slot(&mut self, slot: u16, host: &str, port: u16) {
        if usize::from(slot) >= CLUSTER_SLOTS_COUNT {
            return;
        }
        let target = ClusterNodeEndpoint {
            host: host.to_string(),
            port,
        };
        let shard_idx = if let Some(pos) = self.shards.iter().position(|s| s.primary == target) {
            pos
        } else {
            let pos = self.shards.len();
            self.shards.push(ShardRoute {
                primary: target,
                replicas: Vec::new(),
            });
            pos
        };
        self.slots[usize::from(slot)] = Some(shard_idx);
    }

    /// Choose `(endpoint, is_replica)` for `slot`.
    #[must_use]
    pub fn route_for_slot(
        &self,
        slot: u16,
        read_only: bool,
        read_from_replicas: bool,
    ) -> Option<(ClusterNodeEndpoint, bool)> {
        let shard_idx = self.slots.get(usize::from(slot)).copied().flatten()?;
        let shard = self.shards.get(shard_idx)?;
        if read_only && read_from_replicas && !shard.replicas.is_empty() {
            let idx = self.replica_rr.fetch_add(1, Ordering::Relaxed) % shard.replicas.len();
            return Some((shard.replicas[idx].clone(), true));
        }
        Some((shard.primary.clone(), false))
    }

    /// Pick any primary endpoint (for keyless commands or topology refresh).
    #[must_use]
    pub fn any_primary(&self) -> Option<ClusterNodeEndpoint> {
        self.shards.first().map(|s| s.primary.clone())
    }

    /// Return unique primary endpoints across all known shards.
    #[must_use]
    pub fn primary_nodes(&self) -> Vec<ClusterNodeEndpoint> {
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for shard in &self.shards {
            if seen.insert(shard.primary.clone()) {
                out.push(shard.primary.clone());
            }
        }
        out
    }

    #[must_use]
    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    /// Return a mapping from slot index to `(primary host, primary port)`.
    #[must_use]
    pub fn slot_map(&self) -> std::collections::HashMap<u16, (String, u16)> {
        let mut map = std::collections::HashMap::new();
        for (slot, shard_opt) in self.slots.iter().enumerate() {
            if let Some(shard_idx) = shard_opt
                && let Some(shard) = self.shards.get(*shard_idx)
            {
                map.insert(
                    slot as u16,
                    (shard.primary.host.clone(), shard.primary.port),
                );
            }
        }
        map
    }
}

struct ParsedShardNode {
    endpoint: ClusterNodeEndpoint,
    role: String,
    health: String,
}

type ParsedShardEntry = (Vec<(u16, u16)>, Vec<ParsedShardNode>);

fn parse_shard_entry(
    entry: &RespValue,
    use_tls: bool,
) -> Result<Option<ParsedShardEntry>, RespError> {
    let mut slots_val: Option<&RespValue> = None;
    let mut nodes_val: Option<&RespValue> = None;

    match entry.unattributed() {
        RespValue::Map(pairs) => {
            for (k, v) in pairs {
                if let Some(name) = k.as_str() {
                    if name.eq_ignore_ascii_case("slots") {
                        slots_val = Some(v);
                    } else if name.eq_ignore_ascii_case("nodes") {
                        nodes_val = Some(v);
                    }
                }
            }
        }
        RespValue::Array(flat) => {
            for [k, v] in flat.as_chunks::<2>().0 {
                if let Some(name) = k.as_str() {
                    if name.eq_ignore_ascii_case("slots") {
                        slots_val = Some(v);
                    } else if name.eq_ignore_ascii_case("nodes") {
                        nodes_val = Some(v);
                    }
                }
            }
        }
        _ => return Ok(None),
    }

    let Some(slots_arr) = slots_val.and_then(RespValue::as_slice) else {
        return Ok(None);
    };
    let mut slot_pairs = Vec::new();
    for [s_val, e_val] in slots_arr.as_chunks::<2>().0 {
        if let (Some(s), Some(e)) = (s_val.as_i64(), e_val.as_i64())
            && let (Ok(s16), Ok(e16)) = (u16::try_from(s), u16::try_from(e))
        {
            slot_pairs.push((s16, e16));
        }
    }

    let Some(nodes_arr) = nodes_val.and_then(RespValue::as_slice) else {
        return Ok(None);
    };
    let mut parsed_nodes = Vec::with_capacity(nodes_arr.len());
    for node_val in nodes_arr {
        if let Some(n) = parse_shard_node(node_val, use_tls) {
            parsed_nodes.push(n);
        }
    }
    Ok(Some((slot_pairs, parsed_nodes)))
}

fn parse_shard_node(val: &RespValue, use_tls: bool) -> Option<ParsedShardNode> {
    let mut endpoint_str: Option<String> = None;
    let mut ip_str: Option<String> = None;
    let mut port_val: Option<u16> = None;
    let mut tls_port_val: Option<u16> = None;
    let mut role = String::new();
    let mut health = "online".to_string();

    let mut visit = |k: &RespValue, v: &RespValue| {
        let Some(key_name) = k.as_str() else {
            return;
        };
        match key_name.to_ascii_lowercase().as_str() {
            "endpoint" => {
                if let Some(s) = v.as_str()
                    && !s.is_empty()
                {
                    endpoint_str = Some(s.into_owned());
                }
            }
            "ip" => {
                if let Some(s) = v.as_str()
                    && !s.is_empty()
                {
                    ip_str = Some(s.into_owned());
                }
            }
            "port" => {
                if let Some(p) = v.as_i64().and_then(|n| u16::try_from(n).ok())
                    && p > 0
                {
                    port_val = Some(p);
                }
            }
            "tls-port" => {
                if let Some(p) = v.as_i64().and_then(|n| u16::try_from(n).ok())
                    && p > 0
                {
                    tls_port_val = Some(p);
                }
            }
            "role" => {
                if let Some(s) = v.as_str() {
                    role = s.to_ascii_lowercase();
                }
            }
            "health" => {
                if let Some(s) = v.as_str() {
                    health = s.to_ascii_lowercase();
                }
            }
            _ => {}
        }
    };

    match val.unattributed() {
        RespValue::Map(pairs) => {
            for (k, v) in pairs {
                visit(k, v);
            }
        }
        RespValue::Array(flat) => {
            for [k, v] in flat.as_chunks::<2>().0 {
                visit(k, v);
            }
        }
        _ => return None,
    }

    let host = endpoint_str.or(ip_str)?;
    let port = if use_tls {
        tls_port_val.or(port_val)?
    } else {
        port_val.or(tls_port_val)?
    };
    Some(ParsedShardNode {
        endpoint: ClusterNodeEndpoint { host, port },
        role,
        health,
    })
}

fn parse_slots_node(val: &RespValue, fallback_host: Option<&str>) -> Option<ClusterNodeEndpoint> {
    let items = val.as_slice()?;
    if items.len() < 2 {
        return None;
    }
    let raw_host = match items[0].unattributed() {
        RespValue::Null => String::new(),
        other => other.as_str()?.into_owned(),
    };
    let host = if raw_host.is_empty() {
        fallback_host.unwrap_or_default().to_string()
    } else {
        raw_host
    };
    if host.is_empty() {
        return None;
    }
    let port = items[1].as_i64().and_then(|n| u16::try_from(n).ok())?;
    if port == 0 {
        return None;
    }
    Some(ClusterNodeEndpoint { host, port })
}

/// Validate that all keys in a multi-key command resolve to the exact same Cluster hash slot.
pub fn validate_cluster_keys_same_slot(keys: &[&[u8]]) -> Result<Option<u16>, RespError> {
    let Some(first) = keys.first() else {
        return Ok(None);
    };
    let slot0 = hash_slot(first);
    for key in &keys[1..] {
        let slot = hash_slot(key);
        if slot != slot0 {
            return Err(RespError::programming(format!(
                "CROSSSLOT Keys in request don't hash to the same slot ({slot0} != {slot})"
            )));
        }
    }
    Ok(Some(slot0))
}

/// Determine whether a RESP command can safely be dispatched to a `READONLY` replica.
#[must_use]
pub fn is_read_only_command(cmd: &[u8]) -> bool {
    const READ_ONLY_CMDS: &[&[u8]] = &[
        b"GET",
        b"MGET",
        b"EXISTS",
        b"TTL",
        b"PTTL",
        b"STRLEN",
        b"HGET",
        b"HGETALL",
        b"HMGET",
        b"HTTL",
        b"HPTTL",
        b"HEXISTS",
        b"HLEN",
        b"ZRANGE",
        b"ZRANGEBYSCORE",
        b"ZSCORE",
        b"XRANGE",
        b"XREVRANGE",
        b"XLEN",
        b"LRANGE",
        b"LLEN",
        b"SMEMBERS",
        b"SISMEMBER",
        b"SCARD",
    ];
    READ_ONLY_CMDS
        .iter()
        .any(|candidate| cmd.eq_ignore_ascii_case(candidate))
}

fn matches_ascii_cmd(token: &[u8], list: &[&[u8]]) -> bool {
    list.iter()
        .any(|candidate| token.eq_ignore_ascii_case(candidate))
}

/// Determine whether a RESP command may mutate keys, switch databases, or alter tracking state.
///
/// Kept separate from [`is_read_only_command`] so commands like `PUBLISH` and `SPUBLISH`
/// preserve the local L1 cache without being routed to `READONLY` replicas.
#[must_use]
pub(crate) fn command_may_invalidate_cache(args: &[Vec<u8>]) -> bool {
    const NON_MUTATING_CMDS: &[&[u8]] = &[
        b"PING",
        b"ECHO",
        b"INFO",
        b"DBSIZE",
        b"SCAN",
        b"TIME",
        b"PUBLISH",
        b"SPUBLISH",
        b"PUBSUB",
        b"TYPE",
        b"KEYS",
        b"RANDOMKEY",
        b"EXPIRETIME",
        b"PEXPIRETIME",
        b"GETRANGE",
        b"SUBSTR",
        b"GETBIT",
        b"BITCOUNT",
        b"BITPOS",
        b"HKEYS",
        b"HVALS",
        b"HSCAN",
        b"HSTRLEN",
        b"HRANDFIELD",
        b"HEXPIRETIME",
        b"HPEXPIRETIME",
        b"SSCAN",
        b"SMISMEMBER",
        b"SRANDMEMBER",
        b"SDIFF",
        b"SINTER",
        b"SINTERCARD",
        b"SUNION",
        b"ZSCAN",
        b"ZCARD",
        b"ZCOUNT",
        b"ZLEXCOUNT",
        b"ZRANK",
        b"ZREVRANK",
        b"ZREVRANGE",
        b"ZREVRANGEBYSCORE",
        b"ZRANGEBYLEX",
        b"ZREVRANGEBYLEX",
        b"ZMSCORE",
        b"ZRANDMEMBER",
        b"LINDEX",
        b"LPOS",
        b"XINFO",
        b"XPENDING",
        b"XREAD",
        b"DUMP",
        b"OBJECT",
        b"MEMORY",
        b"ROLE",
        b"LASTSAVE",
        b"COMMAND",
        b"SENTINEL",
        b"WAIT",
        b"WAITAOF",
        b"WATCH",
        b"UNWATCH",
        b"DISCARD",
        b"ASKING",
        b"EVAL_RO",
        b"EVALSHA_RO",
        b"FCALL_RO",
        b"SORT_RO",
        b"GEOPOS",
        b"GEODIST",
        b"GEOHASH",
        b"GEOSEARCH",
    ];
    const SAFE_CLIENT_SUBCMDS: &[&[u8]] = &[
        b"ID",
        b"GETNAME",
        b"SETNAME",
        b"SETINFO",
        b"INFO",
        b"LIST",
        b"GETREDIR",
        b"TRACKINGINFO",
        b"HELP",
        b"CAPA",
        b"NO-EVICT",
        b"NO-TOUCH",
        b"PAUSE",
        b"UNPAUSE",
        b"UNBLOCK",
    ];
    const SAFE_SCRIPT_SUBCMDS: &[&[u8]] = &[b"EXISTS", b"LOAD", b"SHOW", b"FLUSH", b"HELP"];
    const SAFE_CLUSTER_SUBCMDS: &[&[u8]] = &[
        b"INFO",
        b"NODES",
        b"SHARDS",
        b"SLOTS",
        b"KEYSLOT",
        b"MYID",
        b"MYSHARDID",
        b"LINKS",
        b"COUNTKEYSINSLOT",
        b"GETKEYSINSLOT",
        b"HELP",
    ];
    const SAFE_CONFIG_SUBCMDS: &[&[u8]] = &[b"GET", b"HELP"];

    let Some(cmd) = args.first() else {
        return false;
    };
    if is_read_only_command(cmd) || matches_ascii_cmd(cmd, NON_MUTATING_CMDS) {
        return false;
    }
    if cmd.eq_ignore_ascii_case(b"CLIENT") {
        return !args
            .get(1)
            .is_some_and(|sub| matches_ascii_cmd(sub, SAFE_CLIENT_SUBCMDS));
    }
    if cmd.eq_ignore_ascii_case(b"SCRIPT") {
        return !args
            .get(1)
            .is_some_and(|sub| matches_ascii_cmd(sub, SAFE_SCRIPT_SUBCMDS));
    }
    if cmd.eq_ignore_ascii_case(b"CLUSTER") {
        return !args
            .get(1)
            .is_some_and(|sub| matches_ascii_cmd(sub, SAFE_CLUSTER_SUBCMDS));
    }
    if cmd.eq_ignore_ascii_case(b"CONFIG") {
        return !args
            .get(1)
            .is_some_and(|sub| matches_ascii_cmd(sub, SAFE_CONFIG_SUBCMDS));
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cmd(parts: &[&str]) -> Vec<Vec<u8>> {
        parts.iter().map(|p| p.as_bytes().to_vec()).collect()
    }

    #[test]
    fn cache_invalidation_classifier_separates_from_replica_routing() {
        for safe in [
            &[][..],
            &["GET", "k"],
            &["PING"],
            &["ping", "hi"],
            &["ECHO", "hello"],
            &["INFO", "server"],
            &["DBSIZE"],
            &["SCAN", "0"],
            &["TIME"],
            &["PUBLISH", "ch", "msg"],
            &["SPUBLISH", "sch", "msg"],
            &["CLIENT", "ID"],
            &["CLIENT", "GETNAME"],
            &["CLIENT", "SETNAME", "vtb"],
            &["CLIENT", "INFO"],
            &["CLIENT", "LIST"],
            &["CLIENT", "TRACKINGINFO"],
            &["CLIENT", "CAPA", "redirect"],
            &["SCRIPT", "LOAD", "return 1"],
            &["CLUSTER", "SHARDS"],
            &["CONFIG", "GET", "maxmemory"],
        ] {
            assert!(
                !command_may_invalidate_cache(&cmd(safe)),
                "expected {safe:?} to preserve L1 cache"
            );
        }

        for evicting in [
            &["SELECT", "1"][..],
            &["FLUSHDB"],
            &["FLUSHALL"],
            &["SWAPDB", "0", "1"],
            &["RESET"],
            &["HELLO", "2"],
            &["CLIENT"],
            &["CLIENT", "TRACKING", "ON"],
            &["CLIENT", "TRACKING", "OFF"],
            &["CLIENT", "CACHING", "NO"],
            &["CLIENT", "KILL", "ID", "1"],
            &["SET", "k", "v"],
            &["DEL", "k"],
            &["MSET", "a", "1", "b", "2"],
            &["RENAME", "a", "b"],
            &["GETDEL", "k"],
            &["EVAL", "return 1", "0"],
            &["EVALSHA", "deadbeef", "0"],
            &["MULTI"],
            &["EXEC"],
            &["CLUSTER", "RESET"],
            &["CONFIG", "SET", "maxmemory", "0"],
        ] {
            assert!(
                command_may_invalidate_cache(&cmd(evicting)),
                "expected {evicting:?} to invalidate L1 cache"
            );
        }

        assert!(!is_read_only_command(b"PUBLISH"));
        assert!(!is_read_only_command(b"SPUBLISH"));
        assert!(!is_read_only_command(b"publish"));
        assert!(!is_read_only_command(b"spublish"));
    }
}
