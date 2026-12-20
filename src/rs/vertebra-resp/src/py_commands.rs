//! Shared PyO3 RESP command argument builders, engine executors, and reply converters
//! used by `vertebra-redis` and `vertebra-valkey`.

use std::sync::Arc;

use bytes::Bytes;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict, PyList, PyTuple};
use vertebra_db::py_async::block_on_db;

use crate::client::py_helpers::{
    decode_hgetall_py, decode_pipeline_py, extract_bytes_arg, extract_bytes_list,
    extract_command_arg, extract_command_arg_list, py_seq_to_redis_args,
};
use crate::client::{
    PipelineDecoder, QueuedCommand, RespEngine, build_hset_cmd, build_scan_cmd, build_set_cmd,
};
use crate::codec::{
    RespValue, build_hash_expire_cmd, build_hash_field_query_cmd, decode_int_list, resp_to_py,
};
use crate::error::RespError;
use crate::pubsub::{
    CommandDrivenListener, PubSubMessageTuple, RespListenerCore, SUBSCRIBE_CONFIRM_TIMEOUT,
};
use crate::streams::{
    build_xack, build_xadd, build_xautoclaim, build_xdel, build_xgroup_create, build_xrange,
    build_xreadgroup, build_zadd, build_zrangebyscore, build_zrem, decode_xautoclaim_py,
    decode_xrange_py, decode_xreadgroup_py,
};

/// Options for RESP `SET`.
#[derive(Debug, Clone, Copy, Default)]
pub struct SetOptions {
    pub px: Option<i64>,
    pub ex: Option<i64>,
    pub nx: bool,
    pub xx: bool,
}

/// Options for RESP `XADD`.
#[derive(Debug, Clone)]
pub struct XAddOptions {
    pub id: String,
    pub maxlen: Option<u64>,
    pub approximate: bool,
    pub nomkstream: bool,
}

/// Options for RESP `XREADGROUP`.
#[derive(Debug, Clone, Copy, Default)]
pub struct XReadGroupOptions {
    pub count: Option<u64>,
    pub block_ms: Option<u64>,
    pub noack: bool,
}

/// Options for RESP `XAUTOCLAIM`.
#[derive(Debug, Clone)]
pub struct XAutoClaimOptions {
    pub min_idle_ms: u64,
    pub start_id: String,
    pub count: Option<u64>,
    pub justid: bool,
}

/// Options for RESP `ZADD`.
#[derive(Debug, Clone, Copy, Default)]
pub struct ZAddOptions {
    pub nx: bool,
    pub xx: bool,
    pub gt: bool,
    pub lt: bool,
    pub ch: bool,
    pub allow_empty: bool,
}

/// Options for RESP `ZRANGEBYSCORE`.
#[derive(Debug, Clone, Copy, Default)]
pub struct ZRangeByScoreOptions {
    pub withscores: bool,
    pub offset: Option<u64>,
    pub count: Option<u64>,
}

// --- Shared command argument builders ---

/// Build `GET <key>`.
#[must_use]
pub fn build_get_args(key: &[u8]) -> Vec<Vec<u8>> {
    vec![b"GET".to_vec(), key.to_vec()]
}

/// Build `SET <key> <value> [PX ms | EX s] [NX | XX]`.
pub fn build_set_args(
    key: &[u8],
    value: &[u8],
    opts: SetOptions,
) -> Result<Vec<Vec<u8>>, RespError> {
    build_set_cmd(key, value, opts.px, opts.ex, opts.nx, opts.xx)
}

/// Build a multi-key command `<op> <key>...`.
#[must_use]
pub fn build_multi_key_args(op: &str, keys: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let mut cmd = Vec::with_capacity(1 + keys.len());
    cmd.push(op.as_bytes().to_vec());
    cmd.extend(keys.iter().cloned());
    cmd
}

/// Build `DEL <key>...`.
#[must_use]
pub fn build_del_args(keys: &[Vec<u8>]) -> Vec<Vec<u8>> {
    build_multi_key_args("DEL", keys)
}

/// Build `UNLINK <key>...`.
#[must_use]
pub fn build_unlink_args(keys: &[Vec<u8>]) -> Vec<Vec<u8>> {
    build_multi_key_args("UNLINK", keys)
}

/// Build `PTTL <key>`.
#[must_use]
pub fn build_pttl_args(key: &[u8]) -> Vec<Vec<u8>> {
    vec![b"PTTL".to_vec(), key.to_vec()]
}

/// Build `SCAN <cursor> [MATCH <pattern>] [COUNT <n>]`.
#[must_use]
pub fn build_scan_args(
    cursor: u64,
    match_pattern: Option<&str>,
    count: Option<u64>,
) -> Vec<Vec<u8>> {
    build_scan_cmd(cursor, match_pattern, count)
}

/// Build `FLUSHDB [ASYNC]`.
#[must_use]
pub fn build_flushdb_args(asynchronous: bool) -> Vec<Vec<u8>> {
    let mut cmd = vec![b"FLUSHDB".to_vec()];
    if asynchronous {
        cmd.push(b"ASYNC".to_vec());
    }
    cmd
}

/// Build `PUBLISH <channel> <message>`.
#[must_use]
pub fn build_publish_args(channel: &str, message: &[u8]) -> Vec<Vec<u8>> {
    vec![
        b"PUBLISH".to_vec(),
        channel.as_bytes().to_vec(),
        message.to_vec(),
    ]
}

/// Build `SPUBLISH <shard_channel> <message>`.
#[must_use]
pub fn build_spublish_args(shard_channel: &str, message: &[u8]) -> Vec<Vec<u8>> {
    vec![
        b"SPUBLISH".to_vec(),
        shard_channel.as_bytes().to_vec(),
        message.to_vec(),
    ]
}

/// Build `XGROUP CREATE <stream> <group> <id> [MKSTREAM]`.
#[must_use]
pub fn build_xgroup_create_args(
    stream: &[u8],
    group: &str,
    id: &str,
    mkstream: bool,
) -> Vec<Vec<u8>> {
    build_xgroup_create(stream, group, id, mkstream)
}

/// Build `XADD <stream> [NOMKSTREAM] [MAXLEN [~] <maxlen>] <id> <field> <value> ...`.
pub fn build_xadd_args(
    stream: &[u8],
    fields: &[(Vec<u8>, Vec<u8>)],
    opts: &XAddOptions,
) -> Result<Vec<Vec<u8>>, RespError> {
    build_xadd(
        stream,
        fields,
        &opts.id,
        opts.maxlen,
        opts.approximate,
        opts.nomkstream,
    )
}

/// Build `XREADGROUP GROUP <group> <consumer> [COUNT <n>] [BLOCK <ms>] [NOACK] STREAMS ...`.
pub fn build_xreadgroup_args(
    group: &str,
    consumer: &str,
    streams: &[(Vec<u8>, String)],
    opts: XReadGroupOptions,
) -> Result<Vec<Vec<u8>>, RespError> {
    build_xreadgroup(
        group,
        consumer,
        streams,
        opts.count,
        opts.block_ms,
        opts.noack,
    )
}

/// Build `XACK <stream> <group> <id> ...`.
pub fn build_xack_args(
    stream: &[u8],
    group: &str,
    ids: &[String],
) -> Result<Vec<Vec<u8>>, RespError> {
    build_xack(stream, group, ids)
}

/// Build `XAUTOCLAIM <stream> <group> <consumer> <min-idle-ms> <start> [COUNT <n>] [JUSTID]`.
#[must_use]
pub fn build_xautoclaim_args(
    stream: &[u8],
    group: &str,
    consumer: &str,
    opts: &XAutoClaimOptions,
) -> Vec<Vec<u8>> {
    build_xautoclaim(
        stream,
        group,
        consumer,
        opts.min_idle_ms,
        &opts.start_id,
        opts.count,
        opts.justid,
    )
}

/// Build `XRANGE <stream> <start> <end> [COUNT <n>]`.
#[must_use]
pub fn build_xrange_args(
    stream: &[u8],
    start: &str,
    end: &str,
    count: Option<u64>,
) -> Vec<Vec<u8>> {
    build_xrange(stream, start, end, count)
}

/// Build `XDEL <stream> <id> ...`.
pub fn build_xdel_args(stream: &[u8], ids: &[String]) -> Result<Vec<Vec<u8>>, RespError> {
    build_xdel(stream, ids)
}

/// Build `ZADD <key> [NX|XX] [GT|LT] [CH] <score> <member> ...`.
pub fn build_zadd_args(
    key: &[u8],
    members: &[(Vec<u8>, f64)],
    opts: ZAddOptions,
) -> Result<Vec<Vec<u8>>, RespError> {
    build_zadd(key, members, opts.nx, opts.xx, opts.gt, opts.lt, opts.ch)
}

/// Build `ZRANGEBYSCORE <key> <min> <max> [WITHSCORES] [LIMIT <offset> <count>]`.
#[must_use]
pub fn build_zrangebyscore_args(
    key: &[u8],
    min: &str,
    max: &str,
    opts: ZRangeByScoreOptions,
) -> Vec<Vec<u8>> {
    build_zrangebyscore(key, min, max, opts.withscores, opts.offset, opts.count)
}

/// Build `ZREM <key> <member> ...`.
#[must_use]
pub fn build_zrem_args(key: &[u8], members: &[Vec<u8>]) -> Vec<Vec<u8>> {
    build_zrem(key, members)
}

/// Build `INCRBY <key> <amount>`.
#[must_use]
pub fn build_incrby_args(key: &[u8], amount: i64) -> Vec<Vec<u8>> {
    vec![
        b"INCRBY".to_vec(),
        key.to_vec(),
        amount.to_string().into_bytes(),
    ]
}

/// Build `DECRBY <key> <amount>`.
#[must_use]
pub fn build_decrby_args(key: &[u8], amount: i64) -> Vec<Vec<u8>> {
    vec![
        b"DECRBY".to_vec(),
        key.to_vec(),
        amount.to_string().into_bytes(),
    ]
}

/// Build `HSET <key> <field> <value> ...`.
#[must_use]
pub fn build_hset_args(key: &[u8], pairs: &[(Vec<u8>, Vec<u8>)]) -> Vec<Vec<u8>> {
    build_hset_cmd(key, pairs)
}

/// Build `HGET <key> <field>`.
#[must_use]
pub fn build_hget_args(key: &[u8], field: &[u8]) -> Vec<Vec<u8>> {
    vec![b"HGET".to_vec(), key.to_vec(), field.to_vec()]
}

/// Build `HGETALL <key>`.
#[must_use]
pub fn build_hgetall_args(key: &[u8]) -> Vec<Vec<u8>> {
    vec![b"HGETALL".to_vec(), key.to_vec()]
}

/// Build `HDEL <key> <field> ...`.
pub fn build_hdel_args(key: &[u8], fields: &[Vec<u8>]) -> Result<Vec<Vec<u8>>, RespError> {
    if fields.is_empty() {
        return Err(RespError::programming("HDEL requires at least one field"));
    }
    let mut cmd = Vec::with_capacity(2 + fields.len());
    cmd.push(b"HDEL".to_vec());
    cmd.push(key.to_vec());
    cmd.extend(fields.iter().cloned());
    Ok(cmd)
}

/// Build Valkey 9.0 hash-field expiration (`HEXPIRE`, `HPEXPIRE`, `HEXPIREAT`, `HPEXPIREAT`).
pub fn build_hash_expire_args(
    cmd_name: &str,
    key: &[u8],
    ttl_val: i64,
    condition: Option<&str>,
    fields: &[Vec<u8>],
) -> Result<Vec<Vec<u8>>, RespError> {
    build_hash_expire_cmd(cmd_name, key, ttl_val, condition, fields)
}

/// Build Valkey 9.0 hash-field TTL query/persist (`HTTL`, `HPTTL`, `HPERSIST`).
pub fn build_hash_field_query_args(
    cmd_name: &str,
    key: &[u8],
    fields: &[Vec<u8>],
) -> Result<Vec<Vec<u8>>, RespError> {
    build_hash_field_query_cmd(cmd_name, key, fields)
}

// --- Shared engine executors ---

/// Establish at least one pooled connection (or cluster topology).
pub async fn exec_connect(engine: Arc<RespEngine>) -> Result<(), RespError> {
    engine.connect().await
}

/// Drop pooled connections, optionally update credentials, and reconnect.
pub async fn exec_reconnect(
    engine: Arc<RespEngine>,
    password: Option<String>,
) -> Result<(), RespError> {
    engine.reconnect(password).await
}

/// Execute `GET` honoring L1 client-side tracking cache.
pub async fn exec_get(engine: Arc<RespEngine>, key: Vec<u8>) -> Result<Option<Bytes>, RespError> {
    engine.get_bytes(key).await
}

/// Execute `SET` honoring L1 client-side tracking cache.
pub async fn exec_set(
    engine: Arc<RespEngine>,
    key: Vec<u8>,
    value: Vec<u8>,
    opts: SetOptions,
) -> Result<bool, RespError> {
    engine
        .set_bytes(key, value, opts.px, opts.ex, opts.nx, opts.xx)
        .await
}

/// Execute `DEL` across one or more keys.
pub async fn exec_del(engine: Arc<RespEngine>, keys: Vec<Vec<u8>>) -> Result<i64, RespError> {
    if keys.is_empty() {
        return Ok(0);
    }
    engine.multi_key_int_cmd("DEL", keys, true).await
}

/// Execute `UNLINK` across one or more keys.
pub async fn exec_unlink(engine: Arc<RespEngine>, keys: Vec<Vec<u8>>) -> Result<i64, RespError> {
    if keys.is_empty() {
        return Ok(0);
    }
    engine.multi_key_int_cmd("UNLINK", keys, true).await
}

/// Execute `PTTL <key>` and return the raw RESP reply.
pub async fn exec_pttl(engine: Arc<RespEngine>, key: Vec<u8>) -> Result<RespValue, RespError> {
    let cmd = build_pttl_args(&key);
    let key_refs = [key.as_slice()];
    engine.execute_command_routed(cmd, &key_refs, true).await
}

/// Execute `SCAN` and return `(next_cursor, keys)`.
pub async fn exec_scan(
    engine: Arc<RespEngine>,
    cursor: u64,
    match_pattern: Option<String>,
    count: Option<u64>,
) -> Result<(u64, Vec<Bytes>), RespError> {
    engine.scan(cursor, match_pattern, count).await
}

/// Execute `FLUSHDB [ASYNC]` across standalone or all cluster primaries.
pub async fn exec_flushdb(engine: Arc<RespEngine>, asynchronous: bool) -> Result<bool, RespError> {
    engine.flushdb(asynchronous).await
}

/// Execute `PUBLISH <channel> <message>`.
pub async fn exec_publish(
    engine: Arc<RespEngine>,
    channel: String,
    message: Vec<u8>,
) -> Result<i64, RespError> {
    engine.publish(&channel, message).await
}

/// Execute `SPUBLISH <shard_channel> <message>`.
pub async fn exec_spublish(
    engine: Arc<RespEngine>,
    shard_channel: String,
    message: Vec<u8>,
) -> Result<i64, RespError> {
    engine.spublish(&shard_channel, message).await
}

/// Execute an arbitrary raw RESP command with automatic cluster routing.
pub async fn exec_command(
    engine: Arc<RespEngine>,
    cmd: Vec<Vec<u8>>,
) -> Result<RespValue, RespError> {
    engine.execute_raw_command(cmd).await
}

/// Execute a batch of raw RESP commands as a pipeline.
pub async fn exec_raw_pipeline(
    engine: Arc<RespEngine>,
    cmds: Vec<Vec<Vec<u8>>>,
    atomic: bool,
) -> Result<Vec<RespValue>, RespError> {
    engine.execute_raw_pipeline(cmds, atomic).await
}

/// Execute a Lua script via `EVALSHA` with automatic `NOSCRIPT` fallback to `EVAL`.
pub async fn exec_eval(
    engine: Arc<RespEngine>,
    script: Vec<u8>,
    keys: Vec<Vec<u8>>,
    args: Vec<Vec<u8>>,
) -> Result<RespValue, RespError> {
    engine.eval_with_fallback(script, keys, args).await
}

/// Execute `XGROUP CREATE`.
pub async fn exec_xgroup_create(
    engine: Arc<RespEngine>,
    stream: Vec<u8>,
    group: String,
    id: String,
    mkstream: bool,
    ignore_busy: bool,
) -> Result<bool, RespError> {
    engine
        .xgroup_create(stream, &group, &id, mkstream, ignore_busy)
        .await
}

/// Execute `XADD` and return the created stream entry ID bytes.
pub async fn exec_xadd(
    engine: Arc<RespEngine>,
    stream: Vec<u8>,
    fields: Vec<(Vec<u8>, Vec<u8>)>,
    opts: XAddOptions,
) -> Result<Bytes, RespError> {
    engine
        .xadd(
            stream,
            &fields,
            &opts.id,
            opts.maxlen,
            opts.approximate,
            opts.nomkstream,
        )
        .await
}

/// Execute `XREADGROUP`.
pub async fn exec_xreadgroup(
    engine: Arc<RespEngine>,
    group: String,
    consumer: String,
    streams: Vec<(Vec<u8>, String)>,
    opts: XReadGroupOptions,
) -> Result<RespValue, RespError> {
    engine
        .xreadgroup(
            &group,
            &consumer,
            &streams,
            opts.count,
            opts.block_ms,
            opts.noack,
        )
        .await
}

/// Execute `XACK`. When `allow_empty` is true, an empty `ids` list returns `Ok(0)`.
pub async fn exec_xack(
    engine: Arc<RespEngine>,
    stream: Vec<u8>,
    group: String,
    ids: Vec<String>,
    allow_empty: bool,
) -> Result<i64, RespError> {
    if allow_empty && ids.is_empty() {
        return Ok(0);
    }
    engine.xack(stream, &group, &ids).await
}

/// Execute `XAUTOCLAIM`.
pub async fn exec_xautoclaim(
    engine: Arc<RespEngine>,
    stream: Vec<u8>,
    group: String,
    consumer: String,
    opts: XAutoClaimOptions,
) -> Result<RespValue, RespError> {
    engine
        .xautoclaim(
            stream,
            &group,
            &consumer,
            opts.min_idle_ms,
            &opts.start_id,
            opts.count,
            opts.justid,
        )
        .await
}

/// Execute `XRANGE`.
pub async fn exec_xrange(
    engine: Arc<RespEngine>,
    stream: Vec<u8>,
    start: String,
    end: String,
    count: Option<u64>,
) -> Result<RespValue, RespError> {
    engine.xrange(stream, &start, &end, count).await
}

/// Execute `XDEL`. When `allow_empty` is true, an empty `ids` list returns `Ok(0)`.
pub async fn exec_xdel(
    engine: Arc<RespEngine>,
    stream: Vec<u8>,
    ids: Vec<String>,
    allow_empty: bool,
) -> Result<i64, RespError> {
    if allow_empty && ids.is_empty() {
        return Ok(0);
    }
    engine.xdel(stream, &ids).await
}

/// Execute `ZADD`. When `opts.allow_empty` is true, an empty `members` list returns `Ok(0)`.
pub async fn exec_zadd(
    engine: Arc<RespEngine>,
    key: Vec<u8>,
    members: Vec<(Vec<u8>, f64)>,
    opts: ZAddOptions,
) -> Result<i64, RespError> {
    if opts.allow_empty && members.is_empty() {
        return Ok(0);
    }
    engine
        .zadd(key, &members, opts.nx, opts.xx, opts.gt, opts.lt, opts.ch)
        .await
}

/// Execute `ZRANGEBYSCORE`.
pub async fn exec_zrangebyscore(
    engine: Arc<RespEngine>,
    key: Vec<u8>,
    min: String,
    max: String,
    opts: ZRangeByScoreOptions,
) -> Result<RespValue, RespError> {
    engine
        .zrangebyscore(key, &min, &max, opts.withscores, opts.offset, opts.count)
        .await
}

/// Execute `ZREM`.
pub async fn exec_zrem(
    engine: Arc<RespEngine>,
    key: Vec<u8>,
    members: Vec<Vec<u8>>,
) -> Result<i64, RespError> {
    engine.zrem(key, &members).await
}

/// Execute `PING`.
pub async fn exec_ping(engine: Arc<RespEngine>) -> Result<bool, RespError> {
    engine.ping().await
}

/// Execute `MGET <key>...`.
pub async fn exec_mget(
    engine: Arc<RespEngine>,
    keys: Vec<Vec<u8>>,
) -> Result<Vec<Option<Bytes>>, RespError> {
    engine.mget_bytes(keys).await
}

/// Execute `EXISTS <key>...`.
pub async fn exec_exists(engine: Arc<RespEngine>, keys: Vec<Vec<u8>>) -> Result<i64, RespError> {
    engine.multi_key_int_cmd("EXISTS", keys, false).await
}

/// Execute `EXPIRE <key> <seconds>`.
pub async fn exec_expire(
    engine: Arc<RespEngine>,
    key: Vec<u8>,
    seconds: i64,
) -> Result<i64, RespError> {
    engine
        .single_key_int_arg_cmd("EXPIRE", key, Some(seconds), false)
        .await
}

/// Execute `PEXPIRE <key> <ms>`.
pub async fn exec_pexpire(
    engine: Arc<RespEngine>,
    key: Vec<u8>,
    ms: i64,
) -> Result<i64, RespError> {
    engine
        .single_key_int_arg_cmd("PEXPIRE", key, Some(ms), false)
        .await
}

/// Execute `TTL <key>`.
pub async fn exec_ttl(engine: Arc<RespEngine>, key: Vec<u8>) -> Result<i64, RespError> {
    engine.single_key_int_arg_cmd("TTL", key, None, true).await
}

async fn exec_single_key_i64(
    engine: Arc<RespEngine>,
    key: &[u8],
    cmd: Vec<Vec<u8>>,
    op: &str,
) -> Result<i64, RespError> {
    let key_refs = [key];
    let res = engine.execute_command_routed(cmd, &key_refs, false).await;
    engine.evict_local_cache_key(key);
    res?.as_i64()
        .ok_or_else(|| RespError::data(format!("Expected integer from {op}")))
}

/// Execute `INCRBY <key> <amount>`.
pub async fn exec_incrby(
    engine: Arc<RespEngine>,
    key: Vec<u8>,
    amount: i64,
) -> Result<i64, RespError> {
    let cmd = build_incrby_args(&key, amount);
    exec_single_key_i64(engine, &key, cmd, "INCRBY").await
}

/// Execute `DECRBY <key> <amount>`.
pub async fn exec_decrby(
    engine: Arc<RespEngine>,
    key: Vec<u8>,
    amount: i64,
) -> Result<i64, RespError> {
    let cmd = build_decrby_args(&key, amount);
    exec_single_key_i64(engine, &key, cmd, "DECRBY").await
}

/// Scan matching keys by prefix across primary shards and batch-`UNLINK` them.
pub async fn exec_scan_unlink_prefix(
    engine: Arc<RespEngine>,
    prefix: Vec<u8>,
    count: u64,
) -> Result<i64, RespError> {
    engine.scan_unlink_prefix(prefix, count).await
}

/// Execute `HSET <key> <field> <value> ...`.
pub async fn exec_hset(
    engine: Arc<RespEngine>,
    key: Vec<u8>,
    pairs: Vec<(Vec<u8>, Vec<u8>)>,
) -> Result<i64, RespError> {
    let cmd = build_hset_args(&key, &pairs);
    exec_single_key_i64(engine, &key, cmd, "HSET").await
}

/// Execute `HGET <key> <field>`.
pub async fn exec_hget(
    engine: Arc<RespEngine>,
    key: Vec<u8>,
    field: Vec<u8>,
) -> Result<Option<Bytes>, RespError> {
    let cmd = build_hget_args(&key, &field);
    let key_refs = [key.as_slice()];
    let resp = engine.execute_command_routed(cmd, &key_refs, true).await?;
    match resp.into_result()? {
        RespValue::Null => Ok(None),
        val => Ok(val.as_bytes().map(Bytes::copy_from_slice)),
    }
}

/// Execute `HGETALL <key>`.
pub async fn exec_hgetall(engine: Arc<RespEngine>, key: Vec<u8>) -> Result<RespValue, RespError> {
    let cmd = build_hgetall_args(&key);
    let key_refs = [key.as_slice()];
    engine.execute_command_routed(cmd, &key_refs, true).await
}

/// Execute `HDEL <key> <field> ...`.
pub async fn exec_hdel(
    engine: Arc<RespEngine>,
    key: Vec<u8>,
    fields: Vec<Vec<u8>>,
) -> Result<i64, RespError> {
    let cmd = build_hdel_args(&key, &fields)?;
    exec_single_key_i64(engine, &key, cmd, "HDEL").await
}

/// Execute Valkey 9.0 hash-field expiration (`HEXPIRE`, `HPEXPIRE`, `HEXPIREAT`, `HPEXPIREAT`).
pub async fn exec_hash_expire(
    engine: Arc<RespEngine>,
    cmd_name: &'static str,
    key: Vec<u8>,
    ttl_val: i64,
    fields: Vec<Vec<u8>>,
    condition: Option<String>,
) -> Result<Vec<i64>, RespError> {
    let cmd = build_hash_expire_args(cmd_name, &key, ttl_val, condition.as_deref(), &fields)?;
    let key_refs = [key.as_slice()];
    let resp = engine.execute_command_routed(cmd, &key_refs, false).await?;
    decode_int_list(resp)
}

/// Execute Valkey 9.0 hash-field TTL query/persist (`HTTL`, `HPTTL`, `HPERSIST`).
pub async fn exec_hash_field_query(
    engine: Arc<RespEngine>,
    cmd_name: &'static str,
    key: Vec<u8>,
    fields: Vec<Vec<u8>>,
    read_only: bool,
) -> Result<Vec<i64>, RespError> {
    let cmd = build_hash_field_query_args(cmd_name, &key, &fields)?;
    let key_refs = [key.as_slice()];
    let resp = engine
        .execute_command_routed(cmd, &key_refs, read_only)
        .await?;
    decode_int_list(resp)
}

/// Execute `SCRIPT LOAD <script>` across primary shards.
pub async fn exec_script_load(
    engine: Arc<RespEngine>,
    script: Vec<u8>,
) -> Result<String, RespError> {
    engine.script_load(script).await
}

/// Execute `EVALSHA` with optional `NOSCRIPT` fallback to `EVAL`.
pub async fn exec_evalsha(
    engine: Arc<RespEngine>,
    sha1: String,
    keys: Vec<Vec<u8>>,
    args: Vec<Vec<u8>>,
    fallback_script: Option<Vec<u8>>,
) -> Result<RespValue, RespError> {
    engine
        .evalsha_with_optional_fallback(sha1, keys, args, fallback_script)
        .await
}

/// Execute a typed pipeline batch (`transaction = true` wraps in `MULTI`/`EXEC`).
pub async fn exec_pipeline(
    engine: Arc<RespEngine>,
    commands: Vec<QueuedCommand>,
    transaction: bool,
) -> Result<Vec<(PipelineDecoder, RespValue)>, RespError> {
    engine
        .execute_pipeline_commands(commands, transaction)
        .await
}

// --- Shared reply-to-Python converters ---

/// Convert `()` to Python `None`.
pub fn reply_none(py: Python<'_>, (): ()) -> PyResult<Py<PyAny>> {
    Ok(py.None())
}

/// Discard a boolean acknowledgement and return Python `None`.
pub fn reply_bool_as_none(py: Python<'_>, _ok: bool) -> PyResult<Py<PyAny>> {
    Ok(py.None())
}

/// Convert `bool` to a Python `bool`.
pub fn reply_bool(py: Python<'_>, ok: bool) -> PyResult<Py<PyAny>> {
    Ok(PyBool::new(py, ok).to_owned().into_any().unbind())
}

/// Convert `i64` to a Python `int`.
pub fn reply_int(py: Python<'_>, n: i64) -> PyResult<Py<PyAny>> {
    Ok(n.into_pyobject(py)?.into_any().unbind())
}

/// Convert a positive integer count (`> 0`) to a Python `bool`.
pub fn reply_int_as_bool(py: Python<'_>, n: i64) -> PyResult<Py<PyAny>> {
    reply_bool(py, n > 0)
}

/// Convert `Bytes` to Python `bytes`.
pub fn reply_bytes(py: Python<'_>, bytes: Bytes) -> PyResult<Py<PyAny>> {
    Ok(PyBytes::new(py, &bytes).into_any().unbind())
}

/// Convert `Bytes` to a Python `str` using UTF-8 lossy decoding.
pub fn reply_bytes_as_str(py: Python<'_>, bytes: Bytes) -> PyResult<Py<PyAny>> {
    Ok(String::from_utf8_lossy(&bytes)
        .into_owned()
        .into_pyobject(py)?
        .into_any()
        .unbind())
}

/// Convert `Option<Bytes>` to Python `bytes | None`.
pub fn reply_opt_bytes(py: Python<'_>, opt: Option<Bytes>) -> PyResult<Py<PyAny>> {
    Ok(match opt {
        Some(b) => PyBytes::new(py, &b).into_any().unbind(),
        None => py.None(),
    })
}

/// Convert `Option<Bytes>` to `Option<Py<PyAny>>` carrying `bytes`.
#[must_use]
pub fn reply_opt_bytes_option(py: Python<'_>, opt: Option<Bytes>) -> Option<Py<PyAny>> {
    opt.map(|b| PyBytes::new(py, &b).into_any().unbind())
}

/// Convert `Vec<Option<Bytes>>` to Python `list[bytes | None]`.
pub fn reply_opt_bytes_list(py: Python<'_>, items: Vec<Option<Bytes>>) -> PyResult<Py<PyAny>> {
    let list = PyList::empty(py);
    for item in items {
        match item {
            Some(b) => list.append(PyBytes::new(py, &b))?,
            None => list.append(py.None())?,
        }
    }
    Ok(list.into_any().unbind())
}

/// Convert a `PTTL` RESP reply to `i64`, defaulting non-integers to `-2` (missing key).
#[must_use]
pub fn reply_pttl_or_missing(resp: RespValue) -> i64 {
    resp.as_i64().unwrap_or(-2)
}

/// Convert a `PTTL` RESP reply to a Python `int`, defaulting non-integers to `-2`.
pub fn reply_pttl_or_missing_py(py: Python<'_>, resp: RespValue) -> PyResult<Py<PyAny>> {
    reply_int(py, reply_pttl_or_missing(resp))
}

/// Convert a `PTTL` RESP reply to `i64`, returning a data error on non-integers.
pub fn reply_pttl_strict(resp: RespValue) -> Result<i64, RespError> {
    resp.as_i64()
        .ok_or_else(|| RespError::data("Expected integer reply from PTTL"))
}

/// Convert a `PTTL` RESP reply to a Python `int`, raising a data error on non-integers.
pub fn reply_pttl_strict_py(py: Python<'_>, resp: RespValue) -> PyResult<Py<PyAny>> {
    let n = reply_pttl_strict(resp).map_err(|e| e.to_py_err(py))?;
    reply_int(py, n)
}

/// Convert a `SCAN` result `(next_cursor, keys)` to Python `(int, list[bytes])`.
pub fn reply_scan(py: Python<'_>, (next_cursor, keys): (u64, Vec<Bytes>)) -> PyResult<Py<PyAny>> {
    let list = PyList::empty(py);
    for key in keys {
        list.append(PyBytes::new(py, &key))?;
    }
    let tuple = PyTuple::new(
        py,
        &[next_cursor.into_pyobject(py)?.into_any(), list.into_any()],
    )?;
    Ok(tuple.into_any().unbind())
}

/// Convert a generic [`RespValue`] to Python via [`resp_to_py`].
pub fn reply_resp(py: Python<'_>, val: RespValue) -> PyResult<Py<PyAny>> {
    resp_to_py(py, val)
}

/// Convert a list of [`RespValue`] pipeline replies to a Python `list`.
pub fn reply_resp_list(py: Python<'_>, values: Vec<RespValue>) -> PyResult<Py<PyAny>> {
    let list = PyList::empty(py);
    for val in values {
        list.append(resp_to_py(py, val)?)?;
    }
    Ok(list.into_any().unbind())
}

/// Convert an `XREADGROUP` [`RespValue`] into structured Python stream entries.
pub fn reply_xreadgroup_decoded(py: Python<'_>, val: RespValue) -> PyResult<Py<PyAny>> {
    decode_xreadgroup_py(py, val)
}

/// Convert an `XAUTOCLAIM` [`RespValue`] into structured Python entries.
pub fn reply_xautoclaim_decoded(py: Python<'_>, val: RespValue) -> PyResult<Py<PyAny>> {
    decode_xautoclaim_py(py, val)
}

/// Convert `XRANGE` [`RespValue`] into structured Python entries.
pub fn reply_xrange_decoded(py: Python<'_>, val: RespValue) -> PyResult<Py<PyAny>> {
    decode_xrange_py(py, val)
}

/// Convert `String` to a Python `str`.
pub fn reply_str(py: Python<'_>, s: String) -> PyResult<Py<PyAny>> {
    Ok(s.into_pyobject(py)?.into_any().unbind())
}

/// Convert `Vec<i64>` to a Python `list[int]`.
pub fn reply_int_list(py: Python<'_>, ints: Vec<i64>) -> PyResult<Py<PyAny>> {
    Ok(ints.into_pyobject(py)?.into_any().unbind())
}

/// Convert an `HGETALL` [`RespValue`] into Python `dict[bytes, bytes]`.
pub fn reply_hgetall(py: Python<'_>, val: RespValue) -> PyResult<Py<PyAny>> {
    decode_hgetall_py(py, val)
}

/// Convert typed pipeline results into a Python `list`.
pub fn reply_pipeline(
    py: Python<'_>,
    items: Vec<(PipelineDecoder, RespValue)>,
) -> PyResult<Py<PyAny>> {
    decode_pipeline_py(py, items)
}

// --- Shared PyO3 argument & listener helpers ---

/// Reject `SET` option combinations Redis cannot honor before any command is queued.
pub fn validate_set_options(ex: Option<i64>, px: Option<i64>, nx: bool, xx: bool) -> PyResult<()> {
    if ex.is_some() && px.is_some() {
        return Err(PyValueError::new_err("set() accepts ex or px, not both"));
    }
    if nx && xx {
        return Err(PyValueError::new_err("set() accepts nx or xx, not both"));
    }
    Ok(())
}

/// Extract a Python sequence of Redis stream IDs into owned UTF-8 strings.
pub fn extract_id_strings(ids: &Bound<'_, PyAny>) -> PyResult<Vec<String>> {
    let raw = py_seq_to_redis_args(ids)?;
    Ok(raw
        .into_iter()
        .map(|b| String::from_utf8_lossy(&b).into_owned())
        .collect())
}

/// Format `RespEngine::tracking_stats()` into a Python `{hits, misses, invalidations, entries}` dict.
pub fn tracking_stats_dict(py: Python<'_>, engine: &RespEngine) -> PyResult<Py<PyAny>> {
    let (hits, misses, invalidations, entries) = engine.tracking_stats();
    let dict = PyDict::new(py);
    dict.set_item("hits", hits)?;
    dict.set_item("misses", misses)?;
    dict.set_item("invalidations", invalidations)?;
    dict.set_item("entries", entries)?;
    Ok(dict.into_any().unbind())
}

/// Extract an optional Python sequence of byte-like arguments into `Vec<Vec<u8>>`.
pub fn extract_optional_bytes_list(obj: Option<&Bound<'_, PyAny>>) -> PyResult<Vec<Vec<u8>>> {
    match obj {
        Some(v) if !v.is_none() => extract_bytes_list(v),
        _ => Ok(Vec::new()),
    }
}

/// Extract an optional Python sequence of command arguments (`bytes`, `str`, `int`, `float`).
pub fn extract_optional_command_arg_list(obj: Option<&Bound<'_, PyAny>>) -> PyResult<Vec<Vec<u8>>> {
    match obj {
        Some(v) if !v.is_none() => extract_command_arg_list(v),
        _ => Ok(Vec::new()),
    }
}

/// Extract an optional Python byte-like argument into `Option<Vec<u8>>`.
pub fn extract_optional_bytes_arg(obj: Option<&Bound<'_, PyAny>>) -> PyResult<Option<Vec<u8>>> {
    match obj {
        Some(v) if !v.is_none() => extract_bytes_arg(v).map(Some),
        _ => Ok(None),
    }
}

/// Extract varargs for `execute_command`, failing if empty.
pub fn extract_command_args(py: Python<'_>, args: &Bound<'_, PyAny>) -> PyResult<Vec<Vec<u8>>> {
    let items = args.extract::<Vec<Bound<'_, PyAny>>>()?;
    if items.is_empty() {
        return Err(
            RespError::programming("execute_command requires a command name").to_py_err(py),
        );
    }
    let mut cmd = Vec::with_capacity(items.len());
    for item in items {
        cmd.push(extract_command_arg(&item)?);
    }
    Ok(cmd)
}

/// Convert a [`PubSubMessageTuple`] into a Python 4-tuple `(kind, channel, payload, pattern)`.
pub fn pubsub_tuple_to_py<'py>(
    py: Python<'py>,
    msg: PubSubMessageTuple,
) -> PyResult<Bound<'py, PyTuple>> {
    let (kind, channel, payload, pattern) = msg;
    let payload_py = PyBytes::new(py, &payload);
    match pattern {
        Some(pat) => (kind, channel, payload_py, pat).into_pyobject(py),
        None => (kind, channel, payload_py, py.None()).into_pyobject(py),
    }
}

/// Drain buffered messages from a [`CommandDrivenListener`] into Python 4-tuples.
pub fn pubsub_drain_to_py<'py>(
    py: Python<'py>,
    inner: &CommandDrivenListener,
) -> PyResult<Vec<Bound<'py, PyTuple>>> {
    let mut out = Vec::new();
    for msg in inner.drain_messages() {
        out.push(pubsub_tuple_to_py(py, msg)?);
    }
    Ok(out)
}

/// Block until a [`CommandDrivenListener`] subscription operation completes, releasing the GIL.
pub fn pubsub_wait_op(inner: &CommandDrivenListener, py: Python<'_>, op_id: usize) -> PyResult<()> {
    py.detach(|| inner.wait_completion(op_id, SUBSCRIBE_CONFIRM_TIMEOUT))
        .map_err(|e| e.to_py_err(py))
}

/// Block until the next message arrives on a [`CommandDrivenListener`], releasing the GIL.
pub fn pubsub_next_msg<'py>(
    py: Python<'py>,
    inner: &CommandDrivenListener,
    timeout_ms: Option<u64>,
) -> PyResult<Option<Bound<'py, PyTuple>>> {
    let msg = py.detach(|| inner.next_message_blocking(timeout_ms));
    msg.map(|m| pubsub_tuple_to_py(py, m)).transpose()
}

/// Drain buffered messages from a [`RespListenerCore`] into a Python `list[dict]`.
pub fn drain_listener_messages_py(
    core: &Arc<RespListenerCore>,
    py: Python<'_>,
    max_messages: usize,
) -> PyResult<Py<PyAny>> {
    let core = Arc::clone(core);
    let items = py.detach(|| block_on_db(async move { core.drain_messages(max_messages).await }));
    let list = PyList::empty(py);
    for item in items {
        list.append(item.to_py_dict(py)?)?;
    }
    Ok(list.into_any().unbind())
}

// --- Shared declarative PyO3 macros for vertebra-redis and vertebra-valkey ---

/// Define a frozen, weakref-enabled PyO3 class with freelist on GIL-enabled builds.
#[macro_export]
macro_rules! define_resp_pyclass {
    ($(#[$meta:meta])* module = $module:literal, pub struct $name:ident { $($fv:vis $f:ident : $t:ty),* $(,)? }) => {
        $(#[$meta])*
        #[cfg_attr(not(Py_GIL_DISABLED), ::pyo3::prelude::pyclass(frozen, immutable_type, weakref, freelist = 128, module = $module))]
        #[cfg_attr(Py_GIL_DISABLED, ::pyo3::prelude::pyclass(frozen, immutable_type, weakref, module = $module))]
        pub struct $name { $($fv $f: $t),* }
    };
}

/// Internal dispatch helper for Redis sync/async client methods.
#[doc(hidden)]
#[macro_export]
macro_rules! __resp_redis_dispatch {
    (sync, $r:path, $py:expr, $eng:expr, $ex:ident($($a:expr),* $(,)?), direct, $am:ident) => {
        $r($py, $crate::py_commands::$ex(::std::sync::Arc::clone($eng) $(, $a)*))
    };
    (sync, $r:path, $py:expr, $eng:expr, $ex:ident($($a:expr),* $(,)?), discard, $am:ident) => {{
        let _ = $r($py, $crate::py_commands::$ex(::std::sync::Arc::clone($eng) $(, $a)*))?;
        Ok(())
    }};
    (sync, $r:path, $py:expr, $eng:expr, $ex:ident($($a:expr),* $(,)?), map_py($sm:ident), $am:ident) => {{
        let res = $r($py, $crate::py_commands::$ex(::std::sync::Arc::clone($eng) $(, $a)*))?;
        $crate::py_commands::$sm($py, res)
    }};
    (sync, $r:path, $py:expr, $eng:expr, $ex:ident($($a:expr),* $(,)?), map_ok_py($sm:ident), $am:ident) => {{
        let res = $r($py, $crate::py_commands::$ex(::std::sync::Arc::clone($eng) $(, $a)*))?;
        Ok($crate::py_commands::$sm($py, res))
    }};
    (sync, $r:path, $py:expr, $eng:expr, $ex:ident($($a:expr),* $(,)?), map_ok($sm:ident), $am:ident) => {{
        let res = $r($py, $crate::py_commands::$ex(::std::sync::Arc::clone($eng) $(, $a)*))?;
        Ok($crate::py_commands::$sm(res))
    }};
    (async, $r:path, $py:expr, $eng:expr, $ex:ident($($a:expr),* $(,)?), $sk:tt $(($sm:ident))?, $am:ident) => {
        $r($py, $crate::py_commands::$ex(::std::sync::Arc::clone($eng) $(, $a)*), $crate::py_commands::$am)
    };
}

/// Define a Redis raw pipeline PyO3 class (`SyncRedisPipeline` or `AsyncRedisPipeline`).
#[macro_export]
macro_rules! define_redis_pipeline {
    ($name:ident, module = $module:literal, { $($tail:tt)* }) => {
        $crate::define_resp_pyclass! {
            module = $module,
            pub struct $name {
                pub(crate) engine: ::std::sync::Arc<$crate::client::RespEngine>,
                pub(crate) commands: ::parking_lot::Mutex<Vec<Vec<Vec<u8>>>>,
                pub(crate) atomic: bool,
            }
        }
        #[::pyo3::prelude::pymethods]
        impl $name {
            pub fn execute_command(slf: ::pyo3::PyRef<'_, Self>, args: ::pyo3::Bound<'_, ::pyo3::PyAny>) -> ::pyo3::PyResult<::pyo3::Py<Self>> {
                slf.commands.lock().push($crate::client::py_helpers::py_seq_to_redis_args(&args)?);
                Ok(slf.into())
            }
            $($tail)*
        }
    };
}

/// Define a command-driven Redis Pub/Sub listener (`SyncRedisListener` or `AsyncRedisListener`).
#[macro_export]
macro_rules! define_redis_listener {
    ($(#[$meta:meta])* $name:ident, module = $module:literal, async_mode = $async_mode:expr, { $($tail:tt)* }) => {
        $crate::define_resp_pyclass! {
            $(#[$meta])*
            module = $module,
            pub struct $name { inner: $crate::pubsub::CommandDrivenListener }
        }
        impl $name {
            #[must_use]
            pub fn from_config(config: ::std::sync::Arc<$crate::config::RespConfig>) -> Self {
                Self { inner: $crate::pubsub::CommandDrivenListener::new(config, $async_mode, ::vertebra_db::py_async::db_runtime_handle()) }
            }
            #[must_use]
            pub fn from_engine(engine: ::std::sync::Arc<$crate::client::RespEngine>) -> Self {
                Self { inner: $crate::pubsub::CommandDrivenListener::from_engine(engine, $async_mode, ::vertebra_db::py_async::db_runtime_handle()) }
            }
        }
        #[::pyo3::prelude::pymethods]
        impl $name {
            #[getter]
            pub fn closed(&self) -> bool { self.inner.is_closed() }
            pub fn subscribe(&self, py: ::pyo3::Python<'_>, channels: Vec<String>) -> ::pyo3::PyResult<()> {
                let op_id = self.inner.submit_subscribe(channels);
                $crate::py_commands::pubsub_wait_op(&self.inner, py, op_id)
            }
            pub fn psubscribe(&self, py: ::pyo3::Python<'_>, patterns: Vec<String>) -> ::pyo3::PyResult<()> {
                let op_id = self.inner.submit_psubscribe(patterns);
                $crate::py_commands::pubsub_wait_op(&self.inner, py, op_id)
            }
            pub fn ssubscribe(&self, py: ::pyo3::Python<'_>, shard_channels: Vec<String>) -> ::pyo3::PyResult<()> {
                let op_id = self.inner.submit_ssubscribe(shard_channels);
                $crate::py_commands::pubsub_wait_op(&self.inner, py, op_id)
            }
            #[pyo3(signature = (channels = Vec::new()))]
            pub fn unsubscribe(&self, py: ::pyo3::Python<'_>, channels: Vec<String>) -> ::pyo3::PyResult<()> {
                let op_id = self.inner.submit_unsubscribe(channels);
                $crate::py_commands::pubsub_wait_op(&self.inner, py, op_id)
            }
            #[pyo3(signature = (patterns = Vec::new()))]
            pub fn punsubscribe(&self, py: ::pyo3::Python<'_>, patterns: Vec<String>) -> ::pyo3::PyResult<()> {
                let op_id = self.inner.submit_punsubscribe(patterns);
                $crate::py_commands::pubsub_wait_op(&self.inner, py, op_id)
            }
            #[pyo3(signature = (shard_channels = Vec::new()))]
            pub fn sunsubscribe(&self, py: ::pyo3::Python<'_>, shard_channels: Vec<String>) -> ::pyo3::PyResult<()> {
                let op_id = self.inner.submit_sunsubscribe(shard_channels);
                $crate::py_commands::pubsub_wait_op(&self.inner, py, op_id)
            }
            #[pyo3(signature = (timeout_ms = None))]
            pub fn next_message<'py>(&self, py: ::pyo3::Python<'py>, timeout_ms: Option<u64>) -> ::pyo3::PyResult<Option<::pyo3::Bound<'py, ::pyo3::types::PyTuple>>> {
                $crate::py_commands::pubsub_next_msg(py, &self.inner, timeout_ms)
            }
            pub fn drain_messages<'py>(&self, py: ::pyo3::Python<'py>) -> ::pyo3::PyResult<Vec<::pyo3::Bound<'py, ::pyo3::types::PyTuple>>> {
                $crate::py_commands::pubsub_drain_to_py(py, &self.inner)
            }
            pub fn close(&self) { self.inner.close(); }
            $($tail)*
        }
    };
}

/// Internal generator for `SyncRedisClient` and `AsyncRedisClient`.
#[doc(hidden)]
#[macro_export]
macro_rules! __define_redis_client_impl {
    (
        mode = $mode:ident, struct_name = $name:ident, module = $module:literal,
        pipeline = $pipeline:ident, listener = $listener:ident, build_engine = $build_engine:path,
        runner = $r:path, ret_unit = $ru:ty, ret_bool = $rb:ty, ret_i64 = $ri:ty,
        ret_opt_py = $rop:ty, ret_py = $rp:ty,
    ) => {
        $crate::define_resp_pyclass! {
            module = $module,
            pub struct $name { engine: ::std::sync::Arc<$crate::client::RespEngine> }
        }
        #[::pyo3::prelude::pymethods]
        impl $name {
            #[new]
            #[pyo3(signature = (
                url, username = None, password = None, client_name = "vertebra".to_string(),
                protocol = 3, topology = "standalone", sentinel_master_name = None,
                sentinel_nodes = Vec::new(), cluster_nodes = Vec::new(), max_redirections = 5,
                enable_client_side_caching = false, client_tracking_prefixes = Vec::new(),
                client_cache_capacity = 4096, client_cache_ttl_seconds = None,
                enable_gcp_iam_auth = false, token_cache_capsule = None, max_connections = 32,
                tls_profile = "compatible", sentinel_username = None, sentinel_password = None,
                shared_pubsub_socket = false, read_from_replicas = false, enable_capa_redirect = false
            ))]
            pub fn new(
                py: ::pyo3::Python<'_>, url: &str, username: Option<String>, password: Option<String>,
                client_name: String, protocol: u8, topology: &str, sentinel_master_name: Option<String>,
                sentinel_nodes: Vec<(String, u16)>, cluster_nodes: Vec<(String, u16)>, max_redirections: usize,
                enable_client_side_caching: bool, client_tracking_prefixes: Vec<String>,
                client_cache_capacity: usize, client_cache_ttl_seconds: Option<f64>,
                enable_gcp_iam_auth: bool, token_cache_capsule: Option<&::pyo3::Bound<'_, ::pyo3::PyAny>>,
                max_connections: usize, tls_profile: &str, sentinel_username: Option<String>,
                sentinel_password: Option<String>, shared_pubsub_socket: bool, read_from_replicas: bool,
                enable_capa_redirect: bool,
            ) -> ::pyo3::PyResult<Self> {
                Ok(Self {
                    engine: $build_engine(
                        py, url, username, password, client_name, protocol, topology, sentinel_master_name,
                        sentinel_nodes, cluster_nodes, max_redirections, enable_client_side_caching,
                        client_tracking_prefixes, client_cache_capacity, client_cache_ttl_seconds,
                        enable_gcp_iam_auth, token_cache_capsule, max_connections, tls_profile,
                        sentinel_username, sentinel_password, shared_pubsub_socket, read_from_replicas,
                        enable_capa_redirect,
                    )?,
                })
            }
            #[getter]
            pub fn closed(&self) -> bool { self.engine.is_closed() }
            pub fn connect(&self, py: ::pyo3::Python<'_>) -> $ru {
                $crate::__resp_redis_dispatch!($mode, $r, py, &self.engine, exec_connect(), direct, reply_none)
            }
            pub fn close(&self) { self.engine.close_sync(); }
            #[pyo3(signature = (password = None))]
            pub fn reconnect(&self, py: ::pyo3::Python<'_>, password: Option<&str>) -> $ru {
                $crate::__resp_redis_dispatch!($mode, $r, py, &self.engine, exec_reconnect(password.map(str::to_string)), direct, reply_none)
            }
            pub fn get(&self, py: ::pyo3::Python<'_>, key: ::pyo3::Bound<'_, ::pyo3::PyAny>) -> $rop {
                let k = $crate::client::py_helpers::py_to_redis_arg(&key)?;
                $crate::__resp_redis_dispatch!($mode, $r, py, &self.engine, exec_get(k), map_ok_py(reply_opt_bytes_option), reply_opt_bytes)
            }
            #[pyo3(signature = (key, value, ex = None, px = None, nx = false, xx = false))]
            pub fn set(&self, py: ::pyo3::Python<'_>, key: ::pyo3::Bound<'_, ::pyo3::PyAny>, value: ::pyo3::Bound<'_, ::pyo3::PyAny>, ex: Option<i64>, px: Option<i64>, nx: bool, xx: bool) -> $rb {
                $crate::py_commands::validate_set_options(ex, px, nx, xx)?;
                let (k, v) = ($crate::client::py_helpers::py_to_redis_arg(&key)?, $crate::client::py_helpers::py_to_redis_arg(&value)?);
                $crate::__resp_redis_dispatch!($mode, $r, py, &self.engine, exec_set(k, v, $crate::py_commands::SetOptions { px, ex, nx, xx }), direct, reply_bool)
            }
            pub fn delete(&self, py: ::pyo3::Python<'_>, keys: ::pyo3::Bound<'_, ::pyo3::PyAny>) -> $ri {
                let ks = $crate::client::py_helpers::py_seq_to_redis_args(&keys)?;
                $crate::__resp_redis_dispatch!($mode, $r, py, &self.engine, exec_del(ks), direct, reply_int)
            }
            pub fn unlink(&self, py: ::pyo3::Python<'_>, keys: ::pyo3::Bound<'_, ::pyo3::PyAny>) -> $ri {
                let ks = $crate::client::py_helpers::py_seq_to_redis_args(&keys)?;
                $crate::__resp_redis_dispatch!($mode, $r, py, &self.engine, exec_unlink(ks), direct, reply_int)
            }
            pub fn pttl(&self, py: ::pyo3::Python<'_>, key: ::pyo3::Bound<'_, ::pyo3::PyAny>) -> $ri {
                let k = $crate::client::py_helpers::py_to_redis_arg(&key)?;
                $crate::__resp_redis_dispatch!($mode, $r, py, &self.engine, exec_pttl(k), map_ok(reply_pttl_or_missing), reply_pttl_or_missing_py)
            }
            #[pyo3(signature = (cursor = 0, match_pattern = None, count = None))]
            pub fn scan(&self, py: ::pyo3::Python<'_>, cursor: u64, match_pattern: Option<String>, count: Option<u64>) -> $rp {
                $crate::__resp_redis_dispatch!($mode, $r, py, &self.engine, exec_scan(cursor, match_pattern, count), map_py(reply_scan), reply_scan)
            }
            pub fn flushdb(&self, py: ::pyo3::Python<'_>) -> $ru {
                $crate::__resp_redis_dispatch!($mode, $r, py, &self.engine, exec_flushdb(false), discard, reply_bool_as_none)
            }
            pub fn publish(&self, py: ::pyo3::Python<'_>, channel: &str, message: ::pyo3::Bound<'_, ::pyo3::PyAny>) -> $ri {
                let m = $crate::client::py_helpers::py_to_redis_arg(&message)?;
                $crate::__resp_redis_dispatch!($mode, $r, py, &self.engine, exec_publish(channel.to_string(), m), direct, reply_int)
            }
            pub fn spublish(&self, py: ::pyo3::Python<'_>, shard_channel: &str, message: ::pyo3::Bound<'_, ::pyo3::PyAny>) -> $ri {
                let m = $crate::client::py_helpers::py_to_redis_arg(&message)?;
                $crate::__resp_redis_dispatch!($mode, $r, py, &self.engine, exec_spublish(shard_channel.to_string(), m), direct, reply_int)
            }
            pub fn execute_command(&self, py: ::pyo3::Python<'_>, args: ::pyo3::Bound<'_, ::pyo3::PyAny>) -> $rp {
                let cmd = $crate::client::py_helpers::py_seq_to_redis_args(&args)?;
                $crate::__resp_redis_dispatch!($mode, $r, py, &self.engine, exec_command(cmd), map_py(reply_resp), reply_resp)
            }
            #[pyo3(signature = (atomic = false))]
            pub fn pipeline(&self, atomic: bool) -> $pipeline {
                $pipeline { engine: ::std::sync::Arc::clone(&self.engine), commands: ::parking_lot::Mutex::new(Vec::new()), atomic }
            }
            pub fn eval_script(&self, py: ::pyo3::Python<'_>, script: &str, keys: ::pyo3::Bound<'_, ::pyo3::PyAny>, args: ::pyo3::Bound<'_, ::pyo3::PyAny>) -> $rp {
                let (ks, av) = ($crate::client::py_helpers::py_seq_to_redis_args(&keys)?, $crate::client::py_helpers::py_seq_to_redis_args(&args)?);
                $crate::__resp_redis_dispatch!($mode, $r, py, &self.engine, exec_eval(script.as_bytes().to_vec(), ks, av), map_py(reply_resp), reply_resp)
            }
            pub fn create_listener(&self) -> $listener { $listener::from_engine(::std::sync::Arc::clone(&self.engine)) }
            pub fn listener(&self) -> $listener { self.create_listener() }
            pub fn cached_keys(&self) -> Vec<String> { self.engine.cached_keys() }
            pub fn drain_invalidations(&self) -> Vec<String> { self.engine.drain_invalidations() }
            pub fn slot_map(&self, py: ::pyo3::Python<'_>) -> ::pyo3::PyResult<::pyo3::Py<::pyo3::PyAny>> {
                $crate::client::py_helpers::slot_map_to_py_dict(py, self.engine.slot_map())
            }
            #[pyo3(signature = (stream, group, id = "$", mkstream = false))]
            pub fn xgroup_create(&self, py: ::pyo3::Python<'_>, stream: &str, group: &str, id: &str, mkstream: bool) -> $rb {
                $crate::__resp_redis_dispatch!($mode, $r, py, &self.engine, exec_xgroup_create(stream.as_bytes().to_vec(), group.to_string(), id.to_string(), mkstream, true), direct, reply_bool)
            }
            #[pyo3(signature = (stream, fields, id = "*", maxlen = None, approximate = true))]
            pub fn xadd(&self, py: ::pyo3::Python<'_>, stream: &str, fields: ::pyo3::Bound<'_, ::pyo3::PyAny>, id: &str, maxlen: Option<u64>, approximate: bool) -> $rp {
                let fs = $crate::client::py_helpers::parse_redis_fields(&fields)?;
                let opts = $crate::py_commands::XAddOptions { id: id.to_string(), maxlen, approximate, nomkstream: false };
                $crate::__resp_redis_dispatch!($mode, $r, py, &self.engine, exec_xadd(stream.as_bytes().to_vec(), fs, opts), map_py(reply_bytes), reply_bytes)
            }
            #[pyo3(signature = (group, consumer, streams_obj, count = None, block_ms = None))]
            pub fn xreadgroup(&self, py: ::pyo3::Python<'_>, group: &str, consumer: &str, streams_obj: ::pyo3::Bound<'_, ::pyo3::PyAny>, count: Option<u64>, block_ms: Option<u64>) -> $rp {
                let st = $crate::client::py_helpers::parse_redis_streams_arg(&streams_obj)?;
                let opts = $crate::py_commands::XReadGroupOptions { count, block_ms, noack: false };
                $crate::__resp_redis_dispatch!($mode, $r, py, &self.engine, exec_xreadgroup(group.to_string(), consumer.to_string(), st, opts), map_py(reply_resp), reply_resp)
            }
            pub fn xack(&self, py: ::pyo3::Python<'_>, stream: &str, group: &str, ids: ::pyo3::Bound<'_, ::pyo3::PyAny>) -> $ri {
                let id_list = $crate::py_commands::extract_id_strings(&ids)?;
                $crate::__resp_redis_dispatch!($mode, $r, py, &self.engine, exec_xack(stream.as_bytes().to_vec(), group.to_string(), id_list, true), direct, reply_int)
            }
            #[pyo3(signature = (stream, group, consumer, min_idle_ms, start_id = "0-0", count = None))]
            pub fn xautoclaim(&self, py: ::pyo3::Python<'_>, stream: &str, group: &str, consumer: &str, min_idle_ms: u64, start_id: &str, count: Option<u64>) -> $rp {
                let opts = $crate::py_commands::XAutoClaimOptions { min_idle_ms, start_id: start_id.to_string(), count, justid: false };
                $crate::__resp_redis_dispatch!($mode, $r, py, &self.engine, exec_xautoclaim(stream.as_bytes().to_vec(), group.to_string(), consumer.to_string(), opts), map_py(reply_resp), reply_resp)
            }
            #[pyo3(signature = (stream, start = "-", end = "+", count = None))]
            pub fn xrange(&self, py: ::pyo3::Python<'_>, stream: &str, start: &str, end: &str, count: Option<u64>) -> $rp {
                $crate::__resp_redis_dispatch!($mode, $r, py, &self.engine, exec_xrange(stream.as_bytes().to_vec(), start.to_string(), end.to_string(), count), map_py(reply_resp), reply_resp)
            }
            pub fn xdel(&self, py: ::pyo3::Python<'_>, stream: &str, ids: ::pyo3::Bound<'_, ::pyo3::PyAny>) -> $ri {
                let id_list = $crate::py_commands::extract_id_strings(&ids)?;
                $crate::__resp_redis_dispatch!($mode, $r, py, &self.engine, exec_xdel(stream.as_bytes().to_vec(), id_list, true), direct, reply_int)
            }
            pub fn zadd(&self, py: ::pyo3::Python<'_>, key: &str, mapping: ::pyo3::Bound<'_, ::pyo3::PyAny>) -> $ri {
                let parsed = $crate::client::py_helpers::parse_redis_zadd_mapping(&mapping)?;
                let opts = $crate::py_commands::ZAddOptions { allow_empty: true, ..Default::default() };
                $crate::__resp_redis_dispatch!($mode, $r, py, &self.engine, exec_zadd(key.as_bytes().to_vec(), parsed, opts), direct, reply_int)
            }
            #[pyo3(signature = (key, min, max, withscores = false, offset = None, count = None))]
            pub fn zrangebyscore(&self, py: ::pyo3::Python<'_>, key: &str, min: &str, max: &str, withscores: bool, offset: Option<u64>, count: Option<u64>) -> $rp {
                let opts = $crate::py_commands::ZRangeByScoreOptions { withscores, offset, count };
                $crate::__resp_redis_dispatch!($mode, $r, py, &self.engine, exec_zrangebyscore(key.as_bytes().to_vec(), min.to_string(), max.to_string(), opts), map_py(reply_resp), reply_resp)
            }
            pub fn zrem(&self, py: ::pyo3::Python<'_>, key: &str, members: ::pyo3::Bound<'_, ::pyo3::PyAny>) -> $ri {
                let ms = $crate::client::py_helpers::py_seq_to_redis_args(&members)?;
                $crate::__resp_redis_dispatch!($mode, $r, py, &self.engine, exec_zrem(key.as_bytes().to_vec(), ms), direct, reply_int)
            }
        }
    };
}

/// Define `SyncRedisClient` or `AsyncRedisClient` PyO3 bindings sharing one command table.
#[macro_export]
macro_rules! define_redis_client {
    (sync, struct_name = $n:ident, module = $m:literal, pipeline = $p:ident, listener = $l:ident, build_engine = $b:path, exec_sync = $r:path $(,)?) => {
        $crate::__define_redis_client_impl!(
            mode = sync, struct_name = $n, module = $m, pipeline = $p, listener = $l, build_engine = $b, runner = $r,
            ret_unit = ::pyo3::PyResult<()>, ret_bool = ::pyo3::PyResult<bool>, ret_i64 = ::pyo3::PyResult<i64>,
            ret_opt_py = ::pyo3::PyResult<Option<::pyo3::Py<::pyo3::PyAny>>>, ret_py = ::pyo3::PyResult<::pyo3::Py<::pyo3::PyAny>>,
        );
    };
    (async, struct_name = $n:ident, module = $m:literal, pipeline = $p:ident, listener = $l:ident, build_engine = $b:path, spawn_task = $r:path $(,)?) => {
        $crate::__define_redis_client_impl!(
            mode = async, struct_name = $n, module = $m, pipeline = $p, listener = $l, build_engine = $b, runner = $r,
            ret_unit = ::pyo3::PyResult<::vertebra_db::py_async::TaskAwaitable>,
            ret_bool = ::pyo3::PyResult<::vertebra_db::py_async::TaskAwaitable>,
            ret_i64 = ::pyo3::PyResult<::vertebra_db::py_async::TaskAwaitable>,
            ret_opt_py = ::pyo3::PyResult<::vertebra_db::py_async::TaskAwaitable>,
            ret_py = ::pyo3::PyResult<::vertebra_db::py_async::TaskAwaitable>,
        );
    };
}

/// Internal dispatch helper for Valkey sync/async client methods.
#[doc(hidden)]
#[macro_export]
macro_rules! __resp_valkey_dispatch {
    (sync, $slf:expr, $py:expr, $ex:ident($($a:expr),* $(,)?), direct, $am:ident) => {
        $slf.exec($py, $crate::py_commands::$ex(::std::sync::Arc::clone(&$slf.engine) $(, $a)*))
    };
    (sync, $slf:expr, $py:expr, $ex:ident($($a:expr),* $(,)?), gt_zero, $am:ident) => {
        $slf.exec($py, $crate::py_commands::$ex(::std::sync::Arc::clone(&$slf.engine) $(, $a)*)).map(|n| n > 0)
    };
    (sync, $slf:expr, $py:expr, $ex:ident($($a:expr),* $(,)?), bytes_to_str, $am:ident) => {
        $slf.exec($py, $crate::py_commands::$ex(::std::sync::Arc::clone(&$slf.engine) $(, $a)*)).map(|b| String::from_utf8_lossy(&b).into_owned())
    };
    (sync, $slf:expr, $py:expr, $ex:ident($($a:expr),* $(,)?), map_py($sm:ident), $am:ident) => {{
        let res = $slf.exec($py, $crate::py_commands::$ex(::std::sync::Arc::clone(&$slf.engine) $(, $a)*))?;
        $crate::py_commands::$sm($py, res)
    }};
    (sync, $slf:expr, $py:expr, $ex:ident($($a:expr),* $(,)?), map_err($sm:ident), $am:ident) => {{
        let res = $slf.exec($py, $crate::py_commands::$ex(::std::sync::Arc::clone(&$slf.engine) $(, $a)*))?;
        $crate::py_commands::$sm(res).map_err(|e| e.to_py_err($py))
    }};
    (async, $slf:expr, $py:expr, $ex:ident($($a:expr),* $(,)?), $sk:tt $(($sm:ident))?, $am:ident) => {
        $slf.spawn_cmd($py, $crate::py_commands::$ex(::std::sync::Arc::clone(&$slf.engine) $(, $a)*), $crate::py_commands::$am)
    };
}

/// Define a Valkey Pub/Sub listener (`SyncValkeyListener` or `AsyncValkeyListener`).
#[macro_export]
macro_rules! define_valkey_listener {
    ($(#[$meta:meta])* $name:ident, module = $module:literal, sub_fn = $sub:ident, sub_ret = $sret:ty, { $($tail:tt)* }) => {
        $crate::define_resp_pyclass! {
            $(#[$meta])*
            module = $module,
            pub struct $name { core: ::std::sync::Arc<$crate::pubsub::RespListenerCore> }
        }
        impl $name {
            #[must_use]
            pub fn from_config(config: ::std::sync::Arc<$crate::config::RespConfig>) -> Self {
                Self { core: $crate::pubsub::RespListenerCore::new(config) }
            }
            #[must_use]
            pub fn from_engine(engine: ::std::sync::Arc<$crate::client::RespEngine>) -> Self {
                Self { core: $crate::pubsub::RespListenerCore::from_engine(engine) }
            }
        }
        #[::pyo3::prelude::pymethods]
        impl $name {
            #[getter]
            pub fn closed(&self) -> bool { self.core.is_closed() }
            #[pyo3(signature = (*channels))]
            pub fn subscribe<'py>(&self, py: ::pyo3::Python<'py>, channels: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> $sret { self.$sub(py, channels, true, 0) }
            #[pyo3(signature = (*patterns))]
            pub fn psubscribe<'py>(&self, py: ::pyo3::Python<'py>, patterns: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> $sret { self.$sub(py, patterns, true, 1) }
            #[pyo3(signature = (*channels))]
            pub fn ssubscribe<'py>(&self, py: ::pyo3::Python<'py>, channels: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> $sret { self.$sub(py, channels, true, 2) }
            #[pyo3(signature = (*channels))]
            pub fn unsubscribe<'py>(&self, py: ::pyo3::Python<'py>, channels: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> $sret { self.$sub(py, channels, false, 3) }
            #[pyo3(signature = (*patterns))]
            pub fn punsubscribe<'py>(&self, py: ::pyo3::Python<'py>, patterns: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> $sret { self.$sub(py, patterns, false, 4) }
            #[pyo3(signature = (*channels))]
            pub fn sunsubscribe<'py>(&self, py: ::pyo3::Python<'py>, channels: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> $sret { self.$sub(py, channels, false, 5) }
            #[pyo3(signature = (max_messages = 1024))]
            pub fn drain_messages(&self, py: ::pyo3::Python<'_>, max_messages: usize) -> ::pyo3::PyResult<::pyo3::Py<::pyo3::PyAny>> {
                $crate::py_commands::drain_listener_messages_py(&self.core, py, max_messages)
            }
            $($tail)*
        }
        impl Drop for $name {
            fn drop(&mut self) { self.core.abort_sync(); }
        }
    };
}

/// Internal generator for `SyncValkeyClient` and `AsyncValkeyClient`.
#[doc(hidden)]
#[macro_export]
macro_rules! __define_valkey_client_impl {
    (
        $(#[$meta:meta])*
        mode = $mode:ident, struct_name = $name:ident, module = $module:literal,
        config_ty = $cfg_ty:ident, pipeline = $pipeline:ident, listener = $listener:ident,
        resolve_config = $resolve:path, ret_bool = $rb:ty, ret_i64 = $ri:ty,
        ret_str = $rs:ty, ret_vec_i64 = $rv:ty, ret_py = $rp:ty, { $($tail:tt)* }
    ) => {
        $crate::define_resp_pyclass! {
            $(#[$meta])*
            module = $module,
            pub struct $name { engine: ::std::sync::Arc<$crate::client::RespEngine> }
        }
        #[::pyo3::prelude::pymethods]
        impl $name {
            #[new]
            #[pyo3(signature = (config = None))]
            pub fn new(py: ::pyo3::Python<'_>, config: Option<&::pyo3::Bound<'_, ::pyo3::PyAny>>) -> ::pyo3::PyResult<Self> {
                Ok(Self { engine: $crate::client::RespEngine::new($resolve(py, config)?) })
            }
            #[staticmethod]
            pub fn from_url(py: ::pyo3::Python<'_>, url: String) -> ::pyo3::PyResult<Self> {
                let cfg = $crate::config::RespConfig::from_url_str(&url).map(::std::sync::Arc::new).map_err(|e| e.to_py_err(py))?;
                Ok(Self { engine: $crate::client::RespEngine::new(cfg) })
            }
            #[getter]
            pub fn config(&self) -> $cfg_ty { $cfg_ty { inner: ::std::sync::Arc::clone(&self.engine.config) } }
            #[getter]
            pub fn closed(&self) -> bool { self.engine.is_closed() }
            #[getter]
            pub fn resp3_enabled(&self) -> bool { self.engine.effective_config().protocol_resp3 }
            #[getter]
            pub fn tracking_enabled(&self) -> bool { self.engine.effective_config().client_tracking_enabled }
            #[getter]
            pub fn cluster_enabled(&self) -> bool { self.engine.effective_config().cluster_enabled }
            pub fn tracking_stats(&self, py: ::pyo3::Python<'_>) -> ::pyo3::PyResult<::pyo3::Py<::pyo3::PyAny>> {
                $crate::py_commands::tracking_stats_dict(py, &self.engine)
            }
            pub fn cached_keys(&self) -> Vec<String> { self.engine.cached_keys() }
            pub fn drain_invalidations(&self) -> Vec<String> { self.engine.drain_invalidations() }
            #[pyo3(signature = (keys = None))]
            pub fn invalidate_keys(&self, _py: ::pyo3::Python<'_>, keys: Option<::pyo3::Bound<'_, ::pyo3::PyAny>>) -> ::pyo3::PyResult<usize> {
                Ok(self.engine.invalidate_keys($crate::client::py_helpers::parse_optional_keys(keys)?.as_deref()))
            }
            pub fn slot_map(&self, py: ::pyo3::Python<'_>) -> ::pyo3::PyResult<::pyo3::Py<::pyo3::PyAny>> {
                $crate::client::py_helpers::slot_map_to_py_dict(py, self.engine.slot_map())
            }
            pub fn ping<'py>(&self, py: ::pyo3::Python<'py>) -> $rb {
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_ping(), direct, reply_bool)
            }
            pub fn get<'py>(&self, py: ::pyo3::Python<'py>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> $rp {
                let k = $crate::client::py_helpers::extract_bytes_arg(key)?;
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_get(k), map_py(reply_opt_bytes), reply_opt_bytes)
            }
            pub fn mget<'py>(&self, py: ::pyo3::Python<'py>, keys: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> $rp {
                let ks = $crate::client::py_helpers::extract_bytes_list(keys)?;
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_mget(ks), map_py(reply_opt_bytes_list), reply_opt_bytes_list)
            }
            #[pyo3(signature = (key, value, *, px = None, ex = None, nx = false, xx = false))]
            pub fn set<'py>(&self, py: ::pyo3::Python<'py>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, value: &::pyo3::Bound<'_, ::pyo3::PyAny>, px: Option<i64>, ex: Option<i64>, nx: bool, xx: bool) -> $rb {
                let (k, v) = ($crate::client::py_helpers::extract_bytes_arg(key)?, $crate::client::py_helpers::extract_bytes_arg(value)?);
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_set(k, v, $crate::py_commands::SetOptions { px, ex, nx, xx }), direct, reply_bool)
            }
            #[pyo3(signature = (*keys))]
            pub fn delete<'py>(&self, py: ::pyo3::Python<'py>, keys: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> $ri {
                let ks = $crate::client::py_helpers::extract_varargs_bytes(keys)?;
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_del(ks), direct, reply_int)
            }
            #[pyo3(signature = (*keys))]
            pub fn unlink<'py>(&self, py: ::pyo3::Python<'py>, keys: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> $ri {
                let ks = $crate::client::py_helpers::extract_varargs_bytes(keys)?;
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_unlink(ks), direct, reply_int)
            }
            #[pyo3(signature = (*keys))]
            pub fn exists<'py>(&self, py: ::pyo3::Python<'py>, keys: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> $ri {
                let ks = $crate::client::py_helpers::extract_varargs_bytes(keys)?;
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_exists(ks), direct, reply_int)
            }
            pub fn expire<'py>(&self, py: ::pyo3::Python<'py>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, seconds: i64) -> $rb {
                let k = $crate::client::py_helpers::extract_bytes_arg(key)?;
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_expire(k, seconds), gt_zero, reply_int_as_bool)
            }
            pub fn pexpire<'py>(&self, py: ::pyo3::Python<'py>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, ms: i64) -> $rb {
                let k = $crate::client::py_helpers::extract_bytes_arg(key)?;
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_pexpire(k, ms), gt_zero, reply_int_as_bool)
            }
            pub fn ttl<'py>(&self, py: ::pyo3::Python<'py>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> $ri {
                let k = $crate::client::py_helpers::extract_bytes_arg(key)?;
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_ttl(k), direct, reply_int)
            }
            pub fn pttl<'py>(&self, py: ::pyo3::Python<'py>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> $ri {
                let k = $crate::client::py_helpers::extract_bytes_arg(key)?;
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_pttl(k), map_err(reply_pttl_strict), reply_pttl_strict_py)
            }
            #[pyo3(signature = (key, amount = 1))]
            pub fn incr<'py>(&self, py: ::pyo3::Python<'py>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, amount: i64) -> $ri {
                let k = $crate::client::py_helpers::extract_bytes_arg(key)?;
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_incrby(k, amount), direct, reply_int)
            }
            #[pyo3(signature = (key, amount = 1))]
            pub fn decr<'py>(&self, py: ::pyo3::Python<'py>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, amount: i64) -> $ri {
                let k = $crate::client::py_helpers::extract_bytes_arg(key)?;
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_decrby(k, amount), direct, reply_int)
            }
            #[pyo3(signature = (cursor = 0, *, match_pattern = None, count = None))]
            pub fn scan<'py>(&self, py: ::pyo3::Python<'py>, cursor: u64, match_pattern: Option<String>, count: Option<u64>) -> $rp {
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_scan(cursor, match_pattern, count), map_py(reply_scan), reply_scan)
            }
            #[pyo3(signature = (prefix, *, count = 200))]
            pub fn scan_unlink_prefix<'py>(&self, py: ::pyo3::Python<'py>, prefix: &::pyo3::Bound<'_, ::pyo3::PyAny>, count: u64) -> $ri {
                let p = $crate::client::py_helpers::extract_bytes_arg(prefix)?;
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_scan_unlink_prefix(p, count), direct, reply_int)
            }
            #[pyo3(signature = (*, asynchronous = false))]
            pub fn flushdb<'py>(&self, py: ::pyo3::Python<'py>, asynchronous: bool) -> $rb {
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_flushdb(asynchronous), direct, reply_bool)
            }
            pub fn publish<'py>(&self, py: ::pyo3::Python<'py>, channel: String, message: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> $ri {
                let m = $crate::client::py_helpers::extract_bytes_arg(message)?;
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_publish(channel, m), direct, reply_int)
            }
            #[pyo3(signature = (key, mapping, value = None))]
            pub fn hset<'py>(&self, py: ::pyo3::Python<'py>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, mapping: &::pyo3::Bound<'_, ::pyo3::PyAny>, value: Option<&::pyo3::Bound<'_, ::pyo3::PyAny>>) -> $ri {
                let (k, ps) = ($crate::client::py_helpers::extract_bytes_arg(key)?, $crate::client::py_helpers::extract_hset_pairs(py, mapping, value)?);
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_hset(k, ps), direct, reply_int)
            }
            pub fn hget<'py>(&self, py: ::pyo3::Python<'py>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, field: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> $rp {
                let (k, f) = ($crate::client::py_helpers::extract_bytes_arg(key)?, $crate::client::py_helpers::extract_bytes_arg(field)?);
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_hget(k, f), map_py(reply_opt_bytes), reply_opt_bytes)
            }
            pub fn hgetall<'py>(&self, py: ::pyo3::Python<'py>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> $rp {
                let k = $crate::client::py_helpers::extract_bytes_arg(key)?;
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_hgetall(k), map_py(reply_hgetall), reply_hgetall)
            }
            #[pyo3(signature = (key, *fields))]
            pub fn hdel<'py>(&self, py: ::pyo3::Python<'py>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, fields: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> $ri {
                let (k, fs) = ($crate::client::py_helpers::extract_bytes_arg(key)?, $crate::client::py_helpers::extract_varargs_bytes(fields)?);
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_hdel(k, fs), direct, reply_int)
            }
            #[pyo3(signature = (key, ttl_seconds, *fields, condition = None))]
            pub fn hexpire<'py>(&self, py: ::pyo3::Python<'py>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, ttl_seconds: i64, fields: &::pyo3::Bound<'_, ::pyo3::PyAny>, condition: Option<String>) -> $rv {
                self.dispatch_hash_expire(py, "HEXPIRE", key, ttl_seconds, fields, condition)
            }
            #[pyo3(signature = (key, ttl_ms, *fields, condition = None))]
            pub fn hpexpire<'py>(&self, py: ::pyo3::Python<'py>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, ttl_ms: i64, fields: &::pyo3::Bound<'_, ::pyo3::PyAny>, condition: Option<String>) -> $rv {
                self.dispatch_hash_expire(py, "HPEXPIRE", key, ttl_ms, fields, condition)
            }
            #[pyo3(signature = (key, unix_time_seconds, *fields, condition = None))]
            pub fn hexpireat<'py>(&self, py: ::pyo3::Python<'py>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, unix_time_seconds: i64, fields: &::pyo3::Bound<'_, ::pyo3::PyAny>, condition: Option<String>) -> $rv {
                self.dispatch_hash_expire(py, "HEXPIREAT", key, unix_time_seconds, fields, condition)
            }
            #[pyo3(signature = (key, unix_time_ms, *fields, condition = None))]
            pub fn hpexpireat<'py>(&self, py: ::pyo3::Python<'py>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, unix_time_ms: i64, fields: &::pyo3::Bound<'_, ::pyo3::PyAny>, condition: Option<String>) -> $rv {
                self.dispatch_hash_expire(py, "HPEXPIREAT", key, unix_time_ms, fields, condition)
            }
            #[pyo3(signature = (key, *fields))]
            pub fn httl<'py>(&self, py: ::pyo3::Python<'py>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, fields: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> $rv {
                self.dispatch_hash_query(py, "HTTL", key, fields, true)
            }
            #[pyo3(signature = (key, *fields))]
            pub fn hpttl<'py>(&self, py: ::pyo3::Python<'py>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, fields: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> $rv {
                self.dispatch_hash_query(py, "HPTTL", key, fields, true)
            }
            #[pyo3(signature = (key, *fields))]
            pub fn hpersist<'py>(&self, py: ::pyo3::Python<'py>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, fields: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> $rv {
                self.dispatch_hash_query(py, "HPERSIST", key, fields, false)
            }
            pub fn script_load<'py>(&self, py: ::pyo3::Python<'py>, script: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> $rs {
                let s = $crate::client::py_helpers::extract_bytes_arg(script)?;
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_script_load(s), direct, reply_str)
            }
            #[pyo3(signature = (script, keys = None, args = None))]
            pub fn eval<'py>(&self, py: ::pyo3::Python<'py>, script: &::pyo3::Bound<'_, ::pyo3::PyAny>, keys: Option<&::pyo3::Bound<'_, ::pyo3::PyAny>>, args: Option<&::pyo3::Bound<'_, ::pyo3::PyAny>>) -> $rp {
                let (s, ks, av) = ($crate::client::py_helpers::extract_bytes_arg(script)?, $crate::py_commands::extract_optional_bytes_list(keys)?, $crate::py_commands::extract_optional_command_arg_list(args)?);
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_eval(s, ks, av), map_py(reply_resp), reply_resp)
            }
            #[pyo3(signature = (sha1, keys = None, args = None, *, script = None))]
            pub fn evalsha<'py>(&self, py: ::pyo3::Python<'py>, sha1: String, keys: Option<&::pyo3::Bound<'_, ::pyo3::PyAny>>, args: Option<&::pyo3::Bound<'_, ::pyo3::PyAny>>, script: Option<&::pyo3::Bound<'_, ::pyo3::PyAny>>) -> $rp {
                let (ks, av, sc) = ($crate::py_commands::extract_optional_bytes_list(keys)?, $crate::py_commands::extract_optional_command_arg_list(args)?, $crate::py_commands::extract_optional_bytes_arg(script)?);
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_evalsha(sha1, ks, av, sc), map_py(reply_resp), reply_resp)
            }
            #[pyo3(signature = (*args))]
            pub fn execute_command<'py>(&self, py: ::pyo3::Python<'py>, args: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> $rp {
                let cmd = $crate::py_commands::extract_command_args(py, args)?;
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_command(cmd), map_py(reply_resp), reply_resp)
            }
            #[pyo3(signature = (key, group, id = "0", *, mkstream = false))]
            pub fn xgroup_create<'py>(&self, py: ::pyo3::Python<'py>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, group: String, id: &str, mkstream: bool) -> $rb {
                let k = $crate::client::py_helpers::extract_bytes_arg(key)?;
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_xgroup_create(k, group, id.to_string(), mkstream, false), direct, reply_bool)
            }
            #[pyo3(signature = (key, fields, *, id = "*", maxlen = None, approximate = true, nomkstream = false))]
            pub fn xadd<'py>(&self, py: ::pyo3::Python<'py>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, fields: &::pyo3::Bound<'_, ::pyo3::PyAny>, id: &str, maxlen: Option<u64>, approximate: bool, nomkstream: bool) -> $rs {
                let (k, fs) = ($crate::client::py_helpers::extract_bytes_arg(key)?, $crate::client::py_helpers::extract_pairs_bytes(py, fields)?);
                let opts = $crate::py_commands::XAddOptions { id: id.to_string(), maxlen, approximate, nomkstream };
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_xadd(k, fs, opts), bytes_to_str, reply_bytes_as_str)
            }
            #[pyo3(signature = (group, consumer, streams, *, count = None, block_ms = None, noack = false))]
            pub fn xreadgroup<'py>(&self, py: ::pyo3::Python<'py>, group: String, consumer: String, streams: &::pyo3::Bound<'_, ::pyo3::PyAny>, count: Option<u64>, block_ms: Option<u64>, noack: bool) -> $rp {
                let st = $crate::client::py_helpers::extract_streams_arg(streams)?;
                let opts = $crate::py_commands::XReadGroupOptions { count, block_ms, noack };
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_xreadgroup(group, consumer, st, opts), map_py(reply_xreadgroup_decoded), reply_xreadgroup_decoded)
            }
            #[pyo3(signature = (key, group, *ids))]
            pub fn xack<'py>(&self, py: ::pyo3::Python<'py>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, group: String, ids: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> $ri {
                let (k, id_list) = ($crate::client::py_helpers::extract_bytes_arg(key)?, $crate::pubsub::extract_string_args(ids)?);
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_xack(k, group, id_list, false), direct, reply_int)
            }
            #[pyo3(signature = (key, group, consumer, min_idle_ms, start_id = "0-0", *, count = None, justid = false))]
            pub fn xautoclaim<'py>(&self, py: ::pyo3::Python<'py>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, group: String, consumer: String, min_idle_ms: u64, start_id: &str, count: Option<u64>, justid: bool) -> $rp {
                let k = $crate::client::py_helpers::extract_bytes_arg(key)?;
                let opts = $crate::py_commands::XAutoClaimOptions { min_idle_ms, start_id: start_id.to_string(), count, justid };
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_xautoclaim(k, group, consumer, opts), map_py(reply_xautoclaim_decoded), reply_xautoclaim_decoded)
            }
            #[pyo3(signature = (key, min = "-", max = "+", *, count = None))]
            pub fn xrange<'py>(&self, py: ::pyo3::Python<'py>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, min: &str, max: &str, count: Option<u64>) -> $rp {
                let k = $crate::client::py_helpers::extract_bytes_arg(key)?;
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_xrange(k, min.to_string(), max.to_string(), count), map_py(reply_xrange_decoded), reply_xrange_decoded)
            }
            #[pyo3(signature = (key, *ids))]
            pub fn xdel<'py>(&self, py: ::pyo3::Python<'py>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, ids: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> $ri {
                let (k, id_list) = ($crate::client::py_helpers::extract_bytes_arg(key)?, $crate::pubsub::extract_string_args(ids)?);
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_xdel(k, id_list, false), direct, reply_int)
            }
            #[pyo3(signature = (key, members, *, nx = false, xx = false, gt = false, lt = false, ch = false))]
            pub fn zadd<'py>(&self, py: ::pyo3::Python<'py>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, members: &::pyo3::Bound<'_, ::pyo3::PyAny>, nx: bool, xx: bool, gt: bool, lt: bool, ch: bool) -> $ri {
                let (k, ms) = ($crate::client::py_helpers::extract_bytes_arg(key)?, $crate::client::py_helpers::extract_zadd_members(py, members)?);
                let opts = $crate::py_commands::ZAddOptions { nx, xx, gt, lt, ch, allow_empty: false };
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_zadd(k, ms, opts), direct, reply_int)
            }
            #[pyo3(signature = (*, transaction = false))]
            pub fn pipeline(&self, transaction: bool) -> $pipeline {
                $pipeline::from_engine(::std::sync::Arc::clone(&self.engine), transaction)
            }
            pub fn listener(&self) -> $listener { $listener::from_engine(::std::sync::Arc::clone(&self.engine)) }
            $($tail)*
        }
        impl $name {
            fn dispatch_hash_expire<'py>(&self, py: ::pyo3::Python<'py>, cmd_name: &'static str, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, ttl_val: i64, fields: &::pyo3::Bound<'_, ::pyo3::PyAny>, condition: Option<String>) -> $rv {
                let (k, fs) = ($crate::client::py_helpers::extract_bytes_arg(key)?, $crate::client::py_helpers::extract_varargs_bytes(fields)?);
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_hash_expire(cmd_name, k, ttl_val, fs, condition), direct, reply_int_list)
            }
            fn dispatch_hash_query<'py>(&self, py: ::pyo3::Python<'py>, cmd_name: &'static str, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, fields: &::pyo3::Bound<'_, ::pyo3::PyAny>, read_only: bool) -> $rv {
                let (k, fs) = ($crate::client::py_helpers::extract_bytes_arg(key)?, $crate::client::py_helpers::extract_varargs_bytes(fields)?);
                $crate::__resp_valkey_dispatch!($mode, self, py, exec_hash_field_query(cmd_name, k, fs, read_only), direct, reply_int_list)
            }
        }
    };
}

/// Define `SyncValkeyClient` or `AsyncValkeyClient` PyO3 bindings sharing one command table.
#[macro_export]
macro_rules! define_valkey_client {
    ($(#[$meta:meta])* sync, struct_name = $n:ident, module = $m:literal, config_ty = $c:ident, pipeline = $p:ident, listener = $l:ident, resolve_config = $r:path, { $($tail:tt)* }) => {
        $crate::__define_valkey_client_impl!(
            $(#[$meta])* mode = sync, struct_name = $n, module = $m, config_ty = $c, pipeline = $p, listener = $l, resolve_config = $r,
            ret_bool = ::pyo3::PyResult<bool>, ret_i64 = ::pyo3::PyResult<i64>, ret_str = ::pyo3::PyResult<String>,
            ret_vec_i64 = ::pyo3::PyResult<Vec<i64>>, ret_py = ::pyo3::PyResult<::pyo3::Py<::pyo3::PyAny>>, { $($tail)* }
        );
    };
    ($(#[$meta:meta])* async, struct_name = $n:ident, module = $m:literal, config_ty = $c:ident, pipeline = $p:ident, listener = $l:ident, resolve_config = $r:path, { $($tail:tt)* }) => {
        $crate::__define_valkey_client_impl!(
            $(#[$meta])* mode = async, struct_name = $n, module = $m, config_ty = $c, pipeline = $p, listener = $l, resolve_config = $r,
            ret_bool = ::pyo3::PyResult<::pyo3::Bound<'py, ::vertebra_db::py_async::TaskAwaitable>>,
            ret_i64 = ::pyo3::PyResult<::pyo3::Bound<'py, ::vertebra_db::py_async::TaskAwaitable>>,
            ret_str = ::pyo3::PyResult<::pyo3::Bound<'py, ::vertebra_db::py_async::TaskAwaitable>>,
            ret_vec_i64 = ::pyo3::PyResult<::pyo3::Bound<'py, ::vertebra_db::py_async::TaskAwaitable>>,
            ret_py = ::pyo3::PyResult<::pyo3::Bound<'py, ::vertebra_db::py_async::TaskAwaitable>>, { $($tail)* }
        );
    };
}

/// Define a typed Valkey pipeline (`SyncValkeyPipeline` or `AsyncValkeyPipeline`).
#[macro_export]
macro_rules! define_valkey_pipeline {
    ($name:ident, module = $module:literal, { $($tail:tt)* }) => {
        $crate::define_resp_pyclass! {
            module = $module,
            pub struct $name { inner: $crate::client::py_helpers::PipelineBuilder }
        }
        impl $name {
            fn from_engine(engine: ::std::sync::Arc<$crate::client::RespEngine>, transaction: bool) -> Self {
                Self { inner: $crate::client::py_helpers::PipelineBuilder::new(engine, transaction) }
            }
        }
        #[::pyo3::prelude::pymethods]
        impl $name {
            #[getter]
            pub fn transaction(&self) -> bool { self.inner.transaction }
            pub fn __len__(&self) -> usize { self.inner.len() }
            pub fn clear(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>) -> ::pyo3::Py<Self> { slf.borrow(py).inner.clear(); slf }
            pub fn get(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> ::pyo3::PyResult<::pyo3::Py<Self>> { slf.borrow(py).inner.queue_get(key)?; Ok(slf) }
            #[pyo3(signature = (key, value, *, px = None, ex = None, nx = false, xx = false))]
            pub fn set(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, value: &::pyo3::Bound<'_, ::pyo3::PyAny>, px: Option<i64>, ex: Option<i64>, nx: bool, xx: bool) -> ::pyo3::PyResult<::pyo3::Py<Self>> {
                slf.borrow(py).inner.queue_set(py, key, value, px, ex, nx, xx)?; Ok(slf)
            }
            #[pyo3(signature = (*keys))]
            pub fn delete(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>, keys: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> ::pyo3::PyResult<::pyo3::Py<Self>> { slf.borrow(py).inner.queue_multi_key_int("DEL", keys, false)?; Ok(slf) }
            #[pyo3(signature = (*keys))]
            pub fn unlink(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>, keys: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> ::pyo3::PyResult<::pyo3::Py<Self>> { slf.borrow(py).inner.queue_multi_key_int("UNLINK", keys, false)?; Ok(slf) }
            #[pyo3(signature = (*keys))]
            pub fn exists(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>, keys: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> ::pyo3::PyResult<::pyo3::Py<Self>> { slf.borrow(py).inner.queue_multi_key_int("EXISTS", keys, true)?; Ok(slf) }
            pub fn expire(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, seconds: i64) -> ::pyo3::PyResult<::pyo3::Py<Self>> { slf.borrow(py).inner.queue_expire_like("EXPIRE", key, seconds)?; Ok(slf) }
            pub fn pexpire(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, ms: i64) -> ::pyo3::PyResult<::pyo3::Py<Self>> { slf.borrow(py).inner.queue_expire_like("PEXPIRE", key, ms)?; Ok(slf) }
            pub fn ttl(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> ::pyo3::PyResult<::pyo3::Py<Self>> { slf.borrow(py).inner.queue_ttl_like("TTL", key)?; Ok(slf) }
            pub fn pttl(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> ::pyo3::PyResult<::pyo3::Py<Self>> { slf.borrow(py).inner.queue_ttl_like("PTTL", key)?; Ok(slf) }
            #[pyo3(signature = (key, amount = 1))]
            pub fn incr(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, amount: i64) -> ::pyo3::PyResult<::pyo3::Py<Self>> { slf.borrow(py).inner.queue_incr_like("INCRBY", key, amount)?; Ok(slf) }
            #[pyo3(signature = (key, amount = 1))]
            pub fn decr(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, amount: i64) -> ::pyo3::PyResult<::pyo3::Py<Self>> { slf.borrow(py).inner.queue_incr_like("DECRBY", key, amount)?; Ok(slf) }
            #[pyo3(signature = (key, mapping, value = None))]
            pub fn hset(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, mapping: &::pyo3::Bound<'_, ::pyo3::PyAny>, value: Option<&::pyo3::Bound<'_, ::pyo3::PyAny>>) -> ::pyo3::PyResult<::pyo3::Py<Self>> {
                slf.borrow(py).inner.queue_hset(py, key, mapping, value)?; Ok(slf)
            }
            pub fn hget(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, field: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> ::pyo3::PyResult<::pyo3::Py<Self>> { slf.borrow(py).inner.queue_hget(key, field)?; Ok(slf) }
            pub fn hgetall(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> ::pyo3::PyResult<::pyo3::Py<Self>> { slf.borrow(py).inner.queue_hgetall(key)?; Ok(slf) }
            #[pyo3(signature = (key, *fields))]
            pub fn hdel(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, fields: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> ::pyo3::PyResult<::pyo3::Py<Self>> { slf.borrow(py).inner.queue_hdel(py, key, fields)?; Ok(slf) }
            #[pyo3(signature = (key, ttl_seconds, *fields, condition = None))]
            pub fn hexpire(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, ttl_seconds: i64, fields: &::pyo3::Bound<'_, ::pyo3::PyAny>, condition: Option<String>) -> ::pyo3::PyResult<::pyo3::Py<Self>> {
                slf.borrow(py).inner.queue_hash_expire(py, "HEXPIRE", key, ttl_seconds, fields, condition)?; Ok(slf)
            }
            #[pyo3(signature = (key, ttl_ms, *fields, condition = None))]
            pub fn hpexpire(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, ttl_ms: i64, fields: &::pyo3::Bound<'_, ::pyo3::PyAny>, condition: Option<String>) -> ::pyo3::PyResult<::pyo3::Py<Self>> {
                slf.borrow(py).inner.queue_hash_expire(py, "HPEXPIRE", key, ttl_ms, fields, condition)?; Ok(slf)
            }
            #[pyo3(signature = (key, unix_time_seconds, *fields, condition = None))]
            pub fn hexpireat(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, unix_time_seconds: i64, fields: &::pyo3::Bound<'_, ::pyo3::PyAny>, condition: Option<String>) -> ::pyo3::PyResult<::pyo3::Py<Self>> {
                slf.borrow(py).inner.queue_hash_expire(py, "HEXPIREAT", key, unix_time_seconds, fields, condition)?; Ok(slf)
            }
            #[pyo3(signature = (key, unix_time_ms, *fields, condition = None))]
            pub fn hpexpireat(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, unix_time_ms: i64, fields: &::pyo3::Bound<'_, ::pyo3::PyAny>, condition: Option<String>) -> ::pyo3::PyResult<::pyo3::Py<Self>> {
                slf.borrow(py).inner.queue_hash_expire(py, "HPEXPIREAT", key, unix_time_ms, fields, condition)?; Ok(slf)
            }
            #[pyo3(signature = (key, *fields))]
            pub fn httl(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, fields: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> ::pyo3::PyResult<::pyo3::Py<Self>> { slf.borrow(py).inner.queue_hash_query(py, "HTTL", key, fields, true)?; Ok(slf) }
            #[pyo3(signature = (key, *fields))]
            pub fn hpttl(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, fields: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> ::pyo3::PyResult<::pyo3::Py<Self>> { slf.borrow(py).inner.queue_hash_query(py, "HPTTL", key, fields, true)?; Ok(slf) }
            #[pyo3(signature = (key, *fields))]
            pub fn hpersist(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, fields: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> ::pyo3::PyResult<::pyo3::Py<Self>> { slf.borrow(py).inner.queue_hash_query(py, "HPERSIST", key, fields, false)?; Ok(slf) }
            pub fn publish(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>, channel: String, message: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> ::pyo3::PyResult<::pyo3::Py<Self>> { slf.borrow(py).inner.queue_publish(channel, message)?; Ok(slf) }
            #[pyo3(signature = (key, fields, *, id = "*", maxlen = None, approximate = true, nomkstream = false))]
            pub fn xadd(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, fields: &::pyo3::Bound<'_, ::pyo3::PyAny>, id: &str, maxlen: Option<u64>, approximate: bool, nomkstream: bool) -> ::pyo3::PyResult<::pyo3::Py<Self>> {
                slf.borrow(py).inner.queue_xadd(py, key, fields, id, maxlen, approximate, nomkstream)?; Ok(slf)
            }
            #[pyo3(signature = (key, group, *ids))]
            pub fn xack(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, group: String, ids: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> ::pyo3::PyResult<::pyo3::Py<Self>> { slf.borrow(py).inner.queue_xack(py, key, group, ids)?; Ok(slf) }
            #[pyo3(signature = (key, *ids))]
            pub fn xdel(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, ids: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> ::pyo3::PyResult<::pyo3::Py<Self>> { slf.borrow(py).inner.queue_xdel(py, key, ids)?; Ok(slf) }
            #[pyo3(signature = (key, members, *, nx = false, xx = false, gt = false, lt = false, ch = false))]
            pub fn zadd(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>, key: &::pyo3::Bound<'_, ::pyo3::PyAny>, members: &::pyo3::Bound<'_, ::pyo3::PyAny>, nx: bool, xx: bool, gt: bool, lt: bool, ch: bool) -> ::pyo3::PyResult<::pyo3::Py<Self>> {
                slf.borrow(py).inner.queue_zadd(py, key, members, nx, xx, gt, lt, ch)?; Ok(slf)
            }
            #[pyo3(signature = (script, keys = None, args = None))]
            pub fn eval(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>, script: &::pyo3::Bound<'_, ::pyo3::PyAny>, keys: Option<&::pyo3::Bound<'_, ::pyo3::PyAny>>, args: Option<&::pyo3::Bound<'_, ::pyo3::PyAny>>) -> ::pyo3::PyResult<::pyo3::Py<Self>> {
                slf.borrow(py).inner.queue_eval(script, keys, args)?; Ok(slf)
            }
            #[pyo3(signature = (sha1, keys = None, args = None))]
            pub fn evalsha(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>, sha1: String, keys: Option<&::pyo3::Bound<'_, ::pyo3::PyAny>>, args: Option<&::pyo3::Bound<'_, ::pyo3::PyAny>>) -> ::pyo3::PyResult<::pyo3::Py<Self>> {
                slf.borrow(py).inner.queue_evalsha(sha1, keys, args)?; Ok(slf)
            }
            #[pyo3(signature = (*args))]
            pub fn execute_command(slf: ::pyo3::Py<Self>, py: ::pyo3::Python<'_>, args: &::pyo3::Bound<'_, ::pyo3::PyAny>) -> ::pyo3::PyResult<::pyo3::Py<Self>> { slf.borrow(py).inner.queue_execute_command(py, args)?; Ok(slf) }
            $($tail)*
        }
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_basic_command_builders() {
        assert_eq!(build_get_args(b"k1"), vec![b"GET".to_vec(), b"k1".to_vec()]);
        assert_eq!(
            build_set_args(
                b"k1",
                b"v1",
                SetOptions {
                    px: None,
                    ex: Some(60),
                    nx: true,
                    xx: false,
                }
            )
            .unwrap(),
            vec![
                b"SET".to_vec(),
                b"k1".to_vec(),
                b"v1".to_vec(),
                b"EX".to_vec(),
                b"60".to_vec(),
                b"NX".to_vec(),
            ]
        );
        assert_eq!(
            build_del_args(&[b"a".to_vec(), b"b".to_vec()]),
            vec![b"DEL".to_vec(), b"a".to_vec(), b"b".to_vec()]
        );
        assert_eq!(
            build_unlink_args(&[b"a".to_vec()]),
            vec![b"UNLINK".to_vec(), b"a".to_vec()]
        );
        assert_eq!(
            build_pttl_args(b"k1"),
            vec![b"PTTL".to_vec(), b"k1".to_vec()]
        );
        assert_eq!(
            build_scan_args(0, Some("user:*"), Some(50)),
            vec![
                b"SCAN".to_vec(),
                b"0".to_vec(),
                b"MATCH".to_vec(),
                b"user:*".to_vec(),
                b"COUNT".to_vec(),
                b"50".to_vec(),
            ]
        );
        assert_eq!(build_flushdb_args(false), vec![b"FLUSHDB".to_vec()]);
        assert_eq!(
            build_flushdb_args(true),
            vec![b"FLUSHDB".to_vec(), b"ASYNC".to_vec()]
        );
        assert_eq!(
            build_publish_args("news", b"hi"),
            vec![b"PUBLISH".to_vec(), b"news".to_vec(), b"hi".to_vec()]
        );
        assert_eq!(
            build_spublish_args("snews", b"hi"),
            vec![b"SPUBLISH".to_vec(), b"snews".to_vec(), b"hi".to_vec()]
        );
    }

    #[test]
    fn test_stream_and_zset_builders() {
        assert_eq!(
            build_xgroup_create_args(b"s", "g", "$", true),
            vec![
                b"XGROUP".to_vec(),
                b"CREATE".to_vec(),
                b"s".to_vec(),
                b"g".to_vec(),
                b"$".to_vec(),
                b"MKSTREAM".to_vec(),
            ]
        );
        assert_eq!(
            build_xadd_args(
                b"s",
                &[(b"f".to_vec(), b"v".to_vec())],
                &XAddOptions {
                    id: "*".to_string(),
                    maxlen: Some(10),
                    approximate: true,
                    nomkstream: false,
                },
            )
            .unwrap(),
            vec![
                b"XADD".to_vec(),
                b"s".to_vec(),
                b"MAXLEN".to_vec(),
                b"~".to_vec(),
                b"10".to_vec(),
                b"*".to_vec(),
                b"f".to_vec(),
                b"v".to_vec(),
            ]
        );
        assert_eq!(
            build_xreadgroup_args(
                "g",
                "c",
                &[(b"s".to_vec(), ">".to_string())],
                XReadGroupOptions {
                    count: Some(5),
                    block_ms: Some(100),
                    noack: false,
                },
            )
            .unwrap(),
            vec![
                b"XREADGROUP".to_vec(),
                b"GROUP".to_vec(),
                b"g".to_vec(),
                b"c".to_vec(),
                b"COUNT".to_vec(),
                b"5".to_vec(),
                b"BLOCK".to_vec(),
                b"100".to_vec(),
                b"STREAMS".to_vec(),
                b"s".to_vec(),
                b">".to_vec(),
            ]
        );
        assert_eq!(
            build_xack_args(b"s", "g", &["1-0".to_string()]).unwrap(),
            vec![
                b"XACK".to_vec(),
                b"s".to_vec(),
                b"g".to_vec(),
                b"1-0".to_vec(),
            ]
        );
        assert_eq!(
            build_xautoclaim_args(
                b"s",
                "g",
                "c",
                &XAutoClaimOptions {
                    min_idle_ms: 500,
                    start_id: "0-0".to_string(),
                    count: Some(2),
                    justid: false,
                },
            ),
            vec![
                b"XAUTOCLAIM".to_vec(),
                b"s".to_vec(),
                b"g".to_vec(),
                b"c".to_vec(),
                b"500".to_vec(),
                b"0-0".to_vec(),
                b"COUNT".to_vec(),
                b"2".to_vec(),
            ]
        );
        assert_eq!(
            build_xrange_args(b"s", "-", "+", Some(3)),
            vec![
                b"XRANGE".to_vec(),
                b"s".to_vec(),
                b"-".to_vec(),
                b"+".to_vec(),
                b"COUNT".to_vec(),
                b"3".to_vec(),
            ]
        );
        assert_eq!(
            build_xdel_args(b"s", &["1-0".to_string()]).unwrap(),
            vec![b"XDEL".to_vec(), b"s".to_vec(), b"1-0".to_vec()]
        );
        assert_eq!(
            build_zadd_args(b"z", &[(b"m".to_vec(), 1.5)], ZAddOptions::default()).unwrap(),
            vec![
                b"ZADD".to_vec(),
                b"z".to_vec(),
                b"1.5".to_vec(),
                b"m".to_vec()
            ]
        );
        assert_eq!(
            build_zrangebyscore_args(
                b"z",
                "0",
                "10",
                ZRangeByScoreOptions {
                    withscores: true,
                    offset: Some(1),
                    count: Some(2),
                },
            ),
            vec![
                b"ZRANGEBYSCORE".to_vec(),
                b"z".to_vec(),
                b"0".to_vec(),
                b"10".to_vec(),
                b"WITHSCORES".to_vec(),
                b"LIMIT".to_vec(),
                b"1".to_vec(),
                b"2".to_vec(),
            ]
        );
        assert_eq!(
            build_zrem_args(b"z", &[b"m".to_vec()]),
            vec![b"ZREM".to_vec(), b"z".to_vec(), b"m".to_vec()]
        );
    }

    #[test]
    fn test_pttl_reply_converters() {
        assert_eq!(reply_pttl_or_missing(RespValue::Integer(5000)), 5000);
        assert_eq!(reply_pttl_or_missing(RespValue::Null), -2);
        assert_eq!(reply_pttl_strict(RespValue::Integer(5000)).unwrap(), 5000);
        assert!(reply_pttl_strict(RespValue::Null).is_err());
    }

    #[test]
    fn test_counter_and_hash_builders() {
        assert_eq!(
            build_incrby_args(b"cnt", 5),
            vec![b"INCRBY".to_vec(), b"cnt".to_vec(), b"5".to_vec()]
        );
        assert_eq!(
            build_decrby_args(b"cnt", 3),
            vec![b"DECRBY".to_vec(), b"cnt".to_vec(), b"3".to_vec()]
        );
        assert_eq!(
            build_hset_args(b"h", &[(b"f1".to_vec(), b"v1".to_vec())]),
            vec![
                b"HSET".to_vec(),
                b"h".to_vec(),
                b"f1".to_vec(),
                b"v1".to_vec()
            ]
        );
        assert_eq!(
            build_hget_args(b"h", b"f1"),
            vec![b"HGET".to_vec(), b"h".to_vec(), b"f1".to_vec()]
        );
        assert_eq!(
            build_hgetall_args(b"h"),
            vec![b"HGETALL".to_vec(), b"h".to_vec()]
        );
        assert_eq!(
            build_hdel_args(b"h", &[b"f1".to_vec(), b"f2".to_vec()]).unwrap(),
            vec![
                b"HDEL".to_vec(),
                b"h".to_vec(),
                b"f1".to_vec(),
                b"f2".to_vec()
            ]
        );
        assert!(build_hdel_args(b"h", &[]).is_err());
        assert_eq!(
            build_hash_expire_args("HEXPIRE", b"h", 30, Some("NX"), &[b"f1".to_vec()]).unwrap(),
            vec![
                b"HEXPIRE".to_vec(),
                b"h".to_vec(),
                b"30".to_vec(),
                b"NX".to_vec(),
                b"FIELDS".to_vec(),
                b"1".to_vec(),
                b"f1".to_vec(),
            ]
        );
        assert_eq!(
            build_hash_field_query_args("HTTL", b"h", &[b"f1".to_vec()]).unwrap(),
            vec![
                b"HTTL".to_vec(),
                b"h".to_vec(),
                b"FIELDS".to_vec(),
                b"1".to_vec(),
                b"f1".to_vec(),
            ]
        );
    }

    #[test]
    fn test_extract_optional_command_arg_list_accepts_scalars() {
        Python::attach(|py| {
            assert!(extract_optional_command_arg_list(None).unwrap().is_empty());
            let none = py.None().into_bound(py);
            assert!(
                extract_optional_command_arg_list(Some(&none))
                    .unwrap()
                    .is_empty()
            );

            let items = PyList::new(
                py,
                [
                    PyBytes::new(py, b"raw").into_any(),
                    "txt".into_pyobject(py).unwrap().into_any(),
                    42i64.into_pyobject(py).unwrap().into_any(),
                    (-7i64).into_pyobject(py).unwrap().into_any(),
                    3.5f64.into_pyobject(py).unwrap().into_any(),
                ],
            )
            .unwrap();
            assert_eq!(
                extract_optional_command_arg_list(Some(items.as_any())).unwrap(),
                vec![
                    b"raw".to_vec(),
                    b"txt".to_vec(),
                    b"42".to_vec(),
                    b"-7".to_vec(),
                    b"3.5".to_vec(),
                ]
            );

            let with_bool = PyList::new(py, [PyBool::new(py, true).to_owned().into_any()]).unwrap();
            assert!(extract_optional_command_arg_list(Some(with_bool.as_any())).is_err());

            let bare_str = "abc".into_pyobject(py).unwrap();
            assert!(extract_optional_command_arg_list(Some(bare_str.as_any())).is_err());

            let bare_bytes = PyBytes::new(py, b"abc");
            assert!(extract_optional_command_arg_list(Some(bare_bytes.as_any())).is_err());

            let bare_bytearray = pyo3::types::PyByteArray::new(py, b"abc");
            let err = extract_optional_command_arg_list(Some(bare_bytearray.as_any())).unwrap_err();
            assert!(err.is_instance_of::<pyo3::exceptions::PyTypeError>(py));

            let bare_memoryview = pyo3::types::PyMemoryView::from(&bare_bytes).unwrap();
            let err =
                extract_optional_command_arg_list(Some(bare_memoryview.as_any())).unwrap_err();
            assert!(err.is_instance_of::<pyo3::exceptions::PyTypeError>(py));
        });
    }
}
