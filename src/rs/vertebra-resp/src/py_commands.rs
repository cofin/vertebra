//! Shared PyO3 RESP command argument builders, engine executors, and reply converters
//! used by `vertebra-redis` and `vertebra-valkey`.

use std::sync::Arc;

use bytes::Bytes;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyList, PyTuple};

use crate::client::py_helpers::{decode_hgetall_py, decode_pipeline_py};
use crate::client::{
    PipelineDecoder, QueuedCommand, RespEngine, build_hset_cmd, build_scan_cmd,
    build_script_exec_cmd, build_set_cmd,
};
use crate::codec::{
    RespValue, build_hash_expire_cmd, build_hash_field_query_cmd, decode_int_list, resp_to_py,
};
use crate::error::RespError;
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

/// Build `EVAL` or `EVALSHA` command arguments.
#[must_use]
pub fn build_script_exec_args(
    op: &str,
    script_or_sha: &[u8],
    keys: &[Vec<u8>],
    args: &[Vec<u8>],
) -> Vec<Vec<u8>> {
    build_script_exec_cmd(op, script_or_sha, keys, args)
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
pub async fn exec_del(
    engine: Arc<RespEngine>,
    keys: Vec<Vec<u8>>,
    invalidate_cache: bool,
) -> Result<i64, RespError> {
    if keys.is_empty() {
        return Ok(0);
    }
    engine
        .multi_key_int_cmd("DEL", keys, invalidate_cache)
        .await
}

/// Execute `UNLINK` across one or more keys.
pub async fn exec_unlink(
    engine: Arc<RespEngine>,
    keys: Vec<Vec<u8>>,
    invalidate_cache: bool,
) -> Result<i64, RespError> {
    if keys.is_empty() {
        return Ok(0);
    }
    engine
        .multi_key_int_cmd("UNLINK", keys, invalidate_cache)
        .await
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
    let resp = engine.execute_command_routed(cmd, &key_refs, false).await?;
    resp.as_i64()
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
}
