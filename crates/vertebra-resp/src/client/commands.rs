use bytes::Bytes;

use super::{PipelineDecoder, QueuedCommand};
use crate::cluster::is_read_only_command;
use crate::codec::RespValue;
use crate::error::RespError;

/// Build `SCAN <cursor> [MATCH <pattern>] [COUNT <n>]`.
#[must_use]
pub fn build_scan_cmd(
    cursor: u64,
    match_pattern: Option<&str>,
    count: Option<u64>,
) -> Vec<Vec<u8>> {
    let mut int_buf = itoa::Buffer::new();
    let mut cmd = Vec::with_capacity(6);
    cmd.push(b"SCAN".to_vec());
    cmd.push(int_buf.format(cursor).as_bytes().to_vec());
    if let Some(pat) = match_pattern {
        cmd.push(b"MATCH".to_vec());
        cmd.push(pat.as_bytes().to_vec());
    }
    if let Some(c) = count {
        cmd.push(b"COUNT".to_vec());
        cmd.push(int_buf.format(c).as_bytes().to_vec());
    }
    cmd
}

pub(crate) fn parse_scan_reply(resp: RespValue) -> Result<(u64, Vec<Bytes>), RespError> {
    let val = resp.into_result()?;
    let Some(parts) = val.as_slice() else {
        return Err(RespError::data("Unexpected non-array SCAN response"));
    };
    if parts.len() < 2 {
        return Err(RespError::data("SCAN response truncated"));
    }
    let next_cursor = parts[0]
        .as_str()
        .and_then(|s| s.parse::<u64>().ok())
        .or_else(|| parts[0].as_i64().and_then(|n| u64::try_from(n).ok()))
        .ok_or_else(|| RespError::data("Invalid cursor in SCAN reply"))?;
    let mut keys = Vec::new();
    if let Some(items) = parts[1].as_slice() {
        keys.reserve(items.len());
        for item in items {
            match item.unattributed() {
                RespValue::BulkString(b) | RespValue::SimpleString(b) => keys.push(b.clone()),
                other => {
                    if let Some(raw) = other.as_bytes() {
                        keys.push(Bytes::copy_from_slice(raw));
                    }
                }
            }
        }
    }
    Ok((next_cursor, keys))
}

/// Build `EVAL` or `EVALSHA` command arguments.
#[must_use]
pub fn build_script_exec_cmd(
    op: &str,
    script_or_sha: &[u8],
    keys: &[Vec<u8>],
    args: &[Vec<u8>],
) -> Vec<Vec<u8>> {
    let mut int_buf = itoa::Buffer::new();
    let mut cmd = Vec::with_capacity(3 + keys.len() + args.len());
    cmd.push(op.as_bytes().to_vec());
    cmd.push(script_or_sha.to_vec());
    cmd.push(int_buf.format(keys.len()).as_bytes().to_vec());
    cmd.extend(keys.iter().cloned());
    cmd.extend(args.iter().cloned());
    cmd
}

/// Build `HSET <key> <field> <value> ...`.
#[must_use]
pub fn build_hset_cmd(key: &[u8], pairs: &[(Vec<u8>, Vec<u8>)]) -> Vec<Vec<u8>> {
    let mut cmd = Vec::with_capacity(2 + pairs.len() * 2);
    cmd.push(b"HSET".to_vec());
    cmd.push(key.to_vec());
    for (f, v) in pairs {
        cmd.push(f.clone());
        cmd.push(v.clone());
    }
    cmd
}

/// Build `SET <key> <value> [PX ms | EX s] [NX | XX]`.
pub fn build_set_cmd(
    key: &[u8],
    value: &[u8],
    px: Option<i64>,
    ex: Option<i64>,
    nx: bool,
    xx: bool,
) -> Result<Vec<Vec<u8>>, RespError> {
    if nx && xx {
        return Err(RespError::programming(
            "SET NX and XX flags are mutually exclusive",
        ));
    }
    if px.is_some() && ex.is_some() {
        return Err(RespError::programming(
            "SET px and ex options are mutually exclusive",
        ));
    }
    let mut int_buf = itoa::Buffer::new();
    let mut cmd = vec![b"SET".to_vec(), key.to_vec(), value.to_vec()];
    if let Some(ms) = px {
        cmd.push(b"PX".to_vec());
        cmd.push(int_buf.format(ms).as_bytes().to_vec());
    } else if let Some(secs) = ex {
        cmd.push(b"EX".to_vec());
        cmd.push(int_buf.format(secs).as_bytes().to_vec());
    }
    if nx {
        cmd.push(b"NX".to_vec());
    } else if xx {
        cmd.push(b"XX".to_vec());
    }
    Ok(cmd)
}

/// Classify a generic RESP command into `(cluster_routing_keys, read_only)`.
#[must_use]
pub fn classify_generic_command(cmd_name: &[u8], all_args: &[Vec<u8>]) -> (Vec<Vec<u8>>, bool) {
    let upper = String::from_utf8_lossy(cmd_name).to_ascii_uppercase();
    let keyless = matches!(
        upper.as_str(),
        "PING"
            | "INFO"
            | "CLIENT"
            | "CLUSTER"
            | "DBSIZE"
            | "FLUSHDB"
            | "FLUSHALL"
            | "SELECT"
            | "HELLO"
            | "ROLE"
            | "SCRIPT"
            | "SCAN"
            | "TIME"
            | "QUIT"
            | "ECHO"
            | "AUTH"
            | "SENTINEL"
            | "PUBLISH"
    );
    let keys = if keyless || all_args.len() < 2 {
        Vec::new()
    } else {
        vec![all_args[1].clone()]
    };
    (keys, is_read_only_command(cmd_name))
}

pub(crate) fn extract_pipeline_results(
    commands: Vec<QueuedCommand>,
    raw_replies: Vec<RespValue>,
    transaction: bool,
) -> Result<Vec<(PipelineDecoder, RespValue)>, RespError> {
    if !transaction {
        if raw_replies.len() != commands.len() {
            return Err(RespError::data(format!(
                "Pipeline reply count {} did not match sent commands {}",
                raw_replies.len(),
                commands.len()
            )));
        }
        return Ok(commands
            .into_iter()
            .zip(raw_replies)
            .map(|(c, r)| (c.decoder, r))
            .collect());
    }

    if raw_replies.len() != commands.len() + 2 {
        return Err(RespError::data("Transactional MULTI/EXEC reply truncated"));
    }
    for queued_ack in &raw_replies[..commands.len() + 1] {
        queued_ack.clone().into_result()?;
    }
    let exec_reply = raw_replies
        .into_iter()
        .last()
        .expect("MULTI/EXEC length checked")
        .into_result()?;
    if matches!(exec_reply, RespValue::Null) {
        return Err(RespError::operational(
            "Transactional EXEC aborted (WATCH conflict or EXECABORT)",
            true,
        ));
    }
    let RespValue::Array(exec_items) = exec_reply else {
        return Err(RespError::data("EXEC returned non-array reply"));
    };
    if exec_items.len() != commands.len() {
        return Err(RespError::data(format!(
            "EXEC result count {} did not match queued commands {}",
            exec_items.len(),
            commands.len()
        )));
    }
    Ok(commands
        .into_iter()
        .zip(exec_items)
        .map(|(c, r)| (c.decoder, r))
        .collect())
}
