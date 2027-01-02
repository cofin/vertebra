//! Arrow Flight SQL commands, pluggable [`FlightSqlService`] trait, and bounded
//! [`PreparedStatementRegistry`].

use std::collections::{HashMap, HashSet};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use arrow_flight::flight_service_server::FlightService;
use arrow_flight::sql::metadata::{
    GetCatalogsBuilder, GetDbSchemasBuilder, GetTableTypesBuilder, GetTablesBuilder, SqlInfoData,
    SqlInfoDataBuilder,
};
use arrow_flight::sql::server::{
    FlightSqlService as ArrowFlightSqlService, PeekableFlightDataStream,
};
use arrow_flight::sql::{
    ActionClosePreparedStatementRequest, ActionCreatePreparedStatementRequest,
    ActionCreatePreparedStatementResult, Any, CommandGetCatalogs, CommandGetDbSchemas,
    CommandGetSqlInfo, CommandGetTableTypes, CommandGetTables, CommandPreparedStatementQuery,
    CommandStatementQuery, DoPutPreparedStatementResult, ProstMessageExt, TicketStatementQuery,
};
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightEndpoint, FlightInfo,
    HandshakeRequest, HandshakeResponse, IpcMessage, PollInfo, PutResult,
    Result as FlightActionResult, SchemaResult, Ticket,
};
use arrow_ipc::writer::IpcWriteOptions;
use arrow_schema::{Schema, SchemaRef};
use arrow_select::concat::concat_batches;
use bytes::Bytes;
use dashmap::DashMap;
use futures_util::{Stream, StreamExt};
use prost::Message;
use tokio::sync::mpsc;
use tonic::metadata::MetadataMap;
use tonic::{Request, Response, Status, Streaming};
use vertebra_db::arrow_ffi::record_batch_logical_memory_size;
use vertebra_db::{ArrowStreamSource, BoxFuture, VecArrowStreamSource};
use vertebra_http::tls::ClientIdentity;

use super::auth::{FlightAuthProvider, FlightPrincipal, extract_peer_identity};
use super::error::FlightError;
use super::server::{
    DEFAULT_MAX_DECODING_MESSAGE_SIZE, DEFAULT_MAX_ENCODING_MESSAGE_SIZE,
    DEFAULT_STREAM_BUFFER_BATCHES,
};
use super::stream::{arrow_stream_to_flight_data, decode_flight_data_stream};
use super::traits::HandshakeOutput;

/// Default maximum active prepared statements tracked globally in [`PreparedStatementRegistry`].
pub const DEFAULT_MAX_PREPARED_STATEMENTS: usize = 4_096;
/// Default maximum active prepared statements tracked per principal.
pub const DEFAULT_MAX_PREPARED_PER_PRINCIPAL: usize = 256;
/// Default total bound-parameter memory budget across the registry (`64 MiB`).
pub const DEFAULT_MAX_TOTAL_BOUND_BYTES: usize = 64 * 1024 * 1024;
/// Default prepared statement handle time-to-live (`30` minutes).
pub const DEFAULT_PREPARED_STATEMENT_TTL_SECS: u64 = 1_800;

/// Maximum unique `SqlInfo` codes permitted in `CommandGetSqlInfo`.
pub const MAX_SQL_INFO_CODES: usize = 256;
/// Maximum unique `table_types` entries permitted in `CommandGetTables`.
pub const MAX_TABLE_TYPES_FILTER: usize = 64;
const MAX_RAW_FILTER_ITEMS: usize = 1_024;

/// Metadata returned when preparing a Flight SQL statement.
#[derive(Debug, Clone, Default)]
pub struct PreparedStatementInfo {
    /// Optional schema of the result dataset produced when executing this prepared statement.
    pub dataset_schema: Option<SchemaRef>,
    /// Optional schema of bound parameters accepted via `DoPut`.
    pub parameter_schema: Option<SchemaRef>,
}

/// Filter parameters unpacked from `CommandGetTables`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GetTablesFilter {
    /// Optional catalog filter (`Some("")` selects tables without a catalog).
    pub catalog: Option<String>,
    /// Optional SQL `LIKE` pattern filtering schema names.
    pub db_schema_filter_pattern: Option<String>,
    /// Optional SQL `LIKE` pattern filtering table names.
    pub table_name_filter_pattern: Option<String>,
    /// Optional allowlist of table types (empty matches all table types).
    pub table_types: Vec<String>,
    /// When `true`, include the Arrow IPC `table_schema` binary column.
    pub include_schema: bool,
}

impl From<CommandGetTables> for GetTablesFilter {
    fn from(cmd: CommandGetTables) -> Self {
        Self {
            catalog: cmd.catalog,
            db_schema_filter_pattern: cmd.db_schema_filter_pattern,
            table_name_filter_pattern: cmd.table_name_filter_pattern,
            table_types: cmd.table_types,
            include_schema: cmd.include_schema,
        }
    }
}

/// Tracked prepared-statement state bound to its creating principal and expiration instant.
#[derive(Debug, Clone)]
pub struct PreparedStatementEntry {
    /// Opaque CSPRNG handle returned to the client.
    pub handle: Bytes,
    /// Principal ownership key (`FlightPrincipal::owner_key`).
    pub owner_key: String,
    /// Original SQL query string.
    pub query: String,
    /// Optional result dataset schema.
    pub dataset_schema: Option<SchemaRef>,
    /// Optional parameter schema.
    pub parameter_schema: Option<SchemaRef>,
    /// Most recently bound parameter batch from `DoPut`, if any.
    pub bound_parameters: Option<RecordBatch>,
    /// Logical byte footprint of `bound_parameters` accounted against the registry budget.
    pub bound_bytes: usize,
    /// Expiration deadline after which the handle fails closed with `Status::not_found`.
    pub expires_at: Instant,
}

#[derive(Default)]
struct CapacityCounts {
    total: usize,
    per_principal: HashMap<String, usize>,
}

/// RAII capacity reservation ensuring concurrent prepared-statement creation never exceeds
/// global or per-principal limits and automatically rolls back if backend preparation fails.
pub struct PreparedSlotReservation<'a> {
    registry: &'a PreparedStatementRegistry,
    owner_key: String,
    committed: bool,
}

impl Drop for PreparedSlotReservation<'_> {
    fn drop(&mut self) {
        if !self.committed {
            self.registry.release_slot_count(&self.owner_key);
        }
    }
}

/// Bounded, principal-scoped, TTL- and memory-enforced registry of active Flight SQL prepared
/// statements.
///
/// Generates 256-bit cryptographically random opaque handles via `getrandom`, enforces atomic
/// global (`max_prepared_statements`) and per-principal (`max_prepared_per_principal`) slot
/// reservations, bounds total bound-parameter memory (`max_total_bound_bytes`), fails closed with
/// `Status::not_found` on unknown/expired/forged handles, and enforces principal ownership with
/// `Status::permission_denied`.
pub struct PreparedStatementRegistry {
    entries: DashMap<Bytes, PreparedStatementEntry>,
    counts: Mutex<CapacityCounts>,
    total_bound_bytes: AtomicUsize,
    max_prepared_statements: usize,
    max_prepared_per_principal: usize,
    max_total_bound_bytes: usize,
    ttl: Duration,
}

impl std::fmt::Debug for PreparedStatementRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedStatementRegistry")
            .field("active_count", &self.entries.len())
            .field("max_prepared_statements", &self.max_prepared_statements)
            .field(
                "max_prepared_per_principal",
                &self.max_prepared_per_principal,
            )
            .field("max_total_bound_bytes", &self.max_total_bound_bytes)
            .field(
                "total_bound_bytes",
                &self.total_bound_bytes.load(Ordering::Relaxed),
            )
            .field("ttl", &self.ttl)
            .finish()
    }
}

impl Default for PreparedStatementRegistry {
    fn default() -> Self {
        Self::new(
            DEFAULT_MAX_PREPARED_STATEMENTS,
            Duration::from_secs(DEFAULT_PREPARED_STATEMENT_TTL_SECS),
        )
    }
}

impl PreparedStatementRegistry {
    /// Construct a registry enforcing `max_prepared_statements` and `ttl` with default
    /// per-principal and bound-parameter memory ceilings.
    #[must_use]
    pub fn new(max_prepared_statements: usize, ttl: Duration) -> Self {
        let max_global = max_prepared_statements.max(1);
        let max_per_principal = DEFAULT_MAX_PREPARED_PER_PRINCIPAL.min(max_global);
        Self {
            entries: DashMap::new(),
            counts: Mutex::new(CapacityCounts::default()),
            total_bound_bytes: AtomicUsize::new(0),
            max_prepared_statements: max_global,
            max_prepared_per_principal: max_per_principal,
            max_total_bound_bytes: DEFAULT_MAX_TOTAL_BOUND_BYTES,
            ttl,
        }
    }

    /// Override the per-principal prepared statement cap (clamped to `1..=max_prepared_statements`).
    #[must_use]
    pub fn with_max_per_principal(mut self, limit: usize) -> Self {
        self.max_prepared_per_principal = limit.max(1).min(self.max_prepared_statements);
        self
    }

    /// Override the cumulative bound-parameter memory budget in bytes across all handles.
    #[must_use]
    pub fn with_max_total_bound_bytes(mut self, limit: usize) -> Self {
        self.max_total_bound_bytes = limit.max(1);
        self
    }

    /// Return the current number of stored prepared statement handles.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Return `true` when no handles are currently stored.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Return the currently accounted bound-parameter bytes across all active handles.
    #[must_use]
    pub fn total_bound_bytes(&self) -> usize {
        self.total_bound_bytes.load(Ordering::Acquire)
    }

    fn release_slot_count(&self, owner_key: &str) {
        let mut counts = self
            .counts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        counts.total = counts.total.saturating_sub(1);
        if let Some(slot) = counts.per_principal.get_mut(owner_key) {
            *slot = slot.saturating_sub(1);
            if *slot == 0 {
                counts.per_principal.remove(owner_key);
            }
        }
    }

    fn remove_entry_and_reclaim(&self, handle: &[u8]) -> Option<PreparedStatementEntry> {
        let (_, removed) = self.entries.remove(handle)?;
        self.release_slot_count(&removed.owner_key);
        if removed.bound_bytes > 0 {
            self.total_bound_bytes
                .fetch_sub(removed.bound_bytes, Ordering::AcqRel);
        }
        Some(removed)
    }

    /// Evict all expired prepared-statement handles and reclaim their slot and memory budgets.
    pub fn purge_expired(&self) {
        let now = Instant::now();
        let expired_keys: Vec<Bytes> = self
            .entries
            .iter()
            .filter(|entry| entry.value().expires_at <= now)
            .map(|entry| entry.key().clone())
            .collect();
        for key in expired_keys {
            let _ = self.remove_entry_and_reclaim(&key);
        }
    }

    fn try_reserve_once(&self, owner_key: &str) -> Result<(), Status> {
        let mut counts = self
            .counts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if counts.total >= self.max_prepared_statements {
            return Err(Status::resource_exhausted(format!(
                "maximum prepared statements ({}) exceeded",
                self.max_prepared_statements
            )));
        }
        let principal_count = counts.per_principal.get(owner_key).copied().unwrap_or(0);
        if principal_count >= self.max_prepared_per_principal {
            return Err(Status::resource_exhausted(format!(
                "per-principal prepared statement limit ({}) exceeded",
                self.max_prepared_per_principal
            )));
        }
        counts.total += 1;
        *counts
            .per_principal
            .entry(owner_key.to_owned())
            .or_insert(0) += 1;
        Ok(())
    }

    /// Atomically reserve global and per-principal capacity before preparing a statement.
    ///
    /// Evicts expired handles once if capacity is full; drops automatically release the slot if
    /// [`Self::commit_reserved`] is not called.
    pub fn reserve_slot(&self, owner_key: &str) -> Result<PreparedSlotReservation<'_>, Status> {
        if self.try_reserve_once(owner_key).is_err() {
            self.purge_expired();
            self.try_reserve_once(owner_key)?;
        }
        Ok(PreparedSlotReservation {
            registry: self,
            owner_key: owner_key.to_owned(),
            committed: false,
        })
    }

    /// Commit a previously acquired [`PreparedSlotReservation`], returning a 32-byte CSPRNG handle.
    pub fn commit_reserved(
        &self,
        mut reservation: PreparedSlotReservation<'_>,
        query: String,
        info: PreparedStatementInfo,
    ) -> Result<Bytes, Status> {
        let mut raw = [0u8; 32];
        getrandom::fill(&mut raw).map_err(|err| {
            Status::internal(format!(
                "failed to generate prepared statement handle: {err}"
            ))
        })?;
        let handle = Bytes::copy_from_slice(&raw);
        let now = Instant::now();
        let expires_at = now
            .checked_add(self.ttl)
            .unwrap_or_else(|| now + Duration::from_secs(DEFAULT_PREPARED_STATEMENT_TTL_SECS));
        let owner_key = reservation.owner_key.clone();
        let entry = PreparedStatementEntry {
            handle: handle.clone(),
            owner_key,
            query,
            dataset_schema: info.dataset_schema,
            parameter_schema: info.parameter_schema,
            bound_parameters: None,
            bound_bytes: 0,
            expires_at,
        };
        self.entries.insert(handle.clone(), entry);
        reservation.committed = true;
        Ok(handle)
    }

    /// Atomically reserve capacity and register a new prepared statement owned by `owner_key`.
    pub fn create(
        &self,
        owner_key: String,
        query: String,
        info: PreparedStatementInfo,
    ) -> Result<Bytes, Status> {
        let reservation = self.reserve_slot(&owner_key)?;
        self.commit_reserved(reservation, query, info)
    }

    /// Look up `handle` enforcing existence, non-expiration, and `owner_key` ownership.
    pub fn get_for_owner(
        &self,
        handle: &[u8],
        owner_key: &str,
    ) -> Result<PreparedStatementEntry, Status> {
        if handle.is_empty() {
            return Err(Status::not_found("prepared statement handle not found"));
        }
        let now = Instant::now();
        let expired = {
            let Some(entry) = self.entries.get(handle) else {
                return Err(Status::not_found("prepared statement handle not found"));
            };
            if entry.expires_at <= now {
                true
            } else if entry.owner_key != owner_key {
                return Err(Status::permission_denied(
                    "prepared statement handle belongs to another principal",
                ));
            } else {
                return Ok(entry.clone());
            }
        };
        if expired {
            let _ = self.remove_entry_and_reclaim(handle);
        }
        Err(Status::not_found("prepared statement handle expired"))
    }

    fn adjust_bound_bytes(&self, old_bytes: usize, new_bytes: usize) -> Result<(), Status> {
        let limit = self.max_total_bound_bytes;
        self.total_bound_bytes
            .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                let next = current.saturating_sub(old_bytes).checked_add(new_bytes)?;
                (next <= limit).then_some(next)
            })
            .map(|_| ())
            .map_err(|_| {
                Status::resource_exhausted(format!(
                    "prepared statement bound-parameter memory budget ({limit} bytes) exceeded"
                ))
            })
    }

    /// Bind parameter values onto `handle`, enforcing existence, non-expiration, ownership, and
    /// cumulative bound-parameter memory budget.
    pub fn bind_parameters(
        &self,
        handle: &[u8],
        owner_key: &str,
        params: RecordBatch,
    ) -> Result<PreparedStatementEntry, Status> {
        if handle.is_empty() {
            return Err(Status::not_found("prepared statement handle not found"));
        }
        let new_bytes =
            record_batch_logical_memory_size(&params).map_err(Status::invalid_argument)?;
        let now = Instant::now();
        let expired = {
            let Some(mut entry) = self.entries.get_mut(handle) else {
                return Err(Status::not_found("prepared statement handle not found"));
            };
            if entry.expires_at <= now {
                true
            } else if entry.owner_key != owner_key {
                return Err(Status::permission_denied(
                    "prepared statement handle belongs to another principal",
                ));
            } else {
                let old_bytes = entry.bound_bytes;
                self.adjust_bound_bytes(old_bytes, new_bytes)?;
                entry.bound_parameters = Some(params);
                entry.bound_bytes = new_bytes;
                return Ok(entry.clone());
            }
        };
        if expired {
            let _ = self.remove_entry_and_reclaim(handle);
        }
        Err(Status::not_found("prepared statement handle expired"))
    }

    /// Close `handle` idempotently while preventing cross-principal eviction.
    ///
    /// Returns `Ok(true)` when an active handle was removed, `Ok(false)` when already absent or
    /// expired, and `Err(Status::permission_denied)` if owned by another principal.
    pub fn close(&self, handle: &[u8], owner_key: &str) -> Result<bool, Status> {
        if handle.is_empty() {
            return Ok(false);
        }
        let now = Instant::now();
        enum Decision {
            Missing,
            RemoveExpired,
            RemoveOwned,
            Forbidden,
        }
        let decision = match self.entries.get(handle) {
            None => Decision::Missing,
            Some(entry) if entry.expires_at <= now => Decision::RemoveExpired,
            Some(entry) if entry.owner_key != owner_key => Decision::Forbidden,
            Some(_) => Decision::RemoveOwned,
        };
        match decision {
            Decision::Missing => Ok(false),
            Decision::RemoveExpired => {
                let _ = self.remove_entry_and_reclaim(handle);
                Ok(false)
            }
            Decision::RemoveOwned => Ok(self.remove_entry_and_reclaim(handle).is_some()),
            Decision::Forbidden => Err(Status::permission_denied(
                "prepared statement handle belongs to another principal",
            )),
        }
    }
}

/// Pluggable backend trait implementing all 7 Arrow Flight SQL commands.
pub trait FlightSqlService: Send + Sync {
    /// Optional `Handshake` hook for Flight SQL credential / token exchange.
    fn handshake<'a>(
        &'a self,
        _metadata: &'a MetadataMap,
        _peer_identity: Option<&'a ClientIdentity>,
        _requests: mpsc::Receiver<Result<HandshakeRequest, FlightError>>,
    ) -> BoxFuture<'a, Result<HandshakeOutput, FlightError>> {
        Box::pin(async {
            Err(FlightError::Unimplemented(
                "Flight SQL Handshake is not implemented".to_owned(),
            ))
        })
    }

    /// `CommandStatementQuery` (`GetFlightInfo`): plan `query` and return schema + ticket endpoints.
    fn execute_statement_info<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
        query: &'a str,
    ) -> BoxFuture<'a, Result<FlightInfo, FlightError>>;

    /// `CommandStatementQuery` (`DoGet`): execute `statement_handle` ticket and stream results.
    fn execute_statement_stream<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
        ticket: &'a [u8],
    ) -> BoxFuture<'a, Result<Box<dyn ArrowStreamSource>, FlightError>>;

    /// `CreatePreparedStatement`: prepare `query` and return optional dataset/parameter schemas.
    fn create_prepared_statement<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
        query: &'a str,
    ) -> BoxFuture<'a, Result<PreparedStatementInfo, FlightError>>;

    /// `DoPut` (`CommandPreparedStatementQuery`): optional notification when parameters are bound.
    fn bind_prepared_statement<'a>(
        &'a self,
        _principal: &'a FlightPrincipal,
        _handle: &'a [u8],
        _query: &'a str,
        _params: RecordBatch,
    ) -> BoxFuture<'a, Result<(), FlightError>> {
        Box::pin(async { Ok(()) })
    }

    /// `CommandPreparedStatementQuery` (`GetFlightInfo`): describe execution of a prepared statement.
    fn execute_prepared_info<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
        handle: &'a [u8],
        query: &'a str,
        params: Option<&'a RecordBatch>,
    ) -> BoxFuture<'a, Result<FlightInfo, FlightError>>;

    /// `CommandPreparedStatementQuery` (`DoGet`): stream results for a prepared statement.
    fn execute_prepared_stream<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
        handle: &'a [u8],
        query: &'a str,
        params: Option<&'a RecordBatch>,
    ) -> BoxFuture<'a, Result<Box<dyn ArrowStreamSource>, FlightError>>;

    /// `ClosePreparedStatement`: optional cleanup notification after registry removal.
    fn close_prepared_statement<'a>(
        &'a self,
        _principal: &'a FlightPrincipal,
        _handle: &'a [u8],
    ) -> BoxFuture<'a, Result<(), FlightError>> {
        Box::pin(async { Ok(()) })
    }

    /// `CommandGetCatalogs`: stream catalog rows conforming to [`GetCatalogsBuilder`].
    fn list_catalogs<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
    ) -> BoxFuture<'a, Result<Box<dyn ArrowStreamSource>, FlightError>>;

    /// `CommandGetDbSchemas`: stream database schema rows conforming to [`GetDbSchemasBuilder`].
    fn list_db_schemas<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
        catalog: Option<&'a str>,
        schema_filter: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Box<dyn ArrowStreamSource>, FlightError>>;

    /// `CommandGetTables`: stream table metadata rows conforming to [`GetTablesBuilder`].
    fn list_tables<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
        filter: GetTablesFilter,
    ) -> BoxFuture<'a, Result<Box<dyn ArrowStreamSource>, FlightError>>;

    /// `CommandGetTableTypes`: stream table-type rows conforming to [`GetTableTypesBuilder`].
    fn list_table_types<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
    ) -> BoxFuture<'a, Result<Box<dyn ArrowStreamSource>, FlightError>>;

    /// `CommandGetSqlInfo`: return server capability metadata (`SqlInfoData`).
    fn sql_info<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
        info_codes: &'a [u32],
    ) -> BoxFuture<'a, Result<SqlInfoData, FlightError>>;
}

fn encode_schema_ipc_bytes(schema: &Schema) -> Result<Bytes, Status> {
    let options = IpcWriteOptions::default();
    let msg: IpcMessage = arrow_flight::SchemaAsIpc::new(schema, &options)
        .try_into()
        .map_err(|err| Status::internal(format!("failed to encode Arrow schema IPC: {err}")))?;
    Ok(msg.0)
}

/// Construct a standard [`FlightInfo`] with a single endpoint carrying `ticket_bytes` and `schema`.
pub fn build_flight_info_for_schema(
    descriptor: FlightDescriptor,
    schema: &Schema,
    ticket_bytes: Bytes,
) -> Result<FlightInfo, Status> {
    let schema_bytes = encode_schema_ipc_bytes(schema)?;
    Ok(FlightInfo {
        schema: schema_bytes,
        flight_descriptor: Some(descriptor),
        endpoint: vec![FlightEndpoint {
            ticket: Some(Ticket::new(ticket_bytes)),
            ..FlightEndpoint::default()
        }],
        total_records: -1,
        total_bytes: -1,
        ordered: false,
        app_metadata: Bytes::new(),
    })
}

fn ensure_statement_tickets(
    mut info: FlightInfo,
    descriptor: FlightDescriptor,
    fallback_handle: Bytes,
) -> FlightInfo {
    if info
        .flight_descriptor
        .as_ref()
        .is_none_or(|d| d.r#type() == arrow_flight::flight_descriptor::DescriptorType::Unknown)
    {
        info.flight_descriptor = Some(descriptor);
    }
    if info.endpoint.is_empty() {
        let ticket = TicketStatementQuery {
            statement_handle: fallback_handle,
        };
        info.endpoint.push(FlightEndpoint {
            ticket: Some(Ticket::new(ticket.as_any().encode_to_vec())),
            ..FlightEndpoint::default()
        });
        return info;
    }
    for ep in &mut info.endpoint {
        let raw = ep
            .ticket
            .as_ref()
            .map(|t| t.ticket.clone())
            .unwrap_or_else(|| fallback_handle.clone());
        let already_wrapped = Any::decode(raw.as_ref())
            .ok()
            .and_then(|any| any.unpack::<TicketStatementQuery>().ok().flatten())
            .is_some();
        if !already_wrapped {
            let wrapped = TicketStatementQuery {
                statement_handle: raw,
            }
            .as_any()
            .encode_to_vec();
            ep.ticket = Some(Ticket::new(wrapped));
        }
    }
    info
}

fn ensure_prepared_tickets(
    mut info: FlightInfo,
    descriptor: FlightDescriptor,
    cmd: &CommandPreparedStatementQuery,
) -> FlightInfo {
    if info
        .flight_descriptor
        .as_ref()
        .is_none_or(|d| d.r#type() == arrow_flight::flight_descriptor::DescriptorType::Unknown)
    {
        info.flight_descriptor = Some(descriptor);
    }
    let ticket_bytes = Bytes::from(cmd.as_any().encode_to_vec());
    if info.endpoint.is_empty() {
        info.endpoint.push(FlightEndpoint {
            ticket: Some(Ticket::new(ticket_bytes)),
            ..FlightEndpoint::default()
        });
    } else {
        for ep in &mut info.endpoint {
            ep.ticket = Some(Ticket::new(ticket_bytes.clone()));
        }
    }
    info
}

fn dedup_and_bound_u32(
    values: Vec<u32>,
    max_unique: usize,
    label: &str,
) -> Result<Vec<u32>, Status> {
    if values.len() > MAX_RAW_FILTER_ITEMS {
        return Err(Status::invalid_argument(format!(
            "{label} exceeds maximum filter length ({MAX_RAW_FILTER_ITEMS})"
        )));
    }
    let mut seen = HashSet::with_capacity(values.len().min(max_unique));
    let mut out = Vec::with_capacity(values.len().min(max_unique));
    for v in values {
        if seen.insert(v) {
            if out.len() >= max_unique {
                return Err(Status::invalid_argument(format!(
                    "{label} exceeds maximum unique entries ({max_unique})"
                )));
            }
            out.push(v);
        }
    }
    Ok(out)
}

fn dedup_and_bound_strings(
    values: Vec<String>,
    max_unique: usize,
    label: &str,
) -> Result<Vec<String>, Status> {
    if values.len() > MAX_RAW_FILTER_ITEMS {
        return Err(Status::invalid_argument(format!(
            "{label} exceeds maximum filter length ({MAX_RAW_FILTER_ITEMS})"
        )));
    }
    let mut seen = HashSet::with_capacity(values.len().min(max_unique));
    let mut out = Vec::with_capacity(values.len().min(max_unique));
    for v in values {
        if seen.insert(v.clone()) {
            if out.len() >= max_unique {
                return Err(Status::invalid_argument(format!(
                    "{label} exceeds maximum unique entries ({max_unique})"
                )));
            }
            out.push(v);
        }
    }
    Ok(out)
}

fn validate_parameter_schema(actual: &Schema, expected: &Schema) -> Result<(), Status> {
    if actual.fields().len() != expected.fields().len() {
        return Err(Status::invalid_argument(format!(
            "parameter batch has {} fields, expected {}",
            actual.fields().len(),
            expected.fields().len()
        )));
    }
    for (idx, (act, exp)) in actual
        .fields()
        .iter()
        .zip(expected.fields().iter())
        .enumerate()
    {
        if act.data_type() != exp.data_type() {
            return Err(Status::invalid_argument(format!(
                "parameter field {idx} (`{}`) has type {:?}, expected {:?}",
                act.name(),
                act.data_type(),
                exp.data_type()
            )));
        }
        if !exp.name().is_empty() && !act.name().is_empty() && act.name() != exp.name() {
            return Err(Status::invalid_argument(format!(
                "parameter field {idx} named `{}`, expected `{}`",
                act.name(),
                exp.name()
            )));
        }
    }
    Ok(())
}

fn cached_principal<T>(request: &Request<T>) -> Result<FlightPrincipal, Status> {
    request
        .extensions()
        .get::<FlightPrincipal>()
        .cloned()
        .ok_or_else(|| Status::unauthenticated("Missing verified Flight principal"))
}

struct InnerFlightSqlAdapter<S: FlightSqlService> {
    service: Arc<S>,
    prepared: Arc<PreparedStatementRegistry>,
    stream_buffer_batches: usize,
    max_decoding_message_size: usize,
    max_encoding_message_size: usize,
}

#[tonic::async_trait]
impl<S: FlightSqlService + 'static> ArrowFlightSqlService for InnerFlightSqlAdapter<S> {
    type FlightService = Self;

    async fn do_handshake(
        &self,
        request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<
        Response<Pin<Box<dyn Stream<Item = Result<HandshakeResponse, Status>> + Send>>>,
        Status,
    > {
        let peer_identity = extract_peer_identity(&request).cloned();
        let metadata = request.metadata().clone();
        let mut inbound = request.into_inner();
        let (tx, rx) = mpsc::channel::<Result<HandshakeRequest, FlightError>>(
            self.stream_buffer_batches.max(1),
        );
        tokio::spawn(async move {
            loop {
                let Ok(permit) = tx.reserve().await else {
                    break;
                };
                let next_item = tokio::select! {
                    biased;
                    () = tx.closed() => break,
                    item = inbound.next() => item,
                };
                match next_item {
                    Some(Ok(msg)) => permit.send(Ok(msg)),
                    Some(Err(status)) => {
                        permit.send(Err(FlightError::from(status)));
                        break;
                    }
                    None => break,
                }
            }
        });
        let output = self
            .service
            .handshake(&metadata, peer_identity.as_ref(), rx)
            .await
            .map_err(Status::from)?;
        let stream: Pin<Box<dyn Stream<Item = Result<HandshakeResponse, Status>> + Send>> =
            Box::pin(futures_util::stream::iter(
                output.responses.into_iter().map(Ok),
            ));
        let mut response = Response::new(stream);
        *response.metadata_mut() = output.metadata;
        Ok(response)
    }

    async fn get_flight_info_statement(
        &self,
        query: CommandStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        if query.transaction_id.is_some() {
            return Err(Status::unimplemented("transactions are not supported"));
        }
        let principal = cached_principal(&request)?;
        let descriptor = request.into_inner();
        let info = self
            .service
            .execute_statement_info(&principal, &query.query)
            .await
            .map_err(Status::from)?;
        let normalized =
            ensure_statement_tickets(info, descriptor, Bytes::from(query.query.into_bytes()));
        Ok(Response::new(normalized))
    }

    async fn do_get_statement(
        &self,
        ticket: TicketStatementQuery,
        request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let principal = cached_principal(&request)?;
        let source = self
            .service
            .execute_statement_stream(&principal, &ticket.statement_handle)
            .await
            .map_err(Status::from)?;
        let stream = arrow_stream_to_flight_data(
            source,
            self.stream_buffer_batches,
            self.max_encoding_message_size,
        );
        Ok(Response::new(stream))
    }

    async fn do_action_create_prepared_statement(
        &self,
        query: ActionCreatePreparedStatementRequest,
        request: Request<Action>,
    ) -> Result<ActionCreatePreparedStatementResult, Status> {
        if query.transaction_id.is_some() {
            return Err(Status::unimplemented("transactions are not supported"));
        }
        let principal = cached_principal(&request)?;
        let owner_key = principal.owner_key();
        // Reserve global + per-principal capacity BEFORE invoking backend preparation.
        let reservation = self.prepared.reserve_slot(&owner_key)?;
        let info = self
            .service
            .create_prepared_statement(&principal, &query.query)
            .await
            .map_err(Status::from)?;
        let dataset_schema = match info.dataset_schema.as_deref() {
            Some(schema) => encode_schema_ipc_bytes(schema)?,
            None => Bytes::new(),
        };
        let parameter_schema = match info.parameter_schema.as_deref() {
            Some(schema) => encode_schema_ipc_bytes(schema)?,
            None => Bytes::new(),
        };
        let handle = self
            .prepared
            .commit_reserved(reservation, query.query, info)?;
        Ok(ActionCreatePreparedStatementResult {
            prepared_statement_handle: handle,
            dataset_schema,
            parameter_schema,
        })
    }

    async fn do_put_prepared_statement_query(
        &self,
        query: CommandPreparedStatementQuery,
        request: Request<PeekableFlightDataStream>,
    ) -> Result<DoPutPreparedStatementResult, Status> {
        let principal = cached_principal(&request)?;
        let owner_key = principal.owner_key();
        let entry = self
            .prepared
            .get_for_owner(&query.prepared_statement_handle, &owner_key)?;

        let (_descriptor, schema, mut batch_rx) = decode_flight_data_stream(
            request.into_inner(),
            self.stream_buffer_batches,
            self.max_decoding_message_size,
        )
        .await
        .map_err(Status::from)?;

        if let Some(ref expected) = entry.parameter_schema {
            validate_parameter_schema(schema.as_ref(), expected.as_ref())?;
        }

        let mut batches = Vec::new();
        let mut cumulative_bytes = 0usize;
        while let Some(item) = batch_rx.recv().await {
            let batch = item.map_err(Status::from)?;
            let batch_bytes =
                record_batch_logical_memory_size(&batch).map_err(Status::invalid_argument)?;
            cumulative_bytes = cumulative_bytes.saturating_add(batch_bytes);
            if cumulative_bytes > self.max_decoding_message_size {
                return Err(Status::resource_exhausted(format!(
                    "prepared statement parameter payload ({cumulative_bytes} bytes) exceeds max_decoding_message_size ({} bytes)",
                    self.max_decoding_message_size
                )));
            }
            batches.push(batch);
        }

        let combined = match batches.len() {
            0 => RecordBatch::new_empty(Arc::clone(&schema)),
            1 => batches
                .into_iter()
                .next()
                .unwrap_or_else(|| RecordBatch::new_empty(Arc::clone(&schema))),
            _ => concat_batches(&schema, &batches).map_err(|err| {
                Status::invalid_argument(format!("failed to combine parameter batches: {err}"))
            })?,
        };

        // Commit into registry FIRST (enforcing ownership, expiry, and memory budget), then notify backend.
        self.prepared.bind_parameters(
            &query.prepared_statement_handle,
            &owner_key,
            combined.clone(),
        )?;
        self.service
            .bind_prepared_statement(
                &principal,
                &query.prepared_statement_handle,
                &entry.query,
                combined,
            )
            .await
            .map_err(Status::from)?;

        Ok(DoPutPreparedStatementResult {
            prepared_statement_handle: Some(query.prepared_statement_handle),
        })
    }

    async fn get_flight_info_prepared_statement(
        &self,
        query: CommandPreparedStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let principal = cached_principal(&request)?;
        let entry = self
            .prepared
            .get_for_owner(&query.prepared_statement_handle, &principal.owner_key())?;
        let descriptor = request.into_inner();
        let info = self
            .service
            .execute_prepared_info(
                &principal,
                &query.prepared_statement_handle,
                &entry.query,
                entry.bound_parameters.as_ref(),
            )
            .await
            .map_err(Status::from)?;
        Ok(Response::new(ensure_prepared_tickets(
            info, descriptor, &query,
        )))
    }

    async fn do_get_prepared_statement(
        &self,
        query: CommandPreparedStatementQuery,
        request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let principal = cached_principal(&request)?;
        let entry = self
            .prepared
            .get_for_owner(&query.prepared_statement_handle, &principal.owner_key())?;
        let source = self
            .service
            .execute_prepared_stream(
                &principal,
                &query.prepared_statement_handle,
                &entry.query,
                entry.bound_parameters.as_ref(),
            )
            .await
            .map_err(Status::from)?;
        let stream = arrow_stream_to_flight_data(
            source,
            self.stream_buffer_batches,
            self.max_encoding_message_size,
        );
        Ok(Response::new(stream))
    }

    async fn do_action_close_prepared_statement(
        &self,
        query: ActionClosePreparedStatementRequest,
        request: Request<Action>,
    ) -> Result<(), Status> {
        let principal = cached_principal(&request)?;
        let removed = self
            .prepared
            .close(&query.prepared_statement_handle, &principal.owner_key())?;
        if removed {
            self.service
                .close_prepared_statement(&principal, &query.prepared_statement_handle)
                .await
                .map_err(Status::from)?;
        }
        Ok(())
    }

    async fn get_flight_info_catalogs(
        &self,
        query: CommandGetCatalogs,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let _principal = cached_principal(&request)?;
        let descriptor = request.into_inner();
        let schema = GetCatalogsBuilder::new().schema();
        let ticket = Bytes::from(query.as_any().encode_to_vec());
        Ok(Response::new(build_flight_info_for_schema(
            descriptor,
            schema.as_ref(),
            ticket,
        )?))
    }

    async fn do_get_catalogs(
        &self,
        _query: CommandGetCatalogs,
        request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let principal = cached_principal(&request)?;
        let source = self
            .service
            .list_catalogs(&principal)
            .await
            .map_err(Status::from)?;
        let stream = arrow_stream_to_flight_data(
            source,
            self.stream_buffer_batches,
            self.max_encoding_message_size,
        );
        Ok(Response::new(stream))
    }

    async fn get_flight_info_schemas(
        &self,
        query: CommandGetDbSchemas,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let _principal = cached_principal(&request)?;
        let descriptor = request.into_inner();
        let ticket = Bytes::from(query.as_any().encode_to_vec());
        let schema = GetDbSchemasBuilder::from(query).schema();
        Ok(Response::new(build_flight_info_for_schema(
            descriptor,
            schema.as_ref(),
            ticket,
        )?))
    }

    async fn do_get_schemas(
        &self,
        query: CommandGetDbSchemas,
        request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let principal = cached_principal(&request)?;
        let source = self
            .service
            .list_db_schemas(
                &principal,
                query.catalog.as_deref(),
                query.db_schema_filter_pattern.as_deref(),
            )
            .await
            .map_err(Status::from)?;
        let stream = arrow_stream_to_flight_data(
            source,
            self.stream_buffer_batches,
            self.max_encoding_message_size,
        );
        Ok(Response::new(stream))
    }

    async fn get_flight_info_tables(
        &self,
        mut query: CommandGetTables,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let _principal = cached_principal(&request)?;
        query.table_types = dedup_and_bound_strings(
            query.table_types,
            MAX_TABLE_TYPES_FILTER,
            "CommandGetTables.table_types",
        )?;
        let descriptor = request.into_inner();
        let ticket = Bytes::from(query.as_any().encode_to_vec());
        let schema = GetTablesBuilder::from(query).schema();
        Ok(Response::new(build_flight_info_for_schema(
            descriptor,
            schema.as_ref(),
            ticket,
        )?))
    }

    async fn do_get_tables(
        &self,
        mut query: CommandGetTables,
        request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let principal = cached_principal(&request)?;
        query.table_types = dedup_and_bound_strings(
            query.table_types,
            MAX_TABLE_TYPES_FILTER,
            "CommandGetTables.table_types",
        )?;
        let source = self
            .service
            .list_tables(&principal, GetTablesFilter::from(query))
            .await
            .map_err(Status::from)?;
        let stream = arrow_stream_to_flight_data(
            source,
            self.stream_buffer_batches,
            self.max_encoding_message_size,
        );
        Ok(Response::new(stream))
    }

    async fn get_flight_info_table_types(
        &self,
        query: CommandGetTableTypes,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let _principal = cached_principal(&request)?;
        let descriptor = request.into_inner();
        let schema = GetTableTypesBuilder::new().schema();
        let ticket = Bytes::from(query.as_any().encode_to_vec());
        Ok(Response::new(build_flight_info_for_schema(
            descriptor,
            schema.as_ref(),
            ticket,
        )?))
    }

    async fn do_get_table_types(
        &self,
        _query: CommandGetTableTypes,
        request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let principal = cached_principal(&request)?;
        let source = self
            .service
            .list_table_types(&principal)
            .await
            .map_err(Status::from)?;
        let stream = arrow_stream_to_flight_data(
            source,
            self.stream_buffer_batches,
            self.max_encoding_message_size,
        );
        Ok(Response::new(stream))
    }

    async fn get_flight_info_sql_info(
        &self,
        mut query: CommandGetSqlInfo,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let _principal = cached_principal(&request)?;
        query.info = dedup_and_bound_u32(query.info, MAX_SQL_INFO_CODES, "CommandGetSqlInfo.info")?;
        let descriptor = request.into_inner();
        let ticket = Bytes::from(query.as_any().encode_to_vec());
        Ok(Response::new(build_flight_info_for_schema(
            descriptor,
            SqlInfoDataBuilder::schema(),
            ticket,
        )?))
    }

    async fn do_get_sql_info(
        &self,
        mut query: CommandGetSqlInfo,
        request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let principal = cached_principal(&request)?;
        query.info = dedup_and_bound_u32(query.info, MAX_SQL_INFO_CODES, "CommandGetSqlInfo.info")?;
        let info_data = self
            .service
            .sql_info(&principal, &query.info)
            .await
            .map_err(Status::from)?;
        let batch = query
            .into_builder(&info_data)
            .build()
            .map_err(|err| Status::internal(err.to_string()))?;
        let schema = batch.schema();
        let source: Box<dyn ArrowStreamSource> =
            Box::new(VecArrowStreamSource::new(schema, vec![batch]));
        let stream = arrow_stream_to_flight_data(
            source,
            self.stream_buffer_batches,
            self.max_encoding_message_size,
        );
        Ok(Response::new(stream))
    }
}

/// Authenticated [`FlightService`] adapter bridging a pluggable [`FlightSqlService`] onto
/// `arrow-flight`'s Flight SQL dispatcher.
///
/// Enforces [`FlightAuthProvider::authenticate`] on every RPC except `Handshake` **before**
/// decoding any `Any` protobuf command, peeking `DoPut` streams, or serving `ListActions`, and
/// caches the verified [`FlightPrincipal`] in `request.extensions()`.
pub struct VertebraFlightSqlAdapter<S: FlightSqlService> {
    inner: InnerFlightSqlAdapter<S>,
    auth: Arc<dyn FlightAuthProvider>,
}

impl<S: FlightSqlService> VertebraFlightSqlAdapter<S> {
    /// Construct a Flight SQL adapter with default prepared-statement bounds and stream limits.
    #[must_use]
    pub fn new(service: Arc<S>, auth: Arc<dyn FlightAuthProvider>) -> Self {
        Self {
            inner: InnerFlightSqlAdapter {
                service,
                prepared: Arc::new(PreparedStatementRegistry::default()),
                stream_buffer_batches: DEFAULT_STREAM_BUFFER_BATCHES,
                max_decoding_message_size: DEFAULT_MAX_DECODING_MESSAGE_SIZE,
                max_encoding_message_size: DEFAULT_MAX_ENCODING_MESSAGE_SIZE,
            },
            auth,
        }
    }

    /// Replace the [`PreparedStatementRegistry`] (e.g. custom handle cap, per-principal cap, or TTL).
    #[must_use]
    pub fn with_prepared_registry(mut self, registry: Arc<PreparedStatementRegistry>) -> Self {
        self.inner.prepared = registry;
        self
    }

    /// Configure bounded channel depth and gRPC decoding/encoding message size ceilings.
    #[must_use]
    pub fn with_limits(
        mut self,
        stream_buffer_batches: usize,
        max_decoding_message_size: usize,
        max_encoding_message_size: usize,
    ) -> Self {
        self.inner.stream_buffer_batches = stream_buffer_batches.max(1);
        self.inner.max_decoding_message_size = max_decoding_message_size;
        self.inner.max_encoding_message_size = max_encoding_message_size;
        self
    }

    /// Return a reference to the backing [`PreparedStatementRegistry`].
    #[must_use]
    pub fn prepared_registry(&self) -> &Arc<PreparedStatementRegistry> {
        &self.inner.prepared
    }

    async fn authenticate_and_attach<T>(&self, request: &mut Request<T>) -> Result<(), Status> {
        let peer_identity = extract_peer_identity(request);
        let principal = self
            .auth
            .authenticate(request.metadata(), peer_identity)
            .await?;
        request.extensions_mut().insert(principal);
        Ok(())
    }
}

#[tonic::async_trait]
impl<S: FlightSqlService + 'static> FlightService for VertebraFlightSqlAdapter<S> {
    type HandshakeStream =
        Pin<Box<dyn Stream<Item = Result<HandshakeResponse, Status>> + Send + 'static>>;
    type ListFlightsStream =
        Pin<Box<dyn Stream<Item = Result<FlightInfo, Status>> + Send + 'static>>;
    type DoGetStream = Pin<Box<dyn Stream<Item = Result<FlightData, Status>> + Send + 'static>>;
    type DoPutStream = Pin<Box<dyn Stream<Item = Result<PutResult, Status>> + Send + 'static>>;
    type DoActionStream =
        Pin<Box<dyn Stream<Item = Result<FlightActionResult, Status>> + Send + 'static>>;
    type ListActionsStream =
        Pin<Box<dyn Stream<Item = Result<ActionType, Status>> + Send + 'static>>;
    type DoExchangeStream =
        Pin<Box<dyn Stream<Item = Result<FlightData, Status>> + Send + 'static>>;

    async fn handshake(
        &self,
        request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<Self::HandshakeStream>, Status> {
        FlightService::handshake(&self.inner, request).await
    }

    async fn list_flights(
        &self,
        mut request: Request<Criteria>,
    ) -> Result<Response<Self::ListFlightsStream>, Status> {
        self.authenticate_and_attach(&mut request).await?;
        FlightService::list_flights(&self.inner, request).await
    }

    async fn get_flight_info(
        &self,
        mut request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.authenticate_and_attach(&mut request).await?;
        FlightService::get_flight_info(&self.inner, request).await
    }

    async fn poll_flight_info(
        &self,
        mut request: Request<FlightDescriptor>,
    ) -> Result<Response<PollInfo>, Status> {
        self.authenticate_and_attach(&mut request).await?;
        FlightService::poll_flight_info(&self.inner, request).await
    }

    async fn get_schema(
        &self,
        mut request: Request<FlightDescriptor>,
    ) -> Result<Response<SchemaResult>, Status> {
        self.authenticate_and_attach(&mut request).await?;
        FlightService::get_schema(&self.inner, request).await
    }

    async fn do_get(
        &self,
        mut request: Request<Ticket>,
    ) -> Result<Response<Self::DoGetStream>, Status> {
        self.authenticate_and_attach(&mut request).await?;
        FlightService::do_get(&self.inner, request).await
    }

    async fn do_put(
        &self,
        mut request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoPutStream>, Status> {
        self.authenticate_and_attach(&mut request).await?;
        FlightService::do_put(&self.inner, request).await
    }

    async fn do_action(
        &self,
        mut request: Request<Action>,
    ) -> Result<Response<Self::DoActionStream>, Status> {
        self.authenticate_and_attach(&mut request).await?;
        FlightService::do_action(&self.inner, request).await
    }

    async fn list_actions(
        &self,
        mut request: Request<Empty>,
    ) -> Result<Response<Self::ListActionsStream>, Status> {
        self.authenticate_and_attach(&mut request).await?;
        FlightService::list_actions(&self.inner, request).await
    }

    async fn do_exchange(
        &self,
        mut request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoExchangeStream>, Status> {
        self.authenticate_and_attach(&mut request).await?;
        FlightService::do_exchange(&self.inner, request).await
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::Int64Array;
    use arrow_schema::Field;
    use tonic::Code;

    use super::*;

    #[test]
    fn prepared_statement_registry_enforces_cap_ttl_forgery_per_principal_and_bound_budget() {
        let registry = PreparedStatementRegistry::new(3, Duration::from_millis(80))
            .with_max_per_principal(2)
            .with_max_total_bound_bytes(16);
        let h1 = registry
            .create(
                "sub:alice".to_owned(),
                "SELECT $1".to_owned(),
                PreparedStatementInfo::default(),
            )
            .expect("h1");
        let h2 = registry
            .create(
                "sub:alice".to_owned(),
                "SELECT $2".to_owned(),
                PreparedStatementInfo::default(),
            )
            .expect("h2");
        assert_eq!(h1.len(), 32);
        assert_ne!(h1, h2);

        // Per-principal cap enforcement fails closed with ResourceExhausted.
        let per_user_err = registry
            .create(
                "sub:alice".to_owned(),
                "SELECT 3".to_owned(),
                PreparedStatementInfo::default(),
            )
            .unwrap_err();
        assert_eq!(per_user_err.code(), Code::ResourceExhausted);

        // Another principal can still allocate up to the global cap.
        let h3 = registry
            .create(
                "sub:bob".to_owned(),
                "SELECT $3".to_owned(),
                PreparedStatementInfo::default(),
            )
            .expect("h3");

        // Global cap enforcement fails closed with ResourceExhausted.
        let cap_err = registry
            .create(
                "sub:charlie".to_owned(),
                "SELECT 4".to_owned(),
                PreparedStatementInfo::default(),
            )
            .unwrap_err();
        assert_eq!(cap_err.code(), Code::ResourceExhausted);

        // Forged / unknown handle fails closed with NotFound.
        let forged_err = registry
            .get_for_owner(b"forged-handle-bytes", "sub:alice")
            .unwrap_err();
        assert_eq!(forged_err.code(), Code::NotFound);

        // Cross-principal lookup, bind, and close fail closed with PermissionDenied.
        assert_eq!(
            registry.get_for_owner(&h1, "sub:bob").unwrap_err().code(),
            Code::PermissionDenied
        );
        let schema = Arc::new(Schema::new(vec![Field::new(
            "p1",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let small_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![99]))],
        )
        .unwrap();
        assert_eq!(
            registry
                .bind_parameters(&h1, "sub:bob", small_batch.clone())
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
        assert_eq!(
            registry.close(&h1, "sub:bob").unwrap_err().code(),
            Code::PermissionDenied
        );

        // Owner bind succeeds and accounts bytes; exceeding total budget fails closed.
        let bound = registry
            .bind_parameters(&h1, "sub:alice", small_batch)
            .expect("owner bind");
        assert_eq!(bound.bound_parameters.as_ref().unwrap().num_rows(), 1);
        assert_eq!(registry.total_bound_bytes(), 8);

        let big_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3, 4]))],
        )
        .unwrap();
        assert_eq!(
            registry
                .bind_parameters(&h2, "sub:alice", big_batch)
                .unwrap_err()
                .code(),
            Code::ResourceExhausted
        );

        // Closing h1 reclaims bound bytes and slot count.
        assert!(registry.close(&h1, "sub:alice").expect("first close"));
        assert!(!registry.close(&h1, "sub:alice").expect("second close"));
        assert_eq!(registry.total_bound_bytes(), 0);
        assert_eq!(
            registry.get_for_owner(&h1, "sub:alice").unwrap_err().code(),
            Code::NotFound
        );

        // TTL expiry fails closed with NotFound and frees capacity.
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(
            registry.get_for_owner(&h3, "sub:bob").unwrap_err().code(),
            Code::NotFound
        );
        let h4 = registry
            .create(
                "sub:alice".to_owned(),
                "SELECT 5".to_owned(),
                PreparedStatementInfo::default(),
            )
            .expect("h4 after expiry");
        assert_eq!(h4.len(), 32);
    }
}
