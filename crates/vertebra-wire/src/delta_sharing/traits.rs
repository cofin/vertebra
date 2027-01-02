//! Pluggable async table catalog and query provider trait for [`crate::delta_sharing::DeltaSharingServer`].

use async_trait::async_trait;

use super::auth::DeltaSharingPrincipal;
use super::protocol::{
    DeltaSharingError, PageRequest, PageResponse, Schema, Share, Table, TableMetadataResponse,
    TableQueryRequest, TableQueryResponse,
};

/// Pluggable async provider serving Delta Sharing shares, schemas, tables, metadata, and file queries.
#[async_trait]
pub trait ShareTableProvider: Send + Sync {
    /// List shares visible to `principal`.
    async fn list_shares(
        &self,
        principal: &DeltaSharingPrincipal,
        page: PageRequest,
    ) -> Result<PageResponse<Share>, DeltaSharingError>;

    /// Fetch a single share by name.
    async fn get_share(
        &self,
        principal: &DeltaSharingPrincipal,
        share: &str,
    ) -> Result<Share, DeltaSharingError>;

    /// List schemas within `share`.
    async fn list_schemas(
        &self,
        principal: &DeltaSharingPrincipal,
        share: &str,
        page: PageRequest,
    ) -> Result<PageResponse<Schema>, DeltaSharingError>;

    /// List tables within `share.schema`.
    async fn list_tables(
        &self,
        principal: &DeltaSharingPrincipal,
        share: &str,
        schema: &str,
        page: PageRequest,
    ) -> Result<PageResponse<Table>, DeltaSharingError>;

    /// List all tables across all schemas within `share`.
    async fn list_all_tables(
        &self,
        principal: &DeltaSharingPrincipal,
        share: &str,
        page: PageRequest,
    ) -> Result<PageResponse<Table>, DeltaSharingError>;

    /// Return the current table version (or version as-of `starting_timestamp`).
    async fn table_version(
        &self,
        principal: &DeltaSharingPrincipal,
        share: &str,
        schema: &str,
        table: &str,
        starting_timestamp: Option<&str>,
    ) -> Result<u64, DeltaSharingError>;

    /// Return the table version, protocol action, and metadata action.
    async fn table_metadata(
        &self,
        principal: &DeltaSharingPrincipal,
        share: &str,
        schema: &str,
        table: &str,
    ) -> Result<TableMetadataResponse, DeltaSharingError>;

    /// Query matching table files prior to URL presigning.
    async fn query_table(
        &self,
        principal: &DeltaSharingPrincipal,
        share: &str,
        schema: &str,
        table: &str,
        request: TableQueryRequest,
    ) -> Result<TableQueryResponse, DeltaSharingError>;
}
