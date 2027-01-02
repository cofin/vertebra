//! Feature-gated Delta Sharing REST Protocol server (`#[cfg(feature = "delta-sharing")]`),
//! fail-closed authentication (`JwksVerifier`, static Bearer, `.share` profile), and
//! `vertebra-storage` multi-cloud URL presigning.

pub mod auth;
pub mod presign;
pub mod protocol;
pub mod server;
pub mod traits;

pub use auth::{
    BearerTokenEntry, DeltaSharingAuth, DeltaSharingAuthenticator, DeltaSharingPrincipal,
    ShareProfile,
};
pub use presign::{OciPresignConfig, PresignBackend};
pub use protocol::{
    DeltaSharingError, FileAction, FormatDescriptor, MetadataAction, PageRequest, PageResponse,
    ProtocolAction, Schema, Share, Table, TableFileDescriptor, TableMetadataResponse,
    TableQueryRequest, TableQueryResponse,
};
pub use server::{DeltaSharingConfig, DeltaSharingServer};
pub use traits::ShareTableProvider;
