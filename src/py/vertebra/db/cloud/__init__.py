"""Native zero-sidecar Cloud SQL, AlloyDB, AWS RDS/Aurora/DSQL, and Azure Entra ID dialer and auth package."""

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.db.cloud._common import (
        AZURE_MSSQL_SCOPE,
        AZURE_MYSQL_SCOPE,
        AZURE_POSTGRES_SCOPE,
        AZURE_REDIS_SCOPE,
        DEFAULT_CONNECTOR_RETRY_COUNT,
        DEFAULT_CONNECTOR_RETRY_DELAY,
        DEFAULT_CONNECTOR_RETRY_MAX_DELAY,
        DatabaseTokenProvider,
        calculate_connector_backoff_seconds,
        is_transient_connector_error,
        validate_connector_retry_config,
    )
    from vertebra.db.cloud.aws import (
        AsyncAWSAuroraDSQLDialer,
        AsyncAWSRDSDialer,
        AWSAuroraDSQLIAMTokenProvider,
        AWSRDSIAMTokenProvider,
        SyncAWSAuroraDSQLDialer,
        SyncAWSRDSDialer,
        aws_rds_root_ca_pem,
    )
    from vertebra.db.cloud.azure import (
        AsyncAzureEntraDialer,
        AzureEntraTokenProvider,
        SyncAzureEntraDialer,
    )
    from vertebra.db.cloud.gcp import (
        AlloyDBAuthType,
        AlloyDBClusterURI,
        AlloyDBConfig,
        AsyncAlloyDBDialer,
        AsyncCloudSQLDialer,
        CloudSQLConfig,
        CloudSQLInstanceURI,
        EphemeralCertBundle,
        SyncAlloyDBDialer,
        SyncCloudSQLDialer,
        generate_ephemeral_keypair,
    )

__all__ = (
    "AZURE_MSSQL_SCOPE",
    "AZURE_MYSQL_SCOPE",
    "AZURE_POSTGRES_SCOPE",
    "AZURE_REDIS_SCOPE",
    "DEFAULT_CONNECTOR_RETRY_COUNT",
    "DEFAULT_CONNECTOR_RETRY_DELAY",
    "DEFAULT_CONNECTOR_RETRY_MAX_DELAY",
    "AWSAuroraDSQLIAMTokenProvider",
    "AWSRDSIAMTokenProvider",
    "AlloyDBAuthType",
    "AlloyDBClusterURI",
    "AlloyDBConfig",
    "AsyncAWSAuroraDSQLDialer",
    "AsyncAWSRDSDialer",
    "AsyncAlloyDBDialer",
    "AsyncAzureEntraDialer",
    "AsyncCloudSQLDialer",
    "AzureEntraTokenProvider",
    "CloudSQLConfig",
    "CloudSQLInstanceURI",
    "DatabaseTokenProvider",
    "EphemeralCertBundle",
    "SyncAWSAuroraDSQLDialer",
    "SyncAWSRDSDialer",
    "SyncAlloyDBDialer",
    "SyncAzureEntraDialer",
    "SyncCloudSQLDialer",
    "aws_rds_root_ca_pem",
    "calculate_connector_backoff_seconds",
    "generate_ephemeral_keypair",
    "is_transient_connector_error",
    "validate_connector_retry_config",
)

__lazy_modules__ = [
    "vertebra.db.cloud._common",
    "vertebra.db.cloud.aws",
    "vertebra.db.cloud.azure",
    "vertebra.db.cloud.gcp",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "AZURE_MSSQL_SCOPE": ("vertebra.db.cloud._common", "AZURE_MSSQL_SCOPE"),
    "AZURE_MYSQL_SCOPE": ("vertebra.db.cloud._common", "AZURE_MYSQL_SCOPE"),
    "AZURE_POSTGRES_SCOPE": ("vertebra.db.cloud._common", "AZURE_POSTGRES_SCOPE"),
    "AZURE_REDIS_SCOPE": ("vertebra.db.cloud._common", "AZURE_REDIS_SCOPE"),
    "AWSAuroraDSQLIAMTokenProvider": ("vertebra.db.cloud.aws", "AWSAuroraDSQLIAMTokenProvider"),
    "AWSRDSIAMTokenProvider": ("vertebra.db.cloud.aws", "AWSRDSIAMTokenProvider"),
    "AlloyDBAuthType": ("vertebra.db.cloud.gcp", "AlloyDBAuthType"),
    "AlloyDBClusterURI": ("vertebra.db.cloud.gcp", "AlloyDBClusterURI"),
    "AlloyDBConfig": ("vertebra.db.cloud.gcp", "AlloyDBConfig"),
    "AsyncAWSAuroraDSQLDialer": ("vertebra.db.cloud.aws", "AsyncAWSAuroraDSQLDialer"),
    "AsyncAWSRDSDialer": ("vertebra.db.cloud.aws", "AsyncAWSRDSDialer"),
    "AsyncAlloyDBDialer": ("vertebra.db.cloud.gcp", "AsyncAlloyDBDialer"),
    "AsyncAzureEntraDialer": ("vertebra.db.cloud.azure", "AsyncAzureEntraDialer"),
    "AsyncCloudSQLDialer": ("vertebra.db.cloud.gcp", "AsyncCloudSQLDialer"),
    "AzureEntraTokenProvider": ("vertebra.db.cloud.azure", "AzureEntraTokenProvider"),
    "CloudSQLConfig": ("vertebra.db.cloud.gcp", "CloudSQLConfig"),
    "CloudSQLInstanceURI": ("vertebra.db.cloud.gcp", "CloudSQLInstanceURI"),
    "DEFAULT_CONNECTOR_RETRY_COUNT": ("vertebra.db.cloud._common", "DEFAULT_CONNECTOR_RETRY_COUNT"),
    "DEFAULT_CONNECTOR_RETRY_DELAY": ("vertebra.db.cloud._common", "DEFAULT_CONNECTOR_RETRY_DELAY"),
    "DEFAULT_CONNECTOR_RETRY_MAX_DELAY": ("vertebra.db.cloud._common", "DEFAULT_CONNECTOR_RETRY_MAX_DELAY"),
    "DatabaseTokenProvider": ("vertebra.db.cloud._common", "DatabaseTokenProvider"),
    "EphemeralCertBundle": ("vertebra.db.cloud.gcp", "EphemeralCertBundle"),
    "SyncAWSAuroraDSQLDialer": ("vertebra.db.cloud.aws", "SyncAWSAuroraDSQLDialer"),
    "SyncAWSRDSDialer": ("vertebra.db.cloud.aws", "SyncAWSRDSDialer"),
    "SyncAlloyDBDialer": ("vertebra.db.cloud.gcp", "SyncAlloyDBDialer"),
    "SyncAzureEntraDialer": ("vertebra.db.cloud.azure", "SyncAzureEntraDialer"),
    "SyncCloudSQLDialer": ("vertebra.db.cloud.gcp", "SyncCloudSQLDialer"),
    "aws_rds_root_ca_pem": ("vertebra.db.cloud.aws", "aws_rds_root_ca_pem"),
    "calculate_connector_backoff_seconds": ("vertebra.db.cloud._common", "calculate_connector_backoff_seconds"),
    "generate_ephemeral_keypair": ("vertebra.db.cloud.gcp", "generate_ephemeral_keypair"),
    "is_transient_connector_error": ("vertebra.db.cloud._common", "is_transient_connector_error"),
    "validate_connector_retry_config": ("vertebra.db.cloud._common", "validate_connector_retry_config"),
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
