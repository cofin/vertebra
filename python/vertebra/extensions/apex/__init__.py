"""Oracle APEX, ORDS, and 26ai JSON Relational Duality View integration."""

from vertebra.extensions.apex.bridge import (
    ApexFederatedQuery,
    ApexFederatedSource,
    ApexIslandRegistry,
    ApexIslandSpec,
    ApexOfflineMutation,
    ApexOfflineSyncEngine,
    ApexOfflineSyncResult,
)
from vertebra.extensions.apex.gateway import (
    ApexAccessPolicy,
    ApexGateway,
    ApexPageToolSpec,
    ApexPolicyDecision,
    ApexPolicyEvaluator,
    AsyncConfirmationGate,
    ORDSRestTransport,
    SyncConfirmationGate,
)
from vertebra.extensions.apex.openapi import (
    ApexOpenAPIGenerator,
    DualityViewMCPHandler,
    DualityViewSpec,
    ORDSEndpointSpec,
    ORDSMCPSynthesizer,
    ORDSTransportProtocol,
)
from vertebra.extensions.apex.session import (
    ApexHandoffClaims,
    ApexSessionAuth,
    ApexSessionContext,
    OracleConnectionLike,
    OraclePoolLike,
    OracleSessionManager,
)

__all__ = (
    "ApexAccessPolicy",
    "ApexFederatedQuery",
    "ApexFederatedSource",
    "ApexGateway",
    "ApexHandoffClaims",
    "ApexIslandRegistry",
    "ApexIslandSpec",
    "ApexOfflineMutation",
    "ApexOfflineSyncEngine",
    "ApexOfflineSyncResult",
    "ApexOpenAPIGenerator",
    "ApexPageToolSpec",
    "ApexPolicyDecision",
    "ApexPolicyEvaluator",
    "ApexSessionAuth",
    "ApexSessionContext",
    "AsyncConfirmationGate",
    "DualityViewMCPHandler",
    "DualityViewSpec",
    "ORDSEndpointSpec",
    "ORDSMCPSynthesizer",
    "ORDSRestTransport",
    "ORDSTransportProtocol",
    "OracleConnectionLike",
    "OraclePoolLike",
    "OracleSessionManager",
    "SyncConfirmationGate",
)
