"""Opt-in Oracle APEX session scoping, reactive islands, offline sync, and agent gateway."""

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.extensions.ords.apex.bridge import (
        ApexFederatedQuery,
        ApexFederatedSource,
        ApexIslandRegistry,
        ApexIslandSpec,
        ApexOfflineMutation,
        ApexOfflineSyncEngine,
        ApexOfflineSyncResult,
        ApexOfflineSyncStore,
        CacheApexOfflineSyncStore,
        MemoryApexOfflineSyncStore,
        SQLSpecApexOfflineSyncStore,
    )
    from vertebra.extensions.ords.apex.gateway import (
        ApexAccessPolicy,
        ApexGateway,
        ApexPageToolSpec,
        ApexPolicyDecision,
        ApexPolicyEvaluator,
        AsyncConfirmationGate,
        ORDSRestMethod,
        ORDSRestTransport,
        SyncConfirmationGate,
    )
    from vertebra.extensions.ords.apex.session import (
        ApexHandoffClaims,
        ApexSessionAuth,
        ApexSessionContext,
        ApexSessionManager,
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
    "ApexOfflineSyncStore",
    "ApexPageToolSpec",
    "ApexPolicyDecision",
    "ApexPolicyEvaluator",
    "ApexSessionAuth",
    "ApexSessionContext",
    "ApexSessionManager",
    "AsyncConfirmationGate",
    "CacheApexOfflineSyncStore",
    "MemoryApexOfflineSyncStore",
    "ORDSRestMethod",
    "ORDSRestTransport",
    "SQLSpecApexOfflineSyncStore",
    "SyncConfirmationGate",
)

__lazy_modules__ = [
    "vertebra.extensions.ords.apex.bridge",
    "vertebra.extensions.ords.apex.gateway",
    "vertebra.extensions.ords.apex.session",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "ApexAccessPolicy": ("vertebra.extensions.ords.apex.gateway", "ApexAccessPolicy"),
    "ApexFederatedQuery": ("vertebra.extensions.ords.apex.bridge", "ApexFederatedQuery"),
    "ApexFederatedSource": ("vertebra.extensions.ords.apex.bridge", "ApexFederatedSource"),
    "ApexGateway": ("vertebra.extensions.ords.apex.gateway", "ApexGateway"),
    "ApexHandoffClaims": ("vertebra.extensions.ords.apex.session", "ApexHandoffClaims"),
    "ApexIslandRegistry": ("vertebra.extensions.ords.apex.bridge", "ApexIslandRegistry"),
    "ApexIslandSpec": ("vertebra.extensions.ords.apex.bridge", "ApexIslandSpec"),
    "ApexOfflineMutation": ("vertebra.extensions.ords.apex.bridge", "ApexOfflineMutation"),
    "ApexOfflineSyncEngine": ("vertebra.extensions.ords.apex.bridge", "ApexOfflineSyncEngine"),
    "ApexOfflineSyncResult": ("vertebra.extensions.ords.apex.bridge", "ApexOfflineSyncResult"),
    "ApexOfflineSyncStore": ("vertebra.extensions.ords.apex.bridge", "ApexOfflineSyncStore"),
    "ApexPageToolSpec": ("vertebra.extensions.ords.apex.gateway", "ApexPageToolSpec"),
    "ApexPolicyDecision": ("vertebra.extensions.ords.apex.gateway", "ApexPolicyDecision"),
    "ApexPolicyEvaluator": ("vertebra.extensions.ords.apex.gateway", "ApexPolicyEvaluator"),
    "ApexSessionAuth": ("vertebra.extensions.ords.apex.session", "ApexSessionAuth"),
    "ApexSessionContext": ("vertebra.extensions.ords.apex.session", "ApexSessionContext"),
    "ApexSessionManager": ("vertebra.extensions.ords.apex.session", "ApexSessionManager"),
    "AsyncConfirmationGate": ("vertebra.extensions.ords.apex.gateway", "AsyncConfirmationGate"),
    "CacheApexOfflineSyncStore": ("vertebra.extensions.ords.apex.bridge", "CacheApexOfflineSyncStore"),
    "MemoryApexOfflineSyncStore": ("vertebra.extensions.ords.apex.bridge", "MemoryApexOfflineSyncStore"),
    "ORDSRestMethod": ("vertebra.extensions.ords.apex.gateway", "ORDSRestMethod"),
    "ORDSRestTransport": ("vertebra.extensions.ords.apex.gateway", "ORDSRestTransport"),
    "SQLSpecApexOfflineSyncStore": ("vertebra.extensions.ords.apex.bridge", "SQLSpecApexOfflineSyncStore"),
    "SyncConfirmationGate": ("vertebra.extensions.ords.apex.gateway", "SyncConfirmationGate"),
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
