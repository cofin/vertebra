# Oracle ORDS, 26ai Duality Views & APEX

`vertebra.extensions.ords` integrates Oracle REST Data Services (ORDS), Oracle 26ai JSON Relational Duality Views, scoped Oracle/VPD sessions (`OracleSessionManager`, `ORDSSessionAuth`), server-side ORDS QBE/pagination/Arrow IPC endpoints (`ORDSCollectionHandler`, `build_ords_router`), outbound ORDS clients (`ORDSOpenAPIGenerator`, `ORDSMCPSynthesizer`, `DualityViewMCPHandler`), and opt-in Oracle APEX helpers under `vertebra.extensions.ords.apex` (`ApexSessionManager`, `ApexIslandRegistry`, `ApexOfflineSyncEngine`, `ApexGateway`).

::: vertebra.extensions.ords.session.OracleSessionManager
    options:
      heading_level: 3

::: vertebra.extensions.ords.session.ORDSSessionAuth
    options:
      heading_level: 3

::: vertebra.extensions.ords.server.ORDSCollectionHandler
    options:
      heading_level: 3

::: vertebra.extensions.ords.duality.DualityViewMCPHandler
    options:
      heading_level: 3

::: vertebra.extensions.ords.client.ORDSOpenAPIGenerator
    options:
      heading_level: 3

::: vertebra.extensions.ords.apex.bridge.ApexIslandRegistry
    options:
      heading_level: 3

::: vertebra.extensions.ords.apex.gateway.ApexGateway
    options:
      heading_level: 3
