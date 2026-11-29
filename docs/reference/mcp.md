# Model Context Protocol API Reference

Vertebra serves MCP 2026-07-28 and the 2025 session revisions through its native runtime. The [Agent Protocols Usage Guide](../usage/agent-protocols.md) covers transports, authorization, and extensions.

## Service and Transport

::: vertebra.agent.mcp.service.MCPCore
    options:
      heading_level: 4
      members: false

::: vertebra.agent.mcp.models.MCPConfig
    options:
      heading_level: 4
      members: false

::: vertebra.agent.mcp.client.MCPStreamableHttpClient
    options:
      heading_level: 4
      members: false

::: vertebra.agent.mcp.routes.MCPBindingsConfig
    options:
      heading_level: 4
      members: false

::: vertebra.agent.mcp.mrtr.MRTRManager
    options:
      heading_level: 4
      members: false

::: vertebra.agent.core.identity.IapIdentitySource
    options:
      heading_level: 4
      members: false

## Tool Registry and Extensions

::: vertebra.agent.mcp.registry.ToolRegistry
    options:
      heading_level: 3
      members:
        - register_tool
        - register_provider
        - list_tools
        - list_specs
        - register_controller

::: vertebra.agent.mcp.skills.MCPSkillsConfig
    options:
      heading_level: 4
      members: false

::: vertebra.agent.mcp.tasks.MCPTaskConfig
    options:
      heading_level: 4
      members: false

## Authorization

`MCPAuthPolicy` keeps a verified access token for `verification_cache_seconds` (default 30, range 0 to 300) or until the token expires, whichever comes first. A token revoked at the issuer is accepted for at most that long. Call `invalidate_verification(token)` to drop one token, `invalidate_verification()` to drop all, or set `verification_cache_seconds=0` to verify every request. `MCPTokenProvider` returns its cached access token while the enterprise identity assertion text is unchanged and calls `verify_identity` only when it obtains a new token.

::: vertebra.agent.mcp.auth.MCPAuthPolicy
    options:
      heading_level: 4
      members:
        - invalidate_verification

::: vertebra.agent.mcp.auth.MCPTokenProvider
    options:
      heading_level: 4
      members:
        - invalidate
