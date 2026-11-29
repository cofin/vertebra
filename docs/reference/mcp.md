# Model Context Protocol API Reference

Vertebra serves MCP 2026-07-28 and legacy clients through its native runtime. The [Agent Protocols Usage Guide](../usage/agent-protocols.md) covers transports, authorization, and extensions.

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
