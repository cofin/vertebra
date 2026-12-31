# Agent Runtime, Providers & Tools

`AgentPlugin` mounts MCP, A2A, and SSE chat routes onto `Vertebra`. `AgentRuntime` coordinates multi-turn LLM generation, approval checks, and tool invocation. `AgentChatController` loads and saves the session history for each turn, so `AgentRuntime` takes no session store. See the [Agent Protocols Usage Guide](../../usage/agent-protocols.md) for walkthroughs.

## Agent Plugin & Harness Runtime

::: vertebra.agent.plugin.AgentPluginConfig
    options:
      heading_level: 4
      members: false

::: vertebra.agent.plugin.AgentPlugin
    options:
      heading_level: 3

::: vertebra.agent.runtime.AgentRuntime
    options:
      heading_level: 3

::: vertebra.agent.confirmation.AsyncConfirmationGate
    options:
      heading_level: 4
      members:
        - request_confirmation
        - approve
        - reject
        - consume_call_approvals

::: vertebra.agent.confirmation.SyncConfirmationGate
    options:
      heading_level: 4
      members: false
      show_bases: false

::: vertebra.agent.core.schema.Tool
    options:
      heading_level: 4
      members:
        - invoke

## Model Providers

The runtime accepts any `ModelProvider` and selects a provider per agent when configured with `model_providers`. The
built-in adapters keep streaming and replay state scoped to the configured provider, model, and endpoint. Use
`replay_scope` to distinguish separate accounts or deployments that share an endpoint.

::: vertebra.agent.runtime.ModelProvider
    options:
      heading_level: 4

A provider that also implements `BatchedModelProvider` hands the runtime every delta ready at one wake. The runtime
drives `stream_chat_batches` in place of `stream_chat` for such a provider.

::: vertebra.agent.runtime.BatchedModelProvider
    options:
      heading_level: 4
      show_bases: false

::: vertebra.agent.providers.fallback.FallbackModelProvider
    options:
      heading_level: 4
      members: false
      show_bases: false

See the [provider table](../../usage/a2a-and-workflows.md#other-model-providers) for the available classes and optional extras.

## Runtime Hooks & Classifiers

::: vertebra.agent.hooks.RuntimeHook
    options:
      heading_level: 4
      show_bases: false

::: vertebra.agent.hooks.BaseRuntimeHook
    options:
      heading_level: 4
      members: false
      show_bases: false

::: vertebra.agent.classifiers.types.Classifier
    options:
      heading_level: 4
      show_bases: false

::: vertebra.agent.classifiers.gate.ClassifierToolGate
    options:
      heading_level: 4
      members:
        - evaluate
      show_bases: false

## Artifacts, Environments & Native Bots

::: vertebra.agent.artifacts.AgentArtifactService
    options:
      heading_level: 4
      members: false
      show_bases: false

::: vertebra.agent.environments.LocalEnvironment
    options:
      heading_level: 4
      members: false
      show_bases: false

::: vertebra.agent.bots.router.BotRouter
    options:
      heading_level: 4
      members: false
      show_bases: false

::: vertebra.agent.bots.slack.SlackBotAdapter
    options:
      heading_level: 4
      members: false
      show_bases: false

::: vertebra.agent.bots.discord.DiscordBotAdapter
    options:
      heading_level: 4
      members: false
      show_bases: false

::: vertebra.agent.bots.gchat.GoogleChatBotAdapter
    options:
      heading_level: 4
      members: false
      show_bases: false

## Provider Tools

`build_tools` adapts a `vertebra.typing.ToolProvider` into validated `Tool` objects. Adapters own their operations and policies, and constructing tools opens no database connection. Operations use named parameters; positional-only and variadic signatures are rejected.

```python
from vertebra.agent.confirmation import AsyncConfirmationGate
from vertebra.agent.tools import build_tools
from vertebra.db.adapters.bigquery import BigQueryConfig, BigQueryToolProvider

gate = AsyncConfirmationGate()
tools = build_tools(
    BigQueryToolProvider(
        config=BigQueryConfig(project_id="my-project"),
        maximum_bytes_billed=1_000_000,
    ),
    confirmation_gate=gate,
)
rows = await tools["bigquery_query"].invoke(
    {"sql": "SELECT @id AS id", "params": {"id": 1}}
)
```

Spanner's adapter exports `SpannerToolProvider` with optional read-only snapshot staleness. Each provider accepts a driver, config, or registry alias resolved at invocation. Mutations and ambiguous SQL, including `WITH`, require approval; retry with the approved `confirmation_token` input. Approval tickets bind to the operation, validated arguments (including defaults), and caller identity. BigQuery enforces the lowest of the provider, per-call, and configured billing caps even when the dry-run guard is disabled.

::: vertebra.agent.tools.build_tools
    options:
      heading_level: 4
