# Agent Runtime, MCP, A2A & Workflows

`vertebra.agent` provides the agent execution runtime, Decisions API classifiers, runtime hooks, Model Context Protocol (MCP) and Agent-to-Agent (A2A) services, identity verification, protocol bridges, native artifacts and chat bots, task planning trees, and graph workflows. See the [Agent Protocols Usage Guide](../../usage/agent-protocols.md) for walkthroughs.

| Page | Responsibility |
| --- | --- |
| **[Runtime, Providers & Tools](runtime.md)** | Mount MCP, A2A, chat, and bot routes on `Vertebra`, run bounded LLM tool-calling loops with `RuntimeHook` pipelines, select and fail over model providers, authorize tools with `ClassifierToolGate`, manage artifacts and environments, and gate destructive tools behind single-use approval. |
| **[Model Context Protocol](../mcp.md)** | Negotiate stateless and session MCP protocol versions, stream SSE notifications, serve `SKILL.md` and UI resources, verify IAP JWTs, and track async tool tasks. |
| **[A2A Protocol & Bridges](a2a.md)** | Serve JWS-signed `/.well-known/agent-card.json` descriptors, sanitize external file URIs, stream A2A and Interactions API task updates, deliver push notifications, and bridge MCP tools, agents, and workflows. |
| **[Workflows, Checkpoints & Sessions](workflows.md)** | Break goals into dependency trees, run event-driven `Workflow` graphs with HITL interrupts and durable checkpoints, and store multi-turn conversation state. |
