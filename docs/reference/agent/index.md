# Agent Runtime, MCP, A2A & Workflows

`vertebra.agent` provides the agent execution runtime, Model Context Protocol (MCP) and Agent-to-Agent (A2A) services, identity verification, protocol bridges, task planning trees, and DAG workflows. See the [Agent Protocols Usage Guide](../../usage/agent-protocols.md) for walkthroughs.

| Page | Responsibility |
| --- | --- |
| **[Runtime, Providers & Tools](runtime.md)** | Mount MCP, A2A, and chat routes on `Vertebra`, run bounded LLM tool-calling loops, select model providers, adapt tool providers, and gate destructive tools behind single-use human approval. |
| **[Model Context Protocol](../mcp.md)** | Negotiate stateless and session MCP protocol versions, stream SSE notifications, serve `SKILL.md` and UI resources, verify IAP JWTs, and track async tool tasks. |
| **[A2A Protocol & Bridges](a2a.md)** | Serve JWS-signed `/.well-known/agent-card.json` descriptors, stream A2A task updates, deliver push notifications, and bridge MCP tools with A2A agents. |
| **[Workflows, Checkpoints & Sessions](workflows.md)** | Break goals into dependency trees, run parallel DAG waves with checkpointing, and store multi-turn conversation state. |
