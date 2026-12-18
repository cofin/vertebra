# Workflows, Checkpoints & Sessions

`PlanTree` and `WorkflowPlanner` break a goal into dependent steps. `WorkflowEngine` drives edges-first `Workflow` graphs with routed edges, retries, and `RequestInput` pauses, saving progress to a `WorkflowCheckpointStore`. Session stores hold multi-turn conversation history for `AgentChatController`. See [A2A, WebMCP & Workflows](../../usage/a2a-and-workflows.md) for walkthroughs.

## Planning

::: vertebra.agent.planning.WorkflowPlanner
    options:
      heading_level: 3

::: vertebra.agent.planning.PlanTree
    options:
      heading_level: 4
      members:
        - add_node
        - add_step
        - ready_nodes
        - to_workflow

## Workflow Execution

::: vertebra.agent.workflow.Workflow
    options:
      heading_level: 4
      members:
        - outgoing_edges
        - incoming_edges

::: vertebra.agent.workflow.Edge
    options:
      heading_level: 4
      members: false
      show_bases: false

::: vertebra.agent.workflow.ClassifierNode
    options:
      heading_level: 4
      members:
        - run
      show_bases: false

::: vertebra.agent.workflow.JoinNode
    options:
      heading_level: 4
      members:
        - run
      show_bases: false

::: vertebra.agent.workflow.ToolNode
    options:
      heading_level: 4
      members:
        - run
      show_bases: false

::: vertebra.agent.workflow.RetryConfig
    options:
      heading_level: 4
      members: false
      show_bases: false

::: vertebra.agent.workflow.RequestInput
    options:
      heading_level: 4
      members: false
      show_bases: false

::: vertebra.agent.workflow.WorkflowEngine
    options:
      heading_level: 3
      members: false
      show_bases: false
      show_source: false

## Checkpoint & Confirmation Stores

::: vertebra.agent.workflow_store.CacheWorkflowCheckpointStore
    options:
      heading_level: 4
      members: false
      show_bases: false

::: vertebra.agent.workflow_store.SQLiteWorkflowCheckpointStore
    options:
      heading_level: 4

::: vertebra.agent.workflow_store.WorkflowCheckpointStore
    options:
      heading_level: 4
      show_bases: false

::: vertebra.agent.workflow_store.StoredCheckpoint
    options:
      heading_level: 4
      show_bases: false

::: vertebra.agent.confirmation.CacheConfirmationStore
    options:
      heading_level: 4
      members: false
      show_bases: false

## Session Stores

::: vertebra.agent.sessions.BufferedSessionStore
    options:
      heading_level: 3
      members:
        - load
        - save
        - flush
        - rewind

::: vertebra.agent.sessions.MemorySessionStore
    options:
      heading_level: 4
      members:
        - load
        - save
        - delete

::: vertebra.agent.sessions.SQLSpecSessionStore
    options:
      heading_level: 4
      members:
        - load
        - save
        - delete

::: vertebra.agent.sessions.AlchemySessionStore
    options:
      heading_level: 4
      members:
        - load
        - save
        - delete

::: vertebra.agent.sessions.ObjectStoreSessionStore
    options:
      heading_level: 4
      members:
        - load
        - save
        - delete
