# Workflows, Checkpoints & Sessions

`PlanTree` and `WorkflowPlanner` break a goal into dependent steps. `WorkflowEngine` runs a `Workflow` in parallel
topological waves and saves progress to a `WorkflowCheckpointStore`. Session stores hold multi-turn conversation
history for `AgentChatController`. See [A2A, WebMCP & Workflows](../../usage/a2a-and-workflows.md) for walkthroughs.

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
        - add
        - add_step
        - topological_waves

::: vertebra.agent.workflow.WorkflowEngine
    options:
      heading_level: 3
      members: false
      show_bases: false
      show_source: false

## Checkpoint Stores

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

## Session Stores

::: vertebra.agent.sessions.MemorySessionStore
    options:
      heading_level: 3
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
