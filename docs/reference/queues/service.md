# Queue Configuration, Store Protocols & Service

`QueuePlugin` and `QueueService` enqueue typed tasks onto `io`, `cpu`, or `agent` lanes under retry and dead-letter policy. SQL queue backends implement the store protocols listed here.

::: vertebra.framework.queues.base.QueueConfig
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.queues.base.QueueBackendSettings
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.queues.plugin.QueuePlugin
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.db.driver.capabilities.QueueEntry
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.db.driver.capabilities.QueueExtraColumn
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.db.driver.capabilities.QueueHeartbeatResult
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.db.driver.capabilities.SyncQueueCancelRequestCapable
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.db.driver.capabilities.AsyncQueueCancelRequestCapable
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.db.driver.capabilities.SyncQueueStore
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.db.driver.capabilities.AsyncQueueStore
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.queues.base.TaskRetryPolicy
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.queues.base.TaskEnvelope
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.queues.base.DeadLetterEntry
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.queues.task.Task
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.queues.events.TaskExecutionContext
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.queues.background.BackgroundResponse
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.queues.service.QueueService
    options:
      heading_level: 3
      members:
        - register
        - enqueue
        - enqueue_sync
        - defer
        - run_next
        - get_task
        - get_result
        - list_tasks
        - get_statistics
        - cancel_task
        - retry_task
        - list_dlq
        - replay_dlq
        - purge_terminal
        - list_events
        - stream_events

::: vertebra.server.lanes.WorkerRunner
    options:
      heading_level: 3
