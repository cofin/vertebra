# Background Task Queues & Cron Scheduler

`vertebra.framework.queues` provides sync and async task queues, retry and dead-letter policies, distributed cron leases, multi-lane worker execution, and pluggable backends for Memory, SQLite, PostgreSQL, Oracle, Redis, Valkey, and Spanner.

| Component | Purpose |
| --- | --- |
| **Queue Core & Runner** | Enqueue typed tasks onto `io`, `cpu`, or `agent` lanes with scoped DI, heartbeats, exponential backoff, and dead-letter retention. |
| **Queue Store Protocols** | Runtime-checkable persistence contracts implemented by the PostgreSQL, Oracle, and Spanner queue stores. |
| **Cron Scheduler** | Run recurring cron schedules with slot-keyed distributed leader leases. |
| **Storage Backends** | Store and claim task envelopes using `SKIP LOCKED` SQL tables, hash-sharded Spanner transactions, or Redis and Valkey Streams consumer groups. |

## Queue Configuration, Store Protocols & Service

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

## Cron Scheduling

::: vertebra.framework.queues.base.CronSchedule
    options:
      heading_level: 4
      members: false

::: vertebra.framework.queues.scheduler.CronScheduler
    options:
      heading_level: 3

## Queue Backends

::: vertebra.framework.queues.memory.MemoryQueueBackend
    options:
      heading_level: 3
      members:
        - enqueue
        - dequeue
        - ack
        - nack

::: vertebra.framework.queues.sqlite.SQLiteQueueBackend
    options:
      heading_level: 3
      members:
        - enqueue
        - dequeue
        - ack
        - nack

::: vertebra.framework.queues.postgres.PostgreSQLQueueBackend
    options:
      heading_level: 3
      members:
        - enqueue
        - dequeue
        - ack
        - nack

::: vertebra.framework.queues.redis.RedisQueueBackend
    options:
      heading_level: 3
      members:
        - enqueue
        - dequeue
        - ack
        - nack

::: vertebra.framework.queues.valkey.ValkeyQueueBackend
    options:
      heading_level: 3
      members:
        - enqueue
        - dequeue
        - ack
        - nack

::: vertebra.framework.queues.oracle.OracleQueueBackend
    options:
      heading_level: 3
      members:
        - enqueue
        - dequeue
        - ack
        - nack

::: vertebra.framework.queues.spanner.SpannerQueueBackend
    options:
      heading_level: 3
      members:
        - enqueue
        - dequeue
        - ack
        - nack
