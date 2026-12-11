# Cron Scheduling & Queue Backends

`CronScheduler` runs recurring schedules under slot-keyed leader leases. The backends store and claim task envelopes in memory, SQL tables, Spanner, or Redis and Valkey Streams.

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
