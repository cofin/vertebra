# Background Task Queues & Cron Scheduler

`vertebra.framework.queues` provides sync and async task queues, retry and dead-letter policies, distributed cron leases, multi-lane worker execution, and pluggable backends for Memory, SQLite, PostgreSQL, Oracle, Redis, Valkey, and Spanner. See [Queues, LiveState, Email & Telemetry](../../usage/queues-and-realtime.md) for usage examples.

| Page | Responsibility |
| --- | --- |
| **[Queue Configuration, Store Protocols & Service](service.md)** | Configure queues, enqueue typed tasks onto `io`, `cpu`, or `agent` lanes with scoped DI, set retry and dead-letter policy, and implement the runtime-checkable queue store protocols. |
| **[Cron Scheduling & Queue Backends](backends.md)** | Run cron schedules with distributed leader leases, and store and claim task envelopes using `SKIP LOCKED` SQL tables, hash-sharded Spanner transactions, or Redis and Valkey Streams consumer groups. |
