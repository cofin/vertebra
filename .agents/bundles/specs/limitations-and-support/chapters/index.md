# Limitations and support

[Root specification](../spec.md) · Chapters `ch01` through `ch07` own disjoint subsystems and run concurrently across parallel APFS CoW worktree lanes. `ch08` consumes `ch07` realtime borrow contracts for stream bindings, and `ch09` reconciles all limitation records once before the unified release gate.

| Chapter | Title | Depends on | Planning | State |
| --- | --- | --- | --- | --- |
| ch01-public-guides | Correct durable public guides and client skill | None | complete | completed |
| ch02-drivers-and-runtime | Preserve driver data, Cargo hygiene, and workspace TLS | None | complete | planned |
| ch03-shm-broker | Upgrade the shared-memory broker and engine capsules | None | complete | completed |
| ch04-agent-and-apex | Validate provider streams, workflows, A2UI, and APEX | None | complete | completed |
| ch05-codegen | Align generated schemas, Django collection, and procedure contracts | None | complete | completed |
| ch06-grpc-transport | Serve native gRPC and gRPC-Web through one registry | None | complete | planned |
| ch07-ts-sdk-core | Make client requests and realtime protocols safe to resume | None | complete | completed |
| ch08-ts-framework-adapters | Isolate framework query caches and realtime bindings | ch07-ts-sdk-core | complete | completed |
| ch09-limitation-records-and-release | Reconcile limitation records and verify release readiness | ch01-public-guides, ch02-drivers-and-runtime, ch03-shm-broker, ch04-agent-and-apex, ch05-codegen, ch06-grpc-transport, ch07-ts-sdk-core, ch08-ts-framework-adapters | complete | planned |

Chapter paths follow `<chapter>/spec.md`. Each chapter owns its worksheets under `<chapter>/tasks/`.
