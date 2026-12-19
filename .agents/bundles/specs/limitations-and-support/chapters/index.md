# Limitations and support

[Root specification](../spec.md) · Each chapter starts after the preceding chapter passes its checks and review. Planning describes the design. State tracks implementation.

| Chapter | Title | Depends on | Planning | State |
| --- | --- | --- | --- | --- |
| ch01-doc-sync | Correct public guides and limitation records | None | complete | planned |
| ch02-drivers-and-runtime | Preserve driver data and isolate workspace TLS | ch01-doc-sync | complete | planned |
| ch03-shm-broker | Upgrade the shared-memory broker and engine capsules | ch02-drivers-and-runtime | complete | planned |
| ch04-agent-and-apex | Validate provider streams, workflows, A2UI, and APEX | ch03-shm-broker | complete | planned |
| ch05-codegen-and-grpc | Align generated schemas and support gRPC-Web | ch04-agent-and-apex | complete | planned |
| ch06-ts-sdk-core | Make client requests and realtime protocols safe to resume | ch05-codegen-and-grpc | complete | planned |
| ch07-ts-framework-adapters | Isolate framework caches and verify the release | ch06-ts-sdk-core | complete | planned |

Chapter paths follow `<chapter>/spec.md`. Each chapter owns its worksheets under `<chapter>/tasks/`.
