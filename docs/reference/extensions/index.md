# Framework & Data Extensions

`vertebra.extensions` connects Vertebra's HTTP and IPC runtime to Litestar, SQLSpec, SQLAlchemy, Advanced Alchemy, Django, Oracle ORDS/APEX, gRPC services, and shared-memory database session brokers. Optional plugins under `vertebra.extensions.litestar.*` cover queues, security, autowire, email, MCP, and Vite. See [Framework Extensions](../../usage/extensions.md) for integration guides.

| Page | Responsibility |
| --- | --- |
| **[Litestar Integration](litestar.md)** | Mount Litestar apps on Vertebra, replace `litestar run`, and compile static routes into the native router. |
| **[SQLSpec Integration](sqlspec.md)** | Register SQLSpec adapter configs backed by Vertebra drivers, proxy configs, session providers, and object-store Arrow streaming. |
| **[SQLAlchemy, Advanced Alchemy & Django](sqlalchemy.md)** | Share broker-backed connection pools with SQLAlchemy, store Advanced Alchemy file attachments, and cache through Alchemy regions or Django. |
| **[Oracle ORDS, Duality Views & APEX](ords.md)** | Scope Oracle/VPD sessions, serve ORDS QBE and Arrow IPC collections, access 26ai Duality Views, and bridge APEX islands. |
| **[gRPC Services & Shared-Memory Broker](grpc.md)** | Dispatch HTTP/2 gRPC methods and share connection pools and statement caches across workers over shared memory. |
