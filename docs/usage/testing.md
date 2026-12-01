# Testing

Test Vertebra applications in `pytest` without opening network sockets. Use in-process route lookup, dependency overrides, in-memory object stores, `:memory:` SQLite databases, and the in-memory queue backend.

## Testing Routes, Controllers & Dependencies

Verify route registration, path parameter extraction, and dependency overrides directly in memory:

```python
from vertebra import (
    Controller,
    NamedDependency,
    Provider,
    Vertebra,
    extract_path_params,
    get,
    handler_id,
)


class OrderRepo:
    def fetch_status(self, order_id: int) -> str:
        return "paid"


class OrderController(Controller):
    path = "/orders"
    dependencies = {"repo": Provider(OrderRepo, scope="app")}

    @get("/{order_id:int}")
    def get_order(
        self, order_id: int, repo: NamedDependency[OrderRepo]
    ) -> dict[str, int | str]:
        return {"order_id": order_id, "status": repo.fetch_status(order_id)}


def test_controller_and_params() -> None:
    app = Vertebra(route_handlers=[OrderController])

    params = extract_path_params("/orders/{order_id:int}", "/orders/7")
    assert params == {"order_id": 7}

    hid = handler_id("GET", "/orders/{order_id:int}")
    info = app.handler_index[hid]
    assert info.path == "/orders/{order_id:int}"
```

## Testing Async Queues & Storage

Use `pytest` and `anyio` to test async handlers, `QueuePlugin`, and `StoragePlugin` with in-memory backends:

```python
import pytest
from vertebra import TypeDependency, Vertebra, post
from vertebra.framework.queues import (
    QueueBackendSettings,
    QueuePlugin,
    QueueService,
    task,
)
from vertebra.framework.storage import StoragePlugin
from vertebra.storage import AsyncObjectStore, MemoryConfig


@task(name="jobs.process")
async def process_item(item_id: int) -> int:
    return item_id


@pytest.mark.anyio
async def test_memory_queue_and_storage() -> None:
    app = Vertebra(
        plugins=[
            StoragePlugin({"uploads": MemoryConfig(namespace="test-uploads")}),
            QueuePlugin(
                QueueBackendSettings(kind="memory"),
                tasks=[process_item],
            ),
        ],
    )

    @post("/items/{item_id:int}")
    async def upload_item(
        item_id: int,
        store: TypeDependency[AsyncObjectStore],
        queue: TypeDependency[QueueService],
    ) -> str:
        await store.put(f"items/{item_id}.json", b'{"ok": true}')
        env = await queue.enqueue("jobs.process", item_id=item_id)
        return env.task_name

    assert app.app_di_context is not None
    store = app.app_di_context.solve_sync(AsyncObjectStore)
    queue = app.app_di_context.solve_sync(QueueService)
    try:
        await store.put("items/7.json", b'{"item_id": 7}')
        assert await store.get("items/7.json") == b'{"item_id": 7}'
        env = await queue.enqueue("jobs.process", item_id=7)
        assert env.task_name == "jobs.process"
    finally:
        await app.shutdown()
```

## In-Memory Backends for Fast Tests

- **Dependency overrides**: Pass test doubles via `Vertebra(dependencies=...)` or `DIRegistry.merge({...})`.
- **Object storage**: Call `SyncObjectStore.from_memory()` or `AsyncObjectStore.from_memory()` for zero-disk storage tests.
- **SQLite**: Use `SyncSQLiteDriver(SQLiteConfig(path=":memory:"))` for isolated SQL schema and query tests.
