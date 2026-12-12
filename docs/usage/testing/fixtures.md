# Fixtures & In-Memory Backends

Load seed data from JSON and YAML fixture files, and swap production services
for in-memory backends.

## Loading JSON and YAML Fixtures

Load test seed data from `.json`, `.jsonl`, `.yaml`, or `.yml` files with
`open_fixture_sync`, `open_fixture_async`, `load_fixture`, and
`load_fixture_async`. JSON files decode via `msgspec.json`; YAML requires
`PyYAML`. Pass `type=` to decode directly into typed `msgspec.Struct` models:

```python
from pathlib import Path
import msgspec
import pytest
from vertebra.testing import (
    load_fixture,
    load_fixture_async,
    open_fixture_async,
    open_fixture_sync,
)


class AccountFixture(msgspec.Struct, frozen=True):
    email: str
    active: bool


def test_sync_fixtures(fixtures_dir: Path) -> None:
    raw = open_fixture_sync(fixtures_dir, "accounts")
    accounts = load_fixture(
        fixtures_dir,
        "accounts",
        type=list[AccountFixture],
        strict=True,
    )
    assert len(accounts) == len(raw)


@pytest.mark.anyio
async def test_async_fixtures(fixtures_dir: Path) -> None:
    raw = await open_fixture_async(fixtures_dir, "accounts")
    accounts = await load_fixture_async(
        fixtures_dir,
        "accounts",
        type=list[AccountFixture],
    )
    assert len(accounts) == len(raw)
```

## In-Memory Backends for Fast Tests

- **Dependency overrides**: Pass test doubles via `Vertebra(dependencies=...)`
  or `DIRegistry.merge({...})`.
- **Object storage**: Call `SyncObjectStore.from_memory()` or
  `AsyncObjectStore.from_memory()` for zero-disk storage tests.
- **Queues**: Configure `QueuePlugin(QueueBackendSettings(kind="memory"))` for
  in-memory background job tests.
- **SQLite**: Use `SyncSQLiteDriver(SQLiteConfig(path=":memory:"))` for
  isolated SQL schema and query tests.
