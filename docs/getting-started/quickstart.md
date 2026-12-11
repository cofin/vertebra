# Quickstart

Define typed HTTP routes, assemble an application, and run it locally.

## Create an application

Save this example as `app.py`.

```python
import msgspec

from vertebra import Vertebra, get, post
from vertebra.framework.openapi import OpenAPIConfig, OpenAPIPlugin


class CreateItemRequest(msgspec.Struct):
    name: str
    quantity: int = 1


class ItemResponse(msgspec.Struct):
    id: int
    name: str
    quantity: int


@get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@post("/items", status_code=201)
async def create_item(body: CreateItemRequest) -> ItemResponse:
    return ItemResponse(id=1, name=body.name, quantity=body.quantity)


app = Vertebra(
    route_handlers=[health, create_item],
    plugins=[
        OpenAPIPlugin(OpenAPIConfig(title="Items API", version="1.0.0")),
    ],
)
```

`get` and `post` declare handlers. `Vertebra` registers them alongside `OpenAPIPlugin`
to serve `/openapi.json` and interactive `/docs`. The `msgspec.Struct` types describe
the JSON request and response.

## Run the server

```bash
vtb run app:app --host 127.0.0.1 --port 8000
```

For local changes, use `vtb dev app:app --port 8000` to reload on edits.

## Make a request

```bash
curl -i http://127.0.0.1:8000/health
curl -i http://127.0.0.1:8000/items \
  -H 'Content-Type: application/json' \
  -d '{"name":"Notebook","quantity":2}'
```

The health check returns HTTP 200 with `{"status":"ok"}`. Creating the item returns
HTTP 201 with `{"id":1,"name":"Notebook","quantity":2}`. Open
`http://127.0.0.1:8000/docs` to view the generated API documentation.

## Next steps

- Group handlers and configure guards in [Routing & Handlers](../usage/routing-and-handlers.md).
- Set up worker modes and environment variables in [Configuration](configuration.md).
- Exercise application routes from pytest in [Testing](../usage/testing/index.md).
