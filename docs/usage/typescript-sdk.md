# TypeScript SDK & Framework Adapters

Vertebra packages `@vertebra/client` inside `vertebra-server`. The SDK works with Vite, Webpack, and Bun.

## Built-In Browser Distribution

Apps using `vertebra.framework.frontend.dev.DevMiddleware` can import the bundled SDK from `/__vertebra/client/*` directly in HTML:

```html
<script type="module">
  import { HttpClient } from "/__vertebra/client/index.js";
  const client = new HttpClient({ baseURL: "/" });
</script>
```

Run `vtb js install` to link packaged TypeScript declarations into `.vertebra/client` and generate an import map for editor autocomplete and type checking.
The types command reads the app from `[tool.vertebra]` in `pyproject.toml`.

```bash
vtb js install
vtb js generate-types --output frontend/src/generated
```

## External Bundlers & Vite

For existing Node.js or Vite build pipelines, the package exports standard package.json subpaths:

```typescript
import { HttpClient } from "@vertebra/client";
import { initHtmx } from "@vertebra/client/htmx";

const client = new HttpClient({ baseURL: "http://localhost:8000" });

initHtmx({ headers: { "X-App-Client": "vertebra" } });
```

## Live State

`LiveStateClient` stores reactive state and ships a zero-dependency MessagePack
codec (`defaultLiveStateCodec`) built in. Match the Python `LiveState` class
`state_name` (and optional `stateKey`) when constructing the client so both
sides derive the same state ID. When supplying a custom codec, preserve
`stateId` and `timestampNs` as `bigint` values.

```typescript
import { LiveStateClient, type StateDeltaMessage } from "@vertebra/client/live";

export function bindCounter(
  output: HTMLOutputElement,
  subscribeToDeltas: (
    receive: (delta: StateDeltaMessage) => void,
  ) => () => void,
): () => void {
  const live = new LiveStateClient("CounterLive", { count: 0 });
  const render = ({ count }: { count: number }) => {
    output.value = String(count);
  };

  render(live.getSnapshot());
  const unsubscribe = live.subscribe(render);
  const disconnect = subscribeToDeltas((delta) => {
    live.applyServerDelta(delta);
  });

  return () => {
    disconnect();
    unsubscribe();
  };
}
```

Pass the transport's decoded-message subscription as `subscribeToDeltas` and
call the returned function when the UI unmounts. The optional `onSend` callback
receives locally produced deltas. Set the `connected` option for the initial
connection state and call `setConnected()` when it changes.

## WebAssembly

The [browser example](../examples/index.md#webassembly-in-the-browser) serves
`/add.wasm` and computes the sum using an exported function in the page. In an app
bundled with the TypeScript SDK, load the same module with `WASMClient`.

```typescript
import { WASMClient } from "@vertebra/client/wasm";

const response = await fetch("/add.wasm");
if (!response.ok) {
  throw new Error(`WebAssembly request failed: ${response.status}`);
}

const bytes = new Uint8Array(await response.arrayBuffer());
const { instance } = await new WASMClient().instantiateBytes(bytes);
const add = instance.exports.add;
if (typeof add === "function") {
  console.log(add(19, 23));
}
```

## CSRF Protection

Import `@vertebra/client/csrf` (also re-exported from `@vertebra/client`) for
origin-checked CSRF header injection matching `CsrfConfig` defaults
(`vtb_csrf` cookie, `x-csrf-token` header). `@vertebra/client/htmx` injects the
token automatically on non-safe requests, and `vtb js generate-types` emits
matching CSRF constants in `routes.ts` alongside typed WebSocket/SSE helpers in
`channels.ts`:

```typescript
import {
  createCsrfFetch,
  csrfFetch,
  getCsrfToken,
  isTrustedOrigin,
} from "@vertebra/client/csrf";

const token = getCsrfToken();
const trusted = isTrustedOrigin("https://api.example.com", [
  "https://api.example.com",
]);
const authedFetch = createCsrfFetch({
  trustedOrigins: ["https://api.example.com"],
});
await csrfFetch("/api/orders", { method: "POST", body: "{}" });
```

## Framework Adapters

Import framework-specific hooks, stores, and Vite plugins from `@vertebra/client/<framework>` (supports React, Vue, Svelte, Angular, and Vite):

```tsx
import { ClientProvider, useQuery, useMutation } from "@vertebra/client/react";
import { vitePlugin } from "@vertebra/client/vite";
```

See the [`@vertebra/client` API Reference](../reference/typescript-client/index.md) for the full list of subpath modules and exported classes.
