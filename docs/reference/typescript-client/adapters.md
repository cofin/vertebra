# TypeScript client: framework adapters

Scoped query caches, allowlisted SSR cache transfer, query and mutation hooks, and realtime lifecycle bindings across Vite, React, Vue, Svelte, Angular, and HTMX. See [Core, HTTP, and realtime](index.md) for the base client and subpath table.

## Frontend framework adapters

| Subpath | Exports | Description |
| --- | --- | --- |
| `@vertebra/client/vite` | `vitePlugin`, `VitePluginOptions`, `generateManifestTypes`, `ManifestRouteEntry`, `ManifestPayload`, `installPreloadErrorRecovery`, `PreloadErrorRecoveryOptions`, `PreloadErrorRecoveryDisposer`, `DEFAULT_PRELOAD_ERROR_STORAGE_KEY`, `DEFAULT_PRELOAD_ERROR_COOLDOWN_MS` | Virtual routes, declarations, HMR polling, manifest types, and preload error recovery (preload recovery symbols are also re-exported at `@vertebra/client`). |
| `@vertebra/client/react` | `ClientProvider`, `ClientContext`, `QueryCacheContext`, `useClient`, `useQueryCache`, `useQuery`, `useMutation`, `useInvalidateQueries`, `QueryCache`, `createQueryCache`, `dehydrate`, `hydrate`, `useSubscription`, `useSse`, `useLiveState`, `useACP` | Scoped query cache, allowlisted SSR transfer, React 19 query/mutation hooks with `invalidatePattern`, and realtime bindings. |
| `@vertebra/client/vue` | `provideClient`, `useClient`, `useQueryCache`, `useQuery`, `useMutation`, `useInvalidateQueries`, `QueryCache`, `createQueryCache`, `dehydrate`, `hydrate`, `useSubscription`, `useSse`, `useLiveState`, `useACP` | Vue 3 DI, scoped query cache, SSR transfer, query/mutation composables with `invalidatePattern`, and realtime bindings. |
| `@vertebra/client/svelte` | `setClient`, `getClient`, `getQueryCache`, `createQuery`, `createMutation`, `createInvalidateQueries`, `QueryCache`, `createQueryCache`, `dehydrate`, `hydrate`, `createSubscription`, `createSse`, `createLiveState`, `createACP` | Svelte context, scoped query cache, SSR transfer, query/mutation stores with `invalidatePattern`, and realtime bindings. |
| `@vertebra/client/angular` | `VERTEBRA_CLIENT`, `VERTEBRA_QUERY_CACHE`, `provideVertebra`, `provideQueryCache`, `ClientService`, `injectQueryCache`, `injectQuery`, `injectMutation`, `injectInvalidateQueries`, `QueryCache`, `createQueryCache`, `dehydrate`, `hydrate`, `injectSubscription`, `injectSse`, `injectLiveState`, `injectACP` | Angular DI tokens, scoped query cache, SSR transfer, signal helpers with `invalidatePattern`, and realtime bindings. |
| `@vertebra/client/htmx` | `initHtmx`, `HtmxConfig` | HTMX 2 config, trusted-origin CSRF injection, and JSON header helper. |

## Preload error recovery

`installPreloadErrorRecovery` listens for `vite:preloadError` events and triggers a bounded one-shot reload guarded by `DEFAULT_PRELOAD_ERROR_STORAGE_KEY` and `DEFAULT_PRELOAD_ERROR_COOLDOWN_MS`, preventing reload loops across clock skew or repeated chunk misses.
