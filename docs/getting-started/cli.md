# CLI Guide

The `vtb` CLI handles project setup, development servers, production runs, frontend builds, type generation, background workers, MCP bridges, and standalone packaging.

## Running `vtb`

=== "Activated environment"
    ```bash
    vtb --help
    ```
=== "uvx"
    ```bash
    uvx --from vertebra-core --with vertebra-server vtb --help
    ```
=== "uv run"
    ```bash
    uv run vtb --help
    ```

## Common Workflows

### Scaffold a Project

```bash
vtb init my-service
```

### Development & Production Servers

Run with Python reload and frontend hot reload:

```bash
vtb dev app:app --port 8000
```

Run in production with multiple workers and TLS (use `--topology embedded` or `--topology shm` to override automatic mode selection):

```bash
vtb run app:app \
  --host 0.0.0.0 \
  --port 8443 \
  --workers 4 \
  --tls-cert certs/server.pem \
  --tls-key certs/server.key
```

Add `--tls-profile strict` to accept only TLS 1.3 with `X25519MLKEM768`, `SECP384R1MLKEM1024`, or `secp384r1` key exchange. See [TLS Profile](configuration.md#tls-profile).

### Frontend & Type Generation

Install JS dependencies, bundle assets, and generate TypeScript types from your Python routes:

```bash
vtb js install
vtb js add zod
vtb build
vtb js generate-types
```

`@vertebra/client` ships inside the Python wheel and links automatically without npm.

### Background Workers

Run standalone queue and cron workers with HTTP health probes (`/healthz`, `/readyz`) and no HTTP app ingress:

```bash
vtb run app:app --worker-only --concurrency 16 --queues cpu,io,agent \
  --host 0.0.0.0 --port 8080
```

Or execute a single registered job and exit:

```bash
vtb run app:app --oneshot-job sync_catalog --payload '{"force": true}'
```

### AI Protocols & MCP Bridge

Serve your app's ACP or MCP protocol over stdio, inspect or call tools, send A2A/ACP messages, or bridge a local stdio client to a remote HTTPS/IAP server:

```bash
vtb run app:app --stdio
vtb ai inspect --app app:app
vtb ai call check_stock --app app:app --args '{"sku": "SKU-1"}'
vtb ai send "Check order 42" --app app:app
vtb ai bridge https://agent.example.com/mcp \
  --audience https://agent.example.com \
  --timeout 30
```

### Native Chat Bots

Inspect configured Slack, Discord, and Google Chat bot adapters, verify credentials and webhook signatures with `vtb doctor`, or run outbound Socket Mode and Gateway loops:

```bash
vtb ai inspect --app app:app --only bots
vtb doctor --app app:app
vtb dev app:app
vtb run app:app --bots-only --bot-platform slack
```

### Standalone Binaries

Package your app, extensions, and static assets into a standalone directory or single-file executable (install `vertebra-server[pack]` for `--onefile`; add `--include-agent-skills` to bundle `.agents/skills`):

```bash
vtb build --standalone --onefile
```

See the full flag list in the [CLI Reference](../reference/cli.md).
