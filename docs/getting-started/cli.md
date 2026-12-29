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

```bash
vtb init my-service
vtb dev app:app --port 8000
vtb run app:app --host 0.0.0.0 --port 8443 --workers 4 \
  --tls-cert certs/server.pem --tls-key certs/server.key
vtb js install && vtb build && vtb js generate-types
vtb run app:app --worker-only --concurrency 16 --queues cpu,io,agent
vtb run app:app --stdio
vtb ai inspect --app app:app
vtb doctor --app app:app
vtb build --standalone --onefile
```

`@vertebra/client` ships inside the Python wheel and links automatically without npm. For strict TLS 1.3 key exchange, see [TLS Profile](configuration.md#tls-profile). For every subcommand and flag (including `--oneshot-job`, `vtb ai call`/`send`/`bridge`, `--bots-only`, and `--include-agent-skills`), see the [CLI Reference](../reference/cli.md).
