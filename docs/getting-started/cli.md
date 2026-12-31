# CLI guide

The `vtb` CLI handles project setup, development servers, production runs, frontend builds, type generation, background workers, MCP bridges, and standalone packaging.

## Running `vtb`

=== "Activated environment"
    ```bash
    vtb --help
    ```
=== "uvx"
    ```bash
    uvx --from vertebra-server vtb --help
    ```
=== "uv run"
    ```bash
    uv run vtb --help
    ```

## Common workflows

```bash
vtb init my-service --db sqlite
vtb dev app:app --port 8000
vtb run app:app --host 0.0.0.0 --port 8443 --workers 4 \
  --tls-cert certs/server.pem --tls-key certs/server.key
vtb js install && vtb build && vtb js generate-types
vtb --app app:app db upgrade
vtb run app:app --worker-only --concurrency 16 --queues cpu,io,agent
vtb run app:app --stdio
vtb ai inspect --app app:app
vtb doctor --app app:app
vtb build --standalone --onefile
```

`@vertebra/client` ships inside `vertebra-server` and links automatically without npm. Database migrations for both `SQLSpecPlugin` and `AlchemyPlugin` run under `vtb db` (use `--backend sqlspec|alchemy` when both are installed). For strict TLS 1.3 key exchange, see [TLS Profile](configuration.md#tls-profile). For every subcommand and flag (including `--oneshot-job`, `vtb ai call`/`send`/`bridge`, `--bots-only`, and `--include-agent-skills`), see the [CLI Reference](../reference/cli.md).
