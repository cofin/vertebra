# Benchmarks

Throughput and latency measurements for `vertebra-server` on a shared GitHub Actions runner.

## Single Worker (Embedded)

Default single-worker embedded mode (`vtb-embedded-native`) over HTTP/1.1 at 128 concurrent connections for 10 seconds with zero errors:

| Route | What it does | req/s | p50 | p99 |
| --- | --- | --- | --- | --- |
| `GET /json` | Encodes a 10-user JSON object on each request (681 bytes) | 79,197 | 1.55 ms | 3.79 ms |
| `POST /echo` | Reads and returns the posted request body | 77,281 | 1.57 ms | 3.89 ms |
| `GET /io10` | Awaits a 10 ms async sleep before replying | 11,749 | 10.81 ms | 12.66 ms |

## Multi-Worker Runs on 4 vCPUs

Four-worker configurations measured in the same run at 128 concurrent connections for 10 seconds with zero errors:

| Mode | `GET /json` req/s | `GET /json` p50 | `GET /json` p99 | `GET /io10` req/s |
| --- | --- | --- | --- | --- |
| Embedded, 4 workers (`vtb-embedded-native-4w`) | 79,234 | 1.52 ms | 3.82 ms | 12,062 |
| Shared memory, 4 workers (`vtb-shm-native-4w`) | 73,114 | 1.74 ms | 2.85 ms | 12,198 |

On a 4-vCPU runner, four shared-memory workers measure slightly below one embedded worker on CPU-bound routes because the four Python workers, the HTTP server, and the load generator all share the same four vCPUs.

## Conditions and Raw Output

- **Commit**: `fa2f08f34` (GitHub Actions run [51453849083](https://github.com/cofin/vertebra/actions/runs/51453849083))
- **Runner**: shared GitHub Actions `ubuntu-latest` VM with 4 vCPUs (`AMD EPYC 9V74 80-Core Processor`) and 15 GiB RAM
- **Runtime**: Python 3.12.16 with a release build of `vertebra-server`
- **Load generator**: `oha` running on the same machine as the server, 128 concurrent connections, 10 seconds per route, zero errors
- **Runner variance**: a second run of the same commit on a runner with an `AMD EPYC 9V45 96-Core Processor` measured 93,675 req/s on `GET /json` (p50 1.24 ms, p99 3.97 ms); this page reports the lower run
- **Raw files**: [server-fa2f08f34.jsonl](https://github.com/cofin/vertebra/blob/main/tools/benchmarks/results/published/server-fa2f08f34.jsonl) and [environment.txt](https://github.com/cofin/vertebra/blob/main/tools/benchmarks/results/published/environment.txt)
