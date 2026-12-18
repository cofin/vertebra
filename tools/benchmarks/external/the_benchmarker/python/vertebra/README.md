# Vertebra — The Benchmarker (`v2`) Submission

Self-contained `python/vertebra/` submission package for [`the-benchmarker/web-frameworks`](https://github.com/the-benchmarker/web-frameworks) targeting the `.spec/v2` contract on port `3000`.

## Files

- `config.yaml` — Declares `specs: v2`, `reviewers: [cofin]`, `framework` metadata, and the `vtb run server:app --host 0.0.0.0 --port 3000 --workers $(nproc) --no-banner` command with `VERTEBRA_ACCESS_LOG=0`.
- `pyproject.toml` — PEP 621 manifest depending on `vertebra-core[cli]` so upstream `python/Dockerfile` (`pip install .`) builds cleanly.
- `server.py` — Standalone `Vertebra` application exporting `create_app()` and `app` with all six `.spec/v2` routes (`GET /`, `GET /user/{id}`, `POST /user`, `GET /serialization`, `POST /deserialization`, `POST /upload`).

## Upstream Verification

Copy `python/vertebra/` into a checkout of `the-benchmarker/web-frameworks`, generate the Dockerfile and Makefile from the upstream Mustache templates, and run the `.spec/v2` test suite:

```bash
bundle exec rake config
make -f python/vertebra/.Makefile test
```

## Local Source Verification

Run the standalone server locally from this directory (or verify via the offline contract suite in `src/py/tests/unit/tools/test_external_benchmark_submissions.py`):

```bash
VERTEBRA_ACCESS_LOG=0 uv run --no-sync vtb run server:app --host 0.0.0.0 --port 3000 --workers 1 --no-banner
uv run --no-sync ruff check tools/benchmarks/external/the_benchmarker
uv run --no-sync mypy tools/benchmarks/external/the_benchmarker/python/vertebra/server.py
```
