FROM scratch AS repo

FROM ghcr.io/astral-sh/uv:debian-slim

ARG PYTHON_VERSION=3.14t
ARG INSTALL_SOURCE=pypi
ARG VERTEBRA_VERSION=0.12.0
ARG VERTEBRA_SOURCE_URL=https://github.com/cofin/vertebra.git
ARG VERTEBRA_SOURCE_REF=""

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHON_GIL=0 \
    UV_PYTHON_INSTALL_DIR=/opt/python \
    VIRTUAL_ENV=/opt/venv \
    PATH="/opt/venv/bin:${PATH}" \
    PYO3_PYTHON=/opt/venv/bin/python \
    PGHOST=tfb-database \
    VERTEBRA_STRICT_FREE_THREADING=1 \
    VERTEBRA_SERVER_HEADER=vertebra \
    VERTEBRA_H1_PIPELINE_FLUSH=1 \
    VERTEBRA_ACCESS_LOG=0 \
    VTB_BENCH_TOTAL_POOL_BUDGET=40 \
    VTB_BENCH_DB_ADAPTER=native \
    VTB_BENCH_BROKER_MODE=none

RUN --mount=type=bind,from=repo,target=/tmp/vertebra-src \
    set -eu; \
    uv python install --no-cache "${PYTHON_VERSION}"; \
    uv venv --no-cache --python "${PYTHON_VERSION}" /opt/venv; \
    case "${INSTALL_SOURCE}" in \
        pypi) \
            uv pip install --no-cache "vertebra-core[cli,postgres]==${VERTEBRA_VERSION}" ;; \
        source) \
            apt-get update && apt-get install -y --no-install-recommends build-essential curl git pkg-config libssl-dev cmake perl ca-certificates; \
            curl -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal; \
            export PATH="/root/.cargo/bin:${PATH}" CARGO_TARGET_DIR=/tmp/cargo-target; \
            uv pip install --no-cache maturin; \
            if [ -f /tmp/vertebra-src/pyproject.toml ]; then \
                SRC_DIR=/tmp/vertebra-src; \
            else \
                SRC_DIR=/tmp/vertebra-git; \
                if [ -n "${VERTEBRA_SOURCE_REF}" ]; then \
                    git init "${SRC_DIR}" && \
                    git -C "${SRC_DIR}" remote add origin "${VERTEBRA_SOURCE_URL}" && \
                    git -C "${SRC_DIR}" fetch --depth 1 origin "${VERTEBRA_SOURCE_REF}" && \
                    git -C "${SRC_DIR}" checkout FETCH_HEAD; \
                else \
                    git clone --depth 1 "${VERTEBRA_SOURCE_URL}" "${SRC_DIR}"; \
                fi; \
            fi; \
            uv pip install --no-cache --no-build-isolation \
                "${SRC_DIR}" \
                "${SRC_DIR}/src/rs/vertebra-http" \
                "${SRC_DIR}/src/rs/vertebra-postgres"; \
            apt-get purge -y --auto-remove build-essential curl git pkg-config libssl-dev cmake perl; \
            rm -rf /var/lib/apt/lists/* /tmp/vertebra-git /tmp/cargo-target /root/.cargo /root/.rustup ;; \
        *) \
            echo "Unsupported INSTALL_SOURCE=${INSTALL_SOURCE} (expected pypi or source)" >&2; \
            exit 1 ;; \
    esac

COPY app.py /app/app.py

EXPOSE 8080

CMD ["sh", "-c", "exec vtb run app:app --host 0.0.0.0 --port 8080 --topology embedded --workers 0 --threads $(nproc) --no-banner"]
