FROM scratch AS repo

FROM python:3.12-slim

ARG INSTALL_SOURCE=pypi
ARG VERTEBRA_VERSION=0.12.0
ARG VERTEBRA_SOURCE_URL=https://github.com/cofin/vertebra.git
ARG VERTEBRA_SOURCE_REF=""

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PGHOST=tfb-database \
    VERTEBRA_SERVER_HEADER=vertebra \
    VERTEBRA_H1_PIPELINE_FLUSH=1 \
    VERTEBRA_ACCESS_LOG=0 \
    VERTEBRA_BROKER_POOL_SIZE=40 \
    VERTEBRA_BROKER_MAX_OVERFLOW=0 \
    VTB_BENCH_DB_ADAPTER=sqlspec \
    VTB_BENCH_BROKER_MODE=shm_broker

RUN --mount=type=bind,from=repo,target=/tmp/vertebra-src \
    set -eu; \
    case "${INSTALL_SOURCE}" in \
        pypi) \
            pip install --no-cache-dir "vertebra-core[cli,postgres]==${VERTEBRA_VERSION}" "sqlspec>=0.76.2" ;; \
        source) \
            apt-get update && apt-get install -y --no-install-recommends build-essential curl git pkg-config libssl-dev cmake perl ca-certificates; \
            curl -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal; \
            export PATH="/root/.cargo/bin:${PATH}" CARGO_TARGET_DIR=/tmp/cargo-target; \
            pip install --no-cache-dir maturin "sqlspec>=0.76.2"; \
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
            pip install --no-cache-dir --no-build-isolation \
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

CMD ["sh", "-c", "exec vtb run app:app --host 0.0.0.0 --port 8080 --topology shm --workers $(nproc) --no-banner"]
