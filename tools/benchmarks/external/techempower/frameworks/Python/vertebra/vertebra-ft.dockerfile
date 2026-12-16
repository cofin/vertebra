FROM scratch AS repo

ARG PYTHON_VERSION=3.14t

FROM python:${PYTHON_VERSION}-slim

ARG INSTALL_SOURCE=pypi
ARG VERTEBRA_VERSION=0.12.0
ARG VERTEBRA_SOURCE_URL=https://github.com/cofin/vertebra.git

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHON_GIL=0 \
    VERTEBRA_STRICT_FREE_THREADING=1 \
    VERTEBRA_SERVER_HEADER=vertebra \
    VERTEBRA_H1_PIPELINE_FLUSH=1 \
    VERTEBRA_ACCESS_LOG=0 \
    VTB_BENCH_DB_ADAPTER=native \
    VTB_BENCH_BROKER_MODE=none

RUN --mount=type=bind,from=repo,target=/tmp/vertebra-src \
    set -eu; \
    case "${INSTALL_SOURCE}" in \
        pypi) \
            pip install --no-cache-dir "vertebra-core[cli,postgres]==${VERTEBRA_VERSION}" ;; \
        source) \
            apt-get update && apt-get install -y --no-install-recommends build-essential curl git pkg-config libssl-dev ca-certificates && rm -rf /var/lib/apt/lists/*; \
            curl -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal; \
            export PATH="/root/.cargo/bin:${PATH}"; \
            pip install --no-cache-dir maturin; \
            if [ -f /tmp/vertebra-src/pyproject.toml ]; then \
                SRC_DIR=/tmp/vertebra-src; \
            else \
                SRC_DIR=/tmp/vertebra-git; \
                git clone --depth 1 "${VERTEBRA_SOURCE_URL}" "${SRC_DIR}"; \
            fi; \
            pip install --no-cache-dir --no-build-isolation \
                "${SRC_DIR}" \
                "${SRC_DIR}/src/rs/vertebra-http" \
                "${SRC_DIR}/src/rs/vertebra-postgres"; \
            rm -rf /tmp/vertebra-git /root/.cargo /root/.rustup ;; \
        *) \
            echo "Unsupported INSTALL_SOURCE=${INSTALL_SOURCE} (expected pypi or source)" >&2; \
            exit 1 ;; \
    esac

COPY app.py /app/app.py

EXPOSE 8080

CMD ["sh", "-c", "exec vtb run app:app --host 0.0.0.0 --port 8080 --topology embedded --workers 0 --threads $(nproc) --no-banner"]
