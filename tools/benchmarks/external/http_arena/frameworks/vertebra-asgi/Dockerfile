FROM python:3.12-slim

ARG INSTALL_SOURCE=pypi
ARG VERTEBRA_SOURCE_URL=https://github.com/cofin/vertebra.git

WORKDIR /app

COPY . /app

RUN set -eu; \
    case "$INSTALL_SOURCE" in \
        pypi) \
            pip install --no-cache-dir "vertebra-core[cli]" asyncpg brotli \
            ;; \
        source) \
            apt-get update && apt-get install -y --no-install-recommends build-essential curl git pkg-config libssl-dev ca-certificates \
            && curl --proto '=https' --tlsv1.2 -fsSL https://sh.rustup.rs | sh -s -- -y --profile minimal \
            && export PATH="/root/.cargo/bin:${PATH}" \
            && pip install --no-cache-dir maturin \
            && SRC_DIR=/tmp/vertebra-git \
            && git clone --depth 1 "${VERTEBRA_SOURCE_URL}" "${SRC_DIR}" \
            && pip install --no-cache-dir --no-build-isolation \
                "${SRC_DIR}" \
                "${SRC_DIR}/src/rs/vertebra-http" \
                asyncpg \
                brotli \
            && apt-get purge -y --auto-remove curl build-essential git \
            && rm -rf "${SRC_DIR}" /var/lib/apt/lists/* "$HOME/.cargo" "$HOME/.rustup" \
            ;; \
        *) \
            echo "Unsupported INSTALL_SOURCE: $INSTALL_SOURCE (expected pypi or source)" >&2 \
            && exit 1 \
            ;; \
    esac

ENV PYTHONUNBUFFERED=1

CMD ["python", "launcher.py"]
