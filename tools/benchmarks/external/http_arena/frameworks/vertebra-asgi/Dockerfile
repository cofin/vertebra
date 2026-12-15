FROM python:3.12-slim

ARG INSTALL_SOURCE=pypi

WORKDIR /app

COPY . /app

RUN case "$INSTALL_SOURCE" in \
        pypi) \
            pip install --no-cache-dir vertebra-core asyncpg brotli \
            ;; \
        source) \
            apt-get update && apt-get install -y --no-install-recommends curl build-essential pkg-config libssl-dev \
            && curl -fsSL https://sh.rustup.rs | sh -s -- -y --default-toolchain stable \
            && PATH="/root/.cargo/bin:$PATH" pip install --no-cache-dir . asyncpg brotli \
            && rm -rf /var/lib/apt/lists/* \
            ;; \
        *) \
            echo "Unsupported INSTALL_SOURCE: $INSTALL_SOURCE (expected pypi or source)" >&2 \
            && exit 1 \
            ;; \
    esac

ENV PYTHONUNBUFFERED=1

CMD ["python", "launcher.py"]
