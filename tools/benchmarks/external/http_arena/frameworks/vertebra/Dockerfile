FROM scratch AS repo

FROM python:3.12-slim

ARG INSTALL_SOURCE=pypi
ARG VERTEBRA_SOURCE_URL=https://github.com/cofin/vertebra.git
ARG VERTEBRA_SOURCE_REF=""

WORKDIR /app

RUN --mount=type=bind,from=repo,target=/tmp/vertebra-src \
    set -eu; \
    case "${INSTALL_SOURCE}" in \
        pypi) \
            pip install --no-cache-dir "vertebra-core[cli,postgres]" jinja2 ;; \
        source) \
            apt-get update && apt-get install -y --no-install-recommends build-essential cmake curl git libssl-dev perl pkg-config ca-certificates; \
            curl --proto '=https' --tlsv1.2 -fsSL https://sh.rustup.rs | sh -s -- -y --profile minimal; \
            export PATH="/root/.cargo/bin:${PATH}"; \
            export CARGO_TARGET_DIR=/tmp/cargo-target; \
            pip install --no-cache-dir maturin; \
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
            pip install --no-cache-dir jinja2; \
            apt-get purge -y --auto-remove build-essential cmake curl git libssl-dev perl pkg-config; \
            rm -rf /tmp/vertebra-git /tmp/cargo-target /var/lib/apt/lists/* "$HOME/.cargo" "$HOME/.rustup" ;; \
        *) \
            echo "Invalid INSTALL_SOURCE=${INSTALL_SOURCE}; expected 'pypi' or 'source'" >&2; \
            exit 1 ;; \
    esac

COPY app.py launcher.py ./
COPY templates ./templates

ENV PYTHONUNBUFFERED=1 \
    VERTEBRA_ACCESS_LOG=0

EXPOSE 8080 8081 8082 8443

CMD ["python", "launcher.py"]
