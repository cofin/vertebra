FROM python:3.12-slim

ARG INSTALL_SOURCE=pypi
ARG VERTEBRA_SOURCE_URL=https://github.com/cofin/vertebra.git

WORKDIR /app

RUN set -eu; \
    case "${INSTALL_SOURCE}" in \
        pypi) \
            pip install --no-cache-dir "vertebra-core[cli,postgres]" jinja2 ;; \
        source) \
            apt-get update && apt-get install -y --no-install-recommends build-essential curl git pkg-config libssl-dev ca-certificates && \
            curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal && \
            export PATH="/root/.cargo/bin:${PATH}" && \
            pip install --no-cache-dir maturin && \
            SRC_DIR=/tmp/vertebra-git && \
            git clone --depth 1 "${VERTEBRA_SOURCE_URL}" "${SRC_DIR}" && \
            pip install --no-cache-dir --no-build-isolation \
                "${SRC_DIR}" \
                "${SRC_DIR}/src/rs/vertebra-http" \
                "${SRC_DIR}/src/rs/vertebra-postgres" \
                jinja2 && \
            apt-get purge -y --auto-remove curl build-essential git && \
            rm -rf "${SRC_DIR}" /var/lib/apt/lists/* "$HOME/.cargo" "$HOME/.rustup" ;; \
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
