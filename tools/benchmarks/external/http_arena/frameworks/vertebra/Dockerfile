FROM python:3.12-slim

ARG INSTALL_SOURCE=pypi
ARG VERTEBRA_SOURCE_SPEC="vertebra-core[postgres] @ git+https://github.com/cofin/vertebra.git"

WORKDIR /app

RUN set -eu; \
    case "${INSTALL_SOURCE}" in \
        pypi) \
            pip install --no-cache-dir "vertebra-core[postgres]" jinja2 ;; \
        source) \
            apt-get update && apt-get install -y --no-install-recommends curl build-essential git pkg-config libssl-dev && \
            curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal && \
            . "$HOME/.cargo/env" && \
            pip install --no-cache-dir "${VERTEBRA_SOURCE_SPEC}" jinja2 && \
            apt-get purge -y --auto-remove curl build-essential git && \
            rm -rf /var/lib/apt/lists/* "$HOME/.cargo" "$HOME/.rustup" ;; \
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
