FROM python:3.11-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    WORKFLOW_INTEL_GRPC_ADDR=unix:///run/intel/intel.sock

WORKDIR /app

COPY pyproject.toml README.md ./
COPY app ./app
COPY api ./api
COPY analysis ./analysis
COPY optimization ./optimization
COPY rules ./rules
COPY common ./common
COPY workflow ./workflow

RUN pip install --no-cache-dir . \
    && useradd --create-home --uid 10001 appuser \
    && mkdir -p /run/intel \
    && chown -R appuser:appuser /app /run/intel

USER appuser

VOLUME ["/run/intel"]

EXPOSE 8081

CMD ["python", "-m", "app.entrypoint"]
