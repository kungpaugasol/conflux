FROM python:3.11-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    HF_HOME=/models/cache \
    SENTENCE_TRANSFORMERS_HOME=/models/cache \
    GRPC_ADDR=unix:///run/intel/intel.sock \
    EMBED_BACKEND=fake \
    EMBED_DIM=384

WORKDIR /app

COPY pyproject.toml README.md ./
COPY app ./app
COPY embeddings ./embeddings
COPY routing ./routing
COPY optimization ./optimization
COPY training ./training
COPY evaluation ./evaluation
COPY common ./common
COPY intelligence ./intelligence

RUN pip install --no-cache-dir --index-url https://download.pytorch.org/whl/cpu torch \
    && pip install --no-cache-dir -e ".[real]" \
    && useradd --create-home --uid 10001 appuser \
    && mkdir -p /models/cache /run/intel \
    && chown -R appuser:appuser /app /models/cache /run/intel

USER appuser

VOLUME ["/models/cache", "/run/intel"]

EXPOSE 8081 50051

CMD ["python", "-m", "app.entrypoint"]
