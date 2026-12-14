FROM python:3.11-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY pyproject.toml README.md ./
COPY app ./app
COPY embeddings ./embeddings
COPY routing ./routing
COPY optimization ./optimization
COPY training ./training
COPY evaluation ./evaluation

RUN pip install -e . \
    && useradd --create-home --uid 10001 appuser \
    && chown -R appuser:appuser /app

USER appuser

EXPOSE 8081 50051

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8081"]
