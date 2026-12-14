FROM python:3.11-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

COPY pyproject.toml README.md ./
COPY app ./app
COPY embeddings ./embeddings
COPY routing ./routing
COPY optimization ./optimization
COPY training ./training
COPY evaluation ./evaluation

RUN pip install --no-cache-dir -e .

EXPOSE 8081 50051

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8081"]
