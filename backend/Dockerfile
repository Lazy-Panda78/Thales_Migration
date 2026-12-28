FROM python:3.12-slim

LABEL org.opencontainers.image.source="https://github.com/Lazy-Panda78/Thales_Migration" \
      org.opencontainers.image.description="Thales MySQL to Cloud Spanner Migration Control Plane"

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PORT=8000

WORKDIR /app

# OS packages: curl (healthcheck) + ca-certificates (TLS to Azure Postgres, MySQL & Cloud Spanner)
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --upgrade pip && pip install -r requirements.txt

COPY app ./app
COPY scripts ./scripts
COPY docs ./docs
COPY seed ./seed

RUN mkdir -p /app/data /secrets \
    && useradd -m -u 10001 appuser \
    && chown -R appuser:appuser /app /secrets
USER appuser

EXPOSE 8000

HEALTHCHECK --interval=15s --timeout=5s --start-period=10s --retries=3 \
  CMD sh -c 'curl -fsS http://127.0.0.1:${PORT:-8000}/health || exit 1'

CMD ["sh", "-c", "uvicorn app.main:app --host 0.0.0.0 --port ${PORT:-8000} --proxy-headers --forwarded-allow-ips='*'"]
