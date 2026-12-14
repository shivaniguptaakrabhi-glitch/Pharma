FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app \
    DAGSTER_HOME=/opt/dagster/dagster_home

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    libpq-dev \
    libpq5 \
    libxml2-dev \
    libxslt1-dev \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt \
    && apt-get purge -y --auto-remove build-essential \
    && rm -rf /var/lib/apt/lists/*

COPY bronze/ ./bronze/
COPY silver/ ./silver/
COPY gold/ ./gold/
COPY pharma_pipeline/ ./pharma_pipeline/
COPY schema/ ./schema/
COPY dagster.yaml pyproject.toml ./

RUN mkdir -p "${DAGSTER_HOME}" /app/output \
    && cp dagster.yaml "${DAGSTER_HOME}/dagster.yaml"

EXPOSE 3000

HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:3000/server_info', timeout=3)"]

CMD ["dagster-webserver", "-h", "0.0.0.0", "-p", "3000", "-m", "pharma_pipeline"]
