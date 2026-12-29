FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    DAGSTER_HOME=/opt/dagster/dagster_home \
    RUNTIME__DLTHUB_TELEMETRY=false

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    libpq-dev \
    libxml2-dev \
    libxslt1-dev \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY bronze/ ./bronze/
COPY silver/ ./silver/
COPY gold/ ./gold/
COPY pharma_pipeline/ ./pharma_pipeline/
COPY schema/ ./schema/
COPY CommonDrugCodesForIndia_FlatFilePackage/ ./CommonDrugCodesForIndia_FlatFilePackage/
COPY dagster.yaml pyproject.toml ./

RUN mkdir -p "${DAGSTER_HOME}" && cp dagster.yaml "${DAGSTER_HOME}/dagster.yaml"

EXPOSE 3000

CMD ["dagster-webserver", "-h", "0.0.0.0", "-p", "3000", "-m", "pharma_pipeline"]
