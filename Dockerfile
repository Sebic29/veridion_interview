FROM python:3.12-slim

WORKDIR /app

# System dependencies needed by airflow, torch, and pyarrow
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    libpq-dev \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Install CPU-only torch first — keeps image smaller than the default CUDA build
RUN pip install --no-cache-dir torch==2.11.0 --index-url https://download.pytorch.org/whl/cpu

# Install all other dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy project source
COPY . .

# pipeline/ and quality/ must be importable by both DAGs and the dashboard
ENV PYTHONPATH=/app
ENV AIRFLOW_HOME=/opt/airflow
