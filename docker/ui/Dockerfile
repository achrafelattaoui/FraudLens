# syntax=docker/dockerfile:1
FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN apt-get update && apt-get install -y --no-install-recommends \
        curl \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /app

WORKDIR /app

RUN --mount=type=cache,target=/root/.cache/pip \
    pip install --upgrade pip \
    && pip install --retries 10 --timeout 120 \
        "streamlit==1.60.0" \
        "requests==2.34.2" \
        "pandas==2.2.2" \
        "numpy==1.26.4" \
        "python-dotenv==1.0.1" \
    && python -c "import streamlit, requests, pandas; print('ui_ok')"
