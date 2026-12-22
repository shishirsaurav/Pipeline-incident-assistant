FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY agent/ ./agent/
COPY app/ ./app/
COPY runbooks/ ./runbooks/
COPY data/ ./data/

ENV PYTHONPATH=/app
