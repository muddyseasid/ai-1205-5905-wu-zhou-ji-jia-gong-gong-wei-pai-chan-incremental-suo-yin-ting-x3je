FROM python:3.11-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    CNC_DB_PATH=/app/var/cnc_spindle.db \
    CNC_CONFIG_DIR=/app/configs \
    CNC_SAMPLE_DIR=/app/sample_data \
    PORT=8000

COPY pyproject.toml requirements.txt ./
COPY src ./src
COPY docs ./docs
COPY tests ./tests
COPY configs ./configs
COPY sample_data ./sample_data

RUN mkdir -p /app/var

EXPOSE 8000

HEALTHCHECK --interval=15s --timeout=5s --start-period=5s --retries=3 \
    CMD python3 -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=3)"

CMD ["python3", "-m", "cnc_spindle_index.server", "--host", "0.0.0.0", "--port", "8000"]
