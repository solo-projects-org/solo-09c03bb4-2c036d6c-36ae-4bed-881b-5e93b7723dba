FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    DATA_DIR=/data \
    PORT=8000

WORKDIR /app

# Install dependencies first for better layer caching.
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

# Application code, templates, static assets and deterministic samples.
COPY app ./app
COPY samples ./samples
COPY wsgi.py ./wsgi.py

# Writable volume for uploaded volumes, spooled bodies and generated WARCs.
RUN mkdir -p /data && \
    useradd --system --uid 10001 appuser && \
    chown -R appuser:appuser /data /app
USER appuser

VOLUME ["/data"]
EXPOSE 8000

# One worker + threads keeps the baseline RSS far below the 256 MiB cap;
# all large payloads are streamed to disk, so concurrency does not multiply
# big in-memory buffers.  Long timeout accommodates 300 MiB local restores.
CMD ["sh", "-c", "gunicorn --workers 1 --threads 4 --worker-class gthread \
      --bind 0.0.0.0:${PORT} --timeout 1800 --graceful-timeout 60 \
      --access-logfile - --error-logfile - wsgi:app"]
