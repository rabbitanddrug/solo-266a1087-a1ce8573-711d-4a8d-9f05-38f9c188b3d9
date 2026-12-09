FROM python:3.11-slim

# Standard-library-only service: no pip installs, fast and reproducible build.
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    DATA_DIR=/data \
    HOT_DATA_DIR=/data \
    COLD_DATA_DIR=/data/cold \
    LISTEN_PORTS=8080,8000

WORKDIR /app

COPY app/ /app/app/

# Persistent volume mount point (declared in docker-compose.yml).
RUN mkdir -p /data
VOLUME ["/data"]

EXPOSE 8080 8000

HEALTHCHECK --interval=2s --timeout=3s --start-period=5s --retries=15 \
    CMD python -c "import urllib.request,sys; r=urllib.request.urlopen('http://127.0.0.1:8080/healthz', timeout=2); sys.exit(0 if r.status == 200 else 1)"

CMD ["python", "-m", "app.server"]
