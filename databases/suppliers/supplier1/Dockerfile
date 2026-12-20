# Supplier 1 - wholesaler (supplier code A). Build context: the suppliers/ folder (see docker-compose.yml).
FROM python:3.12-slim
WORKDIR /app
COPY common/supplier_service.py /app/
COPY supplier1/data /app/data

# Defaults baked into the image. Override per supplier in supplier1/supplier.env, or with docker run -e.
ENV SUPPLIER_CODE=A \
    SUPPLIER_NAME="Supplier 1 - wholesaler" \
    PORT=8000 \
    DATA_DIR=/app/data \
    DB_PATH=/var/lib/supplier/supplier.db \
    SIMULATOR=on \
    EVENTS_PER_SEC=5 \
    PRICE_SHARE=0.80 \
    NEW_HOTEL_SHARE=0.10 \
    DELETE_SHARE=0.02 \
    GEO_FIX_SHARE=0.10 \
    SEED=101 \
    BATCH_DEFAULT_LIMIT=1000 \
    BATCH_MAX_LIMIT=5000 \
    STREAM_HEARTBEAT_S=15 \
    ACCESS_LOG=off \
    PYTHONUNBUFFERED=1

# The supplier's own database (SQLite) lives here; docker-compose keeps it in a named volume.
VOLUME /var/lib/supplier
EXPOSE 8000
HEALTHCHECK --interval=10s --timeout=3s --retries=3 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8000/health', timeout=2)"
CMD ["python", "supplier_service.py"]
