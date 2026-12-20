# Supplier 3 - bed bank (supplier code C). Build context: the suppliers/ folder (see docker-compose.yml).
FROM python:3.12-slim
WORKDIR /app
COPY common/supplier_service.py /app/
COPY supplier3/data /app/data

# Defaults baked into the image. Override per supplier in supplier3/supplier.env, or with docker run -e.
ENV SUPPLIER_CODE=C \
    SUPPLIER_NAME="Supplier 3 - bed bank" \
    PORT=8000 \
    DATA_DIR=/app/data \
    DB_PATH=/var/lib/supplier/supplier.db \
    SIMULATOR=on \
    EVENTS_PER_SEC=5 \
    PRICE_SHARE=0.80 \
    NEW_HOTEL_SHARE=0.10 \
    DELETE_SHARE=0.02 \
    GEO_FIX_SHARE=0.10 \
    SEED=303 \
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
