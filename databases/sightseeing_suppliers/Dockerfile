# The three sightseeing suppliers P, Q and R share this image; SUPPLIER_CODE picks the data (see docker-compose.yml).
FROM python:3.12-slim
WORKDIR /app
COPY service.py /app/
COPY data /app/data
ENV SUPPLIER_CODE=P \
    SUPPLIER_NAME="Sightseeing supplier" \
    PORT=8000 \
    DATA_DIR=/app/data \
    DB_PATH=/var/lib/supplier/supplier.db \
    SIMULATOR=on \
    EVENTS_PER_SEC=2 \
    LIVE_MS=150 \
    PYTHONUNBUFFERED=1
VOLUME /var/lib/supplier
EXPOSE 8000
HEALTHCHECK --interval=10s --timeout=3s --retries=3 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8000/health', timeout=2)"
CMD ["python", "service.py"]
